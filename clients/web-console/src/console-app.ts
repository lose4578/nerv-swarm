// @nerv/web-console 一等公民入口（NERV Instrument v2 × 7 大 vNext 视图 × 零 HTML 注入 / 零内联 style）。
// 对外稳定导出 mountConsoleApp，供独立网页托管与 clients/app-tauri 桌面壳 100% 复用。

import type { NervClient } from "@nerv/api-client";
import { resolveSwarmDisplayName } from "@nerv/ui-core";
import { icon, type IconName } from "./components/icons";
import { hasOpenModal } from "./components/modal";
import { renderPulseTrace } from "./components/primitives";
import {
  computeReflexArcSpec,
  countPendingEscalations,
  renderReflexArcButton,
  syncFaviconAndTitle,
} from "./components/reflex-arc";
import { createAppContext, type AppContext, type DrawerRequest } from "./context";
import { clearChildren, el } from "./dom";
import { openConnectModal } from "./shell/connect-modal";
import { createCommandPalette } from "./shell/palette";
import {
  parseRoute,
  parseRouteTarget,
  SECTION_TITLES,
  type NavSection,
  type RouteMatch,
} from "./shell/router";
import { createToastHost, type ToastNotice } from "./shell/toasts";
import { mountAgentsView } from "./views/agents";
import { mountBoardView } from "./views/board";
import { mountForumsView } from "./views/forums";
import { mountNodesView } from "./views/nodes";
import { mountOverviewView, openCreateSwarmModal } from "./views/overview";
import { mountRoomsView } from "./views/rooms";
import { mountSwarmMapView } from "./views/swarm-map";

export interface ConsoleAppMountOptions {
  readonly root?: HTMLElement;
  readonly baseUrl?: string;
  readonly token?: string;
  readonly client?: NervClient;
  readonly disableStreams?: boolean;
  readonly embeddedInDesktop?: boolean;
}

export interface ConsoleAppHandle {
  readonly navigate: (path: string) => void;
  readonly refreshAll: () => Promise<void>;
  readonly getActiveSwarmId: () => string | undefined;
  readonly dispose: () => void;
}

interface NavItemDef {
  readonly section: NavSection;
  readonly path: string;
  readonly label: string;
  readonly icon: IconName;
}

interface NavGroupDef {
  readonly id: "workspace" | "collab";
  readonly title: string;
  readonly items: readonly NavItemDef[];
}

export const NAV_GROUPS: readonly NavGroupDef[] = [
  {
    id: "workspace",
    title: "工作台",
    items: [
      { section: "overview", path: "/overview", label: "总览", icon: "overview" },
      { section: "map", path: "/map", label: "蜂群图谱", icon: "map" },
      { section: "board", path: "/board", label: "主对话", icon: "board" },
      { section: "agents", path: "/agents", label: "Agents", icon: "agents" },
    ],
  },
  {
    id: "collab",
    title: "协作与算力",
    items: [
      { section: "rooms", path: "/rooms", label: "会议室", icon: "rooms" },
      { section: "forums", path: "/forums", label: "论坛记忆", icon: "forums" },
      { section: "nodes", path: "/nodes", label: "节点算力", icon: "nodes" },
    ],
  },
];

export function mountConsoleApp(options?: ConsoleAppMountOptions): ConsoleAppHandle {
  const opts = options ?? {};
  const root = opts.root ?? document.getElementById("app-root");
  if (!root) {
    throw new Error("无法挂载 @nerv/web-console：未找到 #app-root 容器");
  }

  const useMemoryRouter = Boolean(opts.embeddedInDesktop);
  let currentRoute: RouteMatch = useMemoryRouter
    ? parseRoute("/overview", "")
    : parseRoute(window.location.pathname, window.location.search);

  let cleanupView: (() => void) | undefined;
  let updateView: (() => void) | undefined;
  let cleanupDrawer: (() => void) | undefined;
  let updateDrawer: (() => void) | undefined;
  let drawerPinned = false;
  let pendingG = false;
  let pendingGTimer = 0;
  let lastRailSig = "";
  let lastTopbarSig = "";
  let lastStatusbarSig = "";
  let disposed = false;

  // NERV Instrument v2 五区壳层骨架
  const shell = el("div", { class: opts.embeddedInDesktop ? "shell shell-embedded" : "shell" });
  const rail = el("nav", { class: "rail", "aria-label": "主导航" });
  const topbar = el("header", { class: "topbar" });
  const workspaceInner = el("div", { class: "full-h" });
  const workspace = el("main", { class: "workspace" }, workspaceInner);
  const drawer = el("aside", { class: "drawer hidden", "aria-label": "详情抽屉" });
  const drawerResizer = el("div", { class: "drawer-resizer" });
  const drawerHeader = el("div", { class: "drawer-header" });
  const drawerBody = el("div", { class: "drawer-body" });
  drawer.append(drawerResizer, drawerHeader, drawerBody);
  const statusbar = el("footer", { class: "statusbar" });

  const toastHost = createToastHost();
  let ctx!: AppContext;
  let palette!: ReturnType<typeof createCommandPalette>;

  const closeDrawer = (force = false) => {
    if (drawerPinned && !force) return;
    cleanupDrawer?.();
    cleanupDrawer = undefined;
    updateDrawer = undefined;
    drawer.classList.add("hidden");
    drawerPinned = false;
  };

  const openDrawer = (req: DrawerRequest) => {
    cleanupDrawer?.();
    cleanupDrawer = undefined;
    updateDrawer = undefined;
    clearChildren(drawerHeader);
    clearChildren(drawerBody);

    const pinBtn = el(
      "button",
      {
        type: "button",
        class: drawerPinned ? "btn btn-primary btn-sm" : "btn btn-ghost btn-sm",
        title: "钉住抽屉",
      },
      icon("pin", 13),
    );
    pinBtn.addEventListener("click", () => {
      drawerPinned = !drawerPinned;
      pinBtn.className = drawerPinned ? "btn btn-primary btn-sm" : "btn btn-ghost btn-sm";
    });
    const closeBtn = el(
      "button",
      { type: "button", class: "btn btn-ghost btn-sm", title: "关闭 (Esc)" },
      icon("close", 13),
    );
    closeBtn.addEventListener("click", () => closeDrawer(true));

    drawerHeader.append(
      el(
        "div",
        { class: "drawer-title" },
        req.badge ? el("span", { class: "caps" }, req.badge) : null,
        el("span", undefined, req.title),
      ),
      el("div", { class: "inline-bar" }, pinBtn, closeBtn),
    );

    drawer.classList.remove("hidden");
    const ret = req.render(drawerBody);
    if (typeof ret === "function") cleanupDrawer = ret;
    if (req.onStoreUpdate) {
      const cb = req.onStoreUpdate;
      updateDrawer = () => {
        if (!drawer.classList.contains("hidden")) cb(drawerBody);
      };
    }
  };

  const navigate = (path: string) => {
    if (disposed) return;
    // artifact:// 路由直接展开制品抽屉，不改写可能与后端 /artifacts/* 冲突的地址栏路径
    if (path.startsWith("/artifacts/")) {
      const sha = path.slice("/artifacts/".length).split("?")[0];
      if (sha) {
        ctx.openRefDrawer(`artifact://${sha}`);
        return;
      }
    }

    const qIdx = path.indexOf("?");
    const pathname = qIdx >= 0 ? path.slice(0, qIdx) : path;
    const search = qIdx >= 0 ? path.slice(qIdx) : "";
    if (!useMemoryRouter && window.location.pathname + window.location.search !== path) {
      window.history.pushState({}, "", path);
    }
    currentRoute = useMemoryRouter
      ? parseRoute(pathname, search)
      : parseRoute(window.location.pathname, window.location.search);
    if (!drawerPinned) closeDrawer(true);
    renderChrome();
    mountActiveRoute();
  };

  const syncBoardUrl = (swarmId: string) => {
    if (currentRoute.section !== "board") return;
    const nextPath = `/board/${encodeURIComponent(swarmId)}`;
    if (!useMemoryRouter && window.location.pathname !== nextPath) {
      window.history.replaceState({}, "", nextPath);
    }
    currentRoute = parseRoute(nextPath, "");
    renderTopbar();
  };

  ctx = createAppContext({
    navigate,
    openDrawer,
    closeDrawer: () => closeDrawer(true),
    openPalette: () => palette.open(),
    openConnectModal: () => openConnectModal(ctx),
    onToast: (t: ToastNotice) => toastHost.push(t),
    onPulse: () => renderTopbar(),
    baseUrl: opts.baseUrl,
    token: opts.token,
    client: opts.client,
    disableStreams: opts.disableStreams,
  });

  palette = createCommandPalette(ctx, {
    onCreateSwarm: () => void openCreateSwarmModal(ctx),
  });

  // 抽屉宽度拖拽（仅 CSSOM 动态宽，零 inline style 属性）
  drawerResizer.addEventListener("pointerdown", (ev) => {
    ev.preventDefault();
    const startX = ev.clientX;
    const startW = drawer.getBoundingClientRect().width;
    const onMove = (e: PointerEvent) => {
      const next = Math.min(760, Math.max(360, startW + (startX - e.clientX)));
      drawer.style.setProperty("width", `${next}px`);
    };
    const onUp = () => {
      window.removeEventListener("pointermove", onMove);
      window.removeEventListener("pointerup", onUp);
      ctx.setDrawerWidth(drawer.getBoundingClientRect().width);
    };
    window.addEventListener("pointermove", onMove);
    window.addEventListener("pointerup", onUp);
  });

  const renderRail = () => {
    const st = ctx.store.get();
    const railExpanded = !st.railCollapsed;
    shell.classList.toggle("rail-expanded", railExpanded);
    drawer.style.setProperty("width", `${st.drawerWidth}px`);

    const arcSpec = computeReflexArcSpec(st);
    syncFaviconAndTitle(arcSpec);
    const pendingEsc = countPendingEscalations(st);

    const railSig = [
      railExpanded ? "1" : "0",
      st.theme,
      currentRoute.section,
      pendingEsc,
      arcSpec.mode,
    ].join("|");
    if (railSig === lastRailSig && rail.childElementCount > 0) return;
    lastRailSig = railSig;

    clearChildren(rail);
    rail.appendChild(
      el(
        "div",
        { class: "rail-brand" },
        renderReflexArcButton(arcSpec, () =>
          navigate(pendingEsc > 0 ? "/nodes?tab=arbiter" : "/overview"),
        ),
        railExpanded ? el("span", undefined, "NERV") : null,
      ),
    );

    const nav = el("div", { class: "rail-nav" });
    for (const group of NAV_GROUPS) {
      const groupEl = el(
        "div",
        { class: "rail-group", "data-rail-group": group.id },
        el("div", { class: "rail-group-title", title: group.title }, group.title),
      );
      for (const item of group.items) {
        const badgeCount = item.section === "nodes" ? pendingEsc : 0;
        const btn = el(
          "button",
          {
            type: "button",
            class: currentRoute.section === item.section ? "rail-item active" : "rail-item",
            title: item.label,
            "data-rail-section": item.section,
          },
          icon(item.icon, 16),
          el("span", { class: "rail-label" }, item.label),
          badgeCount > 0 ? el("span", { class: "rail-badge" }, String(badgeCount)) : null,
        );
        btn.addEventListener("click", () => navigate(item.path));
        groupEl.appendChild(btn);
      }
      nav.appendChild(groupEl);
    }

    const themeBtn = el(
      "button",
      { type: "button", class: "rail-item", title: "切换暖石墨 / 骨白主题", "data-action": "toggle-theme" },
      icon("theme", 16),
      el("span", { class: "rail-label" }, st.theme === "dark" ? "骨白纸面" : "暖石墨暗色"),
    );
    themeBtn.addEventListener("click", () => ctx.setTheme(st.theme === "dark" ? "light" : "dark"));

    const expandBtn = el(
      "button",
      { type: "button", class: "rail-item", title: "展开/收起导航 ([)" },
      icon("sidebar", 16),
      el("span", { class: "rail-label" }, railExpanded ? "收起导航" : "展开导航"),
    );
    expandBtn.addEventListener("click", () => ctx.toggleRail());

    rail.append(nav, el("div", { class: "rail-footer" }, themeBtn, expandBtn));
  };

  const renderTopbar = () => {
    const st = ctx.store.get();
    const nodesCount = st.status?.nodes.length ?? 0;
    const activeSwarms = st.swarms.filter((s) => s.status === "active").length;
    const totalAgents = st.swarms.reduce((acc, s) => acc + s.agent_count, 0);
    const pendingEsc = countPendingEscalations(st);
    const pulseTone: "neutral" | "warn" | "signal" | "danger" =
      st.connection === "disconnected"
        ? "warn"
        : pendingEsc > 0
          ? "signal"
          : "neutral";

    const crumbParam =
      currentRoute.section === "board" || currentRoute.section === "map"
        ? st.activeSwarmId
          ? resolveSwarmDisplayName(st.activeSwarmId, st)
          : ""
        : currentRoute.param || "";

    const pulseSig = ctx.getPulseBins().join(",");
    const topbarSig = [
      currentRoute.section,
      crumbParam,
      st.connection,
      pulseTone,
      pulseSig,
      nodesCount,
      activeSwarms,
      st.swarms.length,
      totalAgents,
    ].join("|");
    if (topbarSig === lastTopbarSig && topbar.childElementCount > 0) return;
    lastTopbarSig = topbarSig;

    clearChildren(topbar);
    const crumb = el(
      "div",
      { class: "breadcrumb" },
      el("span", { class: "mono fg2" }, "nerv"),
      el("span", { class: "breadcrumb-sep" }, "▸"),
      el("span", undefined, SECTION_TITLES[currentRoute.section]),
      crumbParam ? el("span", { class: "breadcrumb-sep" }, "▸") : null,
      crumbParam ? el("span", { class: "fg2" }, crumbParam) : null,
    );

    const pulseBox = el(
      "button",
      { type: "button", class: "pulse-box", title: "实时脉冲（点击返回总览）" },
      renderPulseTrace(ctx.getPulseBins(), pulseTone, st.connection === "disconnected"),
      el(
        "span",
        { class: "pulse-stats" },
        `${nodesCount} nodes · ${activeSwarms}/${st.swarms.length} swarms · ${totalAgents} agents`,
      ),
    );
    pulseBox.addEventListener("click", () => navigate("/overview"));

    const newSwarmBtn = el(
      "button",
      { type: "button", class: "btn btn-primary btn-sm", "data-topbar-action": "new-swarm" },
      icon("plus", 13),
      "新建蜂群",
    );
    newSwarmBtn.addEventListener("click", () => void openCreateSwarmModal(ctx));

    const cmdBtn = el(
      "button",
      { type: "button", class: "cmd-trigger", "data-topbar-action": "palette" },
      icon("search", 13),
      "命令",
      el("span", { class: "kbd" }, "⌘K"),
    );
    cmdBtn.addEventListener("click", () => palette.open());

    const connBtn = el(
      "button",
      { type: "button", class: "btn btn-sm", title: "后端连接配置", "data-topbar-action": "connect" },
      icon("plug", 13),
      "连接",
    );
    connBtn.addEventListener("click", () => openConnectModal(ctx));

    topbar.append(
      el("div", { class: "topbar-left" }, crumb),
      el("div", { class: "topbar-center" }, pulseBox),
      el("div", { class: "topbar-right" }, newSwarmBtn, cmdBtn, connBtn),
    );
  };

  const renderStatusbar = () => {
    const st = ctx.store.get();
    const cfg = ctx.getConnectionConfig();
    const statusSig = [
      st.connection,
      cfg.baseUrl,
      cfg.token ? "1" : "0",
      st.status?.node_id ?? "",
      st.status?.version ?? "",
      st.activeSwarmId ?? "",
      st.messagesHead,
    ].join("|");
    if (statusSig === lastStatusbarSig && statusbar.childElementCount > 0) return;
    lastStatusbarSig = statusSig;

    clearChildren(statusbar);
    const connText =
      st.connection === "live"
        ? "● SSE LIVE"
        : st.connection === "reconnecting"
          ? "◔ RECONNECTING"
          : st.connection === "connecting"
            ? "○ CONNECTING"
            : "✕ DISCONNECTED";
    const connTone =
      st.connection === "live"
        ? "tone-ok"
        : st.connection === "reconnecting" || st.connection === "connecting"
          ? "tone-warn"
          : "tone-danger";

    const connPill = el(
      "button",
      {
        type: "button",
        class: `conn-pill ${connTone}`,
        title: "点击修改后端地址与 Bearer Token",
        "data-statusbar-connect": "true",
      },
      connText,
      ` · ${cfg.baseUrl || "same-origin"}`,
    );
    connPill.addEventListener("click", () => openConnectModal(ctx));

    statusbar.append(
      el(
        "div",
        { class: "statusbar-group" },
        connPill,
        st.status?.node_id ? el("span", { class: "statusbar-item" }, `node ${st.status.node_id}`) : null,
        st.activeSwarmId
          ? el(
              "span",
              { class: "statusbar-item" },
              `swarm ${resolveSwarmDisplayName(st.activeSwarmId, st)} · head #${st.messagesHead}`,
            )
          : null,
      ),
      el(
        "div",
        { class: "statusbar-group" },
        cfg.token ? el("span", { class: "statusbar-item" }, "Bearer Auth") : el("span", { class: "statusbar-item" }, "Direct"),
        el("span", { class: "statusbar-item" }, `vNext ${st.status?.version || "HTTP+SSE"}`),
      ),
    );
  };

  const renderChrome = () => {
    renderRail();
    renderTopbar();
    renderStatusbar();
  };

  const mountActiveRoute = () => {
    cleanupView?.();
    cleanupView = undefined;
    updateView = undefined;
    workspace.classList.toggle(
      "workspace-flush",
      currentRoute.section === "board" || currentRoute.section === "map",
    );

    if (currentRoute.section === "overview") {
      const h = mountOverviewView(workspaceInner, ctx);
      updateView = h.update;
    } else if (currentRoute.section === "map") {
      const modeParam = currentRoute.query.get("mode");
      const h = mountSwarmMapView(
        workspaceInner,
        ctx,
        currentRoute.param,
        modeParam === "cluster" ? "cluster" : modeParam === "agents" ? "agents" : undefined,
      );
      cleanupView = h.destroy;
      updateView = h.update;
    } else if (currentRoute.section === "board") {
      const target = parseRouteTarget(currentRoute.query);
      const h = mountBoardView(workspaceInner, ctx, {
        swarmId: currentRoute.param,
        dmPeer: currentRoute.subParam,
        targetSeq: target.targetSeq,
        onSwarmSync: syncBoardUrl,
      });
      cleanupView = h.destroy;
      updateView = h.update;
    } else if (currentRoute.section === "agents") {
      const h = mountAgentsView(workspaceInner, ctx, currentRoute.param);
      updateView = h.update;
    } else if (currentRoute.section === "rooms") {
      const target = parseRouteTarget(currentRoute.query);
      const h = mountRoomsView(workspaceInner, ctx, currentRoute.param, {
        targetSeq: target.targetSeq,
      });
      cleanupView = h.destroy;
      updateView = h.update;
    } else if (currentRoute.section === "forums") {
      const target = parseRouteTarget(currentRoute.query);
      const tabParam = currentRoute.query.get("tab");
      const initialTab =
        currentRoute.subParam === "memory" || tabParam === "memory" ? "memory" : "forum";
      const h = mountForumsView(workspaceInner, ctx, {
        initialTab,
        selectedId: currentRoute.param,
        targetSeq: target.targetSeq,
      });
      cleanupView = h.destroy;
      updateView = h.update;
    } else if (currentRoute.section === "nodes") {
      const tab = currentRoute.query.get("tab");
      const initialTab = tab === "matrix" || tab === "arbiter" ? tab : "pool";
      const h = mountNodesView(workspaceInner, ctx, currentRoute.param, initialTab);
      updateView = h.update;
    }
  };

  const unsubscribeStore = ctx.store.subscribe(() => {
    if (disposed) return;
    renderChrome();
    updateView?.();
    updateDrawer?.();
  });

  // 全局快捷键（IME 组字期间与模态框开启期间安全守卫）
  const onKeydown = (ev: KeyboardEvent) => {
    if (ev.isComposing || hasOpenModal()) return;
    const tag = (ev.target as HTMLElement | null)?.tagName;
    const typing = tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT";

    if ((ev.metaKey || ev.ctrlKey) && ev.key.toLowerCase() === "k") {
      ev.preventDefault();
      palette.open();
      return;
    }
    if (ev.key === "Escape") {
      palette.close();
      closeDrawer(false);
      return;
    }
    if (typing) return;

    if (ev.key === "[") {
      ev.preventDefault();
      ctx.toggleRail();
      return;
    }
    if (ev.key === "g") {
      pendingG = true;
      window.clearTimeout(pendingGTimer);
      pendingGTimer = window.setTimeout(() => {
        pendingG = false;
      }, 900);
      return;
    }
    if (pendingG) {
      pendingG = false;
      const map: Record<string, string> = {
        o: "/overview",
        m: "/map",
        b: "/board",
        c: "/board",
        a: "/agents",
        r: "/rooms",
        f: "/forums",
        n: "/nodes",
      };
      if (map[ev.key]) {
        ev.preventDefault();
        navigate(map[ev.key]);
      }
    }
  };
  window.addEventListener("keydown", onKeydown);

  const onPopstate = () => {
    currentRoute = parseRoute(window.location.pathname, window.location.search);
    renderChrome();
    mountActiveRoute();
  };
  if (!useMemoryRouter) {
    window.addEventListener("popstate", onPopstate);
  }

  shell.append(rail, topbar, workspace, drawer, statusbar);
  clearChildren(root);
  root.append(shell, palette.element, toastHost.element);

  renderChrome();
  mountActiveRoute();

  if (!opts.disableStreams) {
    ctx.startStreams();
    void ctx.refreshAll();
  }

  return {
    navigate,
    refreshAll: () => ctx.refreshAll(),
    getActiveSwarmId: () => ctx.store.get().activeSwarmId ?? undefined,
    dispose: () => {
      if (disposed) return;
      disposed = true;
      unsubscribeStore();
      window.removeEventListener("keydown", onKeydown);
      if (!useMemoryRouter) {
        window.removeEventListener("popstate", onPopstate);
      }
      window.clearTimeout(pendingGTimer);
      cleanupView?.();
      cleanupDrawer?.();
      ctx.dispose();
    },
  };
}

if (typeof document !== "undefined" && typeof document.getElementById === "function") {
  const autoMount = () => {
    const elRoot = document.getElementById("app-root");
    if (!elRoot || elRoot.getAttribute?.("data-desktop-shell") === "true") return;
    mountConsoleApp({ root: elRoot });
  };
  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", autoMount);
  } else {
    autoMount();
  }
}
