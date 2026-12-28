// Nerv Web Console 一等公民主入口（NERV Instrument v2 × 9 态反射弧 × 七大模块 × 零 innerHTML / 零内联 style）。

import { EvidenceLevel, StopPhase, type NervClients } from "@nerv/sdk-ts";
import type { NervV1Alpha1Clients } from "@nerv/sdk-ts/v1alpha1";
import {
  applyInboxList,
  applyInboxUpdate,
  applyMissedEvents,
  applySummaryEvent,
  computePulseTone,
  countPendingMyProposals,
  formatBarrierSummary,
  isOpenInboxCard,
  isStopStateSyncCompleteBadge,
  parseStopStateSummaryBadge,
  pushPulseSample,
  resolveSwarmDisplayName,
} from "@nerv/ui-core";
import { renderCardApprovalAction } from "./components/card-approval";
import { icon, type IconName } from "./components/icons";
import { hasOpenModal } from "./components/modal";
import { renderPulseTrace, syncTcbSignLinks } from "./components/primitives";
import {
  computeReflexArcSpec,
  renderReflexArcButton,
  syncFaviconAndTitle,
} from "./components/reflex-arc";
import {
  createAppContext,
  type AppContext,
  type DrawerRequest,
  type StopGateScope,
  type ToastNotice,
} from "./context";
import { clearChildren, el } from "./dom";
import { checkAuthAndPromptIfNeeded, logoutSession, openTokenLoginModal } from "./shell/auth-gate";
import { createCommandPalette } from "./shell/palette";
import {
  parseRoute,
  parseRouteTarget,
  SECTION_TITLES,
  type NavSection,
  type RouteMatch,
} from "./shell/router";
import { createStopGateModal } from "./shell/stop-gate";
import { createToastHost } from "./shell/toasts";
import { mountAgentsView } from "./views/agents";
import { mountChatView, openQuickOperatorDrawer } from "./views/chat";
import { mountForumsView } from "./views/forums";
import { mountGovernanceView } from "./views/governance";
import { mountInboxView, renderInboxPrimaryAction } from "./views/inbox";
import { mountNodesView } from "./views/nodes";
import { renderOverviewView } from "./views/overview";
import { openQuickStartDrawer } from "./views/quick-start";
import { mountRoomsView } from "./views/rooms";
import { mountSwarmMapView } from "./views/swarm-map";

export interface NavItemDef {
  readonly section: NavSection;
  readonly path: string;
  readonly label: string;
  readonly icon: IconName;
}

export interface NavGroupDef {
  readonly id: "workspace" | "cluster";
  readonly title: string;
  readonly items: readonly NavItemDef[];
}

/** 侧栏视觉分组：工作台（高频协作）+ 集群与治理（基础设施与主权治理），完整保留全部 9 条路由与快捷键。 */
export const NAV_GROUPS: readonly NavGroupDef[] = [
  {
    id: "workspace",
    title: "工作台",
    items: [
      { section: "overview", path: "/overview", label: "总览", icon: "overview" },
      { section: "map", path: "/map", label: "蜂群图谱", icon: "map" },
      { section: "chat", path: "/chat", label: "对话", icon: "chat" },
      { section: "agents", path: "/agents", label: "Agents", icon: "agents" },
      { section: "inbox", path: "/inbox", label: "收件箱", icon: "inbox" },
    ],
  },
  {
    id: "cluster",
    title: "集群与治理",
    items: [
      { section: "nodes", path: "/nodes", label: "节点", icon: "nodes" },
      { section: "rooms", path: "/rooms", label: "会议室", icon: "rooms" },
      { section: "forums", path: "/forums", label: "论坛", icon: "forums" },
      { section: "governance", path: "/governance/proposals", label: "治理", icon: "governance" },
    ],
  },
];

const NAV_ITEMS: readonly NavItemDef[] = NAV_GROUPS.flatMap((g) => g.items);

/** 构造对话视图规范路径，确保侧栏切群/切任务看板/切图谱标签后 URL、面包屑与顶栏 STOP 单源同步。 */
export function buildChatRoutePath(swarmId: string, dmPeer = "", tab = ""): string {
  const sid = swarmId.trim();
  if (!sid) return "/chat";
  const peer = dmPeer.trim();
  if (peer) {
    return `/chat/${encodeURIComponent(sid)}/dm/${encodeURIComponent(peer)}`;
  }
  if (tab === "graph" || tab === "tasks") {
    return `/chat/${encodeURIComponent(sid)}?tab=${tab}`;
  }
  return `/chat/${encodeURIComponent(sid)}`;
}

/** 单源解析顶栏 Emergency STOP 默认作用域（优先对齐当前会话实时选中的 Swarm）。 */
export function resolveTopbarStopScope(route: RouteMatch, activeChatSwarmId = ""): StopGateScope {
  if (route.section === "agents" && route.param) {
    return { kind: "agent", targetId: route.param };
  }
  if (route.section === "chat") {
    const sid = (activeChatSwarmId || route.param || "").trim();
    return sid ? { kind: "swarm", targetId: sid } : { kind: "global" };
  }
  if (route.section === "map" && route.param) {
    return { kind: "swarm", targetId: route.param };
  }
  if (route.section === "nodes" && route.param) {
    return { kind: "node", targetId: route.param };
  }
  return { kind: "global" };
}

export interface ConsoleAppMountOptions {
  readonly origin?: string;
  readonly clients?: NervClients;
  readonly v1alpha1?: NervV1Alpha1Clients;
  readonly disableStreams?: boolean;
  /** 嵌入 Tauri 桌面外壳时启用：按父容器高度铺满，不强占 100vh。 */
  readonly embedded?: boolean;
  /** 仅在内存维护 SPA 路由，不改写浏览器地址栏（适合 Tauri WebView 宿主）。 */
  readonly useMemoryRouter?: boolean;
  readonly initialPath?: string;
}

export function mountConsoleApp(
  rootOverride?: HTMLElement,
  opts: ConsoleAppMountOptions = {},
): { destroy: () => void; ctx: AppContext } | undefined {
  const root = rootOverride ?? document.getElementById("app-root");
  if (!root) return undefined;

  let currentRoute: RouteMatch = opts.useMemoryRouter
    ? parseRoute(opts.initialPath ?? "/overview", "")
    : parseRoute(window.location.pathname, window.location.search);
  let activeChatSwarmId = currentRoute.section === "chat" ? currentRoute.param || "" : "";
  let authNeedsLogin = false;
  let hasAuthSession = false;
  let streamsStarted = false;
  let cleanupView: (() => void) | undefined;
  let updateView: (() => void) | undefined;
  let cleanupDrawer: (() => void) | undefined;
  let updateDrawer: (() => void) | undefined;
  let drawerPinned = false;
  let pendingG = false;
  let pendingGTimer = 0;
  let lastWaitingCount = 0;
  let closingApplied = false;
  let closingTimer = 0;
  let inboxSyncTimer = 0;
  let appDisposed = false;
  let lastSyncedTcbOrigin = "";
  let l1SummaryAbort: AbortController | null = null;
  let l1BeaconsAbort: AbortController | null = null;
  let summaryReconnectTimer = 0;
  let beaconsReconnectTimer = 0;
  let lastRailSig = "";
  let lastTopbarSig = "";
  let lastStatusbarSig = "";

  // 壳层 DOM 骨架
  const shell = el("div", { class: opts.embedded ? "shell shell-embedded" : "shell" });
  const rail = el("nav", { class: "rail", "aria-label": "主导航" });
  const topbar = el("header", { class: "topbar" });
  const resyncSlot = el("div");
  const workspaceInner = el("div", { class: "full-h" });
  const workspace = el("main", { class: "workspace" }, resyncSlot, workspaceInner);
  const drawer = el("aside", { class: "drawer hidden", "aria-label": "详情抽屉" });
  const drawerResizer = el("div", { class: "drawer-resizer" });
  const drawerHeader = el("div", { class: "drawer-header" });
  const drawerBody = el("div", { class: "drawer-body" });
  drawer.append(drawerResizer, drawerHeader, drawerBody);

  const statusbar = el("footer", { class: "statusbar" });

  let stopGate!: ReturnType<typeof createStopGateModal>;
  let palette!: ReturnType<typeof createCommandPalette>;
  let ctx!: AppContext;

  const toastCtrl = createToastHost({
    getTcbOrigin: () => ctx.store.get().tcbOrigin,
    getEvidenceLevel: (opId) => ctx.ledger.get(opId)?.evidenceLevel,
    onLookupOp: (opKey) => void ctx.lookupOp(opKey),
    renderCardAction: (cardId, onDone) =>
      renderCardApprovalAction(ctx, { cardId, label: "前往签字", compact: true, onDone }),
  });
  const toastHost = toastCtrl.element;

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
    drawerBody.classList.remove("drawer-flush");

    const pinBtn = el(
      "button",
      { type: "button", class: drawerPinned ? "btn btn-primary btn-sm" : "btn btn-ghost btn-sm", title: "钉住抽屉" },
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
    const qIdx = path.indexOf("?");
    const pathname = qIdx >= 0 ? path.slice(0, qIdx) : path;
    const search = qIdx >= 0 ? path.slice(qIdx) : "";
    if (!opts.useMemoryRouter && window.location.pathname + window.location.search !== path) {
      window.history.pushState({}, "", path);
    }
    currentRoute = opts.useMemoryRouter
      ? parseRoute(pathname, search)
      : parseRoute(window.location.pathname, window.location.search);
    activeChatSwarmId = currentRoute.section === "chat" ? currentRoute.param || "" : "";
    if (!drawerPinned) closeDrawer(true);
    renderChrome();
    mountActiveRoute();
  };

  const syncChatContext = (swarmId: string, dmPeer = "", tab = "") => {
    if (currentRoute.section !== "chat") return;
    const nextSwarmId = swarmId.trim();
    if (!nextSwarmId) return;
    activeChatSwarmId = nextSwarmId;
    const nextPath = buildChatRoutePath(nextSwarmId, dmPeer, tab);
    if (!opts.useMemoryRouter && window.location.pathname + window.location.search !== nextPath) {
      window.history.replaceState({}, "", nextPath);
    }
    const qIdx = nextPath.indexOf("?");
    const pathnameOnly = qIdx >= 0 ? nextPath.slice(0, qIdx) : nextPath;
    const searchOnly = qIdx >= 0 ? nextPath.slice(qIdx) : "";
    currentRoute = parseRoute(pathnameOnly, searchOnly);
    renderTopbar();
  };

  const syncForumRoute = (nextPath: string) => {
    if (currentRoute.section !== "forums") return;
    if (!opts.useMemoryRouter && window.location.pathname + window.location.search !== nextPath) {
      window.history.replaceState({}, "", nextPath);
    }
    const qIdx = nextPath.indexOf("?");
    const pathnameOnly = qIdx >= 0 ? nextPath.slice(0, qIdx) : nextPath;
    const searchOnly = qIdx >= 0 ? nextPath.slice(qIdx) : "";
    currentRoute = parseRoute(pathnameOnly, searchOnly);
    renderTopbar();
  };

  ctx = createAppContext({
    navigate,
    openDrawer,
    closeDrawer: () => closeDrawer(true),
    openStopGate: (scope?: StopGateScope) => stopGate.open(scope),
    openPalette: () => palette.open(),
    openQuickOperator: () => openQuickOperatorDrawer(ctx),
    onToast: (t: ToastNotice) => toastCtrl.push(t),
    origin: opts.origin,
    clients: opts.clients,
    v1alpha1: opts.v1alpha1,
  });
  toastCtrl.attachStore(ctx.store);
  lastSyncedTcbOrigin = ctx.store.get().tcbOrigin;

  stopGate = createStopGateModal(ctx);
  palette = createCommandPalette(ctx);

  // 抽屉宽度拖拽（CSSOM 动态宽度，零内联 style 属性）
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

  const openReflexInboxDrawer = () => {
    const renderReflexBody = (body: HTMLElement) => {
      clearChildren(body);
      const st = ctx.store.get();
      const cards = st.dashboard.inboxItems.filter(isOpenInboxCard);
      if (cards.length === 0) {
        body.appendChild(el("div", { class: "muted text-12" }, "当前无待签卡片。"));
        return;
      }
      for (const it of cards) {
        body.appendChild(
          el(
            "div",
            { class: "panel panel-body inline-bar row-between" },
            el(
              "div",
              undefined,
              el("div", { class: "mono" }, it.card!.actionType),
              el(
                "div",
                { class: "muted mono text-11" },
                `${it.card!.authorityName || it.card!.authorityId} · ${it.card!.cardId}`,
              ),
            ),
            renderInboxPrimaryAction(ctx, it),
          ),
        );
      }
    };

    const st0 = ctx.store.get();
    const cards0 = st0.dashboard.inboxItems.filter(isOpenInboxCard);
    if (cards0.length === 0) {
      navigate("/inbox");
      return;
    }
    openDrawer({
      title: `等待你处理 (${st0.dashboard.pendingCardsTotal} 张待签卡)`,
      badge: "NEEDS YOU",
      render: renderReflexBody,
      onStoreUpdate: renderReflexBody,
    });
  };

  const renderRail = () => {
    const st = ctx.store.get();
    shell.classList.toggle("rail-expanded", st.railExpanded);
    drawer.style.setProperty("width", `${st.drawerWidth}px`);

    const baseSpec = computeReflexArcSpec(st, false);
    if (lastWaitingCount > 0 && baseSpec.waitingCount === 0 && st.connection === "live") {
      closingApplied = true;
      window.clearTimeout(closingTimer);
      closingTimer = window.setTimeout(() => {
        closingApplied = false;
        renderRail();
      }, 360);
    }
    lastWaitingCount = baseSpec.waitingCount;
    const arcSpec = closingApplied ? computeReflexArcSpec(st, true) : baseSpec;
    syncFaviconAndTitle(arcSpec);

    const pendingProposals = countPendingMyProposals(st);
    const railSig = [
      st.railExpanded ? "1" : "0",
      st.theme,
      currentRoute.section,
      st.dashboard.pendingCardsTotal,
      pendingProposals,
      arcSpec.mode,
      arcSpec.waitingCount,
      arcSpec.ariaLabel,
      closingApplied ? "1" : "0",
    ].join("|");
    if (railSig === lastRailSig && rail.childElementCount > 0) return;
    lastRailSig = railSig;

    clearChildren(rail);
    rail.appendChild(
      el(
        "div",
        { class: "rail-brand" },
        renderReflexArcButton(arcSpec, openReflexInboxDrawer),
        st.railExpanded ? el("span", undefined, "NERV") : null,
      ),
    );

    const nav = el("div", { class: "rail-nav" });
    void NAV_ITEMS;

    for (const group of NAV_GROUPS) {
      const groupEl = el(
        "div",
        { class: "rail-group", "data-rail-group": group.id },
        el("div", { class: "rail-group-title", title: group.title }, group.title),
      );
      for (const item of group.items) {
        const badgeCount =
          item.section === "inbox"
            ? st.dashboard.pendingCardsTotal
            : item.section === "governance"
              ? pendingProposals
              : 0;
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
      { type: "button", class: "rail-item", title: "切换暖石墨 / 骨白主题" },
      icon("theme", 16),
      el("span", { class: "rail-label" }, st.theme === "dark" ? "骨白纸面" : "暖石墨暗色"),
    );
    themeBtn.addEventListener("click", () => void ctx.setTheme(st.theme === "dark" ? "light" : "dark"));

    const expandBtn = el(
      "button",
      { type: "button", class: "rail-item", title: "展开/收起导航 ([)" },
      icon("sidebar", 16),
      el("span", { class: "rail-label" }, "收起导航"),
    );
    expandBtn.addEventListener("click", () => void ctx.toggleRail());

    rail.append(nav, el("div", { class: "rail-footer" }, themeBtn, expandBtn));
  };

  const resolveBreadcrumbParam = (): string => {
    const st = ctx.store.get();
    if (currentRoute.section === "chat") {
      const sid = (activeChatSwarmId || currentRoute.param || "").trim();
      return sid ? resolveSwarmDisplayName(sid, st) : "";
    }
    if (currentRoute.section === "map" && currentRoute.param) {
      return resolveSwarmDisplayName(currentRoute.param, st);
    }
    if (currentRoute.section === "agents" && currentRoute.param) {
      const hit = st.agents.find(
        (a) => a.agentId === currentRoute.param || a.name === currentRoute.param,
      );
      return hit?.name || currentRoute.param;
    }
    if (currentRoute.section === "forums") {
      if (currentRoute.param === "global") return "全局论坛";
      if (currentRoute.param === "project") {
        const pid = currentRoute.subParam || "";
        const proj = st.projects.find((p) => p.projectId === pid);
        return proj?.name?.trim() || pid || "项目论坛";
      }
      return "全部";
    }
    return currentRoute.param || "";
  };

  const renderTopbar = () => {
    const st = ctx.store.get();
    const crumbParam = resolveBreadcrumbParam();
    const tone = computePulseTone(st);
    const topbarSig = [
      currentRoute.section,
      crumbParam,
      tone,
      st.connection,
      st.pulseBins.join(","),
      st.nodes.length,
      st.dashboard.swarms.length,
      st.agents.length,
      st.stopPhase,
      st.stopEpoch.toString(),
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
      crumbParam
        ? el(
            "span",
            {
              class:
                currentRoute.section === "chat" || currentRoute.section === "map"
                  ? "fg2"
                  : "mono fg2",
              "data-topbar-crumb-param": "true",
            },
            crumbParam,
          )
        : null,
    );

    const pulseBox = el(
      "button",
      { type: "button", class: "pulse-box", title: "集群实时脉冲（点击返回总览）" },
      renderPulseTrace(st.pulseBins, tone, st.connection === "disconnected"),
      el(
        "span",
        { class: "pulse-stats" },
        `${st.nodes.length} nodes · ${st.dashboard.swarms.length} swarms · ${st.agents.length} agents`,
      ),
    );
    pulseBox.addEventListener("click", () => navigate("/overview"));

    const quickStartBtn = el(
      "button",
      {
        type: "button",
        class: "btn btn-primary btn-sm",
        title: "一键开干：启动领路 Agent 并直接进入对话",
        "data-topbar-action": "quick-start",
      },
      icon("launch", 13),
      "一键开干",
    );
    quickStartBtn.addEventListener("click", () => openQuickStartDrawer(ctx));

    const cmdBtn = el(
      "button",
      { type: "button", class: "cmd-trigger" },
      icon("search", 13),
      "命令",
      el("span", { class: "kbd" }, "⌘K"),
    );
    cmdBtn.addEventListener("click", () => palette.open());

    const opBtn = el("button", { type: "button", class: "btn btn-sm", title: "主控快捷对话 (⌘J)" }, icon("operator", 13), "主控");
    opBtn.addEventListener("click", () => openQuickOperatorDrawer(ctx));

    const isStopped =
      st.stopPhase === StopPhase.STOPPED ||
      st.stopPhase === StopPhase.STOPPING ||
      st.stopPhase === StopPhase.STOP_REQUESTED ||
      st.stopPhase === StopPhase.PARTIAL;
    const stopLabel =
      st.stopPhase === StopPhase.PARTIAL
        ? `PARTIAL · e#${st.stopEpoch.toString()}`
        : st.stopPhase === StopPhase.STOP_REQUESTED
          ? `STOP_REQUESTED · e#${st.stopEpoch.toString()}`
          : isStopped
            ? `STOPPED · e#${st.stopEpoch.toString()}`
            : "STOP";
    const stopBtn = el(
      "button",
      {
        type: "button",
        class: isStopped ? "stop-trigger active-stopped" : "stop-trigger",
        title: "Emergency STOP 安全门 (⌘⇧.)",
      },
      el("span", { class: "stop-sq" }),
      stopLabel,
    );
    stopBtn.addEventListener("click", () => {
      stopGate.open(resolveTopbarStopScope(currentRoute, activeChatSwarmId));
    });

    topbar.append(
      el("div", { class: "topbar-left" }, crumb),
      el("div", { class: "topbar-center" }, pulseBox),
      el("div", { class: "topbar-right" }, quickStartBtn, cmdBtn, opBtn, stopBtn),
    );
  };

  const renderStatusbar = () => {
    const st = ctx.store.get();
    const barrierSummary = formatBarrierSummary(st.dashboard.scopeBarriers);
    const statusSig = [
      st.connection,
      barrierSummary,
      st.authorityName,
      st.authorityId,
      st.principal?.ownerId || "",
      st.principal?.subjectId || "",
      authNeedsLogin ? "1" : "0",
      hasAuthSession ? "1" : "0",
      st.protocolVersion,
      st.localTrustOnly ? "1" : "0",
      st.dashboard.needsResync ? "1" : "0",
      st.dashboard.resyncReason || "",
    ].join("|");
    if (statusSig === lastStatusbarSig && statusbar.childElementCount > 0) return;
    lastStatusbarSig = statusSig;
    clearChildren(statusbar);
    const connText =
      st.connection === "live"
        ? "● 已连接"
        : st.connection === "resyncing"
          ? "◔ 重同步中"
          : st.connection === "connecting"
            ? "○ 连接中"
            : "✕ 已断开（STOP/撤权仍可用）";

    const loginBtn = authNeedsLogin
      ? (() => {
          const b = el("button", { type: "button", class: "btn btn-signal btn-sm" }, "令牌登录");
          b.addEventListener("click", () => {
            void openTokenLoginModal(ctx, {
              required: true,
              onAuthStateChange: (needs, sessionActive) => {
                authNeedsLogin = needs;
                if (sessionActive !== undefined) hasAuthSession = sessionActive;
                renderStatusbar();
              },
            }).then((ok) => {
              if (ok) startLiveData();
            });
          });
          return b;
        })()
      : hasAuthSession
        ? (() => {
            const b = el(
              "button",
              { type: "button", class: "btn btn-ghost btn-sm", "data-auth-action": "logout" },
              "登出",
            );
            b.addEventListener("click", () => {
              void logoutSession(ctx, {
                onLoggedOut: () => stopLiveData(),
                onAuthStateChange: (needs, sessionActive) => {
                  if (appDisposed) return;
                  authNeedsLogin = needs;
                  if (sessionActive !== undefined) hasAuthSession = sessionActive;
                  renderStatusbar();
                },
              }).then((ok) => {
                if (ok) startLiveData();
              });
            });
            return b;
          })()
        : null;

    statusbar.append(
      el(
        "div",
        { class: "statusbar-group" },
        el("span", { class: "statusbar-item" }, connText),
        el("span", { class: "statusbar-item" }, barrierSummary),
        el("span", { class: "statusbar-item" }, `authority ${st.authorityName || st.authorityId || "—"}`),
        el("span", { class: "statusbar-item" }, `you ${st.principal?.ownerId || st.principal?.subjectId || "—"}`),
      ),
      el(
        "div",
        { class: "statusbar-group" },
        loginBtn,
        el("span", { class: "statusbar-item" }, st.protocolVersion),
        st.localTrustOnly ? el("span", { class: "trust-pill" }, "⚠ LOCAL_TRUST_ONLY") : null,
      ),
    );

    clearChildren(resyncSlot);
    if (st.dashboard.needsResync) {
      resyncSlot.appendChild(
        el(
          "div",
          { class: "banner-resync", role: "alert" },
          `⚠ 流订阅触发 MissedEvents（${st.dashboard.resyncReason}），正在刷新服务端权威快照…`,
        ),
      );
    }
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
      currentRoute.section === "chat" || currentRoute.section === "map",
    );

    if (currentRoute.section === "overview") {
      renderOverviewView(workspaceInner, ctx);
      updateView = () => renderOverviewView(workspaceInner, ctx);
    } else if (currentRoute.section === "map") {
      const handle = mountSwarmMapView(workspaceInner, ctx, currentRoute.param);
      cleanupView = handle.destroy;
      updateView = handle.update;
    } else if (currentRoute.section === "chat") {
      const target = parseRouteTarget(currentRoute.query);
      const handle = mountChatView(workspaceInner, ctx, {
        swarmId: currentRoute.param,
        dmPeer: currentRoute.subParam,
        initialTab: currentRoute.query.get("tab") || undefined,
        targetSeq: target.targetSeq,
        targetUri: target.targetUri,
        onContextChange: syncChatContext,
      });
      cleanupView = handle.destroy;
      updateView = handle.update;
    } else if (currentRoute.section === "agents") {
      const handle = mountAgentsView(workspaceInner, ctx, currentRoute.param);
      updateView = handle.update;
    } else if (currentRoute.section === "rooms") {
      const target = parseRouteTarget(currentRoute.query);
      const handle = mountRoomsView(workspaceInner, ctx, currentRoute.param, target);
      cleanupView = handle.destroy;
      updateView = handle.update;
    } else if (currentRoute.section === "forums") {
      const target = parseRouteTarget(currentRoute.query);
      const scopeMode =
        currentRoute.param === "global"
          ? "global"
          : currentRoute.param === "project"
            ? "project"
            : "all";
      const handle = mountForumsView(
        workspaceInner,
        ctx,
        scopeMode,
        currentRoute.subParam,
        currentRoute.query.get("q") || "",
        {
          targetSeq: target.targetSeq,
          targetUri: target.targetUri,
          onRouteSync: syncForumRoute,
        },
      );
      cleanupView = handle.destroy;
      updateView = handle.update;
    } else if (currentRoute.section === "nodes") {
      const v = currentRoute.query.get("view");
      const handle = mountNodesView(
        workspaceInner,
        ctx,
        currentRoute.param,
        v === "topology" || v === "matrix" ? v : "list",
      );
      updateView = handle.update;
    } else if (currentRoute.section === "inbox") {
      const handle = mountInboxView(workspaceInner, ctx);
      updateView = handle.update;
    } else if (currentRoute.section === "governance") {
      const handle = mountGovernanceView(workspaceInner, ctx, currentRoute.param || "proposals");
      updateView = handle.update;
    }
  };

  ctx.store.subscribe((nextState) => {
    const tcbOriginChanged = nextState.tcbOrigin !== lastSyncedTcbOrigin;
    lastSyncedTcbOrigin = nextState.tcbOrigin;
    renderChrome();
    updateView?.();
    if (updateDrawer) updateDrawer();
    if (tcbOriginChanged) {
      for (const host of [drawerBody, stopGate.element, workspaceInner]) {
        syncTcbSignLinks(host, nextState.tcbOrigin);
      }
    }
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
    if ((ev.metaKey || ev.ctrlKey) && ev.key.toLowerCase() === "j") {
      ev.preventDefault();
      openQuickOperatorDrawer(ctx);
      return;
    }
    if ((ev.metaKey || ev.ctrlKey) && ev.shiftKey && ev.key === ".") {
      ev.preventDefault();
      stopGate.open({ kind: "global" });
      return;
    }
    if (ev.key === "Escape") {
      palette.close();
      stopGate.close();
      closeDrawer(false);
      return;
    }
    if (typing) return;

    if (ev.key === "[") {
      ev.preventDefault();
      void ctx.toggleRail();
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
        c: "/chat",
        a: "/agents",
        r: "/rooms",
        f: "/forums",
        n: "/nodes",
        i: "/inbox",
        g: "/governance/proposals",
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
    activeChatSwarmId = currentRoute.section === "chat" ? currentRoute.param || "" : "";
    renderChrome();
    mountActiveRoute();
  };
  if (!opts.useMemoryRouter) {
    window.addEventListener("popstate", onPopstate);
  }

  const syncInboxSnapshot = () => {
    if (appDisposed) return;
    void ctx.clients.inbox
      .listInbox({ clientId: ctx.clientId })
      .then((res) => {
        if (appDisposed) return;
        ctx.store.update((prev) => ({
          ...prev,
          dashboard: applyInboxList(prev.dashboard, res),
        }));
      })
      .catch(() => {
        // 下次流更新或定时刷新自动补齐
      });
  };

  const scheduleInboxSync = () => {
    window.clearTimeout(inboxSyncTimer);
    inboxSyncTimer = window.setTimeout(syncInboxSnapshot, 250);
  };

  // L1 实时摘要流：直接信任服务端权威事件与 stop_state:* 回放，断流后指数退避重连并刷新快照
  const startSummaryStream = (backoffMs = 1000) => {
    l1SummaryAbort?.abort();
    window.clearTimeout(summaryReconnectTimer);
    const ac = new AbortController();
    l1SummaryAbort = ac;

    void (async () => {
      let receivedAny = false;
      try {
        for await (const frame of ctx.clients.stream.watchMeshSummary(
          {
            clientId: ctx.clientId,
            afterBarriers: Object.values(ctx.store.get().dashboard.scopeBarriers),
          },
          { signal: ac.signal },
        )) {
          if (ac.signal.aborted) return;
          receivedAny = true;
          if (frame.frame.case === "initialBarriers") {
            stopGate.onStreamConnected();
            ctx.store.update((prev) => ({ ...prev, connection: "live" }));
            syncInboxSnapshot();
          } else if (frame.frame.case === "summary") {
            const ev = frame.frame.value;
            if (isStopStateSyncCompleteBadge(ev.statusBadge)) {
              stopGate.onStopStateSyncComplete();
            } else {
              const stopSignal = parseStopStateSummaryBadge(ev.statusBadge);
              if (stopSignal) {
                stopGate.onAuthoritativeStopSignal(stopSignal);
              }
            }
            ctx.store.update((prev) => ({
              ...prev,
              connection: "live",
              pulseBins: pushPulseSample(prev.pulseBins, 2),
              dashboard: applySummaryEvent(prev.dashboard, ev),
            }));
          } else if (frame.frame.case === "inboxUpdate") {
            const item = frame.frame.value;
            ctx.store.update((prev) => ({
              ...prev,
              connection: "live",
              pulseBins: pushPulseSample(prev.pulseBins, 2),
              dashboard: applyInboxUpdate(prev.dashboard, item),
            }));
            scheduleInboxSync();
          } else if (frame.frame.case === "missed") {
            const missed = frame.frame.value;
            stopGate.onStreamDisconnected();
            ctx.store.update((prev) => ({
              ...prev,
              connection: "resyncing",
              dashboard: applyMissedEvents(prev.dashboard, missed),
            }));
            await ctx.refreshAll();
            if (!ac.signal.aborted) startSummaryStream(1000);
            return;
          }
        }
      } catch {
        // 断流统一进入下方重连
      }
      if (ac.signal.aborted) return;
      stopGate.onStreamDisconnected();
      ctx.store.update((prev) => ({ ...prev, connection: "disconnected" }));
      const nextBackoff = receivedAny ? 1000 : Math.min(15_000, backoffMs * 2);
      summaryReconnectTimer = window.setTimeout(() => {
        void ctx.refreshAll();
        startSummaryStream(nextBackoff);
      }, backoffMs);
    })();
  };

  const startBeaconsStream = (backoffMs = 1000) => {
    l1BeaconsAbort?.abort();
    window.clearTimeout(beaconsReconnectTimer);
    const ac = new AbortController();
    l1BeaconsAbort = ac;

    void (async () => {
      let receivedAny = false;
      try {
        for await (const frame of ctx.clients.mesh.watchNodeBeacons({}, { signal: ac.signal })) {
          if (ac.signal.aborted) return;
          receivedAny = true;
          if (frame.node?.nodeId) {
            const updated = frame.node;
            ctx.store.update((prev) => {
              const cur = prev.nodes.find((n) => n.nodeId === updated.nodeId);
              if (!cur) {
                return { ...prev, nodes: [...prev.nodes, updated] };
              }
              const merged = {
                ...cur,
                online: updated.online,
                directLatencyMs: updated.directLatencyMs || cur.directLatencyMs,
                relayRegion: updated.relayRegion || cur.relayRegion,
                beacon: updated.beacon ?? cur.beacon,
                ownerId: updated.ownerId || cur.ownerId,
                state: updated.state || cur.state,
                track: updated.track || cur.track,
                nodeStateEpoch:
                  updated.nodeStateEpoch > cur.nodeStateEpoch
                    ? updated.nodeStateEpoch
                    : cur.nodeStateEpoch,
                resourceOwner: updated.resourceOwner || cur.resourceOwner,
                billingPayer: updated.billingPayer || cur.billingPayer,
                allowedSwarms:
                  updated.allowedSwarms.length > 0 ? updated.allowedSwarms : cur.allowedSwarms,
              };
              const sameHarnesses =
                (cur.beacon?.harnesses.length ?? 0) === (merged.beacon?.harnesses.length ?? 0) &&
                (cur.beacon?.harnesses ?? []).every((h, idx) => h === merged.beacon?.harnesses[idx]);
              const sameSwarms =
                cur.allowedSwarms.length === merged.allowedSwarms.length &&
                cur.allowedSwarms.every((s, idx) => s === merged.allowedSwarms[idx]);
              // 若仅心跳时间戳刷新、UI 可见字段完全一致，则跳过 store 广播避免无谓重建 DOM 吞掉点击
              if (
                cur.online === merged.online &&
                cur.directLatencyMs === merged.directLatencyMs &&
                cur.relayRegion === merged.relayRegion &&
                cur.ownerId === merged.ownerId &&
                cur.state === merged.state &&
                cur.track === merged.track &&
                cur.nodeStateEpoch === merged.nodeStateEpoch &&
                cur.resourceOwner === merged.resourceOwner &&
                cur.billingPayer === merged.billingPayer &&
                cur.beacon?.os === merged.beacon?.os &&
                cur.beacon?.arch === merged.beacon?.arch &&
                cur.beacon?.keepsRunningAfterLogout === merged.beacon?.keepsRunningAfterLogout &&
                sameHarnesses &&
                sameSwarms
              ) {
                return prev;
              }
              return {
                ...prev,
                nodes: prev.nodes.map((n) => (n.nodeId === updated.nodeId ? merged : n)),
              };
            });
          }
        }
      } catch {
        // 断流后静默指数退避重连
      }
      if (ac.signal.aborted) return;
      const nextBackoff = receivedAny ? 1000 : Math.min(15_000, backoffMs * 2);
      beaconsReconnectTimer = window.setTimeout(() => startBeaconsStream(nextBackoff), backoffMs);
    })();
  };

  const startLiveData = () => {
    if (appDisposed || streamsStarted) return;
    streamsStarted = true;
    startSummaryStream();
    startBeaconsStream();
    void ctx.refreshAll();
  };

  const stopLiveData = () => {
    streamsStarted = false;
    l1SummaryAbort?.abort();
    l1BeaconsAbort?.abort();
    window.clearTimeout(summaryReconnectTimer);
    window.clearTimeout(beaconsReconnectTimer);
    ctx.store.update((prev) => ({ ...prev, connection: "disconnected" }));
  };

  shell.append(rail, topbar, workspace, drawer, statusbar);
  clearChildren(root);
  root.append(shell, palette.element, stopGate.element, toastHost);

  renderChrome();
  mountActiveRoute();
  if (!opts.disableStreams) {
    if (opts.clients) {
      // 注入自定义/单测客户端时直接启动流，避免对虚拟 origin 发起真实网络 /auth/me 探测
      startLiveData();
    } else {
      void checkAuthAndPromptIfNeeded(ctx, {
        required: true,
        onAuthStateChange: (needs, sessionActive) => {
          if (appDisposed) return;
          authNeedsLogin = needs;
          if (sessionActive !== undefined) hasAuthSession = sessionActive;
          renderStatusbar();
        },
      }).then((authed) => {
        if (authed) startLiveData();
      });
    }
  }
  void EvidenceLevel;

  return {
    ctx,
    destroy: () => {
      appDisposed = true;
      window.removeEventListener("keydown", onKeydown);
      if (!opts.useMemoryRouter) {
        window.removeEventListener("popstate", onPopstate);
      }
      cleanupView?.();
      cleanupDrawer?.();
      stopGate.destroy();
      ctx.dispose();
      l1SummaryAbort?.abort();
      l1BeaconsAbort?.abort();
      window.clearTimeout(pendingGTimer);
      window.clearTimeout(closingTimer);
      window.clearTimeout(inboxSyncTimer);
      window.clearTimeout(summaryReconnectTimer);
      window.clearTimeout(beaconsReconnectTimer);
    },
  };
}

if (typeof document !== "undefined" && typeof document.getElementById === "function") {
  const autoMount = () => {
    const elRoot = document.getElementById("app-root");
    if (!elRoot || elRoot.getAttribute?.("data-desktop-shell") === "true") return;
    mountConsoleApp(elRoot);
  };
  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", autoMount);
  } else {
    autoMount();
  }
}
