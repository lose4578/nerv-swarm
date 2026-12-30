// Cmd/Ctrl+K 全局命令面板：导航 7 大视图、实体直达、规范 NERV URI 一键展开与快捷动作。

import { tryParseNervURI } from "@nerv/api-client";
import {
  formatId,
  resolveRefRoute,
  resolveSwarmDisplayName,
  resolveSwarmSubtitle,
} from "@nerv/ui-core";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";

interface PaletteItem {
  readonly group: "导航" | "动作" | "引用";
  readonly title: string;
  readonly hint: string;
  readonly run: () => void;
}

export function createCommandPalette(
  ctx: AppContext,
  actions: {
    readonly onCreateSwarm: () => void;
  },
): {
  readonly element: HTMLElement;
  readonly open: () => void;
  readonly close: () => void;
} {
  const backdrop = el("div", {
    class: "modal-backdrop palette-backdrop hidden",
    role: "dialog",
    "aria-modal": "true",
    "data-palette": "true",
  });
  const box = el("div", { class: "modal-box palette-box" });
  const input = el("input", {
    type: "text",
    class: "palette-input",
    placeholder: "搜索视图、Swarm、Agent、Room、或粘贴 artifact:// / msg:// / mem:// / room:// / forum:// URI…",
  }) as HTMLInputElement;
  const list = el("div", { class: "palette-list" });

  box.append(input, list);
  backdrop.appendChild(box);

  let items: PaletteItem[] = [];
  let selectedIdx = 0;

  const close = () => {
    backdrop.classList.add("hidden");
  };

  backdrop.addEventListener("mousedown", (ev) => {
    if (ev.target === backdrop) close();
  });

  const buildItems = (query: string): PaletteItem[] => {
    const raw = query.trim();
    const q = raw.toLowerCase();
    const st = ctx.store.get();
    const out: PaletteItem[] = [];

    // 规范 NERV URI 直达与抽屉展开
    const parsedUri = tryParseNervURI(raw);
    if (parsedUri) {
      out.push({
        group: "引用",
        title: `抽屉展开：${parsedUri.raw}`,
        hint: `${parsedUri.scheme}:// drawer`,
        run: () => {
          close();
          ctx.openRefDrawer(parsedUri.raw);
        },
      });
      const route = resolveRefRoute(parsedUri.raw, { swarmId: st.activeSwarmId ?? undefined });
      if (route && parsedUri.scheme !== "artifact") {
        out.push({
          group: "引用",
          title: `${route.label}：${parsedUri.raw}`,
          hint: route.path,
          run: () => {
            close();
            ctx.navigate(route.path);
          },
        });
      }
    }

    const navDefs: Array<[string, string, string]> = [
      ["总览指挥台 Overview", "/overview", "g o"],
      ["蜂群图谱与集群拓扑 Swarm Map", "/map", "g m"],
      ["主对话与消息板 Board / Chat", "/board", "g b / g c"],
      ["Agents 成员与工作树 Diff", "/agents", "g a"],
      ["异步会议室与盲评 Rooms & Debate", "/rooms", "g r"],
      ["异步论坛与项目活记忆 Forums & Memory", "/forums", "g f"],
      ["节点算力池与 Arbiter Nodes", "/nodes", "g n"],
    ];

    for (const [title, path, hint] of navDefs) {
      out.push({
        group: "导航",
        title,
        hint,
        run: () => {
          close();
          ctx.navigate(path);
        },
      });
    }

    out.push(
      {
        group: "动作",
        title: "新建蜂群 (Start Swarm)",
        hint: "POST /v1/swarms",
        run: () => {
          close();
          actions.onCreateSwarm();
        },
      },
      {
        group: "动作",
        title: "后端连接配置 (URL / Token)",
        hint: "connection",
        run: () => {
          close();
          ctx.openConnectModal();
        },
      },
      {
        group: "动作",
        title: "刷新全量快照",
        hint: "GET /v1/status",
        run: () => {
          close();
          void ctx.refreshAll();
        },
      },
      {
        group: "动作",
        title: st.theme === "dark" ? "切换为骨白亮色主题" : "切换为暖石墨暗色主题",
        hint: "theme toggle",
        run: () => {
          close();
          ctx.setTheme(st.theme === "dark" ? "light" : "dark");
        },
      },
    );

    for (const sw of st.swarms) {
      const displayName = resolveSwarmDisplayName(sw.id, st);
      const subtitle = resolveSwarmSubtitle(sw.id, st);
      out.push({
        group: "导航",
        title: `消息板 · ${displayName}${subtitle ? ` (${subtitle})` : ""}`,
        hint: `/board/${formatId(sw.id)}`,
        run: () => {
          close();
          ctx.navigate(`/board/${encodeURIComponent(sw.id)}`);
        },
      });
      out.push({
        group: "导航",
        title: `蜂群图谱 · ${displayName}`,
        hint: `/map/${formatId(sw.id)}`,
        run: () => {
          close();
          ctx.navigate(`/map/${encodeURIComponent(sw.id)}`);
        },
      });
    }

    for (const ag of st.swarmDetail?.agents ?? []) {
      out.push({
        group: "导航",
        title: `Agent · ${ag.name} (${ag.harness})`,
        hint: `${ag.state} · Diff`,
        run: () => {
          close();
          ctx.navigate(`/agents/${encodeURIComponent(ag.name)}`);
        },
      });
    }

    for (const rm of st.rooms) {
      out.push({
        group: "导航",
        title: `会议室 · ${rm.topic}`,
        hint: `${rm.mode} · ${rm.status}`,
        run: () => {
          close();
          ctx.navigate(`/rooms/${encodeURIComponent(rm.id)}`);
        },
      });
    }

    for (const th of st.forumThreads.slice(0, 12)) {
      out.push({
        group: "导航",
        title: `论坛 · ${th.title}`,
        hint: `${th.category} · ${th.reply_count} 回复`,
        run: () => {
          close();
          ctx.navigate(`/forums/${encodeURIComponent(th.id)}`);
        },
      });
    }

    if (!q) return out.slice(0, 18);
    return out
      .filter(
        (it) =>
          it.title.toLowerCase().includes(q) ||
          it.hint.toLowerCase().includes(q) ||
          it.group.includes(q),
      )
      .slice(0, 20);
  };

  const renderList = () => {
    clearChildren(list);
    if (items.length === 0) {
      list.appendChild(el("div", { class: "empty-state" }, "无匹配命令或实体"));
      return;
    }
    items.forEach((item, idx) => {
      const btn = el(
        "button",
        {
          type: "button",
          class: idx === selectedIdx ? "palette-item selected" : "palette-item",
        },
        el("span", undefined, el("span", { class: "caps mr-8" }, item.group), item.title),
        el("span", { class: "mono muted" }, item.hint),
      );
      btn.addEventListener("click", () => item.run());
      list.appendChild(btn);
    });
  };

  input.addEventListener("input", () => {
    items = buildItems(input.value);
    selectedIdx = 0;
    renderList();
  });

  input.addEventListener("keydown", (ev) => {
    if (ev.isComposing) return;
    if (ev.key === "Escape") {
      ev.preventDefault();
      close();
    } else if (ev.key === "ArrowDown") {
      ev.preventDefault();
      if (items.length > 0) {
        selectedIdx = (selectedIdx + 1) % items.length;
        renderList();
      }
    } else if (ev.key === "ArrowUp") {
      ev.preventDefault();
      if (items.length > 0) {
        selectedIdx = (selectedIdx - 1 + items.length) % items.length;
        renderList();
      }
    } else if (ev.key === "Enter") {
      ev.preventDefault();
      items[selectedIdx]?.run();
    }
  });

  const open = () => {
    input.value = "";
    items = buildItems("");
    selectedIdx = 0;
    renderList();
    backdrop.classList.remove("hidden");
    if (typeof input.focus === "function") input.focus();
  };

  return { element: backdrop, open, close };
}
