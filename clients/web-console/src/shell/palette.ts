// ⌘K 全局命令面板（RFC-0003 §3.5）：导航、等价 nervctl 动作、直接 ResolveRef 引用解析。

import { parseNervURI } from "@nerv/sdk-ts";
import {
  cliAgentAction,
  cliChatCommand,
  cliStopCommandsForNodes,
  formatId,
  isOwnedByPrincipal,
  NERVCTL_NAV_COMMANDS,
  resolveRefRoute,
  resolveSwarmDisplayName,
  resolveSwarmSubtitle,
} from "@nerv/ui-core";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";
import { openQuickStartDrawer } from "../views/quick-start";

interface PaletteItem {
  readonly group: "导航" | "动作" | "引用";
  readonly title: string;
  readonly cliHint: string;
  readonly run: () => void;
}

export function createCommandPalette(ctx: AppContext): {
  element: HTMLElement;
  open: () => void;
  close: () => void;
} {
  const backdrop = el("div", {
    class: "modal-backdrop palette-backdrop hidden",
    role: "dialog",
    "aria-modal": "true",
  });
  const box = el("div", { class: "modal-box palette-box" });
  const input = el("input", {
    type: "text",
    class: "palette-input",
    placeholder: "搜索模块、Swarm、Agent、Room、或粘贴 board:// / artifact:// URI…",
  }) as HTMLInputElement;
  const list = el("div", { class: "palette-list" });
  const previewSlot = el("div", { class: "panel-body" });

  box.append(input, list, previewSlot);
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
    const q = query.trim().toLowerCase();
    const st = ctx.store.get();
    const out: PaletteItem[] = [];

    // 若输入规范 URI，优先提供直达原文与 ResolveRef 预览
    if (/^(?:board|room|forum|artifact):\/\//.test(query.trim())) {
      const uri = query.trim();
      const targetRoute = resolveRefRoute(uri);
      if (targetRoute) {
        out.push({
          group: "引用",
          title: `${targetRoute.label}：${uri}`,
          cliHint: targetRoute.path,
          run: () => {
            close();
            ctx.navigate(targetRoute.path);
          },
        });
      }
      if (!targetRoute?.isScopeOnly) {
        out.push({
          group: "引用",
          title: `解析规范 URI：${uri}`,
          cliHint: "CollabService.ResolveRef",
          run: () => {
            void (async () => {
              clearChildren(previewSlot);
              try {
                parseNervURI(uri);
                const res = await ctx.resolveRefCached(uri);
                previewSlot.appendChild(
                  el(
                    "pre",
                    { class: "md-pre" },
                    res.message
                      ? `${res.message.from}: ${res.message.body}`
                      : res.artifact
                        ? `artifact ${res.artifact.sha256} (${res.artifact.mediaType})`
                        : "已解析（空内容）",
                  ),
                );
              } catch (err) {
                previewSlot.appendChild(
                  el("div", { class: "muted" }, `解析失败：${err instanceof Error ? err.message : String(err)}`),
                );
              }
            })();
          },
        });
      }
    }

    const navDefs: Array<[string, string, string]> = [
      ["总览指挥台 Overview", "/overview", NERVCTL_NAV_COMMANDS.overview],
      ["蜂群图谱 Swarm Map", "/map", "g m · star map"],
      ["主控对话 & 蜂群看板 Chat", "/chat", NERVCTL_NAV_COMMANDS.chat],
      ["Agent 与 L2 遥测 Agents", "/agents", NERVCTL_NAV_COMMANDS.agents],
      ["会议室 & 盲评 Rooms", "/rooms", NERVCTL_NAV_COMMANDS.rooms],
      ["论坛广场 Forums", "/forums", NERVCTL_NAV_COMMANDS.forums],
      ["多节点集群 Nodes & Mesh", "/nodes", NERVCTL_NAV_COMMANDS.nodes],
      ["收件箱 Attention Inbox", "/inbox", NERVCTL_NAV_COMMANDS.inbox],
      ["多签提案 Proposals", "/governance/proposals", NERVCTL_NAV_COMMANDS.proposals],
      ["节点委托 Delegations", "/governance/delegations", NERVCTL_NAV_COMMANDS.delegations],
      ["联邦对端 Peers", "/governance/peers", NERVCTL_NAV_COMMANDS.peers],
      ["设备与安全密钥 Devices & Passkeys", "/governance/devices", "nervctl device list"],
      ["操作查账 Operations", "/governance/operations", NERVCTL_NAV_COMMANDS.operations],
    ];

    for (const [title, path, cliHint] of navDefs) {
      out.push({
        group: "导航",
        title,
        cliHint,
        run: () => {
          close();
          ctx.navigate(path);
        },
      });
    }

    // 快捷动作
    out.push(
      {
        group: "动作",
        title: "一键开干（领路 Agent 启动）",
        cliHint: "quick-start · coordinator",
        run: () => {
          close();
          openQuickStartDrawer(ctx);
        },
      },
      {
        group: "动作",
        title: "打开主控快捷对话",
        cliHint: NERVCTL_NAV_COMMANDS.chat,
        run: () => {
          close();
          ctx.openQuickOperator();
        },
      },
      {
        group: "动作",
        title: "Emergency STOP 急停安全门",
        cliHint: cliStopCommandsForNodes(
          st.nodes.filter((n) => isOwnedByPrincipal(n.ownerId, st.principal)).map((n) => n.nodeId),
        ),
        run: () => {
          close();
          ctx.openStopGate({ kind: "global" });
        },
      },
      {
        group: "动作",
        title: "切换明暗主题",
        cliHint: "theme toggle",
        run: () => {
          close();
          void ctx.setTheme(ctx.store.get().theme === "dark" ? "light" : "dark");
        },
      },
    );

    // 实体直达（优先按人类可读项目名展示）
    for (const sw of st.swarms) {
      const displayName = resolveSwarmDisplayName(sw.swarmId, st);
      const subtitle = resolveSwarmSubtitle(sw.swarmId, st);
      out.push({
        group: "导航",
        title: `项目 · ${displayName}${subtitle ? ` (${subtitle})` : ""}`,
        cliHint: cliChatCommand(sw.swarmId, "read"),
        run: () => {
          close();
          ctx.navigate(`/chat/${encodeURIComponent(sw.swarmId)}`);
        },
      });
      out.push({
        group: "导航",
        title: `图谱 · ${displayName}`,
        cliHint: `/map/${sw.swarmId}`,
        run: () => {
          close();
          ctx.navigate(`/map/${encodeURIComponent(sw.swarmId)}`);
        },
      });
    }
    for (const ag of st.agents) {
      const swarmLabel = ag.swarmId ? resolveSwarmDisplayName(ag.swarmId, st) : "—";
      out.push({
        group: "导航",
        title: `Agent · ${ag.name || formatId(ag.agentId)} (${swarmLabel})`,
        cliHint: cliAgentAction("explain", ag.agentId),
        run: () => {
          close();
          ctx.navigate(`/agents/${encodeURIComponent(ag.agentId)}`);
        },
      });
    }
    for (const rm of st.rooms) {
      out.push({
        group: "导航",
        title: `Room · ${rm.config?.scopeId || rm.roomScopeRef}`,
        cliHint: NERVCTL_NAV_COMMANDS.rooms,
        run: () => {
          close();
          ctx.navigate(`/rooms/${encodeURIComponent(rm.roomScopeRef)}`);
        },
      });
    }

    if (!q) return out.slice(0, 18);
    return out
      .filter(
        (it) =>
          it.title.toLowerCase().includes(q) ||
          it.cliHint.toLowerCase().includes(q) ||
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
        el("span", { class: "mono muted" }, item.cliHint),
      );
      btn.addEventListener("click", () => item.run());
      list.appendChild(btn);
    });
  };

  input.addEventListener("input", () => {
    clearChildren(previewSlot);
    items = buildItems(input.value);
    selectedIdx = 0;
    renderList();
  });

  input.addEventListener("keydown", (ev) => {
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
    clearChildren(previewSlot);
    items = buildItems("");
    selectedIdx = 0;
    renderList();
    backdrop.classList.remove("hidden");
    input.focus();
  };

  return { element: backdrop, open, close };
}
