// 主路由（/）L1 Swarm 看板、Room（free_floor / blind_round）、Inbox 待批与 Agent 卡住处置面板。

import { create } from "@bufbuild/protobuf";
import {
  AgentControlAction,
  createNervClients,
  OpKeySchema,
  parseScopeRef,
  type AgentExplanation,
} from "@nerv/sdk-ts";
import {
  applyInboxList,
  applyInboxUpdate,
  applyMarkSeen,
  applyMeshOverview,
  applyMissedEvents,
  applySummaryEvent,
  buildAgentHealthView,
  buildRoomViewModel,
  createInitialDashboardState,
  detectLocalTrustOnly,
  formatBlockedKindLabel,
  formatStopPhase,
  formatUsdMicros,
  type DashboardState,
  type RoomViewModel,
} from "@nerv/ui-core";
import { clearChildren, el } from "./dom";

function randomOpId(prefix: string): string {
  if (typeof globalThis.crypto?.randomUUID === "function") {
    return `${prefix}-${globalThis.crypto.randomUUID()}`;
  }
  return `${prefix}-${Date.now()}-${Math.random().toString(16).slice(2)}`;
}

function mountConsoleApp(): void {
  const root = document.getElementById("app-root");
  if (!root) return;

  const origin = window.location.origin;
  const clients = createNervClients({ baseUrl: origin });
  const clientId = `web-console-${randomOpId("c").slice(0, 12)}`;

  let state: DashboardState = createInitialDashboardState();
  let currentRoom: RoomViewModel | undefined;
  let currentExplanation: AgentExplanation | undefined;
  let statusMessage = "正在连接 nervd 网关…";

  const statusLine = el("div", { class: "status-box", role: "status" }, statusMessage);
  const bannerSlot = el("div");
  const swarmsSlot = el("div", { class: "card-grid" });
  const inboxSlot = el("div");
  const roomSlot = el("div");
  const agentSlot = el("div");

  function setStatus(msg: string): void {
    statusMessage = msg;
    statusLine.textContent = msg;
  }

  function renderAll(): void {
    // 顶部 LOCAL_TRUST_ONLY 与重同步提示
    clearChildren(bannerSlot);
    if (detectLocalTrustOnly(origin, state.localTrustOnly)) {
      bannerSlot.appendChild(
        el(
          "div",
          { class: "banner-danger", role: "alert" },
          "LOCAL_TRUST_ONLY — 当前控制台运行在本地/非公信 HTTPS 源。",
        ),
      );
    }
    if (state.needsResync) {
      bannerSlot.appendChild(
        el(
          "div",
          { class: "banner-warn", role: "alert" },
          `流式订阅发生 MissedEvents（${state.resyncReason}），正在按分作用域 EventRef 屏障执行快照重同步…`,
        ),
      );
    }

    // 1. L1 Swarm 看板
    clearChildren(swarmsSlot);
    if (state.swarms.length === 0) {
      swarmsSlot.appendChild(el("p", { class: "muted" }, "暂无活跃 Swarm。"));
    } else {
      for (const sw of state.swarms) {
        swarmsSlot.appendChild(
          el(
            "article",
            { class: "swarm-card" },
            el(
              "div",
              { class: "swarm-card-head" },
              el("strong", undefined, sw.swarmId),
              el("span", { class: "badge-neutral" }, sw.statusBadge || "idle"),
            ),
            el(
              "div",
              { class: "swarm-metrics" },
              el("span", undefined, `Project: ${sw.projectId || "—"}`),
              el(
                "span",
                undefined,
                `工作 ${sw.workingAgents} · 等待 ${sw.waitingAgents} · 阻塞 ${sw.blockedAgents}`,
              ),
              el(
                "span",
                undefined,
                `Inbox 未读 ${sw.unreadInboxCount} · 待签主权卡 ${sw.pendingSovereignCards}`,
              ),
              el("span", undefined, `估算开销 ${formatUsdMicros(sw.estimatedUsdMicros)}`),
            ),
          ),
        );
      }
    }

    // 2. Attention Inbox 待批卡片列表
    clearChildren(inboxSlot);
    if (state.inboxItems.length === 0) {
      inboxSlot.appendChild(el("p", { class: "muted" }, "Attention Inbox 为空。"));
    } else {
      const list = el("ul", { class: "inbox-list" });
      for (const item of state.inboxItems) {
        const seenBtn = el(
          "button",
          { type: "button", class: "btn btn-small" },
          item.seen ? "标为未读" : "标为已读",
        );
        seenBtn.addEventListener("click", () => {
          void toggleSeen(item.itemId, !item.seen);
        });

        const rowActions = el("div", { class: "inline-actions" }, seenBtn);
        if (item.card?.cardId) {
          rowActions.appendChild(
            el(
              "a",
              {
                href: `/tcb/confirm?card_id=${encodeURIComponent(item.card.cardId)}`,
                class: "btn btn-primary btn-small",
              },
              "前往 TCB 确认页签字",
            ),
          );
        }

        list.appendChild(
          el(
            "li",
            { class: item.seen ? "inbox-item seen" : "inbox-item" },
            el(
              "div",
              undefined,
              el("strong", undefined, formatBlockedKindLabel(item.kind, item.runtimeBlockedReason)),
              el(
                "div",
                { class: "muted mono" },
                `item=${item.itemId} · swarm=${item.swarmId || "—"} · agent=${item.agentId || "—"}`,
              ),
            ),
            rowActions,
          ),
        );
      }
      inboxSlot.appendChild(list);
    }

    // 3. Room (free_floor / blind_round) 状态展示
    clearChildren(roomSlot);
    if (!currentRoom) {
      roomSlot.appendChild(
        el("p", { class: "muted" }, "输入 room://<authority>/<room>/<epoch> 查询会议室状态与发言。"),
      );
    } else {
      roomSlot.appendChild(
        el(
          "div",
          { class: "room-summary" },
          el(
            "div",
            { class: "kv-inline" },
            el("span", undefined, `作用域：${currentRoom.scopeRef}`),
            el("span", undefined, `模式：${currentRoom.rhythmLabel}`),
            el("span", undefined, `阶段：${currentRoom.phaseLabel}`),
            el(
              "span",
              undefined,
              `回合 #${currentRoom.round} · 已提交承诺 ${currentRoom.committedCount}`,
            ),
            el("span", undefined, `消息数：${currentRoom.messages.length}`),
          ),
          el(
            "ul",
            { class: "msg-list" },
            ...(currentRoom.messages.length > 0
              ? currentRoom.messages.map((m) =>
                  el(
                    "li",
                    undefined,
                    el("strong", undefined, `${m.from || "unknown"}: `),
                    el("span", undefined, m.body),
                  ),
                )
              : [el("li", { class: "muted" }, "当前回合暂无已揭晓消息。")]),
          ),
        ),
      );
    }

    // 4. Agent 健康与卡住处置四件套
    clearChildren(agentSlot);
    if (!currentExplanation) {
      agentSlot.appendChild(
        el("p", { class: "muted" }, "输入 agent_id 点击 Explain 获取白盒状态与卡住处置能力。"),
      );
    } else {
      const view = buildAgentHealthView(currentExplanation);
      agentSlot.appendChild(
        el(
          "dl",
          { class: "kv-grid" },
          el("dt", undefined, "Agent / Swarm / Node"),
          el("dd", { class: "mono" }, `${view.agentId} · ${view.swarmId} · ${view.nodeId}`),
          el("dt", undefined, "运行态 / 双谓词"),
          el(
            "dd",
            undefined,
            `${view.runtimeStateLabel} · turn_open=${String(view.turnOpen)} · quiescent=${String(view.quiescent)}`,
          ),
          el("dt", undefined, "阻塞归因"),
          el("dd", undefined, view.blockedLabel),
          el("dt", undefined, "stop_epoch / draft_wait"),
          el(
            "dd",
            undefined,
            `stop_epoch=${view.stopEpoch.toString()} · draft_wait=${view.draftWaitActive ? `${view.draftWaitRemainingMs}ms` : "off"}`,
          ),
          el("dt", undefined, "关联待批卡"),
          el("dd", { class: "mono" }, view.pendingCardIds.join(", ") || "无"),
        ),
      );
    }
  }

  async function refreshSnapshot(): Promise<void> {
    try {
      const [overview, inbox] = await Promise.all([
        clients.swarm.getMeshOverview({ pageSize: 50 }),
        clients.inbox.listInbox({ clientId }),
      ]);
      state = applyMeshOverview(state, overview);
      state = applyInboxList(state, inbox);
      setStatus(
        `已同步 L1 快照：${state.swarms.length} 个 Swarm · ${state.pendingCardsTotal} 张待批卡片。`,
      );
      renderAll();
    } catch (err) {
      setStatus(`同步 L1 快照失败：${err instanceof Error ? err.message : String(err)}`);
    }
  }

  async function startL1Stream(): Promise<void> {
    try {
      for await (const frame of clients.stream.watchMeshSummary({
        clientId,
        afterBarriers: Object.values(state.scopeBarriers),
      })) {
        if (frame.frame.case === "summary") {
          state = applySummaryEvent(state, frame.frame.value);
          renderAll();
        } else if (frame.frame.case === "inboxUpdate") {
          state = applyInboxUpdate(state, frame.frame.value);
          renderAll();
        } else if (frame.frame.case === "missed") {
          state = applyMissedEvents(state, frame.frame.value);
          renderAll();
          await refreshSnapshot();
          break;
        }
      }
    } catch {
      // 网关尚未开启或断连时保持降级轮询/手动刷新，不抛出未捕获异常
    }
  }

  async function toggleSeen(itemId: string, seen: boolean): Promise<void> {
    try {
      await clients.inbox.markSeen({ clientId, itemId, seen });
      state = applyMarkSeen(state, itemId, seen);
      renderAll();
    } catch (err) {
      setStatus(`更新已读状态失败：${err instanceof Error ? err.message : String(err)}`);
    }
  }

  async function triggerEmergencyStop(): Promise<void> {
    setStatus("正在通过高优控制通道触发 Emergency STOP…");
    try {
      const res = await clients.swarm.emergencyStop({
        opKey: create(OpKeySchema, {
          issuer: "web-console",
          subjectId: clientId,
          targetScope: "global",
          opId: randomOpId("stop"),
        }),
        reason: "web-console emergency stop",
      });
      setStatus(
        `Emergency STOP 回执：phase=${formatStopPhase(res.overallPhase)} · stop_epoch=${res.stopEpoch.toString()}`,
      );
    } catch (err) {
      setStatus(`Emergency STOP 失败：${err instanceof Error ? err.message : String(err)}`);
    }
  }

  // Room 查询表单
  const roomInput = el("input", {
    class: "input mono",
    type: "text",
    placeholder: "room://hub-a/rm-debate/1",
  }) as HTMLInputElement;
  const roomForm = el(
    "form",
    { class: "inline-form" },
    roomInput,
    el("button", { type: "submit", class: "btn" }, "查看 Room"),
  );
  roomForm.addEventListener("submit", (ev) => {
    ev.preventDefault();
    void (async () => {
      try {
        parseScopeRef(roomInput.value.trim());
        const res = await clients.collab.readMessages({
          scopeRef: roomInput.value.trim(),
          limit: 50,
        });
        if (!res.roomState) {
          setStatus("该作用域未返回 RoomStateHeader。");
          return;
        }
        currentRoom = buildRoomViewModel(roomInput.value.trim(), res.roomState, res.messages);
        renderAll();
      } catch (err) {
        setStatus(`读取 Room 失败：${err instanceof Error ? err.message : String(err)}`);
      }
    })();
  });

  // Agent 卡住处置四件套表单（explain / cancel / steer / respawn）
  const agentIdInput = el("input", {
    class: "input mono",
    type: "text",
    placeholder: "agent_id",
  }) as HTMLInputElement;
  const steerBodyInput = el("input", {
    class: "input",
    type: "text",
    placeholder: "Steer 纠偏指令内容",
  }) as HTMLInputElement;

  const explainBtn = el("button", { type: "button", class: "btn" }, "Explain");
  const cancelBtn = el("button", { type: "button", class: "btn btn-warn" }, "Cancel Turn");
  const steerBtn = el("button", { type: "button", class: "btn" }, "Steer");
  const respawnBtn = el("button", { type: "button", class: "btn btn-danger" }, "Respawn (Handoff)");

  explainBtn.addEventListener("click", () => {
    void (async () => {
      const agentId = agentIdInput.value.trim();
      if (!agentId) return setStatus("请先输入 agent_id。");
      try {
        const res = await clients.diagnostic.explainAgent({ agentId });
        currentExplanation = res.explanation;
        setStatus(`已获取 ${agentId} 白盒诊断。`);
        renderAll();
      } catch (err) {
        setStatus(`Explain 失败：${err instanceof Error ? err.message : String(err)}`);
      }
    })();
  });

  cancelBtn.addEventListener("click", () => {
    void (async () => {
      const agentId = agentIdInput.value.trim();
      if (!agentId) return setStatus("请先输入 agent_id。");
      try {
        await clients.swarm.cancelTurn({
          opKey: create(OpKeySchema, {
            issuer: "web-console",
            subjectId: clientId,
            targetScope: agentId,
            opId: randomOpId("cancel"),
          }),
          agentId,
          reason: "web-console cancel turn",
        });
        setStatus(`已向 ${agentId} 下发 CancelTurn。`);
      } catch (err) {
        setStatus(`CancelTurn 失败：${err instanceof Error ? err.message : String(err)}`);
      }
    })();
  });

  steerBtn.addEventListener("click", () => {
    void (async () => {
      const agentId = agentIdInput.value.trim();
      const steerBody = steerBodyInput.value.trim();
      if (!agentId || !steerBody) return setStatus("请输入 agent_id 与 Steer 内容。");
      try {
        await clients.swarm.controlAgent({
          opKey: create(OpKeySchema, {
            issuer: "web-console",
            subjectId: clientId,
            targetScope: agentId,
            opId: randomOpId("steer"),
          }),
          agentId,
          action: AgentControlAction.STEER,
          steerBody,
        });
        setStatus(`已向 ${agentId} 发送 Steer 纠偏。`);
      } catch (err) {
        setStatus(`Steer 失败：${err instanceof Error ? err.message : String(err)}`);
      }
    })();
  });

  respawnBtn.addEventListener("click", () => {
    void (async () => {
      const agentId = agentIdInput.value.trim();
      if (!agentId) return setStatus("请先输入 agent_id。");
      try {
        await clients.swarm.controlAgent({
          opKey: create(OpKeySchema, {
            issuer: "web-console",
            subjectId: clientId,
            targetScope: agentId,
            opId: randomOpId("respawn"),
          }),
          agentId,
          action: AgentControlAction.RESPAWN_FROM_HANDOFF,
          reason: "web-console respawn from handoff",
        });
        setStatus(`已对 ${agentId} 触发 Respawn (--from-handoff)。`);
      } catch (err) {
        setStatus(`Respawn 失败：${err instanceof Error ? err.message : String(err)}`);
      }
    })();
  });

  const refreshBtn = el("button", { type: "button", class: "btn" }, "刷新快照");
  refreshBtn.addEventListener("click", () => {
    void refreshSnapshot();
  });
  const stopBtn = el("button", { type: "button", class: "btn btn-danger" }, "Emergency STOP");
  stopBtn.addEventListener("click", () => {
    void triggerEmergencyStop();
  });

  clearChildren(root);
  root.appendChild(
    el(
      "main",
      { class: "container" },
      el(
        "header",
        { class: "page-header" },
        el("h1", undefined, "Nerv L1 Swarm 控制台"),
        el(
          "div",
          { class: "inline-actions" },
          el("a", { href: "/tcb/confirm", class: "btn btn-primary" }, "TCB 主权确认页"),
          refreshBtn,
          stopBtn,
        ),
      ),
      bannerSlot,
      statusLine,
      el("section", { class: "panel" }, el("h2", undefined, "L1 Swarm 总览"), swarmsSlot),
      el("section", { class: "panel" }, el("h2", undefined, "Attention Inbox 待批卡片"), inboxSlot),
      el(
        "section",
        { class: "panel" },
        el("h2", undefined, "Room 会议室状态（free_floor / blind_round）"),
        roomForm,
        roomSlot,
      ),
      el(
        "section",
        { class: "panel" },
        el("h2", undefined, "Agent 健康与卡住处置（explain / cancel / steer / respawn）"),
        el("div", { class: "inline-form" }, agentIdInput, steerBodyInput),
        el("div", { class: "action-bar" }, explainBtn, cancelBtn, steerBtn, respawnBtn),
        agentSlot,
      ),
    ),
  );

  renderAll();
  void refreshSnapshot().then(() => startL1Stream());
}

if (typeof document !== "undefined") {
  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", mountConsoleApp);
  } else {
    mountConsoleApp();
  }
}
