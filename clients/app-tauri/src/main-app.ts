// Nerv macOS 桌面端主窗口：
// 1. 本地 nervd (7420/7421) / 远端 cs8000d Hub 端点管理与 L1 流订阅（断线自动重连刷新权威态）；
// 2. macOS Keychain Ed25519 设备密钥幂等登记、重启恢复与显式轮换；
// 3. L1 Swarm 看板、Room（free_floor / blind_round）、Attention Inbox（拉起物理隔离 TCB 窗口）与 Agent 处置；
// 4. 主窗口与托盘统一 Emergency STOP 契约（托盘“停止全部自有节点”永久锁定 all_owned_nodes）。

import { create } from "@bufbuild/protobuf";
import {
  AgentControlAction,
  OpKeySchema,
  OutcomeStatus,
  parseScopeRef,
  StopPhase,
  type AgentExplanation,
} from "@nerv/sdk-ts";
import {
  buildAgentHealthView,
  buildRoomViewModel,
  detectLocalTrustOnly,
  formatBlockedKindLabel,
  formatStopPhase,
  formatUsdMicros,
  isTerminalCardState,
  type RoomViewModel,
} from "@nerv/ui-core";
import { clearChildren, el } from "./dom";
import {
  buildEmergencyStopRequest,
  DesktopSessionController,
  resolveTrayStopTarget,
} from "./session";
import {
  isTauriRuntime,
  listenEndpointChanged,
  listenTrayAction,
  tauriCommands,
  type DesktopStatus,
  type EmergencyStopTarget,
  type EndpointStatus,
  type EnrolledDeviceInfo,
} from "./tauri-ipc";

const DEFAULT_LOCAL_HUB = "http://127.0.0.1:7420";
const DEFAULT_LOCAL_NODE = "http://127.0.0.1:7421";
const DEFAULT_REMOTE_HUB = "http://100.126.211.29:7420";

function randomOpId(prefix: string): string {
  if (typeof globalThis.crypto?.randomUUID === "function") {
    return `${prefix}-${globalThis.crypto.randomUUID()}`;
  }
  return `${prefix}-${Date.now()}-${Math.random().toString(16).slice(2)}`;
}

export async function mountDesktopMainApp(): Promise<void> {
  const root = document.getElementById("app-root");
  if (!root) return;

  const clientId = `nerv-macos-desktop-${randomOpId("c").slice(0, 10)}`;
  let desktopStatus: DesktopStatus | undefined;
  let currentEndpointStatus: EndpointStatus | null = null;
  let enrolledDevices: readonly EnrolledDeviceInfo[] = [];
  let currentRoom: RoomViewModel | undefined;
  let currentExplanation: AgentExplanation | undefined;

  const endpointBoundButtons: HTMLButtonElement[] = [];
  const endpointScopedInputs: HTMLInputElement[] = [];

  const statusLine = el("div", { class: "status-box", role: "status" }, "正在初始化 Nerv Desktop…");
  const bannerSlot = el("div");
  const topologySlot = el("div");
  const devicesSlot = el("div");
  const swarmsSlot = el("div", { class: "card-grid" });
  const inboxSlot = el("div");
  const roomSlot = el("div");
  const agentSlot = el("div");

  function setStatus(msg: string): void {
    statusLine.textContent = msg;
  }

  function clearEndpointScopedView(): void {
    currentRoom = undefined;
    currentExplanation = undefined;
    for (const inp of endpointScopedInputs) inp.value = "";
  }

  const session = new DesktopSessionController({
    initialEndpoint: DEFAULT_LOCAL_HUB,
    clientId,
    requireNativeConfirmation: isTauriRuntime(),
    callbacks: {
      onStateChange: () => renderAll(),
      onStatus: (msg) => setStatus(msg),
      onEndpointStatusApplied: (epStatus) => {
        currentEndpointStatus = epStatus;
        if (epStatus) {
          if (desktopStatus) desktopStatus = { ...desktopStatus, endpoint: epStatus };
          endpointInput.value = epStatus.endpointUrl;
        }
      },
      onStopControlSignal: (sig) => {
        setStatus(
          sig.phase === StopPhase.RUNNING
            ? `权威控制流确认运行（${sig.rawScopeKey} · epoch=${sig.stopEpoch.toString()}）。`
            : `权威控制流状态（${sig.rawScopeKey} · phase=${formatStopPhase(sig.phase)} · epoch=${sig.stopEpoch.toString()}）。`,
        );
      },
      onStreamInterrupted: (reason) => {
        setStatus(`⚠ L1 实时流已断开（${reason}），正在自动重连并刷新权威态…`);
      },
      onStreamReady: (endpoint) => {
        setStatus(`已连接 L1 实时流（${endpoint}）。`);
      },
    },
  });

  const endpointInput = el("input", {
    class: "input mono",
    type: "text",
    placeholder: `${DEFAULT_LOCAL_HUB} 或 ${DEFAULT_REMOTE_HUB}`,
    value: DEFAULT_LOCAL_HUB,
  }) as HTMLInputElement;

  const deviceIdInput = el("input", {
    class: "input mono",
    type: "text",
    placeholder: "设备标识（例如 macbook-air-tr）",
    value: "macbook-air-tr",
  }) as HTMLInputElement;

  // 主窗口 Emergency STOP 目标选择器（托盘菜单永久固定 all_owned_nodes）
  const stopKindSelect = el(
    "select",
    { class: "input", id: "stop-target-kind" },
    el("option", { value: "all_owned_nodes" }, "全部自有节点 (all_owned_nodes)"),
    el("option", { value: "node" }, "指定节点 (node_id)"),
    el("option", { value: "swarm" }, "指定蜂群 (swarm_id)"),
    el("option", { value: "agent" }, "指定 Agent (agent_id)"),
  ) as HTMLSelectElement;
  const stopTargetIdInput = el("input", {
    class: "input mono",
    type: "text",
    placeholder: "目标 ID（all_owned_nodes 时可留空）",
  }) as HTMLInputElement;

  function resolveMainWindowStopTarget(): EmergencyStopTarget {
    const kind = stopKindSelect.value;
    const targetId = stopTargetIdInput.value.trim();
    if (kind === "all_owned_nodes") return { kind: "all_owned_nodes" };
    if (!targetId) {
      throw new Error(`请输入 Emergency STOP 目标 ${kind}_id，或切换为 all_owned_nodes`);
    }
    if (kind === "node") return { kind: "node", id: targetId };
    if (kind === "swarm") return { kind: "swarm", id: targetId };
    return { kind: "agent", id: targetId };
  }

  function renderAll(): void {
    const state = session.getState();
    const controlDisabled = !session.isControlReady();
    const currentEndpoint = session.getEndpoint();
    const matchedEndpointStatus =
      currentEndpointStatus &&
      currentEndpointStatus.endpointUrl.trim().replace(/\/+$/, "") === currentEndpoint
        ? currentEndpointStatus
        : undefined;

    for (const btn of endpointBoundButtons) {
      btn.disabled = controlDisabled;
      if (controlDisabled) btn.setAttribute("disabled", "true");
      else if (typeof btn.removeAttribute === "function") btn.removeAttribute("disabled");
    }
    for (const inp of endpointScopedInputs) {
      inp.disabled = controlDisabled;
      if (controlDisabled) inp.setAttribute("disabled", "true");
      else if (typeof inp.removeAttribute === "function") inp.removeAttribute("disabled");
    }

    const derivedLocal = detectLocalTrustOnly(currentEndpoint, false);
    const rawTier =
      matchedEndpointStatus?.recommendedPresenceTier ??
      (derivedLocal
        ? enrolledDevices.length > 0
          ? "DEVICE_BOUND"
          : "LOCAL_TRUST_ONLY"
        : "VERIFIED");
    const tier = rawTier === "LOCAL_TRUST_ONLY" && enrolledDevices.length > 0 ? "DEVICE_BOUND" : rawTier;
    const modeLabel = matchedEndpointStatus?.mode ?? (derivedLocal ? "local-nervd" : "remote-hub");
    const presenceReason =
      tier === "DEVICE_BOUND" && matchedEndpointStatus?.recommendedPresenceTier === "LOCAL_TRUST_ONLY"
        ? "已使用 macOS Keychain Ed25519 设备密钥提供 DEVICE_BOUND 签字"
        : matchedEndpointStatus?.presenceReason ?? (derivedLocal ? "本地/非公信 HTTPS 源" : "公信 HTTPS 源");

    clearChildren(bannerSlot);
    if (tier === "VERIFIED") {
      bannerSlot.appendChild(
        el("div", { class: "banner-ok" }, `VERIFIED / DEVICE_BOUND — ${presenceReason}`),
      );
    } else if (tier === "DEVICE_BOUND") {
      bannerSlot.appendChild(
        el(
          "div",
          { class: "banner-warn", role: "alert" },
          `DEVICE_BOUND（Tailscale/本地非 HTTPS 源）— ${presenceReason}`,
        ),
      );
    } else {
      bannerSlot.appendChild(
        el(
          "div",
          { class: "banner-danger", role: "alert" },
          `LOCAL_TRUST_ONLY — ${presenceReason || "请登记 macOS Keychain Ed25519 设备密钥或连接公信 HTTPS Hub。"}`,
        ),
      );
    }

    if (state.needsResync) {
      bannerSlot.appendChild(
        el(
          "div",
          { class: "banner-warn", role: "alert" },
          `流式订阅触发 MissedEvents（${state.resyncReason}），正在刷新权威快照…`,
        ),
      );
    }

    clearChildren(topologySlot);
    topologySlot.appendChild(
      el(
        "dl",
        { class: "kv-grid" },
        el("dt", undefined, "宿主机平台"),
        el(
          "dd",
          { class: "mono" },
          desktopStatus ? `${desktopStatus.os}/${desktopStatus.arch}` : "browser-preview",
        ),
        el("dt", undefined, "当前网关端点"),
        el("dd", { class: "mono" }, `${currentEndpoint} (epoch #${session.getEpoch()})`),
        el("dt", undefined, "连接模式 / 在场能力"),
        el("dd", undefined, `${modeLabel} · ${tier}`),
        el("dt", undefined, "钥匙串后端"),
        el("dd", { class: "mono" }, desktopStatus?.keychainBackend ?? "webcrypto-fallback"),
        el("dt", undefined, "分作用域屏障数"),
        el("dd", { class: "mono" }, String(Object.keys(state.scopeBarriers).length)),
      ),
    );

    clearChildren(devicesSlot);
    if (enrolledDevices.length === 0) {
      devicesSlot.appendChild(
        el("p", { class: "muted" }, "尚未登记 DEVICE_BOUND Ed25519 设备私钥。"),
      );
    } else {
      const ul = el("ul", { class: "device-list" });
      for (const dev of enrolledDevices) {
        const rotateBtn = el(
          "button",
          { type: "button", class: "btn btn-warn btn-small" },
          "显式轮换密钥",
        );
        rotateBtn.addEventListener("click", () => void rotateDevice(dev.deviceId));
        ul.appendChild(
          el(
            "li",
            { class: "device-item" },
            el(
              "div",
              undefined,
              el("strong", undefined, dev.deviceId),
              el("div", { class: "muted mono" }, `pub=${dev.publicKeyHex}`),
            ),
            el(
              "div",
              { class: "inline-actions" },
              el("span", { class: "badge badge-ok" }, dev.backend),
              rotateBtn,
            ),
          ),
        );
      }
      devicesSlot.appendChild(ul);
    }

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
              el("span", { class: "badge badge-neutral" }, sw.statusBadge || "idle"),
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

    clearChildren(inboxSlot);
    if (state.inboxItems.length === 0) {
      inboxSlot.appendChild(el("p", { class: "muted" }, "Attention Inbox 为空。"));
    } else {
      const renderEpoch = session.getEpoch();
      const list = el("ul", { class: "inbox-list" });
      for (const item of state.inboxItems) {
        const seenBtn = el(
          "button",
          {
            type: "button",
            class: "btn btn-small",
            "data-inbox-action": "mark-seen",
            disabled: controlDisabled,
          },
          item.seen ? "标为未读" : "标为已读",
        ) as HTMLButtonElement;
        seenBtn.disabled = controlDisabled;
        seenBtn.addEventListener("click", () => {
          if (!session.isControlReady() || session.getEpoch() !== renderEpoch) return;
          void session.toggleSeen(item.itemId, !item.seen).catch((err: unknown) => {
            if (session.getEpoch() !== renderEpoch) return;
            setStatus(`更新已读状态失败：${err instanceof Error ? err.message : String(err)}`);
          });
        });

        const rowActions = el("div", { class: "inline-actions" }, seenBtn);
        if (item.card?.cardId && !isTerminalCardState(item.card.state)) {
          const signBtn = el(
            "button",
            {
              type: "button",
              class: "btn btn-primary btn-small",
              "data-inbox-action": "open-tcb-card",
              disabled: controlDisabled,
            },
            "打开隔离 TCB 窗口签字",
          ) as HTMLButtonElement;
          signBtn.disabled = controlDisabled;
          signBtn.addEventListener("click", () => {
            if (!session.isControlReady() || session.getEpoch() !== renderEpoch) return;
            void openTcbForCard(item.card!.cardId);
          });
          rowActions.appendChild(signBtn);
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

    clearChildren(roomSlot);
    if (!currentRoom) {
      roomSlot.appendChild(
        el("p", { class: "muted" }, "输入 room://<authority>/<room>/<epoch> 查询会议室状态。"),
      );
    } else {
      roomSlot.appendChild(
        el(
          "div",
          undefined,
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

    clearChildren(agentSlot);
    if (!currentExplanation) {
      agentSlot.appendChild(
        el("p", { class: "muted" }, "输入 agent_id 点击 Explain 获取白盒状态与卡住处置。"),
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

  async function syncDesktopStatus(devicesOnly = false): Promise<string | null> {
    if (!isTauriRuntime()) return session.getEndpoint();
    const fetched = await tauriCommands.getDesktopStatus();
    enrolledDevices = fetched.enrolledDevices;
    if (devicesOnly) {
      if (desktopStatus) {
        desktopStatus = {
          ...desktopStatus,
          enrolledDevices: fetched.enrolledDevices,
          keychainError: fetched.keychainError,
        };
      }
      return session.getEndpoint();
    }
    session.syncNativeState(fetched.endpoint.endpointUrl, fetched.endpoint.endpointEpoch, {
      endpointStatus: fetched.endpoint,
    });
    desktopStatus = fetched;
    currentEndpointStatus = fetched.endpoint;
    endpointInput.value = fetched.endpoint.endpointUrl;
    if (fetched.keychainError) {
      setStatus(`⚠ Keychain 暂不可读（托盘 Emergency STOP 仍可用）：${fetched.keychainError}`);
    }
    return fetched.endpoint.endpointUrl;
  }

  async function rotateDevice(deviceId: string): Promise<void> {
    try {
      const info = await tauriCommands.rotateDeviceKey(deviceId);
      await syncDesktopStatus(true);
      setStatus(
        `已显式轮换设备 ${info.deviceId} 密钥（新公钥 ${info.publicKeyHex.slice(0, 16)}…），请同步更新 Hub --enrolled-devices。`,
      );
      renderAll();
    } catch (err) {
      setStatus(`轮换设备密钥失败：${err instanceof Error ? err.message : String(err)}`);
    }
  }

  async function openTcbForCard(cardId?: string): Promise<void> {
    if (!session.isControlReady()) {
      setStatus("端点尚未就绪，已阻断打开 TCB 窗口。");
      return;
    }
    if (isTauriRuntime()) {
      try {
        const label = await tauriCommands.openTcbWindow({ cardId });
        setStatus(`已打开物理隔离 TCB 签字窗口：${label}`);
      } catch (err) {
        setStatus(`打开 TCB 窗口失败：${err instanceof Error ? err.message : String(err)}`);
      }
      return;
    }
    const target = cardId
      ? `/tcb/confirm/index.html?card_id=${encodeURIComponent(cardId)}`
      : "/tcb/confirm/index.html";
    window.open(target, "_blank", "noopener,noreferrer");
  }

  async function triggerEmergencyStop(explicitTarget?: EmergencyStopTarget): Promise<void> {
    let target: EmergencyStopTarget;
    try {
      target = explicitTarget ?? resolveMainWindowStopTarget();
    } catch (err) {
      setStatus(err instanceof Error ? err.message : String(err));
      return;
    }

    const callEpoch = session.getEpoch();
    setStatus("正在经高优控制通道触发 Emergency STOP…");
    try {
      if (isTauriRuntime()) {
        const receipt = await tauriCommands.triggerEmergencyStop(
          target,
          "macOS desktop emergency stop",
        );
        if (callEpoch !== session.getEpoch()) return;
        if (receipt.confirmedStopped) {
          setStatus(
            `Emergency STOP 已确认停止（${receipt.targetScope} @ ${receipt.endpointUrl}）：phase=${receipt.overallPhase} · stop_epoch=${receipt.stopEpoch} · targets=${receipt.targetsCount}`,
          );
        } else {
          setStatus(
            `⚠ Emergency STOP 未完全确认（${receipt.targetScope}）：outcome=${receipt.outcomeStatus} · phase=${receipt.overallPhase} · stop_epoch=${receipt.stopEpoch}${receipt.outcomeReason ? ` · ${receipt.outcomeReason}` : ""}`,
          );
        }
        return;
      }

      const req = buildEmergencyStopRequest({
        target,
        reason: "macOS desktop emergency stop",
        subjectId: clientId,
        opId: randomOpId("stop"),
      });
      const res = await session.getClients().swarm.emergencyStop(req);
      if (callEpoch !== session.getEpoch()) return;
      const scope = req.opKey?.targetScope ?? "";
      if (res.result?.status === OutcomeStatus.REJECTED) {
        setStatus(`Emergency STOP 被后端拒绝：${res.result.reason || res.result.errorCode}`);
        return;
      }
      if (res.result?.status === OutcomeStatus.UNKNOWN) {
        setStatus(
          `⚠ Emergency STOP 结果未知（OUTCOME_STATUS_UNKNOWN）：phase=${formatStopPhase(res.overallPhase)} · stop_epoch=${res.stopEpoch.toString()}`,
        );
        return;
      }
      const allStopped =
        res.overallPhase === StopPhase.STOPPED &&
        res.targets.every((t) => t.phase === StopPhase.STOPPED);
      setStatus(
        allStopped
          ? `Emergency STOP 已确认停止（${scope} @ ${session.getEndpoint()}）：phase=${formatStopPhase(res.overallPhase)} · stop_epoch=${res.stopEpoch.toString()} · targets=${res.targets.length}`
          : `⚠ Emergency STOP 部分完成或需人工核查（${scope}）：phase=${formatStopPhase(res.overallPhase)} · stop_epoch=${res.stopEpoch.toString()} · targets=${res.targets.length}`,
      );
    } catch (err) {
      if (callEpoch !== session.getEpoch()) return;
      setStatus(`Emergency STOP 失败：${err instanceof Error ? err.message : String(err)}`);
    }
  }

  // 端点切换与探活表单
  const connectBtn = el("button", { type: "submit", class: "btn btn-primary" }, "切换端点并重建订阅");
  const localHubPresetBtn = el("button", { type: "button", class: "btn" }, "本机 Hub (7420)");
  const localNodePresetBtn = el("button", { type: "button", class: "btn" }, "本机 Node (7421)");
  const hubPresetBtn = el("button", { type: "button", class: "btn" }, "cs8000d Hub (Tailscale)");

  localHubPresetBtn.addEventListener("click", () => {
    endpointInput.value = DEFAULT_LOCAL_HUB;
  });
  localNodePresetBtn.addEventListener("click", () => {
    endpointInput.value = DEFAULT_LOCAL_NODE;
  });
  hubPresetBtn.addEventListener("click", () => {
    endpointInput.value = desktopStatus?.remoteHubHint ?? DEFAULT_REMOTE_HUB;
  });

  const endpointForm = el(
    "form",
    { class: "inline-form" },
    endpointInput,
    connectBtn,
    localHubPresetBtn,
    localNodePresetBtn,
    hubPresetBtn,
  );
  endpointForm.addEventListener("submit", (ev) => {
    ev.preventDefault();
    void (async () => {
      const target = endpointInput.value.trim();
      if (!target) return;
      try {
        clearEndpointScopedView();
        await session.switchEndpoint(target, {
          beforeConnect: async (normalized, switchEpoch) => {
            if (!isTauriRuntime()) return;
            const committed = await tauriCommands.configureEndpoint(normalized, switchEpoch);
            return {
              endpointUrl: committed.endpointUrl,
              endpointEpoch: committed.endpointEpoch,
              committedSeq: committed.committedSeq,
              endpointStatus: committed,
            };
          },
          afterCommit: async (committedEndpoint, switchEpoch, signal) => {
            if (!isTauriRuntime()) return;
            const probe = await tauriCommands.probeDaemon(committedEndpoint);
            if (switchEpoch !== session.getEpoch() || signal.aborted) return;
            setStatus(
              probe.reachable
                ? `已切换至 ${probe.endpointUrl}（${probe.latencyMs}ms · ${probe.swarmsCount} Swarm · ${probe.pendingCardsTotal} 待批卡）`
                : `端点已切换，但探活未连通：${probe.error ?? "unknown"}`,
            );
          },
          readAuthoritativeNative: async () => {
            if (!isTauriRuntime()) return null;
            const fetched = await tauriCommands.getDesktopStatus();
            return {
              endpointUrl: fetched.endpoint.endpointUrl,
              endpointEpoch: fetched.endpoint.endpointEpoch,
              committedSeq: fetched.endpoint.committedSeq,
              endpointStatus: fetched.endpoint,
            };
          },
        });
        renderAll();
      } catch (err) {
        setStatus(`切换端点失败：${err instanceof Error ? err.message : String(err)}`);
        renderAll();
      }
    })();
  });

  // macOS Keychain 设备登记表单
  const enrollBtn = el("button", { type: "submit", class: "btn btn-primary" }, "登记 Keychain 设备密钥");
  const enrollForm = el("form", { class: "inline-form" }, deviceIdInput, enrollBtn);
  enrollForm.addEventListener("submit", (ev) => {
    ev.preventDefault();
    void (async () => {
      const devId = deviceIdInput.value.trim();
      if (!devId) return setStatus("请输入设备 ID。");
      try {
        const info = await tauriCommands.enrollDeviceKey(devId);
        await syncDesktopStatus(true);
        setStatus(
          info.newlyCreated
            ? `已新建并持久化至 ${info.backend}：${info.deviceId} (${info.publicKeyHex.slice(0, 16)}…)`
            : `设备 ${info.deviceId} 已存在，已幂等复用既有公钥 (${info.publicKeyHex.slice(0, 16)}…)`,
        );
        renderAll();
      } catch (err) {
        setStatus(`登记设备密钥失败：${err instanceof Error ? err.message : String(err)}`);
      }
    })();
  });

  const roomInput = el("input", {
    class: "input mono",
    type: "text",
    placeholder: "room://hub-a/rm-debate/1",
  }) as HTMLInputElement;
  const roomSubmitBtn = el("button", { type: "submit", class: "btn" }, "读取 Room") as HTMLButtonElement;
  const roomForm = el("form", { class: "inline-form" }, roomInput, roomSubmitBtn);
  roomForm.addEventListener("submit", (ev) => {
    ev.preventDefault();
    void (async () => {
      const myEpoch = session.getEpoch();
      try {
        const scope = roomInput.value.trim();
        parseScopeRef(scope);
        const res = await session.getClients().collab.readMessages({ scopeRef: scope, limit: 50 });
        if (myEpoch !== session.getEpoch()) return;
        if (!res.roomState) return setStatus("该作用域未返回 RoomStateHeader。");
        currentRoom = buildRoomViewModel(scope, res.roomState, res.messages);
        renderAll();
      } catch (err) {
        if (myEpoch !== session.getEpoch()) return;
        setStatus(`读取 Room 失败：${err instanceof Error ? err.message : String(err)}`);
      }
    })();
  });

  const agentIdInput = el("input", {
    class: "input mono",
    type: "text",
    placeholder: "agent_id",
  }) as HTMLInputElement;
  const steerBodyInput = el("input", {
    class: "input",
    type: "text",
    placeholder: "Steer 纠偏指令",
  }) as HTMLInputElement;

  const explainBtn = el("button", { type: "button", class: "btn", "data-action": "explain" }, "Explain") as HTMLButtonElement;
  const cancelBtn = el("button", { type: "button", class: "btn btn-warn", "data-action": "cancel-turn" }, "Cancel Turn") as HTMLButtonElement;
  const steerBtn = el("button", { type: "button", class: "btn", "data-action": "steer" }, "Steer") as HTMLButtonElement;
  const killBtn = el("button", { type: "button", class: "btn btn-danger", "data-action": "kill" }, "Kill Agent") as HTMLButtonElement;
  const respawnBtn = el(
    "button",
    {
      type: "button",
      class: "btn",
      disabled: true,
      title: "Respawn 需提供 HandoffSnapshot，请使用 nervctl agent respawn --from-handoff",
    },
    "Respawn（需 CLI HandoffSnapshot）",
  );

  explainBtn.addEventListener("click", () => {
    void (async () => {
      const agentId = agentIdInput.value.trim();
      if (!agentId) return setStatus("请输入 agent_id。");
      const myEpoch = session.getEpoch();
      try {
        const res = await session.getClients().diagnostic.explainAgent({ agentId });
        if (myEpoch !== session.getEpoch()) return;
        currentExplanation = res.explanation;
        setStatus(`已获取 ${agentId} 白盒诊断。`);
        renderAll();
      } catch (err) {
        if (myEpoch !== session.getEpoch()) return;
        setStatus(`Explain 失败：${err instanceof Error ? err.message : String(err)}`);
      }
    })();
  });

  cancelBtn.addEventListener("click", () => {
    void (async () => {
      const agentId = agentIdInput.value.trim();
      if (!agentId) return setStatus("请输入 agent_id。");
      try {
        await session.getClients().swarm.cancelTurn({
          opKey: create(OpKeySchema, {
            issuer: "nerv-desktop",
            subjectId: clientId,
            targetScope: `agent/${agentId}`,
            opId: randomOpId("cancel"),
          }),
          agentId,
          reason: "macOS desktop cancel turn",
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
        await session.getClients().swarm.controlAgent({
          opKey: create(OpKeySchema, {
            issuer: "nerv-desktop",
            subjectId: clientId,
            targetScope: `agent/${agentId}`,
            opId: randomOpId("steer"),
          }),
          agentId,
          action: AgentControlAction.STEER,
          steerBody,
        });
        setStatus(`已向 ${agentId} 发送 Steer。`);
      } catch (err) {
        setStatus(`Steer 失败：${err instanceof Error ? err.message : String(err)}`);
      }
    })();
  });

  killBtn.addEventListener("click", () => {
    void (async () => {
      const agentId = agentIdInput.value.trim();
      if (!agentId) return setStatus("请输入 agent_id。");
      try {
        await session.getClients().swarm.controlAgent({
          opKey: create(OpKeySchema, {
            issuer: "nerv-desktop",
            subjectId: clientId,
            targetScope: `agent/${agentId}`,
            opId: randomOpId("kill"),
          }),
          agentId,
          action: AgentControlAction.KILL,
          reason: "macOS desktop kill agent",
        });
        setStatus(`已向 ${agentId} 下发 Kill。`);
      } catch (err) {
        setStatus(`Kill 失败：${err instanceof Error ? err.message : String(err)}`);
      }
    })();
  });

  const openTcbBtn = el("button", { type: "button", class: "btn btn-primary" }, "打开独立 TCB 窗口") as HTMLButtonElement;
  openTcbBtn.addEventListener("click", () => void openTcbForCard());
  const refreshBtn = el("button", { type: "button", class: "btn" }, "刷新快照") as HTMLButtonElement;
  refreshBtn.addEventListener("click", () => void session.refreshSnapshot());
  endpointBoundButtons.push(
    roomSubmitBtn,
    explainBtn,
    cancelBtn,
    steerBtn,
    killBtn,
    openTcbBtn,
    refreshBtn,
  );
  endpointScopedInputs.push(roomInput, agentIdInput, steerBodyInput, stopTargetIdInput);

  const stopBtn = el("button", { type: "button", class: "btn btn-danger" }, "执行 Emergency STOP");
  stopBtn.addEventListener("click", () => void triggerEmergencyStop());

  const inboxPanel = el(
    "section",
    { class: "panel", id: "section-inbox" },
    el("h2", undefined, "Attention Inbox 待批卡片"),
    inboxSlot,
  );
  const recoveryPanel = el(
    "section",
    { class: "panel", id: "section-recovery" },
    el("h2", undefined, "Agent 健康与卡住处置（explain / cancel / steer / kill）"),
    el("div", { class: "inline-form" }, agentIdInput, steerBodyInput),
    el("div", { class: "action-bar" }, explainBtn, cancelBtn, steerBtn, killBtn, respawnBtn),
    agentSlot,
  );

  clearChildren(root);
  root.appendChild(
    el(
      "main",
      { class: "container" },
      el(
        "header",
        { class: "page-header" },
        el(
          "div",
          undefined,
          el("h1", undefined, "Nerv Desktop — macOS 控制中心"),
          el("div", { class: "subtitle" }, "Tauri v2 · Keychain DEVICE_BOUND · 物理隔离 TCB 窗口"),
        ),
        el("div", { class: "inline-actions" }, openTcbBtn, refreshBtn),
      ),
      bannerSlot,
      statusLine,
      el(
        "section",
        { class: "panel" },
        el("h2", undefined, "Emergency STOP 紧急刹停（托盘固定停止全部自有节点）"),
        el("div", { class: "inline-form" }, stopKindSelect, stopTargetIdInput, stopBtn),
      ),
      el(
        "div",
        { class: "grid-2" },
        el(
          "section",
          { class: "panel" },
          el("h2", undefined, "多节点拓扑与守护进程端点"),
          endpointForm,
          topologySlot,
        ),
        el(
          "section",
          { class: "panel" },
          el("h2", undefined, "macOS Keychain · DEVICE_BOUND 设备密钥"),
          enrollForm,
          devicesSlot,
        ),
      ),
      el("section", { class: "panel" }, el("h2", undefined, "L1 Swarm 看板"), swarmsSlot),
      inboxPanel,
      el(
        "section",
        { class: "panel" },
        el("h2", undefined, "Room 会议室状态（free_floor / blind_round）"),
        roomForm,
        roomSlot,
      ),
      recoveryPanel,
    ),
  );

  renderAll();

  // 先注册托盘监听器，确保 Keychain 锁定或首屏快照慢时托盘 Emergency STOP 始终立即可用
  try {
    await listenTrayAction((action) => {
      if (action === "focus-inbox") {
        inboxPanel.scrollIntoView({ behavior: "smooth" });
      } else if (action === "focus-recovery") {
        recoveryPanel.scrollIntoView({ behavior: "smooth" });
      } else {
        const trayStopTarget = resolveTrayStopTarget(action);
        if (trayStopTarget) void triggerEmergencyStop(trayStopTarget);
      }
    });
  } catch (err) {
    setStatus(`托盘事件监听注册失败：${err instanceof Error ? err.message : String(err)}`);
  }

  // 监听原生权威端点变更事件
  void listenEndpointChanged(() => {
    void syncDesktopStatus(false)
      .then(() => {
        clearEndpointScopedView();
        renderAll();
        return session.refreshSnapshot();
      })
      .catch((err: unknown) => {
        setStatus(`同步端点变更失败：${err instanceof Error ? err.message : String(err)}`);
      });
  }).catch(() => {
    // 非 Tauri 环境忽略
  });

  try {
    const endpoint = await syncDesktopStatus(false);
    renderAll();
    if (endpoint) {
      await session.refreshSnapshot();
      renderAll();
    }
  } catch (err) {
    setStatus(
      `读取桌面状态失败（托盘 Emergency STOP 仍可用）：${err instanceof Error ? err.message : String(err)}`,
    );
    renderAll();
  }
}

if (typeof document !== "undefined") {
  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", () => {
      void mountDesktopMainApp();
    });
  } else {
    void mountDesktopMainApp();
  }
}
