// Emergency STOP 安全门（RFC-0003 §3.5）：
// - 默认范围「我的全部节点」：优先走 G-21 all_owned_nodes=true，诚实统计并展示已请求/已确认/进行中/未知与空目标；
// - 恢复操作严格保存并传递原始具体目标（node/swarm/agent）及对应 stop_epoch，绝不发送空目标 ResumeAfterStop；
// - 以服务端回执与 L1 权威流 stop_state:* / SYNC_COMPLETE 为单源真相，出错直接清晰展示并保持可重试；
// - 支持鼠标/触控/Space/Enter 长按 1.2s + 「输入 STOP 确认」无障碍替代路径；断网时生成可执行 nervctl stop 命令。

import {
  NodeLifecycleState,
  OutcomeStatus,
  StopPhase,
  type EmergencyStopResponse,
  type StopTargetOutcome,
} from "@nerv/sdk-ts";
import {
  cliStopCommand,
  cliStopCommandsForNodes,
  generateOpId,
  isOwnedByPrincipal,
  STOP_PHASE_SEMANTICS,
  type StopStateSignal,
} from "@nerv/ui-core";
import { renderStatusCode, renderTcbSignLink } from "../components/primitives";
import type { AppContext, StopGateScope } from "../context";
import { clearChildren, el } from "../dom";

const HOLD_DURATION_MS = 1200;

export interface ConcreteResumeTarget {
  readonly kind: "node" | "swarm" | "agent";
  readonly targetId: string;
  readonly stopEpoch: bigint;
}

export interface StopSummaryReport {
  readonly requested: number;
  readonly confirmed: number;
  readonly inProgress: number;
  readonly unknown: number;
  readonly maxEpoch: bigint;
  readonly overallPhase: StopPhase;
  readonly emptyTargets: boolean;
  readonly targets: readonly StopTargetOutcome[];
}

export interface StopGateHandle {
  readonly element: HTMLElement;
  open(scope?: StopGateScope): void;
  close(): void;
  destroy(): void;
  onAuthoritativeStopSignal(signal: StopStateSignal): void;
  onStopStateSyncComplete(): void;
  onStreamConnected(): void;
  onStreamDisconnected(): void;
}

interface ActiveStopEntry {
  readonly scopeKind: "global" | "node" | "swarm" | "agent";
  readonly targetId: string;
  readonly stopEpoch: bigint;
  readonly phase: StopPhase;
}

function isInProgressStopPhase(phase: StopPhase): boolean {
  return (
    phase === StopPhase.STOP_REQUESTED ||
    phase === StopPhase.LOCAL_ADMISSION_CLOSED ||
    phase === StopPhase.STOPPING
  );
}

function isStoppedLikePhase(phase: StopPhase): boolean {
  return phase === StopPhase.STOPPED || phase === StopPhase.PARTIAL || isInProgressStopPhase(phase);
}

function parseTargetKind(
  rawKind: string | undefined,
  fallbackScope: string,
): "node" | "swarm" | "agent" | undefined {
  const k = (rawKind ?? "").trim().toLowerCase();
  if (k === "node" || k === "swarm" || k === "agent") return k;
  if (fallbackScope === "node" || fallbackScope === "swarm" || fallbackScope === "agent") {
    return fallbackScope;
  }
  return undefined;
}

/** 诚实汇总一次 Emergency STOP 的全部响应：空目标、缺失回执或 UNKNOWN 均绝不误报 STOPPED。 */
export function summarizeStopResponses(
  requestedCount: number,
  responses: readonly EmergencyStopResponse[],
): StopSummaryReport {
  const missingResponses = Math.max(0, requestedCount - responses.length);
  const allTargets = responses.flatMap((r) => r.targets);
  let maxEpoch = 0n;
  for (const r of responses) {
    if (r.stopEpoch > maxEpoch) maxEpoch = r.stopEpoch;
    for (const t of r.targets) {
      if (t.stopEpoch > maxEpoch) maxEpoch = t.stopEpoch;
    }
  }

  let confirmed = 0;
  let inProgress = 0;
  let unknown = missingResponses;
  let emptyTargets = responses.length === 0;
  let anyPartial = false;

  for (const r of responses) {
    if (r.overallPhase === StopPhase.PARTIAL) anyPartial = true;
    if (r.targets.length === 0) {
      emptyTargets = true;
      if (isInProgressStopPhase(r.overallPhase)) inProgress += 1;
      else unknown += 1;
      continue;
    }
    for (const t of r.targets) {
      if (t.phase === StopPhase.STOPPED) confirmed += 1;
      else if (isInProgressStopPhase(t.phase)) inProgress += 1;
      else {
        if (t.phase === StopPhase.PARTIAL) anyPartial = true;
        unknown += 1;
      }
    }
  }

  const requested = Math.max(requestedCount, allTargets.length + missingResponses);
  const overallPhase =
    emptyTargets && confirmed === 0 && inProgress === 0
      ? StopPhase.UNKNOWN
      : unknown > 0 || anyPartial
        ? confirmed > 0 || inProgress > 0
          ? StopPhase.PARTIAL
          : StopPhase.UNKNOWN
        : inProgress > 0
          ? StopPhase.STOP_REQUESTED
          : confirmed > 0
            ? StopPhase.STOPPED
            : StopPhase.UNKNOWN;

  return {
    requested,
    confirmed,
    inProgress,
    unknown,
    maxEpoch,
    overallPhase,
    emptyTargets,
    targets: allTargets,
  };
}

/** 从 Emergency STOP 响应中提取逐目标具体恢复参数（保留各自 targetKind 与 stopEpoch，绝不生成空目标）。 */
export function extractConcreteResumeTargets(
  scopeKind: string,
  scopeTargetId: string,
  responses: readonly EmergencyStopResponse[],
): ConcreteResumeTarget[] {
  const byKey = new Map<string, ConcreteResumeTarget>();
  const put = (target: ConcreteResumeTarget) => {
    const key = `${target.kind}:${target.targetId}`;
    const prev = byKey.get(key);
    if (!prev || target.stopEpoch > prev.stopEpoch) byKey.set(key, target);
  };

  for (const r of responses) {
    if (r.result?.status === OutcomeStatus.REJECTED) continue;
    if (r.targets.length > 0) {
      for (const t of r.targets) {
        const targetId = t.targetId.trim();
        const epoch = t.stopEpoch > 0n ? t.stopEpoch : r.stopEpoch;
        if (!targetId || epoch <= 0n || t.phase === StopPhase.RUNNING) continue;
        put({ kind: parseTargetKind(t.targetKind, scopeKind) ?? "node", targetId, stopEpoch: epoch });
      }
      continue;
    }
    const tid = scopeTargetId.trim();
    const kind = parseTargetKind(undefined, scopeKind);
    if (
      kind &&
      tid &&
      r.stopEpoch > 0n &&
      r.overallPhase !== StopPhase.UNKNOWN &&
      r.overallPhase !== StopPhase.RUNNING
    ) {
      put({ kind, targetId: tid, stopEpoch: r.stopEpoch });
    }
  }

  return Array.from(byKey.values());
}

export function createStopGateModal(ctx: AppContext): StopGateHandle {
  const backdrop = el("div", { class: "modal-backdrop hidden", role: "dialog", "aria-modal": "true" });
  const box = el("div", { class: "modal-box" });
  backdrop.appendChild(box);

  let isOpen = false;
  let activeScope: StopGateScope = { kind: "global" };
  let preGeneratedOpId = generateOpId();
  let holdRaf = 0;
  let holdStart = 0;
  let activeResultSlot: HTMLElement | null = null;
  let activeOpIdLine: HTMLElement | null = null;

  // 以服务端权威回执与 L1 stop_state:* 流为单源真相的活跃停机目标表
  let activeStops = new Map<string, ActiveStopEntry>();
  let replayBuffer: Map<string, ActiveStopEntry> | null = null;

  const stopEntryKey = (kind: string, targetId: string) =>
    kind === "global" ? "global" : `${kind}:${targetId}`;

  const ownedActiveNodeIds = (): string[] => {
    const cur = ctx.store.get();
    return cur.nodes
      .filter((n) => n.state === NodeLifecycleState.ACTIVE && isOwnedByPrincipal(n.ownerId, cur.principal))
      .map((n) => n.nodeId);
  };

  const buildFallbackCli = (kind: string, targetId: string, reason?: string): string => {
    if (kind === "node") return cliStopCommand({ node: targetId || "<node_id>", reason });
    if (kind === "swarm") return cliStopCommand({ swarm: targetId || "<swarm_id>", reason });
    if (kind === "agent") return cliStopCommand({ agent: targetId || "<agent_id>", reason });
    return cliStopCommandsForNodes(ownedActiveNodeIds(), reason);
  };

  const rotateOpId = () => {
    preGeneratedOpId = generateOpId();
    if (activeOpIdLine) activeOpIdLine.textContent = `幂等 op_id：${preGeneratedOpId}`;
  };

  const cancelHold = () => {
    if (holdRaf) {
      cancelAnimationFrame(holdRaf);
      holdRaf = 0;
    }
  };

  const close = () => {
    cancelHold();
    isOpen = false;
    backdrop.classList.add("hidden");
  };

  backdrop.addEventListener("mousedown", (ev) => {
    if (ev.target === backdrop) close();
  });

  const matchingResumeTargets = (scope: StopGateScope): ConcreteResumeTarget[] => {
    const out: ConcreteResumeTarget[] = [];
    for (const entry of activeStops.values()) {
      if (entry.scopeKind === "global" || !entry.targetId || entry.stopEpoch <= 0n) continue;
      if (scope.kind === "global" || (scope.targetId && entry.scopeKind === scope.kind && entry.targetId === scope.targetId)) {
        out.push({ kind: entry.scopeKind, targetId: entry.targetId, stopEpoch: entry.stopEpoch });
      }
    }
    return out;
  };

  const syncStoreFromActiveStops = (notice?: string) => {
    let maxEpoch = 0n;
    let anyPartial = false;
    let anyInProgress = false;
    let anyStopped = false;

    for (const entry of activeStops.values()) {
      if (entry.stopEpoch > maxEpoch) maxEpoch = entry.stopEpoch;
      if (entry.phase === StopPhase.PARTIAL) anyPartial = true;
      else if (entry.phase === StopPhase.STOPPED) anyStopped = true;
      else if (isInProgressStopPhase(entry.phase)) anyInProgress = true;
    }

    const nextPhase =
      activeStops.size === 0
        ? StopPhase.RUNNING
        : anyPartial
          ? StopPhase.PARTIAL
          : anyInProgress
            ? StopPhase.STOP_REQUESTED
            : anyStopped
              ? StopPhase.STOPPED
              : StopPhase.STOP_REQUESTED;

    ctx.store.update((prev) => ({
      ...prev,
      stopPhase: nextPhase,
      stopEpoch: nextPhase === StopPhase.RUNNING ? 0n : maxEpoch,
    }));

    if (isOpen && activeResultSlot && notice) {
      clearChildren(activeResultSlot);
      activeResultSlot.appendChild(
        el(
          "div",
          { class: "inline-bar mt-6" },
          renderStatusCode(STOP_PHASE_SEMANTICS[nextPhase]),
          el("span", { class: "mono muted" }, notice),
        ),
      );
      const targets = matchingResumeTargets(activeScope);
      if (nextPhase !== StopPhase.RUNNING && targets.length > 0) {
        renderResumeBar(activeResultSlot, targets);
      }
    }
  };

  const renderResumeBar = (slot: HTMLElement, targets: readonly ConcreteResumeTarget[]) => {
    if (targets.length === 0) {
      slot.appendChild(
        el("div", { class: "muted text-12 mt-8" }, "未记录到具体已停目标 ID，请指定具体 Node / Swarm / Agent 后再申请恢复运行。"),
      );
      return;
    }

    const summaryLabel =
      targets.length === 1
        ? `${targets[0].kind}:${targets[0].targetId} · epoch ${targets[0].stopEpoch.toString()}`
        : `${targets.length} 个具体目标`;
    const resumeBtn = el(
      "button",
      { type: "button", class: "btn btn-primary" },
      `申请显式恢复运行 (${summaryLabel})`,
    ) as HTMLButtonElement;
    const statusSlot = el("div", { class: "mt-6" });

    resumeBtn.addEventListener("click", () => {
      rotateOpId();
      void (async () => {
        resumeBtn.disabled = true;
        clearChildren(statusSlot);
        statusSlot.appendChild(el("div", { class: "muted text-12" }, "正在发送显式恢复请求…"));

        try {
          const pendingCards: Array<{ targetId: string; cardId: string }> = [];
          const failures: string[] = [];

          for (const t of targets) {
            const opKey = ctx.makeOpKey(`resume:${t.kind}:${t.targetId}`);
            const res = await ctx.executeOp(`申请恢复 ${t.targetId}`, opKey, () =>
              ctx.clients.swarm.resumeAfterStop({
                opKey,
                nodeId: t.kind === "node" ? t.targetId : "",
                swarmId: t.kind === "swarm" ? t.targetId : "",
                agentId: t.kind === "agent" ? t.targetId : "",
                expectedStopEpoch: t.stopEpoch,
                reason: "human explicit resume from web-console",
              }),
            );
            const rec = ctx.ledger.get(opKey.opId);
            if (res?.pendingCardId) {
              pendingCards.push({ targetId: t.targetId, cardId: res.pendingCardId });
            } else if (res?.overallPhase === StopPhase.RUNNING) {
              activeStops.delete(stopEntryKey(t.kind, t.targetId));
            } else {
              failures.push(`${t.targetId}: ${rec?.errorMessage || res?.result?.reason || "恢复未确认，请重试"}`);
            }
          }

          clearChildren(statusSlot);
          if (pendingCards.length > 0) {
            statusSlot.appendChild(
              el(
                "div",
                { class: "inline-bar" },
                ...pendingCards.map((pc) =>
                  renderTcbSignLink(pc.cardId, `签字恢复 ${pc.targetId}`, ctx.store.get().tcbOrigin),
                ),
              ),
            );
          }
          if (failures.length > 0) {
            statusSlot.appendChild(el("div", { class: "muted text-12" }, `恢复失败（可重试）：${failures.join("；")}`));
            return;
          }
          if (pendingCards.length === 0) {
            if (activeStops.size === 1 && activeStops.has("global")) activeStops.clear();
            syncStoreFromActiveStops("目标已显式恢复运行 (RUNNING)");
          }
        } catch (err) {
          clearChildren(statusSlot);
          statusSlot.appendChild(
            el("div", { class: "muted text-12" }, `恢复请求出错（可重试）：${err instanceof Error ? err.message : String(err)}`),
          );
        } finally {
          resumeBtn.disabled = false;
        }
      })();
    });

    slot.appendChild(el("div", { class: "mt-8" }, resumeBtn, statusSlot));
  };

  const renderResults = (
    slot: HTMLElement,
    summary: StopSummaryReport,
    kind: string,
    targetId: string,
    resumeTargets: readonly ConcreteResumeTarget[],
  ) => {
    clearChildren(slot);

    slot.appendChild(
      el(
        "div",
        { class: "inline-bar" },
        renderStatusCode(STOP_PHASE_SEMANTICS[summary.overallPhase]),
        el(
          "span",
          { class: "mono" },
          `已请求 ${summary.requested} · 已确认 ${summary.confirmed} · 进行中 ${summary.inProgress} · 未知 ${summary.unknown} · stop_epoch=${summary.maxEpoch.toString()}`,
        ),
      ),
    );
    if (summary.emptyTargets) {
      slot.appendChild(
        el("div", { class: "muted text-12 mt-6" }, "警告：服务端未返回任何已匹配目标，请核对节点登记状态，切勿视为已全量停止。"),
      );
    }
    if (summary.targets.length > 0) {
      slot.appendChild(
        el(
          "table",
          { class: "data-table mt-8" },
          el("thead", undefined, el("tr", undefined, el("th", undefined, "TARGET"), el("th", undefined, "PHASE"), el("th", undefined, "PIDS"), el("th", undefined, "DETAIL"))),
          el(
            "tbody",
            undefined,
            ...summary.targets.map((t) =>
              el(
                "tr",
                undefined,
                el("td", { class: "mono" }, t.targetId),
                el("td", undefined, renderStatusCode(STOP_PHASE_SEMANTICS[t.phase])),
                el("td", { class: "mono" }, t.remainingChildPids.join(", ") || "0"),
                el("td", { class: "muted" }, t.detail || "—"),
              ),
            ),
          ),
        ),
      );
    }
    if (summary.unknown > 0 || summary.inProgress > 0) {
      slot.appendChild(
        el("div", { class: "cli-preview mt-6" }, `部分目标尚未确认停止，可在本机直接执行：${buildFallbackCli(kind, targetId)}`),
      );
    }
    if (resumeTargets.length > 0) renderResumeBar(slot, resumeTargets);
  };

  const render = (initialScope: StopGateScope) => {
    clearChildren(box);
    const st = ctx.store.get();

    const scopeSelect = el(
      "select",
      { class: "select" },
      el("option", { value: "global", selected: initialScope.kind === "global" }, "我的全部节点（仅本 Owner 活跃节点）"),
      el("option", { value: "node", selected: initialScope.kind === "node" }, "指定节点"),
      el("option", { value: "swarm", selected: initialScope.kind === "swarm" }, "指定 Swarm"),
      el("option", { value: "agent", selected: initialScope.kind === "agent" }, "指定 Agent"),
    ) as HTMLSelectElement;
    const targetInput = el("input", {
      class: "input mono",
      type: "text",
      placeholder: "node_id / swarm_id / agent_id",
      value: initialScope.targetId ?? "",
    }) as HTMLInputElement;
    const reasonInput = el("input", {
      class: "input",
      type: "text",
      placeholder: "急停原因（将写入审计流）",
      value: "web-console emergency stop",
    }) as HTMLInputElement;

    const opIdLine = el("div", { class: "mono muted" });
    const cliLine = el("div", { class: "cli-preview" });
    activeOpIdLine = opIdLine;

    const refreshPreview = (regenerateOpId: boolean) => {
      if (regenerateOpId) preGeneratedOpId = generateOpId();
      const k = scopeSelect.value;
      targetInput.disabled = k === "global";
      cliLine.textContent = buildFallbackCli(k, targetInput.value.trim(), reasonInput.value.trim() || undefined);
      opIdLine.textContent = `幂等 op_id：${preGeneratedOpId}`;
    };

    const fill = el("div", { class: "hold-stop-line" });
    const holdLabel = el("span", undefined, "按住 1.2s（或长按 Space/Enter）执行 Emergency STOP");
    const holdBtn = el("button", { type: "button", class: "hold-stop-btn" }, fill, holdLabel) as HTMLButtonElement;
    const typeStopInput = el("input", {
      class: "input mono flex-1",
      type: "text",
      placeholder: "替代方式：输入 STOP 后按回车确认",
    }) as HTMLInputElement;
    const typeStopBtn = el("button", { type: "button", class: "btn btn-danger" }, "输入确认") as HTMLButtonElement;
    const resultSlot = el("div", { "aria-live": "assertive" });
    activeResultSlot = resultSlot;

    const onScopeChanged = () => {
      activeScope = {
        kind: scopeSelect.value as StopGateScope["kind"],
        targetId: scopeSelect.value === "global" ? undefined : targetInput.value.trim() || undefined,
      };
      clearChildren(resultSlot);
      const existing = matchingResumeTargets(activeScope);
      if (existing.length > 0) renderResumeBar(resultSlot, existing);
      refreshPreview(true);
    };
    scopeSelect.addEventListener("change", onScopeChanged);
    targetInput.addEventListener("input", onScopeChanged);
    reasonInput.addEventListener("input", () => refreshPreview(true));
    refreshPreview(false);

    const triggerStop = async () => {
      const k = scopeSelect.value;
      const tid = targetInput.value.trim();
      if (k !== "global" && !tid) {
        ctx.pushToast({ title: "请填写具体的目标标识后再执行急停", tone: "warn" });
        return;
      }

      const reqOpId = ctx.ledger.get(preGeneratedOpId) ? generateOpId() : preGeneratedOpId;
      rotateOpId();
      holdBtn.disabled = true;
      typeStopBtn.disabled = true;
      holdLabel.textContent = "正在经高优控制通道下发 STOP…";
      clearChildren(resultSlot);
      resultSlot.appendChild(el("div", { class: "muted text-12 mt-6" }, "正在等待急停控制通道回执…"));

      const reason = reasonInput.value.trim() || "web-console emergency stop";
      try {
        const responses: EmergencyStopResponse[] = [];
        let requestedCount = 0;

        if (k === "global") {
          const curState = ctx.store.get();
          if (curState.supportedFeatures.includes("emergency_stop_all_owned")) {
            requestedCount = 1;
            const opKey = ctx.makeOpKey("all_owned_nodes", reqOpId);
            const res = await ctx.executeOp("Emergency STOP（我的全部节点）", opKey, () =>
              ctx.clients.swarm.emergencyStop({ opKey, allOwnedNodes: true, reason }),
            );
            if (res) responses.push(res);
          } else {
            const ownedNodes = ownedActiveNodeIds();
            const targetNodeIds = ownedNodes.length > 0 ? ownedNodes : [curState.authorityId || "local"];
            requestedCount = targetNodeIds.length;
            for (const nid of targetNodeIds) {
              const opKey = ctx.makeOpKey(nid);
              const res = await ctx.executeOp(`Emergency STOP (${nid})`, opKey, () =>
                ctx.clients.swarm.emergencyStop({ opKey, nodeId: nid, reason }),
              );
              if (res) responses.push(res);
            }
          }
        } else {
          requestedCount = 1;
          const opKey = ctx.makeOpKey(tid, reqOpId);
          const res = await ctx.executeOp("Emergency STOP", opKey, () =>
            ctx.clients.swarm.emergencyStop({
              opKey,
              nodeId: k === "node" ? tid : "",
              swarmId: k === "swarm" ? tid : "",
              agentId: k === "agent" ? tid : "",
              reason,
            }),
          );
          if (res) responses.push(res);
        }

        if (responses.length === 0) {
          ctx.store.update((prev) => ({ ...prev, stopPhase: StopPhase.UNKNOWN, stopEpoch: 0n }));
          clearChildren(resultSlot);
          resultSlot.appendChild(
            el("div", { class: "muted text-12 mt-6" }, "急停请求未收到服务端回执（可重试或使用上方本机 nervctl stop 命令）。"),
          );
          return;
        }

        const summary = summarizeStopResponses(requestedCount, responses);
        const concreteTargets = extractConcreteResumeTargets(k, tid, responses);
        for (const t of concreteTargets) {
          const matched = summary.targets.find((x) => x.targetId.trim() === t.targetId);
          const phase =
            matched && isStoppedLikePhase(matched.phase)
              ? matched.phase
              : isStoppedLikePhase(summary.overallPhase)
                ? summary.overallPhase
                : StopPhase.STOPPED;
          activeStops.set(stopEntryKey(t.kind, t.targetId), {
            scopeKind: t.kind,
            targetId: t.targetId,
            stopEpoch: t.stopEpoch,
            phase,
          });
        }

        ctx.store.update((prev) => ({ ...prev, stopPhase: summary.overallPhase, stopEpoch: summary.maxEpoch }));
        if (isOpen && activeResultSlot === resultSlot) {
          renderResults(resultSlot, summary, k, tid, concreteTargets);
        }
      } catch (err) {
        clearChildren(resultSlot);
        resultSlot.appendChild(
          el("div", { class: "muted text-12 mt-6" }, `急停请求失败（可重试）：${err instanceof Error ? err.message : String(err)}`),
        );
      } finally {
        holdBtn.disabled = false;
        typeStopBtn.disabled = false;
        holdLabel.textContent = "按住 1.2s（或长按 Space/Enter）执行 Emergency STOP";
        fill.style.setProperty("width", "0%");
      }
    };

    const startHold = () => {
      if (holdBtn.disabled || holdRaf) return;
      holdStart = performance.now();
      const tick = (now: number) => {
        const pct = Math.min(100, ((now - holdStart) / HOLD_DURATION_MS) * 100);
        fill.style.setProperty("width", `${pct.toFixed(1)}%`);
        if (pct >= 100) {
          cancelHold();
          void triggerStop();
          return;
        }
        holdRaf = requestAnimationFrame(tick);
      };
      holdRaf = requestAnimationFrame(tick);
    };

    const stopHold = () => {
      cancelHold();
      fill.style.setProperty("width", "0%");
    };

    holdBtn.addEventListener("pointerdown", startHold);
    holdBtn.addEventListener("pointerup", stopHold);
    holdBtn.addEventListener("pointerleave", stopHold);
    holdBtn.addEventListener("pointercancel", stopHold);
    holdBtn.addEventListener("keydown", (ev) => {
      if ((ev.key === " " || ev.key === "Enter") && !ev.repeat) {
        ev.preventDefault();
        startHold();
      }
    });
    holdBtn.addEventListener("keyup", (ev) => {
      if (ev.key === " " || ev.key === "Enter") stopHold();
    });

    const submitTypedStop = () => {
      if (typeStopInput.value.trim().toUpperCase() !== "STOP") {
        ctx.pushToast({ title: "请输入大写 STOP 确认急停", tone: "warn" });
        return;
      }
      typeStopInput.value = "";
      void triggerStop();
    };
    typeStopBtn.addEventListener("click", submitTypedStop);
    typeStopInput.addEventListener("keydown", (ev) => {
      if (ev.key === "Enter" && !ev.isComposing) {
        ev.preventDefault();
        submitTypedStop();
      }
    });

    const closeBtn = el("button", { type: "button", class: "btn btn-ghost btn-sm" }, "关闭");
    closeBtn.addEventListener("click", close);

    const existingTargets = matchingResumeTargets(initialScope);
    if (st.stopPhase !== StopPhase.RUNNING && existingTargets.length > 0) {
      renderResumeBar(resultSlot, existingTargets);
    }

    box.append(
      el("div", { class: "panel-head" }, el("span", { class: "caps" }, "EMERGENCY STOP SAFETY GATE"), closeBtn),
      el(
        "div",
        { class: "panel-body form-stack" },
        el("div", { class: "field" }, el("label", undefined, "急停范围"), scopeSelect),
        el("div", { class: "field" }, el("label", undefined, "目标标识"), targetInput),
        el("div", { class: "field" }, el("label", undefined, "急停原因"), reasonInput),
        cliLine,
        opIdLine,
        holdBtn,
        el("div", { class: "inline-bar" }, typeStopInput, typeStopBtn),
        resultSlot,
      ),
    );
  };

  return {
    element: backdrop,
    open: (scope = { kind: "global" }) => {
      preGeneratedOpId = generateOpId();
      isOpen = true;
      activeScope = scope;
      backdrop.classList.remove("hidden");
      render(scope);
    },
    close,
    destroy: cancelHold,
    onStreamConnected: () => {
      replayBuffer = new Map();
    },
    onStreamDisconnected: () => {
      replayBuffer = null;
      if (isOpen && activeResultSlot) {
        clearChildren(activeResultSlot);
        activeResultSlot.appendChild(
          el("div", { class: "muted text-12 mt-6" }, "L1 控制流已断开，重连后将按服务端最新权威态自动刷新。"),
        );
        const targets = matchingResumeTargets(activeScope);
        if (targets.length > 0) renderResumeBar(activeResultSlot, targets);
      }
    },
    onAuthoritativeStopSignal: (signal) => {
      const key = stopEntryKey(signal.scopeKind, signal.targetId);
      if (replayBuffer) {
        if (isStoppedLikePhase(signal.phase)) {
          replayBuffer.set(key, {
            scopeKind: signal.scopeKind,
            targetId: signal.targetId,
            stopEpoch: signal.stopEpoch,
            phase: signal.phase,
          });
        }
        return;
      }

      if (signal.phase === StopPhase.RUNNING) {
        if (signal.scopeKind === "global") activeStops.clear();
        else activeStops.delete(key);
        syncStoreFromActiveStops(`权威控制流已确认恢复运行 (${signal.rawScopeKey} · e#${signal.stopEpoch.toString()})`);
        return;
      }

      if (isStoppedLikePhase(signal.phase)) {
        activeStops.set(key, {
          scopeKind: signal.scopeKind,
          targetId: signal.targetId,
          stopEpoch: signal.stopEpoch,
          phase: signal.phase,
        });
        syncStoreFromActiveStops(
          `权威控制流更新：${signal.rawScopeKey} · ${STOP_PHASE_SEMANTICS[signal.phase].code} · e#${signal.stopEpoch.toString()}`,
        );
      }
    },
    onStopStateSyncComplete: () => {
      if (!replayBuffer) return;
      activeStops = replayBuffer;
      replayBuffer = null;
      syncStoreFromActiveStops(
        activeStops.size > 0
          ? `重连已同步服务端停机状态（${activeStops.size} 个活跃停机目标）`
          : "重连已同步服务端状态：当前处于正常运行 (RUNNING)",
      );
    },
  };
}
