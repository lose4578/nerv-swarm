// 模块 ③：Agent 管理、卡住处置四件套、Explain 白盒与 L2 实时视口抽屉 — RFC-0003 §4.3。

import { create } from "@bufbuild/protobuf";
import {
  bytesToHex,
  AgentControlAction,
  CapabilityStatus,
  OwnershipMode,
  PromptMode,
  QuiesceState,
  WorkspaceBindingSchema,
  type Agent,
  type AgentExplanation,
} from "@nerv/sdk-ts";
import { PermissionMode } from "@nerv/sdk-ts/v1alpha1";
import {
  CAPABILITY_STATUS_SEMANTICS,
  cliAgentSpawn,
  describeAgentState,
  formatDurationMs,
  formatId,
  formatUsd,
  isOwnedByPrincipal,
  resolveSwarmDisplayName,
} from "@nerv/ui-core";
import { createAgentLaunchFields, type AgentLaunchValues } from "../components/agent-launch-fields";
import { icon } from "../components/icons";
import { openConfirmModal, openDangerTypeConfirmModal } from "../components/modal";
import {
  renderEmptyState,
  renderIdChip,
  renderRefChip,
  renderStatusCode,
  renderTcbSignLink,
} from "../components/primitives";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";

/** 复用表单：手动拉起 Agent（复用节点/远端目录/驱动/模型/Effort/4档权限级联选择器，保留全部手动能力）。 */
export function openSpawnAgentDrawer(ctx: AppContext, defaultSwarmId = ""): void {
  ctx.openDrawer({
    title: "拉起 Agent",
    badge: "START AGENT",
    render: (body) => {
      const st = ctx.store.get();
      const swarmIds = Array.from(
        new Set([...st.swarms.map((s) => s.swarmId), ...st.dashboard.swarms.map((s) => s.swarmId)]),
      );
      const initialSwarm =
        defaultSwarmId && swarmIds.includes(defaultSwarmId) ? defaultSwarmId : swarmIds[0] ?? "";
      const swarmSel = el(
        "select",
        { class: "select", "data-spawn-field": "swarmId" },
        ...swarmIds.map((sid) =>
          el("option", { value: sid, selected: sid === initialSwarm }, resolveSwarmDisplayName(sid, st)),
        ),
      ) as HTMLSelectElement;
      swarmSel.value = initialSwarm;

      const profileSel = el(
        "select",
        { class: "select", "data-spawn-field": "profile" },
        el("option", { value: "" }, "不绑定 Profile（直接参数启动）"),
        ...st.profiles.map((pr) =>
          el(
            "option",
            { value: pr.profileName },
            `${pr.profileName} · ${formatId(pr.profileDigest, 8, 4)}`,
          ),
        ),
      ) as HTMLSelectElement;

      const roleSel = el(
        "select",
        { class: "select", "data-spawn-field": "role" },
        ...["worker", "coordinator", "verifier", "monitor", "envoy", "doc-gardener"].map((r) =>
          el("option", { value: r }, r),
        ),
      ) as HTMLSelectElement;
      roleSel.value = "worker";

      const nameInput = el("input", {
        class: "input mono",
        type: "text",
        placeholder: "Agent 名称（如 worker-api）",
        "data-spawn-field": "name",
      }) as HTMLInputElement;
      const repoInput = el("input", {
        class: "input mono",
        type: "text",
        placeholder: "repo_id（可选 WorkspaceBinding）",
        "data-spawn-field": "repoId",
      }) as HTMLInputElement;
      const taskInput = el("textarea", {
        class: "textarea",
        placeholder: "初始任务说明（可选）",
        "data-spawn-field": "initialTask",
      }) as HTMLTextAreaElement;

      const cliLine = el("div", { class: "cli-preview" });
      let currentLaunch: AgentLaunchValues | undefined;

      const updateCli = (override?: AgentLaunchValues) => {
        if (override) currentLaunch = override;
        cliLine.textContent = cliAgentSpawn({
          swarm: swarmSel.value || undefined,
          node: currentLaunch?.nodeId || undefined,
          profile: profileSel.value || undefined,
          harness: currentLaunch?.harness || undefined,
          model: currentLaunch?.model || undefined,
          role: roleSel.value,
          name: nameInput.value.trim() || undefined,
        });
      };

      const launchFields = createAgentLaunchFields(ctx, {
        idPrefix: "spawn",
        initialPermissionMode: PermissionMode.AUTO_WORKSPACE,
        onChange: (vals) => updateCli(vals),
      });
      currentLaunch = launchFields.getValues();

      for (const n of [swarmSel, profileSel, roleSel, nameInput]) {
        n.addEventListener("input", () => updateCli());
        n.addEventListener("change", () => updateCli());
      }
      updateCli();

      const errorSlot = el("div", { class: "modal-error hidden", role: "alert", "data-spawn-error": "true" });
      const cardSlot = el("div");
      const submitBtn = el(
        "button",
        { type: "submit", class: "btn btn-primary", "data-spawn-action": "submit" },
        "拉起 Agent",
      ) as HTMLButtonElement;

      const showError = (msg: string) => {
        clearChildren(errorSlot);
        errorSlot.appendChild(document.createTextNode(msg));
        errorSlot.classList.remove("hidden");
      };

      const form = el(
        "form",
        { class: "form-stack", "data-spawn-form": "true" },
        el("div", { class: "field" }, el("label", undefined, "目标 Swarm"), swarmSel),
        launchFields.element,
        el("div", { class: "field" }, el("label", undefined, "Launch Profile（可选，携带 digest 校验）"), profileSel),
        el("div", { class: "field" }, el("label", undefined, "角色（对应 MCP 7/8/10/13 端点）"), roleSel),
        el("div", { class: "field" }, el("label", undefined, "Agent 名称"), nameInput),
        el("div", { class: "field" }, el("label", undefined, "工作区 repo_id（可选）"), repoInput),
        el("div", { class: "field" }, el("label", undefined, "初始任务"), taskInput),
        cliLine,
        errorSlot,
        submitBtn,
        cardSlot,
      );

      form.addEventListener("submit", (ev) => {
        ev.preventDefault();
        void (async () => {
          clearChildren(errorSlot);
          errorSlot.classList.add("hidden");
          const launch = launchFields.getValues();
          if (!launch.nodeId) {
            showError("请选择一个在线 ACTIVE 节点。");
            return;
          }
          if (!launch.harness) {
            showError("请选择该节点已安装的驱动。");
            return;
          }
          submitBtn.disabled = true;
          const swarmId = swarmSel.value;
          const selectedProfile = ctx.store
            .get()
            .profiles.find((pr) => pr.profileName === profileSel.value);
          const opKey = ctx.makeOpKey(swarmId || "agents");
          // G-29：通过 nerv.v1alpha1.AgentLifecycleService.StartAgent 发起并传递目录/权限/Effort/digest
          const res = await ctx.executeOp("拉起 Agent", opKey, () =>
            ctx.v1alpha1.agentLifecycle.startAgent({
              opKey,
              swarmId,
              nodeId: launch.nodeId,
              harness: launch.harness,
              model: launch.model,
              effort: launch.effort,
              workDir: launch.workDir,
              permissionMode: launch.permissionMode,
              role: roleSel.value,
              profileName: selectedProfile?.profileName ?? "",
              expectedProfileDigest: selectedProfile?.profileDigest ?? "",
              name: nameInput.value.trim(),
              promptMode: selectedProfile?.promptMode ?? PromptMode.DEFAULT,
              workspaceBinding: repoInput.value.trim()
                ? create(WorkspaceBindingSchema, { repoId: repoInput.value.trim() })
                : undefined,
              initialTaskBody: taskInput.value.trim(),
            }),
          );
          submitBtn.disabled = false;
          if (res?.pendingCardId) {
            clearChildren(cardSlot);
            const digestHex =
              res.effectivePlanDigest && res.effectivePlanDigest.length > 0
                ? formatId(bytesToHex(res.effectivePlanDigest), 10, 6)
                : "";
            cardSlot.appendChild(
              el(
                "div",
                { class: "needs-you-strip" },
                el(
                  "span",
                  undefined,
                  digestHex
                    ? `超出节点 Delegation 包络，需要主权签字 (plan ${digestHex})`
                    : "超出节点 Delegation 包络，需要主权签字",
                ),
                renderTcbSignLink(res.pendingCardId, "前往签字", ctx.store.get().tcbOrigin),
              ),
            );
          } else if (res?.agent) {
            await ctx.refreshAll();
            ctx.closeDrawer();
          }
        })();
      });

      body.appendChild(form);
      return () => launchFields.destroy();
    },
  });
}

/** 渲染 Agent 详情 + Explain 五段白盒 + 卡住处置四件套 + L2 实时视口。 */
export function openAgentDetailDrawer(ctx: AppContext, agent: Agent): void {
  const me = ctx.store.get().principal;
  // G-30：优先以服务端 redacted 裁决为准，再结合本地 principal 校验
  const owned = !agent.redacted && isOwnedByPrincipal(agent.ownerId, me);
  const refCb = { resolveRef: (uri: string) => ctx.resolveRefCached(uri) };

  ctx.openDrawer({
    title: agent.name || formatId(agent.agentId),
    badge: agent.role.toUpperCase(),
    mode: "l2",
    render: (body) => {
      let l2Abort: AbortController | null = null;
      let interestRev = 0n;
      let l2Paused = false;
      let activeL2Tab: "token" | "tool" | "pty" = "token";
      let tokenBuf = "";
      let toolLogs: string[] = [];
      let ptyText = "";
      let l2Status = "IDLE";
      let lastExp: AgentExplanation | undefined;

      const headBar = el(
        "div",
        { class: "inline-bar" },
        renderStatusCode(describeAgentState(agent.runtimeState, agent.blockedKind)),
        el("span", { class: "mono fg2" }, `turn_open=${String(agent.turnOpen)}`),
        el("span", { class: "mono fg2" }, QuiesceState[agent.quiesceState] ?? "—"),
        !owned
          ? renderStatusCode({
              code: `ISOLATED · owner=${agent.ownerId}`,
              label: "跨 Owner 只读状态",
              tone: "isolated",
              needsHuman: false,
            })
          : null,
      );

      const explainSlot = el("div", { class: "form-stack" });
      const steerSlot = el("div");

      // 仅同 Owner 渲染控制按钮（共看分控：跨 Owner 不渲染而非置灰诱导）
      const controlBar = el("div", { class: "inline-bar" });
      const loadExplain = async () => {
        clearChildren(explainSlot);
        explainSlot.appendChild(el("div", { class: "muted mono" }, "正在拉取 ExplainAgent 白盒诊断…"));
        try {
          const res = await ctx.clients.diagnostic.explainAgent({ agentId: agent.agentId });
          if (res.explanation) {
            lastExp = res.explanation;
            renderExplainWhitebox(explainSlot, res.explanation, refCb, ctx);
          }
        } catch (err) {
          clearChildren(explainSlot);
          explainSlot.appendChild(
            el("div", { class: "muted" }, `Explain 失败：${err instanceof Error ? err.message : String(err)}`),
          );
        }
      };

      const explainBtn = el("button", { type: "button", class: "btn btn-sm" }, "Explain");
      explainBtn.addEventListener("click", () => void loadExplain());
      controlBar.appendChild(explainBtn);

      if (owned) {
        const cancelBtn = el("button", { type: "button", class: "btn btn-sm" }, "Cancel");
        cancelBtn.addEventListener("click", () => {
          void (async () => {
            const ok = await openConfirmModal({
              title: "中止当前回合 (CancelTurn)",
              badge: "CANCEL TURN",
              message: `确认中止 ${agent.agentId} 当前回合？`,
              confirmLabel: "中止回合",
              tone: "signal",
            });
            if (!ok) return;
            const opKey = ctx.makeOpKey(agent.agentId);
            void ctx.executeOp(`CancelTurn ${agent.agentId}`, opKey, () =>
              ctx.clients.swarm.cancelTurn({ opKey, agentId: agent.agentId, reason: "web-console cancel" }),
            );
          })();
        });

        const steerBtn = el("button", { type: "button", class: "btn btn-sm" }, "Steer");
        steerBtn.addEventListener("click", () => {
          clearChildren(steerSlot);
          const inp = el("input", {
            class: "input flex-1",
            type: "text",
            placeholder: "输入即时纠偏内容…",
          }) as HTMLInputElement;
          const send = el("button", { type: "button", class: "btn btn-primary btn-sm" }, "发送 Steer");
          send.addEventListener("click", () => {
            const text = inp.value.trim();
            if (!text) return;
            const opKey = ctx.makeOpKey(agent.agentId);
            void ctx.executeOp(`Steer ${agent.agentId}`, opKey, () =>
              ctx.clients.swarm.controlAgent({
                opKey,
                agentId: agent.agentId,
                action: AgentControlAction.STEER,
                steerBody: text,
              }),
            );
            clearChildren(steerSlot);
          });
          steerSlot.appendChild(el("div", { class: "inline-bar" }, inp, send));
          inp.focus();
        });

        const killBtn = el("button", { type: "button", class: "btn btn-danger btn-sm" }, "Kill");
        killBtn.addEventListener("click", () => {
          void (async () => {
            const tail = (agent.name || agent.agentId).slice(-4);
            const ok = await openDangerTypeConfirmModal({
              title: `终止 Agent (${agent.name || agent.agentId})`,
              badge: "DANGER · KILL",
              message: "将立即终止目标 Agent 进程并将其状态置为 DEAD。",
              expectedText: tail,
              inputLabel: `请输入 Agent 名称尾 4 位（${tail}）确认 Kill`,
              confirmLabel: "确认 Kill",
            });
            if (!ok) return;
            const opKey = ctx.makeOpKey(agent.agentId);
            void ctx
              .executeOp(`Kill ${agent.agentId}`, opKey, () =>
                ctx.clients.swarm.controlAgent({
                  opKey,
                  agentId: agent.agentId,
                  action: AgentControlAction.KILL,
                  reason: "web-console kill",
                }),
              )
              .then(() => void ctx.refreshAll());
          })();
        });

        const respawnBtn = el("button", { type: "button", class: "btn btn-sm" }, "Respawn");
        respawnBtn.addEventListener("click", () => {
          void (async () => {
            const ok = await openConfirmModal({
              title: "基于 Handoff 重生 Agent",
              badge: "RESPAWN",
              message: `确认基于最新 Handoff 快照重生 ${agent.agentId} (--from-handoff)？`,
              confirmLabel: "确认 Respawn",
              tone: "primary",
            });
            if (!ok) return;
            const opKey = ctx.makeOpKey(agent.agentId);
            void ctx
              .executeOp(`Respawn ${agent.agentId}`, opKey, () =>
                ctx.clients.swarm.controlAgent({
                  opKey,
                  agentId: agent.agentId,
                  action: AgentControlAction.RESPAWN_FROM_HANDOFF,
                  reason: "web-console respawn",
                }),
              )
              .then(() => void ctx.refreshAll());
          })();
        });

        controlBar.append(cancelBtn, steerBtn, killBtn, respawnBtn);

        if (agent.ownership === OwnershipMode.BRIDGED) {
          const promoteBtn = el("button", { type: "button", class: "btn btn-ghost btn-sm" }, "Promote");
          promoteBtn.addEventListener("click", () => {
            const opKey = ctx.makeOpKey(agent.agentId);
            void ctx.executeOp(`Promote ${agent.agentId}`, opKey, () =>
              ctx.clients.swarm.promoteSession({
                opKey,
                projectId: ctx.store.get().projects[0]?.projectId || "default",
                profileName: "local",
                sourceAgentId: agent.agentId,
                adopt: false,
              }),
            );
          });
          controlBar.appendChild(promoteBtn);
        }
      }

      // 概要信息（点开详情后同时展示项目名与可复制技术 Swarm ID）
      const stDetail = ctx.store.get();
      const summary = el(
        "dl",
        { class: "kv-grid" },
        el("dt", undefined, "Agent ID"),
        el("dd", undefined, renderIdChip(agent.agentId)),
        el("dt", undefined, "所属项目"),
        el("dd", undefined, agent.swarmId ? resolveSwarmDisplayName(agent.swarmId, stDetail) : "—"),
        el("dt", undefined, "Swarm / Node"),
        el(
          "dd",
          { class: "inline-bar" },
          agent.swarmId ? renderIdChip(agent.swarmId) : el("span", { class: "muted" }, "—"),
          el("span", { class: "mono fg2" }, `· ${agent.nodeId || "—"}`),
        ),
        el("dt", undefined, "Harness / Model"),
        el("dd", { class: "mono" }, `${agent.harness || "—"} / ${agent.model || "default"}`),
        el("dt", undefined, "所有权 / 代次"),
        el("dd", { class: "mono" }, `${OwnershipMode[agent.ownership] ?? "—"} · run#${agent.runEpoch.toString()} · stop#${agent.stopEpoch.toString()}`),
        el("dt", undefined, "工作区"),
        el("dd", { class: "mono" }, agent.workspaceBinding?.repoId || "—"),
      );

      // L2 实时视口（干净面板，零角标装饰，跨 Owner 显式隔离且绝不发起订阅）
      const l2Box = el("div", { class: "panel" });
      const l2Head = el("div", { class: "panel-head" });
      const l2Body = el("div", { class: "l2-viewport" });
      l2Box.append(l2Head, l2Body);

      const renderL2 = () => {
        clearChildren(l2Head);
        clearChildren(l2Body);

        if (!owned) {
          l2Head.append(el("span", { class: "caps" }, "L2 LIVE SURFACE"), el("span", { class: "mono muted" }, "ISOLATED"));
          l2Body.appendChild(
            el(
              "div",
              { class: "isolated-box" },
              el("div", { class: "mono" }, `ISOLATED · 跨 Owner (${agent.ownerId || "redacted"}) 的 L2 详细流不可见`),
              el("div", { class: "mt-6 text-12" }, "遵循 Doc 03 共看分控红线，不发起 SurfaceDetail 订阅。"),
            ),
          );
          return;
        }

        const tabBar = el(
          "div",
          { class: "tabs" },
          ...(
            [
              ["token", "Token"],
              ["tool", "Tool"],
              ["pty", "PTY"],
            ] as const
          ).map(([t, label]) => {
            const b = el("button", { type: "button", class: activeL2Tab === t ? "tab-btn active" : "tab-btn" }, label);
            b.addEventListener("click", () => {
              activeL2Tab = t;
              renderL2();
            });
            return b;
          }),
        );

        const pauseBtn = el("button", { type: "button", class: "btn btn-sm" }, l2Paused ? "继续" : "暂停");
        pauseBtn.addEventListener("click", () => {
          l2Paused = !l2Paused;
          renderL2();
        });

        l2Head.append(
          el("div", { class: "inline-bar" }, tabBar, el("span", { class: "mono muted" }, `${l2Status} · rev ${interestRev.toString()}`)),
          pauseBtn,
        );

        if (activeL2Tab === "token") {
          l2Body.appendChild(
            document.createTextNode(
              tokenBuf || (l2Status === "READY" ? "已连接 L2 详细流，等待驱动输出增量…" : "暂无 L2 Token 增量流。"),
            ),
          );
          if (l2Status === "LIVE") {
            l2Body.appendChild(el("span", { class: "cursor-thin" }));
          }
        } else if (activeL2Tab === "tool") {
          l2Body.textContent = toolLogs.length > 0 ? toolLogs.join("\n---\n") : "暂无 Tool Diff 增量。";
        } else {
          l2Body.textContent = ptyText || "暂无 PTY 视口帧。";
        }
      };

      const startL2Stream = () => {
        if (!owned) return;
        const ac = new AbortController();
        l2Abort = ac;
        interestRev += 1n;
        l2Status = "SUBSCRIBING";
        renderL2();
        const subId = `l2-${ctx.clientId}-${agent.agentId}`;
        const dec = new TextDecoder();
        void (async () => {
          try {
            for await (const frame of ctx.v1alpha1.surfaceDetail.watchSurfaceDetail(
              {
                subscriptionId: subId,
                interestRev,
                scopeRefs: [],
                agentIds: [agent.agentId],
              },
              { signal: ac.signal },
            )) {
              if (ac.signal.aborted) break;
              if (frame.frame.case === "initialBarriers") {
                // 仅屏障就绪时不伪装 LIVE，待收到真实增量块后切 LIVE
                l2Status = "READY";
                if (!l2Paused) renderL2();
              } else if (frame.frame.case === "chunk") {
                const c = frame.frame.value;
                l2Status = c.transientGap || c.chunkKind === "transient_gap" ? "GAP" : "LIVE";
                const text = c.payload.length > 0 ? dec.decode(c.payload) : "";
                if (c.chunkKind === "token_delta" && text) {
                  tokenBuf = (tokenBuf + text).slice(-20_000);
                } else if (c.chunkKind === "tool_diff" && text) {
                  toolLogs = [...toolLogs, text].slice(-50);
                } else if (c.chunkKind === "pty_viewport" && text) {
                  ptyText = text;
                }
                if (!l2Paused) renderL2();
              } else if (frame.frame.case === "missed") {
                l2Status = "GAP";
                if (!l2Paused) renderL2();
                break;
              }
            }
          } catch {
            if (!ac.signal.aborted) {
              l2Status = "OFFLINE";
              renderL2();
            }
          }
        })();
      };

      body.append(headBar, controlBar, steerSlot, summary, l2Box, explainSlot);
      renderL2();
      startL2Stream();
      void loadExplain();

      return () => {
        l2Abort?.abort();
        if (owned && interestRev > 0n) {
          void ctx.v1alpha1.surfaceDetail
            .updateSurfaceInterest({
              subscriptionId: `l2-${ctx.clientId}-${agent.agentId}`,
              interestRev: interestRev + 1n,
              scopeRefs: [],
              agentIds: [],
            })
            .catch(() => undefined);
        }
        void lastExp;
      };
    },
  });
}

function renderExplainWhitebox(
  slot: HTMLElement,
  exp: AgentExplanation,
  refCb: { resolveRef: (uri: string) => Promise<never> } | { resolveRef: (uri: string) => Promise<any> },
  ctx: AppContext,
): void {
  clearChildren(slot);
  const copyBtn = el("button", { type: "button", class: "btn btn-sm" }, "复制 JSON");
  copyBtn.addEventListener("click", () => {
    const json = JSON.stringify(exp, (_, v) => (typeof v === "bigint" ? v.toString() : v), 2);
    if (navigator.clipboard) void navigator.clipboard.writeText(json);
    ctx.pushToast({ title: "已复制 Explain JSON", tone: "neutral" });
  });

  slot.appendChild(
    el(
      "div",
      { class: "panel" },
      el("div", { class: "panel-head" }, el("span", { class: "caps" }, "EXPLAIN WHITEBOX"), copyBtn),
      el(
        "div",
        { class: "panel-body form-stack" },
        // 1. 进程与所有权
        el(
          "details",
          { open: true },
          el("summary", { class: "caps" }, "1. 进程与所有权"),
          el(
            "dl",
            { class: "kv-grid mt-6" },
            el("dt", undefined, "Holder / Draining"),
            el("dd", { class: "mono" }, `${exp.holderVersion || "—"} · draining=${String(exp.holderDraining)}`),
            el("dt", undefined, "control_rev / conn_epoch"),
            el("dd", { class: "mono" }, `${exp.controlRev.toString()} / ${exp.connEpoch.toString()}`),
            el("dt", undefined, "PGID / Live PIDs"),
            el("dd", { class: "mono" }, `${exp.processGroupId} · [${exp.liveChildPids.join(", ")}]`),
          ),
        ),
        // 2. 能力实测
        el(
          "details",
          undefined,
          el("summary", { class: "caps" }, `2. 能力实测 (${exp.capabilityEvidence?.entries.length ?? 0})`),
          exp.capabilityEvidence
            ? el(
                "table",
                { class: "data-table mt-6" },
                el(
                  "tbody",
                  undefined,
                  ...exp.capabilityEvidence.entries.map((e) => {
                    const s = CAPABILITY_STATUS_SEMANTICS[e.status];
                    return el(
                      "tr",
                      undefined,
                      el("td", { class: "mono" }, e.capability),
                      el("td", { class: "mono" }, `${s.symbol} ${CapabilityStatus[e.status]}`),
                      el("td", { class: "muted" }, e.note || "—"),
                    );
                  }),
                ),
              )
            : el("div", { class: "muted" }, "无实测能力矩阵"),
        ),
        // 3. 双谓词与投递
        el(
          "details",
          { open: true },
          el("summary", { class: "caps" }, "3. 双谓词与投递"),
          el(
            "dl",
            { class: "kv-grid mt-6" },
            el("dt", undefined, "双谓词"),
            el("dd", { class: "mono" }, `turn_open=${String(exp.turnOpen)} · quiesce=${QuiesceState[exp.quiesceState]}`),
            el("dt", undefined, "draft_wait"),
            el("dd", { class: "mono" }, exp.draftWaitActive ? `ACTIVE · ${formatDurationMs(exp.draftWaitRemainingMs)}` : "OFF"),
            el("dt", undefined, "阻塞归因"),
            el("dd", { class: "mono" }, exp.blockedReason || "无"),
          ),
        ),
        // 4. 游标覆盖与在途
        el(
          "details",
          undefined,
          el("summary", { class: "caps" }, `4. 游标覆盖 (${exp.coverages.length})`),
          el(
            "div",
            { class: "form-stack mt-6" },
            ...exp.coverages.map((c) =>
              el(
                "div",
                { class: "mono text-11" },
                `${c.scopeRef} · offered=${c.offeredRange || "—"} · accepted=${c.driverAcceptedRange || "—"} · ack=${c.acknowledgedCoverageRange || "—"}`,
              ),
            ),
          ),
        ),
        // 5. 策略与联锁
        el(
          "details",
          undefined,
          el("summary", { class: "caps" }, "5. 策略、MCP 与联锁"),
          el(
            "dl",
            { class: "kv-grid mt-6" },
            el("dt", undefined, "MCP 端点 / SHA"),
            el("dd", { class: "mono" }, `${exp.mcpEndpointPath || "—"} · ${formatId(exp.toolsListSha256, 8, 6)}`),
            el("dt", undefined, "剩余唤醒 / 预算"),
            el("dd", { class: "mono" }, `${exp.remainingWindowWakeups} · ${formatUsd(exp.remainingUsdMicros)}`),
            el("dt", undefined, "挂起卡片"),
            el(
              "dd",
              { class: "inline-bar" },
              ...(exp.pendingCardIds.length > 0
                ? exp.pendingCardIds.map((cid) => renderTcbSignLink(cid, cid, ctx.store.get().tcbOrigin))
                : [el("span", { class: "muted" }, "无")]),
            ),
          ),
        ),
      ),
    ),
  );
  void refCb;
  void renderRefChip;
}

export function mountAgentsView(
  container: HTMLElement,
  ctx: AppContext,
  focusedAgentId?: string,
): { update: () => void } {
  let groupBy: "swarm" | "node" | "role" = "swarm";
  let search = "";

  const root = el("div", { class: "view-container" });
  const titleEl = el("h1", { class: "view-title" });
  const listSlot = el("div", { class: "form-stack" });

  const searchInput = el("input", {
    class: "input",
    type: "search",
    placeholder: "筛选 Agent 名称 / Swarm / Harness…",
  }) as HTMLInputElement;

  const groupTabs = el("div", { class: "tabs" });
  const renderGroupTabs = () => {
    clearChildren(groupTabs);
    for (const [key, label] of [
      ["swarm", "按 Swarm"],
      ["node", "按 Node"],
      ["role", "按 Role"],
    ] as const) {
      const b = el("button", { type: "button", class: groupBy === key ? "tab-btn active" : "tab-btn" }, label);
      b.addEventListener("click", () => {
        groupBy = key;
        renderGroupTabs();
        renderList();
      });
      groupTabs.appendChild(b);
    }
  };

  const renderList = () => {
    const st = ctx.store.get();
    const me = st.principal;
    titleEl.textContent = `Agent 与 L2 遥测 · ${st.agents.length}`;
    clearChildren(listSlot);
    const q = search.trim().toLowerCase();
    const filtered = st.agents.filter(
      (a) =>
        !q ||
        a.agentId.toLowerCase().includes(q) ||
        a.name.toLowerCase().includes(q) ||
        a.swarmId.toLowerCase().includes(q) ||
        resolveSwarmDisplayName(a.swarmId, st).toLowerCase().includes(q) ||
        a.harness.toLowerCase().includes(q),
    );

    if (filtered.length === 0) {
      listSlot.appendChild(
        renderEmptyState("未找到匹配的 Agent 实例。", "拉起 Agent", () => openSpawnAgentDrawer(ctx)),
      );
      return;
    }

    const groups = new Map<string, Agent[]>();
    for (const ag of filtered) {
      const k =
        groupBy === "node" ? ag.nodeId || "unassigned" : groupBy === "role" ? ag.role || "worker" : ag.swarmId || "unassigned";
      const arr = groups.get(k) ?? [];
      arr.push(ag);
      groups.set(k, arr);
    }

    for (const [groupKey, list] of groups) {
      const tbody = el("tbody");
      for (const ag of list) {
        const owned = !ag.redacted && isOwnedByPrincipal(ag.ownerId, me);
        const row = el(
          "tr",
          {
            class: owned ? "cursor-pointer" : "row-isolated cursor-pointer",
            "data-agent-owner-isolated": owned ? undefined : "true",
          },
          el(
            "td",
            undefined,
            owned
              ? renderStatusCode(describeAgentState(ag.runtimeState, ag.blockedKind))
              : renderStatusCode({
                  code: `ISOLATED · ${ag.ownerId || "redacted"}`,
                  label: "跨 Owner 隔离（仅状态可见）",
                  tone: "isolated",
                  needsHuman: false,
                }),
          ),
          el("td", { class: "mono" }, ag.name || formatId(ag.agentId)),
          el(
            "td",
            { class: "fg2", "data-agent-swarm-label": ag.swarmId || "" },
            ag.swarmId ? resolveSwarmDisplayName(ag.swarmId, st) : "—",
          ),
          el("td", { class: "mono fg2" }, `${ag.harness || "—"}/${ag.model || "default"}`),
          el("td", { class: "mono" }, ag.turnOpen ? "turn●" : "—"),
          el("td", { class: "mono fg2" }, `r#${ag.runEpoch.toString()}`),
          el(
            "td",
            undefined,
            owned
              ? (() => {
                  const detailBtn = el("button", { type: "button", class: "btn btn-sm" }, "详情 / L2");
                  detailBtn.addEventListener("click", (ev) => {
                    ev.stopPropagation();
                    openAgentDetailDrawer(ctx, ag);
                  });
                  return detailBtn;
                })()
              : el("span", { class: "mono muted" }, "仅状态可见"),
          ),
        );
        row.addEventListener("click", () => openAgentDetailDrawer(ctx, ag));
        tbody.appendChild(row);
      }

      const groupTitle =
        groupBy === "swarm"
          ? groupKey === "unassigned"
            ? "未归属项目"
            : resolveSwarmDisplayName(groupKey, st)
          : groupKey;

      listSlot.appendChild(
        el(
          "section",
          { class: "panel" },
          el(
            "div",
            { class: "panel-head" },
            el("span", { class: "caps", "data-agent-group-title": groupKey }, `${groupTitle} · ${list.length} AGENTS`),
          ),
          el(
            "table",
            { class: "data-table" },
            el(
              "thead",
              undefined,
              el(
                "tr",
                undefined,
                el("th", undefined, "STATE"),
                el("th", undefined, "AGENT"),
                el("th", undefined, "项目"),
                el("th", undefined, "HARNESS / MODEL"),
                el("th", undefined, "TURN"),
                el("th", undefined, "EPOCH"),
                el("th", undefined, "CONTROL"),
              ),
            ),
            tbody,
          ),
        ),
      );
    }
  };

  searchInput.addEventListener("input", () => {
    search = searchInput.value;
    renderList();
  });

  const spawnBtn = el("button", { type: "button", class: "btn btn-primary" }, icon("plus", 14), "拉起 Agent");
  spawnBtn.addEventListener("click", () => openSpawnAgentDrawer(ctx));

  root.append(
    el(
      "div",
      { class: "view-header" },
      titleEl,
      el("div", { class: "inline-bar" }, groupTabs, searchInput, spawnBtn),
    ),
    listSlot,
  );

  renderGroupTabs();
  renderList();
  clearChildren(container);
  container.appendChild(root);

  // 仅在首次路由进入时按 focusedAgentId 自动打开抽屉；后续 Store 刷新绝不重开已关闭抽屉
  if (focusedAgentId) {
    const hit = ctx.store.get().agents.find((a) => a.agentId === focusedAgentId || a.name === focusedAgentId);
    if (hit) openAgentDetailDrawer(ctx, hit);
  }

  return { update: renderList };
}
