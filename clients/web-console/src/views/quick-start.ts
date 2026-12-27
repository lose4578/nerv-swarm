// 「一键开干（Agent-First 领路启动）」主入口抽屉：
// 首次启动只需选一个领路 Agent（默认 role="coordinator"），启动后直达 /chat/<swarmId> 对话，
// 由领路 Agent 代劳跨节点拉起与编排子 Worker；同时完整保留手动管理与高级设置折叠项。

import { create } from "@bufbuild/protobuf";
import {
  bytesToHex,
  OutcomeStatus,
  PromptMode,
  WorkspaceBindingSchema,
} from "@nerv/sdk-ts";
import { PermissionMode } from "@nerv/sdk-ts/v1alpha1";
import { formatId } from "@nerv/ui-core";
import { createAgentLaunchFields } from "../components/agent-launch-fields";
import { icon } from "../components/icons";
import { renderTcbSignLink } from "../components/primitives";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";

export interface QuickStartOptions {
  readonly defaultSwarmId?: string;
  readonly initialWorkDir?: string;
}

const NEW_SWARM_VALUE = "__new__";

/** 根据工作目录末段名称推导默认 Project / Swarm 名称，无有效目录段时回退 quick-start。 */
export function deriveProjectNameFromWorkDir(workDir: string): string {
  const cleaned = workDir.trim().replace(/[\\/]+$/, "");
  if (!cleaned || cleaned === "~" || cleaned === "." || /^[A-Za-z]:$/.test(cleaned)) {
    return "quick-start";
  }
  const parts = cleaned.split(/[\\/]+/).filter(Boolean);
  const last = parts[parts.length - 1] ?? "";
  const sanitized = last.replace(/[^a-zA-Z0-9._\u4e00-\u9fa5-]+/g, "-").replace(/^-+|-+$/g, "");
  return sanitized || "quick-start";
}

/** 打开「一键开干（Agent-First 领路启动）」右侧抽屉。 */
export function openQuickStartDrawer(ctx: AppContext, opts: QuickStartOptions = {}): void {
  ctx.openDrawer({
    title: "一键开干",
    badge: "AGENT-FIRST",
    render: (body) => {
      const st = ctx.store.get();
      const launchFields = createAgentLaunchFields(ctx, {
        idPrefix: "qs",
        initialWorkDir: opts.initialWorkDir,
        initialPermissionMode: PermissionMode.AUTO_WORKSPACE,
      });

      const guideBanner = el(
        "div",
        { class: "qs-guide-banner", "data-qs-guide": "true" },
        el("div", { class: "fw-600 text-12" }, "领路 Agent 优先 · 默认 role=coordinator"),
        el(
          "div",
          { class: "fg2 text-12 mt-2" },
          "首次只需启动一个领路 Agent，进入对话后直接告诉它目标，由它代劳跨节点拉起和管理子 Worker；你也可随时在对话页或 Agents 页手动管理。",
        ),
      );

      // 主任务输入框
      const taskInput = el("textarea", {
        class: "textarea",
        rows: "3",
        placeholder: "例如：先阅读仓库结构并制定改造计划，再拉起后端与前端 Worker 并行实现并跑通测试…",
        "data-qs-field": "initialTask",
      }) as HTMLTextAreaElement;

      // 高级设置（折叠于 <details>）
      const swarmIds = Array.from(
        new Set([...st.swarms.map((s) => s.swarmId), ...st.dashboard.swarms.map((s) => s.swarmId)]),
      );
      const initialSwarmValue =
        opts.defaultSwarmId && swarmIds.includes(opts.defaultSwarmId)
          ? opts.defaultSwarmId
          : NEW_SWARM_VALUE;

      const targetSwarmSel = el(
        "select",
        { class: "select", "data-qs-field": "targetSwarm" },
        el(
          "option",
          { value: NEW_SWARM_VALUE, selected: initialSwarmValue === NEW_SWARM_VALUE },
          "+ 自动新建 Project 与 Swarm（推荐）",
        ),
        ...swarmIds.map((sid) =>
          el("option", { value: sid, selected: sid === initialSwarmValue }, `加入已有 Swarm · ${sid}`),
        ),
      ) as HTMLSelectElement;
      targetSwarmSel.value = initialSwarmValue;

      const projectNameInput = el("input", {
        class: "input mono",
        type: "text",
        placeholder: "留空自动按工作目录名生成（默认 quick-start）",
        "data-qs-field": "projectName",
      }) as HTMLInputElement;
      const projectNameWrap = el(
        "div",
        { class: "field", "data-qs-project-name-wrap": "true" },
        el("label", undefined, "新建项目 / Swarm 名称"),
        projectNameInput,
      );

      const syncNewSwarmFields = () => {
        projectNameWrap.classList.toggle("hidden", targetSwarmSel.value !== NEW_SWARM_VALUE);
      };
      targetSwarmSel.addEventListener("change", syncNewSwarmFields);
      syncNewSwarmFields();

      const roleSel = el(
        "select",
        { class: "select", "data-qs-field": "role" },
        el("option", { value: "coordinator", selected: true }, "coordinator（领路编排 · 默认）"),
        el("option", { value: "worker" }, "worker（执行单元）"),
        el("option", { value: "verifier" }, "verifier（独立验收）"),
        el("option", { value: "monitor" }, "monitor（值守巡检）"),
        el("option", { value: "envoy" }, "envoy（跨群联络）"),
        el("option", { value: "doc-gardener" }, "doc-gardener（文档维护）"),
      ) as HTMLSelectElement;
      roleSel.value = "coordinator";

      const profileSel = el(
        "select",
        { class: "select", "data-qs-field": "profile" },
        el("option", { value: "", selected: true }, "默认 local（不绑定额外 Profile Digest）"),
        ...st.profiles.map((pr) =>
          el(
            "option",
            { value: pr.profileName },
            `${pr.profileName} · ${PromptMode[pr.promptMode] ?? pr.promptMode} · ${formatId(pr.profileDigest, 6, 4)}`,
          ),
        ),
      ) as HTMLSelectElement;
      profileSel.value = "";

      const agentNameInput = el("input", {
        class: "input mono",
        type: "text",
        placeholder: "留空由服务端自动命名（如 lead）",
        "data-qs-field": "agentName",
      }) as HTMLInputElement;

      const repoInput = el("input", {
        class: "input mono",
        type: "text",
        placeholder: "可选 WorkspaceBinding repo_id",
        "data-qs-field": "repoId",
      }) as HTMLInputElement;

      const repoLessCheck = el("input", {
        type: "checkbox",
        "data-qs-field": "repoLess",
      }) as HTMLInputElement;
      repoLessCheck.checked = false;

      const noDefaultPromptCheck = el("input", {
        type: "checkbox",
        "data-qs-field": "noDefaultPrompt",
      }) as HTMLInputElement;
      noDefaultPromptCheck.checked = false;

      const advancedDetails = el(
        "details",
        { class: "qs-advanced", "data-qs-advanced": "true" },
        el(
          "summary",
          { class: "qs-advanced-summary" },
          "高级设置（目标 Swarm、角色、Launch Profile、名称、仓库参数）",
        ),
        el(
          "div",
          { class: "form-stack qs-advanced-body" },
          el("div", { class: "field" }, el("label", undefined, "目标 Swarm"), targetSwarmSel),
          projectNameWrap,
          el("div", { class: "field" }, el("label", undefined, "Agent 角色"), roleSel),
          el("div", { class: "field" }, el("label", undefined, "Launch Profile"), profileSel),
          el("div", { class: "field" }, el("label", undefined, "Agent 名称"), agentNameInput),
          el("div", { class: "field" }, el("label", undefined, "工作区 repo_id"), repoInput),
          el("label", { class: "inline-bar text-12 cursor-pointer" }, repoLessCheck, "无仓库短期执行群 (repo_less)"),
          el("label", { class: "inline-bar text-12 cursor-pointer" }, noDefaultPromptCheck, "禁用默认角色提示 (no_default_prompt)"),
        ),
      );

      const errorSlot = el("div", { class: "modal-error hidden", role: "alert", "data-qs-error": "true" });
      const statusSlot = el("div", { class: "muted mono text-12 hidden", "data-qs-status": "true" });
      const cardSlot = el("div", { "data-qs-card-slot": "true" });
      const submitBtn = el(
        "button",
        { type: "submit", class: "btn btn-primary qs-submit-btn", "data-qs-action": "submit" },
        icon("launch", 14),
        "一键开干并进入对话 →",
      ) as HTMLButtonElement;

      const showError = (msg: string) => {
        clearChildren(errorSlot);
        errorSlot.appendChild(document.createTextNode(msg));
        errorSlot.classList.remove("hidden");
      };

      const clearError = () => {
        clearChildren(errorSlot);
        errorSlot.classList.add("hidden");
      };

      const setProgress = (msg: string) => {
        statusSlot.textContent = msg;
        statusSlot.classList.toggle("hidden", !msg);
      };

      const form = el(
        "form",
        { class: "form-stack", "data-qs-form": "true" },
        guideBanner,
        launchFields.element,
        el(
          "div",
          { class: "field" },
          el("label", undefined, "你想让它帮你做什么？"),
          taskInput,
        ),
        advancedDetails,
        errorSlot,
        statusSlot,
        submitBtn,
        cardSlot,
      );

      form.addEventListener("submit", (ev) => {
        ev.preventDefault();
        void (async () => {
          clearError();
          clearChildren(cardSlot);
          const launch = launchFields.getValues();
          if (!launch.nodeId) {
            showError("当前没有可用的在线 ACTIVE 节点，请先在「节点」页接入并审批节点。");
            return;
          }
          if (!launch.harness) {
            showError("当前节点未探测到已安装驱动，请点击「刷新探测」或先在节点安装驱动。");
            return;
          }

          submitBtn.disabled = true;
          try {
            const latestState = ctx.store.get();
            const selectedProfile = latestState.profiles.find(
              (pr) => pr.profileName === profileSel.value,
            );
            const repoId = repoInput.value.trim();
            const initialTaskBody = taskInput.value.trim();
            let swarmId = targetSwarmSel.value;

            if (swarmId === NEW_SWARM_VALUE || !swarmId) {
              const projName =
                projectNameInput.value.trim() || deriveProjectNameFromWorkDir(launch.workDir);

              // 第 1 步：创建 Project（严守 S2-P1-12，必须明确获得 ACCEPTED + projectId，否则中止）
              setProgress("1/3 正在创建 Project…");
              const opProj = ctx.makeOpKey("projects");
              const pRes = await ctx.executeOp("创建 Project", opProj, () =>
                ctx.clients.swarm.createProject({
                  opKey: opProj,
                  name: projName,
                  repoIds: repoId ? [repoId] : [],
                }),
              );
              const createdProjectId = pRes?.project?.projectId?.trim() ?? "";
              const projAccepted =
                Boolean(createdProjectId) && pRes?.result?.status === OutcomeStatus.ACCEPTED;
              if (!projAccepted) {
                setProgress("");
                showError("创建 Project 未获得 ACCEPTED 回执，已中止后续启动。");
                return;
              }

              // 第 2 步：创建并启动 Swarm
              setProgress("2/3 正在启动 Swarm…");
              const opSwarm = ctx.makeOpKey(createdProjectId);
              const swRes = await ctx.executeOp("启动 Swarm", opSwarm, () =>
                ctx.clients.swarm.startSwarm({
                  opKey: opSwarm,
                  projectId: createdProjectId,
                  profileName: selectedProfile?.profileName || "local",
                  noDefaultPrompt: noDefaultPromptCheck.checked,
                  initialBriefTitle: projName,
                  initialBriefBody: initialTaskBody,
                  repoLess: repoLessCheck.checked,
                }),
              );
              if (swRes?.pendingCardId) {
                setProgress("");
                cardSlot.appendChild(
                  el(
                    "div",
                    { class: "needs-you-strip" },
                    el("span", undefined, "启动 Swarm 超出节点 Delegation 包络，需要主权签字"),
                    renderTcbSignLink(swRes.pendingCardId, "前往签字", ctx.store.get().tcbOrigin),
                  ),
                );
                return;
              }
              const createdSwarmId = swRes?.swarm?.swarmId?.trim() ?? "";
              const swRejected =
                swRes?.result !== undefined && swRes.result.status !== OutcomeStatus.ACCEPTED;
              if (!createdSwarmId || swRejected) {
                setProgress("");
                showError("启动 Swarm 未成功，已中止拉起领路 Agent。");
                return;
              }
              swarmId = createdSwarmId;
            }

            // 第 3 步：在目标节点与工作目录拉起领路 Agent
            setProgress("3/3 正在拉起领路 Agent…");
            const opAgent = ctx.makeOpKey(swarmId);
            const agentRes = await ctx.executeOp("一键启动领路 Agent", opAgent, () =>
              ctx.v1alpha1.agentLifecycle.startAgent({
                opKey: opAgent,
                swarmId,
                nodeId: launch.nodeId,
                harness: launch.harness,
                model: launch.model,
                effort: launch.effort,
                workDir: launch.workDir,
                permissionMode: launch.permissionMode,
                role: roleSel.value || "coordinator",
                profileName: selectedProfile?.profileName ?? "",
                expectedProfileDigest: selectedProfile?.profileDigest ?? "",
                name: agentNameInput.value.trim(),
                promptMode: selectedProfile?.promptMode ?? PromptMode.DEFAULT,
                workspaceBinding: repoId
                  ? create(WorkspaceBindingSchema, { repoId })
                  : undefined,
                initialTaskBody,
              }),
            );

            if (agentRes?.pendingCardId) {
              setProgress("");
              const digestHex =
                agentRes.effectivePlanDigest && agentRes.effectivePlanDigest.length > 0
                  ? formatId(bytesToHex(agentRes.effectivePlanDigest), 10, 6)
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
                  renderTcbSignLink(
                    agentRes.pendingCardId,
                    "前往签字",
                    ctx.store.get().tcbOrigin,
                  ),
                ),
              );
              return;
            }

            const agentOk =
              Boolean(agentRes?.agent) ||
              agentRes?.result?.status === OutcomeStatus.ACCEPTED;
            if (!agentOk) {
              setProgress("");
              showError("拉起领路 Agent 未获确认，请检查节点状态或查看操作回执。");
              return;
            }

            setProgress("");
            await ctx.refreshAll();
            ctx.closeDrawer();
            ctx.navigate(`/chat/${encodeURIComponent(swarmId)}`);
          } finally {
            submitBtn.disabled = false;
          }
        })();
      });

      body.appendChild(form);
      return () => launchFields.destroy();
    },
  });
}
