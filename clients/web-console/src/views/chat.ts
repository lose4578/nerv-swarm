// 模块 ②：主控 Agent 对话 & 蜂群看板（Command Chat & Swarm Board）— RFC-0003 v3 §4.2。
// 覆盖：4 列因果脊线消息行 / 主对话 WorkerFold / 完整看板 / 频道管理 / G-24 私信读回 /
// G-22 latest+before_ref 向上翻页 / G-23 draft_wait deferring 中性倒计时条 / 无框 LivePreview /
// 结构化 @mention 自动补全 / RefChip & PutArtifact / 斜杠命令 + 真 nervctl 预览 / IME 守卫。

import { create } from "@bufbuild/protobuf";
import {
  ChannelAction,
  ChannelInfoSchema,
  ChannelKind,
  EvidenceLevel,
  formatScopeRef,
  GovernedResourceKind,
  IntentKind,
  OutcomeStatus,
  RuntimeState,
  ScopeKind,
  StopPhase,
  StreamKeySchema,
  type Agent,
  type BoardMessage,
  type ChannelInfo,
  type DraftState,
  type StreamKey,
} from "@nerv/sdk-ts";
import {
  buildSwarmAgentGraph,
  clearConsoleStop,
  cliAgentAction,
  cliAgentSpawn,
  cliFederationPropose,
  cliRoomStart,
  cliStopCommand,
  describeAgentState,
  encodeDmChannel,
  formatClockTime,
  formatDurationMs,
  formatId,
  mergeBoardMessages,
  peerFromDmChannel,
  resolveSwarmDisplayName,
  resolveSwarmStopLock,
  resolveSwarmSubtitle,
  stableScopeFromURI,
  STOP_PHASE_SEMANTICS,
  type SwarmAgentEdge,
  type SwarmAgentGraph,
  type SwarmAgentLayoutMode,
  type SwarmAgentNode,
} from "@nerv/ui-core";
import { icon } from "../components/icons";
import { openFormModal } from "../components/modal";
import {
  renderEmptyState,
  renderEvidenceTicks,
  renderIdChip,
  renderMarkdown,
  renderRefChip,
  renderStatusCode,
  renderTcbSignLink,
} from "../components/primitives";
import {
  mountSwarmGraph,
  type AnyGraphEdge,
  type AnyGraphNode,
  type SwarmGraphHandle,
} from "../components/swarm-graph";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";
import { openAgentDetailDrawer, openSpawnAgentDrawer } from "./agents";
import { openCreateSwarmDrawer } from "./overview";
import { renderSwarmEdgeInspector } from "./swarm-map";

type ChatViewMode = "main" | "board" | "channel" | "dm" | "graph";

interface ChatMountOptions {
  readonly swarmId?: string;
  readonly dmPeer?: string;
  readonly initialTab?: string;
  readonly compactDrawer?: boolean;
  /** P1-02：非抽屉主对话视图切换当前活跃 Swarm/DM/图谱标签时同步回告外壳，保持顶栏 STOP、面包屑与 URL 单源一致。 */
  readonly onContextChange?: (swarmId: string, dmPeer?: string, tab?: string) => void;
}

const DRAFT_HARD_CAP_MS = 60_000;

export interface ChatViewHandle {
  readonly destroy: () => void;
  readonly update: () => void;
}

/**
 * P1-01 + R6-P1-01：公开频道名称归一化——严格排除空串与私信命名空间 `dm.*`，
 * 绝不因旧 `channels` 列表尚未包含刚新建的合法公开频道（如 `"arch"`）而将其强行重置回 `"main"`。
 */
export function resolvePublicChannel(candidate: string): string {
  const trimmed = candidate.trim();
  if (!trimmed || trimmed.startsWith("dm.")) return "main";
  return trimmed;
}

/**
 * S2-P0-02 + S2-P1-09 + P1-01：解析当前对话模式下的严格频道目标（导出供单测验证）：
 * - 私信模式缺少收件人或主体时必须返回 blocked=true，严禁回落 "main" 公开频道；
 * - 公开频道模式严禁落入 `dm.*` 命名空间。
 */
export function resolveChatTarget(params: {
  mode: ChatViewMode;
  activeChannel: string;
  dmPeer: string;
  mySubjectId?: string;
  myOwnerId?: string;
}): { blocked: boolean; tailChannel: string; readKind: "dm" | "board" } {
  if (params.mode === "dm") {
    const peer = params.dmPeer.trim();
    const me = (params.mySubjectId || params.myOwnerId || "").trim();
    if (!peer || !me) {
      return { blocked: true, tailChannel: "", readKind: "dm" };
    }
    return { blocked: false, tailChannel: encodeDmChannel(me, peer), readKind: "dm" };
  }
  return {
    blocked: false,
    tailChannel:
      params.mode === "board" || params.mode === "graph"
        ? ""
        : params.mode === "main"
          ? "main"
          : resolvePublicChannel(params.activeChannel),
    readKind: "board",
  };
}

/**
 * 推导未显式 @ 提及时的默认自动唤醒目标 Agent（纯函数，导出供单测验证）：
 * - mode === "dm" 恒返 undefined（100% 守住私信禁止自动预选红线）；
 * - 存活成员 alive.length === 1 时，在 main / board / channel 下均默认 @ 该唯一 Agent；
 * - 存活成员 alive.length > 1 时，仅在 main 模式默认 @coordinator，board / channel 不自动唤醒。
 */
export function resolveDefaultTargetAgent(
  members: readonly Agent[],
  mode: ChatViewMode,
): Agent | undefined {
  if (mode === "dm" || mode === "graph") return undefined;
  const alive = members.filter((a) => a.runtimeState !== RuntimeState.DEAD);
  if (alive.length === 0) return undefined;
  if (alive.length === 1) return alive[0];
  if (mode === "main") {
    return alive.find((a) => a.role === "coordinator");
  }
  return undefined;
}

/** 渲染完整三栏或抽屉精简版主控对话视图，返回更新与清理句柄（取消 TailScope 流与定时器）。 */
export function mountChatView(
  container: HTMLElement,
  ctx: AppContext,
  opts: ChatMountOptions = {},
): ChatViewHandle {
  const st0 = ctx.store.get();
  let activeSwarmId = opts.swarmId || st0.swarms[0]?.swarmId || st0.dashboard.swarms[0]?.swarmId || "";
  let mode: ChatViewMode = opts.dmPeer ? "dm" : opts.initialTab === "graph" ? "graph" : "main";
  let dmPeer = opts.dmPeer || "";
  let graphLayoutMode: SwarmAgentLayoutMode = "hierarchy";
  let graphIncludeDead = true;
  let graphSelectedEdgeId: string | null = null;
  let chatGraphHandle: SwarmGraphHandle | null = null;
  let chatGraphData: SwarmAgentGraph | null = null;
  let loadedStreamSwarmId = "";
  let loadedStreamWasDm = false;

  /** S2-P1-09：构造与后端 pkg/spi/collab.go 逐字节一致的 dm.v2.<hex(min)>_<hex(max)> 频道名。 */
  const formatDmChannel = (peerId: string): string => {
    const p = ctx.store.get().principal;
    const me = (p?.subjectId || p?.ownerId || "").trim();
    const peer = peerId.trim();
    if (!me || !peer) return "";
    return encodeDmChannel(me, peer);
  };

  let activeChannel = opts.dmPeer ? formatDmChannel(opts.dmPeer) : "main";
  let messages: BoardMessage[] = [];
  let hasOlder = false;
  let loadingOlder = false;
  let members: Agent[] = [];
  let membersLoaded = false;
  let channels: ChannelInfo[] = [];
  let resumingStop = false;
  let resumeStatusMessage = "";
  let resumePendingCardId = "";
  let operatorHint = "";
  let draftState: DraftState | undefined;
  let draftRemainingMs = 0;
  let draftSentActive = false;
  let activeDraftTarget: { scope: string; targetAgentId: string } | null = null;
  let lastDraftPingMs = 0;
  let draftIdleTimer = 0;
  // P0 修复：selectedMentions 保存真实 agent_id 与展示名，RPC 严格发 agentId，界面展示 label
  let selectedMentions: Array<{ agentId: string; label: string }> = [];
  let attachedRefs: string[] = [];
  let slashPreview = "";
  let streamAbort: AbortController | null = null;
  let dmAwaitingPrincipal = false;
  // R4-P1-03 + R4-P0-01 + R7-P1-01 + R8-P1-02 + R9-P1-02：
  // loadEpoch 保护每次会话异步加载不乱序；userNavEpoch 仅在用户主动切群/切页签/切频道/切 DM/新建频道时递增；
  // createChanSeq 为每次频道创建分配独立单调序号，防止多次创建回包逆序时旧创建抢回频道；
  // draftsByScope 按会话/频道隔离草稿与令牌，切换频道绝不携带原频道输入草稿误投。
  let loadEpoch = 0;
  let userNavEpoch = 0;
  let createChanSeq = 0;
  interface ScopeDraft {
    readonly text: string;
    readonly mentions: Array<{ agentId: string; label: string }>;
    readonly refs: string[];
  }
  const draftsByScope = new Map<string, ScopeDraft>();
  const computeDraftScopeKey = (): string => {
    const ch =
      mode === "dm"
        ? dmPeer.trim()
        : mode === "board"
          ? ""
          : mode === "main"
            ? "main"
            : resolvePublicChannel(activeChannel);
    return `${activeSwarmId}|${mode}|${ch}`;
  };
  let activeDraftKey = computeDraftScopeKey();
  let currentScopeKey = "";
  let loadedScopeRef = "";
  let loadedSwarmHomeStream: StreamKey | undefined;
  let disposed = false;

  const notifyContextChange = () => {
    if (opts.compactDrawer || !activeSwarmId) return;
    opts.onContextChange?.(
      activeSwarmId,
      mode === "dm" ? dmPeer.trim() : "",
      mode === "graph" ? "graph" : "",
    );
  };
  notifyContextChange();

  const refCb = {
    resolveRef: (uri: string) => ctx.resolveRefCached(uri),
    onCopy: () => ctx.pushToast({ title: "已复制", tone: "neutral" }),
  };

  // 构建 3 栏骨架
  const shellCls = opts.compactDrawer ? "chat-main" : "chat-shell";
  const wrapper = el("div", { class: shellCls });
  const sidebarList = el("div", { class: "chat-sidebar-scroll" });
  const headerSlot = el("div", { class: "chat-header" });
  const topBannerSlot = el("div", { "data-chat-top-banner": "true" });
  const msgSlot = el("div", { class: "chat-messages", "aria-live": "polite" });
  const graphSlot = el("div", { class: "chat-graph-panel hidden", "data-chat-graph-panel": "true" });
  const graphControlsBar = el("div", { class: "chat-graph-controls" });
  const graphCanvasHost = el("div", { class: "chat-graph-canvas" });
  const graphEdgeBar = el("div", { class: "chat-graph-edge-bar hidden", "data-chat-graph-edge": "true" });
  graphSlot.append(graphControlsBar, graphCanvasHost, graphEdgeBar);
  const draftSlot = el("div");
  const composerBannerSlot = el("div", { "data-chat-composer-banner": "true" });
  const contextSlot = el("aside", { class: "chat-context" });

  // Composer 元素（零内联 style 属性）
  const tokenBar = el("div", { class: "composer-tokens" });
  const autoPop = el("div", { class: "autocomplete-pop hidden" });
  const textarea = el("textarea", {
    class: "textarea",
    rows: "2",
    placeholder: "输入消息… @ 提及成员（结构化门铃）· # 插入引用 · / 斜杠命令 · ⏎ 发送",
  }) as HTMLTextAreaElement;
  const wakeHint = el("span", { class: "mono", "data-chat-wake-hint": "true" }, "不会唤醒任何 Agent");
  const cliHint = el("div", { class: "cli-preview mb-6 hidden" });
  const fileInput = el("input", { type: "file", class: "hidden" }) as HTMLInputElement;
  const attachBtn = el("button", { type: "button", class: "btn btn-ghost btn-sm" }, "+ 附件(Artifact)");
  const sendBtn = el("button", { type: "button", class: "btn btn-primary btn-sm" }, "发送 ⏎");

  attachBtn.addEventListener("click", () => fileInput.click());
  fileInput.addEventListener("change", () => {
    const file = fileInput.files?.[0];
    if (!file) return;
    const uploadEpoch = loadEpoch;
    const uploadSwarmId = activeSwarmId || "artifacts";
    void (async () => {
      const bytes = new Uint8Array(await file.arrayBuffer());
      try {
        const opKey = ctx.makeOpKey(uploadSwarmId);
        const res = await ctx.clients.collab.putArtifact({
          opKey,
          mediaType: file.type || "application/octet-stream",
          data: bytes,
          localOnly: false,
        });
        if (disposed || loadEpoch !== uploadEpoch) return;
        const uri = res.descriptor?.uri;
        if (uri) {
          attachedRefs = [...attachedRefs, uri];
          renderTokens();
          ctx.pushToast({ title: "Artifact 已上传", detail: uri, tone: "ok" });
        }
      } catch (err) {
        ctx.pushToast({
          title: "上传 Artifact 失败",
          detail: err instanceof Error ? err.message : String(err),
          tone: "danger",
        });
      } finally {
        fileInput.value = "";
      }
    })();
  });

  const composerWrap = el(
    "div",
    { class: "composer-wrap" },
    autoPop,
    cliHint,
    tokenBar,
    textarea,
    fileInput,
    el(
      "div",
      { class: "composer-foot" },
      el("div", { class: "inline-bar" }, attachBtn, el("span", undefined, "/ 命令 · @ 提及 · # 引用")),
      el("div", { class: "inline-bar" }, wakeHint, sendBtn),
    ),
  );

  const mainCol = el(
    "div",
    { class: "chat-main" },
    headerSlot,
    topBannerSlot,
    msgSlot,
    graphSlot,
    draftSlot,
    composerBannerSlot,
    composerWrap,
  );

  if (opts.compactDrawer) {
    wrapper.append(
      headerSlot,
      topBannerSlot,
      msgSlot,
      graphSlot,
      draftSlot,
      composerBannerSlot,
      composerWrap,
    );
  } else {
    const newSwBtn = el("button", { type: "button", class: "btn btn-sm" }, "+ Swarm");
    newSwBtn.addEventListener("click", () => openCreateSwarmDrawer(ctx));
    const spawnBtn = el("button", { type: "button", class: "btn btn-sm" }, "+ Agent");
    spawnBtn.addEventListener("click", () => openSpawnAgentDrawer(ctx, activeSwarmId));
    const sidebar = el(
      "aside",
      { class: "chat-sidebar" },
      el("div", { class: "panel-head" }, el("span", { class: "caps" }, "CONVERSATIONS")),
      sidebarList,
      el("div", { class: "panel-head" }, newSwBtn, spawnBtn),
    );
    wrapper.append(sidebar, mainCol, contextSlot);
  }

  clearChildren(container);
  container.appendChild(wrapper);

  const currentScopeRef = (): string => {
    const st = ctx.store.get();
    const sw = st.swarms.find((s) => s.swarmId === activeSwarmId);
    const homeStream = sw?.homeStream ?? (loadedSwarmHomeStream?.scopeId === activeSwarmId ? loadedSwarmHomeStream : undefined);
    if (homeStream) {
      try {
        return formatScopeRef(homeStream);
      } catch {
        // fallback below
      }
    }
    const auth = st.authorityId || "local";
    return activeSwarmId
      ? formatScopeRef(
          create(StreamKeySchema, {
            authorityId: auth,
            scopeKind: ScopeKind.SWARM,
            scopeId: activeSwarmId,
            homeEpoch: 1n,
          }),
        )
      : "";
  };

  const coordinatorAgent = (): Agent | undefined => {
    const alive = members.filter((a) => a.runtimeState !== RuntimeState.DEAD);
    return (
      alive.find((a) => a.role === "coordinator") ??
      members.find((a) => a.role === "coordinator") ??
      alive[0] ??
      members[0]
    );
  };

  /** 将用户输入（agent_id 或 name）解析为权威 agent_id；重名时提示明确选择 ID。 */
  const resolveMemberAgentId = (raw: string): string | null => {
    const token = raw.trim().replace(/^@/, "");
    if (!token) return null;
    const exactId = members.find((a) => a.agentId === token);
    if (exactId) return exactId.agentId;
    const byName = members.filter((a) => a.name === token);
    if (byName.length === 1) return byName[0].agentId;
    if (byName.length > 1) {
      ctx.pushToast({
        title: `存在多个同名成员「${token}」`,
        detail: `请改用精确 agent_id：${byName.map((a) => a.agentId).join(" / ")}`,
        tone: "warn",
      });
      return null;
    }
    return token;
  };

  const memberDisplayLabel = (agentId: string): string => {
    const hit = members.find((a) => a.agentId === agentId);
    return hit?.name ? `${hit.name} (${formatId(hit.agentId, 6, 4)})` : agentId;
  };

  const isHumanAuthor = (from: string): boolean => {
    const me = ctx.store.get().principal;
    if (me?.subjectId && from.includes(me.subjectId)) return true;
    if (me?.ownerId && from.includes(me.ownerId)) return true;
    return from.includes("human") || from.includes("owner") || from === "you" || from === "@you";
  };

  const getSwarmMembers = (): readonly Agent[] => {
    if (membersLoaded) return members;
    if (!activeSwarmId) return [];
    return ctx.store.get().agents.filter((a) => a.swarmId === activeSwarmId);
  };

  /** 统一判定当前 Swarm 的急停锁状态与存活 Agent 阻断态（驱动横幅、输入禁用与发送守卫）。 */
  const getStopAndAliveGuard = () => {
    const st = ctx.store.get();
    const stopLock = activeSwarmId ? resolveSwarmStopLock(activeSwarmId, st) : undefined;
    const isStopLocked = Boolean(stopLock && stopLock.stopEpoch > 0n);
    const list = getSwarmMembers();
    const aliveCount = list.filter((a) => a.runtimeState !== RuntimeState.DEAD).length;
    const deadCount = list.filter((a) => a.runtimeState === RuntimeState.DEAD).length;
    const noAliveBlocked =
      !isStopLocked &&
      mode !== "dm" &&
      Boolean(activeSwarmId) &&
      aliveCount === 0 &&
      (membersLoaded || deadCount > 0);
    return { stopLock, isStopLocked, aliveCount, deadCount, noAliveBlocked };
  };

  const handleResumeSwarmStop = () => {
    const st = ctx.store.get();
    const lock = activeSwarmId ? resolveSwarmStopLock(activeSwarmId, st) : undefined;
    if (!lock || lock.stopEpoch <= 0n || resumingStop || !activeSwarmId) return;

    const targetSwarmId = activeSwarmId;
    const expectedEpoch = lock.stopEpoch;
    resumingStop = true;
    resumeStatusMessage = "";
    resumePendingCardId = "";
    renderGuardBanners();

    void (async () => {
      try {
        const opKey = ctx.makeOpKey(`resume:swarm:${targetSwarmId}`);
        const displayName = resolveSwarmDisplayName(targetSwarmId, ctx.store.get());
        const res = await ctx.executeOp(`申请恢复运行 ${displayName}`, opKey, () =>
          ctx.clients.swarm.resumeAfterStop({
            opKey,
            nodeId: "",
            swarmId: targetSwarmId,
            agentId: "",
            expectedStopEpoch: expectedEpoch,
            reason: "human explicit resume from chat banner",
          }),
        );
        if (disposed) return;
        const rec = ctx.ledger.get(opKey.opId);
        if (res?.pendingCardId) {
          resumePendingCardId = res.pendingCardId;
          resumeStatusMessage = "需前往独立 TCB 确认页完成主权签字后生效。";
        } else if (res?.overallPhase === StopPhase.RUNNING) {
          resumePendingCardId = "";
          resumeStatusMessage = "";
          ctx.store.update((prev) => clearConsoleStop(prev, "swarm", targetSwarmId));
          void ctx.refreshAll();
        } else {
          resumeStatusMessage = `恢复未确认（可重试）：${rec?.errorMessage || res?.result?.reason || "请检查节点连通性后重试"}`;
        }
      } catch (err) {
        if (!disposed) {
          resumeStatusMessage = `恢复请求失败（可重试）：${err instanceof Error ? err.message : String(err)}`;
        }
      } finally {
        resumingStop = false;
        if (!disposed) {
          renderGuardBanners();
          renderHeader();
          renderContextPanel();
          renderTokens();
        }
      }
    })();
  };

  const buildStopBanner = (position: "top" | "composer", epoch: bigint): HTMLElement => {
    const resumeBtn = el(
      "button",
      {
        type: "button",
        class: "btn btn-signal btn-sm",
        disabled: resumingStop,
        "data-chat-action": position === "top" ? "resume-stop" : "resume-stop-composer",
      },
      resumingStop ? "正在申请恢复…" : "申请恢复运行",
    ) as HTMLButtonElement;
    resumeBtn.disabled = resumingStop;
    resumeBtn.addEventListener("click", handleResumeSwarmStop);

    const actions = el(
      "div",
      { class: "inline-bar" },
      resumePendingCardId
        ? renderTcbSignLink(resumePendingCardId, "前往签字恢复", ctx.store.get().tcbOrigin)
        : null,
      resumeBtn,
    );

    return el(
      "div",
      {
        class:
          position === "composer"
            ? "chat-guard-banner chat-guard-banner-composer tone-danger"
            : "chat-guard-banner tone-danger",
        role: "alert",
        "data-chat-stop-banner": position,
      },
      el(
        "div",
        { class: "chat-guard-text" },
        el(
          "div",
          { class: "chat-guard-title" },
          `当前项目已急停锁定（epoch #${epoch.toString()}），需先恢复运行才能发消息或拉起 Agent`,
        ),
        resumeStatusMessage ? el("div", { class: "fg2 text-11" }, resumeStatusMessage) : null,
      ),
      actions,
    );
  };

  const renderGuardBanners = () => {
    clearChildren(topBannerSlot);
    clearChildren(composerBannerSlot);
    const { stopLock, isStopLocked, deadCount, noAliveBlocked } = getStopAndAliveGuard();

    if (isStopLocked && stopLock) {
      topBannerSlot.appendChild(buildStopBanner("top", stopLock.stopEpoch));
      composerBannerSlot.appendChild(buildStopBanner("composer", stopLock.stopEpoch));
      return;
    }

    if (noAliveBlocked) {
      const spawnActionBtn = el(
        "button",
        {
          type: "button",
          class: "btn btn-primary btn-sm",
          "data-chat-action": "banner-spawn-agent",
        },
        "+ 拉起 Agent",
      );
      spawnActionBtn.addEventListener("click", () => openSpawnAgentDrawer(ctx, activeSwarmId));

      composerBannerSlot.appendChild(
        el(
          "div",
          {
            class: "chat-guard-banner chat-guard-banner-composer tone-warn",
            role: "status",
            "data-chat-no-alive-banner": "true",
          },
          el(
            "div",
            { class: "chat-guard-text" },
            el("div", { class: "chat-guard-title" }, `当前项目暂无存活 Agent（已有 ${deadCount} 个已终止）`),
            el(
              "div",
              { class: "fg2 text-11" },
              "为避免向无存活成员的群静默发空消息，已阻断发送；请先拉起新 Agent 或前往 Agents 页重生。",
            ),
          ),
          spawnActionBtn,
        ),
      );
    }
  };

  const renderTokens = () => {
    clearChildren(tokenBar);
    for (const m of selectedMentions) {
      const rm = el("button", { type: "button", title: "移除提及" }, "×");
      rm.addEventListener("click", () => {
        selectedMentions = selectedMentions.filter((x) => x.agentId !== m.agentId);
        renderTokens();
      });
      tokenBar.appendChild(
        el(
          "span",
          { class: "mention-pill", title: m.agentId },
          el("span", { class: "mention-dot" }),
          `@${m.label}`,
          rm,
        ),
      );
    }
    for (const r of attachedRefs) {
      const rm = el("button", { type: "button", title: "移除引用" }, "×");
      rm.addEventListener("click", () => {
        attachedRefs = attachedRefs.filter((x) => x !== r);
        renderTokens();
      });
      tokenBar.appendChild(el("span", { class: "mention-pill" }, formatId(r, 12, 8), rm));
    }
    const { stopLock, isStopLocked, deadCount, noAliveBlocked } = getStopAndAliveGuard();
    const dmBlocked = mode === "dm" && !dmPeer.trim();
    textarea.disabled = isStopLocked || dmBlocked;
    sendBtn.disabled = isStopLocked || dmBlocked || noAliveBlocked;
    attachBtn.disabled = isStopLocked || dmBlocked;
    textarea.placeholder = isStopLocked
      ? `当前项目已急停锁定（epoch #${stopLock!.stopEpoch.toString()}），请先申请恢复运行`
      : dmBlocked
        ? "私信模式：请先在左侧选择收件人（未选收件人前禁止发送，绝不回落公开频道）"
        : noAliveBlocked
          ? `当前项目暂无存活 Agent（已有 ${deadCount} 个已终止），请先拉起 Agent`
          : "输入消息… @ 提及成员（结构化门铃）· # 插入引用 · / 斜杠命令 · ⏎ 发送";
    const defaultTarget = resolveDefaultTargetAgent(getSwarmMembers(), mode);
    if (isStopLocked) {
      wakeHint.textContent = `当前项目已急停锁定（epoch #${stopLock!.stopEpoch.toString()}），恢复运行后方可发送`;
    } else if (dmBlocked) {
      wakeHint.textContent = "请先选择私信收件人";
    } else if (noAliveBlocked) {
      wakeHint.textContent = "当前项目暂无存活 Agent，已阻断发送";
    } else if (mode === "dm") {
      wakeHint.textContent = `当前私信将发给 @${memberDisplayLabel(dmPeer)}`;
    } else if (selectedMentions.length > 0) {
      wakeHint.textContent = `当前消息将发给 ${selectedMentions.map((m) => `@${m.label}`).join(", ")}`;
    } else if (defaultTarget) {
      const targetName = defaultTarget.name || defaultTarget.agentId;
      wakeHint.textContent = `当前消息将发给 @${targetName} · 可直接让它代劳跨节点拉 Worker，或点右侧手动管理`;
    } else {
      wakeHint.textContent = "不会唤醒任何 Agent（可输入 @ 提及成员）";
    }
  };

  // P2 + G-23：draft_wait 是系统让位给人类，采用中性灰 + 1px 倒计时底线；仅在 deferring=true 且剩余>0 时展示
  const renderDraftBar = () => {
    clearChildren(draftSlot);
    if (!draftState?.active || !draftState.deferring || draftRemainingMs <= 0) return;
    const pct = Math.min(100, Math.max(0, (draftRemainingMs / DRAFT_HARD_CAP_MS) * 100));
    const bar = el("div", { class: "draft-bar" });
    bar.style.setProperty("width", `${pct.toFixed(1)}%`);
    draftSlot.appendChild(
      el(
        "div",
        {
          class: "draft-line",
          title: "草稿避让不会阻塞 急停 / 撤权 / 权限回送 / 盲评截止 / cron / on_stall",
        },
        el(
          "div",
          { class: "draft-line-row" },
          el(
            "span",
            { class: "mono" },
            `已暂缓向 ${draftState.targetAgentId || "当前目标"} 投递待件 · ${formatDurationMs(draftRemainingMs)}`,
          ),
          el("span", { class: "mono muted" }, "60s 非续期硬顶"),
        ),
        bar,
      ),
    );
  };

  // 每秒仅插值递减，绝不因继续打字重置服务端 60s 硬顶
  const draftTick = window.setInterval(() => {
    if (draftRemainingMs > 0) {
      draftRemainingMs = Math.max(0, draftRemainingMs - 1000);
      renderDraftBar();
    }
  }, 1000);

  const reportDraft = async (
    active: boolean,
    overrideTarget?: { scope: string; targetAgentId: string },
  ) => {
    // S2-P0-02：私信模式未显式选定收件人时严禁上报活跃草稿（UpdateDraft）
    if (active && mode === "dm" && !dmPeer.trim()) return;
    const target = overrideTarget ?? (active ? null : activeDraftTarget) ?? {
      scope: currentScopeRef(),
      targetAgentId:
        mode === "dm" ? dmPeer.trim() : resolveDefaultTargetAgent(members, mode)?.agentId || "",
    };
    if (!target.scope) return;
    if (active && draftSentActive && Date.now() - lastDraftPingMs < 5000) return;
    const reqEpoch = loadEpoch;
    draftSentActive = active;
    activeDraftTarget = active ? target : null;
    lastDraftPingMs = Date.now();
    try {
      const res = await ctx.clients.stream.updateDraft({
        clientId: ctx.clientId,
        targetScopeRef: target.scope,
        targetAgentId: target.targetAgentId,
        active,
      });
      if (disposed || loadEpoch !== reqEpoch) return;
      if (res.state) {
        draftState = res.state;
        draftRemainingMs = res.state.hardCapRemainingMs;
        renderDraftBar();
      }
    } catch {
      // 网关未启用 draft_wait 时静默忽略
    }
  };

  const renderSidebar = () => {
    if (opts.compactDrawer) return;
    clearChildren(sidebarList);
    const st = ctx.store.get();

    // Operator 入口（G-16）
    const opBtn = el(
      "button",
      { type: "button", class: "chat-conv-item" },
      el("span", { class: "inline-bar" }, icon("operator", 14), "Operator"),
      el("span", { class: "mono muted" }, operatorHint || "L1"),
    );
    opBtn.addEventListener("click", () => {
      const reqNavEpoch = userNavEpoch;
      void (async () => {
        try {
          const res = await ctx.v1alpha1.operator.getOperatorSession({});
          if (disposed || userNavEpoch !== reqNavEpoch) return;
          if (res.enabled && res.swarmId) {
            userNavEpoch += 1;
            operatorHint = "ON";
            if (res.swarmId !== activeSwarmId) {
              members = [];
              membersLoaded = false;
              channels = [];
              loadedSwarmHomeStream = undefined;
              resumeStatusMessage = "";
              resumePendingCardId = "";
            }
            activeSwarmId = res.swarmId;
            mode = "main";
            activeChannel = resolvePublicChannel(res.channel || "main");
            dmPeer = "";
            notifyContextChange();
            await loadScope();
          } else {
            operatorHint = "未启用";
            ctx.pushToast({
              title: "Personal Operator 未启用",
              detail: "已自动回落至当前 Swarm 主控 Coordinator 对话。",
              tone: "neutral",
            });
          }
          renderSidebar();
        } catch {
          if (disposed) return;
          operatorHint = "未启用";
          renderSidebar();
        }
      })();
    });
    sidebarList.appendChild(opBtn);

    sidebarList.appendChild(el("div", { class: "caps pad-section" }, "项目 / SWARMS"));
    const swarmIds = Array.from(
      new Set([...st.swarms.map((s) => s.swarmId), ...st.dashboard.swarms.map((s) => s.swarmId)]),
    );
    for (const sid of swarmIds) {
      const sum = st.dashboard.swarms.find((s) => s.swarmId === sid);
      const displayName = resolveSwarmDisplayName(sid, st);
      const stopLock = resolveSwarmStopLock(sid, st);
      const btn = el(
        "button",
        {
          type: "button",
          class: sid === activeSwarmId && mode !== "dm" ? "chat-conv-item active" : "chat-conv-item",
          "data-chat-swarm-item": sid,
        },
        el("span", { class: "chat-conv-name" }, displayName),
        el(
          "span",
          { class: "inline-bar" },
          stopLock ? el("span", { class: "status-code tone-danger" }, "STOP") : null,
          sum && sum.unreadInboxCount > 0
            ? el("span", { class: "status-code tone-signal" }, String(sum.unreadInboxCount))
            : null,
        ),
      );
      btn.addEventListener("click", () => {
        userNavEpoch += 1;
        const switchedSwarm = sid !== activeSwarmId;
        activeSwarmId = sid;
        mode = "main";
        activeChannel = "main";
        dmPeer = "";
        if (switchedSwarm) {
          members = [];
          membersLoaded = false;
          channels = [];
          loadedSwarmHomeStream = undefined;
          resumeStatusMessage = "";
          resumePendingCardId = "";
        }
        notifyContextChange();
        void loadScope();
      });
      sidebarList.appendChild(btn);
    }

    // 私信 DM 分组（来自 ListChannels kind=DM + 成员快捷发起）
    sidebarList.appendChild(el("div", { class: "caps pad-section" }, "DIRECT (DM)"));
    const dmChans = channels.filter((c) => c.kind === ChannelKind.DM);
    if (dmChans.length === 0 && members.length === 0) {
      sidebarList.appendChild(el("div", { class: "muted pad-empty-sm" }, "暂无私信"));
    } else {
      for (const ch of dmChans) {
        const mySub = ctx.store.get().principal?.subjectId;
        const myOwner = ctx.store.get().principal?.ownerId;
        const peerName =
          peerFromDmChannel(ch.channel, mySub, myOwner) ||
          ch.members.find((m) => m !== mySub && m !== myOwner) ||
          "";
        if (!peerName) continue;
        const btn = el(
          "button",
          {
            type: "button",
            class: mode === "dm" && dmPeer === peerName ? "chat-conv-item active" : "chat-conv-item",
            title: ch.channel,
          },
          el("span", { class: "mono" }, `DM · ${memberDisplayLabel(peerName)}`),
        );
        btn.addEventListener("click", () => {
          userNavEpoch += 1;
          mode = "dm";
          dmPeer = peerName;
          activeChannel = formatDmChannel(peerName);
          notifyContextChange();
          void loadScope();
        });
        sidebarList.appendChild(btn);
      }
      for (const ag of members) {
        const label = ag.name || ag.agentId;
        const btn = el(
          "button",
          {
            type: "button",
            class: mode === "dm" && dmPeer === ag.agentId ? "chat-conv-item active" : "chat-conv-item",
            title: ag.agentId,
          },
          el("span", { class: "mono fg2" }, `· ${label}`),
          el("span", { class: "mono muted" }, ag.role),
        );
        btn.addEventListener("click", () => {
          userNavEpoch += 1;
          mode = "dm";
          dmPeer = ag.agentId;
          activeChannel = formatDmChannel(ag.agentId);
          notifyContextChange();
          void loadScope();
        });
        sidebarList.appendChild(btn);
      }
    }
  };

  const renderChatGraph = () => {
    const isGraph = mode === "graph";
    graphSlot.classList.toggle("hidden", !isGraph);
    msgSlot.classList.toggle("hidden", isGraph);
    draftSlot.classList.toggle("hidden", isGraph);
    composerBannerSlot.classList.toggle("hidden", isGraph);
    composerWrap.classList.toggle("hidden", isGraph);
    if (!isGraph) return;

    clearChildren(graphControlsBar);
    const hierBtn = el(
      "button",
      {
        type: "button",
        class: graphLayoutMode === "hierarchy" ? "tab-btn active" : "tab-btn",
        "data-chat-graph-layout": "hierarchy",
      },
      "按角色层级",
    );
    hierBtn.addEventListener("click", () => {
      graphLayoutMode = "hierarchy";
      renderChatGraph();
    });
    const byNodeBtn = el(
      "button",
      {
        type: "button",
        class: graphLayoutMode === "by_node" ? "tab-btn active" : "tab-btn",
        "data-chat-graph-layout": "by_node",
      },
      "按物理节点分组",
    );
    byNodeBtn.addEventListener("click", () => {
      graphLayoutMode = "by_node";
      renderChatGraph();
    });
    const deadCheck = el("input", {
      type: "checkbox",
      checked: graphIncludeDead,
      "data-chat-graph-toggle": "dead",
    }) as HTMLInputElement;
    deadCheck.checked = graphIncludeDead;
    deadCheck.addEventListener("change", () => {
      graphIncludeDead = deadCheck.checked;
      renderChatGraph();
    });
    const fullBtn = activeSwarmId
      ? (() => {
          const b = el(
            "button",
            {
              type: "button",
              class: "btn btn-ghost btn-sm",
              "data-chat-graph-action": "fullscreen",
            },
            "全屏图谱 →",
          );
          b.addEventListener("click", () => ctx.navigate(`/map/${encodeURIComponent(activeSwarmId)}`));
          return b;
        })()
      : null;

    graphControlsBar.append(
      el("div", { class: "tabs" }, hierBtn, byNodeBtn),
      el(
        "div",
        { class: "inline-bar" },
        el("label", { class: "swarm-map-toggle" }, deadCheck, "显示已停用"),
        fullBtn,
      ),
    );

    if (!activeSwarmId) {
      chatGraphHandle?.destroy();
      chatGraphHandle = null;
      chatGraphData = null;
      clearChildren(graphCanvasHost);
      graphCanvasHost.appendChild(renderEmptyState("请先选择一个 Swarm 查看 Agent 协作图谱。"));
      graphEdgeBar.classList.add("hidden");
      return;
    }

    const nextGraph = buildSwarmAgentGraph(ctx.store.get(), activeSwarmId, messages, {
      layoutMode: graphLayoutMode,
      includeDead: graphIncludeDead,
      agents: getSwarmMembers(),
    });
    chatGraphData = nextGraph;

    const syncEdgeBar = () => {
      const hit = graphSelectedEdgeId
        ? chatGraphData?.edges.find((e) => e.id === graphSelectedEdgeId)
        : undefined;
      if (!hit || !chatGraphData) {
        graphEdgeBar.classList.add("hidden");
        clearChildren(graphEdgeBar);
        return;
      }
      graphEdgeBar.classList.remove("hidden");
      renderSwarmEdgeInspector(graphEdgeBar, hit, chatGraphData);
    };

    if (!chatGraphHandle) {
      chatGraphHandle = mountSwarmGraph(graphCanvasHost, nextGraph, {
        compact: true,
        selectedEdgeId: graphSelectedEdgeId,
        emptyMessage: "该 Swarm 暂无可见成员。",
        onSelectNode: (node: AnyGraphNode | null) => {
          graphSelectedEdgeId = null;
          syncEdgeBar();
          if (node && node.nodeType === "agent") {
            const agNode = node as SwarmAgentNode;
            const realAgent =
              getSwarmMembers().find((a) => a.agentId === agNode.agentId) ??
              ctx.store.get().agents.find((a) => a.agentId === agNode.agentId);
            if (realAgent) openAgentDetailDrawer(ctx, realAgent);
          }
        },
        onSelectEdge: (edge: AnyGraphEdge | null) => {
          graphSelectedEdgeId = (edge as SwarmAgentEdge | null)?.id ?? null;
          syncEdgeBar();
        },
      });
    } else {
      chatGraphHandle.update(nextGraph, { selectedEdgeId: graphSelectedEdgeId });
    }
    syncEdgeBar();
  };

  const renderHeader = () => {
    clearChildren(headerSlot);
    const tabs = el(
      "div",
      { class: "tabs" },
      ...(
        [
          ["main", "主对话"],
          ["board", "看板 Board"],
          ["channel", "频道"],
          ["dm", "私信"],
          ["graph", "Agent 图谱"],
        ] as Array<[ChatViewMode, string]>
      ).map(([m, label]) => {
        const b = el(
          "button",
          {
            type: "button",
            class: mode === m ? "tab-btn active" : "tab-btn",
            "data-chat-tab": m,
          },
          label,
        );
        b.addEventListener("click", () => {
          userNavEpoch += 1;
          const prevMode = mode;
          mode = m;
          if (m === "main") activeChannel = "main";
          if (m === "board") activeChannel = "";
          // P1-01：从私信切回「频道」时同步重置为合法非 dm. 公开频道（默认 "main"），严禁残留 dm.v2.*
          if (m === "channel") activeChannel = resolvePublicChannel(activeChannel);
          if (m === "dm") {
            // S2-P0-02：严禁在点击 DM 页签时自动预选 members[0]；且同步立即禁用输入/发送、停止草稿上报（不等异步快照返回）
            activeChannel = dmPeer ? formatDmChannel(dmPeer) : "";
            if (!dmPeer.trim() && draftSentActive) void reportDraft(false);
          }
          if (m === "graph") {
            if (draftSentActive) void reportDraft(false);
            notifyContextChange();
            renderHeader();
            renderChatGraph();
            // 复用当前对话已加载并实时订阅的成员与消息，避免重复拉流；仅当尚未加载当前群或刚从 DM 切来时才补拉全群消息
            if (loadedStreamSwarmId === activeSwarmId && !loadedStreamWasDm && prevMode !== "dm") {
              return;
            }
            activeChannel = "";
            void loadScope();
            return;
          }
          notifyContextChange();
          renderChatGraph();
          renderTokens();
          void loadScope();
        });
        return b;
      }),
    );

    const chanControls = el("div", { class: "inline-bar" });
    if (mode === "channel") {
      // P1-01 + R6-P1-01：排除 dm.* 同时保留新建公开频道，确保下拉框、Tail、Read、Post 严格单源同步
      activeChannel = resolvePublicChannel(activeChannel);
      const optionNames = new Set<string>(["main"]);
      for (const c of channels) {
        if (c.kind !== ChannelKind.DM && c.channel && !c.channel.startsWith("dm.")) {
          optionNames.add(c.channel);
        }
      }
      optionNames.add(activeChannel);
      const sel = el(
        "select",
        { class: "select" },
        ...Array.from(optionNames).map((chName) =>
          el("option", { value: chName, selected: chName === activeChannel }, `#${chName}`),
        ),
      ) as HTMLSelectElement;
      sel.value = activeChannel;
      sel.addEventListener("change", () => {
        userNavEpoch += 1;
        activeChannel = resolvePublicChannel(sel.value);
        void loadScope();
      });
      const newChanBtn = el("button", { type: "button", class: "btn btn-sm" }, "+ 频道");
      newChanBtn.addEventListener("click", () => {
        void (async () => {
          if (!activeSwarmId) return;
          const vals = await openFormModal({
            title: "新建公开频道",
            badge: "CREATE CHANNEL",
            confirmLabel: "创建频道",
            fields: [
              {
                name: "channel",
                label: "频道名称",
                placeholder: "例如 arch、impl、qa",
                required: true,
                mono: true,
                hint: "公开频道名不可使用 dm. 前缀（保留给私信通道）。",
              },
            ],
            validate: (v) => {
              const trimmed = v.channel.trim();
              if (!trimmed) return "请输入频道名称";
              if (trimmed.startsWith("dm.")) return "公开频道名不可使用 dm. 前缀";
              return null;
            },
          });
          if (!vals || disposed || !activeSwarmId) return;
          const name = vals.channel.trim();
          const createdSwarmId = activeSwarmId;
          // R8-P1-02 + R9-P1-02：每次新发起频道创建均分配独立单调 createChanSeq 并递增 userNavEpoch，
          // 使仍在途的旧创建回包彻底失效（逆序晚到绝不抢回频道）；权威重挂不递增二者，仍保持 R8-P1-02 生效。
          const myCreateSeq = ++createChanSeq;
          userNavEpoch += 1;
          const createdNavEpoch = userNavEpoch;
          const opKey = ctx.makeOpKey(createdSwarmId);
          void ctx
            .executeOp(`创建频道 #${name}`, opKey, () =>
              ctx.clients.collab.manageChannel({
                opKey,
                swarmId: createdSwarmId,
                channel: name,
                action: ChannelAction.CREATE,
              }),
            )
            .then((res) => {
              if (disposed || activeSwarmId !== createdSwarmId) return;
              if (!res || res.result?.status === OutcomeStatus.REJECTED) return;
              // R6-P1-01：后端创建成功即并入频道列表，即使该回包已过期不再抢焦点也便于手工切换
              const added = !channels.some((c) => c.channel === name);
              if (added) {
                channels = [
                  ...channels,
                  create(ChannelInfoSchema, { channel: name, kind: ChannelKind.TOPIC }),
                ];
              }
              if (myCreateSeq !== createChanSeq || userNavEpoch !== createdNavEpoch) {
                if (added && mode === "channel") renderHeader();
                return;
              }
              userNavEpoch += 1;
              mode = "channel";
              activeChannel = name;
              void loadScope();
            });
        })();
      });
      chanControls.append(sel, newChanBtn);
    }

    const stHeader = ctx.store.get();
    const { isStopLocked } = getStopAndAliveGuard();
    const headerTitle = activeSwarmId
      ? resolveSwarmDisplayName(activeSwarmId, stHeader)
      : "未选择项目";

    const spawnHeaderBtn = el(
      "button",
      {
        type: "button",
        class: "btn btn-sm",
        disabled: isStopLocked,
        "data-chat-action": "spawn-agent",
      },
      "+ 手动拉起 Agent",
    ) as HTMLButtonElement;
    spawnHeaderBtn.disabled = isStopLocked;
    spawnHeaderBtn.addEventListener("click", () => openSpawnAgentDrawer(ctx, activeSwarmId));

    const stopBtn = el("button", { type: "button", class: "btn btn-danger btn-sm" }, "STOP");
    stopBtn.addEventListener("click", () => ctx.openStopGate({ kind: "swarm", targetId: activeSwarmId }));

    headerSlot.appendChild(
      el(
        "div",
        { class: "inline-bar" },
        el("strong", { "data-chat-header-title": "true" }, headerTitle),
        activeSwarmId
          ? el(
              "span",
              { "data-chat-swarm-id-chip": activeSwarmId },
              renderIdChip(
                activeSwarmId,
                () => ctx.pushToast({ title: "已复制 Swarm ID", detail: activeSwarmId, tone: "neutral" }),
                12,
                6,
              ),
            )
          : null,
        mode === "dm" ? el("span", { class: "mono muted" }, `→ DM ${dmPeer ? memberDisplayLabel(dmPeer) : "未选择"}`) : null,
        tabs,
        chanControls,
      ),
    );
    if (activeSwarmId) {
      headerSlot.appendChild(el("div", { class: "inline-bar" }, spawnHeaderBtn, stopBtn));
    }
  };

  // 4 列因果脊线消息行：脊线 24px | 头像 28px | 正文 max-720px | 时间+证据刻度 72px
  const renderMessageRow = (m: BoardMessage): HTMLElement => {
    const isDone = m.intent === IntentKind.DONE;
    const hasCausal = m.parents.length > 0 || m.refUris.length > 0;
    const isHuman = isHumanAuthor(m.from || "");
    const evLevel = m.ref?.seq && m.ref.seq > 0n ? EvidenceLevel.COMMITTED : EvidenceLevel.UNSPECIFIED;

    return el(
      "div",
      { class: isDone ? "msg-row msg-done" : "msg-row" },
      el("div", {
        class: hasCausal ? "msg-spine linked" : "msg-spine",
        title: hasCausal ? `因果链：${m.parents.length} 父事件 · ${m.refUris.length} 引用` : undefined,
      }),
      el(
        "div",
        { class: isHuman ? "msg-avatar human" : "msg-avatar" },
        (m.from || "?").replace(/^@/, "").slice(0, 1).toUpperCase(),
      ),
      el(
        "div",
        { class: "msg-content" },
        el(
          "div",
          { class: "msg-meta" },
          el("strong", { class: "mono" }, m.from || "unknown"),
          m.explicitMentions.length > 0
            ? el("span", { class: "mono muted" }, `→ ${m.explicitMentions.join(", ")}`)
            : null,
          m.channel ? el("span", { class: "mono muted" }, `#${m.channel}`) : null,
          isDone ? renderStatusCode({ code: "DONE ✓", label: "任务完成", tone: "ok", needsHuman: false }) : null,
          m.ref?.seq ? el("span", { class: "mono muted" }, `#${m.ref.seq.toString()}`) : null,
        ),
        el("div", { class: "msg-body" }, renderMarkdown(m.body || "(空消息)", refCb)),
        m.refUris.length > 0
          ? el("div", { class: "inline-bar mt-6" }, ...m.refUris.map((u) => renderRefChip(u, refCb)))
          : null,
      ),
      el(
        "div",
        { class: "msg-side" },
        el("span", undefined, formatClockTime(m.createdAt)),
        evLevel !== EvidenceLevel.UNSPECIFIED ? renderEvidenceTicks(evLevel) : null,
      ),
    );
  };

  const loadOlderMessages = async () => {
    if (loadingOlder || messages.length === 0) return;
    const oldest = messages[0]?.ref;
    if (!oldest) return;
    const myEpoch = loadEpoch;
    const reqSwarmId = activeSwarmId;
    const reqMode = mode;
    const reqDmPeer = dmPeer;
    const reqScope = currentScopeRef();
    const reqChannel = reqMode === "board" ? "" : activeChannel;
    loadingOlder = true;
    const prevHeight = msgSlot.scrollHeight;
    try {
      const res =
        reqMode === "dm" && reqDmPeer
          ? await ctx.clients.collab.readDirectMessages({
              swarmId: reqSwarmId,
              peer: reqDmPeer,
              beforeRef: oldest,
              limit: 50,
            })
          : await ctx.clients.collab.readMessages({
              scopeRef: reqScope,
              channel: reqChannel,
              beforeRef: oldest,
              limit: 50,
            });
      if (disposed || myEpoch !== loadEpoch) return;
      hasOlder = res.messages.length >= 50;
      if (res.messages.length > 0) {
        messages = mergeBoardMessages(res.messages, messages);
        renderMessages(false);
        msgSlot.scrollTop = Math.max(0, msgSlot.scrollHeight - prevHeight);
      } else {
        renderMessages(false);
      }
    } finally {
      if (myEpoch === loadEpoch) loadingOlder = false;
    }
  };

  const renderMessages = (scrollToBottom = true) => {
    clearChildren(msgSlot);
    if (!activeSwarmId) {
      msgSlot.appendChild(
        renderEmptyState("请先新建或选择一个 Swarm 开始对话。", "新建 Swarm", () => openCreateSwarmDrawer(ctx)),
      );
      return;
    }

    if (hasOlder && messages.length > 0) {
      const olderBtn = el(
        "button",
        { type: "button", class: "btn btn-ghost btn-sm mb-6" },
        loadingOlder ? "正在加载更早消息…" : "↑ 加载更早消息 (before_ref)",
      );
      olderBtn.addEventListener("click", () => void loadOlderMessages());
      msgSlot.appendChild(olderBtn);
    }

    if (messages.length === 0) {
      msgSlot.appendChild(
        renderEmptyState(
          mode === "dm"
            ? dmPeer
              ? `与 ${memberDisplayLabel(dmPeer)} 暂无私信记录，直接输入发送私信。`
              : "未选择私信收件人：请先在左侧选择成员（或输入 /dm <agent_id>），未选收件人前禁止订阅或发送。"
            : "当前频道暂无消息，直接输入指令与主控 Agent 对话。",
        ),
      );
      return;
    }

    const alive = members.filter((a) => a.runtimeState !== RuntimeState.DEAD);
    const coord = coordinatorAgent();
    const coordName = coord?.name || "coordinator";
    let workerBuf: BoardMessage[] = [];
    const flushWorkers = () => {
      if (workerBuf.length === 0) return;
      const items = workerBuf.slice();
      workerBuf = [];
      msgSlot.appendChild(
        el(
          "details",
          { class: "worker-fold" },
          el("summary", undefined, `▸ 展开 ${items.length} 条 Worker 协作消息`),
          el("div", { class: "form-stack mt-8" }, ...items.map(renderMessageRow)),
        ),
      );
    };

    for (const m of messages) {
      const isHumanOrCoord =
        mode !== "main" ||
        alive.length <= 1 ||
        isHumanAuthor(m.from) ||
        (coord?.agentId ? m.from === coord.agentId : false) ||
        m.from.includes(coordName) ||
        m.intent === IntentKind.DONE;
      if (isHumanOrCoord) {
        flushWorkers();
        msgSlot.appendChild(renderMessageRow(m));
      } else {
        workerBuf.push(m);
      }
    }
    flushWorkers();

    // 无框 LivePreview 脊线行（无角标，明确标注「预览 · 未落板」）
    if (coord && (coord.runtimeState === RuntimeState.WORKING || coord.runtimeState === RuntimeState.SUBMITTING)) {
      msgSlot.appendChild(
        el(
          "div",
          { class: "msg-row" },
          el("div", { class: "msg-spine live-preview" }),
          el("div", { class: "msg-avatar" }, (coord.name || "C").slice(0, 1).toUpperCase()),
          el(
            "div",
            { class: "msg-content" },
            el(
              "div",
              { class: "msg-meta" },
              el("strong", { class: "mono" }, coord.name || coord.agentId),
              renderStatusCode(describeAgentState(coord.runtimeState, coord.blockedKind)),
              el("span", { class: "mono muted" }, "预览 · 未落板"),
            ),
            el("div", { class: "mono muted" }, "正在处理中…", el("span", { class: "cursor-thin" })),
          ),
          el("div", { class: "msg-side" }, el("span", undefined, "LIVE")),
        ),
      );
    }

    if (scrollToBottom) {
      msgSlot.scrollTop = msgSlot.scrollHeight;
    }
  };

  const renderContextPanel = () => {
    if (opts.compactDrawer) return;
    clearChildren(contextSlot);
    const st = ctx.store.get();
    const sw = st.swarms.find((s) => s.swarmId === activeSwarmId);
    const { stopLock, isStopLocked, deadCount } = getStopAndAliveGuard();

    if (activeSwarmId) {
      const displayName = resolveSwarmDisplayName(activeSwarmId, st);
      const subtitle = resolveSwarmSubtitle(activeSwarmId, st);
      contextSlot.appendChild(
        el(
          "div",
          { "data-chat-swarm-detail": "true" },
          el("div", { class: "caps" }, "PROJECT DETAIL"),
          el("div", { class: "mt-6 fw-600" }, displayName),
          subtitle ? el("div", { class: "fg2 mt-2 text-12" }, subtitle) : null,
          el(
            "div",
            { class: "inline-bar mt-6" },
            el("span", { class: "muted text-11" }, "Swarm ID"),
            renderIdChip(
              activeSwarmId,
              () => ctx.pushToast({ title: "已复制 Swarm ID", detail: activeSwarmId, tone: "neutral" }),
              12,
              6,
            ),
          ),
          stopLock
            ? el(
                "div",
                { class: "mt-6" },
                renderStatusCode({
                  ...STOP_PHASE_SEMANTICS[stopLock.phase],
                  code: `${STOP_PHASE_SEMANTICS[stopLock.phase].code} · e#${stopLock.stopEpoch.toString()}`,
                }),
              )
            : null,
        ),
      );
    }

    contextSlot.appendChild(
      el(
        "div",
        undefined,
        el("div", { class: "caps" }, `BRIEF · REV ${sw?.brief?.rev?.toString() ?? "0"}`),
        el("div", { class: "mt-6 fw-600" }, sw?.brief?.title || "未设定 Brief 标题"),
        el("div", { class: "fg2 mt-4 text-12" }, sw?.brief?.body || "可使用 /brief 发起多签提案更新目标文档。"),
      ),
    );

    const spawnCtxBtn = el(
      "button",
      {
        type: "button",
        class: "btn btn-sm",
        disabled: isStopLocked,
        "data-chat-context-action": "spawn-agent",
      },
      "+ 手动拉起 Agent",
    ) as HTMLButtonElement;
    spawnCtxBtn.disabled = isStopLocked;
    spawnCtxBtn.addEventListener("click", () => openSpawnAgentDrawer(ctx, activeSwarmId));

    const fullMapCtxBtn = el(
      "button",
      {
        type: "button",
        class: "btn btn-ghost btn-sm",
        "data-chat-context-action": "open-swarm-map",
      },
      "全屏图谱",
    );
    fullMapCtxBtn.addEventListener("click", () =>
      ctx.navigate(`/map/${encodeURIComponent(activeSwarmId)}`),
    );

    const memberList = el("div", { class: "form-stack mt-6" });
    for (const ag of members) {
      const btn = el(
        "button",
        { type: "button", class: "chat-conv-item" },
        el("span", { class: "mono" }, ag.name || formatId(ag.agentId)),
        renderStatusCode(describeAgentState(ag.runtimeState, ag.blockedKind)),
      );
      btn.addEventListener("click", () => ctx.navigate(`/agents/${encodeURIComponent(ag.agentId)}`));
      memberList.appendChild(btn);
    }
    contextSlot.appendChild(
      el(
        "div",
        undefined,
        el(
          "div",
          { class: "inline-bar row-between" },
          el(
            "div",
            { class: "caps" },
            deadCount > 0 ? `MEMBERS · ${members.length} (${deadCount} DEAD)` : `MEMBERS · ${members.length}`,
          ),
          activeSwarmId ? el("div", { class: "inline-bar" }, fullMapCtxBtn, spawnCtxBtn) : null,
        ),
        memberList,
      ),
    );

    const recentRefs = Array.from(new Set(messages.flatMap((m) => m.refUris))).slice(-8);
    if (recentRefs.length > 0) {
      contextSlot.appendChild(
        el(
          "div",
          undefined,
          el("div", { class: "caps" }, "REFS & ARTIFACTS"),
          el("div", { class: "inline-bar mt-6" }, ...recentRefs.map((u) => renderRefChip(u, refCb))),
        ),
      );
    }
  };

  // 先建流缓冲 → 后拉快照（消除首屏快照与尾随之间的丢帧窗口；直接使用 loadScope 已解析的 scope 与 target 保证 Tail/Read 完全一致）
  const startTail = (
    myEpoch: number,
    scope: string,
    target: { blocked: boolean; tailChannel: string; readKind: "dm" | "board" },
    onLiveMessage?: (m: BoardMessage) => void,
  ) => {
    streamAbort?.abort();
    if (!scope || disposed || myEpoch !== loadEpoch) return;
    // S2-P0-02：私信未选收件人严禁发起 TailScope 订阅
    if (target.blocked) return;

    const ac = new AbortController();
    streamAbort = ac;
    void (async () => {
      try {
        for await (const frame of ctx.clients.stream.tailScope(
          {
            scopeRef: scope,
            channel: target.tailChannel,
            maxBufferItems: 100,
          },
          { signal: ac.signal },
        )) {
          if (disposed || ac.signal.aborted || myEpoch !== loadEpoch) break;
          if (frame.frame.case === "message") {
            if (onLiveMessage) {
              onLiveMessage(frame.frame.value);
            } else {
              messages = mergeBoardMessages(messages, [frame.frame.value]);
              renderMessages();
              renderContextPanel();
              if (mode === "graph") renderChatGraph();
            }
          } else if (frame.frame.case === "agentPresence") {
            const p = frame.frame.value;
            members = members.map((a) =>
              a.agentId === p.agentId
                ? { ...a, runtimeState: p.runtimeState, turnOpen: p.turnOpen, quiesceState: p.quiesceState, blockedKind: p.blockedKind }
                : a,
            );
            renderMessages(false);
            renderContextPanel();
            renderGuardBanners();
            renderTokens();
            if (mode === "graph") renderChatGraph();
          } else if (frame.frame.case === "draftState") {
            draftState = frame.frame.value;
            draftRemainingMs = frame.frame.value.hardCapRemainingMs;
            renderDraftBar();
          } else if (frame.frame.case === "missed") {
            if (myEpoch === loadEpoch) void loadScope();
            break;
          }
        }
      } catch {
        // 断流或取消时静默收尾
      }
    })();
  };

  const loadScope = async () => {
    const myEpoch = ++loadEpoch;
    const reqSwarmId = activeSwarmId;
    const reqMode = mode;
    const reqChannel = activeChannel;
    const reqDmPeer = dmPeer.trim();
    const scope = currentScopeRef();
    const nextScopeKey = `${scope}|${reqSwarmId}|${reqMode}|${reqChannel}|${reqDmPeer}`;
    const scopeChanged = nextScopeKey !== currentScopeKey;
    currentScopeKey = nextScopeKey;
    loadedScopeRef = scope;

    // R9-P1-02：按会话/频道严格隔离未发送草稿与令牌（仅当会话/频道真正切换时保存旧草稿并恢复/清空目标草稿；
    // 权威重挂不改变 draftScopeKey，故不会误清用户当前输入）
    const nextDraftKey = computeDraftScopeKey();
    if (nextDraftKey !== activeDraftKey) {
      if (textarea.value || selectedMentions.length > 0 || attachedRefs.length > 0) {
        draftsByScope.set(activeDraftKey, {
          text: textarea.value,
          mentions: selectedMentions.slice(),
          refs: attachedRefs.slice(),
        });
      } else {
        draftsByScope.delete(activeDraftKey);
      }
      activeDraftKey = nextDraftKey;
      const restored = draftsByScope.get(nextDraftKey);
      textarea.value = restored?.text ?? "";
      selectedMentions = restored ? restored.mentions.slice() : [];
      attachedRefs = restored ? restored.refs.slice() : [];
      slashPreview = "";
      autoPop.classList.add("hidden");
      cliHint.classList.add("hidden");
    }

    streamAbort?.abort();
    streamAbort = null;
    loadingOlder = false;
    if (scopeChanged) {
      window.clearTimeout(draftIdleTimer);
      if (draftSentActive && activeDraftTarget) {
        void reportDraft(false, activeDraftTarget);
      }
      draftState = undefined;
      draftRemainingMs = 0;
      renderDraftBar();
      messages = [];
      hasOlder = false;
    }

    renderHeader();
    renderSidebar();
    renderGuardBanners();
    renderChatGraph();
    // S2-P0-02：在任何异步请求之前同步更新输入框/发送按钮禁用态
    renderTokens();
    if (!reqSwarmId) {
      renderMessages();
      renderContextPanel();
      return;
    }
    if (scopeChanged) {
      renderMessages();
      renderContextPanel();
    }

    const p = ctx.store.get().principal;
    const target = resolveChatTarget({
      mode: reqMode,
      activeChannel: reqChannel,
      dmPeer: reqDmPeer,
      mySubjectId: p?.subjectId,
      myOwnerId: p?.ownerId,
    });

    // S2-P0-02 + R2-P2-02：DM 模式未选收件人或主体尚未就绪时严禁订阅公开流、严禁读公开消息；仅拉取成员列表供选择
    if (target.blocked) {
      dmAwaitingPrincipal = reqMode === "dm" && reqDmPeer !== "" && !(p?.subjectId || p?.ownerId);
      messages = [];
      hasOlder = false;
      const [snapRes, chanRes] = await Promise.all([
        ctx.clients.swarm.getSwarmSnapshot({ swarmId: reqSwarmId }).catch(() => undefined),
        ctx.clients.collab.listChannels({ swarmId: reqSwarmId }).catch(() => undefined),
      ]);
      // R4-P1-03：仅允许当前最新代次写回视图，彻底丢弃乱序迟到的旧会话快照
      if (disposed || myEpoch !== loadEpoch) return;
      if (snapRes) {
        members = snapRes.agents;
        membersLoaded = true;
        if (snapRes.swarm?.homeStream) loadedSwarmHomeStream = snapRes.swarm.homeStream;
      }
      if (chanRes) channels = chanRes.channels;
      renderSidebar();
      renderHeader();
      renderGuardBanners();
      renderMessages();
      renderContextPanel();
      renderTokens();
      return;
    }
    dmAwaitingPrincipal = false;

    let snapshotDone = false;
    const buffered: BoardMessage[] = [];
    startTail(myEpoch, scope, target, (msg) => {
      if (disposed || myEpoch !== loadEpoch) return;
      if (!snapshotDone) {
        buffered.push(msg);
      } else {
        messages = mergeBoardMessages(messages, [msg]);
        renderMessages();
        renderContextPanel();
        if (mode === "graph") renderChatGraph();
      }
    });

    const msgPromise =
      target.readKind === "dm"
        ? ctx.clients.collab
            .readDirectMessages({
              swarmId: reqSwarmId,
              peer: reqDmPeer,
              latest: true,
              limit: 50,
            })
            .catch(() => undefined)
        : ctx.clients.collab
            .readMessages({
              scopeRef: scope,
              channel: target.tailChannel,
              latest: true,
              limit: 50,
            })
            .catch(() => undefined);

    const [snapRes, chanRes, msgRes] = await Promise.all([
      ctx.clients.swarm.getSwarmSnapshot({ swarmId: reqSwarmId }).catch(() => undefined),
      ctx.clients.collab.listChannels({ swarmId: reqSwarmId }).catch(() => undefined),
      msgPromise,
    ]);
    // R4-P1-03：切换 DM/频道/群组后彻底丢弃乱序迟到的旧历史响应，绝不覆盖当前会话消息
    if (disposed || myEpoch !== loadEpoch) return;

    snapshotDone = true;
    if (snapRes) {
      members = snapRes.agents;
      membersLoaded = true;
      if (snapRes.swarm?.homeStream) {
        loadedSwarmHomeStream = snapRes.swarm.homeStream;
        // R7-P1-01：冷启动 GetCapabilities 未返回前若快照已携带真实权威 homeStream，立即以真实 scopeRef 重建 Read/Tail
        const authoritativeScope = currentScopeRef();
        if (authoritativeScope && authoritativeScope !== scope) {
          if (chanRes) channels = chanRes.channels;
          void loadScope();
          return;
        }
      }
    }
    if (chanRes) channels = chanRes.channels;
    const initialMsgs = msgRes?.messages ?? [];
    hasOlder = initialMsgs.length >= 50;
    messages = mergeBoardMessages(initialMsgs, buffered);
    loadedStreamSwarmId = reqSwarmId;
    loadedStreamWasDm = reqMode === "dm";
    renderSidebar();
    renderHeader();
    renderGuardBanners();
    renderMessages();
    renderChatGraph();
    renderContextPanel();
    renderTokens();
  };

  // 自动补全（@ 提及 & # 引用）+ 斜杠命令真实 nervctl CLI 预览
  const updateAutocomplete = () => {
    const val = textarea.value;
    const atMatch = val.match(/(?:^|\s)@([^\s]*)$/);
    const hashMatch = val.match(/(?:^|\s)#([^\s]*)$/);

    if (val.startsWith("/")) {
      const [cmd, ...rest] = val.slice(1).trim().split(/\s+/);
      const arg0 = rest[0]?.replace(/^@/, "") || "";
      const bodyRest = rest.slice(1).join(" ");
      slashPreview =
        cmd === "steer"
          ? cliAgentAction("steer", arg0, bodyRest)
          : cmd === "cancel"
            ? cliAgentAction("cancel", arg0)
            : cmd === "explain"
              ? cliAgentAction("explain", arg0)
              : cmd === "spawn"
                ? cliAgentSpawn({ swarm: activeSwarmId })
                : cmd === "room"
                  ? cliRoomStart({ rhythm: "blind_round" })
                  : cmd === "brief"
                    ? cliFederationPropose("swarm_brief", activeSwarmId)
                    : cmd === "stop"
                      ? cliStopCommand({ swarm: activeSwarmId })
                      : "";
      cliHint.classList.toggle("hidden", !slashPreview);
      if (slashPreview) cliHint.textContent = `等价命令：${slashPreview}`;
    } else {
      slashPreview = "";
      cliHint.classList.add("hidden");
    }

    if (atMatch) {
      const q = atMatch[1].toLowerCase();
      const cands = members.filter(
        (m) => (m.name || m.agentId).toLowerCase().includes(q) || m.role.toLowerCase().includes(q),
      );
      clearChildren(autoPop);
      if (cands.length === 0) {
        autoPop.classList.add("hidden");
        return;
      }
      autoPop.classList.remove("hidden");
      for (const ag of cands.slice(0, 8)) {
        const label = ag.name || ag.agentId;
        const item = el(
          "button",
          { type: "button", class: "autocomplete-item" },
          el("span", { class: "mono" }, `@${label} · ${ag.role} (${formatId(ag.agentId, 6, 4)})`),
          renderStatusCode(describeAgentState(ag.runtimeState, ag.blockedKind)),
        );
        item.addEventListener("click", () => {
          textarea.value = val.slice(0, val.length - atMatch[1].length - 1);
          if (!selectedMentions.some((m) => m.agentId === ag.agentId)) {
            selectedMentions = [...selectedMentions, { agentId: ag.agentId, label }];
          }
          autoPop.classList.add("hidden");
          renderTokens();
          textarea.focus();
        });
        autoPop.appendChild(item);
      }
      return;
    }

    if (hashMatch) {
      const q = hashMatch[1].toLowerCase();
      const uris = messages
        .map((m) => m.eventUri)
        .filter((u) => u && u.toLowerCase().includes(q))
        .slice(-8)
        .reverse();
      clearChildren(autoPop);
      if (uris.length === 0) {
        autoPop.classList.add("hidden");
        return;
      }
      autoPop.classList.remove("hidden");
      for (const uri of uris) {
        const item = el("button", { type: "button", class: "autocomplete-item mono" }, uri);
        item.addEventListener("click", () => {
          textarea.value = val.slice(0, val.length - hashMatch[1].length - 1);
          if (!attachedRefs.includes(uri)) attachedRefs = [...attachedRefs, uri];
          autoPop.classList.add("hidden");
          renderTokens();
          textarea.focus();
        });
        autoPop.appendChild(item);
      }
      return;
    }

    autoPop.classList.add("hidden");
  };

  const handleSend = async () => {
    const text = textarea.value.trim();
    if (!text) return;

    // 急停锁硬守卫：Swarm 处于 STOP 锁定态时严禁发消息或执行发送类指令
    const guard = getStopAndAliveGuard();
    if (guard.isStopLocked && guard.stopLock) {
      ctx.pushToast({
        title: "当前项目已急停锁定，已阻断发送",
        detail: `当前处于 epoch #${guard.stopLock.stopEpoch.toString()} 急停锁，请先申请恢复运行。`,
        tone: "danger",
      });
      return;
    }

    // R4-P0-01：在任何 await（含 reportDraft(false) 与 RPC）之前同步冻结全部发送上下文，严禁中途切群/切频道致正文误发至新目标
    const frozenEpoch = loadEpoch;
    const frozenMode = mode;
    const frozenSwarmId = activeSwarmId;
    const frozenChannel = activeChannel;
    const frozenDmPeer = dmPeer.trim();
    const frozenScope = currentScopeRef();
    const frozenDefaultTargetId = resolveDefaultTargetAgent(members, frozenMode)?.agentId || "";
    const frozenMentions =
      selectedMentions.length > 0
        ? selectedMentions.map((m) => m.agentId)
        : frozenDefaultTargetId
          ? [frozenDefaultTargetId]
          : [];
    const frozenRefs = attachedRefs.slice();
    const frozenDmLabel = frozenDmPeer ? memberDisplayLabel(frozenDmPeer) : "";
    // P1-01 + R6-P1-01：公开频道发送目标严禁落入 dm.* 命名空间，同时完整保留新建公开频道名
    const frozenPostChannel =
      frozenMode === "board" || frozenMode === "main"
        ? "main"
        : resolvePublicChannel(frozenChannel);
    const frozenDraftTarget = {
      scope: frozenScope,
      targetAgentId: frozenMode === "dm" ? frozenDmPeer : frozenDefaultTargetId,
    };

    // S2-P0-02：DM 未显式选定收件人时，在斜杠命令（含 /brief）与正文派发之前统一拦截（仅允许显式 /dm <member> 选人）
    if (frozenMode === "dm" && !frozenDmPeer) {
      const dmSelectMatch = text.match(/^\/dm\s+(\S+)$/);
      if (dmSelectMatch) {
        const targetId = resolveMemberAgentId(dmSelectMatch[1]);
        textarea.value = "";
        cliHint.classList.add("hidden");
        if (!targetId) return;
        userNavEpoch += 1;
        dmPeer = targetId;
        activeChannel = formatDmChannel(dmPeer);
        notifyContextChange();
        renderTokens();
        return void loadScope();
      }
      ctx.pushToast({
        title: "未选择私信收件人，已拦截发送",
        detail: "私信模式未显式选择收件人前禁止发送消息或执行命令，请先在左侧选择成员。",
        tone: "warn",
      });
      return;
    }

    // 斜杠命令派发
    if (text.startsWith("/")) {
      const [cmd, ...rest] = text.slice(1).trim().split(/\s+/);
      textarea.value = "";
      cliHint.classList.add("hidden");
      if (cmd === "spawn") return openSpawnAgentDrawer(ctx, frozenSwarmId);
      if (cmd === "room") return ctx.navigate("/rooms");
      if (cmd === "stop") return ctx.openStopGate({ kind: "swarm", targetId: frozenSwarmId });
      if (cmd === "explain" && rest[0]) {
        const targetId = resolveMemberAgentId(rest[0]);
        if (!targetId) return;
        return ctx.navigate(`/agents/${encodeURIComponent(targetId)}`);
      }
      if (cmd === "dm" && rest[0]) {
        const targetId = resolveMemberAgentId(rest[0]);
        if (!targetId) return;
        userNavEpoch += 1;
        mode = "dm";
        dmPeer = targetId;
        activeChannel = formatDmChannel(dmPeer);
        notifyContextChange();
        return void loadScope();
      }
      if (cmd === "cancel" && rest[0]) {
        const targetId = resolveMemberAgentId(rest[0]);
        if (!targetId) return;
        const opKey = ctx.makeOpKey(targetId);
        await ctx.executeOp(`Cancel ${targetId}`, opKey, () =>
          ctx.clients.swarm.cancelTurn({ opKey, agentId: targetId, reason: "slash /cancel" }),
        );
        return;
      }
      if (cmd === "steer" && rest.length >= 2) {
        const targetId = resolveMemberAgentId(rest[0]);
        if (!targetId) return;
        const steerBody = rest.slice(1).join(" ");
        const opKey = ctx.makeOpKey(targetId);
        await ctx.executeOp(`Steer ${targetId}`, opKey, () =>
          ctx.clients.swarm.controlAgent({ opKey, agentId: targetId, action: 3, steerBody }),
        );
        return;
      }
      if (cmd === "brief" && rest.length > 0 && frozenSwarmId) {
        const opKey = ctx.makeOpKey(frozenSwarmId);
        const res = await ctx.executeOp("提议更新 SwarmBrief", opKey, () =>
          ctx.clients.federation.propose({
            opKey,
            resourceKind: GovernedResourceKind.SWARM_BRIEF,
            resourceKey: frozenSwarmId,
            baseRev: ctx.store.get().swarms.find((s) => s.swarmId === frozenSwarmId)?.brief?.rev ?? 0n,
            typedDelta: new TextEncoder().encode(JSON.stringify({ body: rest.join(" ") })),
          }),
        );
        // R2-P0-04：严禁回落 openedCardIds[0]（可能属其他签字人），严格使用服务端针对当前主体返回的 myCardId
        const myCardId = (res?.myCardId ?? "").trim();
        if (myCardId) {
          ctx.pushToast({
            title: "SwarmBrief 提案已发起",
            detail: "请前往 TCB 确认页签署",
            tone: "signal",
            cardId: myCardId,
          });
        } else if (res) {
          ctx.pushToast({
            title: "SwarmBrief 提案已发起",
            detail: "等待所需主权签字人确认（无本人待签卡）",
            tone: "neutral",
          });
        }
        return;
      }
    }

    // S2-P0-02：发送前二次核验冻结后的会话模式与收件人；私信模式绝不允许回落到公开频道 postMessage！
    if (frozenMode === "dm") {
      if (!frozenDmPeer || !frozenSwarmId || !frozenScope) {
        ctx.pushToast({
          title: "未选择私信收件人，已拦截发送",
          detail: "私信模式严禁回落至公开频道，请先在左侧选择成员。",
          tone: "warn",
        });
        return;
      }
      // 同步清空原会话输入框与附带令牌，防止 await 期间连按重发或切群后误清目标群草稿
      draftsByScope.delete(activeDraftKey);
      textarea.value = "";
      cliHint.classList.add("hidden");
      selectedMentions = [];
      attachedRefs = [];
      renderTokens();
      if (draftSentActive) await reportDraft(false, frozenDraftTarget);
      // R2-P1-01：OpKey.target_scope 严格使用不含 home_epoch 的稳定作用域
      const opKey = ctx.makeOpKey(stableScopeFromURI(frozenScope));

      const res = await ctx.executeOp(`私信 ${frozenDmLabel}`, opKey, () =>
        ctx.clients.collab.sendDirectMessage({
          opKey,
          swarmId: frozenSwarmId,
          to: frozenDmPeer,
          body: text,
          refUris: frozenRefs,
        }),
      );
      if (res?.message && !disposed && loadEpoch === frozenEpoch) {
        messages = mergeBoardMessages(messages, [res.message]);
        renderMessages();
      }
      return;
    }

    if (!frozenScope || !frozenSwarmId) return;
    // 无存活 Agent 硬守卫：非私信模式下绝不向空群或全 DEAD 群静默发空 mention 消息
    if (guard.noAliveBlocked) {
      ctx.pushToast({
        title: "当前项目暂无存活 Agent，已阻断发送",
        detail: `已有 ${guard.deadCount} 个已终止成员，请先点击「+ 拉起 Agent」启动或重生成员。`,
        tone: "warn",
      });
      return;
    }
    // P1-01：公开频道硬守卫——绝不允许向 dm.* 命名空间提交公开 PostMessage
    if (!frozenPostChannel || frozenPostChannel.startsWith("dm.")) {
      ctx.pushToast({
        title: "非法公开频道名，已拦截发送",
        detail: `公开频道严禁提交至私信命名空间：${frozenPostChannel || "(empty)"}`,
        tone: "danger",
      });
      return;
    }

    // 同步清空原会话输入框与附带令牌，严禁在 await 完成后误清已切换新群组的输入框
    draftsByScope.delete(activeDraftKey);
    textarea.value = "";
    cliHint.classList.add("hidden");
    selectedMentions = [];
    attachedRefs = [];
    renderTokens();

    // 先等待清草稿（针对冻结原会话释放 draft_wait，再严格向冻结目标发送正文）
    if (draftSentActive) await reportDraft(false, frozenDraftTarget);

    // R2-P1-01：OpKey.target_scope 严格使用不含 home_epoch 的稳定作用域
    const opKey = ctx.makeOpKey(stableScopeFromURI(frozenScope));

    const res = await ctx.executeOp("发送消息", opKey, () =>
      ctx.clients.collab.postMessage({
        opKey,
        scopeRef: frozenScope,
        channel: frozenPostChannel,
        intent: IntentKind.MESSAGE,
        body: text,
        explicitMentions: frozenMentions,
        refUris: frozenRefs,
      }),
    );
    if (res?.message && !disposed && loadEpoch === frozenEpoch) {
      messages = mergeBoardMessages(messages, [res.message]);
      renderMessages();
    }
  };

  textarea.addEventListener("input", () => {
    // S2-P0-02：DM 未选定收件人时禁止草稿上报与输入联想
    if (mode === "dm" && !dmPeer.trim()) {
      window.clearTimeout(draftIdleTimer);
      autoPop.classList.add("hidden");
      cliHint.classList.add("hidden");
      return;
    }
    updateAutocomplete();
    window.clearTimeout(draftIdleTimer);
    if (textarea.value.trim().length > 0) {
      void reportDraft(true);
      draftIdleTimer = window.setTimeout(() => void reportDraft(false), 4000);
    } else {
      void reportDraft(false);
    }
  });

  textarea.addEventListener("blur", () => {
    if (draftSentActive) void reportDraft(false);
  });

  // 严格 IME 守卫：中文输入法组字按回车绝不误发
  textarea.addEventListener("keydown", (ev) => {
    if (ev.key === "Enter" && !ev.shiftKey && !ev.isComposing) {
      ev.preventDefault();
      void handleSend();
    }
  });

  sendBtn.addEventListener("click", () => void handleSend());

  void loadScope();

  return {
    update: () => {
      if (disposed) return;
      const st = ctx.store.get();
      if (!activeSwarmId) {
        const firstId = st.swarms[0]?.swarmId || st.dashboard.swarms[0]?.swarmId || "";
        if (firstId) {
          activeSwarmId = firstId;
          notifyContextChange();
          void loadScope();
          return;
        }
      }
      // R2-P2-02：冷启动直进 DM 时若主体信息稍后到达，立即自动补发 DM 历史读取与 TailScope
      if (dmAwaitingPrincipal && mode === "dm" && dmPeer && (st.principal?.subjectId || st.principal?.ownerId)) {
        activeChannel = formatDmChannel(dmPeer);
        void loadScope();
        return;
      }
      // R7-P1-01：冷启动 GetCapabilities 或 ListSwarms 到达后，一旦真实 authorityId / homeStream 使当前 scopeRef 变化，立即重挂载 ReadMessages 与 TailScope
      const latestScopeRef = currentScopeRef();
      if (activeSwarmId && latestScopeRef && latestScopeRef !== loadedScopeRef) {
        void loadScope();
        return;
      }
      // 同步 store 中当前 Swarm 的最新成员快照（确保在对话页内拉起/重启/终止 Agent 后立即解除无存活阻断并更新成员列表）
      if (activeSwarmId) {
        const storeSwarmAgents = st.agents.filter((a) => a.swarmId === activeSwarmId);
        if (storeSwarmAgents.length > 0) {
          const storeIds = new Set(storeSwarmAgents.map((a) => a.agentId));
          const extraLocal = members.filter((a) => !storeIds.has(a.agentId));
          members = [...storeSwarmAgents, ...extraLocal];
          membersLoaded = true;
        }
      }
      renderSidebar();
      renderHeader();
      renderGuardBanners();
      renderContextPanel();
      renderChatGraph();
      renderTokens();
    },
    destroy: () => {
      disposed = true;
      streamAbort?.abort();
      chatGraphHandle?.destroy();
      chatGraphHandle = null;
      window.clearInterval(draftTick);
      window.clearTimeout(draftIdleTimer);
      if (draftSentActive) void reportDraft(false);
    },
  };
}

/** 供顶栏 ◉ 主控（⌘J）右侧抽屉直接复用的精简版主控对话。 */
export function openQuickOperatorDrawer(ctx: AppContext): void {
  ctx.openDrawer({
    title: "主控快捷对话",
    badge: "⌘J",
    mode: "operator",
    render: (body) => {
      body.classList.add("drawer-flush");
      return mountChatView(body, ctx, { compactDrawer: true }).destroy;
    },
  });
}

export { renderTcbSignLink };
