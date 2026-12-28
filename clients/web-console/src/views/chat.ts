// 模块 ②：主控 Agent 对话、AGY 风格任务看板、强隔离私信与蜂群内 Agent 图谱（4 正交标签）。
// 覆盖：4 列因果脊线消息行 / 修复版主控精简 WorkerFold（含 DONE 折叠）/ 全部消息 / 频道管理 /
// 真实 WatchSurfaceDetail LivePreview / 结构化任务看板 / G-24 私信读回 / G-22 向上翻页 /
// G-23 draft_wait 倒计时条 / @mention 自动补全 / RefChip & PutArtifact / 斜杠命令 / IME 守卫。

import { create } from "@bufbuild/protobuf";
import {
  AgentSchema,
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
import { SurfaceChunkKind } from "@nerv/sdk-ts/v1alpha1";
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
  extractSeqFromRefUri,
  formatClockTime,
  formatDurationMs,
  formatId,
  isOwnedByPrincipal,
  mergeBoardMessages,
  mergeSwarmAgentsIntoState,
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
import {
  decodeSurfaceChunkText,
  normalizeSurfaceChunkKind,
  summarizeSurfaceChunkForPreview,
  type LivePreviewSummary,
} from "../components/agent-activity";
import {
  isDirectApprovalEnabled,
  renderCardApprovalAction,
} from "../components/card-approval";
import { icon } from "../components/icons";
import { openFormModal } from "../components/modal";
import {
  createRefCallbacks,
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
import {
  mountTaskBoardPanel,
  openEditBriefModal,
  openPublishTaskModal,
  type TaskBoardHandle,
} from "./task-board";

export type ChatTabMode = "chat" | "tasks" | "dm" | "graph";
export type ChatFeedViewMode = "compact" | "all";
export type ChatTargetMode = ChatTabMode | "main" | "board" | "channel";

interface ChatMountOptions {
  readonly swarmId?: string;
  readonly dmPeer?: string;
  readonly initialTab?: string;
  readonly targetSeq?: bigint;
  readonly targetUri?: string;
  readonly compactDrawer?: boolean;
  /** 非抽屉主对话视图切换当前活跃 Swarm/DM/任务看板/图谱标签时同步回告外壳，保持顶栏 STOP、面包屑与 URL 单源一致。 */
  readonly onContextChange?: (swarmId: string, dmPeer?: string, tab?: string) => void;
  /** 可选覆盖 TailScope 异常断流自动重连退避下限/上限（默认 1000ms / 15000ms，单测可传入更短值）。 */
  readonly tailReconnectInitialMs?: number;
  readonly tailReconnectMaxMs?: number;
}

const DRAFT_HARD_CAP_MS = 60_000;
const TAIL_RECONNECT_INITIAL_MS = 1000;
const TAIL_RECONNECT_MAX_MS = 15_000;

export interface LiveAgentPresenceSnapshot {
  readonly runtimeState: RuntimeState;
  readonly turnOpen: boolean;
  readonly quiesceState: Agent["quiesceState"];
  readonly blockedKind: Agent["blockedKind"];
  readonly runEpoch: bigint;
  readonly stopEpoch: bigint;
}

function compareAgentEpoch(
  a: { readonly runEpoch: bigint; readonly stopEpoch: bigint },
  b: { readonly runEpoch: bigint; readonly stopEpoch: bigint },
): -1 | 0 | 1 {
  if (a.runEpoch !== b.runEpoch) {
    return a.runEpoch > b.runEpoch ? 1 : -1;
  }
  if (a.stopEpoch !== b.stopEpoch) {
    return a.stopEpoch > b.stopEpoch ? 1 : -1;
  }
  return 0;
}

/**
 * 将 store 中的 Swarm 成员与本地实时 members 合理合并：
 * - 新增成员立即并入，保证刚拉起 Agent 后实时解除阻断；
 * - 仅存在于本地的动态成员保留（仅限当前 swarmId）；
 * - 共存成员按 (runEpoch, stopEpoch) 字典序比较代次，若 store 更新或同代已进入终态 DEAD 则以 store 为准，
 *   否则在存在本地实时 agentPresence 时合并 store 元数据并保留本地实时运行态，防止陈旧快照覆盖实时态。
 */
export function mergeChatMembersWithStore(
  localMembers: readonly Agent[],
  storeSwarmAgents: readonly Agent[],
  swarmId: string,
  livePresenceByAgent: Map<string, LiveAgentPresenceSnapshot>,
): Agent[] {
  const localById = new Map<string, Agent>();
  for (const ag of localMembers) {
    if (ag.agentId) localById.set(ag.agentId, ag);
  }
  const storeIds = new Set<string>();
  const merged: Agent[] = [];

  for (const storeAg of storeSwarmAgents) {
    if (!storeAg.agentId) continue;
    storeIds.add(storeAg.agentId);
    const localAg = localById.get(storeAg.agentId);
    if (!localAg) {
      merged.push(storeAg);
      continue;
    }

    const epochCmp = compareAgentEpoch(storeAg, localAg);

    if (epochCmp < 0) {
      merged.push({
        ...storeAg,
        ...localAg,
        name: localAg.name || storeAg.name,
        nodeId: localAg.nodeId || storeAg.nodeId,
        harness: localAg.harness || storeAg.harness,
        model: localAg.model || storeAg.model,
        ownerId: localAg.ownerId || storeAg.ownerId,
      });
      continue;
    }

    if (epochCmp > 0) {
      livePresenceByAgent.delete(storeAg.agentId);
      merged.push(storeAg);
      continue;
    }

    const live = livePresenceByAgent.get(storeAg.agentId);
    if (live) {
      const liveCmp = compareAgentEpoch(storeAg, live);
      const storeSupersedesLive =
        liveCmp > 0 ||
        (liveCmp === 0 &&
          storeAg.runtimeState === RuntimeState.DEAD &&
          live.runtimeState !== RuntimeState.DEAD);
      if (storeSupersedesLive) {
        livePresenceByAgent.delete(storeAg.agentId);
        merged.push(storeAg);
      } else {
        merged.push({
          ...storeAg,
          runtimeState: live.runtimeState,
          turnOpen: live.turnOpen,
          quiesceState: live.quiesceState,
          blockedKind: live.blockedKind,
        });
      }
      continue;
    }

    if (localAg.runtimeState === RuntimeState.DEAD && storeAg.runtimeState !== RuntimeState.DEAD) {
      merged.push({
        ...storeAg,
        runtimeState: localAg.runtimeState,
        turnOpen: localAg.turnOpen,
        quiesceState: localAg.quiesceState,
        blockedKind: localAg.blockedKind,
      });
      continue;
    }

    merged.push(storeAg);
  }

  for (const localAg of localMembers) {
    if (!localAg.agentId || storeIds.has(localAg.agentId)) continue;
    if (swarmId && localAg.swarmId && localAg.swarmId !== swarmId) continue;
    merged.push(localAg);
  }

  return merged;
}

export interface ChatViewHandle {
  readonly destroy: () => void;
  readonly update: () => void;
}

/** 兼容旧版 URL query（?tab=board / ?tab=channel）及新版 4 标签（?tab=tasks / ?tab=graph）的初始化映射。 */
export function resolveInitialChatViewState(opts: {
  dmPeer?: string;
  initialTab?: string;
}): {
  readonly tab: ChatTabMode;
  readonly feedViewMode: ChatFeedViewMode;
  readonly focusChannelSelect: boolean;
} {
  if (opts.dmPeer) {
    return { tab: "dm", feedViewMode: "compact", focusChannelSelect: false };
  }
  const t = (opts.initialTab || "").trim().toLowerCase();
  if (t === "tasks") {
    return { tab: "tasks", feedViewMode: "compact", focusChannelSelect: false };
  }
  if (t === "graph") {
    return { tab: "graph", feedViewMode: "compact", focusChannelSelect: false };
  }
  if (t === "board") {
    return { tab: "chat", feedViewMode: "all", focusChannelSelect: false };
  }
  if (t === "channel") {
    return { tab: "chat", feedViewMode: "all", focusChannelSelect: true };
  }
  return { tab: "chat", feedViewMode: "compact", focusChannelSelect: false };
}

/**
 * 公开频道名称归一化——严格排除空串与私信命名空间 `dm.*`，
 * 绝不因旧 `channels` 列表尚未包含刚新建的合法公开频道（如 `"arch"`）而将其强行重置回 `"main"`。
 */
export function resolvePublicChannel(candidate: string): string {
  const trimmed = candidate.trim();
  if (!trimmed || trimmed.startsWith("dm.")) return "main";
  return trimmed;
}

/**
 * 解析当前对话模式下的严格频道目标（导出供单测验证）：
 * - 私信模式缺少收件人或主体时必须返回 blocked=true，严禁回落 "main" 公开频道；
 * - 公开频道模式严禁落入 `dm.*` 命名空间。
 */
export function resolveChatTarget(params: {
  mode: ChatTargetMode;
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
      params.mode === "board" || params.mode === "graph" || params.mode === "tasks"
        ? ""
        : params.mode === "main"
          ? "main"
          : resolvePublicChannel(params.activeChannel),
    readKind: "board",
  };
}

/**
 * 推导未显式 @ 提及时的默认自动唤醒目标 Agent（纯函数，导出供单测验证）：
 * - dm / tasks / graph 恒返 undefined（100% 守住私信禁止自动预选红线）；
 * - 存活成员 alive.length === 1 时，在公开对话下默认 @ 该唯一 Agent；
 * - 存活成员 alive.length > 1 时，仅在 `#main` 主控精简模式（或兼容 `"main"`）默认 @coordinator，全部消息/自定义频道不自动唤醒。
 */
export function resolveDefaultTargetAgent(
  members: readonly Agent[],
  mode: ChatTargetMode,
  feedViewMode: ChatFeedViewMode = "compact",
  activeChannel = "main",
): Agent | undefined {
  if (mode === "dm" || mode === "graph" || mode === "tasks") return undefined;
  const alive = members.filter((a) => a.runtimeState !== RuntimeState.DEAD);
  if (alive.length === 0) return undefined;
  if (alive.length === 1) return alive[0];
  if (
    mode === "main" ||
    (mode === "chat" && feedViewMode === "compact" && resolvePublicChannel(activeChannel) === "main")
  ) {
    return alive.find((a) => a.role === "coordinator");
  }
  return undefined;
}

/** 识别消息语义徽标类型（任务发布 / DONE 交付 / 执行异常）。 */
export function classifyMessageSemantics(m: BoardMessage): {
  readonly isTaskPublish: boolean;
  readonly isDone: boolean;
  readonly isError: boolean;
} {
  const combined = `${m.title || ""}\n${m.body || ""}`;
  return {
    isTaskPublish: combined.includes("[任务发布]"),
    isDone: m.intent === IntentKind.DONE,
    isError: combined.includes("[执行异常]"),
  };
}

function isCoordinatorSender(from: string, coord?: Agent): boolean {
  if (!from || !coord) return false;
  if (coord.agentId && from === coord.agentId) return true;
  if (coord.name && (from === coord.name || from === `@${coord.name}` || from.includes(coord.name))) {
    return true;
  }
  return false;
}

/**
 * 修复 #143 WorkerFold 核心判定（导出供单测验证）：
 * - 仅在 `tab="chat"`、`feedViewMode="compact"`、当前频道为 `#main` 且存在非主控子 Worker 时折叠；
 * - 人类、Coordinator 与 `[任务发布]` 系统派发消息绝不折叠；
 * - 子 Worker 的所有消息——**包含 `intent=DONE` 的交付汇报**——均统一纳入 WorkerFold 摘要卡，不再因 DONE 失效刷屏；
 * - 仅单个存活 Agent 且无 Coordinator（单领路人模式）时不折叠。
 */
export function shouldFoldWorkerMessage(params: {
  readonly message: BoardMessage;
  readonly tab: ChatTabMode;
  readonly feedViewMode: ChatFeedViewMode;
  readonly activeChannel: string;
  readonly members: readonly Agent[];
  readonly coordinator?: Agent;
  readonly isHuman: boolean;
}): boolean {
  if (params.tab !== "chat" || params.feedViewMode !== "compact") return false;
  if (resolvePublicChannel(params.activeChannel) !== "main") return false;
  if (params.isHuman) return false;

  const alive = params.members.filter((a) => a.runtimeState !== RuntimeState.DEAD);
  const coord = params.coordinator;
  // 单领路人模式（无 coordinator 且存活成员 <= 1）绝不折叠其回复
  if (!coord && alive.length <= 1) return false;
  const hasNonCoordWorker = params.members.some(
    (a) => a.role !== "coordinator" && (!coord?.agentId || a.agentId !== coord.agentId),
  );
  if (!hasNonCoordWorker) return false;

  if (isCoordinatorSender(params.message.from || "", coord)) return false;
  if (classifyMessageSemantics(params.message).isTaskPublish) return false;
  return true;
}

/** 渲染完整三栏或抽屉精简版主控对话视图，返回更新与清理句柄（取消 TailScope / LivePreview 流与定时器）。 */
export function mountChatView(
  container: HTMLElement,
  ctx: AppContext,
  opts: ChatMountOptions = {},
): ChatViewHandle {
  const st0 = ctx.store.get();
  const initView = resolveInitialChatViewState({
    dmPeer: opts.dmPeer,
    initialTab: opts.initialTab,
  });

  let activeSwarmId = opts.swarmId || st0.swarms[0]?.swarmId || st0.dashboard.swarms[0]?.swarmId || "";
  let mode: ChatTabMode = initView.tab;
  const hasInitialDeepLink = opts.targetSeq !== undefined || Boolean(opts.targetUri?.trim());
  let feedViewMode: ChatFeedViewMode = hasInitialDeepLink ? "all" : initView.feedViewMode;
  let pendingFocusChannelSelect = initView.focusChannelSelect;
  let dmPeer = opts.dmPeer || "";
  let highlightedEventUri = "";
  let highlightedSeq: bigint | undefined;
  let pendingTargetSeq = opts.targetSeq;
  let pendingTargetUri = opts.targetUri?.trim() || undefined;
  let pendingScrollToHighlight = false;
  let highlightTimer = 0;

  // 图谱视图状态
  let graphLayoutMode: SwarmAgentLayoutMode = "hierarchy";
  let graphIncludeDead = true;
  let graphSelectedEdgeId: string | null = null;
  let chatGraphHandle: SwarmGraphHandle | null = null;
  let chatGraphData: SwarmAgentGraph | null = null;

  // 任务看板状态
  let taskBoardHandle: TaskBoardHandle | null = null;
  let taskBoardSwarmId = "";

  // 流复用状态（同时记录真实加载的 tailChannel，避免从全频道任务/图谱态切回 #main 时混入其他频道消息）
  let loadedStreamSwarmId = "";
  let loadedStreamWasDm = false;
  let loadedStreamChannel = "";

  /** 构造与后端 pkg/spi/collab.go 逐字节一致的 dm.v2.<hex(min)>_<hex(max)> 频道名。 */
  const formatDmChannel = (peerId: string): string => {
    const p = ctx.store.get().principal;
    const me = (p?.subjectId || p?.ownerId || "").trim();
    const peer = peerId.trim();
    if (!me || !peer) return "";
    return encodeDmChannel(me, peer);
  };

  const tailReconnectInitialMs = Math.max(10, opts.tailReconnectInitialMs ?? TAIL_RECONNECT_INITIAL_MS);
  const tailReconnectMaxMs = Math.max(
    tailReconnectInitialMs,
    opts.tailReconnectMaxMs ?? TAIL_RECONNECT_MAX_MS,
  );
  let activeChannel = opts.dmPeer ? formatDmChannel(opts.dmPeer) : "main";
  let messages: BoardMessage[] = [];
  let hasOlder = false;
  let loadingOlder = false;
  let members: Agent[] = [];
  let membersLoaded = false;
  let lastSyncedStoreAgents: readonly Agent[] | null = null;
  const livePresenceByAgent = new Map<string, LiveAgentPresenceSnapshot>();
  let channels: ChannelInfo[] = [];
  let channelsLoaded = false;
  let currentChannelSelect: HTMLSelectElement | null = null;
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
  let selectedMentions: Array<{ agentId: string; label: string }> = [];
  let attachedRefs: string[] = [];
  let slashPreview = "";
  let streamAbort: AbortController | null = null;
  let tailReconnectTimer = 0;
  let dmAwaitingPrincipal = false;

  // LivePreview 实时 WatchSurfaceDetail 订阅状态
  let livePreviewAbort: AbortController | null = null;
  let livePreviewKey = "";
  let livePreviewRev = 0n;
  const livePreviewByAgent = new Map<string, LivePreviewSummary>();
  const liveTokenTailByAgent = new Map<string, string>();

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
        : mode === "chat"
          ? resolvePublicChannel(activeChannel)
          : mode;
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
      mode === "graph" || mode === "tasks" ? mode : "",
    );
  };
  if (!(opts.swarmId && hasInitialDeepLink)) {
    notifyContextChange();
  }

  const refCb = createRefCallbacks(ctx);

  // 构建 3 栏骨架
  const shellCls = opts.compactDrawer ? "chat-main" : "chat-shell";
  const wrapper = el("div", { class: shellCls });
  const sidebarList = el("div", { class: "chat-sidebar-scroll" });
  const headerSlot = el("div", { class: "chat-header" });
  const chatToolbarSlot = el("div", { class: "chat-toolbar", "data-chat-toolbar": "true" });
  const topBannerSlot = el("div", { "data-chat-top-banner": "true" });
  const msgSlot = el("div", { class: "chat-messages", "aria-live": "polite" });
  const tasksSlot = el("div", { class: "chat-tasks-panel hidden", "data-chat-tasks-panel": "true" });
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
    chatToolbarSlot,
    topBannerSlot,
    msgSlot,
    tasksSlot,
    graphSlot,
    draftSlot,
    composerBannerSlot,
    composerWrap,
  );

  if (opts.compactDrawer) {
    wrapper.append(
      headerSlot,
      chatToolbarSlot,
      topBannerSlot,
      msgSlot,
      tasksSlot,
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
    const homeStream =
      sw?.homeStream ?? (loadedSwarmHomeStream?.scopeId === activeSwarmId ? loadedSwarmHomeStream : undefined);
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

  const getSwarmMembers = (): readonly Agent[] => {
    if (membersLoaded) return members;
    if (!activeSwarmId) return [];
    return ctx.store.get().agents.filter((a) => a.swarmId === activeSwarmId);
  };

  const coordinatorAgent = (): Agent | undefined => {
    const list = getSwarmMembers();
    const alive = list.filter((a) => a.runtimeState !== RuntimeState.DEAD);
    return alive.find((a) => a.role === "coordinator") ?? list.find((a) => a.role === "coordinator");
  };

  /** 将用户输入（agent_id 或 name）解析为权威 agent_id；重名时提示明确选择 ID。 */
  const resolveMemberAgentId = (raw: string): string | null => {
    const token = raw.trim().replace(/^@/, "");
    if (!token) return null;
    const list = getSwarmMembers();
    const exactId = list.find((a) => a.agentId === token);
    if (exactId) return exactId.agentId;
    const byName = list.filter((a) => a.name === token);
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
    const hit = getSwarmMembers().find((a) => a.agentId === agentId);
    return hit?.name ? `${hit.name} (${formatId(hit.agentId, 6, 4)})` : agentId;
  };

  const memberShortName = (from: string): string => {
    const hit = getSwarmMembers().find((a) => a.agentId === from || a.name === from);
    return hit?.name || from || "worker";
  };

  const isHumanAuthor = (from: string): boolean => {
    const me = ctx.store.get().principal;
    if (me?.subjectId && from.includes(me.subjectId)) return true;
    if (me?.ownerId && from.includes(me.ownerId)) return true;
    return from.includes("human") || from.includes("owner") || from === "you" || from === "@you";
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

  /** 同步对话区 WORKING/SUBMITTING Agent 的真实 L2 LivePreview 订阅。 */
  const syncLivePreviewStream = () => {
    if (disposed || mode !== "chat" || !activeSwarmId) {
      livePreviewAbort?.abort();
      livePreviewAbort = null;
      livePreviewKey = "";
      return;
    }
    if (typeof ctx.v1alpha1?.surfaceDetail?.watchSurfaceDetail !== "function") return;

    const me = ctx.store.get().principal;
    const workingIds = getSwarmMembers()
      .filter(
        (a) =>
          (a.runtimeState === RuntimeState.WORKING || a.runtimeState === RuntimeState.SUBMITTING) &&
          !a.redacted &&
          isOwnedByPrincipal(a.ownerId, me),
      )
      .map((a) => a.agentId)
      .sort();

    const nextKey = workingIds.join(",");
    if (nextKey === livePreviewKey) return;

    livePreviewAbort?.abort();
    livePreviewAbort = null;
    livePreviewKey = nextKey;

    // 清理已不再 WORKING 的旧预览缓存
    const activeSet = new Set(workingIds);
    for (const id of Array.from(livePreviewByAgent.keys())) {
      if (!activeSet.has(id)) {
        livePreviewByAgent.delete(id);
        liveTokenTailByAgent.delete(id);
      }
    }

    if (workingIds.length === 0) return;

    const ac = new AbortController();
    livePreviewAbort = ac;
    livePreviewRev += 1n;
    const subId = `chat-live-${ctx.clientId}-${activeSwarmId}`;

    void (async () => {
      try {
        for await (const frame of ctx.v1alpha1.surfaceDetail.watchSurfaceDetail(
          {
            subscriptionId: subId,
            interestRev: livePreviewRev,
            scopeRefs: [],
            agentIds: workingIds,
            replayRecent: true,
            afterSeq: 0n,
          },
          { signal: ac.signal },
        )) {
          if (disposed || ac.signal.aborted) break;
          if (frame.frame.case !== "chunk") continue;
          const chunk = frame.frame.value;
          const agId = chunk.agentId || workingIds[0];
          if (!agId) continue;

          const kind = normalizeSurfaceChunkKind(chunk);
          if (kind === SurfaceChunkKind.TOKEN_DELTA) {
            const delta = decodeSurfaceChunkText(chunk);
            if (delta) {
              const merged = ((liveTokenTailByAgent.get(agId) || "") + delta).slice(-220);
              liveTokenTailByAgent.set(agId, merged);
              livePreviewByAgent.set(agId, { kindLabel: "💬 实时输出", text: merged.trim() });
              if (mode === "chat") renderMessages(false);
            }
          } else {
            const summary = summarizeSurfaceChunkForPreview(chunk);
            if (summary) {
              livePreviewByAgent.set(agId, summary);
              if (mode === "chat") renderMessages(false);
            }
          }
        }
      } catch {
        // 断流或取消时静默收尾，不干扰主对话
      }
    })();
  };

  /** 控制对话/任务看板/私信/图谱四大正交主区域的显隐。 */
  const syncMainPanelsVisibility = () => {
    const isChatOrDm = mode === "chat" || mode === "dm";
    const isTasks = mode === "tasks";
    const isGraph = mode === "graph";

    chatToolbarSlot.classList.toggle("hidden", mode !== "chat");
    msgSlot.classList.toggle("hidden", !isChatOrDm);
    draftSlot.classList.toggle("hidden", !isChatOrDm);
    composerBannerSlot.classList.toggle("hidden", !isChatOrDm);
    composerWrap.classList.toggle("hidden", !isChatOrDm);
    tasksSlot.classList.toggle("hidden", !isTasks);
    graphSlot.classList.toggle("hidden", !isGraph);
  };

  const jumpToChatMessage = (channel: string, eventUri?: string) => {
    userNavEpoch += 1;
    const targetChan = resolvePublicChannel(channel || "main");
    const needReload =
      loadedStreamSwarmId !== activeSwarmId ||
      loadedStreamWasDm ||
      loadedStreamChannel !== targetChan;
    mode = "chat";
    feedViewMode = "all";
    activeChannel = targetChan;
    highlightedEventUri = (eventUri || "").trim();
    highlightedSeq = undefined;
    notifyContextChange();
    syncMainPanelsVisibility();
    renderHeader();
    renderChatToolbar();
    renderTokens();
    if (needReload) {
      void loadScope();
    } else {
      renderMessages(false);
      syncLivePreviewStream();
    }
  };

  const ensureTaskBoard = (refreshNow = false) => {
    syncMainPanelsVisibility();
    if (mode !== "tasks") return;

    if (!activeSwarmId) {
      taskBoardHandle?.destroy();
      taskBoardHandle = null;
      taskBoardSwarmId = "";
      clearChildren(tasksSlot);
      tasksSlot.appendChild(renderEmptyState("请先选择一个 Swarm 查看任务看板。"));
      return;
    }

    if (!taskBoardHandle || taskBoardSwarmId !== activeSwarmId) {
      taskBoardHandle?.destroy();
      taskBoardSwarmId = activeSwarmId;
      taskBoardHandle = mountTaskBoardPanel(tasksSlot, ctx, {
        swarmId: activeSwarmId,
        getMembers: () => getSwarmMembers(),
        getChannels: () => channels,
        isStopLocked: () => getStopAndAliveGuard().isStopLocked,
        onJumpToMessage: jumpToChatMessage,
        onOpenAgent: (ag) => openAgentDetailDrawer(ctx, ag),
      });
      return;
    }

    taskBoardHandle.update();
    if (refreshNow) {
      void taskBoardHandle.refresh();
    }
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
          resumeStatusMessage = isDirectApprovalEnabled(ctx.store.get())
            ? "已生成恢复确认卡，可直接点击同意/拒绝批复。"
            : "需前往独立 TCB 确认页完成主权签字后生效。";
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
          renderChatToolbar();
          renderContextPanel();
          renderTokens();
          taskBoardHandle?.update();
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
        ? renderCardApprovalAction(ctx, {
            cardId: resumePendingCardId,
            label: "前往签字恢复",
            onDone: () => {
              resumePendingCardId = "";
              resumeStatusMessage = "";
              if (!disposed) {
                renderGuardBanners();
                renderHeader();
              }
            },
          })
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
    const defaultTarget = resolveDefaultTargetAgent(getSwarmMembers(), mode, feedViewMode, activeChannel);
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

  // draft_wait 中性灰 + 1px 倒计时底线；仅在 deferring=true 且剩余>0 时展示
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

  let draftTick = 0;
  const ensureDraftTick = () => {
    if (draftRemainingMs <= 0) {
      if (draftTick) {
        window.clearInterval(draftTick);
        draftTick = 0;
      }
      return;
    }
    if (draftTick || disposed) return;
    draftTick = window.setInterval(() => {
      if (disposed || draftRemainingMs <= 0) {
        window.clearInterval(draftTick);
        draftTick = 0;
        return;
      }
      draftRemainingMs = Math.max(0, draftRemainingMs - 1000);
      renderDraftBar();
      if (draftRemainingMs <= 0) {
        window.clearInterval(draftTick);
        draftTick = 0;
      }
    }, 1000);
  };

  const reportDraft = async (
    active: boolean,
    overrideTarget?: { scope: string; targetAgentId: string },
  ) => {
    if (active && mode === "dm" && !dmPeer.trim()) return;
    const target =
      overrideTarget ??
      (active ? null : activeDraftTarget) ?? {
        scope: currentScopeRef(),
        targetAgentId:
          mode === "dm"
            ? dmPeer.trim()
            : resolveDefaultTargetAgent(getSwarmMembers(), mode, feedViewMode, activeChannel)?.agentId || "",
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
        ensureDraftTick();
      }
    } catch {
      // 网关未启用 draft_wait 时静默忽略
    }
  };

  const renderSidebar = () => {
    if (opts.compactDrawer) return;
    clearChildren(sidebarList);
    const st = ctx.store.get();

    // Operator 入口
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
              lastSyncedStoreAgents = null;
              livePresenceByAgent.clear();
              channels = [];
              channelsLoaded = false;
              loadedSwarmHomeStream = undefined;
              resumeStatusMessage = "";
              resumePendingCardId = "";
              highlightedEventUri = "";
              highlightedSeq = undefined;
            }
            activeSwarmId = res.swarmId;
            mode = "chat";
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
        mode = "chat";
        activeChannel = "main";
        dmPeer = "";
        highlightedEventUri = "";
        highlightedSeq = undefined;
        if (switchedSwarm) {
          members = [];
          membersLoaded = false;
          lastSyncedStoreAgents = null;
          livePresenceByAgent.clear();
          channels = [];
          channelsLoaded = false;
          loadedSwarmHomeStream = undefined;
          resumeStatusMessage = "";
          resumePendingCardId = "";
        }
        notifyContextChange();
        void loadScope();
      });
      sidebarList.appendChild(btn);
    }

    // 私信 DM 分组
    sidebarList.appendChild(el("div", { class: "caps pad-section" }, "DIRECT (DM)"));
    const dmChans = channels.filter((c) => c.kind === ChannelKind.DM);
    const listMembers = getSwarmMembers();
    if (dmChans.length === 0 && listMembers.length === 0) {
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
      for (const ag of listMembers) {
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
    syncMainPanelsVisibility();
    if (mode !== "graph") return;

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

  /** 对话标签顶部紧凑工具条：频道切换器 + `+ 频道` + `[主控精简 | 全部消息]` + `+ 发布任务`。 */
  const renderChatToolbar = () => {
    const restoreChannelFocus = Boolean(
      currentChannelSelect && document.activeElement === currentChannelSelect,
    );
    clearChildren(chatToolbarSlot);
    currentChannelSelect = null;
    syncMainPanelsVisibility();
    if (mode !== "chat") return;

    activeChannel = resolvePublicChannel(activeChannel);
    const optionNames = new Set<string>(["main"]);
    for (const c of channels) {
      if (c.kind !== ChannelKind.DM && c.channel && !c.channel.startsWith("dm.")) {
        optionNames.add(c.channel);
      }
    }
    optionNames.add(activeChannel);

    const chanSel = el(
      "select",
      { class: "select mono", "data-chat-channel-select": "true" },
      ...Array.from(optionNames).map((chName) =>
        el("option", { value: chName, selected: chName === activeChannel ? true : undefined }, `#${chName}`),
      ),
    ) as HTMLSelectElement;
    chanSel.value = activeChannel;
    chanSel.addEventListener("change", () => {
      userNavEpoch += 1;
      activeChannel = resolvePublicChannel(chanSel.value);
      highlightedEventUri = "";
      highlightedSeq = undefined;
      void loadScope();
    });

    const newChanBtn = el(
      "button",
      { type: "button", class: "btn btn-sm", "data-chat-action": "new-channel" },
      "+ 频道",
    );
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
            const added = !channels.some((c) => c.channel === name);
            if (added) {
              channels = [
                ...channels,
                create(ChannelInfoSchema, { channel: name, kind: ChannelKind.TOPIC }),
              ];
            }
            if (myCreateSeq !== createChanSeq || userNavEpoch !== createdNavEpoch) {
              if (added && mode === "chat") renderChatToolbar();
              return;
            }
            userNavEpoch += 1;
            mode = "chat";
            activeChannel = name;
            void loadScope();
          });
      })();
    });

    const viewModeSwitch = el(
      "div",
      { class: "tabs", "data-chat-view-mode": feedViewMode },
      ...(
        [
          ["compact", "主控精简"],
          ["all", "全部消息"],
        ] as Array<[ChatFeedViewMode, string]>
      ).map(([vm, label]) => {
        const b = el(
          "button",
          {
            type: "button",
            class: feedViewMode === vm ? "tab-btn active" : "tab-btn",
            "data-chat-view-mode-btn": vm,
          },
          label,
        );
        b.addEventListener("click", () => {
          if (feedViewMode === vm) return;
          feedViewMode = vm;
          renderChatToolbar();
          renderMessages(false);
          renderTokens();
        });
        return b;
      }),
    );

    const { isStopLocked } = getStopAndAliveGuard();
    const quickPublishBtn = activeSwarmId
      ? (() => {
          const b = el(
            "button",
            {
              type: "button",
              class: "btn btn-primary btn-sm",
              disabled: isStopLocked ? true : undefined,
              "data-chat-action": "quick-publish-task",
            },
            "+ 发布任务",
          ) as HTMLButtonElement;
          b.disabled = isStopLocked;
          b.addEventListener("click", () => {
            openPublishTaskModal(ctx, {
              swarmId: activeSwarmId,
              members: getSwarmMembers(),
              channels,
              defaultChannel: activeChannel,
              isStopLocked: getStopAndAliveGuard().isStopLocked,
              onPublished: (res, channel) => {
                void taskBoardHandle?.refresh();
                ctx.pushToast({
                  title: `已发布任务「${res.task?.title || "新任务"}」`,
                  detail:
                    res.boardSeq && res.boardSeq > 0n
                      ? `已投放至 #${channel}（#${res.boardSeq.toString()}）`
                      : `已投放至 #${channel}`,
                  tone: "ok",
                });
                if (channel === activeChannel) {
                  highlightedEventUri = res.task?.sourceEventUri || "";
                }
              },
            });
          });
          return b;
        })()
      : null;

    chatToolbarSlot.append(
      el("div", { class: "inline-bar" }, chanSel, newChanBtn, viewModeSwitch),
      el("div", { class: "inline-bar" }, quickPublishBtn),
    );
    currentChannelSelect = chanSel;

    if (pendingFocusChannelSelect || restoreChannelFocus) {
      if (channelsLoaded) pendingFocusChannelSelect = false;
      if (typeof chanSel.focus === "function") chanSel.focus();
    }
  };

  const renderHeader = () => {
    clearChildren(headerSlot);
    const tabs = el(
      "div",
      { class: "tabs" },
      ...(
        [
          ["chat", "对话"],
          ["tasks", "任务看板"],
          ["dm", "私信"],
          ["graph", "Agent 图谱"],
        ] as Array<[ChatTabMode, string]>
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
          if (m === "chat") {
            activeChannel = resolvePublicChannel(activeChannel);
            notifyContextChange();
            renderHeader();
            renderChatToolbar();
            renderTokens();
            if (
              loadedStreamSwarmId === activeSwarmId &&
              !loadedStreamWasDm &&
              prevMode !== "dm" &&
              loadedStreamChannel === activeChannel
            ) {
              renderMessages(false);
              syncLivePreviewStream();
              return;
            }
            void loadScope();
            return;
          }
          if (m === "tasks") {
            if (draftSentActive) void reportDraft(false);
            notifyContextChange();
            renderHeader();
            syncLivePreviewStream();
            ensureTaskBoard(true);
            if (loadedStreamSwarmId === activeSwarmId && !loadedStreamWasDm && prevMode !== "dm") {
              return;
            }
            activeChannel = resolvePublicChannel(activeChannel);
            void loadScope();
            return;
          }
          if (m === "dm") {
            activeChannel = dmPeer ? formatDmChannel(dmPeer) : "";
            if (!dmPeer.trim() && draftSentActive) void reportDraft(false);
            notifyContextChange();
            syncLivePreviewStream();
            syncMainPanelsVisibility();
            renderHeader();
            renderTokens();
            void loadScope();
            return;
          }
          // m === "graph"
          if (draftSentActive) void reportDraft(false);
          notifyContextChange();
          syncLivePreviewStream();
          renderHeader();
          renderChatGraph();
          if (loadedStreamSwarmId === activeSwarmId && !loadedStreamWasDm && prevMode !== "dm") {
            return;
          }
          activeChannel = "";
          void loadScope();
        });
        return b;
      }),
    );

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
      ),
    );
    if (activeSwarmId) {
      headerSlot.appendChild(el("div", { class: "inline-bar" }, spawnHeaderBtn, stopBtn));
    }
  };

  // 4 列因果脊线消息行：脊线 24px | 头像 28px | 正文 max-720px | 时间+证据刻度 72px
  const renderMessageRow = (m: BoardMessage): HTMLElement => {
    const sem = classifyMessageSemantics(m);
    const hasCausal = m.parents.length > 0 || m.refUris.length > 0;
    const isHuman = isHumanAuthor(m.from || "");
    const evLevel = m.ref?.seq && m.ref.seq > 0n ? EvidenceLevel.COMMITTED : EvidenceLevel.UNSPECIFIED;
    const msgSeq = m.ref?.seq && m.ref.seq > 0n ? m.ref.seq : extractSeqFromRefUri(m.eventUri);
    const isHighlighted = Boolean(
      (highlightedEventUri && m.eventUri && m.eventUri === highlightedEventUri) ||
        (highlightedSeq !== undefined && msgSeq !== undefined && msgSeq === highlightedSeq),
    );

    const rowCls = [
      "msg-row",
      sem.isDone ? "msg-done" : "",
      sem.isTaskPublish ? "msg-task-publish" : "",
      sem.isError ? "msg-error" : "",
      isHighlighted ? "msg-row-highlight" : "",
    ]
      .filter(Boolean)
      .join(" ");

    return el(
      "div",
      {
        class: rowCls,
        "data-msg-uri": m.eventUri || undefined,
        "data-msg-seq": m.ref?.seq ? m.ref.seq.toString() : undefined,
        "data-msg-kind": sem.isError
          ? "error"
          : sem.isTaskPublish
            ? "task-publish"
            : sem.isDone
              ? "done"
              : undefined,
      },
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
          sem.isTaskPublish
            ? renderStatusCode({ code: "任务发布", label: "结构化任务派发消息", tone: "signal", needsHuman: false })
            : null,
          sem.isDone ? renderStatusCode({ code: "DONE ✓", label: "任务交付完成", tone: "ok", needsHuman: false }) : null,
          sem.isError
            ? renderStatusCode({ code: "执行异常", label: "执行异常报告", tone: "danger", needsHuman: false })
            : null,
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
    const reqChannel = reqMode === "chat" ? resolvePublicChannel(activeChannel) : "";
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

    const listMembers = getSwarmMembers();
    const workingAgents = listMembers
      .filter((a) => a.runtimeState === RuntimeState.WORKING || a.runtimeState === RuntimeState.SUBMITTING)
      .sort((a, b) => (a.role === "coordinator" ? -1 : b.role === "coordinator" ? 1 : 0));

    if (messages.length === 0 && (mode !== "chat" || workingAgents.length === 0)) {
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

    const coord = coordinatorAgent();
    let workerBuf: BoardMessage[] = [];
    const flushWorkers = () => {
      if (workerBuf.length === 0) return;
      const items = workerBuf.slice();
      workerBuf = [];
      const senders = Array.from(new Set(items.map((x) => memberShortName(x.from || ""))));
      const doneCount = items.filter((x) => x.intent === IntentKind.DONE).length;
      const errCount = items.filter((x) => classifyMessageSemantics(x).isError).length;
      const latestLine =
        items[items.length - 1]?.body
          ?.split("\n")
          .map((l) => l.trim())
          .find(Boolean) ?? "";
      const preview = latestLine.length > 72 ? `${latestLine.slice(0, 72)}…` : latestLine;

      msgSlot.appendChild(
        el(
          "details",
          {
            class: "worker-fold",
            "data-worker-fold": "true",
            "data-worker-fold-count": String(items.length),
            "data-worker-fold-done": String(doneCount),
          },
          el(
            "summary",
            { class: "worker-fold-summary" },
            el("span", { class: "mono fw-600" }, `▸ ${senders.join(", ")}`),
            el("span", { class: "mono fg2" }, `· ${items.length} 条子代理消息`),
            doneCount > 0
              ? renderStatusCode({
                  code: doneCount > 1 ? `${doneCount} DONE ✓` : "DONE ✓",
                  label: "包含子代理交付汇报",
                  tone: "ok",
                  needsHuman: false,
                })
              : null,
            errCount > 0
              ? renderStatusCode({
                  code: "执行异常",
                  label: "包含执行异常",
                  tone: "danger",
                  needsHuman: false,
                })
              : null,
            preview ? el("span", { class: "worker-fold-preview muted" }, preview) : null,
          ),
          el("div", { class: "form-stack mt-8" }, ...items.map(renderMessageRow)),
        ),
      );
    };

    let highlightedRow: HTMLElement | null = null;
    for (const m of messages) {
      const fold = shouldFoldWorkerMessage({
        message: m,
        tab: mode,
        feedViewMode,
        activeChannel,
        members: listMembers,
        coordinator: coord,
        isHuman: isHumanAuthor(m.from || ""),
      });
      if (fold) {
        workerBuf.push(m);
      } else {
        flushWorkers();
        const row = renderMessageRow(m);
        if (row.classList.contains("msg-row-highlight")) highlightedRow = row;
        msgSlot.appendChild(row);
      }
    }
    flushWorkers();

    // 真实实时 LivePreview 脊线行（接入 WatchSurfaceDetail 最新思考/工具/输出摘要，点击可就地打开活动抽屉）
    if (mode === "chat" && workingAgents.length > 0) {
      for (const ag of workingAgents) {
        const preview = livePreviewByAgent.get(ag.agentId);
        const liveRow = el(
          "div",
          {
            class: "msg-row cursor-pointer",
            "data-live-preview-agent": ag.agentId,
            title: "点击打开该 Agent 实时活动时间线抽屉",
          },
          el("div", { class: "msg-spine live-preview" }),
          el("div", { class: "msg-avatar" }, (ag.name || ag.agentId || "A").slice(0, 1).toUpperCase()),
          el(
            "div",
            { class: "msg-content" },
            el(
              "div",
              { class: "msg-meta" },
              el("strong", { class: "mono" }, ag.name || formatId(ag.agentId)),
              renderStatusCode(describeAgentState(ag.runtimeState, ag.blockedKind)),
              preview ? el("span", { class: "live-preview-kind mono" }, preview.kindLabel) : null,
              el("span", { class: "mono muted" }, "预览 · 未落板"),
            ),
            el(
              "div",
              { class: "mono fg2 text-12 live-preview-body" },
              preview ? preview.text : "已连接实时流，等待驱动输出思考/工具/文本增量…",
              el("span", { class: "cursor-thin" }),
            ),
          ),
          el("div", { class: "msg-side" }, el("span", undefined, "LIVE")),
        );
        liveRow.addEventListener("click", () => openAgentDetailDrawer(ctx, ag));
        msgSlot.appendChild(liveRow);
      }
    }

    if (pendingScrollToHighlight && highlightedRow) {
      pendingScrollToHighlight = false;
      if (typeof highlightedRow.scrollIntoView === "function") {
        highlightedRow.scrollIntoView({ block: "center" });
      }
    } else if (scrollToBottom) {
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
      const swSummary = st.dashboard.swarms.find((s) => s.swarmId === activeSwarmId);
      const projectId = (sw?.projectId || swSummary?.projectId || "").trim();
      const projectForumBtn = projectId
        ? (() => {
            const b = el(
              "button",
              {
                type: "button",
                class: "btn btn-ghost btn-sm",
                "data-chat-context-action": "open-project-forum",
                "data-project-forum-id": projectId,
              },
              "项目论坛 ↗",
            );
            b.addEventListener("click", () =>
              ctx.navigate(`/forums/project/${encodeURIComponent(projectId)}`),
            );
            return b;
          })()
        : null;
      contextSlot.appendChild(
        el(
          "div",
          { "data-chat-swarm-detail": "true" },
          el(
            "div",
            { class: "inline-bar row-between" },
            el("div", { class: "caps" }, "PROJECT DETAIL"),
            projectForumBtn,
          ),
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

    const editBriefCtxBtn = activeSwarmId
      ? (() => {
          const b = el(
            "button",
            { type: "button", class: "btn btn-sm", "data-chat-context-action": "edit-brief" },
            "编辑目标",
          );
          b.addEventListener("click", () => void openEditBriefModal(ctx, activeSwarmId));
          return b;
        })()
      : null;

    const openTasksCtxBtn = activeSwarmId
      ? (() => {
          const b = el(
            "button",
            { type: "button", class: "btn btn-ghost btn-sm", "data-chat-context-action": "open-task-board" },
            "任务看板 →",
          );
          b.addEventListener("click", () => {
            userNavEpoch += 1;
            mode = "tasks";
            notifyContextChange();
            renderHeader();
            syncLivePreviewStream();
            ensureTaskBoard(true);
          });
          return b;
        })()
      : null;

    contextSlot.appendChild(
      el(
        "div",
        undefined,
        el("div", { class: "caps" }, `BRIEF · REV ${sw?.brief?.rev?.toString() ?? "0"}`),
        el("div", { class: "mt-6 fw-600" }, sw?.brief?.title || "未设定 Brief 标题"),
        el("div", { class: "fg2 mt-4 text-12" }, sw?.brief?.body || "点击下方「编辑目标」可视化更新团队目标。"),
        activeSwarmId ? el("div", { class: "inline-bar mt-6" }, editBriefCtxBtn, openTasksCtxBtn) : null,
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

    const listMembers = getSwarmMembers();
    const memberList = el("div", { class: "form-stack mt-6" });
    for (const ag of listMembers) {
      const btn = el(
        "button",
        {
          type: "button",
          class: "chat-conv-item",
          "data-chat-member-btn": ag.agentId,
        },
        el("span", { class: "mono" }, ag.name || formatId(ag.agentId)),
        renderStatusCode(describeAgentState(ag.runtimeState, ag.blockedKind)),
      );
      // 根治 2A：直接就地打开 Agent 活动时间线抽屉，不跳离对话上下文
      btn.addEventListener("click", () => openAgentDetailDrawer(ctx, ag));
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
            deadCount > 0 ? `MEMBERS · ${listMembers.length} (${deadCount} DEAD)` : `MEMBERS · ${listMembers.length}`,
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

  const stopTail = () => {
    streamAbort?.abort();
    streamAbort = null;
    if (tailReconnectTimer) {
      window.clearTimeout(tailReconnectTimer);
      tailReconnectTimer = 0;
    }
  };

  // 先建流缓冲 → 后拉快照（消除首屏快照与尾随之间的丢帧窗口）；断流后按有界指数退避自动重连并补齐增量
  const startTail = (
    myEpoch: number,
    scope: string,
    target: { blocked: boolean; tailChannel: string; readKind: "dm" | "board" },
    onLiveMessage?: (m: BoardMessage) => void,
    backoffMs = tailReconnectInitialMs,
    isReconnect = false,
  ) => {
    stopTail();
    if (!scope || disposed || myEpoch !== loadEpoch) return;
    if (target.blocked) return;

    const ac = new AbortController();
    streamAbort = ac;

    let afterRef: BoardMessage["ref"] | undefined;
    if (isReconnect) {
      for (let i = messages.length - 1; i >= 0; i -= 1) {
        if (messages[i].ref) {
          afterRef = messages[i].ref;
          break;
        }
      }
    }

    void (async () => {
      let receivedAny = false;
      try {
        for await (const frame of ctx.clients.stream.tailScope(
          {
            scopeRef: scope,
            channel: target.tailChannel,
            maxBufferItems: 100,
            ...(afterRef ? { afterRef } : {}),
          },
          { signal: ac.signal },
        )) {
          if (disposed || ac.signal.aborted || myEpoch !== loadEpoch) return;
          receivedAny = true;
          if (frame.frame.case === "message") {
            const msg = frame.frame.value;
            if (onLiveMessage) {
              onLiveMessage(msg);
            } else {
              messages = mergeBoardMessages(messages, [msg]);
              renderMessages();
              renderContextPanel();
              if (mode === "graph") renderChatGraph();
              if (mode === "tasks") {
                const sem = classifyMessageSemantics(msg);
                if (sem.isTaskPublish || sem.isDone) void taskBoardHandle?.refresh();
              }
            }
          } else if (frame.frame.case === "agentPresence") {
            const p = frame.frame.value;
            let matched = false;
            let updatedAgent: Agent | undefined;
            members = members.map((a) => {
              if (a.agentId !== p.agentId) return a;
              matched = true;
              updatedAgent = {
                ...a,
                runtimeState: p.runtimeState,
                turnOpen: p.turnOpen,
                quiesceState: p.quiesceState,
                blockedKind: p.blockedKind,
              };
              return updatedAgent;
            });
            if (!matched && p.agentId) {
              const fromStore = ctx.store.get().agents.find((a) => a.agentId === p.agentId);
              updatedAgent = fromStore
                ? {
                    ...fromStore,
                    swarmId: fromStore.swarmId || activeSwarmId,
                    runtimeState: p.runtimeState,
                    turnOpen: p.turnOpen,
                    quiesceState: p.quiesceState,
                    blockedKind: p.blockedKind,
                  }
                : create(AgentSchema, {
                    agentId: p.agentId,
                    swarmId: activeSwarmId,
                    role: "worker",
                    runtimeState: p.runtimeState,
                    turnOpen: p.turnOpen,
                    quiesceState: p.quiesceState,
                    blockedKind: p.blockedKind,
                  });
              members = [...members, updatedAgent];
              membersLoaded = true;
              // 动态拉起的全新子 Worker：补拉一次快照以补齐名称/节点/驱动等完整元数据
              const snapSwarmId = activeSwarmId;
              void ctx.clients.swarm
                .getSwarmSnapshot({ swarmId: snapSwarmId })
                .then((snap) => {
                  if (disposed || myEpoch !== loadEpoch || activeSwarmId !== snapSwarmId || !snap) return;
                  members = mergeChatMembersWithStore(members, snap.agents, snapSwarmId, livePresenceByAgent);
                  membersLoaded = true;
                  ctx.store.update((prev) => mergeSwarmAgentsIntoState(prev, snapSwarmId, members));
                  lastSyncedStoreAgents = ctx.store.get().agents;
                })
                .catch(() => undefined);
            }
            if (updatedAgent) {
              const merged = updatedAgent;
              livePresenceByAgent.set(merged.agentId, {
                runtimeState: merged.runtimeState,
                turnOpen: merged.turnOpen,
                quiesceState: merged.quiesceState,
                blockedKind: merged.blockedKind,
                runEpoch: merged.runEpoch,
                stopEpoch: merged.stopEpoch,
              });
              ctx.store.update((prev) => mergeSwarmAgentsIntoState(prev, activeSwarmId, [merged]));
              lastSyncedStoreAgents = ctx.store.get().agents;
            }
            renderMessages(false);
            renderContextPanel();
            renderGuardBanners();
            renderTokens();
            syncLivePreviewStream();
            if (mode === "graph") renderChatGraph();
            if (mode === "tasks") taskBoardHandle?.update();
          } else if (frame.frame.case === "draftState") {
            draftState = frame.frame.value;
            draftRemainingMs = frame.frame.value.hardCapRemainingMs;
            renderDraftBar();
            ensureDraftTick();
          } else if (frame.frame.case === "missed") {
            if (myEpoch === loadEpoch) void loadScope();
            return;
          }
        }
      } catch {
        // 非主动取消导致的断流统一进入下方有界退避重连
      }
      if (disposed || ac.signal.aborted || myEpoch !== loadEpoch) return;
      if (receivedAny) backoffMs = tailReconnectInitialMs;
      const nextBackoff = Math.min(tailReconnectMaxMs, backoffMs * 2);
      tailReconnectTimer = window.setTimeout(() => {
        tailReconnectTimer = 0;
        if (disposed || ac.signal.aborted || myEpoch !== loadEpoch) return;
        startTail(myEpoch, scope, target, onLiveMessage, nextBackoff, true);
      }, backoffMs);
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

    stopTail();
    loadingOlder = false;
    if (scopeChanged) {
      window.clearTimeout(draftIdleTimer);
      if (draftSentActive && activeDraftTarget) {
        void reportDraft(false, activeDraftTarget);
      }
      draftState = undefined;
      draftRemainingMs = 0;
      ensureDraftTick();
      renderDraftBar();
      messages = [];
      hasOlder = false;
    }

    syncMainPanelsVisibility();
    renderHeader();
    renderChatToolbar();
    renderSidebar();
    renderGuardBanners();
    renderChatGraph();
    ensureTaskBoard(false);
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

    if (target.blocked) {
      dmAwaitingPrincipal = reqMode === "dm" && reqDmPeer !== "" && !(p?.subjectId || p?.ownerId);
      messages = [];
      hasOlder = false;
      const [snapRes, chanRes] = await Promise.all([
        ctx.clients.swarm.getSwarmSnapshot({ swarmId: reqSwarmId }).catch(() => undefined),
        ctx.clients.collab.listChannels({ swarmId: reqSwarmId }).catch(() => undefined),
      ]);
      if (disposed || myEpoch !== loadEpoch) return;
      if (snapRes) {
        members = mergeChatMembersWithStore(members, snapRes.agents, reqSwarmId, livePresenceByAgent);
        membersLoaded = true;
        if (snapRes.swarm?.homeStream) loadedSwarmHomeStream = snapRes.swarm.homeStream;
        ctx.store.update((prev) => mergeSwarmAgentsIntoState(prev, reqSwarmId, members));
        lastSyncedStoreAgents = ctx.store.get().agents;
      }
      if (chanRes) {
        channels = chanRes.channels;
        channelsLoaded = true;
      }
      renderSidebar();
      renderHeader();
      renderChatToolbar();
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
        if (mode === "tasks") {
          const sem = classifyMessageSemantics(msg);
          if (sem.isTaskPublish || sem.isDone) void taskBoardHandle?.refresh();
        }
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
    if (disposed || myEpoch !== loadEpoch) return;

    snapshotDone = true;
    if (snapRes) {
      members = mergeChatMembersWithStore(members, snapRes.agents, reqSwarmId, livePresenceByAgent);
      membersLoaded = true;
      ctx.store.update((prev) => mergeSwarmAgentsIntoState(prev, reqSwarmId, members));
      lastSyncedStoreAgents = ctx.store.get().agents;
      if (snapRes.swarm?.homeStream) {
        loadedSwarmHomeStream = snapRes.swarm.homeStream;
        const authoritativeScope = currentScopeRef();
        if (authoritativeScope && authoritativeScope !== scope) {
          if (chanRes) {
        channels = chanRes.channels;
        channelsLoaded = true;
      }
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
    loadedStreamChannel = target.tailChannel;
    let jumpedToTarget = false;
    if (pendingTargetSeq !== undefined || pendingTargetUri) {
      const hit = messages.find((m) => {
        if (pendingTargetUri && m.eventUri === pendingTargetUri) return true;
        if (pendingTargetSeq !== undefined) {
          const seq = m.ref?.seq && m.ref.seq > 0n ? m.ref.seq : extractSeqFromRefUri(m.eventUri);
          return seq === pendingTargetSeq;
        }
        return false;
      });
      if (hit) {
        highlightedEventUri = hit.eventUri || "";
        highlightedSeq = hit.ref?.seq && hit.ref.seq > 0n ? hit.ref.seq : extractSeqFromRefUri(hit.eventUri);
        pendingTargetSeq = undefined;
        pendingTargetUri = undefined;
        pendingScrollToHighlight = true;
        jumpedToTarget = true;
        window.clearTimeout(highlightTimer);
        highlightTimer = window.setTimeout(() => {
          if (disposed) return;
          highlightedEventUri = "";
          highlightedSeq = undefined;
          renderMessages(false);
        }, 3200);
      }
    }
    renderSidebar();
    renderHeader();
    renderChatToolbar();
    renderGuardBanners();
    renderMessages(!jumpedToTarget);
    renderChatGraph();
    ensureTaskBoard(false);
    renderContextPanel();
    renderTokens();
    syncLivePreviewStream();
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
      const cands = getSwarmMembers().filter(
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

    const guard = getStopAndAliveGuard();
    if (guard.isStopLocked && guard.stopLock) {
      ctx.pushToast({
        title: "当前项目已急停锁定，已阻断发送",
        detail: `当前处于 epoch #${guard.stopLock.stopEpoch.toString()} 急停锁，请先申请恢复运行。`,
        tone: "danger",
      });
      return;
    }

    const frozenEpoch = loadEpoch;
    const frozenMode = mode;
    const frozenFeedMode = feedViewMode;
    const frozenSwarmId = activeSwarmId;
    const frozenChannel = activeChannel;
    const frozenDmPeer = dmPeer.trim();
    const frozenScope = currentScopeRef();
    const frozenDefaultTargetId =
      resolveDefaultTargetAgent(getSwarmMembers(), frozenMode, frozenFeedMode, frozenChannel)?.agentId || "";
    const frozenMentions =
      selectedMentions.length > 0
        ? selectedMentions.map((m) => m.agentId)
        : frozenDefaultTargetId
          ? [frozenDefaultTargetId]
          : [];
    const frozenRefs = attachedRefs.slice();
    const frozenDmLabel = frozenDmPeer ? memberDisplayLabel(frozenDmPeer) : "";
    const frozenPostChannel = resolvePublicChannel(frozenChannel);
    const frozenDraftTarget = {
      scope: frozenScope,
      targetAgentId: frozenMode === "dm" ? frozenDmPeer : frozenDefaultTargetId,
    };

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
        const ag = getSwarmMembers().find((a) => a.agentId === targetId);
        if (ag) return openAgentDetailDrawer(ctx, ag);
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
        const myCardId = (res?.myCardId ?? "").trim();
        if (myCardId) {
          ctx.pushToast({
            title: "SwarmBrief 提案已发起",
            detail: isDirectApprovalEnabled(ctx.store.get())
              ? "可直接点击同意/拒绝批复生效，或在收件箱中处理"
              : "请前往 TCB 确认页签署",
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

    if (frozenMode === "dm") {
      if (!frozenDmPeer || !frozenSwarmId || !frozenScope) {
        ctx.pushToast({
          title: "未选择私信收件人，已拦截发送",
          detail: "私信模式严禁回落至公开频道，请先在左侧选择成员。",
          tone: "warn",
        });
        return;
      }
      draftsByScope.delete(activeDraftKey);
      textarea.value = "";
      cliHint.classList.add("hidden");
      selectedMentions = [];
      attachedRefs = [];
      renderTokens();
      if (draftSentActive) await reportDraft(false, frozenDraftTarget);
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
    if (guard.noAliveBlocked) {
      ctx.pushToast({
        title: "当前项目暂无存活 Agent，已阻断发送",
        detail: `已有 ${guard.deadCount} 个已终止成员，请先点击「+ 拉起 Agent」启动或重生成员。`,
        tone: "warn",
      });
      return;
    }
    if (!frozenPostChannel || frozenPostChannel.startsWith("dm.")) {
      ctx.pushToast({
        title: "非法公开频道名，已拦截发送",
        detail: `公开频道严禁提交至私信命名空间：${frozenPostChannel || "(empty)"}`,
        tone: "danger",
      });
      return;
    }

    draftsByScope.delete(activeDraftKey);
    textarea.value = "";
    cliHint.classList.add("hidden");
    selectedMentions = [];
    attachedRefs = [];
    renderTokens();

    if (draftSentActive) await reportDraft(false, frozenDraftTarget);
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
      if (dmAwaitingPrincipal && mode === "dm" && dmPeer && (st.principal?.subjectId || st.principal?.ownerId)) {
        activeChannel = formatDmChannel(dmPeer);
        void loadScope();
        return;
      }
      const latestScopeRef = currentScopeRef();
      if (activeSwarmId && latestScopeRef && latestScopeRef !== loadedScopeRef) {
        void loadScope();
        return;
      }
      if (activeSwarmId && (!membersLoaded || st.agents !== lastSyncedStoreAgents)) {
        const storeSwarmAgents = st.agents.filter((a) => a.swarmId === activeSwarmId);
        if (storeSwarmAgents.length > 0) {
          members = mergeChatMembersWithStore(
            members,
            storeSwarmAgents,
            activeSwarmId,
            livePresenceByAgent,
          );
          membersLoaded = true;
        }
        lastSyncedStoreAgents = st.agents;
      }
      renderSidebar();
      renderHeader();
      renderChatToolbar();
      renderGuardBanners();
      renderContextPanel();
      renderChatGraph();
      ensureTaskBoard(false);
      renderTokens();
      syncLivePreviewStream();
    },
    destroy: () => {
      disposed = true;
      stopTail();
      livePreviewAbort?.abort();
      taskBoardHandle?.destroy();
      taskBoardHandle = null;
      chatGraphHandle?.destroy();
      chatGraphHandle = null;
      if (draftTick) window.clearInterval(draftTick);
      draftTick = 0;
      window.clearTimeout(draftIdleTimer);
      window.clearTimeout(highlightTimer);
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
