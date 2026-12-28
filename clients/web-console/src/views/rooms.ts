// 模块 ④：会议室与盲评辩论（Rooms & Blind Rounds）— RFC-0003 §4.4。
// 红线：操作按钮完全由服务端 allowed_actions[] 驱动；COMMITTING 阶段他人立场仅显遮蔽占位条，零正文/长度泄露。

import { create } from "@bufbuild/protobuf";
import { TimestampSchema } from "@bufbuild/protobuf/wkt";
import {
  BlindRoundOpenSpecSchema,
  BlindRoundPhase,
  EarlyRevealPolicy,
  formatScopeRef,
  IntentKind,
  MembershipMode,
  RoomControlAction,
  RoomParticipantSchema,
  RoomRhythm,
  RoomRole,
  ScopeConfigSchema,
  ScopeKind,
  ShortfallPolicy,
  WakePolicy,
  type BoardMessage,
  type RoomParticipant,
  type RoomStateHeader,
  type RoomSummary,
  type ScopeConfig,
  type BlindRoundOpenSpec,
} from "@nerv/sdk-ts";
import {
  BLIND_PHASE_SEMANTICS,
  cliRoomStart,
  extractSeqFromRefUri,
  formatClockTime,
  formatRelativeTime,
  resolveAgentDisplayName,
  resolveSwarmDisplayName,
  resolveSwarmSubtitle,
  ROOM_RHYTHM_CODES,
  stableScopeFromURI,
} from "@nerv/ui-core";
import { renderCardApprovalAction } from "../components/card-approval";
import { icon } from "../components/icons";
import { openConfirmModal, openFormModal } from "../components/modal";
import {
  createRefCallbacks,
  renderEmptyState,
  renderMarkdown,
  renderRefChip,
  renderStatusCode,
} from "../components/primitives";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";

/** S2-P1-11：按 pkg/spi/collab.go 契约构造合法会议室 ScopeConfig（盲评必配 ALL_MEMBERS + escrow）。 */
export function buildRoomScopeConfig(params: {
  preset: string;
  scopeId: string;
  participants: readonly RoomParticipant[];
  topic: string;
}): ScopeConfig {
  const isBlind = params.preset === "room_blind_round";
  return create(ScopeConfigSchema, {
    preset: isBlind ? "room_blind_round" : "room_free_floor",
    scopeKind: ScopeKind.ROOM,
    scopeId: params.scopeId,
    membershipMode: MembershipMode.EXPLICIT_INVITE,
    wakePolicy: isBlind ? WakePolicy.ALL_MEMBERS : WakePolicy.MENTIONS_ONLY,
    rhythm: isBlind ? RoomRhythm.BLIND_ROUND : RoomRhythm.FREE_FLOOR,
    escrowEnabled: isBlind,
    participants: params.participants.slice(),
    topic: params.topic,
    maxMsgs: 100,
    ttlSeconds: 7200n,
  });
}

/** S2-P1-11：根据真实参与者名单构造 BlindRoundOpenSpec（含非空 voters 与合规法定人数）。 */
export function buildBlindRoundOpenSpec(params: {
  round: number;
  participants: readonly RoomParticipant[];
  minQuorum: number;
  nowSec?: number;
}): BlindRoundOpenSpec {
  const voterIds = params.participants
    .filter((p) => p.role !== RoomRole.OBSERVER && p.participantId.trim() !== "")
    .map((p) => p.participantId.trim());
  const uniqueVoters = Array.from(new Set(voterIds));
  const clampedQuorum =
    uniqueVoters.length > 0
      ? Math.min(uniqueVoters.length, Math.max(1, params.minQuorum || 1))
      : Math.max(1, params.minQuorum || 1);
  const nowSec = params.nowSec ?? Math.floor(Date.now() / 1000);
  return create(BlindRoundOpenSpecSchema, {
    round: params.round,
    voters: uniqueVoters,
    minQuorum: clampedQuorum,
    onShortfall: ShortfallPolicy.VOID,
    earlyReveal: EarlyRevealPolicy.MODERATOR_AFTER_OWN_COMMIT,
    deadline: create(TimestampSchema, {
      seconds: BigInt(nowSec + 600),
      nanos: 0,
    }),
  });
}

/** S2-P1-11：与后端 internal/app/web_console_backend.go:708-724 100% 对齐的允许动作解析表。 */
export function parseRoomAllowedActions(
  allowedActions: readonly string[],
  isBlind: boolean,
  closed: boolean,
): {
  openRound: boolean;
  reveal: boolean;
  voidRound: boolean;
  promoteToBoard: boolean;
  promoteToForum: boolean;
  close: boolean;
  commitEntry: boolean;
  postMessage: boolean;
} {
  const set = new Set(allowedActions.map((a) => a.toLowerCase()));
  return {
    openRound: set.has("open_round"),
    reveal: set.has("reveal") || set.has("reveal_round"),
    voidRound: set.has("void_round"),
    promoteToBoard: set.has("promote_to_board"),
    promoteToForum: set.has("promote_to_forum"),
    close: set.has("close"),
    commitEntry: isBlind && !closed && (set.has("commit_entry") || set.has("commit")),
    postMessage: !isBlind && !closed && (set.has("post_message") || set.has("post") || set.has("message")),
  };
}

// S2-P1-11：按房间持久化用户建房时指定的最低法定人数，供首轮/后续开轮精确复用
const preferredQuorumByRoom = new Map<string, number>();

const ROOMS_SHOW_CLOSED_STORAGE_KEY = "nerv.rooms.showClosed";
let persistedShowClosed: boolean | null = null;

/** 读取「显示已关闭会议室」开关偏好（默认开启，跨详情/列表重挂载与同标签页会话保持）。 */
export function getRoomsShowClosedPref(): boolean {
  if (persistedShowClosed !== null) return persistedShowClosed;
  try {
    const raw =
      typeof window !== "undefined"
        ? window.sessionStorage?.getItem(ROOMS_SHOW_CLOSED_STORAGE_KEY)
        : null;
    if (raw === "0") {
      persistedShowClosed = false;
      return false;
    }
    if (raw === "1") {
      persistedShowClosed = true;
      return true;
    }
  } catch {
    // 忽略受限环境 sessionStorage 不可用
  }
  persistedShowClosed = true;
  return true;
}

/** 持久化「显示已关闭会议室」开关偏好（模块级 + sessionStorage）。 */
export function setRoomsShowClosedPref(value: boolean): void {
  persistedShowClosed = value;
  try {
    if (typeof window !== "undefined") {
      window.sessionStorage?.setItem(ROOMS_SHOW_CLOSED_STORAGE_KEY, value ? "1" : "0");
    }
  } catch {
    // 忽略受限环境 sessionStorage 不可用
  }
}

/** 重置会议室列表筛选偏好（供单元测试用例间清理隔离使用）。 */
export function resetRoomsViewPreferences(): void {
  persistedShowClosed = null;
  try {
    if (typeof window !== "undefined") {
      window.sessionStorage?.removeItem(ROOMS_SHOW_CLOSED_STORAGE_KEY);
    }
  } catch {
    // 忽略受限环境 sessionStorage 不可用
  }
}

/** 会议室列表排序：进行中在前、已关闭在后（同状态按创建时间降序，无时间戳时稳定保序）。 */
export function sortRoomsForList(rooms: readonly RoomSummary[]): RoomSummary[] {
  return rooms.slice().sort((a, b) => {
    if (Boolean(a.closed) !== Boolean(b.closed)) {
      return a.closed ? 1 : -1;
    }
    const secA = a.createdAt?.seconds ?? 0n;
    const secB = b.createdAt?.seconds ?? 0n;
    if (secA !== secB) return secA > secB ? -1 : 1;
    const nanoA = a.createdAt?.nanos ?? 0;
    const nanoB = b.createdAt?.nanos ?? 0;
    if (nanoA !== nanoB) return nanoB - nanoA;
    return 0;
  });
}

export function setPreferredRoomQuorum(roomScopeRef: string, quorum: number): void {
  if (roomScopeRef && Number.isFinite(quorum) && quorum >= 1) {
    preferredQuorumByRoom.set(roomScopeRef, Math.floor(quorum));
  }
}

export function getPreferredRoomQuorum(roomScopeRef: string): number | undefined {
  return preferredQuorumByRoom.get(roomScopeRef);
}

/** 构造会议室「毕业 → 看板」下拉目标选项（基于已有 Swarm，无需用户手抄 URI）。 */
export function buildBoardGraduationOptions(ctx: AppContext): Array<{ value: string; label: string }> {
  const st = ctx.store.get();
  const auth = st.authorityId || "local";
  const seen = new Set<string>();
  const out: Array<{ value: string; label: string }> = [];

  for (const sw of st.swarms) {
    if (!sw.swarmId || seen.has(sw.swarmId)) continue;
    seen.add(sw.swarmId);
    let uri = `board://${auth}/${sw.swarmId}/1`;
    if (sw.homeStream) {
      try {
        uri = formatScopeRef(sw.homeStream);
      } catch {
        // 退回默认 home_epoch=1
      }
    }
    const displayName = resolveSwarmDisplayName(sw.swarmId, st);
    const subtitle = resolveSwarmSubtitle(sw.swarmId, st);
    out.push({
      value: uri,
      label: subtitle ? `${displayName} · ${subtitle}` : displayName,
    });
  }
  for (const sw of st.dashboard.swarms) {
    if (!sw.swarmId || seen.has(sw.swarmId)) continue;
    seen.add(sw.swarmId);
    out.push({
      value: `board://${auth}/${sw.swarmId}/1`,
      label: resolveSwarmDisplayName(sw.swarmId, st),
    });
  }
  return out;
}

/** 构造会议室「毕业 → 论坛」下拉目标选项（优先采用后端下发的 forumScopeRef，无需用户手抄 URI）。 */
export function buildForumGraduationOptions(ctx: AppContext): Array<{ value: string; label: string }> {
  const st = ctx.store.get();
  const auth = st.authorityId || "local";
  const out: Array<{ value: string; label: string }> = st.projects.map((p) => ({
    value: p.forumScopeRef?.trim() || `forum://${auth}/project.${p.projectId}/1`,
    label: `Project: ${p.name || p.projectId}`,
  }));
  out.push({
    value: `forum://${auth}/global/1`,
    label: "Global Forum（全局广场）",
  });
  return out;
}

export interface RoomsMountOptions {
  readonly targetSeq?: bigint;
  readonly targetUri?: string;
}

export interface RoomsViewHandle {
  readonly destroy: () => void;
  readonly update: () => void;
}

export function openCreateRoomDrawer(ctx: AppContext): void {
  ctx.openDrawer({
    title: "新建会议室",
    badge: "CREATE ROOM",
    render: (body) => {
      const st = ctx.store.get();
      const presetSel = el(
        "select",
        { class: "select" },
        el("option", { value: "room_blind_round" }, "盲评辩论室 (room_blind_round)"),
        el("option", { value: "room_free_floor" }, "自由发言室 (room_free_floor)"),
      ) as HTMLSelectElement;

      const roomIdInput = el("input", {
        class: "input mono",
        type: "text",
        placeholder: "rm-debate-1",
      }) as HTMLInputElement;
      const topicInput = el("input", {
        class: "input",
        type: "text",
        placeholder: "会议室议题…",
      }) as HTMLInputElement;
      const participantsInput = el("input", {
        class: "input mono",
        type: "text",
        placeholder: "参会者逗号分隔（如 codex,opencode,you）",
      }) as HTMLInputElement;
      const quorumInput = el("input", { class: "input mono", type: "number", value: "2", min: "1" }) as HTMLInputElement;
      const projectSel = el(
        "select",
        { class: "select" },
        el("option", { value: "" }, "默认 Project"),
        ...st.projects.map((p) => el("option", { value: p.projectId }, p.name || p.projectId)),
      ) as HTMLSelectElement;

      const cliLine = el("div", { class: "cli-preview" });
      const updateCli = () => {
        cliLine.textContent = cliRoomStart({
          rhythm: presetSel.value === "room_blind_round" ? "blind_round" : "free_floor",
          invite: participantsInput.value.trim() || undefined,
          topic: topicInput.value.trim() || undefined,
        });
      };
      for (const n of [presetSel, participantsInput, topicInput]) {
        n.addEventListener("input", updateCli);
        n.addEventListener("change", updateCli);
      }
      updateCli();

      const cardSlot = el("div");
      const submitBtn = el("button", { type: "submit", class: "btn btn-primary" }, "创建会议室");

      const form = el(
        "form",
        { class: "form-stack" },
        el("div", { class: "field" }, el("label", undefined, "会议室预设"), presetSel),
        el("div", { class: "field" }, el("label", undefined, "会议室 ID"), roomIdInput),
        el("div", { class: "field" }, el("label", undefined, "议题 (Topic)"), topicInput),
        el("div", { class: "field" }, el("label", undefined, "邀请参会者"), participantsInput),
        el("div", { class: "field" }, el("label", undefined, "最低法定人数 (min_quorum)"), quorumInput),
        el("div", { class: "field" }, el("label", undefined, "归属 Project"), projectSel),
        cliLine,
        submitBtn,
        cardSlot,
      );

      form.addEventListener("submit", (ev) => {
        ev.preventDefault();
        void (async () => {
          submitBtn.disabled = true;
          const scopeId = roomIdInput.value.trim() || `rm-${Date.now().toString(36)}`;
          const ids = participantsInput.value
            .split(",")
            .map((s) => s.trim())
            .filter(Boolean);
          const myId = ctx.store.get().principal?.subjectId || ctx.store.get().principal?.ownerId || "";
          if (ids.length === 0 && myId) ids.push(myId);
          const participants = ids.map((pid, idx) =>
            create(RoomParticipantSchema, {
              participantId: pid,
              role: idx === 0 ? RoomRole.MODERATOR : RoomRole.VOTER,
            }),
          );
          const isBlindPreset = (presetSel.value || "room_blind_round") === "room_blind_round";
          const parsedQuorum = Math.max(1, Number.parseInt(quorumInput.value, 10) || 2);
          const opKey = ctx.makeOpKey(`room:${scopeId}`);
          const res = await ctx.executeOp(`创建会议室 ${scopeId}`, opKey, () =>
            ctx.clients.collab.createRoom({
              opKey,
              projectId: projectSel.value,
              config: buildRoomScopeConfig({
                preset: isBlindPreset ? "room_blind_round" : "room_free_floor",
                scopeId,
                participants,
                topic: topicInput.value.trim(),
              }),
            }),
          );
          submitBtn.disabled = false;
          if (res?.pendingCardId) {
            clearChildren(cardSlot);
            cardSlot.appendChild(
              el(
                "div",
                { class: "needs-you-strip" },
                el("span", undefined, "跨 Owner 建房需要主权签字"),
                renderCardApprovalAction(ctx, {
                  cardId: res.pendingCardId,
                  label: "前往签字",
                  onDone: () => clearChildren(cardSlot),
                }),
              ),
            );
          } else if (res?.roomScopeRef) {
            // S2-P1-11：记录用户输入的 min_quorum，确保开轮时精确携带用户输入值而非硬编码 2
            if (isBlindPreset) {
              setPreferredRoomQuorum(res.roomScopeRef, parsedQuorum);
            }
            await ctx.refreshAll();
            ctx.closeDrawer();
            ctx.navigate(`/rooms/${encodeURIComponent(res.roomScopeRef)}`);
          }
        })();
      });

      body.appendChild(form);
    },
  });
}

export function mountRoomsView(
  container: HTMLElement,
  ctx: AppContext,
  selectedRoomRef?: string,
  opts: RoomsMountOptions = {},
): RoomsViewHandle {
  let rhythmFilter: "all" | "free" | "blind" = "all";
  let showClosed = getRoomsShowClosedPref();
  let activeRef = selectedRoomRef || "";
  let activeRoom: RoomSummary | undefined;
  let activeHeader: RoomStateHeader | undefined;
  let roomMessages: BoardMessage[] = [];
  let streamAbort: AbortController | null = null;
  let roomRefreshTimer = 0;
  let highlightTimer = 0;
  let pendingTargetSeq = opts.targetSeq;
  let pendingTargetUri = opts.targetUri?.trim() || undefined;
  let highlightedSeq: bigint | undefined;
  let highlightedUri = "";
  let pendingScrollToHighlight = false;
  let detailLoaded = false;
  let detailEpoch = 0;
  let lastDetailAuthSig = "";
  let lastAgentsSig = "";
  let disposed = false;

  const refCb = createRefCallbacks(ctx);
  const root = el("div", { class: "view-container" });
  const stageSlot = el("div", { class: "form-stack" });

  const computeDetailAuthSig = (): string => {
    const st = ctx.store.get();
    return [
      st.connection,
      st.authorityId,
      st.principal?.subjectId || st.principal?.ownerId || "",
      st.rooms.some((r) => r.roomScopeRef === activeRef) ? "1" : "0",
    ].join("|");
  };

  const computeAgentsSig = (): string =>
    ctx.store
      .get()
      .agents.map((a) => `${a.agentId}:${a.name}`)
      .join(",");

  const messageSeqOf = (m: BoardMessage): bigint | undefined => {
    if (m.ref?.seq && m.ref.seq > 0n) return m.ref.seq;
    return extractSeqFromRefUri(m.eventUri);
  };

  const applyDeepLinkHighlight = () => {
    if (pendingTargetSeq === undefined && !pendingTargetUri) return;
    const hit = roomMessages.find((m) => {
      if (pendingTargetUri && m.eventUri === pendingTargetUri) return true;
      if (pendingTargetSeq !== undefined && messageSeqOf(m) === pendingTargetSeq) return true;
      return false;
    });
    if (!hit) return;
    highlightedUri = hit.eventUri || "";
    highlightedSeq = messageSeqOf(hit);
    pendingTargetSeq = undefined;
    pendingTargetUri = undefined;
    pendingScrollToHighlight = true;
    window.clearTimeout(highlightTimer);
    highlightTimer = window.setTimeout(() => {
      if (disposed) return;
      highlightedUri = "";
      highlightedSeq = undefined;
      renderRoomStage();
    }, 3200);
  };

  const renderRoomStage = () => {
    clearChildren(stageSlot);
    if (!activeRef) {
      renderRoomList();
      return;
    }

    const st = ctx.store.get();
    const header = activeHeader ?? activeRoom?.state;
    const isBlind =
      header?.rhythm === RoomRhythm.BLIND_ROUND ||
      activeRoom?.config?.rhythm === RoomRhythm.BLIND_ROUND;
    const participantCount =
      activeRoom?.config?.participants.length || header?.voterCount || 0;
    const roomTopic = activeRoom?.config?.topic?.trim() || "";
    const perms = parseRoomAllowedActions(
      header?.allowedActions ?? [],
      isBlind,
      Boolean(activeRoom?.closed),
    );

    const backBtn = el("button", { type: "button", class: "btn btn-sm" }, "← 返回会议室列表");
    backBtn.addEventListener("click", () => {
      streamAbort?.abort();
      activeRef = "";
      ctx.navigate("/rooms");
    });

    // 吸顶 RoomStateHeader — 按钮完全由服务端 allowed_actions[] 驱动（对齐 commit_entry/reveal/void_round/post_message）
    const actionBar = el("div", { class: "inline-bar" });
    const runControl = (label: string, action: RoomControlAction, extra?: { targetScopeRef?: string; summaryTitle?: string; summaryBody?: string; openSpec?: boolean }) => {
      // R2-P1-01：OpKey.target_scope 严格使用不含 home_epoch 的稳定作用域
      const opKey = ctx.makeOpKey(stableScopeFromURI(activeRef));
      const nextRound = (header?.round ?? 0) + 1;
      const desiredQuorum = getPreferredRoomQuorum(activeRef) ?? (header?.minQuorum || 2);
      void ctx
        .executeOp(label, opKey, () =>
          ctx.clients.collab.controlRoom({
            opKey,
            roomScopeRef: activeRef,
            action,
            round: action === RoomControlAction.OPEN_ROUND ? nextRound : (header?.round ?? 1),
            roundSpec: extra?.openSpec
              ? buildBlindRoundOpenSpec({
                  round: nextRound,
                  participants: activeRoom?.config?.participants ?? [],
                  minQuorum: desiredQuorum,
                })
              : undefined,
            targetScopeRef: extra?.targetScopeRef ?? "",
            summaryTitle: extra?.summaryTitle ?? "",
            summaryBody: extra?.summaryBody ?? "",
          }),
        )
        .then(() => void loadRoomDetail());
    };

    if (perms.openRound) {
      const b = el("button", { type: "button", class: "btn btn-primary btn-sm", "data-room-action": "open_round" }, "开启下一盲评轮");
      b.addEventListener("click", () => runControl("开启盲评轮", RoomControlAction.OPEN_ROUND, { openSpec: true }));
      actionBar.appendChild(b);
    }
    if (perms.reveal) {
      const b = el("button", { type: "button", class: "btn btn-signal btn-sm", "data-room-action": "reveal" }, "提前揭晓 (Reveal)");
      b.addEventListener("click", () => runControl("提前揭晓盲评轮", RoomControlAction.REVEAL_ROUND));
      actionBar.appendChild(b);
    }
    if (perms.voidRound) {
      const b = el("button", { type: "button", class: "btn btn-danger btn-sm", "data-room-action": "void_round" }, "作废本轮 (VOID)");
      b.addEventListener("click", () => runControl("作废本轮", RoomControlAction.VOID_ROUND));
      actionBar.appendChild(b);
    }
    if (perms.promoteToBoard) {
      const b = el("button", { type: "button", class: "btn btn-sm", "data-room-action": "promote_to_board" }, "毕业 → 看板");
      b.addEventListener("click", () => {
        void (async () => {
          const options = buildBoardGraduationOptions(ctx);
          if (options.length === 0) {
            ctx.pushToast({ title: "暂无可毕业的目标 Swarm，请先新建 Swarm", tone: "warn" });
            return;
          }
          const vals = await openFormModal({
            title: "会议室毕业 → 蜂群看板",
            badge: "PROMOTE TO BOARD",
            description: "选择目标 Swarm 后将自动把本会议室结论沉淀至其看板。",
            confirmLabel: "毕业至看板",
            tone: "primary",
            fields: [
              {
                name: "targetScopeRef",
                label: "目标 Swarm 看板",
                type: "select",
                value: options[0].value,
                options,
                required: true,
              },
              {
                name: "title",
                label: "毕业结论标题",
                value: activeRoom?.config?.topic || "会议室毕业结论",
                required: true,
              },
              {
                name: "body",
                label: "毕业摘要（可选）",
                type: "textarea",
                value: activeRoom?.config?.topic || "",
              },
            ],
          });
          if (!vals) return;
          const title = vals.title.trim() || "会议室毕业结论";
          runControl("毕业至看板", RoomControlAction.PROMOTE_TO_BOARD, {
            targetScopeRef: vals.targetScopeRef.trim(),
            summaryTitle: title,
            summaryBody: vals.body.trim() || title,
          });
        })();
      });
      actionBar.appendChild(b);
    }
    if (perms.promoteToForum) {
      const b = el("button", { type: "button", class: "btn btn-sm", "data-room-action": "promote_to_forum" }, "毕业 → 论坛");
      b.addEventListener("click", () => {
        void (async () => {
          const options = buildForumGraduationOptions(ctx);
          const vals = await openFormModal({
            title: "会议室毕业 → 论坛沉淀",
            badge: "PROMOTE TO FORUM",
            description: "选择目标 Project 论坛或全局广场，自动沉淀带来源追溯的毕业帖。",
            confirmLabel: "毕业至论坛",
            tone: "primary",
            fields: [
              {
                name: "targetScopeRef",
                label: "目标论坛",
                type: "select",
                value: options[0]?.value ?? "",
                options,
                required: true,
              },
              {
                name: "title",
                label: "毕业帖标题",
                value: activeRoom?.config?.topic || "盲评毕业结论",
                required: true,
              },
              {
                name: "body",
                label: "毕业摘要（可选）",
                type: "textarea",
                value: activeRoom?.config?.topic || "",
              },
            ],
          });
          if (!vals) return;
          const title = vals.title.trim() || "盲评毕业结论";
          runControl("毕业至论坛", RoomControlAction.PROMOTE_TO_FORUM, {
            targetScopeRef: vals.targetScopeRef.trim(),
            summaryTitle: title,
            summaryBody: vals.body.trim() || title,
          });
        })();
      });
      actionBar.appendChild(b);
    }
    if (perms.close) {
      const b = el("button", { type: "button", class: "btn btn-ghost btn-sm", "data-room-action": "close" }, "关闭会议室");
      b.addEventListener("click", () => runControl("关闭会议室", RoomControlAction.CLOSE));
      actionBar.appendChild(b);
    }

    const statusBadge = activeRoom?.redacted
      ? renderStatusCode({ code: "ISOLATED", label: "跨 Owner 裁剪只读", tone: "isolated", needsHuman: false })
      : isBlind
        ? renderStatusCode(
            activeRoom?.closed
              ? BLIND_PHASE_SEMANTICS[BlindRoundPhase.CLOSED]
              : BLIND_PHASE_SEMANTICS[header?.phase ?? BlindRoundPhase.OPEN],
          )
        : renderStatusCode({
            code: activeRoom?.closed ? "已关闭" : "自由讨论",
            label: activeRoom?.closed ? "会议室已关闭" : "自由讨论进行中",
            tone: activeRoom?.closed ? "idle" : "ok",
            needsHuman: false,
          });

    const headerMetaItems = isBlind
      ? [
          el("span", undefined, `模式: 盲评 (${ROOM_RHYTHM_CODES[RoomRhythm.BLIND_ROUND]})`),
          roomTopic ? el("span", undefined, `议题: ${roomTopic}`) : null,
          el("span", undefined, `轮次: R${header?.round ?? 0}`),
          el("span", undefined, `已承诺: ${header?.committedCount ?? 0}/${header?.voterCount || participantCount}`),
          el("span", undefined, `法定人数: ≥${header?.minQuorum || "—"}`),
          el("span", undefined, `截止: ${formatRelativeTime(header?.deadline)}`),
          el("span", undefined, `我的角色: ${RoomRole[header?.myRole ?? RoomRole.UNSPECIFIED]}`),
        ]
      : [
          el("span", undefined, `模式: 自由讨论 (${ROOM_RHYTHM_CODES[RoomRhythm.FREE_FLOOR]})`),
          el("span", undefined, `议题: ${roomTopic || "未设置"}`),
          el("span", undefined, `参会成员: ${participantCount} 人`),
          el("span", undefined, `消息数: ${roomMessages.length} 条`),
          header?.myRole
            ? el("span", undefined, `我的角色: ${RoomRole[header.myRole]}`)
            : null,
        ];

    const headerPanel = el(
      "div",
      { class: "panel panel-body form-stack", "data-room-rhythm": isBlind ? "blind" : "free" },
      el(
        "div",
        { class: "inline-bar row-between" },
        el(
          "div",
          { class: "inline-bar" },
          backBtn,
          el("strong", { class: "mono" }, activeRoom?.config?.scopeId || activeRef),
          statusBadge,
        ),
        activeRoom?.redacted ? null : actionBar,
      ),
      el("div", { class: "inline-bar mono fg2" }, ...headerMetaItems),
    );

    // 盲评 COMMITTING 阶段：等宽 32px 匿名席位条（仅标注自己，其余严格匿名等高，零内容/长度泄露）
    const isRevealed = isBlind && header?.phase === BlindRoundPhase.REVEALED;
    const timeline = el("div", { class: isRevealed ? "form-stack blind-reveal-list" : "form-stack" });
    let highlightedRow: HTMLElement | null = null;
    if (isBlind && header?.phase === BlindRoundPhase.COMMITTING) {
      const totalVoters = Math.max(
        1,
        header.voterCount || activeRoom?.config?.participants.length || header.committedCount || 1,
      );
      const committed = Math.min(totalVoters, header.committedCount);
      const hasMyCommit = Boolean(header.myCommitRef);
      const otherCommitted = Math.max(0, committed - (hasMyCommit ? 1 : 0));
      const seatBars = el("div", { class: "blind-seats", "data-blind-masked": "true" });

      // 自己的席位（明确标出，不泄露任何他人身份）
      seatBars.appendChild(
        el(
          "div",
          { class: "blind-seat" },
          el("span", undefined, "你的席位"),
          el("span", undefined, hasMyCommit ? "已承诺（首交即定）" : "待提交"),
        ),
      );
      // 其余席位全部等宽匿名（先已承诺后等待中，零顺序/长度侧信道）
      for (let i = 1; i < totalVoters; i++) {
        const isDoneSeat = i <= otherCommitted;
        seatBars.appendChild(
          el(
            "div",
            { class: "blind-seat" },
            el("span", undefined, `匿名席位 #${i}`),
            el("span", undefined, isDoneSeat ? "已承诺 · 托管密封" : "等待提交"),
          ),
        );
      }

      timeline.append(
        el(
          "div",
          { class: "mono muted text-11" },
          `盲评密封中（${committed}/${totalVoters} 已承诺）：所有他人立场正文与字节长度在原子齐揭前严格不可见。`,
        ),
        seatBars,
      );
    } else if (roomMessages.length === 0) {
      timeline.appendChild(renderEmptyState(isBlind ? "暂无已揭晓消息。" : "暂无讨论消息。"));
    } else {
      for (const m of roomMessages) {
        const seq = messageSeqOf(m);
        const authorName = resolveAgentDisplayName(m.from || "", st.agents);
        const isHighlighted = Boolean(
          (highlightedUri && m.eventUri && m.eventUri === highlightedUri) ||
            (highlightedSeq !== undefined && seq !== undefined && seq === highlightedSeq),
        );
        const row = el(
          "div",
          {
            class: isHighlighted ? "msg-row msg-row-highlight" : "msg-row",
            "data-msg-seq": seq?.toString(),
            "data-msg-uri": m.eventUri || undefined,
          },
          el("div", { class: "msg-spine" }),
          el("div", { class: "msg-avatar" }, authorName.replace(/^@/, "").slice(0, 1).toUpperCase()),
          el(
            "div",
            { class: "msg-content" },
            el(
              "div",
              { class: "msg-meta" },
              seq !== undefined
                ? el("span", { class: "room-seq-badge mono", "data-room-msg-seq": seq.toString() }, `#${seq.toString()}`)
                : null,
              el("strong", { class: "mono", title: m.from || undefined }, authorName),
            ),
            renderMarkdown(m.body, refCb),
            m.refUris.length > 0
              ? el("div", { class: "inline-bar mt-6" }, ...m.refUris.map((u) => renderRefChip(u, refCb)))
              : null,
          ),
          el("div", { class: "msg-side" }, el("span", undefined, formatClockTime(m.createdAt))),
        );
        if (isHighlighted) highlightedRow = row;
        timeline.appendChild(row);
      }
    }

    // 参会者侧栏（优先展示可读 Agent 名称，悬停可查原始 participantId）
    const participantsPanel = el(
      "div",
      { class: "panel" },
      el("div", { class: "panel-head" }, el("span", { class: "caps" }, `PARTICIPANTS · ${participantCount}`)),
      el(
        "div",
        { class: "panel-body form-stack" },
        ...(activeRoom?.config?.participants ?? []).map((p) => {
          const pName = resolveAgentDisplayName(p.participantId, st.agents);
          return el(
            "div",
            { class: "inline-bar row-between" },
            el("span", { class: "mono", title: p.participantId }, pName),
            el("span", { class: "caps" }, RoomRole[p.role] ?? "VOTER"),
          );
        }),
      ),
    );

    // 发言 / 盲交提交框（严格服从服务端 allowed_actions[]：commit_entry / post_message）
    const submitBox = el("div", { class: "panel panel-body form-stack" });

    if (activeRoom?.redacted) {
      submitBox.appendChild(el("div", { class: "mono muted" }, "跨 Owner 裁剪只读视图，不渲染发言入口。"));
    } else if (isBlind && header?.myCommitRef) {
      submitBox.appendChild(
        el("div", { class: "mono fg2" }, `✓ 本轮已提交盲评承诺（首交即定）：${header.myCommitRef}`),
      );
    } else if (perms.commitEntry || perms.postMessage) {
      const ta = el("textarea", {
        class: "textarea",
        "data-room-composer": isBlind ? "commit_entry" : "post_message",
        placeholder: isBlind ? "输入盲评立场正文（首交即定，提交后不可修改）…" : "输入发言内容…",
      }) as HTMLTextAreaElement;
      const btn = el(
        "button",
        { type: "button", class: isBlind ? "btn btn-signal" : "btn btn-primary" },
        isBlind ? "承诺提交（首交即定）" : "发送发言",
      );
      btn.addEventListener("click", () => {
        void (async () => {
          const text = ta.value.trim();
          if (!text) return;
          if (isBlind) {
            const ok = await openConfirmModal({
              title: "提交盲评承诺",
              badge: "BLIND COMMIT",
              message: "盲评严格遵循首交即定原则，提交后在本轮结束前不可修改或撤回，确认提交？",
              confirmLabel: "确认提交",
              tone: "signal",
            });
            if (!ok) return;
          }
          // R2-P1-01：OpKey.target_scope 严格使用不含 home_epoch 的稳定作用域
          const opKey = ctx.makeOpKey(stableScopeFromURI(activeRef));
          void ctx
            .executeOp(isBlind ? "提交盲评承诺" : "发送会议室发言", opKey, () =>
              ctx.clients.collab.postMessage({
                opKey,
                scopeRef: activeRef,
                intent: isBlind ? IntentKind.ROUND_ENTRY : IntentKind.MESSAGE,
                round: isBlind ? (header?.round || 1) : 0,
                body: text,
              }),
            )
            .then(() => {
              ta.value = "";
              void loadRoomDetail();
            });
        })();
      });
      submitBox.append(
        ta,
        el(
          "div",
          { class: "inline-bar row-between" },
          isBlind ? el("span", { class: "muted" }, "⚠ 首交即定，提交后不可修改") : el("span"),
          btn,
        ),
      );
    }

    stageSlot.append(
      headerPanel,
      el("div", { class: "two-col-grid" }, el("div", { class: "panel panel-body" }, timeline), participantsPanel),
      submitBox,
    );
    if (pendingScrollToHighlight && highlightedRow) {
      pendingScrollToHighlight = false;
      if (typeof highlightedRow.scrollIntoView === "function") {
        highlightedRow.scrollIntoView({ block: "center" });
      }
    }
  };

  const matchesRhythm = (r: RoomSummary): boolean => {
    const rhythm = r.state?.rhythm || r.config?.rhythm;
    if (rhythmFilter === "free") return rhythm === RoomRhythm.FREE_FLOOR;
    if (rhythmFilter === "blind") return rhythm === RoomRhythm.BLIND_ROUND;
    return true;
  };

  const closedCheckbox = el("input", {
    type: "checkbox",
    checked: showClosed,
    "data-room-toggle": "show-closed",
  }) as HTMLInputElement;
  closedCheckbox.checked = showClosed;
  const closedToggleText = el("span");
  const closedToggle = el(
    "label",
    { class: "room-filter-toggle" },
    closedCheckbox,
    closedToggleText,
  );

  const syncClosedToggle = () => {
    const closedCount = ctx.store
      .get()
      .rooms.filter((r) => matchesRhythm(r) && Boolean(r.closed)).length;
    closedCheckbox.checked = showClosed;
    closedToggleText.textContent = `显示已关闭 (${closedCount})`;
  };

  const setShowClosed = (next: boolean) => {
    showClosed = next;
    setRoomsShowClosedPref(next);
    syncClosedToggle();
  };

  const renderRoomList = () => {
    clearChildren(stageSlot);
    syncClosedToggle();
    const st = ctx.store.get();
    const rhythmMatched = st.rooms.filter(matchesRhythm);
    const hiddenClosedCount = showClosed
      ? 0
      : rhythmMatched.filter((r) => Boolean(r.closed)).length;
    const filtered = sortRoomsForList(
      showClosed ? rhythmMatched : rhythmMatched.filter((r) => !r.closed),
    );

    if (filtered.length === 0) {
      if (!showClosed && hiddenClosedCount > 0) {
        const showClosedBtn = el(
          "button",
          {
            type: "button",
            class: "btn btn-primary",
            "data-room-action": "show-closed",
          },
          "显示已关闭会议室",
        );
        showClosedBtn.addEventListener("click", () => {
          setShowClosed(true);
          renderRoomList();
        });
        const createBtn = el("button", { type: "button", class: "btn" }, "新建会议室");
        createBtn.addEventListener("click", () => openCreateRoomDrawer(ctx));
        stageSlot.appendChild(
          el(
            "div",
            { class: "empty-state", "data-room-empty": "closed-hidden" },
            el("div", undefined, `当前无进行中会议室（另有 ${hiddenClosedCount} 个已关闭会议室）`),
            el("div", { class: "inline-bar" }, showClosedBtn, createBtn),
          ),
        );
        return;
      }
      stageSlot.appendChild(
        renderEmptyState("暂无符合条件的会议室。", "新建会议室", () => openCreateRoomDrawer(ctx)),
      );
      return;
    }

    const tbody = el("tbody");
    for (const r of filtered) {
      const h = r.state;
      const isBlind =
        h?.rhythm === RoomRhythm.BLIND_ROUND || r.config?.rhythm === RoomRhythm.BLIND_ROUND;
      const participantCount = r.config?.participants.length || h?.voterCount || 0;
      const topic = r.config?.topic?.trim() || "";
      const needsMyCommit =
        !r.closed &&
        isBlind &&
        h?.phase === BlindRoundPhase.COMMITTING &&
        !h.myCommitRef;
      const statusCell = r.redacted
        ? renderStatusCode({ code: "ISOLATED", label: "跨 Owner 裁剪只读", tone: "isolated", needsHuman: false })
        : isBlind
          ? renderStatusCode(
              r.closed
                ? BLIND_PHASE_SEMANTICS[BlindRoundPhase.CLOSED]
                : BLIND_PHASE_SEMANTICS[h?.phase ?? BlindRoundPhase.OPEN],
            )
          : renderStatusCode({
              code: r.closed ? "已关闭" : "进行中",
              label: r.closed ? "会议室已关闭" : "自由讨论进行中",
              tone: r.closed ? "idle" : "ok",
              needsHuman: false,
            });
      const detailSummary = isBlind
        ? `承诺 ${h?.committedCount ?? 0}/${h?.voterCount || participantCount} · 法定 ≥${h?.minQuorum || "—"}${h?.deadline ? ` · 截止 ${formatRelativeTime(h.deadline)}` : ""}`
        : r.closed
          ? "自由发言 · 已关闭"
          : "自由发言";
      const row = el(
        "tr",
        {
          class: r.redacted ? "row-isolated cursor-pointer" : "cursor-pointer",
          "data-room-row": r.roomScopeRef,
          "data-room-rhythm": isBlind ? "blind" : "free",
          "data-room-closed": r.closed ? "true" : "false",
        },
        el("td", { class: "mono" }, isBlind ? `盲评 · R${h?.round ?? 0}` : "自由讨论"),
        el(
          "td",
          undefined,
          el("div", { class: "mono fw-500" }, r.config?.scopeId || r.roomScopeRef),
          topic ? el("div", { class: "muted text-12 mt-2" }, topic) : null,
        ),
        el("td", undefined, statusCell),
        el("td", { class: "mono fg2" }, `${participantCount} 人`),
        el("td", { class: "mono fg2" }, detailSummary),
        el(
          "td",
          undefined,
          needsMyCommit
            ? renderStatusCode({ code: "◔ 你未提交", label: "等待你的盲评提交", tone: "signal", needsHuman: true })
            : el("span", { class: "muted" }, r.closed ? "已关闭" : "—"),
        ),
      );
      row.addEventListener("click", () => {
        activeRef = r.roomScopeRef;
        ctx.navigate(`/rooms/${encodeURIComponent(r.roomScopeRef)}`);
      });
      tbody.appendChild(row);
    }

    stageSlot.appendChild(
      el(
        "section",
        { class: "panel" },
        el(
          "table",
          { class: "data-table" },
          el(
            "thead",
            undefined,
            el(
              "tr",
              undefined,
              el("th", undefined, "模式"),
              el("th", undefined, "会议室 / 议题"),
              el("th", undefined, "状态"),
              el("th", undefined, "参会成员"),
              el("th", undefined, "进度 / 说明"),
              el("th", undefined, "我的状态"),
            ),
          ),
          tbody,
        ),
      ),
    );
  };

  // P0 修复：以 GetRoom 个人视角 state 为唯一权威（包含 my_role / allowed_actions / my_commit_ref / min_quorum / voter_count），
  // 严禁用广播安全的 ReadMessages.roomState 或 TailScope roomState 帧覆盖个人字段。
  const refreshRoomHeader = async () => {
    if (!activeRef || disposed) return;
    const roomRes = await ctx.clients.collab.getRoom({ roomScopeRef: activeRef }).catch(() => undefined);
    if (disposed || !roomRes?.room) return;
    activeRoom = roomRes.room;
    if (roomRes.room.state) activeHeader = roomRes.room.state;
    renderRoomStage();
  };

  const scheduleRoomHeaderRefresh = () => {
    window.clearTimeout(roomRefreshTimer);
    roomRefreshTimer = window.setTimeout(() => void refreshRoomHeader(), 120);
  };

  const loadRoomDetail = async () => {
    if (!activeRef) {
      renderRoomList();
      return;
    }
    const myEpoch = ++detailEpoch;
    lastDetailAuthSig = computeDetailAuthSig();
    lastAgentsSig = computeAgentsSig();

    const [roomRes, msgRes] = await Promise.all([
      ctx.clients.collab.getRoom({ roomScopeRef: activeRef }).catch(() => undefined),
      ctx.clients.collab.readMessages({ scopeRef: activeRef, limit: 100 }).catch(() => undefined),
    ]);
    if (disposed || myEpoch !== detailEpoch) return;
    if (roomRes?.room) activeRoom = roomRes.room;
    activeHeader = roomRes?.room?.state ?? msgRes?.roomState ?? activeHeader;
    if (msgRes?.messages) roomMessages = msgRes.messages;
    if (roomRes?.room || msgRes?.messages) {
      detailLoaded = true;
      lastDetailAuthSig = computeDetailAuthSig();
    }
    applyDeepLinkHighlight();
    renderRoomStage();

    streamAbort?.abort();
    const ac = new AbortController();
    streamAbort = ac;
    void (async () => {
      try {
        for await (const frame of ctx.clients.stream.tailScope(
          { scopeRef: activeRef, maxBufferItems: 100 },
          { signal: ac.signal },
        )) {
          if (disposed || ac.signal.aborted || myEpoch !== detailEpoch) break;
          if (frame.frame.case === "roomState") {
            // 广播帧剥离了个人视角字段，收到后重拉 GetRoom 保持主持人按钮与 my_commit_ref 精确
            scheduleRoomHeaderRefresh();
          } else if (frame.frame.case === "message") {
            roomMessages = [...roomMessages, frame.frame.value];
            applyDeepLinkHighlight();
            renderRoomStage();
          }
        }
      } catch {
        // ignore
      }
    })();
  };

  const tabs = el("div", { class: "tabs" });
  const renderFilterTabs = () => {
    clearChildren(tabs);
    for (const [k, label] of [
      ["all", "全部"],
      ["free", "自由讨论"],
      ["blind", "盲评"],
    ] as const) {
      const b = el(
        "button",
        {
          type: "button",
          class: rhythmFilter === k ? "tab-btn active" : "tab-btn",
          "data-room-filter": k,
        },
        label,
      );
      b.addEventListener("click", () => {
        rhythmFilter = k;
        renderFilterTabs();
        syncClosedToggle();
        if (!activeRef) {
          renderRoomList();
        }
      });
      tabs.appendChild(b);
    }
  };

  closedCheckbox.addEventListener("change", () => {
    setShowClosed(closedCheckbox.checked);
    if (!activeRef) {
      renderRoomList();
    }
  });

  const newBtn = el("button", { type: "button", class: "btn btn-primary" }, icon("plus", 14), "新建会议室");
  newBtn.addEventListener("click", () => openCreateRoomDrawer(ctx));

  root.append(
    el(
      "div",
      { class: "view-header" },
      el("h1", { class: "view-title" }, "会议室与盲评辩论"),
      el("div", { class: "inline-bar" }, tabs, closedToggle, newBtn),
    ),
    stageSlot,
  );
  renderFilterTabs();
  syncClosedToggle();
  clearChildren(container);
  container.appendChild(root);

  const refreshRoomList = async () => {
    if (disposed || !ctx.clients?.collab?.listRooms) return;
    const res = await ctx.clients.collab
      .listRooms({ includeClosed: true, pageSize: 100 })
      .catch(() => undefined);
    if (disposed || !res?.rooms) return;
    ctx.store.update((prev) => ({ ...prev, rooms: res.rooms }));
  };

  if (activeRef) {
    void loadRoomDetail();
  } else {
    renderRoomList();
    // 已建立会话后进入会议室列表立即拉取最新 ListRooms，确保 Agent 经 MCP room_ctl 新建的会议室即时可见
    const st0 = ctx.store.get();
    if (st0.authorityId || st0.connection === "live") {
      void refreshRoomList();
    }
  }

  return {
    update: () => {
      if (disposed) return;
      if (!activeRef) {
        renderRoomList();
        return;
      }
      syncClosedToggle();
      // 冷启动直达 /rooms/<scopeRef> 登录前挂空时，认证/快照就绪后自动重拉详情与订阅（通过 detailEpoch 抢占旧挂起请求）
      const nextAuthSig = computeDetailAuthSig();
      if (!detailLoaded && nextAuthSig !== lastDetailAuthSig) {
        void loadRoomDetail();
        return;
      }
      // Agent 名单到达后刷新消息行与参会者可读名称
      const nextAgentsSig = computeAgentsSig();
      if (nextAgentsSig !== lastAgentsSig) {
        lastAgentsSig = nextAgentsSig;
        renderRoomStage();
      }
    },
    destroy: () => {
      disposed = true;
      window.clearTimeout(roomRefreshTimer);
      window.clearTimeout(highlightTimer);
      streamAbort?.abort();
    },
  };
}
