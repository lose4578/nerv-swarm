import assert from "node:assert/strict";
import test from "node:test";
import { create } from "@bufbuild/protobuf";
import { TimestampSchema } from "@bufbuild/protobuf/wkt";
import {
  AgentExplanationSchema,
  BlindRoundPhase,
  BlockedKind,
  CardState,
  computeActionDigest,
  EventRefSchema,
  GetMeshOverviewResponseSchema,
  InboxItemSchema,
  ListInboxResponseSchema,
  MeshSummaryEventSchema,
  MissedEventsSchema,
  PendingConfirmationCardSchema,
  PresenceTier,
  ProjectSchema,
  QuiesceState,
  RenderedParamLineSchema,
  RoomRhythm,
  RoomStateHeaderSchema,
  RuntimeState,
  ScopeKind,
  SovereignActionClass,
  StopPhase,
  StreamKeySchema,
  SwarmBriefSchema,
  SwarmSchema,
  SwarmSummarySchema,
} from "@nerv/sdk-ts";
import {
  applyConsoleStopSignal,
  applyInboxList,
  applyInboxUpdate,
  applyMarkSeen,
  applyMeshOverview,
  applyMissedEvents,
  applySummaryEvent,
  buildAgentHealthView,
  buildRoomViewModel,
  buildSessionOnlyPresenceProof,
  buildTcbCardView,
  canOfferSessionOnly,
  clearConsoleStop,
  createInitialConsoleState,
  createInitialDashboardState,
  detectLocalTrustOnly,
  findActiveStopForSwarm,
  formatBlockedKindLabel,
  formatStopPhase,
  isCrossOwnerSovereignAction,
  isStopStateControlBadge,
  isStopStateSyncCompleteBadge,
  parseStopStateSummaryBadge,
  parseStopStateSyncCompleteSeq,
  replaceActiveStops,
  requestWebAuthnPresenceProof,
  resolveProjectNameForSwarm,
  resolveSwarmDisplayName,
  resolveSwarmStopLock,
  resolveSwarmSubtitle,
  sortInboxItems,
  verifyCardActionDigest,
} from "../src/index";

const encoder = new TextEncoder();

async function makeCard(overrides: Partial<{
  sovereignClass: SovereignActionClass;
  requiredPresence: PresenceTier;
  localTrustOnly: boolean;
  requiredSigners: string[];
}> = {}) {
  const nonce = encoder.encode("nonce-1");
  const typedParams = encoder.encode("node=gpu1");
  const expiresSeconds = 1700000000n;
  const digest = await computeActionDigest(
    "approve_node",
    typedParams,
    1n,
    2n,
    nonce,
    expiresSeconds * 1_000_000_000n,
  );
  return create(PendingConfirmationCardSchema, {
    cardId: "card-001",
    cardRev: 1n,
    kind: BlockedKind.SOVEREIGN_SIGNOFF,
    sovereignClass: overrides.sovereignClass ?? SovereignActionClass.APPROVE_NODE,
    ownerId: "owner-alice",
    authorityId: "hub-alice",
    authorityName: "Alice Hub",
    shortCode: "ABCD-1234",
    actionType: "approve_node",
    actionDigest: digest,
    resourceRev: 1n,
    policyRev: 2n,
    pairingEpoch: 1n,
    nonce,
    requiredPresence: overrides.requiredPresence ?? PresenceTier.VERIFIED,
    localTrustOnly: overrides.localTrustOnly ?? false,
    renderedParams: [
      create(RenderedParamLineSchema, {
        label: "节点 ID",
        oldValue: "PENDING",
        newValue: "gpu1 (ACTIVE)",
        critical: true,
      }),
    ],
    operatorSummaryUnsigned: "Operator 建议批准该节点（未签名）",
    requiredSigners: overrides.requiredSigners ?? ["owner-alice"],
    expiresAt: create(TimestampSchema, { seconds: expiresSeconds, nanos: 0 }),
  });
}

test("TCB 安全红线：LOCAL_TRUST_ONLY 检测、跨 Owner 禁 SESSION_ONLY 与 action_digest 校验", async () => {
  assert.equal(detectLocalTrustOnly("http://localhost:8080", false), true);
  assert.equal(detectLocalTrustOnly("https://localhost:8443", false), true);
  assert.equal(detectLocalTrustOnly("https://127.0.0.1:8443", false), true);
  assert.equal(detectLocalTrustOnly("http://hub.example.ts.net", false), true);
  assert.equal(detectLocalTrustOnly("https://hub.example.ts.net", false), false);
  assert.equal(detectLocalTrustOnly("https://hub.example.ts.net", true), true);

  // 跨 Owner 动作即使后端误标 SESSION_ONLY 也绝对禁止提供降级按钮
  const crossOwnerCard = await makeCard({
    sovereignClass: SovereignActionClass.ACCEPT_FEDERATION,
    requiredPresence: PresenceTier.SESSION_ONLY,
    requiredSigners: ["owner-alice", "owner-bob"],
  });
  assert.equal(isCrossOwnerSovereignAction(crossOwnerCard), true);
  assert.equal(canOfferSessionOnly(crossOwnerCard), false);
  assert.throws(() => buildSessionOnlyPresenceProof(crossOwnerCard, "sess-1"));

  const crossView = buildTcbCardView(crossOwnerCard, "https://hub.example.ts.net");
  assert.equal(crossView.crossOwner, true);
  assert.equal(crossView.allowSessionOnly, false);
  assert.equal(crossView.localTrustOnly, false);
  assert.ok(crossView.deviceBoundCommand.startsWith("nervctl device sign"));
  assert.ok(!crossView.deviceBoundCommand.includes("http"));

  // 同 Owner 显式 SESSION_ONLY 在 localhost 下标 LOCAL_TRUST_ONLY
  const localCard = await makeCard({
    sovereignClass: SovereignActionClass.APPROVE_NODE,
    requiredPresence: PresenceTier.SESSION_ONLY,
    localTrustOnly: true,
  });
  assert.equal(canOfferSessionOnly(localCard), true);
  const localView = buildTcbCardView(localCard, "http://127.0.0.1:8080");
  assert.equal(localView.localTrustOnly, true);
  assert.equal(localView.allowSessionOnly, true);
  const sessProof = buildSessionOnlyPresenceProof(localCard, "sess-local-1");
  assert.equal(sessProof.tier, PresenceTier.SESSION_ONLY);

  // action_digest 客户端重算校验
  assert.equal(await verifyCardActionDigest(localCard, encoder.encode("node=gpu1")), true);
  assert.equal(await verifyCardActionDigest(localCard, encoder.encode("node=evil")), false);
});

test("WebAuthn VERIFIED 适配：强制公信 HTTPS 源、48 字节挑战与 userVerification=required", async () => {
  const card = await makeCard({ requiredPresence: PresenceTier.VERIFIED });

  // 非公信源直接报错拒绝
  await assert.rejects(() =>
    requestWebAuthnPresenceProof({
      card,
      origin: "http://localhost:8080",
    }),
  );

  // 注入模拟 navigator.credentials.get 验证 48B 原始挑战（action_digest || nonce）与 UV=required
  const nonce16 = new Uint8Array(16).fill(0x22);
  const card48 = create(PendingConfirmationCardSchema, {
    ...card,
    nonce: nonce16,
  });
  let capturedUv = "";
  let capturedRpId = "";
  let capturedChallenge: Uint8Array | undefined;
  const mockCredentials = {
    async get(options?: CredentialRequestOptions): Promise<Credential | null> {
      capturedUv = options?.publicKey?.userVerification ?? "";
      capturedRpId = options?.publicKey?.rpId ?? "";
      if (options?.publicKey?.challenge) {
        capturedChallenge = new Uint8Array(options.publicKey.challenge as ArrayBuffer);
      }
      return {
        id: "cred-1",
        type: "public-key",
        response: {
          clientDataJSON: encoder.encode('{"type":"webauthn.get"}').buffer,
          authenticatorData: new Uint8Array([1, 2, 3, 4]).buffer,
          signature: new Uint8Array([9, 8, 7]).buffer,
        },
      } as unknown as Credential;
    },
  };

  const proof = await requestWebAuthnPresenceProof({
    card: card48,
    origin: "https://hub.example.ts.net",
    credentials: mockCredentials,
  });
  assert.equal(capturedUv, "required");
  assert.equal(capturedRpId, "hub.example.ts.net");
  assert.ok(capturedChallenge, "必须传入 WebAuthn challenge");
  assert.equal(capturedChallenge.length, 48, "标准 16B nonce 下 WebAuthn 挑战必须为 48 字节 (32B digest || 16B nonce)");
  assert.deepEqual(capturedChallenge.slice(0, 32), card48.actionDigest);
  assert.deepEqual(capturedChallenge.slice(32), nonce16);
  assert.equal(proof.tier, PresenceTier.VERIFIED);
  assert.equal(proof.webauthnOrigin, "https://hub.example.ts.net");
  assert.equal(proof.webauthnSignature.length, 3);
});

test("L1 看板、stop_state 控制信号零污染、MissedEvents 重同步、Room 与 Agent 健康模型", () => {
  let state = createInitialDashboardState();
  const sk = create(StreamKeySchema, {
    authorityId: "hub-a",
    scopeKind: ScopeKind.SWARM,
    scopeId: "sw-1",
    homeEpoch: 1n,
  });

  state = applyMeshOverview(
    state,
    create(GetMeshOverviewResponseSchema, {
      swarms: [
        create(SwarmSummarySchema, {
          swarmId: "sw-1",
          projectId: "proj-1",
          statusBadge: "working",
          workingAgents: 2,
          unreadInboxCount: 1,
          pendingSovereignCards: 1,
        }),
      ],
      pendingCardsTotal: 1,
      localTrustOnly: true,
      appliedThrough: [create(EventRefSchema, { streamKey: sk, seq: 10n })],
    }),
  );
  assert.equal(state.localTrustOnly, true);
  assert.equal(state.scopeBarriers["board://hub-a/sw-1/1"]?.seq, 10n);

  // stop_state:* 与 stop_state:SYNC_COMPLETE 均严禁污染 Swarm 卡片徽标与计数
  state = applySummaryEvent(
    state,
    create(MeshSummaryEventSchema, {
      swarmId: "sw-1",
      statusBadge: "stop_state:STOPPED:node:worker-a:2",
      inboxCounts: { sovereign_signoff: 99 },
    }),
  );
  state = applySummaryEvent(
    state,
    create(MeshSummaryEventSchema, {
      swarmId: "sw-1",
      statusBadge: "stop_state:SYNC_COMPLETE:global:7",
      inboxCounts: { sovereign_signoff: 88 },
    }),
  );
  assert.equal(state.swarms[0]?.statusBadge, "working");
  assert.equal(state.swarms[0]?.pendingSovereignCards, 1);

  assert.deepEqual(parseStopStateSummaryBadge("stop_state:STOPPED:node:worker-a:2"), {
    phase: StopPhase.STOPPED,
    scopeKind: "node",
    targetId: "worker-a",
    stopEpoch: 2n,
    rawScopeKey: "node:worker-a",
  });
  assert.deepEqual(parseStopStateSummaryBadge("stop_state:PARTIAL:node:worker-a:2"), {
    phase: StopPhase.PARTIAL,
    scopeKind: "node",
    targetId: "worker-a",
    stopEpoch: 2n,
    rawScopeKey: "node:worker-a",
  });
  assert.deepEqual(parseStopStateSummaryBadge("stop_state:RUNNING:swarm:sw-1:1"), {
    phase: StopPhase.RUNNING,
    scopeKind: "swarm",
    targetId: "sw-1",
    stopEpoch: 1n,
    rawScopeKey: "swarm:sw-1",
  });
  assert.deepEqual(parseStopStateSummaryBadge("stop_state:STOP_REQUESTED:global:3"), {
    phase: StopPhase.STOP_REQUESTED,
    scopeKind: "global",
    targetId: "",
    stopEpoch: 3n,
    rawScopeKey: "global",
  });
  assert.equal(parseStopStateSummaryBadge("working"), null);
  assert.equal(isStopStateSyncCompleteBadge("stop_state:SYNC_COMPLETE:global:42"), true);
  assert.equal(parseStopStateSyncCompleteSeq("stop_state:SYNC_COMPLETE:global:42"), 42n);
  assert.equal(isStopStateControlBadge("stop_state:SYNC_COMPLETE:global:42"), true);
  assert.equal(parseStopStateSummaryBadge("stop_state:SYNC_COMPLETE:global:42"), null);

  // Inbox 优先级排序、快照替换与 seen 态独立更新
  state = applyInboxList(
    state,
    create(ListInboxResponseSchema, {
      items: [
        create(InboxItemSchema, { itemId: "q-1", kind: BlockedKind.QUESTION, seen: false }),
      ],
      pendingCardsTotal: 0,
    }),
  );
  state = applyInboxUpdate(
    state,
    create(InboxItemSchema, { itemId: "sov-1", kind: BlockedKind.SOVEREIGN_SIGNOFF, seen: false }),
  );
  const sorted = sortInboxItems(state.inboxItems);
  assert.equal(sorted[0].itemId, "sov-1");
  assert.equal(sorted[1].itemId, "q-1");

  state = applyMarkSeen(state, "q-1", true);
  assert.equal(state.inboxItems.find((i) => i.itemId === "q-1")?.seen, true);

  // MissedEvents 触发重同步，随后新快照直接清除 needsResync
  state = applyMissedEvents(
    state,
    create(MissedEventsSchema, {
      subscriptionId: "sub-1",
      scopeBarriers: [create(EventRefSchema, { streamKey: sk, seq: 25n })],
      reason: "slow_consumer",
    }),
  );
  assert.equal(state.needsResync, true);
  assert.equal(state.scopeBarriers["board://hub-a/sw-1/1"]?.seq, 25n);

  state = applyMeshOverview(
    state,
    create(GetMeshOverviewResponseSchema, {
      swarms: [create(SwarmSummarySchema, { swarmId: "sw-1", statusBadge: "recovered" })],
      appliedThrough: [create(EventRefSchema, { streamKey: sk, seq: 25n })],
    }),
  );
  assert.equal(state.needsResync, false);
  assert.equal(state.swarms[0]?.statusBadge, "recovered");

  // Room free_floor / blind_round 视图
  const blindRoom = buildRoomViewModel(
    "room://hub-a/rm-1/1",
    create(RoomStateHeaderSchema, {
      rhythm: RoomRhythm.BLIND_ROUND,
      round: 2,
      phase: BlindRoundPhase.COMMITTING,
      committedCount: 1,
      allowedActions: ["commit"],
    }),
    [],
  );
  assert.equal(blindRoom.supportedInWave1, true);
  assert.equal(blindRoom.round, 2);
  assert.equal(blindRoom.committedCount, 1);

  // Agent 健康与卡住处置
  const health = buildAgentHealthView(
    create(AgentExplanationSchema, {
      agentId: "agent-coder",
      swarmId: "sw-1",
      nodeId: "node-1",
      runtimeState: RuntimeState.BLOCKED,
      turnOpen: true,
      quiesceState: QuiesceState.BACKGROUND_ACTIVE,
      blockedKind: BlockedKind.RUNTIME_BLOCKED,
      blockedReason: "turn_state_unknown",
      stopEpoch: 2n,
      draftWaitActive: true,
      draftWaitRemainingMs: 42000,
    }),
  );
  assert.equal(health.canCancel, true);
  assert.equal(health.quiescent, false);
  assert.equal(health.blockedLabel, "运行时阻塞 (turn_state_unknown)");
  assert.equal(formatBlockedKindLabel(BlockedKind.LOOP_INTERLOCK), "回路联锁 (loop_interlock)");
  assert.equal(formatStopPhase(StopPhase.PARTIAL), "PARTIAL（含 Bridged 协作会话）");
});

test("RFC-0003 semantics 全枚举覆盖（含全部 34 个 ErrorCode）与人类回路色隔离", async () => {
  const {
    BLOCKED_KIND_SEMANTICS,
    describeAgentState,
    describeErrorCode,
    ERROR_CODE_MESSAGES,
    isHumanActionBlocked,
  } = await import("../src/semantics");
  const { ErrorCode } = await import("@nerv/sdk-ts");

  for (const val of Object.values(ErrorCode)) {
    if (typeof val === "number") {
      assert.ok(ERROR_CODE_MESSAGES[val as ErrorCode], `缺少 ErrorCode=${val} 映射`);
      assert.ok(describeErrorCode(val as ErrorCode).length > 0);
    }
  }

  assert.equal(BLOCKED_KIND_SEMANTICS[BlockedKind.SOVEREIGN_SIGNOFF].tone, "signal");
  assert.equal(BLOCKED_KIND_SEMANTICS[BlockedKind.PERMISSION].tone, "signal");
  assert.equal(BLOCKED_KIND_SEMANTICS[BlockedKind.BUDGET_CAP].tone, "warn");
  assert.equal(BLOCKED_KIND_SEMANTICS[BlockedKind.LOOP_INTERLOCK].tone, "warn");
  assert.equal(isHumanActionBlocked(BlockedKind.SOVEREIGN_SIGNOFF), true);
  assert.equal(isHumanActionBlocked(BlockedKind.LOOP_INTERLOCK), false);
  assert.equal(
    describeAgentState(RuntimeState.BLOCKED, BlockedKind.PERMISSION).tone,
    "signal",
  );
});

test("RFC-0003 format / op 三态账本 / markdown XSS 阻断 / DM v2 / console store 归约", async () => {
  const {
    buildCliEquivalent,
    formatDigestGroups,
    formatId,
    formatUsd,
  } = await import("../src/format");
  const {
    createOpKey,
    evidenceStepIndex,
    generateOpId,
    isDeterministicRpcRejection,
    normalizeOpTargetScope,
    OpLedger,
    stableScopeFromURI,
    unknownBackoffMs,
    validateStableTargetScope,
  } = await import("../src/op");
  const { parseSafeMarkdown, splitHighlightSegments } = await import("../src/markdown");
  const {
    applyCapabilities,
    computePulseTone,
    createInitialConsoleState,
    createStore,
    isOwnedByPrincipal,
    mergeBoardMessages,
    pushPulseSample,
  } = await import("../src/store");
  const {
    BoardMessageSchema,
    EvidenceLevel,
    GetCapabilitiesResponseSchema,
    OpResultSchema,
    OutcomeStatus,
    PrincipalSchema,
    ReceiptSchema,
  } = await import("@nerv/sdk-ts");

  assert.equal(formatId("ag_7f3c991100e21a"), "ag_7f3…e21a");
  assert.equal(formatDigestGroups("0123456789abcdef"), "01234567 89abcdef");
  assert.equal(formatUsd(undefined), "—");
  assert.equal(formatUsd(12_480_000n), "$12.48");
  assert.equal(
    buildCliEquivalent("agent spawn", { swarm: "sw-1", node: "cs8000d", adopt: true }),
    "nervctl agent spawn --swarm sw-1 --node cs8000d --adopt",
  );

  // OpLedger 幂等、三态与确定性拒绝
  const ledger = new OpLedger();
  const opKey = createOpKey({ issuer: "hub", subjectId: "alice", targetScope: "sw-1", opId: generateOpId() });
  ledger.begin(opKey, "发帖");
  assert.equal(ledger.begin(opKey, "重复点击").lifecycle, "sending");
  const settled = ledger.settle(
    opKey.opId,
    create(OpResultSchema, {
      status: OutcomeStatus.ACCEPTED,
      receipt: create(ReceiptSchema, { evidenceLevel: EvidenceLevel.DELIVERED }),
    }),
  );
  assert.equal(settled?.lifecycle, "accepted");
  assert.equal(evidenceStepIndex(EvidenceLevel.DELIVERED), 3);
  assert.equal(unknownBackoffMs(0), 1000);
  assert.equal(unknownBackoffMs(10), 30_000);

  const unimplErr = Object.assign(new Error("unimplemented"), { code: 12 });
  const unavailErr = Object.assign(new Error("unavailable"), { code: 14 });
  assert.equal(isDeterministicRpcRejection(unimplErr), true);
  assert.equal(isDeterministicRpcRejection(unavailErr), false);
  assert.equal(isDeterministicRpcRejection(new TypeError("fetch failed")), false);
  const opKeyRej = createOpKey({ issuer: "hub", subjectId: "alice", targetScope: "ag-1" });
  ledger.begin(opKeyRej, "Respawn");
  const rejRec = ledger.markDeterministicRejection(opKeyRej.opId, unimplErr);
  assert.equal(rejRec?.lifecycle, "rejected");
  assert.equal(rejRec?.lookupAttempts, 0);

  // 安全 Markdown AST：阻断 javascript: 协议，放行 https:// 与 board://
  const md = parseSafeMarkdown(
    "## 标题\n[恶意](javascript:alert(1)) [合法](https://example.com) board://hub-a/sw-1/1/9\n```diff\n+added\n-removed\n```",
  );
  assert.equal(md[0]?.kind, "heading");
  const para = md[1];
  assert.equal(para?.kind, "paragraph");
  if (para?.kind === "paragraph") {
    assert.equal(
      para.inlines.some((i) => i.kind === "link" && i.href.startsWith("javascript:")),
      false,
    );
    assert.equal(
      para.inlines.some((i) => i.kind === "link" && i.href === "https://example.com"),
      true,
    );
    assert.equal(
      para.inlines.some((i) => i.kind === "link" && i.isNervRef && i.href === "board://hub-a/sw-1/1/9"),
      true,
    );
  }
  assert.equal(md[2]?.kind === "code" && md[2].isDiff, true);
  assert.deepEqual(splitHighlightSegments("中文检索测试", "检索"), [
    { text: "中文", hit: false },
    { text: "检索", hit: true },
    { text: "测试", hit: false },
  ]);

  // Console Store & 跨 Owner 判定
  const store = createStore(createInitialConsoleState("dark"));
  assert.equal(store.get().stopPhase, StopPhase.RUNNING);
  assert.equal(computePulseTone(store.get()), "neutral");
  assert.equal(computePulseTone({ ...store.get(), stopPhase: StopPhase.PARTIAL }), "danger");
  const me = create(PrincipalSchema, { ownerId: "owner-alice" });
  assert.equal(isOwnedByPrincipal("owner-alice", me), true);
  assert.equal(isOwnedByPrincipal("owner-bob", me), false);
  assert.equal(pushPulseSample(store.get().pulseBins, 4).at(-1), 4);

  // GetCapabilities 返回空 tcb_origin 时必须清除旧权威
  let cs = applyCapabilities(
    createInitialConsoleState("dark"),
    create(GetCapabilitiesResponseSchema, { authorityId: "hub-a", tcbOrigin: "https://tcb.example" }),
  );
  assert.equal(cs.tcbOrigin, "https://tcb.example");
  cs = applyCapabilities(
    cs,
    create(GetCapabilitiesResponseSchema, { authorityId: "hub-a", tcbOrigin: "" }),
  );
  assert.equal(cs.tcbOrigin, "");

  const m1 = create(BoardMessageSchema, {
    eventUri: "board://hub-a/sw-1/1/10",
    ref: create(EventRefSchema, {
      streamKey: create(StreamKeySchema, {
        authorityId: "hub-a",
        scopeKind: ScopeKind.SWARM,
        scopeId: "sw-1",
        homeEpoch: 1n,
      }),
      seq: 10n,
    }),
    body: "十",
  });
  const m2 = create(BoardMessageSchema, {
    eventUri: "board://hub-a/sw-1/1/2",
    ref: create(EventRefSchema, { streamKey: m1.ref?.streamKey, seq: 2n }),
    body: "二",
  });
  const merged = mergeBoardMessages([m1], [m2, m1]);
  assert.equal(merged.length, 2);
  assert.equal(merged[0]?.ref?.seq, 2n);
  assert.equal(merged[1]?.ref?.seq, 10n);

  // 单源 nervctl 等价命令注册表校验
  const {
    cliAgentAction,
    cliFederationPropose,
    cliInboxAnswer,
    cliStopCommand,
    cliStopCommandsForNodes,
    NERVCTL_NAV_COMMANDS,
  } = await import("../src/cli-equivalents");
  assert.equal(NERVCTL_NAV_COMMANDS.proposals, "nervctl proposal list");
  assert.equal(NERVCTL_NAV_COMMANDS.delegations, "nervctl federation status --delegations");
  assert.equal(NERVCTL_NAV_COMMANDS.peers, "nervctl peer list");
  assert.equal(NERVCTL_NAV_COMMANDS.operations, "nervctl operation list");
  assert.equal(
    cliFederationPropose("swarm_brief", "sw-1"),
    "nervctl federation propose --kind swarm_brief --resource-key sw-1",
  );
  assert.equal(cliStopCommand({ swarm: "sw-1" }), "nervctl stop --swarm sw-1");
  assert.equal(
    cliStopCommandsForNodes(["node-a", "node-b"]),
    "nervctl stop --node node-a && nervctl stop --node node-b",
  );
  assert.equal(cliAgentAction("explain", "ag-1"), "nervctl agent explain ag-1");
  assert.equal(cliInboxAnswer("card-1", "是"), "nervctl inbox answer card-1 --answer 是");

  // applyInboxUpdate 同步维护 pendingCardsTotal
  let d = createInitialDashboardState();
  d = applyInboxUpdate(
    d,
    create(InboxItemSchema, {
      itemId: "it-card-1",
      kind: BlockedKind.SOVEREIGN_SIGNOFF,
      card: create(PendingConfirmationCardSchema, {
        cardId: "card-new-1",
        state: CardState.OPEN,
      }),
    }),
  );
  assert.equal(d.pendingCardsTotal, 1);
  d = applyInboxUpdate(
    d,
    create(InboxItemSchema, {
      itemId: "it-card-1",
      kind: BlockedKind.SOVEREIGN_SIGNOFF,
      card: create(PendingConfirmationCardSchema, {
        cardId: "card-new-1",
        state: CardState.APPLIED,
      }),
    }),
  );
  assert.equal(d.pendingCardsTotal, 0);

  // DM v2 可逆无歧义编码 Go↔TS 黄金向量校验
  const { decodeDmChannel, encodeDmChannel, peerFromDmChannel } = await import("../src/dm");
  const dmGolden = "dm.v2.68756d616e3a616c6963655f31_68756d616e3a626f62";
  assert.equal(encodeDmChannel("human:alice_1", "human:bob"), dmGolden);
  assert.equal(encodeDmChannel("human:bob", "human:alice_1"), dmGolden);
  assert.deepEqual(decodeDmChannel(dmGolden), ["human:alice_1", "human:bob"]);
  assert.equal(peerFromDmChannel(dmGolden, "human:alice_1"), "human:bob");
  assert.equal(decodeDmChannel("dm.v2.68756d616e3a626f62_68756d616e3a616c6963655f31"), null);
  assert.equal(decodeDmChannel("dm.v2.ABCD_1234"), null);
  assert.equal(decodeDmChannel("dm.human:alice_1_human:bob"), null);

  // 稳定 OpKey.target_scope 与 Go pkg/spi/types.go StableScopeFromURI 逐字节对齐
  assert.equal(stableScopeFromURI("board://hub-a/sw1/1"), "hub-a/swarm/sw1");
  assert.equal(stableScopeFromURI("room://hub-a/rm1/2"), "hub-a/room/rm1");
  assert.equal(stableScopeFromURI("forum://hub-a/project.core/3"), "hub-a/forum_project/core");
  assert.equal(stableScopeFromURI("forum://hub-a/global/1"), "hub-a/forum_global/global");
  assert.equal(
    createOpKey({ issuer: "hub-a", subjectId: "alice", targetScope: "board://hub-a/sw1/1" }).targetScope,
    "hub-a/swarm/sw1",
  );
  assert.equal(normalizeOpTargetScope("room://hub-a/rm-1/1"), "hub-a/room/rm-1");
  assert.throws(() => validateStableTargetScope("board://hub-a/sw1/1"));
  assert.throws(() => validateStableTargetScope("hub-a/../escape"));
  assert.throws(() => validateStableTargetScope("hub-a/sw1?x=1"));

  // 设备签字命令对齐 nervctl device sign（含空格自动引号）
  const { buildDeviceBoundSignCommand } = await import("../src/tcb");
  assert.equal(
    buildDeviceBoundSignCommand({ cardId: "card_A", authorityName: "Hub", authorityId: "hub-1" }),
    "nervctl device sign --authority Hub --card card_A",
  );
  assert.equal(
    buildDeviceBoundSignCommand({ cardId: "card-1", authorityName: "Alice Hub", authorityId: "hub-1" }),
    'nervctl device sign --authority "Alice Hub" --card card-1',
  );
});

test("项目名优先解析（resolveSwarmDisplayName / resolveProjectNameForSwarm）与 activeStops 按作用域状态机", () => {
  const lookupState = {
    projects: [
      create(ProjectSchema, { projectId: "proj_3ed28aea", name: "GDM-R" }),
      create(ProjectSchema, { projectId: "proj_empty", name: "   " }),
    ],
    swarms: [
      create(SwarmSchema, {
        swarmId: "swarm_ebef8c6a",
        projectId: "proj_3ed28aea",
        brief: create(SwarmBriefSchema, { title: "端到端排查" }),
      }),
      create(SwarmSchema, {
        swarmId: "swarm_brief_only",
        projectId: "proj_empty",
        brief: create(SwarmBriefSchema, { title: "仅 Brief 标题" }),
      }),
      create(SwarmSchema, {
        swarmId: "swarm_bare",
        projectId: "proj_empty",
      }),
    ],
    dashboard: {
      swarms: [
        create(SwarmSummarySchema, {
          swarmId: "swarm_from_summary_only",
          projectId: "proj_3ed28aea",
        }),
      ],
    },
  };

  // 查找顺序：project.name > brief.title > swarmId
  assert.equal(resolveProjectNameForSwarm("swarm_ebef8c6a", lookupState), "GDM-R");
  assert.equal(resolveSwarmDisplayName("swarm_ebef8c6a", lookupState), "GDM-R");
  assert.equal(resolveSwarmSubtitle("swarm_ebef8c6a", lookupState), "端到端排查");

  // 即使尚未拉回 ListSwarms，也能通过 dashboard.swarms 的 projectId 匹配到项目名
  assert.equal(resolveProjectNameForSwarm("swarm_from_summary_only", lookupState), "GDM-R");
  assert.equal(resolveSwarmDisplayName("swarm_from_summary_only", lookupState), "GDM-R");

  // project.name 为空时次选 brief.title，副标题不重复显示
  assert.equal(resolveProjectNameForSwarm("swarm_brief_only", lookupState), "");
  assert.equal(resolveSwarmDisplayName("swarm_brief_only", lookupState), "仅 Brief 标题");
  assert.equal(resolveSwarmSubtitle("swarm_brief_only", lookupState), "");

  // 两者皆无时才回退 swarmId
  assert.equal(resolveSwarmDisplayName("swarm_bare", lookupState), "swarm_bare");
  assert.equal(resolveSwarmDisplayName("swarm_unknown", lookupState), "swarm_unknown");

  // DashboardState.activeStops：解析 stop_state:* 而不污染 Swarm 常规徽标，并在 RUNNING 时清除
  let dash = createInitialDashboardState();
  dash = applyMeshOverview(
    dash,
    create(GetMeshOverviewResponseSchema, {
      swarms: [
        create(SwarmSummarySchema, {
          swarmId: "swarm_ebef8c6a",
          projectId: "proj_3ed28aea",
          statusBadge: "idle",
          pendingSovereignCards: 1,
        }),
      ],
    }),
  );
  dash = applySummaryEvent(
    dash,
    create(MeshSummaryEventSchema, {
      swarmId: "swarm_ebef8c6a",
      statusBadge: "stop_state:STOPPED:swarm:swarm_ebef8c6a:3",
      inboxCounts: { sovereign_signoff: 99 },
    }),
  );
  assert.equal(dash.swarms[0]?.statusBadge, "idle");
  assert.equal(dash.swarms[0]?.pendingSovereignCards, 1);
  const swarmLock = findActiveStopForSwarm("swarm_ebef8c6a", dash.activeStops);
  assert.ok(swarmLock);
  assert.equal(swarmLock.phase, StopPhase.STOPPED);
  assert.equal(swarmLock.stopEpoch, 3n);

  // 收到 RUNNING 信号后立即清除对应作用域锁
  dash = applySummaryEvent(
    dash,
    create(MeshSummaryEventSchema, {
      swarmId: "swarm_ebef8c6a",
      statusBadge: "stop_state:RUNNING:swarm:swarm_ebef8c6a:3",
    }),
  );
  assert.equal(findActiveStopForSwarm("swarm_ebef8c6a", dash.activeStops), undefined);

  // ConsoleState activeStops 与聚合 stopPhase/stopEpoch 单源同步
  let cs = createInitialConsoleState("dark");
  cs = applyConsoleStopSignal(cs, parseStopStateSummaryBadge("stop_state:STOPPED:swarm:swarm_ebef8c6a:3")!);
  cs = applyConsoleStopSignal(cs, parseStopStateSummaryBadge("stop_state:STOPPED:node:cs8000d:2")!);
  assert.equal(cs.stopPhase, StopPhase.STOPPED);
  assert.equal(cs.stopEpoch, 3n);
  assert.equal(resolveSwarmStopLock("swarm_ebef8c6a", cs)?.stopEpoch, 3n);

  cs = clearConsoleStop(cs, "swarm", "swarm_ebef8c6a");
  assert.equal(resolveSwarmStopLock("swarm_ebef8c6a", cs), undefined);
  assert.equal(cs.stopPhase, StopPhase.STOPPED);
  assert.equal(cs.stopEpoch, 2n);

  cs = clearConsoleStop(cs, "node", "cs8000d");
  assert.equal(cs.stopPhase, StopPhase.RUNNING);
  assert.equal(cs.stopEpoch, 0n);

  cs = replaceActiveStops(cs, {});
  assert.deepEqual(cs.activeStops, {});
  assert.deepEqual(cs.dashboard.activeStops, {});
});
