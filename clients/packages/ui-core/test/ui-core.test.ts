import assert from "node:assert/strict";
import test from "node:test";
import { create } from "@bufbuild/protobuf";
import { TimestampSchema } from "@bufbuild/protobuf/wkt";
import {
  AgentExplanationSchema,
  BlindRoundPhase,
  BlockedKind,
  computeActionDigest,
  EventRefSchema,
  GetMeshOverviewResponseSchema,
  InboxItemSchema,
  MissedEventsSchema,
  PendingConfirmationCardSchema,
  PresenceTier,
  QuiesceState,
  RenderedParamLineSchema,
  RoomRhythm,
  RoomStateHeaderSchema,
  RuntimeState,
  ScopeKind,
  SovereignActionClass,
  StopPhase,
  StreamKeySchema,
  SwarmSummarySchema,
} from "@nerv/sdk-ts";
import {
  applyInboxUpdate,
  applyMarkSeen,
  applyMeshOverview,
  applyMissedEvents,
  buildAgentHealthView,
  buildRoomViewModel,
  buildSessionOnlyPresenceProof,
  buildTcbCardView,
  canOfferSessionOnly,
  createInitialDashboardState,
  detectLocalTrustOnly,
  formatBlockedKindLabel,
  formatStopPhase,
  isCrossOwnerSovereignAction,
  requestWebAuthnPresenceProof,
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

test("WebAuthn VERIFIED 适配：强制公信 HTTPS 源与 userVerification=required", async () => {
  const card = await makeCard({ requiredPresence: PresenceTier.VERIFIED });

  // 非公信源直接报错拒绝
  await assert.rejects(() =>
    requestWebAuthnPresenceProof({
      card,
      origin: "http://localhost:8080",
    }),
  );

  // 注入模拟 navigator.credentials.get 验证挑战与 UV=required
  let capturedUv = "";
  let capturedRpId = "";
  const mockCredentials = {
    async get(options?: CredentialRequestOptions): Promise<Credential | null> {
      capturedUv = options?.publicKey?.userVerification ?? "";
      capturedRpId = options?.publicKey?.rpId ?? "";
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
    card,
    origin: "https://hub.example.ts.net",
    credentials: mockCredentials,
  });
  assert.equal(capturedUv, "required");
  assert.equal(capturedRpId, "hub.example.ts.net");
  assert.equal(proof.tier, PresenceTier.VERIFIED);
  assert.equal(proof.webauthnOrigin, "https://hub.example.ts.net");
  assert.equal(proof.webauthnSignature.length, 3);
});

test("L1 看板、MissedEvents 分作用域屏障重同步、Room 与 Agent 健康模型", () => {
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

  // Inbox 优先级排序与 seen 态独立更新
  state = applyInboxUpdate(
    state,
    create(InboxItemSchema, { itemId: "q-1", kind: BlockedKind.QUESTION, seen: false }),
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

  // MissedEvents 分作用域屏障触发重同步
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
