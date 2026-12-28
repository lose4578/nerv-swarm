import assert from "node:assert/strict";
import test from "node:test";
import { create } from "@bufbuild/protobuf";
import {
  bytesEqual,
  bytesToHex,
  CanonicalEnvelopeSchema,
  computeActionDigest,
  computeBlindCommitment,
  computeEventDigest,
  computeIntentDigest,
  createNervClients,
  createTcbInboxClient,
  ErrorCode,
  EventRefSchema,
  expandLocalScopeRef,
  formatArtifactURI,
  formatEventRefURI,
  formatScopeRef,
  genesisDigest,
  hexToBytes,
  isArtifact,
  isEventRef,
  isScopeRef,
  NervURIError,
  parseArtifactURI,
  parseEventRefURI,
  parseNervURI,
  parseScopeRef,
  PrincipalKind,
  PrincipalSchema,
  ProofKind,
  ScopeKind,
  StreamKeySchema,
  verifyEventChain,
} from "../src/index";

const encoder = new TextEncoder();

// 与 Go pkg/spi/digest.go 实测产出的黄金向量逐字节对齐
const GO_GOLDEN = {
  intentRev0: "4ed0d8bba256a8d8f6762ed8539598d42d9bec2544ab0e4364af08360c137867",
  intentNil: "09e7d0fec8449f31ef60f2f1fe2af51f1a6c8bc9ee2048b1418885ca977c8c5d",
  genesis: "8ea3f292e38b7eb5c98df77c42e55ea526178d2adc0df819bbb2b4241bf9f507",
  event1: "dee31fd4627ce209564216b91cb3640d9349452b05a30fa5358335df86f6937b",
  blindCommit: "1428c8602e06f320d046d38905c6f881008d867c563f08598358fca20f3c697f",
  actionDigest: "7da13061f18a2a1561743e857628e3b8f133f9beb22c6de91be0b9869e84ec74",
};

function makeSampleEnvelope(expectedResourceRev?: bigint) {
  const sk = create(StreamKeySchema, {
    authorityId: "hub-alice",
    scopeKind: ScopeKind.SWARM,
    scopeId: "sw-core",
    homeEpoch: 1n,
  });
  return create(CanonicalEnvelopeSchema, {
    protocolVersion: "1.0.0",
    requiredFeatures: ["blind-escrow-v1", "chained-digest-v1"],
    targetStream: sk,
    opId: "01950000-0000-7000-8000-000000000001",
    expectedResourceRev,
    parents: [
      create(EventRefSchema, {
        streamKey: sk,
        seq: 7n,
        eventDigest: new Uint8Array(32).fill(0xaa),
      }),
    ],
    principal: create(PrincipalSchema, {
      issuer: "hub-bob",
      subjectId: "agent-reviewer",
      kind: PrincipalKind.AGENT,
      ownerId: "owner-bob",
      nodeId: "node-bob-gpu",
    }),
    authorityId: "hub-alice",
    authEpoch: 3n,
    proofKind: ProofKind.ED25519_GRANT,
    proofBytes: encoder.encode("sig-v1"),
    subjectSubpath: "board.main",
    from: "@reviewer@sw-b.proj",
    to: "@coder",
    channel: "arch",
    explicitMentions: ["@verifier", "@coder"],
    refUris: ["board://hub-alice/sw-core/1/7"],
    payloadType: "nerv.v1.MessagePostedEvent",
    payload: encoder.encode('{"body":"LGTM"}'),
    meta: { ui_badge: "green" },
  });
}

test("Go↔TS 规范哈希黄金向量逐字节一致", async () => {
  const envRev0 = makeSampleEnvelope(0n);
  const intentRev0 = await computeIntentDigest(envRev0);
  assert.equal(bytesToHex(intentRev0), GO_GOLDEN.intentRev0);

  // 仅修改非语义字段（meta/trace/proof/定序输出）与排序前顺序，intent_digest 不得变化
  const envSame = makeSampleEnvelope(0n);
  envSame.meta = { ui_badge: "red", ignored: "1" };
  envSame.traceId = "trace-x";
  envSame.spanId = "span-y";
  envSame.proofBytes = encoder.encode("re-signed");
  envSame.explicitMentions = ["@coder", "@verifier"];
  envSame.requiredFeatures = ["chained-digest-v1", "blind-escrow-v1"];
  assert.equal(bytesToHex(await computeIntentDigest(envSame)), GO_GOLDEN.intentRev0);

  // 区分 expected_resource_rev=0 与未设(undefined)
  const envNil = makeSampleEnvelope(undefined);
  const intentNil = await computeIntentDigest(envNil);
  assert.equal(bytesToHex(intentNil), GO_GOLDEN.intentNil);
  assert.notEqual(GO_GOLDEN.intentRev0, GO_GOLDEN.intentNil);

  // GenesisDigest 与链式 EventDigest
  const sk = envRev0.targetStream!;
  const genesis = await genesisDigest(sk);
  assert.equal(bytesToHex(genesis), GO_GOLDEN.genesis);

  envRev0.intentDigest = intentRev0;
  envRev0.ref = create(EventRefSchema, { streamKey: sk, seq: 1n });
  envRev0.resolvedMentions = ["@coder", "@verifier"];
  envRev0.membershipRev = 5n;
  const ev1 = await computeEventDigest(genesis, envRev0);
  assert.equal(bytesToHex(ev1), GO_GOLDEN.event1);
  envRev0.ref.eventDigest = ev1;

  // 合法链校验与篡改检出
  const tail = await verifyEventChain(genesis, 1n, [envRev0]);
  assert.ok(bytesEqual(tail, ev1));

  envRev0.payload = encoder.encode('{"body":"TAMPERED"}');
  await assert.rejects(
    () => verifyEventChain(genesis, 1n, [envRev0]),
    (err: unknown) => err instanceof NervURIError && err.code === ErrorCode.RECOVERY_REQUIRED,
  );

  // 盲评加盐承诺
  const commit = await computeBlindCommitment(
    new Uint8Array(16).fill(0x11),
    encoder.encode("agree"),
  );
  assert.equal(bytesToHex(commit), GO_GOLDEN.blindCommit);
  await assert.rejects(() =>
    computeBlindCommitment(encoder.encode("short"), encoder.encode("agree")),
  );

  // 主权动作摘要 action_digest
  const action = await computeActionDigest(
    "approve_node",
    encoder.encode("node=gpu1"),
    1n,
    2n,
    encoder.encode("nonce-1"),
    1700000000n,
  );
  assert.equal(bytesToHex(action), GO_GOLDEN.actionDigest);
  assert.ok(bytesEqual(hexToBytes(GO_GOLDEN.actionDigest), action));
});

test("P2-02: computeIntentDigest 与 computeEventDigest 强制校验 parents/basis 合法 EventRef", async () => {
  const sk = create(StreamKeySchema, {
    authorityId: "hub-alice",
    scopeKind: ScopeKind.SWARM,
    scopeId: "sw-core",
    homeEpoch: 1n,
  });
  const genesis = await genesisDigest(sk);

  // 1. parents 含 seq=0 必须拒收 INVALID_EVENT_REF
  const badParentSeq = makeSampleEnvelope(0n);
  badParentSeq.parents = [
    create(EventRefSchema, {
      streamKey: sk,
      seq: 0n,
      eventDigest: new Uint8Array(32).fill(0xaa),
    }),
  ];
  await assert.rejects(
    () => computeIntentDigest(badParentSeq),
    (err: unknown) => err instanceof NervURIError && err.code === ErrorCode.INVALID_EVENT_REF,
  );

  // 2. parents 含非 32 字节 event_digest 必须拒收 INVALID_EVENT_REF
  const badParentDigest = makeSampleEnvelope(0n);
  badParentDigest.parents = [
    create(EventRefSchema, {
      streamKey: sk,
      seq: 2n,
      eventDigest: new Uint8Array(16).fill(0xbb),
    }),
  ];
  await assert.rejects(
    () => computeIntentDigest(badParentDigest),
    (err: unknown) => err instanceof NervURIError && err.code === ErrorCode.INVALID_EVENT_REF,
  );

  // 3. basis 含非法 StreamKey（缺 streamKey）在 computeIntentDigest 与 computeEventDigest 均拒收
  const badBasis = makeSampleEnvelope(0n);
  badBasis.basis = [
    create(EventRefSchema, {
      seq: 3n,
      eventDigest: new Uint8Array(32).fill(0xcc),
    }),
  ];
  await assert.rejects(
    () => computeIntentDigest(badBasis),
    (err: unknown) => err instanceof NervURIError && err.code === ErrorCode.INVALID_EVENT_REF,
  );

  badBasis.ref = create(EventRefSchema, { streamKey: sk, seq: 1n });
  await assert.rejects(
    () => computeEventDigest(genesis, badBasis),
    (err: unknown) => err instanceof NervURIError && err.code === ErrorCode.INVALID_EVENT_REF,
  );
});

test("parseNervURI 合法往返与全部非法/越界 URI 严格拒绝", () => {
  const shaHex = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

  const validScopes = [
    {
      raw: "board://hub-a/sw-api/1",
      scheme: "board",
      authority: "hub-a",
      kind: ScopeKind.SWARM,
      scopeId: "sw-api",
      epoch: 1n,
    },
    {
      raw: "room://hub-a/rm-debate-1/3",
      scheme: "room",
      authority: "hub-a",
      kind: ScopeKind.ROOM,
      scopeId: "rm-debate-1",
      epoch: 3n,
    },
    {
      raw: "forum://hub-a/project.core-platform/2",
      scheme: "forum",
      authority: "hub-a",
      kind: ScopeKind.FORUM_PROJECT,
      scopeId: "core-platform",
      epoch: 2n,
    },
    {
      raw: "forum://hub-a/global/1",
      scheme: "forum",
      authority: "hub-a",
      kind: ScopeKind.FORUM_GLOBAL,
      scopeId: "global",
      epoch: 1n,
    },
  ] as const;

  for (const tc of validScopes) {
    const scope = parseScopeRef(tc.raw);
    assert.ok(isScopeRef(scope) && !isEventRef(scope));
    assert.equal(scope.scheme, tc.scheme);
    assert.equal(scope.streamKey?.authorityId, tc.authority);
    assert.equal(scope.streamKey?.scopeKind, tc.kind);
    assert.equal(scope.streamKey?.scopeId, tc.scopeId);
    assert.equal(scope.streamKey?.homeEpoch, tc.epoch);
    assert.equal(formatScopeRef(scope.streamKey!), tc.raw);

    const evRaw = `${tc.raw}/42`;
    const ev = parseEventRefURI(evRaw);
    assert.ok(isEventRef(ev));
    assert.equal(ev.seq, 42n);
    assert.equal(
      formatEventRefURI(create(EventRefSchema, { streamKey: ev.streamKey, seq: ev.seq })),
      evRaw,
    );
    assert.throws(
      () => parseScopeRef(evRaw),
      (err: unknown) => err instanceof NervURIError && err.code === ErrorCode.INVALID_SCOPE_REF,
    );
  }

  const artRaw = `artifact://${shaHex}`;
  const art = parseArtifactURI(artRaw);
  assert.ok(isArtifact(art));
  assert.equal(art.sha256, shaHex);
  assert.equal(formatArtifactURI(shaHex), artRaw);

  const expanded = expandLocalScopeRef("board://sw-local/2", "leaf-mac");
  assert.equal(expanded.streamKey?.authorityId, "leaf-mac");
  assert.equal(expanded.streamKey?.scopeId, "sw-local");
  assert.throws(() => expandLocalScopeRef("board://sw-local/2", ""));

  const invalidURIs = [
    "",
    "board://hub-a/sw-api/1#80",
    "room://hub-a/rm-1/1#5",
    "forum://hub-a/project.core/1#12",
    "board://sw-api/1",
    "room://rm-1/1",
    "forum://project.core/1",
    "board://hub-a/sw-api/1?foo=bar",
    "dm://alice",
    "dm://hub-a/alice/1",
    "local-private://hub-a/chan/1",
    `artifact://node-a/${shaHex}`,
    "artifact://not-a-sha256",
    "artifact://ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789",
    "forum://hub-a/invalid-scope/1",
    "forum://hub-a/project./1",
    "forum://hub-a/project.../1",
    "board://hub-a/sw-api/0",
    "board://hub-a/sw-api/01",
    "board://hub-a/sw-api/1/0",
    "board://hub-a/../1",
    "board://user@hub-a/sw-api/1",
  ];
  for (const raw of invalidURIs) {
    assert.throws(() => parseNervURI(raw), `非法 URI 必须被拒绝: ${raw}`);
  }
});

test("ConnectRPC 客户端工厂可经自定义 fetch 发起一元调用", async () => {
  let calledUrl = "";
  const mockFetch: typeof globalThis.fetch = async (input) => {
    calledUrl = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
    // 模拟浏览器/Undici 透明解压 gzip 后仍残留 content-encoding 与压缩前 content-length 的真实响应头
    return new Response(JSON.stringify({ items: [], pendingCardsTotal: 0, appliedThrough: [] }), {
      status: 200,
      headers: {
        "content-type": "application/json",
        "content-encoding": "gzip",
        "content-length": "12",
      },
    });
  };

  const clients = createNervClients({ baseUrl: "https://hub.example.ts.net/", fetch: mockFetch });
  const res = await clients.inbox.listInbox({ clientId: "web-1" });
  assert.equal(calledUrl, "https://hub.example.ts.net/nerv.v1.InboxService/ListInbox");
  assert.equal(res.pendingCardsTotal, 0);

  const tcbInbox = createTcbInboxClient({ baseUrl: "https://hub.example.ts.net", fetch: mockFetch });
  const res2 = await tcbInbox.listInbox({ clientId: "tcb-1" });
  assert.equal(res2.items.length, 0);
});

test("Wave 2 v1alpha1 独立模块与新增 v1 G-01..G-30 客户端可正常发起调用", async () => {
  const { createV1Alpha1Clients, PermissionMode } = await import("../src/v1alpha1");
  const calledUrls: string[] = [];
  const mockFetch: typeof globalThis.fetch = async (input) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
    calledUrls.push(url);
    if (url.endsWith("/nerv.v1alpha1.ConsoleApprovalService/SubmitCardDecision")) {
      return new Response(
        JSON.stringify({
          cardState: "CARD_STATE_APPLIED",
          newCardRev: "3",
        }),
        { status: 200, headers: { "content-type": "application/json" } },
      );
    }

    return new Response(JSON.stringify({}), {
      status: 200,
      headers: { "content-type": "application/json" },
    });
  };
  const v1 = createNervClients({ baseUrl: "https://hub.example.ts.net", fetch: mockFetch });
  await v1.swarm.listSwarms({});
  await v1.swarm.listAgents({});
  await v1.collab.listRooms({});
  await v1.collab.listChannels({ swarmId: "sw-1" });
  await v1.collab.readDirectMessages({ swarmId: "sw-1", peer: "codex", latest: true, limit: 20 });
  await v1.federation.listProposals({});
  await v1.federation.withdrawProposal({ changeId: "chg-1", reason: "superseded" });
  await v1.inbox.answerQuestion({ cardId: "card-q1", expectedCardRev: 1n, answerText: "使用方案 A" });
  await v1.diagnostic.listCapabilityEvidence({});
  await v1.diagnostic.listOperations({});

  const v1a = createV1Alpha1Clients(v1.transport);
  await v1a.agentLifecycle.listProfiles({});
  await v1a.agentLifecycle.startAgent({
    swarmId: "sw-1",
    nodeId: "node-1",
    harness: "codex",
    role: "worker",
    workDir: "~/workspace/nerv",
    permissionMode: PermissionMode.AUTO_WORKSPACE,
    effort: "high",
  });
  await v1a.agentLifecycle.browseNodeDirectories({ nodeId: "node-1", path: "~", showHidden: false });
  await v1a.agentLifecycle.createNodeDirectory({
    nodeId: "node-1",
    parentPath: "~",
    name: "new-project",
  });
  await v1a.agentLifecycle.listNodeHarnessModels({ nodeId: "node-1", refresh: false });
  await v1a.preference.getUserPreferenceDoc({ ownerId: "owner-a" });
  await v1a.surfaceDetail.updateSurfaceInterest({
    subscriptionId: "sub-1",
    interestRev: 1n,
    scopeRefs: ["board://hub-a/sw-1/1"],
    agentIds: ["ag-1"],
  });
  await v1a.globalForum.browseGlobalForum({ limit: 10 });
  await v1a.federationAdmin.listPeers({});
  await v1a.operator.getOperatorSession({});
  await v1a.homePlacement.listSwarmHomes({});
  await v1a.nodeJoin.createJoinToken({ ownerId: "owner-a", ttlSeconds: 900n });
  await v1a.nodeJoin.listJoinTokens({});
  await v1a.nodeJoin.revokeJoinToken({ tokenId: "tok-1" });
  await v1a.nodeJoin.exchangeJoinToken({ joinToken: "njt_test", nodeId: "node-2" });
  await v1a.deviceAuth.enrollDevice({ deviceId: "dev-1", publicKey: new Uint8Array(32) });
  await v1a.deviceAuth.listDevices({});
  await v1a.deviceAuth.revokeDevice({ deviceId: "dev-1" });
  await v1a.deviceAuth.beginWebAuthnRegister({ origin: "https://tcb.example.ts.net" });
  await v1a.deviceAuth.finishWebAuthnRegister({
    challengeId: "chg-1",
    credentialId: "cred-1",
    publicKeySpkiDer: new Uint8Array([1, 2, 3]),
    clientDataJson: encoder.encode("{}"),
    label: "Touch ID",
  });
  await v1a.deviceAuth.listWebAuthnCredentials({});
  await v1a.deviceAuth.revokeWebAuthnCredential({ credentialId: "cred-1" });

  assert.deepEqual(calledUrls, [
    "https://hub.example.ts.net/nerv.v1.SwarmService/ListSwarms",
    "https://hub.example.ts.net/nerv.v1.SwarmService/ListAgents",
    "https://hub.example.ts.net/nerv.v1.CollabService/ListRooms",
    "https://hub.example.ts.net/nerv.v1.CollabService/ListChannels",
    "https://hub.example.ts.net/nerv.v1.CollabService/ReadDirectMessages",
    "https://hub.example.ts.net/nerv.v1.FederationService/ListProposals",
    "https://hub.example.ts.net/nerv.v1.FederationService/WithdrawProposal",
    "https://hub.example.ts.net/nerv.v1.InboxService/AnswerQuestion",
    "https://hub.example.ts.net/nerv.v1.DiagnosticService/ListCapabilityEvidence",
    "https://hub.example.ts.net/nerv.v1.DiagnosticService/ListOperations",
    "https://hub.example.ts.net/nerv.v1alpha1.AgentLifecycleService/ListProfiles",
    "https://hub.example.ts.net/nerv.v1alpha1.AgentLifecycleService/StartAgent",
    "https://hub.example.ts.net/nerv.v1alpha1.AgentLifecycleService/BrowseNodeDirectories",
    "https://hub.example.ts.net/nerv.v1alpha1.AgentLifecycleService/CreateNodeDirectory",
    "https://hub.example.ts.net/nerv.v1alpha1.AgentLifecycleService/ListNodeHarnessModels",
    "https://hub.example.ts.net/nerv.v1alpha1.PreferenceService/GetUserPreferenceDoc",
    "https://hub.example.ts.net/nerv.v1alpha1.SurfaceDetailService/UpdateSurfaceInterest",
    "https://hub.example.ts.net/nerv.v1alpha1.GlobalForumService/BrowseGlobalForum",
    "https://hub.example.ts.net/nerv.v1alpha1.FederationAdminService/ListPeers",
    "https://hub.example.ts.net/nerv.v1alpha1.OperatorService/GetOperatorSession",
    "https://hub.example.ts.net/nerv.v1alpha1.HomePlacementService/ListSwarmHomes",
    "https://hub.example.ts.net/nerv.v1alpha1.NodeJoinService/CreateJoinToken",
    "https://hub.example.ts.net/nerv.v1alpha1.NodeJoinService/ListJoinTokens",
    "https://hub.example.ts.net/nerv.v1alpha1.NodeJoinService/RevokeJoinToken",
    "https://hub.example.ts.net/nerv.v1alpha1.NodeJoinService/ExchangeJoinToken",
    "https://hub.example.ts.net/nerv.v1alpha1.DeviceAuthService/EnrollDevice",
    "https://hub.example.ts.net/nerv.v1alpha1.DeviceAuthService/ListDevices",
    "https://hub.example.ts.net/nerv.v1alpha1.DeviceAuthService/RevokeDevice",
    "https://hub.example.ts.net/nerv.v1alpha1.DeviceAuthService/BeginWebAuthnRegister",
    "https://hub.example.ts.net/nerv.v1alpha1.DeviceAuthService/FinishWebAuthnRegister",
    "https://hub.example.ts.net/nerv.v1alpha1.DeviceAuthService/ListWebAuthnCredentials",
    "https://hub.example.ts.net/nerv.v1alpha1.DeviceAuthService/RevokeWebAuthnCredential",
  ]);
});

test("TCB 最小 WebAuthn 注册导出物理裁剪至 Begin/Finish 两个 RPC 且零 v1alpha1 管理面依赖", async () => {
  const { createTcbWebAuthnClient } = await import("../src/tcb_webauthn");
  const calledUrls: string[] = [];
  const mockFetch: typeof globalThis.fetch = async (input) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
    calledUrls.push(url);
    if (url.endsWith("/nerv.v1alpha1.ConsoleApprovalService/SubmitCardDecision")) {
      return new Response(
        JSON.stringify({
          cardState: "CARD_STATE_APPLIED",
          newCardRev: "3",
        }),
        { status: 200, headers: { "content-type": "application/json" } },
      );
    }

    return new Response(JSON.stringify({}), {
      status: 200,
      headers: { "content-type": "application/json" },
    });
  };

  const tcbWebAuthn = createTcbWebAuthnClient({
    baseUrl: "https://tcb.example.ts.net",
    fetch: mockFetch,
  });
  assert.deepEqual(Object.keys(tcbWebAuthn).sort(), [
    "beginWebAuthnRegister",
    "finishWebAuthnRegister",
  ]);

  await tcbWebAuthn.beginWebAuthnRegister({ origin: "https://tcb.example.ts.net" });
  await tcbWebAuthn.finishWebAuthnRegister({
    challengeId: "chg-tcb-1",
    credentialId: "cred-tcb-1",
    publicKeySpkiDer: new Uint8Array([0x30, 0x59]),
    clientDataJson: encoder.encode('{"type":"webauthn.create"}'),
    label: "YubiKey",
  });
  assert.deepEqual(calledUrls, [
    "https://tcb.example.ts.net/nerv.v1alpha1.DeviceAuthService/BeginWebAuthnRegister",
    "https://tcb.example.ts.net/nerv.v1alpha1.DeviceAuthService/FinishWebAuthnRegister",
  ]);
});

test("Wave 2 v1alpha1 新增 AgentActivity / TaskBoard 客户端与 SurfaceDetail 回放字段完整可用且隔离于主入口", async () => {
  const v1aMod = await import("../src/v1alpha1");
  const mainMod = await import("../src/index");
  const tcbMod = await import("../src/tcb_webauthn");

  // 红线校验：主入口与 TCB 入口绝不泄露 v1alpha1 服务或偏好接口
  assert.equal("AgentActivityService" in mainMod, false);
  assert.equal("TaskBoardService" in mainMod, false);
  assert.equal("ConsoleApprovalService" in mainMod, false);
  assert.equal("createV1Alpha1Clients" in mainMod, false);
  assert.equal("AgentActivityService" in tcbMod, false);
  assert.equal("TaskBoardService" in tcbMod, false);
  assert.equal("ConsoleApprovalService" in tcbMod, false);

  const calls: Array<{ url: string; body: Record<string, unknown> }> = [];
  const mockFetch: typeof globalThis.fetch = async (input, init) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
    const rawBody = init?.body ? await new Response(init.body).text() : "{}";
    calls.push({ url, body: JSON.parse(rawBody) as Record<string, unknown> });

    if (url.endsWith("/nerv.v1alpha1.AgentActivityService/ListAgentActivity")) {
      return new Response(
        JSON.stringify({
          items: [
            {
              activitySeq: "42",
              agentId: "agent_worker_1",
              turnId: "turn-9",
              kind: "AGENT_ACTIVITY_KIND_TOOL_CALL",
              title: "run_command",
              summary: "执行 go test",
              detail: "go test ./internal/archtest/...",
              status: "ok",
              sourceRef: "board://hub-a/sw-1/1/18",
              createdAtUnixNs: "1735370000000000000",
            },
          ],
          latestSeq: "42",
          hasMore: true,
          source: "node_store",
        }),
        { status: 200, headers: { "content-type": "application/json" } },
      );
    }

    if (url.endsWith("/nerv.v1alpha1.TaskBoardService/PublishTask")) {
      return new Response(
        JSON.stringify({
          task: {
            taskId: "task_01",
            swarmId: "sw-1",
            title: "补齐活动时间线后端",
            body: "实现 ListAgentActivity 节点持久化回放",
            status: "SWARM_TASK_STATUS_OPEN",
            priority: "SWARM_TASK_PRIORITY_HIGH",
            workstream: "activity-replay",
            assigneeAgentId: "agent_worker_1",
            channel: "main",
            sourceEventUri: "board://hub-a/sw-1/1/27",
            createdBy: "owner_alice",
            createdAtUnixNs: "1735370001000000000",
            updatedAtUnixNs: "1735370001000000000",
          },
          boardSeq: "27",
        }),
        { status: 200, headers: { "content-type": "application/json" } },
      );
    }

    if (url.endsWith("/nerv.v1alpha1.TaskBoardService/ListTasks")) {
      return new Response(
        JSON.stringify({
          tasks: [
            {
              taskId: "task_01",
              swarmId: "sw-1",
              title: "补齐活动时间线后端",
              status: "SWARM_TASK_STATUS_IN_PROGRESS",
              priority: "SWARM_TASK_PRIORITY_HIGH",
              workstream: "activity-replay",
              assigneeAgentId: "agent_worker_1",
              channel: "main",
            },
          ],
        }),
        { status: 200, headers: { "content-type": "application/json" } },
      );
    }

    if (url.endsWith("/nerv.v1alpha1.TaskBoardService/UpdateTask")) {
      return new Response(
        JSON.stringify({
          task: {
            taskId: "task_01",
            swarmId: "sw-1",
            title: "补齐活动时间线后端",
            status: "SWARM_TASK_STATUS_BLOCKED",
            priority: "SWARM_TASK_PRIORITY_URGENT",
            blockedReason: "等待契约合入",
            resultEventUri: "board://hub-a/sw-1/1/30",
          },
        }),
        { status: 200, headers: { "content-type": "application/json" } },
      );
    }

    if (url.endsWith("/nerv.v1alpha1.ConsoleApprovalService/SubmitCardDecision")) {
      return new Response(
        JSON.stringify({
          cardState: "CARD_STATE_APPLIED",
          newCardRev: "3",
        }),
        { status: 200, headers: { "content-type": "application/json" } },
      );
    }

    return new Response(JSON.stringify({}), {
      status: 200,
      headers: { "content-type": "application/json" },
    });
  };

  const v1a = v1aMod.createV1Alpha1Clients({
    baseUrl: "https://hub.example.ts.net",
    fetch: mockFetch,
  });

  // 1. AgentActivityService.ListAgentActivity 调用与枚举/字段解码
  const actRes = await v1a.agentActivity.listAgentActivity({
    agentId: "agent_worker_1",
    afterSeq: 10n,
    limit: 50,
    turnId: "turn-9",
  });
  assert.equal(actRes.items.length, 1);
  assert.equal(actRes.items[0].activitySeq, 42n);
  assert.equal(actRes.items[0].kind, v1aMod.AgentActivityKind.TOOL_CALL);
  assert.equal(actRes.latestSeq, 42n);
  assert.equal(actRes.hasMore, true);
  assert.equal(actRes.source, "node_store");

  // 2. TaskBoardService.PublishTask / ListTasks / UpdateTask 往返
  const pubRes = await v1a.taskBoard.publishTask({
    opKey: {
      issuer: "hub-a",
      subjectId: "owner_alice",
      targetScope: "board://hub-a/sw-1",
      opId: "01950000-0000-7000-8000-000000000101",
    },
    swarmId: "sw-1",
    title: "补齐活动时间线后端",
    body: "实现 ListAgentActivity 节点持久化回放",
    priority: v1aMod.SwarmTaskPriority.HIGH,
    workstream: "activity-replay",
    assigneeAgentId: "agent_worker_1",
    channel: "main",
    wakeAssignee: true,
  });
  assert.equal(pubRes.task?.taskId, "task_01");
  assert.equal(pubRes.task?.status, v1aMod.SwarmTaskStatus.OPEN);
  assert.equal(pubRes.task?.priority, v1aMod.SwarmTaskPriority.HIGH);
  assert.equal(pubRes.boardSeq, 27n);

  const listRes = await v1a.taskBoard.listTasks({
    swarmId: "sw-1",
    statusFilter: v1aMod.SwarmTaskStatus.IN_PROGRESS,
    assigneeAgentId: "agent_worker_1",
    includeCancelled: false,
  });
  assert.equal(listRes.tasks.length, 1);
  assert.equal(listRes.tasks[0].status, v1aMod.SwarmTaskStatus.IN_PROGRESS);

  const updRes = await v1a.taskBoard.updateTask({
    opKey: {
      issuer: "hub-a",
      subjectId: "owner_alice",
      targetScope: "board://hub-a/sw-1",
      opId: "01950000-0000-7000-8000-000000000102",
    },
    swarmId: "sw-1",
    taskId: "task_01",
    status: v1aMod.SwarmTaskStatus.BLOCKED,
    priority: v1aMod.SwarmTaskPriority.URGENT,
    blockedReason: "等待契约合入",
    resultEventUri: "board://hub-a/sw-1/1/30",
    clearAssignee: true,
  });
  assert.equal(updRes.task?.status, v1aMod.SwarmTaskStatus.BLOCKED);
  assert.equal(updRes.task?.priority, v1aMod.SwarmTaskPriority.URGENT);
  assert.equal(updRes.task?.blockedReason, "等待契约合入");

  assert.deepEqual(
    calls.map((c) => c.url),
    [
      "https://hub.example.ts.net/nerv.v1alpha1.AgentActivityService/ListAgentActivity",
      "https://hub.example.ts.net/nerv.v1alpha1.TaskBoardService/PublishTask",
      "https://hub.example.ts.net/nerv.v1alpha1.TaskBoardService/ListTasks",
      "https://hub.example.ts.net/nerv.v1alpha1.TaskBoardService/UpdateTask",
    ],
  );
  assert.equal(calls[0].body.afterSeq, "10");
  assert.equal(calls[1].body.wakeAssignee, true);
  assert.equal(calls[3].body.clearAssignee, true);

  // 3. SurfaceDetail 回放请求字段与 SurfaceChunkKind 枚举完整导出
  const watchReq = create(v1aMod.WatchSurfaceDetailRequestSchema, {
    subscriptionId: "sub-replay-1",
    interestRev: 2n,
    agentIds: ["agent_worker_1"],
    replayRecent: true,
    afterSeq: 15n,
  });
  assert.equal(watchReq.replayRecent, true);
  assert.equal(watchReq.afterSeq, 15n);

  const detailChunk = create(v1aMod.SurfaceDetailChunkSchema, {
    agentId: "agent_worker_1",
    chunkKind: "tool_call",
    kind: v1aMod.SurfaceChunkKind.TOOL_CALL,
    chunkSeq: 16n,
    turnId: "turn-9",
    payload: encoder.encode('{"tool":"read_file"}'),
  });
  assert.equal(detailChunk.kind, v1aMod.SurfaceChunkKind.TOOL_CALL);
  assert.equal(detailChunk.chunkSeq, 16n);
  assert.equal(detailChunk.turnId, "turn-9");
  assert.equal(v1aMod.SurfaceChunkKind.TOOL_RESULT, 7);
  assert.equal(v1aMod.SurfaceChunkKind.TURN_EVENT, 8);
  assert.equal(v1aMod.SurfaceChunkKind.ERROR, 9);

  // 4. ConsoleApprovalService.SubmitCardDecision 往返（仅归属 v1alpha1）
  const approvalRes = await v1a.consoleApproval.submitCardDecision({
    opKey: {
      issuer: "hub-a",
      subjectId: "owner_alice",
      targetScope: "card_01",
      opId: "01950000-0000-7000-8000-000000000103",
    },
    cardId: "card_01",
    expectedCardRev: 1n,
    decisionOptionId: "approve",
  });
  assert.equal(approvalRes.newCardRev, 3n);
  assert.equal(
    calls[calls.length - 1].url,
    "https://hub.example.ts.net/nerv.v1alpha1.ConsoleApprovalService/SubmitCardDecision",
  );
  assert.equal(calls[calls.length - 1].body.cardId, "card_01");
  assert.equal(calls[calls.length - 1].body.decisionOptionId, "approve");
});
