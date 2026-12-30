import assert from "node:assert/strict";
import test from "node:test";
import {
  buildApiUrl,
  createNervClient,
  formatArtifactURI,
  formatForumURI,
  formatMemoryURI,
  formatMessageURI,
  formatRoomURI,
  isNervApiError,
  NervApiError,
  parseNervURI,
  SSEFrameParser,
  tryParseNervURI,
  type NervSSEEvent,
  type SSEConnectionState,
} from "../src/index";

function jsonResponse(body: unknown, status = 200, headers?: Record<string, string>): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json; charset=utf-8", ...headers },
  });
}

function streamResponse(chunks: readonly string[], status = 200): Response {
  const encoder = new TextEncoder();
  const body = new ReadableStream<Uint8Array>({
    start(controller) {
      for (const chunk of chunks) {
        controller.enqueue(encoder.encode(chunk));
      }
      controller.close();
    },
  });
  return new Response(body, {
    status,
    headers: { "Content-Type": "text/event-stream; charset=utf-8" },
  });
}

test("parseNervURI 支持 artifact/msg/mem/room/forum 规范格式并严格拒绝非法输入", () => {
  const shaUpper = "A1".repeat(32);
  const shaLower = "a1".repeat(32);

  assert.deepEqual(parseNervURI(`artifact://${shaUpper}`), {
    scheme: "artifact",
    raw: `artifact://${shaLower}`,
    sha256: shaLower,
  });
  assert.equal(formatArtifactURI(shaUpper), `artifact://${shaLower}`);

  assert.deepEqual(parseNervURI("msg://42"), {
    scheme: "msg",
    raw: "msg://42",
    seq: 42,
  });
  assert.equal(formatMessageURI(42), "msg://42");

  assert.deepEqual(parseNervURI("mem://mem-abc_1"), {
    scheme: "mem",
    raw: "mem://mem-abc_1",
    id: "mem-abc_1",
  });
  assert.equal(formatMemoryURI("mem-abc_1"), "mem://mem-abc_1");

  assert.deepEqual(parseNervURI("room://room-1234"), {
    scheme: "room",
    raw: "room://room-1234",
    id: "room-1234",
  });
  assert.deepEqual(parseNervURI("room://room-1234#7"), {
    scheme: "room",
    raw: "room://room-1234#7",
    id: "room-1234",
    seq: 7,
  });
  assert.equal(formatRoomURI("room-1234", 7), "room://room-1234#7");

  assert.deepEqual(parseNervURI("forum://fth-99"), {
    scheme: "forum",
    raw: "forum://fth-99",
    id: "fth-99",
  });
  assert.deepEqual(parseNervURI("forum://fth-99#12"), {
    scheme: "forum",
    raw: "forum://fth-99#12",
    id: "fth-99",
    seq: 12,
  });
  assert.equal(formatForumURI("fth-99", 12), "forum://fth-99#12");

  const invalidSamples = [
    "",
    "https://example.com",
    "board://sw-1/1",
    "artifact://deadbeef",
    `artifact://${"g".repeat(64)}`,
    "msg://0",
    "msg://-3",
    "msg://abc",
    "mem://",
    "mem://a/b",
    "room://",
    "room://...",
    "room://<id>",
    "room://r1#0",
    "room://r1#abc",
    "room://r1#1#2",
    "forum://f1#",
    "forum://f1/extra",
  ];
  for (const sample of invalidSamples) {
    assert.throws(() => parseNervURI(sample), `应拒绝非法 URI: ${sample}`);
    assert.equal(tryParseNervURI(sample), null);
  }
});

test("buildApiUrl 与全量 22+ REST 端点 URL 拼装、查询参数及 Bearer Token 透传", async () => {
  assert.equal(buildApiUrl("http://127.0.0.1:8080///", "/v1/status"), "http://127.0.0.1:8080/v1/status");
  assert.equal(buildApiUrl("", "/v1/swarms", { status: "active", include: "agents" }), "/v1/swarms?status=active&include=agents");

  const calls: Array<{ url: string; method: string; auth: string | null; actor: string | null; body?: string }> = [];
  const sha = "b2".repeat(32);

  const mockFetch: typeof globalThis.fetch = async (input, init) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
    const headers = new Headers(init?.headers);
    calls.push({
      url,
      method: init?.method ?? "GET",
      auth: headers.get("Authorization"),
      actor: headers.get("X-Nerv-Actor"),
      body: typeof init?.body === "string" ? init.body : undefined,
    });

    if (url.endsWith(`/v1/artifacts/${sha}`)) {
      return new Response("hello 制品文本", {
        status: 200,
        headers: {
          "Content-Type": "text/plain; charset=utf-8",
          "X-Nerv-Artifact-SHA256": sha,
          "X-Nerv-Artifact-URI": `artifact://${sha}`,
          "Content-Disposition": 'inline; filename="note.txt"',
        },
      });
    }
    return jsonResponse({ ok: true });
  };

  const client = createNervClient({
    baseUrl: "http://127.0.0.1:9090/",
    token: "secret-token-1",
    actor: "alice",
    fetch: mockFetch,
  });

  await client.healthz();
  await client.getStatus();
  await client.listSwarms({ status: "active", include: "agents" });
  await client.createSwarm({ title: "重构", work_dir: "/repo" });
  await client.getSwarm("sw/1", { include_resolved: false });
  await client.stopSwarm("sw-1");
  await client.getMessages("sw-1", { since: 10, seqs: [11, 12], tail: 20, channel: "#design", limit: 50 });
  await client.postChat("sw-1", { text: "请继续", refs: ["msg://5"], resolve_escalation_ids: ["esc-1"] });
  await client.resolveEscalation("sw-1", "esc/1");
  await client.getAgentDiff("sw-1", "worker-1", { base: "HEAD~1", file: "src/a.ts", max_bytes: 4096 });
  await client.getArtifactMeta(`artifact://${sha}`);
  const art = await client.getArtifact(sha);
  await client.searchMemory({ project_id: "project.1234", q: "路由", limit: 10 });
  await client.listRooms({ swarm_id: "sw-1" });
  await client.createRoom({ swarm_id: "sw-1", topic: "方案评审", mode: "blind", rounds: 2 });
  await client.getRoom("room-1", { since: 3, limit: 25 });
  await client.postRoomMessage("room-1", { text: "@worker-1 请评审", reply_to_seq: 2 });
  await client.closeRoom("room-1", { summary: "已达成共识" });
  await client.listForumThreads({ project_id: "global", q: "SSE", category: "adr", status: "pinned", limit: 15 });
  await client.createForumThread({ title: "ADR-01", body: "采用纯 HTTP+SSE", category: "adr" });
  await client.getForumThread("fth-1", { since: 1, limit: 30 });
  await client.postForumReply("fth-1", { text: "同意" });
  await client.updateForumThread("fth-1", { status: "resolved" });

  assert.equal(art.encoding, "utf-8");
  assert.equal(art.text, "hello 制品文本");
  assert.equal(art.filename, "note.txt");
  assert.equal(art.uri, `artifact://${sha}`);

  // 确认每次请求均正确携带 Bearer Token 与 X-Nerv-Actor
  for (const c of calls) {
    assert.equal(c.auth, "Bearer secret-token-1");
    assert.equal(c.actor, "alice");
  }

  assert.deepEqual(
    calls.map((c) => `${c.method} ${c.url.replace("http://127.0.0.1:9090", "")}`),
    [
      "GET /healthz",
      "GET /v1/status",
      "GET /v1/swarms?status=active&include=agents",
      "POST /v1/swarms",
      "GET /v1/swarms/sw%2F1?include_resolved=0",
      "POST /v1/swarms/sw-1/stop",
      "GET /v1/swarms/sw-1/messages?since=10&seqs=11%2C12&tail=20&channel=%23design&limit=50",
      "POST /v1/swarms/sw-1/chat",
      "POST /v1/swarms/sw-1/escalations/esc%2F1/resolve",
      "GET /v1/swarms/sw-1/agents/worker-1/diff?base=HEAD%7E1&file=src%2Fa.ts&max_bytes=4096",
      `GET /v1/artifacts/${sha}?meta=1`,
      `GET /v1/artifacts/${sha}`,
      "GET /v1/memory?project_id=project.1234&q=%E8%B7%AF%E7%94%B1&limit=10",
      "GET /v1/rooms?swarm_id=sw-1",
      "POST /v1/rooms",
      "GET /v1/rooms/room-1?since=3&limit=25",
      "POST /v1/rooms/room-1/messages",
      "POST /v1/rooms/room-1/close",
      "GET /v1/forum/threads?project_id=global&q=SSE&category=adr&status=pinned&limit=15",
      "POST /v1/forum/threads",
      "GET /v1/forum/threads/fth-1?since=1&limit=30",
      "POST /v1/forum/threads/fth-1/replies",
      "PATCH /v1/forum/threads/fth-1",
    ],
  );
});

test("getArtifact 对二进制载荷自动按 base64 编码返回", async () => {
  const sha = "c3".repeat(32);
  const rawBytes = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 0xff, 0x00]);
  const client = createNervClient({
    baseUrl: "http://127.0.0.1:8080",
    fetch: async () =>
      new Response(rawBytes, {
        status: 200,
        headers: {
          "Content-Type": "image/png",
          "X-Nerv-Artifact-SHA256": sha,
          "X-Nerv-Artifact-URI": `artifact://${sha}`,
        },
      }),
  });

  const payload = await client.getArtifact(sha);
  assert.equal(payload.encoding, "base64");
  assert.equal(payload.text, undefined);
  assert.equal(payload.base64, Buffer.from(rawBytes).toString("base64"));
  assert.equal(payload.size, rawBytes.length);
});

test("NervApiError 精确解包后端 JSON { code, error } 与非 JSON 错误体", async () => {
  const client = createNervClient({
    baseUrl: "http://127.0.0.1:8080",
    fetch: async (input) => {
      const url = String(input);
      if (url.includes("/stop")) {
        return jsonResponse({ code: "swarm_stopped", error: "目标蜂群已停止" }, 409);
      }
      return new Response("upstream bad gateway", { status: 502 });
    },
  });

  await assert.rejects(
    () => client.stopSwarm("sw-1"),
    (err: unknown) => {
      assert.equal(isNervApiError(err), true);
      if (err instanceof NervApiError) {
        assert.equal(err.status, 409);
        assert.equal(err.code, "swarm_stopped");
        assert.equal(err.message, "目标蜂群已停止");
      }
      return true;
    },
  );

  await assert.rejects(
    () => client.getStatus(),
    (err: unknown) => {
      assert.equal(err instanceof NervApiError, true);
      if (err instanceof NervApiError) {
        assert.equal(err.status, 502);
        assert.equal(err.code, "internal_error");
        assert.equal(err.message, "upstream bad gateway");
      }
      return true;
    },
  );
});

test("SSEFrameParser 增量切片解析（含 CRLF、跨分片、心跳注释与多行 data）", () => {
  const frames: Array<{ event: string; id?: string; data: string; retry?: number }> = [];
  const comments: string[] = [];
  const parser = new SSEFrameParser({
    onFrame: (f) => frames.push(f),
    onComment: (c) => comments.push(c),
  });

  parser.feed(": ping\r\n\r\nid: 10\revent: message\r\ndata: {\"kind\":\"message\",");
  parser.feed("\"seq\":10}\r\n\r\nretry: 1200\nevent: room\ndata: line1\ndata: line2\n\n");
  parser.flush();

  assert.deepEqual(comments, ["ping"]);
  assert.deepEqual(frames, [
    { event: "message", id: "10", data: '{"kind":"message","seq":10}', retry: undefined },
    { event: "room", id: undefined, data: "line1\nline2", retry: 1200 },
  ]);
});

test("subscribeSwarmEvents 携带 Bearer Token 流式解析全事件并在断连后携带 Last-Event-ID 重连", async () => {
  const seenHeaders: Array<{ auth: string | null; lastEventId: string | null }> = [];
  let callCount = 0;

  const mockFetch: typeof globalThis.fetch = async (_input, init) => {
    callCount += 1;
    const headers = new Headers(init?.headers);
    seenHeaders.push({
      auth: headers.get("Authorization"),
      lastEventId: headers.get("Last-Event-ID"),
    });

    if (callCount === 1) {
      return streamResponse([
        ": ping\n\n",
        "id: 7\nevent: message\ndata: ",
        '{"kind":"message","swarm_id":"sw-1","seq":7,"message":{"seq":7,"swarm_id":"sw-1","sender_name":"coordinator","actor_id":"c1","owner_id":"o1","text":"hi","created_at":"2026-12-30T00:00:00Z"},"published_at":"2026-12-30T00:00:00Z"}\n\n',
      ]);
    }

    return streamResponse([
      'event: snapshot\ndata: {"swarm_id":"sw-1","agents":[],"debates":[],"rooms":[],"head":8}\n\n',
      'id: 8\nevent: message\ndata: {"kind":"message","swarm_id":"sw-1","seq":8,"message":{"seq":8,"swarm_id":"sw-1","sender_name":"worker-1","actor_id":"w1","owner_id":"o1","text":"done","created_at":"2026-12-30T00:01:00Z"},"published_at":"2026-12-30T00:01:00Z"}\n\n',
      'event: arbiter\ndata: {"kind":"arbiter","swarm_id":"sw-1","arbiter":{"record_id":"arb-1","target_agent":"worker-1","decision":"continue","reason":"ok"},"published_at":"2026-12-30T00:01:05Z"}\n\n',
    ]);
  };

  const client = createNervClient({
    baseUrl: "http://127.0.0.1:8080",
    token: "sse-bearer-token",
    fetch: mockFetch,
  });

  const events: NervSSEEvent[] = [];
  const states: SSEConnectionState[] = [];
  const heartbeats: string[] = [];

  const sub = client.subscribeSwarmEvents("sw-1", {
    initialRetryMs: 10,
    maxRetries: 1,
    onHeartbeat: (c) => heartbeats.push(c),
    onStateChange: (s) => states.push(s),
    onEvent: (ev) => {
      events.push(ev);
      if (ev.event === "arbiter") {
        sub.close();
      }
    },
  });

  await sub.done;

  assert.equal(callCount, 2);
  assert.deepEqual(seenHeaders, [
    { auth: "Bearer sse-bearer-token", lastEventId: null },
    { auth: "Bearer sse-bearer-token", lastEventId: "7" },
  ]);
  assert.equal(sub.lastEventId, "8");
  assert.deepEqual(heartbeats, ["ping"]);
  assert.deepEqual(
    events.map((e) => e.event),
    ["message", "snapshot", "message", "arbiter"],
  );
  assert.equal(states[0], "connecting");
  assert.equal(states.includes("reconnecting"), true);
  assert.equal(states[states.length - 1], "closed");
});

test("subscribeEvents 遇到 401 鉴权错误立即失败不盲目重试", async () => {
  let attempts = 0;
  const errors: Error[] = [];
  const client = createNervClient({
    baseUrl: "http://127.0.0.1:8080",
    fetch: async () => {
      attempts += 1;
      return jsonResponse({ code: "unauthenticated", error: "访问令牌无效" }, 401);
    },
  });

  const sub = client.subscribeEvents({
    initialRetryMs: 10,
    maxRetries: 3,
    onEvent: () => {},
    onError: (err) => errors.push(err),
  });

  await sub.done;

  assert.equal(attempts, 1);
  assert.equal(errors.length, 1);
  assert.equal(isNervApiError(errors[0]), true);
  assert.equal((errors[0] as NervApiError).code, "unauthenticated");
});

test("resolveEscalation 与 postChat(resolve_escalation_ids) 精确对齐后端 P0 契约", async () => {
  const captured: Array<{ method: string; url: string; body?: unknown }> = [];
  const client = createNervClient({
    baseUrl: "http://127.0.0.1:8080",
    fetch: async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const body = typeof init?.body === "string" ? JSON.parse(init.body) : undefined;
      captured.push({ method: init?.method ?? "GET", url, body });

      if (url.endsWith("/escalations/esc-7/resolve")) {
        return jsonResponse({
          swarm_id: "sw-1",
          escalation_id: "esc-7",
          resolved_count: 1,
          escalation: {
            id: "esc-7",
            swarm_id: "sw-1",
            target_agent: "worker-1",
            question: "是否允许扩容？",
            resolved: true,
            resolved_at: "2026-12-30T09:00:00Z",
            created_at: "2026-12-30T08:50:00Z",
          },
        });
      }
      return jsonResponse({
        head: 12,
        message: {
          seq: 12,
          swarm_id: "sw-1",
          sender_name: "human",
          actor_id: "human",
          owner_id: "owner",
          text: "批准",
          created_at: "2026-12-30T09:01:00Z",
        },
      }, 201);
    },
  });

  const resolved = await client.resolveEscalation("sw-1", "esc-7");
  assert.equal(resolved.swarm_id, "sw-1");
  assert.equal(resolved.escalation_id, "esc-7");
  assert.equal(resolved.resolved_count, 1);
  assert.equal(resolved.escalation.resolved, true);

  await client.postChat("sw-1", {
    text: "批准",
    resolve_escalation_ids: ["esc-8", "esc-9"],
  });

  assert.deepEqual(captured, [
    {
      method: "POST",
      url: "http://127.0.0.1:8080/v1/swarms/sw-1/escalations/esc-7/resolve",
      body: undefined,
    },
    {
      method: "POST",
      url: "http://127.0.0.1:8080/v1/swarms/sw-1/chat",
      body: {
        text: "批准",
        resolve_escalation_ids: ["esc-8", "esc-9"],
      },
    },
  ]);

  assert.throws(() => client.resolveEscalation("", "esc-7"), /swarmId/);
  assert.throws(() => client.resolveEscalation("sw-1", "  "), /escalationId/);
});
