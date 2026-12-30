import assert from "node:assert/strict";
import test from "node:test";
import {
  canonicalDmChannel,
  decodeDmChannel,
  dmChannelInvolves,
  encodeDmChannel,
  extractSeqFromRefUri,
  formatChannelLabel,
  formatPercent,
  formatTokens,
  formatUsageCost,
  formatWorktreeDiff,
  isAllowedMarkdownHref,
  isDmChannel,
  parseDmChannel,
  parseMarkdownInlines,
  parsePositiveSeq,
  parseSafeMarkdown,
  peerFromDmChannel,
  resolveAgentDisplayName,
  resolveRefRoute,
  resolveSwarmDisplayName,
  resolveSwarmSubtitle,
  splitHighlightSegments,
  stripTrailingRefPunctuation,
} from "../src/index";

test("安全 Markdown + Unified Diff AST 解析与危险协议拦截", () => {
  const input = [
    "# 标题一",
    "",
    "正文含 **强调**、`inlineCode`、[安全链接](https://example.com/doc)、[危险脚本](javascript:alert(1))、[HTTP链接](http://insecure.local)。",
    "",
    "- 项一：msg://12",
    "- 项二：mem://mem-abc",
    "",
    "```diff",
    "--- a/foo.ts",
    "+++ b/foo.ts",
    "@@ -1,2 +1,2 @@",
    "-old",
    "+new",
    "```",
  ].join("\n");

  const blocks = parseSafeMarkdown(input);
  assert.equal(blocks.length, 4);
  assert.equal(blocks[0]?.kind, "heading");
  assert.equal(blocks[1]?.kind, "paragraph");
  assert.equal(blocks[2]?.kind, "list");
  assert.equal(blocks[3]?.kind, "code");

  if (blocks[1]?.kind === "paragraph") {
    const links = blocks[1].inlines.filter((x) => x.kind === "link");
    assert.deepEqual(links, [
      { kind: "link", label: "安全链接", href: "https://example.com/doc", isNervRef: false },
    ]);
    // javascript: 与默认 http: 均降级为安全纯文本
    const textJoined = blocks[1].inlines
      .filter((x) => x.kind === "text")
      .map((x) => x.text)
      .join("");
    assert.equal(textJoined.includes("危险脚本"), true);
    assert.equal(textJoined.includes("HTTP链接"), true);
  }

  assert.equal(isAllowedMarkdownHref("javascript:alert(1)"), false);
  assert.equal(isAllowedMarkdownHref("http://localhost:8080"), false);
  assert.equal(isAllowedMarkdownHref("http://localhost:8080", { allowHttp: true }), true);
  assert.equal(isAllowedMarkdownHref("https://nerv.dev"), true);

  if (blocks[3]?.kind === "code") {
    assert.equal(blocks[3].language, "diff");
    assert.equal(blocks[3].isDiff, true);
    assert.equal(blocks[3].lines.length, 5);
  }

  // 无语言标记但包含 unified diff hunk 标记的代码块也自动识别为 diff
  const autoDiff = parseSafeMarkdown("```\n@@ -1 +1 @@\n-a\n+b\n```");
  assert.equal(autoDiff[0]?.kind, "code");
  if (autoDiff[0]?.kind === "code") {
    assert.equal(autoDiff[0].isDiff, true);
  }
});

test("Markdown NERV URI 识别：剥离中英文尾部标点、识别反引号规范 URI 并拒绝非规范示例", () => {
  const sha = "a".repeat(64);
  const sample =
    `详见 room://room-abc#6。另外参考 forum://fth-99#2，以及 (msg://42) 和 【mem://mem-7】、` +
    `\`artifact://${sha}\`，但 \`pnpm test\` 与 \`room://...\` 保持为代码。`;

  const inlines = parseMarkdownInlines(sample);
  const refs = inlines.filter((t) => t.kind === "link" && t.isNervRef);
  assert.deepEqual(
    refs.map((r) => (r.kind === "link" ? r.href : "")),
    ["room://room-abc#6", "forum://fth-99#2", "msg://42", "mem://mem-7", `artifact://${sha}`],
  );

  const codes = inlines.filter((t) => t.kind === "code");
  assert.deepEqual(
    codes.map((c) => (c.kind === "code" ? c.text : "")),
    ["pnpm test", "room://..."],
  );

  // 直接测试标点剥离函数
  assert.deepEqual(stripTrailingRefPunctuation("room://room-1#3。"), {
    uri: "room://room-1#3",
    trailing: "。",
  });
  assert.deepEqual(stripTrailingRefPunctuation("forum://fth-2#9.)】」"), {
    uri: "forum://fth-2#9",
    trailing: ".)】」",
  });

  // 确认标点未丢失
  const textCombined = inlines
    .map((t) => (t.kind === "link" ? t.label : t.text))
    .join("");
  assert.equal(textCombined.includes("。另外参考 "), true);
  assert.equal(textCombined.includes("，以及 (msg://42) 和 【mem://mem-7】"), true);

  // 覆盖全量中英文相邻标点（。，、；：！？）】」.,;:!?)]）并验证无字符丢失
  const punctSample =
    "（room://r-1#2）、【forum://f-1#3】「msg://4」；mem://m-5：room://r-1#6！room://r-1#7？" +
    "room://r-1#8. room://r-1#9, room://r-1#10; room://r-1#11: (room://r-1#12) [room://r-1#13]";
  const punctInlines = parseMarkdownInlines(punctSample);
  assert.deepEqual(
    punctInlines.filter((t) => t.kind === "link" && t.isNervRef).map((t) => (t.kind === "link" ? t.href : "")),
    [
      "room://r-1#2",
      "forum://f-1#3",
      "msg://4",
      "mem://m-5",
      "room://r-1#6",
      "room://r-1#7",
      "room://r-1#8",
      "room://r-1#9",
      "room://r-1#10",
      "room://r-1#11",
      "room://r-1#12",
      "room://r-1#13",
    ],
  );
  assert.equal(
    punctInlines.map((t) => (t.kind === "link" ? t.label : t.text)).join(""),
    punctSample,
  );
});

test("resolveRefRoute、extractSeqFromRefUri、DM 通道、Naming 与 Format 纯函数", () => {
  const sha = "f0".repeat(32);

  assert.deepEqual(resolveRefRoute(`artifact://${sha}`), {
    kind: "artifact",
    path: `/artifacts/${sha}`,
    label: "查看制品 ↗",
    isScopeOnly: false,
    targetId: sha,
  });
  assert.deepEqual(resolveRefRoute("msg://18", { swarmId: "sw-1" }), {
    kind: "msg",
    path: "/board/sw-1?seq=18",
    label: "查看消息 #18 ↗",
    isScopeOnly: false,
    targetId: "18",
    seq: 18,
  });
  assert.deepEqual(resolveRefRoute("room://room-1#4"), {
    kind: "room",
    path: "/rooms/room-1?seq=4",
    label: "查看会议发言 ↗",
    isScopeOnly: false,
    targetId: "room-1",
    seq: 4,
  });
  assert.deepEqual(resolveRefRoute("forum://fth-1"), {
    kind: "forum",
    path: "/forums/fth-1",
    label: "打开主题帖 ↗",
    isScopeOnly: true,
    targetId: "fth-1",
    seq: undefined,
  });
  assert.equal(resolveRefRoute("invalid://abc"), null);

  assert.equal(parsePositiveSeq("25"), 25);
  assert.equal(parsePositiveSeq("0"), undefined);
  assert.equal(extractSeqFromRefUri("room://r-1#9"), 9);
  assert.equal(extractSeqFromRefUri("msg://7"), 7);
  assert.equal(extractSeqFromRefUri("mem://m-1"), undefined);

  assert.equal(encodeDmChannel("@verifier"), "dm:verifier");
  assert.equal(encodeDmChannel("worker-1", "coordinator"), "dm:coordinator:worker-1");
  assert.equal(canonicalDmChannel("Worker-1", "Coordinator"), "dm:coordinator:worker-1");
  assert.equal(canonicalDmChannel("a", ""), "");
  assert.equal(decodeDmChannel("dm:verifier"), "verifier");
  assert.equal(decodeDmChannel("dm:worker-1:coordinator"), "coordinator:worker-1");
  assert.deepEqual(parseDmChannel("DM:Worker-1:Alice"), { a: "alice", b: "worker-1", canonical: true });
  assert.deepEqual(parseDmChannel("dm:verifier"), { a: "verifier", canonical: false });
  assert.equal(parseDmChannel("dm:"), null);
  assert.equal(parseDmChannel("dm::b"), null);
  assert.equal(parseDmChannel("dm:a:"), null);
  assert.equal(parseDmChannel("dm:a:b:c"), null);
  assert.equal(isDmChannel("dm:a:b"), true);
  assert.equal(isDmChannel("dm:a:b:c"), false);
  assert.equal(dmChannelInvolves("dm:alice:bob", "alice", "bob"), true);
  assert.equal(dmChannelInvolves("dm:alice:bob", "alice", "carol"), false);
  assert.equal(dmChannelInvolves("dm:bob", "alice", "alice"), true);
  assert.equal(peerFromDmChannel("dm:alice:bob", "alice"), "bob");
  assert.equal(peerFromDmChannel("dm:alice:bob", "bob"), "alice");
  assert.equal(peerFromDmChannel("dm:alice:bob", "carol", "bob"), "alice");
  assert.equal(formatChannelLabel(""), "主频道");
  assert.equal(formatChannelLabel("dm:verifier"), "私信 @verifier");
  assert.equal(formatChannelLabel("dm:worker-1:coordinator"), "私信 @coordinator ↔ @worker-1");
  assert.equal(formatChannelLabel("#design"), "#design");

  assert.equal(formatTokens(undefined), "—");
  assert.equal(formatTokens(-1), "—");
  assert.equal(formatTokens(0), "0");
  assert.equal(formatTokens(850), "850");
  assert.equal(formatTokens(1000), "1K");
  assert.equal(formatTokens(12500), "12.5K");
  assert.equal(formatTokens(150000), "150K");
  assert.equal(formatTokens(1_250_000), "1.25M");

  assert.equal(formatUsageCost(undefined), "未知");
  assert.equal(
    formatUsageCost({
      turns: 3,
      usage_reported_turns: 0,
      billable_input_tokens: 0,
      billable_output_tokens: 0,
      cache_read_tokens: 0,
      cache_write_tokens: 0,
      known_cost_usd: 0,
      cost_known_turns: 0,
      cost_unknown_turns: 3,
      total_duration_ms: 4000,
      avg_duration_ms: 1333,
      usage_coverage: "none",
    }),
    "未知",
  );
  assert.equal(
    formatUsageCost({
      turns: 2,
      usage_reported_turns: 2,
      billable_input_tokens: 5000,
      billable_output_tokens: 1200,
      cache_read_tokens: 2000,
      cache_write_tokens: 500,
      known_cost_usd: 0.42,
      cost_known_turns: 2,
      cost_unknown_turns: 0,
      total_duration_ms: 8200,
      avg_duration_ms: 4100,
      usage_coverage: "full",
    }),
    "$0.42",
  );
  assert.equal(
    formatUsageCost({
      turns: 3,
      usage_reported_turns: 2,
      billable_input_tokens: 5000,
      billable_output_tokens: 1200,
      cache_read_tokens: 2000,
      cache_write_tokens: 500,
      known_cost_usd: 0.0032,
      cost_known_turns: 2,
      cost_unknown_turns: 1,
      total_duration_ms: 9000,
      avg_duration_ms: 3000,
      usage_coverage: "partial",
    }),
    "$0.0032+",
  );

  assert.equal(formatPercent(undefined), "—");
  assert.equal(formatPercent(0.736), "74%");
  assert.equal(
    formatWorktreeDiff({ changed_files: ["a.ts", "b.ts"], insertions: 12, deletions: 4, dirty: true }),
    "+12 -4 (2 文件)",
  );

  const lookup = {
    swarms: [
      {
        id: "sw-1",
        title: "前端独立重构",
        work_dir: "/home/dev/nerv-swarm",
        project_id: "project.1234",
        owner_id: "alice",
        status: "active" as const,
        head: 5,
        agent_count: 2,
        active_agents: 2,
        working_agents: 1,
        waiting_agents: 1,
        pending_escalations: 0,
        debate_count: 0,
        created_at: "2026-12-30T00:00:00Z",
        updated_at: "2026-12-30T00:00:00Z",
      },
    ],
  };
  assert.equal(resolveSwarmDisplayName("sw-1", lookup), "前端独立重构");
  assert.equal(resolveSwarmSubtitle("sw-1", lookup), "nerv-swarm");
  assert.equal(
    resolveAgentDisplayName("ag-1", [{ id: "ag-1", name: "worker-1" }]),
    "worker-1",
  );

  assert.deepEqual(splitHighlightSegments("NERV 蜂群架构", "蜂群"), [
    { text: "NERV ", hit: false },
    { text: "蜂群", hit: true },
    { text: "架构", hit: false },
  ]);
});
