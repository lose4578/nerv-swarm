import assert from "node:assert/strict";
import test from "node:test";
import { create } from "@bufbuild/protobuf";
import { AgentSchema } from "@nerv/sdk-ts";
import {
  extractSeqFromRefUri,
  parseMarkdownInlines,
  parsePositiveSeq,
  parseSafeMarkdown,
  resolveAgentDisplayName,
  resolveRefRoute,
  stripTrailingRefPunctuation,
} from "../src/index";

test("markdown 引用解析：剥离中英文尾部标点并识别反引号内规范 URI", () => {
  const sha = "a".repeat(64);

  // 1. 剥离中文句号及连续中文叙述，标点留回纯文本
  const inlines1 = parseMarkdownInlines(
    "详见 room://hub-aws/room-1798441817/1/6。另外参考 forum://hub-aws/project.proj_2b1d3e11/1/1，已同步！",
  );
  assert.deepEqual(inlines1, [
    { kind: "text", text: "详见 " },
    {
      kind: "link",
      label: "room://hub-aws/room-1798441817/1/6",
      href: "room://hub-aws/room-1798441817/1/6",
      isNervRef: true,
    },
    { kind: "text", text: "。另外参考 " },
    {
      kind: "link",
      label: "forum://hub-aws/project.proj_2b1d3e11/1/1",
      href: "forum://hub-aws/project.proj_2b1d3e11/1/1",
      isNervRef: true,
    },
    { kind: "text", text: "，已同步！" },
  ]);

  // 2. 覆盖全部指定中英文标点（。，、；：！？）】」.,;:)]）
  const punctSample =
    "（room://hub-aws/r1/1/2）、【forum://hub-aws/global/1/3】「board://hub-aws/sw1/1/4」；" +
    "room://hub-aws/r1/1/5：room://hub-aws/r1/1/6！room://hub-aws/r1/1/7？" +
    "room://hub-aws/r1/1/8. room://hub-aws/r1/1/9, room://hub-aws/r1/1/10; " +
    "room://hub-aws/r1/1/11: (room://hub-aws/r1/1/12) [room://hub-aws/r1/1/13]";
  const punctInlines = parseMarkdownInlines(punctSample);
  const refs = punctInlines.filter((t) => t.kind === "link" && t.isNervRef);
  assert.deepEqual(
    refs.map((r) => (r.kind === "link" ? r.href : "")),
    [
      "room://hub-aws/r1/1/2",
      "forum://hub-aws/global/1/3",
      "board://hub-aws/sw1/1/4",
      "room://hub-aws/r1/1/5",
      "room://hub-aws/r1/1/6",
      "room://hub-aws/r1/1/7",
      "room://hub-aws/r1/1/8",
      "room://hub-aws/r1/1/9",
      "room://hub-aws/r1/1/10",
      "room://hub-aws/r1/1/11",
      "room://hub-aws/r1/1/12",
      "room://hub-aws/r1/1/13",
    ],
  );
  // 确认标点完整保留在纯文本中
  const reconstructed = punctInlines
    .map((t) => (t.kind === "link" ? t.label : t.text))
    .join("");
  assert.equal(reconstructed, punctSample);

  // 直接测试 stripTrailingRefPunctuation
  assert.deepEqual(stripTrailingRefPunctuation("room://hub-aws/r1/1/6。"), {
    uri: "room://hub-aws/r1/1/6",
    trailing: "。",
  });
  assert.deepEqual(stripTrailingRefPunctuation("forum://hub-aws/project.proj_1/1/1.)】」"), {
    uri: "forum://hub-aws/project.proj_1/1/1",
    trailing: ".)】」",
  });

  // 3. 反引号内单独包裹的规范 URI 转为可点击 ref 令牌，普通代码与非规范示例保持 code
  const btInlines = parseMarkdownInlines(
    `引用 \`room://hub-aws/room-1798441817/1/6\`、\`forum://hub-aws/project.proj_2b1d3e11/1/1\`、` +
      `\`board://hub-aws/sw_1/1/9\`、\`artifact://${sha}\`，但 \`pnpm test\` 与 \`room://...\` 仍为代码。`,
  );
  const btRefs = btInlines.filter((t) => t.kind === "link" && t.isNervRef);
  assert.deepEqual(
    btRefs.map((r) => (r.kind === "link" ? r.href : "")),
    [
      "room://hub-aws/room-1798441817/1/6",
      "forum://hub-aws/project.proj_2b1d3e11/1/1",
      "board://hub-aws/sw_1/1/9",
      `artifact://${sha}`,
    ],
  );
  const btCodes = btInlines.filter((t) => t.kind === "code");
  assert.deepEqual(
    btCodes.map((c) => (c.kind === "code" ? c.text : "")),
    ["pnpm test", "room://..."],
  );

  // 块级 Markdown 中列表项也能正确解析反引号与中文标点 URI
  const blocks = parseSafeMarkdown("- 结论来源：`room://hub-aws/room-1798441817/1`。");
  assert.equal(blocks[0]?.kind, "list");
  if (blocks[0]?.kind === "list") {
    assert.equal(
      blocks[0].items[0]?.some(
        (i) => i.kind === "link" && i.isNervRef && i.href === "room://hub-aws/room-1798441817/1",
      ),
      true,
    );
  }
});

test("resolveRefRoute 规范 URI 路由映射、序号解析与可读 Agent 名称解析", () => {
  assert.deepEqual(resolveRefRoute("forum://hub-aws/project.proj_2b1d3e11/1/1"), {
    path: "/forums/project/proj_2b1d3e11?seq=1",
    label: "查看原帖 ↗",
    kind: "forum_project",
    isScopeOnly: false,
    scopeRef: "forum://hub-aws/project.proj_2b1d3e11/1",
    seq: "1",
  });

  assert.deepEqual(resolveRefRoute("forum://hub-aws/global/1/5"), {
    path: "/forums/global?seq=5",
    label: "查看原帖 ↗",
    kind: "forum_global",
    isScopeOnly: false,
    scopeRef: "forum://hub-aws/global/1",
    seq: "5",
  });

  assert.deepEqual(resolveRefRoute("room://hub-aws/room-1798441817/1/6"), {
    path: `/rooms/${encodeURIComponent("room://hub-aws/room-1798441817/1")}?seq=6`,
    label: "打开原文 ↗",
    kind: "room",
    isScopeOnly: false,
    scopeRef: "room://hub-aws/room-1798441817/1",
    seq: "6",
  });

  assert.deepEqual(resolveRefRoute("room://hub-aws/room-1798441817/1"), {
    path: `/rooms/${encodeURIComponent("room://hub-aws/room-1798441817/1")}`,
    label: "进入会议室 ↗",
    kind: "room",
    isScopeOnly: true,
    scopeRef: "room://hub-aws/room-1798441817/1",
    seq: undefined,
  });

  assert.deepEqual(resolveRefRoute("board://hub-aws/sw_alpha/1/42"), {
    path: "/chat/sw_alpha?seq=42",
    label: "打开原文 ↗",
    kind: "board",
    isScopeOnly: false,
    scopeRef: "board://hub-aws/sw_alpha/1",
    seq: "42",
  });

  assert.equal(resolveRefRoute(`artifact://${"b".repeat(64)}`), null);
  assert.equal(resolveRefRoute("https://example.com"), null);
  assert.equal(resolveRefRoute("not-a-uri"), null);

  // 序号解析
  assert.equal(parsePositiveSeq("6"), 6n);
  assert.equal(parsePositiveSeq("0"), undefined);
  assert.equal(parsePositiveSeq("abc"), undefined);
  assert.equal(extractSeqFromRefUri("room://hub-aws/room-1798441817/1/6"), 6n);
  assert.equal(extractSeqFromRefUri("room://hub-aws/room-1798441817/1"), undefined);

  // 可读 Agent 名称解析
  const agents = [
    create(AgentSchema, { agentId: "agent_dc51c318", name: "Coordinator" }),
    create(AgentSchema, { agentId: "agent_aaa11111", name: "Auditor" }),
  ];
  assert.equal(resolveAgentDisplayName("agent_dc51c318", agents), "Coordinator");
  assert.equal(resolveAgentDisplayName("@agent_aaa11111", agents), "Auditor");
  assert.equal(resolveAgentDisplayName("owner_ccwang", agents), "owner_ccwang");
  assert.equal(resolveAgentDisplayName("", agents), "—");
});
