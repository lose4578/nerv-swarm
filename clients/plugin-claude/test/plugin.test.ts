import assert from "node:assert/strict";
import test from "node:test";
import {
  buildTraceJumpDescriptor,
  generateClaudeHooksInstall,
  generateClaudeHooksUninstall,
  NERV_CLAUDE_HOOK_MARKER,
  sha256Hex,
} from "../src/index";

test("Claude Hook 生成器：非侵入、幂等且 100% SHA-256 可逆零残留", async () => {
  // 含自定义缩进与已有用户 Hook 的原始配置
  const original = `{\n  "model": "claude-sonnet",\n  "hooks": {\n    "Stop": [{"matcher": "Bash", "hooks": [{"type": "command", "command": "echo user"}]}]\n  }\n}\n`;
  const origHash = await sha256Hex(original);

  const installed1 = await generateClaudeHooksInstall(original, {
    nervctlBin: "/usr/local/bin/nervctl",
  });
  assert.equal(installed1.originalSha256, origHash);
  assert.ok(installed1.installedContent.includes(NERV_CLAUDE_HOOK_MARKER));
  assert.ok(installed1.installedContent.includes("echo user"));

  // 二次重复安装幂等（不重复追加托管项）
  const installed2 = await generateClaudeHooksInstall(installed1.installedContent, {
    nervctlBin: "/usr/local/bin/nervctl",
  });
  assert.equal(installed2.installedSha256, installed1.installedSha256);

  // 带快照卸载：SHA-256 100% 逐字节还原
  const restored = await generateClaudeHooksUninstall(installed1.installedContent, installed1);
  assert.equal(restored.shouldDeleteFile, false);
  assert.equal(restored.content, original);
  assert.equal(restored.sha256, origHash);

  // 原文件不存在场景：卸载后标记删除零残留
  const freshInstall = await generateClaudeHooksInstall(null, { nervctlBin: "nervctl" });
  const freshUninstall = await generateClaudeHooksUninstall(
    freshInstall.installedContent,
    freshInstall,
  );
  assert.equal(freshUninstall.shouldDeleteFile, true);

  // trace_id 跳转描述符
  const jump = buildTraceJumpDescriptor("trace-123", "https://hub.example.ts.net");
  assert.equal(jump.consoleUrl, "https://hub.example.ts.net/?trace_id=trace-123");
});
