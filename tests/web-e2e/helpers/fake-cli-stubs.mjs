// 为真实 nervd node 构造零公网依赖、100% 确定性的本地主目录结构与驱动探针桩：
// 1. 真实工作目录树（recommended: code/projects、git 仓库标记、普通目录、隐藏目录）；
// 2. codex / claude 本地可执行探针桩（仅响应真实 Driver.Probe 与 ProbeModels，驱动真实多级联 Harness/Model/Effort 下拉）；
//    其余驱动（opencode/acp/antigravity/pi/dsh）故意不放入 PATH，以验证前端 Harness 下拉只展示真实已安装驱动。

import fs from "node:fs";
import path from "node:path";

/** 在指定临时目录创建隔离 Node HOME 与 fake-bin，返回关键路径。 */
export function prepareNodeSandbox(baseDir) {
  const homeDir = path.join(baseDir, "node-home");
  const fakeBinDir = path.join(baseDir, "fake-bin");

  const codeDir = path.join(homeDir, "code");
  const codeSampleRepo = path.join(codeDir, "nerv-sample");
  const projectsDir = path.join(homeDir, "projects");
  const demoRepoDir = path.join(projectsDir, "demo-repo");
  const plainAppDir = path.join(projectsDir, "plain-app");
  const hiddenLabDir = path.join(projectsDir, ".hidden-lab");
  const codexCfgDir = path.join(homeDir, ".codex");
  const claudeCfgDir = path.join(homeDir, ".claude");

  for (const dir of [
    fakeBinDir,
    path.join(codeSampleRepo, ".git"),
    path.join(demoRepoDir, ".git"),
    plainAppDir,
    hiddenLabDir,
    codexCfgDir,
    claudeCfgDir,
  ]) {
    fs.mkdirSync(dir, { recursive: true });
  }

  fs.writeFileSync(path.join(demoRepoDir, "README.md"), "# demo-repo\n", "utf8");
  fs.writeFileSync(path.join(plainAppDir, "notes.txt"), "plain-app\n", "utf8");

  // 真实 codex 配置与模型缓存格式（被 internal/drivers/codex/probe_models.go 直接读取）
  fs.writeFileSync(
    path.join(codexCfgDir, "config.toml"),
    ['model = "gpt-5.4"', 'model_reasoning_effort = "high"', ""].join("\n"),
    "utf8",
  );
  fs.writeFileSync(
    path.join(codexCfgDir, "models_cache.json"),
    JSON.stringify(
      {
        models: [
          {
            slug: "gpt-5.4",
            display_name: "GPT-5.4",
            visibility: "list",
            default_reasoning_level: "high",
            supported_reasoning_levels: [
              { effort: "low" },
              { effort: "medium" },
              { effort: "high" },
              { effort: "xhigh" },
            ],
          },
          {
            slug: "gpt-5.4-mini",
            display_name: "GPT-5.4 Mini",
            visibility: "list",
            default_reasoning_level: "medium",
            supported_reasoning_levels: [{ effort: "low" }, { effort: "medium" }],
          },
          {
            slug: "hidden-internal",
            display_name: "Hidden Model",
            visibility: "hide",
            default_reasoning_level: "low",
            supported_reasoning_levels: [{ effort: "low" }],
          },
        ],
      },
      null,
      2,
    ),
    "utf8",
  );

  // 真实 claude settings.json（仅含 model/effortLevel）
  fs.writeFileSync(
    path.join(claudeCfgDir, "settings.json"),
    JSON.stringify({ model: "claude-sonnet-4-6", effortLevel: "medium" }, null, 2),
    "utf8",
  );

  // 1. codex 探针桩：仅需响应 --version（模型目录走 ~/.codex/models_cache.json）
  const codexStub = path.join(fakeBinDir, "codex");
  fs.writeFileSync(
    codexStub,
    `#!/bin/sh
if [ "$1" = "--version" ]; then
  echo "codex-cli 0.99.0-e2e"
  exit 0
fi
echo "codex-e2e-stub: unexpected args $*" >&2
exit 1
`,
    { mode: 0o755 },
  );

  // 2. claude 探针桩：响应 --version 与 1 帧 stream-json control_request(initialize)
  const claudeStub = path.join(fakeBinDir, "claude");
  fs.writeFileSync(
    claudeStub,
    `#!${process.execPath}
import readline from "node:readline";

if (process.argv.includes("--version")) {
  process.stdout.write("2.1.0-e2e (Claude Code)\\n");
  process.exit(0);
}

const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on("line", (line) => {
  if (!line.trim()) return;
  let msg;
  try {
    msg = JSON.parse(line);
  } catch {
    return;
  }
  if (msg.type === "control_request" && msg.request?.subtype === "initialize") {
    const resp = {
      type: "control_response",
      response: {
        subtype: "success",
        request_id: msg.request_id,
        response: {
          models: [
            {
              value: "claude-sonnet-4-6",
              resolvedModel: "claude-sonnet-4-6",
              displayName: "Claude Sonnet 4.6",
              supportsEffort: true,
              supportedEffortLevels: ["low", "medium", "high"],
            },
            {
              value: "claude-haiku-4-5",
              resolvedModel: "claude-haiku-4-5",
              displayName: "Claude Haiku 4.5",
              supportsEffort: false,
              supportedEffortLevels: [],
            },
          ],
        },
      },
    };
    process.stdout.write(JSON.stringify(resp) + "\\n");
    process.exit(0);
  }
});
`,
    { mode: 0o755 },
  );

  return {
    homeDir,
    fakeBinDir,
    codeDir,
    codeSampleRepo,
    projectsDir,
    demoRepoDir,
    plainAppDir,
    hiddenLabDir,
  };
}
