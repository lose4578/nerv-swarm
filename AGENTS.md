# nerv-swarm 仓库协作与设计铁尺

> 本文档面向所有参与 `nerv-swarm` 开发的 Agent 与贡献者，保持高信噪比与 Prompt Cache 稳定。完整介绍见 [README.md](README.md)。

## 一、架构分层与构建测试速查

`nerv-swarm` 严格执行 **纯标准库核心 + 三窄桥隔离 + 无环 DAG + Headless 客户端边界**，全部由 `internal/archtest` 静态强检，**`go test -v ./internal/archtest/...` 严禁破坏**：

| 层级 | 路径 | 职责与红线 |
| :--- | :--- | :--- |
| **纯标准库核心** | `vnext/core`、`vnext/worktree`、`vnext/skills` | **100% 纯 Go 标准库**（零第三方依赖、零 `internal/**` 或 `pkg/**` 耦合）；`vnext/skills` 为唯一 Skill/角色卡真源 |
| **三窄桥层** | `vnext/driverbridge`、`vnext/storage`、`vnext/transport` | 严格窄桥：`driverbridge` 仅桥接 `internal/drivers/**` + `pkg/spi` + `pkg/nervpb`；`storage` 仅桥接 `internal/platform/localstore`；`transport` 仅桥接 NATS |
| **协作与编排内核** | `vnext/mcp`、`vnext/arbiter`、`vnext/api`、`vnext/app` | 零第三方重依赖（禁 `charm.land` / `bubbletea` / `connectrpc` / `nats` / `sqlite`）；`vnext/app` 为运行时组合根 |
| **主二进制入口** | `cmd/nerv-swarm` | 单二进制 Headless 运行时（`serve \| join \| mcp \| status \| doctor \| setup \| holder \| version`）；传递闭包严禁 `charm.land` / `bubbletea` / `connectrpc` / `clients/**` |
| **底层驱动与底座** | `internal/drivers/`、`internal/platform/localstore/`、`pkg/spi/`、`pkg/nervpb/` | 8 套原生 `HarnessDriver` + OS `holder` 跨重启保活；子驱动间零互导、零 `localstore`/`nats`/SQLite、协议读路径禁用 `bufio.Scanner`；单向隔离禁导 `vnext/**` |
| **Headless 观察窗** | `clients/cli-tui/`、`cmd/nerv-board/` | 严格无头隔离：仅通过 HTTP/JSON + SSE 对接 `nerv-swarm`，严禁导入 `vnext/**`、`internal/**`、`pkg/**` 与 `connectrpc` |

常用构建与验证命令：

```bash
make build                                            # 编译 bin/nerv-swarm 与 bin/nerv-board
make build-swarm                                      # 仅编译 bin/nerv-swarm
make build-board                                      # 仅编译 bin/nerv-board
make test-arch                                        # 静态架构守卫（纯标准库、三窄桥、无环 DAG、传递闭包、反僵尸）
make test                                             # Go 全仓竞态测试（go test -race -count=1 ./...）
```

## 二、核心编码纪律

1. **中文一致**：所有回答、文档、代码注释、测试失败信息与 Git 提交说明统一使用中文。
2. **简洁无冗余容错**：不写掩盖根因的兜底重试或吞错逻辑，该报错让他直接报错。
3. **追根溯源**：修复缺陷必须定位最初源头（契约、状态机、默认值或边界校验），绝不在症状处打补丁。
4. **低侵入扩展**：新增能力优先通过新建文件、新建独立函数或组合/引用实现，保留原始逻辑清晰稳定。

## 三、Skill / Prompt 与 Agent 易用性设计铁尺

任何涉及 MCP 工具描述、角色卡、Skill 文档、Turn-0 注入或 Agent 默认行为的改动，**必须同时满足以下五条铁尺**，防止 Prompt 膨胀与体验倒退：

### 铁尺一：机制替代优先
凡能通过**默认值继承、服务端自动推导、运行时硬护栏**消除的配置或操作摩擦，**绝不用 Prompt 教模型**。
- 先改代码默认行为，禁止加说教：如 `agent(spawn)` 默认继承 `node` / `harness` / `model` / `effort` 与安全权限档位；`post` 自动从正文提取 `@name` 并对超阈值正文自动溢出 `artifact://`；Turn-0 帧自动附带单行 `[self ...]` 与 worktree 客观元数据；越权/格式校验由服务端硬拦截。

### 铁尺二：反直觉事故准入
每条写入 Prompt 或工具描述的规则，都必须对应**真实线上踩坑**或**模型凭常识无法推知的系统机制**；通用工程、Git、编码与调试常识一律不写。
- 合法准入例：`@name` 是计费唤醒门铃而非 CC、`wait` 默认 5m（`timeout_sec` 1–1800）零消耗休眠并带 `notifications/progress` 协议保活（返 `quiet` 属正常心跳、主控遇结单必唤醒）、`kill` 不可逆且删除干净托管 worktree、跨驱动中断统一用 `agent(cancel)` 替代 `steer`、异步 `debate` `<1s` 返回完结自动回推主板、严禁绕道 shell 跑外部 CLI。

### 铁尺三：L1–L4 严格 Token 预算与渐进式披露
按角色与触发阶段实施硬预算分层，并在 `vnext/mcp/schema_test.go` 与 `vnext/skills/skills_test.go` 中用 CI 单测死守：
- **L1（MCP 工具 Schema）**：未启群最小入口（仅 `nerv`）**≤ 250 tok**；启群按角色静态冻结最小工具面（Worker 7 工具 ≤ 1450 tok、Coordinator 8 工具 ≤ 1650 tok、Arbiter 2 工具 ≤ 350 tok），并由 Golden SHA-256 守卫确定性字节序。
- **L2（主控心法：`vnext/skills/nerv-core.md`）**：严格控在 **110–160 行 / ≤ 2200 tok**，只覆盖高频主干与 5 条核心踩坑；高阶能力文末仅留 2 行 `recall(uri="guide://...")` 路由，**正文零展开**。
- **L3（Worker / Arbiter 角色卡）**：`worker.md`（18–25 行）与 `arbiter.md`（20–28 行）均 **≤ 500 tok**，完全免疫 L2 与全部 L4。
- **L4（按需指南池：`debate.md`、`pool.md`）**：每份 **≤ 45 行 / ≤ 950 tok**，头部均配 `disable-slash-command: true` 与双重 `ONLY load when` 防误载声明。

### 铁尺四：单一真源零漂移
全部 L2 主控心法、L3 角色卡与 L4 按需指南，**统一由 `vnext/skills`（`//go:embed`）承载**：
- 严禁在其他包或客户端硬拷贝规范文本；
- 任何规范文本变更必须递增 `skills.BaselineRev`，并确保 `go test ./vnext/skills/... ./vnext/mcp/...` 预算与 Golden 守卫全绿。

### 铁尺五：轻协议胜过重常驻角色
优先通过**紧凑状态回包、确定性事件流与工具护栏**解决可观测性与协同问题，不无谓常驻额外 LLM 角色（由旁路腐化监测按需拉起一次性只读 Fresh Arbiter，由 `nerv-board` 消费 HTTP/SSE 观察流）。
- 状态查询输出面向人和模型直接可读（如 `ContextFootprint`、`work_dir` / `worktree_branch` / `base_commit`），避免逼迫模型手工拼状态；
- **截断游标铁律**：任何可能发生条数或字节截断的列表/读板工具输出，必须返回权威 `head` 游标，调用方按游标翻页而非按固定页长猜测。
