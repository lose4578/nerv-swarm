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

任何涉及 MCP 工具面、角色卡、Skill 文档、Turn-0 注入或 Agent 默认行为的改动，**必须满足以下五条铁尺**——既防 Prompt 膨胀，也防过度防御与省小 Token 束缚自由：

### 铁尺一：机制赋能优先，拒绝暗语与微操
能以**清晰显式原语、默认继承、服务端推导与客观回包**消除摩擦的，**绝不用 Prompt 说教**；**严禁为省几十个 Schema Token 塞入隐式暗语**（逗号串、首行前缀或复用无关字段），也不替前沿模型微操人数与协作方式。
- 优先落地一等原语与默认行为：`agent(spawn)` 继承 `node/harness/model/effort` 与安全档位；`post` 自动提 `@name` 且超阈值溢 `artifact://`；Turn-0 附 `[self ...]` 与 worktree 元数据。

### 铁尺二：反直觉事故准入
写入 Prompt 或工具描述的规则必须对应**线上踩坑**或**反直觉系统契约**；通用工程/Git/分工常识及 L1 Schema 机械复述一律不写。
- 合法例：`@name` 计费唤醒非 CC、`wait` 默认 5m（`timeout_sec` 1–1800）保活与 `quiet` 心跳、`kill` 不可逆删干净 worktree、`agent(cancel)` 替 `steer`、异步 `debate` `<1s` 自动回推、长程会话关注 `ContextFootprint` 膨胀、禁绕道 shell 跑野生 CLI。

### 铁尺三：赋能型 L1–L4 预算与确定性守卫
按“**宽容 L1 显式原语、精简 L2、按需披露 L4**”设上限（**绝不设行数下限**），由 `vnext/mcp/schema_test.go` 与 `vnext/skills/skills_test.go` 守卫：
- **L1（MCP Schema）**：`pre_swarm` **≤ 250 tok**；启群角色冻结清晰原语——Worker **≤ 1850**、Coordinator **≤ 2050**、Arbiter **≤ 450 tok**；CI 守卫**确定性字节序、契约字段完整与工具总数一致**（护 Prompt Cache，禁僵硬哈希锁）。
- **L2（`vnext/skills/nerv-core.md`）**：**≤ 95 行 / ≤ 1600 tok**，写透高频闭环与反直觉机制（零工具复述表与微操）；文末留 `recall(uri="guide://...")` 路由。
- **L3（角色卡）**：`worker.md`（≤ 25 行）与 `arbiter.md`（≤ 28 行）均 **≤ 500 tok**，免疫 L2 与全部 L4。
- **L4（按需指南：`debate.md`、`pool.md`）**：每份 **≤ 45 行 / ≤ 950 tok**，配 `disable-slash-command: true` 与双重 `ONLY load when`。

### 铁尺四：单一真源零漂移
L2/L3/L4 规范**统一由 `vnext/skills`（`//go:embed`）承载**，禁跨包硬拷贝正文或硬编码工具总数文案；正文变更须递增 `skills.BaselineRev` 且 `go test ./vnext/skills/... ./vnext/mcp/...` 全绿。

### 铁尺五：轻协议、可观测经济性与非侵入式护栏
优先用**紧凑回包、确定性事件流与按需一次性短会话**，不常驻额外监管或记忆 LLM Daemon（旁路按需拉只读 Fresh Arbiter；记忆整理优先确定性 + 有预算封顶的离线一次性蒸馏；`nerv-board` 消费 HTTP/SSE）。
- **观测优先于硬拦截**：透明呈现中心 Token/Cost、时长与 `ContextFootprint`（软提示促收敛）；硬熔断仅由用户显式设预算天花板触发，**绝不默认硬阻断 Worker 高频 P2P 协作**。
- **游标与读侧一致性**：可截断读板必须返权威 `head`/`truncated` 游标；局部/过滤读取仅确认已返消息、禁吞跨频道未读；高频 trace 与主消息总线物理隔离，防冲刷或丢唤醒。
