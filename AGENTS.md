# NERV 仓库协作与设计铁尺

> 本文档面向所有参与 `nerv` 开发的 Agent 与贡献者，保持高信噪比与 Prompt Cache 稳定。完整部署与规范见 [README.md](README.md)、[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) 与 [SPEC.md](SPEC.md)。

## 一、架构分层与构建测试速查

`nerv` 严格执行 **M0–M7 无环 DAG**、**存储隔离**与 **Headless 边界**，全部由 `internal/archtest` 静态强检，**`go test ./internal/archtest/...` 严禁破坏**：

| 层级 | 路径 | 职责与红线 |
| :--- | :--- | :--- |
| **M0** | `proto/`、`pkg/nervpb/`、`pkg/spi/` | 全仓唯一契约与 SPI 真相源；`pkg/spi`（含 `pkg/spi/skills`）严禁引入非标准库与 protobuf 以外依赖；`pkg/nervpb` 零 `connectrpc` 依赖 |
| **M1** | `internal/mesh/` | 嵌入式 NATS JetStream、LeafNode、ControlBus、KVStore；禁用 `bufio.Scanner` |
| **M2** | `internal/policy/` | **零存储**纯函数策略引擎、在场验签、多签、DLP、撤权与 Profile 校验（禁 `database/sql` / SQLite / `localstore`） |
| **M3** | `internal/collab/` | Home 单写定序、4 宫格状态机、盲评承诺托管、受管 Git CAS 与投影折叠 |
| **M4** | `internal/runtime/` | 双谓词投递状态机、监督器与静态 MCP 端点池（`7/8/10/13` + 可选 `operator`） |
| **M5** | `internal/drivers/` | 8 套原生 `HarnessDriver` 与 `shared/holder`；子驱动间零互导、零存储、禁用 `bufio.Scanner` |
| **M6** | `internal/gateway/` | **零存储** ConnectRPC 网关、Host/Origin 校验与物理隔离 TCB 托管 |
| **底座/组装** | `internal/platform/localstore/`、`internal/app/` | 零业务双 SQLite 底座；`internal/app` 是唯一多角色组合根；`hub` 绝不挂载 `M4/M5` |
| **M7** | `clients/`、`cmd/nervctl`、`sdk/` | 100% 消费 `pkg/nervpb` + `sdk/go` Headless 北向契约，禁导 `internal/**` 与 `pkg/spi` |

常用构建与验证命令：

```bash
make build                                            # 构建前端内嵌 + bin/nervd、bin/nervhub、bin/nervctl
go test -v ./internal/archtest/...                    # 静态架构守卫（Rule G1–G6、无环 DAG、依赖闭包、反僵尸）
go test -race ./...                                   # Go 全仓竞态测试（含 testkit/chaos 28 套套件）
pnpm -r typecheck && pnpm -r build && pnpm -r test    # TypeScript 全工作区校验与测试
./scripts/verify/gate_p0_audit.sh --section all       # 密文、骨架、轨迹与 M0 自动化审计门禁
```

## 二、核心编码纪律

1. **中文一致**：所有回答、文档、代码注释、测试失败信息与 Git 提交说明统一使用中文。
2. **简洁无冗余容错**：不写掩盖根因的兜底重试或吞错逻辑，该报错让他直接报错。
3. **追根溯源**：修复缺陷必须定位最初源头（契约、状态机、默认值或边界校验），绝不在症状处打补丁。
4. **低侵入扩展**：新增能力优先通过新建文件、新建独立函数或组合/引用实现，保留原始逻辑清晰稳定。

## 三、NERV Skill / Prompt 与 Agent 易用性设计铁尺

任何涉及 MCP 工具描述、角色卡、Skill 文档、Turn-0 注入或 Agent 默认行为的改动，**必须同时满足以下五条铁尺**，防止 Prompt 膨胀与体验倒退：

### 铁尺一：机制替代优先
凡能通过**默认值继承、服务端自动推导、运行时硬护栏**消除的配置或操作摩擦，**绝不用 Prompt 教模型**。
- 先改代码默认行为，禁止加说教：如 `swarm_ctl(add)` 默认继承当前 `work_dir` / `node_id` / `harness` / `model` / `effort` / 角色安全权限档位；`forum_*` 默认当前 `project.<id>`；定序期自动把正文 `@name` 并入 `ResolvedMentions`；Turn-0 帧自动附带单行 `[self ...]`；越权/格式校验由服务端硬拦截。

### 铁尺二：反直觉事故准入
每条写入 Prompt 或工具描述的规则，都必须对应**真实线上踩坑**或**模型凭常识无法推知的系统机制**；通用工程、Git、编码与调试常识一律不写。
- 合法准入例：`@name` 是计费唤醒门铃而非 CC、`swarm_park` 45s 返回 `quiet` 属正常心跳、`kill` 不可逆且删除托管 worktree、`BLOCKED(permission)` 审批卡等待人工签字而非死锁、ACP/Antigravity 不支持 `steer` 只能 `cancel_turn`、严禁绕道 shell 跑 `nervctl` 或野生 CLI。

### 铁尺三：L1–L4 严格 Token 预算与渐进式披露
按角色与触发阶段实施硬预算分层，并在 `pkg/spi/skills/skills_test.go` 中用 CI 单测死守：
- **L1（MCP 工具 Schema）**：未启群最小入口 **≤ 0.3k tok**；按角色暴露最小工具面（Worker 绝不背负编排/管理 Schema）；默认值语义与不可逆预警直接写进字段描述。
- **L2（Coordinator 主干 Skill：`nerv-swarm.md`）**：严格控在 **≤ 280 行 / ≤ 3.8k tok**，只覆盖 80% 高频主干与 6 条核心踩坑；高阶能力仅留 1 行路由，**正文零展开**。
- **L3（Worker / 专用角色卡）**：单张 **≤ 35 行**，压低占集群绝大多数的 Worker 总税负，使其完全免疫 L2 与全部 L4。
- **L4（按需子 Skill 池）**：80/20 分层将自由/盲评室（`nerv-rooms`）、论坛（`nerv-forum`）、跨节点（`nerv-multi-node`）、异构 Harness（`nerv-heterogeneous`）、停滞哨兵（`nerv-monitor`）全部下沉至按需子 Skill，每份 **≤ 90 行**，头部均配 `disable-slash-command: true` 与 `ONLY load when ...` 双重防误载。

### 铁尺四：单一真源零漂移
全部 L2 主 Skill、L3 角色卡、L4 按需子 Skill、MCP 卫生规则与 CLI Skill 导出文本，**统一由 `pkg/spi/skills`（`//go:embed`）承载**：
- 严禁在 `internal/policy/profile`、`internal/runtime/mcp`、`clients/cli-tui` 或宿主插件中硬拷贝文本；
- 任何规范文本变更必须递增 `skills.BaselineRev`，并确保预算与一致性守卫测试全绿。

### 铁尺五：轻协议胜过重常驻角色
优先通过**紧凑状态回包、确定性事件流与工具护栏**解决可观测性与协同问题，不无谓常驻额外 LLM 角色（例如由 Web Console / 投影消费事件流，不常驻高消耗旁白 Agent）。
- 状态查询输出面向人和模型直接可读（直接标明 `blocked` / `pending_card` 等阻塞态），避免逼迫模型手工查表拼状态；
- **截断游标铁律**：任何可能发生条数或字节截断的列表/读板工具输出，必须返回权威 `head` 游标，调用方按游标翻页而非按固定页长猜测。
