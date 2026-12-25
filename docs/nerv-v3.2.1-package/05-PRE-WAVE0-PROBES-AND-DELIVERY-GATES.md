# 05 · Pre-Wave-0 实机探针手册、分波次交付与混沌验收门禁

> **所属文档包**：`nerv` **v3.2.1** 架构交付包（Go + TS，Apache 2.0；保持目录路径 `nerv-v3.2-package/` 不变）  
> **文档定位**：面向**目标开发节点**的可执行施工手册、探针卫生铁律、两级证据冻结门禁、波次交付计划与 `T1`–`T15` 混沌验收标准（**不在本机初始化任何代码仓库**，携带本手册至目标开发机按序执行）。  
> **同包关联文档**：`00-INDEX-AND-OVERVIEW.md`（总览与锁定裁决）、`01-CORE-STORAGE-AND-PROTOCOL.md`（存储/定序/4 宫格空间与 `blind_round` 托管）、`02-HARNESS-RUNTIME-AND-MCP.md`（`nerv-holder` 5 职责/16 能力驱动/MCP `7/8/10/13`/极简基线/双谓词状态机）、`03-SECURITY-FEDERATION-AND-HUMAN-UX.md`（本地边界/Owner Profile/在场签字/跨主权/人机交互）、`04-HEADLESS-API-AND-MODULAR-PARALLEL-PLAN.md`（ConnectRPC/`M0`–`M7` + `localstore` + `app`/7+V 泳道与 Monorepo 布局）。  
> **核心铁律**：**先无污染取证，后分级锁定契约；先打穿单机与真实双进程骨架，后多泳道并行扩展；一切验收门必须是可证伪的故障注入不变量，全面清零“虚荣数字门禁”。**

---

## 一、Pre-Wave-0 实机协议探针手册（目标节点开工第 1–3 天必做）

**硬性禁令：在完成以下 4 个探针域并沉淀脱敏实机轨迹之前，严禁凭猜测升级任何外部适配契约（`HarnessDriver` / `MeshTransport` / MCP 客户端矩阵）为稳定契约，亦严禁跳过实证直接冻结 `M0` 的 `buf breaking` 稳定包！**

> 特别约束（来自双模型红队交叉辩论裁决）：**绝不以日历天数替代实证证据。** 任何在目标节点上未实测通过的 `(Harness, 版本, 启动模式, 桥接形态, OS)` 或网络/存储特性，在能力矩阵中只能标记为 `UNVERIFIED` 或 `UNSUPPORTED`（明确不支持项以显式拒绝证据计），严禁靠猜测或拼凑不同模式升级为稳定契约。

### 1.0 探针卫生铁律与产出物规范（`testdata/traces/`）

> [!CAUTION]
> **「牺牲会话、不牺牲身份」探针卫生铁律（Pre-Wave-0 零污染硬门，首次运行任何探针前必读）**
> 1. **真实 `HOME` + 专用临时工作目录**：消费级订阅与 macOS 钥匙串凭据无法伪造无菌测试账号，且探针必须测出与用户真实配置（既有 Hook、MCP、权限规则）的共存边界；因此探针沿用真实 `HOME`，但**工作区必须严格限定在探针自建的隔离临时目录**（如 `/tmp/nerv-probe-<run_id>/work`），**严禁读写用户既有代码仓库或篡改任何全局 Harness 配置文件**。
> 2. **只操作探针自建新会话与自启一次性 tmux TUI（严禁触碰既有活会话）**：所有探针（含 `Resume`、双写腐化检验、活 TUI 升格对照组）**只能操作本次探针全新创建的 `session_id` 以及探针在独立 `tmux` 窗格中自启的一次性 TUI**；**严格禁止对用户既有任何活会话或历史会话执行 `resume`、升格或输入注入**。
> 3. **原帧留在仓库外受限区，入库只放脱敏样本 + CI 密文扫描**：原生权限回调完整原帧、环境变量、鉴权头与原始抓包**必须写入仓库外 `0700` 受限目录**（如 `${NERV_PROBE_RAW_DIR:-$HOME/.cache/nerv-probe-raw}/<run_id>/`）；提交至仓库 `testdata/traces/` 的**仅允许脱敏后的结构化可重放样本**，且探针注入合成金丝雀标记（如 `NERV_PROBE_CANARY_SECRET`），由 **CI Secret/Token 扫描器**验证该标记与真实凭据模式在仓库 `testdata/traces/`、日志与推送载荷中出现次数严格为 `0`。
> 4. **破坏性存储实验仅作用于已校验副本**：JetStream 截断、同长度异尾篡改、版本降级、SQLite 损毁与冷备恢复演练，**严禁作用于任何真实运行目录**，仅允许在带目录清单校验的独立临时副本上执行。
> 5. **轨迹路径强制包含 OS / 模式 / 运行号**：所有轨迹文件路径统一编码 `<os>-<arch>`、精确版本、启动模式与 `<run_id>`，防止多机多模式互相覆盖。

所有探针脚本运行后，必须在目标仓库的 `testdata/traces/` 下沉淀标准化的**脱敏不可变 JSONL 轨迹文件**与机器可读能力清单，作为后续外部适配契约晋升与 `testkit/` Fake 校准的 Golden 数据源：

```text
testdata/traces/
├── harnesses/
│   ├── capability-matrix.json                                      # 首版公开能力矩阵（机器生成，禁止手填虚报）
│   ├── sandbox-nesting-report.json                                 # srt 与 Codex/Claude 原生沙箱 OS 嵌套实测报告
│   ├── codex/<os>-<arch>/<version>/<mode>/<run_id>.jsonl           # 脱敏后的成功 + 失败/拒绝协议帧（含时间戳与方向）
│   ├── claude/<os>-<arch>/<version>/<mode>/<run_id>.jsonl
│   ├── antigravity/<os>-<arch>/<version>/<mode>/<run_id>.jsonl
│   ├── opencode/<os>-<arch>/<version>/<mode>/<run_id>.jsonl
│   ├── pi/<os>-<arch>/<version>/<mode>/<run_id>.jsonl
│   └── dsh/<os>-<arch>/<version>/<mode>/<run_id>.jsonl
├── mcp/
│   ├── <harness>/<os>-<arch>/<version>/<mode>/<run_id>.jsonl       # 探针 11：MCP 客户端实机握手/发现/阻塞上限/断连轨迹
│   └── tools-list-golden-sha256.json                               # Wave 0/1 分角色静态端点（7/8/10/13）Golden 基线
├── nats/
│   └── <nats-ver>/<os>-<arch>/<run_id>/
│       ├── sync-interval-fsync.jsonl                               # sync_interval、fsync 可观测水位与 macOS fullfsync 实测
│       ├── expected-last-seq.jsonl                                 # ingress ACL + 条件追加并发竞争 + 旧写者拦截轨迹
│       ├── mirror-promotion.jsonl                                  # 跨 domain Leaf Mirror 提升为主流续号 #122 裁决轨迹
│       ├── truncation-divergence.jsonl                             # 副本截断/同长异尾篡改 -> RECOVERY_REQUIRED 轨迹
│       └── hub-dr-drill.json                                       # 隔离 NATS+SQLite 原型热备与毁盘恢复演练记录
├── network/
│   └── <os>-<arch>/<run_id>/
│       ├── headscale-https-webauthn.json                           # Headscale HTTPS 源可得性与 WebAuthn / DEVICE_BOUND 实测
│       └── tailscale-acl-reachability.json                         # User-Owned/Tagged/P2P 准入正反向可达矩阵
└── os-keepalive/
    └── <os>-<arch>/<run_id>/
        ├── linux-linger.json                                       # systemd-logind linger 探测与 SSH 登出存活实测
        ├── macos-launchd-sleep.json                                # launchd 保活 + 休眠单调时钟行为实测
        └── service-manager-holder-survival.json                    # 真实 systemctl restart / launchctl kickstart -k 下 holder 存活实测
```

每条脱敏 JSONL 轨迹首行必须包含元数据头（含 `os`、`mode`、`run_id`、`scrubbed: true`），后续每行记录一条脱敏双向报文或观测事件：

```json
{"kind":"trace_header","domain":"harness","component":"codex","binary_version":"0.180.0","os":"darwin/arm64","mode":"app-server","bridge":"none","security_profile":"open","run_id":"20261226T090000Z-mac01","scrubbed":true,"recorded_at":"2026-12-26T09:00:00Z"}
{"kind":"frame","seq":1,"ts_ms":12,"dir":"c2s","op":"Spawn","payload":{"method":"thread/start"}}
{"kind":"frame","seq":2,"ts_ms":85,"dir":"s2c","op":"PermissionCallback","payload":{"id":42,"method":"request_permission","options":["allow_once","allow_always","deny"],"raw_ref":"redacted://outside-repo"}}
{"kind":"verdict","op":"PermissionCallback","outcome":"PASS","notes":"allow_always distinguishable via option_id; raw frame stored in 0700 dir"}
```

---

### 1.1 探针域 1：6 大 Harness 实机协议探针 + MCP 客户端实测 + `srt` OS 嵌套实测

#### A. 6 大 Harness 必测入口与重点风险核验表

每个 Harness 必须按**具体 `(binary, version, mode, bridge, os)` 组合**独立探测，严禁把交互 TUI、无头 RPC、ACP 和插件各自最强的能力拼成一张宣传表。下表所有“活 TUI 对照组”**一律由探针在独立 `tmux` 窗格与临时工作目录中自启一次性全新会话充当，严禁碰触用户既有活会话**：

| Harness | 必测协议与启动模式 | 必须专门核验的实操陷阱（辩论 + 实证坑） |
| :--- | :--- | :--- |
| **`codex`** | `codex app-server`（主） / `codex-acp`（备） / 探针自启独立 tmux 一次性 TUI（对照组） | ① 实测 `--no-daemon` 隔离，防多实例共享守护进程串台或同生共死；② **仅在探针自启的一次性 tmux 活 TUI 新会话中**测试 `thread/resume`，验证是否造成双写者腐化同一 rollout 文件（绝不触碰用户既有活会话）；③ 实测 `turn/steer` 在回合中与回合切换边界的返回码与 `StaleTurn` 语义；④ 验证客户端断线后能否枚举待答权限项（`ListPending`）。 |
| **`claude`** | `claude -p --input-format stream-json --output-format stream-json`（主） / `claude-agent-acp`（备） / 探针自启独立 tmux 一次性 TUI（对照组） | ① 实测无头模式下权限回调通道（`--permission-prompt-tool` / SDK 控制线）与交互弹窗的行为差异，验证哪些分支被原生规则/Hook 提前放行导致无回调；② 实测父会话派生 subagent 时是否共用同一 MCP 进程与凭证（验证子代理读不可推进父游标）；③ 验证无头与交互模式切换对 Prompt Cache 前缀的影响。 |
| **`antigravity`** | `agy acp`（主） / 可选 `ConversationService`（独立探测，未证实前标 `v1alpha1`） | ① **重点核验**：主会话提示符回到 `idle` 时，后台子任务 / subagent 仍在执行的真实事件序列（直接验证 `turn_open` 与 `quiescent` 必须分离）；② 实测 `session/request_permission` 的 `option_id`、取消语义及断连后是否按 ACP 规范隐式未批准；③ 实测双客户端对同一探针新建 session 并发发 `session/prompt` 的隔离情况。 |
| **`opencode`** | `opencode serve`（主，6 家中唯一原生多客户端 Server） / `opencode acp`（备） | ① 实测在独立临时工作目录拉起隔离 `opencode serve` 后的端口发现、目录/项目归属、鉴权与 `Adopt(endpoint)` 排他性检测（检验探针 TUI 键入时是否可观测 `ForeignInputDetected`）；② **重点核验**：多 Swarm 会话共享同一 `opencode serve` 时，按根 `session_id` 及其子树归属事件，防止跨 Swarm 串态与共享 MCP 配置混用 `AgentToken`；③ 实测 SSE 断线后 `ListPending` 补查与本地 TUI 抢答冲突响应。 |
| **`pi`** | `pi --mode rpc`（主） / 探针自启 tmux TUI + Native TS Extension 桥（双形态独立建行！） | ① 实测 JSONL 的 `steer`、`follow_up`、`queue_update` 精确帧格式及队列已接受与工具已停的区别；② **显式记录**：Pi 原生无统一权限审批系统，录出 `PermissionForward = UNSUPPORTED` 显式拒绝/不可用证据（扩展自绘确认单独登记）；③ 验证 TS Extension 上行桥在无 RPC 下的下行注入边界。 |
| **`dsh`**（DeepSeek Harness） | `dsh --profile acp`（主） / Native Cordis Plugin（独立建行） | **最高优先级实证项（双模型辩论中零公开源码印证）**：① 完整录出 ACP 握手、能力声明、`session/prompt`、`session/cancel`、`session/request_permission` 脱敏帧；② 验证 `--profile acp` 与隔离 Cordis 宿主之间的实例/插件隔离关系；③ 验证 ACP 许可回调与 Cordis 插件自有交互是否共用关联键、跨重载能否重查，防止同一操作双路上报。 |

#### B. 每家 Harness 必跑的 11 项标准操作探针矩阵（含 stdout 写模式与探针 11 MCP 客户端实测）

对上表每一个目标模式，依次执行以下 **11 项标准探针**。规则：**对支持项必须同时录出至少 1 条成功轨迹与 1 条失败/超时/拒绝轨迹；对原生不支持的能力（如 Pi 无权限审批或某模式无 `Steer`），必须录出显式结构化拒绝/不可用证据（`UNSUPPORTED`），计入合格取证而非要求伪造成功轨迹。**

1. **`Spawn`（进程托管与环境变量继承）**：经薄封装（原型 `nerv-holder`）与直起两种方式在临时工作目录拉起，验证子进程树继承专属 UDS 路径环境变量、可独立回收整个进程组。
2. **`Resume`（历史恢复，仅限探针新建会话）**：正常关闭探针新建会话后凭其 `session_id` 恢复并核对上下文连续性（若宿主支持原生会话 `fork`，一并探测）；注入非法/不存在 `session_id` 录出失败轨迹。
3. **`SubmitTurn`（完整回合 + 异常终结）**：跑完一次正常文本+工具回合，记录回执与 `TurnClosed(completed)`；再制造取消、超时或额度截断，核验驱动是否能输出可区分的 `TurnClosed(aborted|truncated|limit_reached|context_overflow|crashed|unknown)` 原因码（防止截断回合误推 `acknowledged_coverage`）。
4. **`Steer`（回合中途转向）**：在长思考或长工具回合中途注入转向消息；支持者录出成功与过时 `turn_id` 拒绝（`StaleTurn`）轨迹，不支持者显式录出 `UNSUPPORTED` 证据。
5. **`CancelTurn` / `Interrupt`（协作取消 + 子进程树清理）**：让 Agent 在临时工作区 shell 中启动一颗 `sleep 300` 子进程树，发送协议级 `CancelTurn`，核验子进程是否残留；再验证由 `nerv-holder` 发送进程组级信号后存活子进程数为 `0`。
6. **`PermissionCallback`（权限透传保真与防错位 + 原帧脱敏隔离）**：在临时工作区触发一次需审批工具调用（含合成金丝雀环境变量 `NERV_PROBE_CANARY_SECRET`），完整原始载荷仅落仓库外 `0700` 目录，入库轨迹仅留脱敏结构样本并校验 CI 扫描零泄露；检验：① 是否能以结构化字段（非翻译文案）区分“单次允许”与“永久/工作区级放行（`AllowAlways`）”；② 客户端在应答前断连再重连后，是否复用旧请求 ID（验证 `RequestKey` 必须绑定 `(run_epoch, conn_epoch, native_request_id, request_generation)` 与 `request_digest`/`options_digest`）；③ 无人应答超时后的原生终态。
7. **`TurnClosed`（精确回合边界观测）**：验证主回合结束事件是否严格晚于最后一条工具结果返回，确认不存在提前误报空闲。
8. **`SubagentIdle`（父回合结束但子代理/后台作业仍活跃）**：让 Agent 派发后台命令或子代理后立即结束主回合，验证主提示符进入可接收新输入态（`turn_open=false`）时，外部能否通过进程组或事件观测到仍有后台活动（`quiescent=false`），并确认常驻基础设施进程基线分离策略。
9. **`LargePayload(>64KB)` + `stdout` 写模式实测（阻塞 vs 异步缓冲 + stderr 背压）**：
   - 构造单行 `256KB` 与 `2MB` 的大 Diff / base64 JSONL 报文，验证 Go 流式读取器不撞 `bufio.Scanner` 64KB 默认硬限、超配置上限时干净返回 `FRAME_TOO_LARGE` 且不半行错位解析；同时向 `stderr` 连续灌入 `4MB` 日志，验证异步排空不会造成主控制流死锁；
   - **实测各 Harness 的 `stdout` 写模式（同步阻塞 vs 异步缓冲）**：在受控慢读管道下观察 Harness 写满管道缓冲时是同步卡死整个事件循环/中断在途 HTTP 流，还是异步堆入自身内存堆；据此为 `nerv-holder` 永不停读 `stdout` + 按协议帧（`ndjson | content-length | raw`）落盘对齐淘汰的环形日志标定默认容量（**正式否决“停读施加背压冻结 Harness”方案**）。
10. **活 TUI `nervctl promote` 否证测试（零污染一次性 tmux 会话）**：由探针在独立 `tmux` 窗格与临时工作目录中**自启一个未预装任何桥的一次性全新原生 TUI 会话（严禁触碰用户既有活会话）**，进入受控测试任务中途后调用升格探针；核验原进程 PID 存活、原生历史文件写者进程数严格等于 `1`、无双执行者，且用户全局配置与 Hook 文件零修改，据此决定该组合的公开 `CapabilityMatrix` 仅开放 `ForkFromHandoff + Link` 还是额外开放 `--adopt`。
11. **`MCPClient`（探针 11：MCP 客户端实机协议、长轮询上限与断连实测）**：针对每个目标 `(Harness, version, mode, bridge)`，由真实 Harness 客户端连接探针本地 MCP 端点（记录至少 1 条成功调用 + 1 条错版本/错身份拒绝轨迹），落盘 `testdata/traces/mcp/` 并逐项实测：
    - **① 协议代与握手行为**：核验该 Harness 客户端是否仍先发送旧式 `initialize` 握手（而非直接发起 MCP `2026-07-28` 无状态调用），实证 `M4` 需否默认开启新旧协议双栈适配；
    - **② `server/discover.instructions` 处理**：验证客户端是否请求 `server/discover`、是否忽略或消费 `result.instructions`（实证其不可观测且绝不作为承重通道）；
    - **③ 单次工具调用最长阻塞时长（Max Blocking Timeout）**：让探针工具故意挂起 `15s / 45s / 90s / 180s` 测出各家客户端超时硬上限，直接标定无下行口 `Bridged` 会话中 `swarm_park` 有界阻塞长轮询（到时返回 `status: "quiet"`）的安全窗口；
    - **④ 单次启动 MCP 配置透传（零全局文件修改）**：实测该 Harness 是否支持通过命令行参数或环境变量按单次会话传入临时 MCP 端点配置，且不写入/污染用户任何全局配置文件（为 `nervctl run` 与 `T15` 零套壳差分门禁提供实据）；
    - **⑤ `nervd` 断连/重启后行为**：在会话中途停掉并重启探针 MCP 端点（含 HTTP 与稳定 UDS `stdio` 桥），核验客户端是否自动重连、是否重新拉取 `tools/list`、还是将工具面永久标为不可用/禁服，以及在途请求丢失回执后的归因与查账恢复表现。

#### C. 附加探针 1B：`srt` 外层沙箱与 Codex / Claude 原生沙箱 OS 嵌套实测

针对 `guarded` / `federated` 档位下 `nervd` 外套 `srt` 时与 Codex（macOS Seatbelt / Linux Landlock）及 Claude Code 原生沙箱的冲突风险，必须在目标 macOS 与 Linux 节点分别运行以下 2×2 矩阵（**测试项 2 仅验证 `EPERM` 拦截，严禁读取或记录任何真实私钥内容**）：

| 组合 | 测试项 1：临时工作区内合法读写 | 测试项 2：越界拦截（探测受保护路径 + 外联未授权域名） | 测试项 3：内层沙箱初始化失败处置 | 裁决产出 |
| :--- | :--- | :--- | :--- | :--- |
| macOS `srt` + `codex` | 写临时文件并回读 | 必须均被 OS 级拒绝（`EPERM`，不回显任何宿主敏感文件内容） | 核验 Seatbelt 嵌套是否报错或静默降级为无沙箱 | 锁定 macOS 下由外层 `srt` 接管还是保留内层沙箱并关闭外层嵌套 |
| macOS `srt` + `claude` | 同上 | 同上 | 同上 | 同上 |
| Linux `srt` + `codex` | 同上 | 同上 | 核验 `bubblewrap` / Landlock / user namespace 嵌套权限 | 锁定 Linux `guarded`/`federated` 沙箱组合表；禁止未测组合静默放行 |
| Linux `srt` + `claude` | 同上 | 同上 | 同上 | 同上 |

---

### 1.2 探针域 2：NATS JetStream 2.12 实机协议与持久性探针

使用目标节点即将嵌入的精确 `nats-server` 2.12.x 版本，在**独立临时目录（严禁操作真实数据目录）**用 Go 探针程序跑完以下 4 项实测并落盘 `testdata/traces/nats/<nats-ver>/<os>-<arch>/<run_id>/`：

1. **单机 `sync_interval`、可观测 fsync 水位与 macOS `F_FULLFSYNC` 尾延迟实测**：
   - 核验 JetStream 2.12 的 `sync_interval` 是纯 server 级配置还是支持按单个 Stream 覆盖，以及在精确 2.12.x 版本上**是否存在可编程观测的 fsync 落盘水位（observable fsync watermark）**；
   - 在目标 macOS（APFS `F_FULLFSYNC` 路径）与 Linux（ext4/xfs NVMe）上，分别压测 `sync_interval: always`、短间隔（如 `100ms`）与默认 `2m` 在 1KB/16KB 载荷下的提交 p50 / p95 / p99 延迟及磁盘写错处理；
   - **架构落定（硬默认值）**：**Home 默认强制启用 `sync_interval: always`**（p99 估算或人工等待 100ms 均不构成已落盘证据）；**仅当本探针明确证实存在可观测的 fsync 落盘水位、且可保证对外 `Receipt` / 消费 / 触发 / 镜像绝不越过已落盘水位时，方允许在非关键高吞吐流开启受控批刷**；高频小体积节点运行状态落在 `local-state.db`（WAL + `synchronous=FULL`）。
2. **单写者发布 ACL 隔离 + `Nats-Expected-Last-Sequence` 条件追加竞争与永久幂等实测**：
   - 验证**流绑定 subject 的发布 ACL 隔离**：客户端意图仅发往不绑定任何流的 ingress subject，仅 Home 定序器身份拥有流 subject 的发布 ACL；测试绕过定序器（即使已知最新流尾序号）直接向流 subject 发布，验证 100% 被服务端拒收；
   - 在单条 Swarm 级 Stream 上启动 8 个并发 Goroutine 以同一 `expected_last_seq = N` 发布决策事件，验证服务端精确仅 1 个返回成功、其余 7 个返回条件写冲突错误；模拟携带过期 `expected_last_seq` 的旧写者，验证其首条写入即被服务端拒收；
   - 配置短去重窗口（如 `5s`），丢弃 PubAck 并等待超过去重窗后以同一 `Nats-Msg-Id` 重发，复现原生去重窗口失效事实，证实必须由 `M3` 定序器的**全量永久 `OpKey = (issuer, subject_id, target_scope, op_id)` + 全语义规范 `intent_digest` 索引**承担永久幂等。
3. **跨 `domain` Leaf Mirror 提升为主流（Mirror Promotion）与续号 `#122` 实测（裁决 Wave 2 合作式迁移！）**：
   - 搭建双嵌入式实例：`leaf_domain = node_mac`（建本地权威 Stream `SWARM_TEST`，绑定 `swarm.test.>`，写入业务事件 `#1`–`#120`）与 `hub_domain = hub_main`（建立跨域 Mirror 追齐 `#1`–`#120`）；
   - 执行 4 步合作封存序列（统一序号口径 `data_tail=120 / seal_seq=121 / next=122`）：① Leaf 写入控制事件 `#121 = ctl.home_sealed{epoch=1, data_tail=120, seal_seq=121, prefix_digest=...}`；② 摘除 Leaf Stream 的业务 subject 并拒绝新写（返 `HOME_MOVED`）；③ Hub Mirror 追平 `#121` 且核对前缀摘要一致后，调用 JetStream 2.12 提升配置将其转为可写主流并挂上业务 subject；④ 向 Hub 新主流写入首条新消息；
   - **二元裁决门禁**：
     - 若实测同时满足：① 跨 `domain` Mirror 提升成功；② 首条新消息序号严格为 `#122` 且 `#1`–`#121` 零重排；③ 提升中途强杀 Hub 或旧 Leaf 重连均无法制造双写 → **批准 Wave 2 开启合作式原位迁移**；
     - 任一条件失败或出现未定义行为 → **永久否决原位 Mirror 提升，Wave 1–2 统一执行不可变 Home + `ForkShared`**。
4. **隔离副本上的断电截断 / 同长度异尾部篡改与存储降级探针**：
   - **严禁操作任何真实数据目录**：仅在校验过的临时副本目录中写入 `#1`–`#500` 后冷拷贝目录为时刻 `T` 快照 `snap_500`，继续写入并外化 `#501`–`#520` 的 `Receipt`（含链式 `event_digest = H(prev_digest || canonical(event))`）；
   - 测试 A（截断）：在副本上用 `snap_500` 覆盖目录后重启，核验定序器检测到外部已见 `(520, digest_520)` 与磁盘 `(500, digest_500)` 矛盾，**必须进入 `RECOVERY_REQUIRED` 并冻结全部副作用**（严禁静默自增 `home_epoch`）；
   - 测试 B（同长度异内容分叉与中段篡改）：在副本上写入不同的 `#501'`–`#520'`（长度同为 `520` 但链式 `tail_digest` 不同），另测仅改 `#501` 中段字节，核验同序号前缀校验精准捕获分叉并停机；
   - 测试 C（版本降级演练）：在副本上核验高版本 `nats-server` 打开并写入后的目录是否允许旧版二进制回滚打开，明确回滚必须依赖快照备份而非原地降级。

---

### 1.3 探针域 3：Headscale / Tailscale HTTPS、WebAuthn 与 OS 真实服务重启保活探针

1. **私有 Headscale 环境下最小可信 Web 确认端 HTTPS & WebAuthn 探针**：
   - 在目标 Tailscale SaaS 与私有 Headscale 两套环境下，实测最小可信 Web 确认页获取可信 HTTPS 证书的开箱路径（Tailscale `tailscale cert` vs Headscale 侧 ACME DNS-01 / 私有根 CA）；
   - 在目标主力设备（macOS 桌面、无平台认证器的 Linux 桌面、手机浏览器）上调用标准 `navigator.credentials.create` / `get` 验证 WebAuthn/FIDO2 签名绑定 `action_digest`；
   - **客观定标与严格降级下限（探针只测可用载体，严禁自动放宽安全策略）**：
     - 目标环境具备有效 HTTPS 源且用户设备支持 WebAuthn → 启用 **`VERIFIED`**；
     - 私有 Headscale 无公信证书或无平台硬件认证器 → 启用零证书依赖的已登记独立设备非对称密钥签名 **`DEVICE_BOUND`**（**Wave 1 明确载体为另一台已登记机器上的 `nervctl device sign`**；`app-tauri` 为 Wave 2）；
     - 仅会话凭据 **`SESSION_ONLY`** 仅作同主权显式人工降级项（界面持续红标提示“对本机同 UID Agent 无防护”）；**跨 Owner 动作永久禁止降级为 `SESSION_ONLY`**，若当前部署既无 `VERIFIED` 也无独立 `DEVICE_BOUND` 载体，则**关闭对应高保证动作**而非回落至 `SESSION_ONLY`。
2. **Tailscale 双轨与 Headscale 能力交集实测**：
   - 实测 Headscale 加载 Deny-by-Default HuJSON 策略文件（用 `group:admins` 替代 `autogroup:admin`），输出正反向连通矩阵，明确验证“策略语法错误/缺失时默认零放通”而非回退开放；
   - 实测无头 Linux 个人机以 `User-Owned` 注册后的密钥过期提醒与关闭 key expiry 的自动化检查提示；
   - 实测 `--use-host-tailscale` 在 Linux（`tailscale set --operator=$USER`）与 macOS（Standalone / App Store / CLI 三形态）下访问 LocalAPI `WhoIs` 的权限与稳定性；
   - 实测在 `autogroup:self` 放通 P2P 路径时，`nervd` P2P 监听器对未带有效 Hub 短期节点准入凭证或处于 `PENDING`/`QUARANTINED` 状态的连接是否 100% 拒绝。
3. **OS 级守护进程与真实服务管理器重启下的 `nerv-holder` 存活实测**：
   - **Linux `systemd` 真实重启 + `logind` linger + cgroup 逃逸探针**：
     - 配置临时用户级 unit（`nervd-probe.service`）拉起原型 `nervd` → `nerv-holder` → 受管测试子进程，执行 `loginctl show-user "$USER" -p Linger` 探测并在 `Linger=no` 与 `Linger=yes` 下退出 SSH 验证 `keeps_running_after_logout` 准确性；
     - **强制实测真实 `systemctl --user restart nervd-probe.service`**：验证 `nerv-holder` 启动自检（`setsid`、stdio 重定向、忽略 `SIGPIPE`/`SIGHUP`、脱离 `nervd` 进程组与 cgroup——如独立 transient scope，而非把整服务粗暴放宽为无清理）后，**`nerv-holder` 与受管 Harness 子进程 PID 在服务重启前后 100% 不变**，且不会因原 `nervd` 日志管道关闭收到 `SIGPIPE` 退出。
   - **macOS `launchd` 真实重启 + 保活 + 休眠时钟探针**：
     - 配置临时用户级 `launchd` plist（`dev.nerv.probe.daemon`）拉起原型 `nervd` → `nerv-holder` → 受管测试子进程，**强制实测真实 `launchctl kickstart -k "gui/$(id -u)/dev.nerv.probe.daemon"`** 以及关闭终端/宿主 App，验证 `nerv-holder` 通过 `setsid` / 独立会话域逃逸后，**`nerv-holder` 与受管 Harness 子进程 PID 100% 不变**；
     - 合盖真实休眠 5 分钟后唤醒，实测 Go 单调时钟（`mach_absolute_time`）与墙钟跳变差值，验证休眠恢复后立即将租约与触发器标为 `SUSPECT` 重验，绝不产生“合盖期间满速运行”假象。
   - 所有实测记录落盘 `testdata/traces/os-keepalive/<os>-<arch>/<run_id>/service-manager-holder-survival.json`。

---

### 1.4 探针域 4：Hub 单点 RPO & 容灾定标（开工前必签口径 + 隔离原型演练）

由于任何多节点/多主权 Swarm 的唯一权威 Home 均驻留在 Hub 角色（单二进制 `nervd hub`，保留 `nervhub` 作为别名），开工前必须在 `SPEC.md` 中**诚实写死单机 Hub 的故障分级、RPO/RTO 口径与恢复演练流程**，杜绝将单写者架构误标为高可用：

| 故障级别 | 影响范围 | Wave 1–2 单机 `nervd hub`（定时冷备）口径 | Wave 3+ 可选 3 节点 JetStream R3 集群边界 |
| :--- | :--- | :--- | :--- |
| **L1：`nervd hub` 进程崩溃 / OOM / `kill -9`** | 内存态丢失，磁盘完好 | **RPO = 已落盘水位**（默认 `sync_interval: always`，仅在探针 1.2 证实可观测 fsync 水位后放宽）；**RTO < 10s**（由 `systemd`/`launchd` 拉起并重放折叠索引，节点侧 Outbox 自动对账续传）。 | 同左，且其余副本毫秒级接管 Leader，连接自动重连。 |
| **L2：Hub 宿主机异常断电 / 内核 Panic** | 未落盘尾部可能丢失 | 若尾部截断与外化 `Receipt` 矛盾，强制进入 `RECOVERY_REQUIRED` 冻结副作用；经人工核对或 `ForkShared` 续跑，**零静默复用旧 `#seq`**。 | R3 多数派提交保证已确认写入不丢；失联少数派自动拒写（CP 优先）。 |
| **L3：Hub 整盘永久损毁** | 全部未异地备份的近期事件丢失 | **目标恢复点 = 最近一次一致性备份点（默认周期 5–15 分钟，未确认区间如实标为 `UNKNOWN`）**；恢复启动**先关闭全部准入**并核对外部 `state_generation` / 停止代 / 授权代，期间共享 Swarm 返 `HOME_UNAVAILABLE`，对丢失尾段的活跃 Swarm 执行显式 `ForkShared` 并附未决后果清单。 | 单盘/单节点损毁 RPO = 0（在线重建副本）；双节点同时损毁进入不可写保护，需冷备恢复。 |

**单机冷备与恢复演练标准（Pre-Wave-0 第 3 天 — 运行于独立 NATS + SQLite 隔离原型，不依赖尚未编码的 `nervd hub`！）**：
1. **隔离原型初始化（`cmd/probe/dr`）**：在临时目录启动独立的 `nats-server` 2.12 实例与原型 SQLite（模拟 `local-state.db`、`projection.db` 及外部 `state_generation` 检查点清单），写入 ≥ 500 条带链式 `event_digest` 的测试事件与模拟停止锁记录；
2. **一致性热备份**：执行 `nats stream backup` 快照 JetStream Streams，同步以 SQLite 在线热备（`VACUUM INTO`）备份原型状态库，连同 `(StreamKey, last_seq, tail_digest, state_generation)` 清单拷贝至独立临时备份目录；
3. **毁盘还原与防旧备复活演练**：清空原型运行目录 → 从备份还原 → 启动隔离原型重放器 → 校验：① 投影表纯净重建与基线逐条一致；② 旧 `Receipt` 与截断副本触发 `RECOVERY_REQUIRED`；③ 故意还原早于最新外部 `state_generation` 的整套合法旧备份，验证恢复路径**默认先关闭准入并拒绝复活旧任务**；④ 记录实测数据量与实际 RTO 至 `testdata/traces/nats/<nats-ver>/<os>-<arch>/<run_id>/hub-dr-drill.json`。
> 注：真实 `nervd hub` + `nervd node` 完整容灾与旧备份回滚验收在 Wave 0/1 随 `T2`、`T3` 执行。

---

## 二、两级证据冻结铁律与分波次并行交付计划

### 2.1 两级证据冻结铁律（外部适配 vs 原生契约）与 `Gate P0` 收敛

彻底终结“对着空气冻结全量 SPI 再靠 Fake 互骗”与“要求尚未获准编码的原生系统先出轨迹的自举死锁”，在 `M0` 与 `testkit/` 建立以下 4 条刚性 CI 守卫：

1. **两级证据晋升门禁（外部契约与原生契约分治）**：
   - **第一级 · 外部适配契约（`HarnessDriver`、`MeshTransport`、MCP 客户端适配矩阵）**：凭 **Pre-Wave-0 脱敏实机轨迹**晋升稳定；对支持能力须提交至少 `1` 条成功 + `1` 条失败/拒绝轨迹，**对原生不支持的能力（如 Pi 无权限审批）以显式结构化拒绝/不可用证据（`UNSUPPORTED`）计入合格**。
   - **第二级 · `nerv` 原生契约（`proto/nerv/v1/envelope.proto`、`proto/nerv/holder/v1/*.proto` 与北向稳定 RPC）**：Pre-Wave-0 与 Wave 0 编码初期作为候选草案并行迭代，**在 `Gate W0` 凭真实双进程（Hub + Node）`skeleton-e2e` 实机轨迹正式锁定**并启用 `buf breaking`（`proto/nerv/v1/` 与 `proto/nerv/holder/v1/` 严检破坏性变更，`proto/nerv/v1alpha1/` 由 `buf.yaml` 的 `ignore_unstable_packages: true` 豁免）。
   - **`Gate P0` 必过集合收敛**：Pre-Wave-0 放行启动 Wave 0 的 Harness 必过集合缩窄为 **`{codex, opencode, 1 个 ACP 参照（如 agy acp / dsh --profile acp / codex-acp 中实测全通者）}`**（至少 1 条受管链路完整实证原生权限回调、取消、可靠轮界与探针 11 MCP 调用）；其余 Harness 并行探测、诚实登记 `CapabilityMatrix`，**不阻断 Wave 0 开工**。
2. **Day-1 零重写骨架字段（豁免 Pre-Wave-0 前置轨迹门，于 `Gate W0` 锁定）**：
   - 信封必带 **`required_features[]`**（接收端遇到不支持的必选安全特性必须**直接拒收**，严禁靠 Protobuf 忽略未知字段造成安全降级）与开放事件类型 `payload_type`（避免所有泳道争抢 `envelope.proto` 中心 `oneof`）；
   - 四级证据模型：`COMMITTED / PROJECTED / DELIVERED / EFFECT_CONFIRMED` 与全仓唯一 `OpResult{key, status: Accepted | Rejected | Unknown, reason?, receipt?}` + `Lookup(ctx, OpKey)`（由 `pkg/nervpb` 生成纯消息，零重复手写结构）；
   - 多主权零重写字段：统一超集 `Principal(issuer, subject_id, kind, owner_id, node_id?, instance_id?, run_epoch?, delegation_id?)`（`issuer` 不强等于 `authority_id`）、`OpKey = (issuer, subject_id, target_scope, op_id)`、覆盖全部规范语义字段的 `intent_digest`、链式 `event_digest = H(prev_digest || canonical(event))`、`StreamKey(authority_id, scope_kind, scope_id, home_epoch)`、`EventRef(StreamKey, seq, event_digest)`、`auth_epoch`、`proof_kind` / `proof_bytes`、`parents: EventRef[]`、`basis[]`；
   - **跨主权消息与服务分层**：`SignedIntent` / `Receipt` 消息体自 Day-1 放入 **`proto/nerv/v1/`**，跨 Operator 独立公网 mTLS **监听服务**留在 **`proto/nerv/v1alpha1/`**（Wave 3 启用）；
   - 规范化 URI（根与事件分离，补权威段）：`scope_ref` 为 `board://<authority>/<swarm>/<epoch>`、`room://<authority>/<room>/<epoch>`、`forum://<authority>/<scope>/<epoch>`（`<scope>` 为 `project.<project_id>` 或 `global`）；`event_ref` 为 `<scope_ref>/<seq>`（跨权威强制补全权威段）；`artifact://<sha256>`（彻底废除 `#seq` fragment）。
3. **刻意保持精简与 `v1alpha1` / 延后清单**：
   - Outbox 砍掉复杂依赖求解器，Wave 0–1 采用按 **`(author_agent, target_scope)` 严格 FIFO**（确定 `Rejected` 为终态不阻塞后续无依赖项，`Unknown` 停本队列）；
   - Artifact 砍掉 6 态 Pin 租约协议，Wave 1 采用**触发器在执行侧见到字节可达与摘要验真才点火**；
   - 保留在 `v1alpha1` 或明确延至 Wave 2/3 的能力：合作式 Mirror 原位迁移（待探针 1.2 裁决）、Biscuit 离线衰减委托、Pattern B 共享执行、跨 Operator 监听服务、`--via` 临时沙箱、`driver-herdr-core` / `plugin-herdr-app`、`moderated` 持麦令牌、`UserPreferenceDoc` CAS、L2 `SurfaceInterest` 详细流、完整双向原生 TUI `Human Takeover`、`/mcp/v1/operator`。
4. **Fake–Real 对等性铁律与编译契约检验（`testkit/`）**：
   - `testkit/` 从 `M0` 彻底剥离，允许内嵌真实 `nats-server`、真实 SQLite 与真实子进程；**Fake 归各自真实实现泳道维护**（`testkit/fakes/transport` 归 Lane B1，`testkit/fakes/collab` 归 Lane B2，`testkit/fakes/policy` 归 Lane C，`testkit/fakes/runtime` 归 Lane D1，`testkit/fakes/driver` 归 Lane D2；Lane A 维护合规套件与故障编排器）；
   - `RunTransportComplianceSuite` 与 `RunHarnessDriverComplianceSuite` 同时覆盖 Fake、真实单组件与组合进程；Go SPI 接口兼容性以**编译期契约测试 + 合规套件**保障（不谎称由 `buf breaking` 检查 Go 签名）；
   - **CI 红线**：Fake 与真实组件必须**均通过合规断言**（两者同时失败不算“零偏差”），且**“Fake 通过但真实组件失败”的用例数严格为 `0`**，否则直接阻断合并。

### 2.2 5 阶段交付流水线与出口门禁全景

```mermaid
flowchart LR
    P0["Pre-Wave-0: 4域实机探针与卫生守则 (Day 1-3)"]
    W0["Wave 0: 最小M0 + pkg/nervpb + testkit + 双进程skeleton-e2e"]
    W1["Wave 1: 2参考驱动与ACP + M1-M4 + 黄金4命令 + 13工具Gatekeeper + Room"]
    W2["Wave 2: 完整6驱动 + 同Hub双主体 + 宿主插件 + Operator端点 + Global Forum"]
    W3["Wave 3: 跨Operator mTLS + Biscuit + Pattern B + --via + MLS/VM/A2A评估"]
    G4["GA / 扩展放行: 跨组织联邦实测 + 独立架构迁移RFC签核"]

    P0 -->|"Gate P0: 4域脱敏轨迹 + 3必过Harness + 原型DR"| W0
    W0 -->|"Gate W0: standalone与双进程skeleton-e2e + 锁定v1与holder.v1"| W1
    W1 -->|"Gate W1: 混沌门 T1-T9, T11-T13, T15 + 双身份负测"| W2
    W2 -->|"Gate W2: 撤权提交线 T10 + 跨机6异构实战 T14"| W3
    W3 -->|"Gate W3: 跨Operator T10 + 迁移评估通过"| G4
```

### 2.3 分波次交付范围与显式延后边界表

| 波次 | 核心目标 | 必须交付范围（严禁缩水） | 显式暂缓范围（严禁夹带拖垮主线） | 强制出口门禁 |
| :--- | :--- | :--- | :--- | :--- |
| **Pre-Wave-0** | 无污染实机取证，取代猜测 | ① 在「牺牲会话、不牺牲身份」铁律下完成 6 Harness 11 项探针（含 stdout 写模式、探针 11 MCP 客户端实测、`srt` 嵌套；必过集 `{codex, opencode, 1 ACP}`）与首版 `CapabilityMatrix`；② NATS 2.12 4 项探针（含 fsync 水位/macOS `fullfsync` 与 Mirror 提升裁决）；③ Headscale HTTPS/WebAuthn + 真实 `systemctl`/`launchctl` 下 holder 存活探针；④ 独立 NATS+SQLite 原型 DR 演练与 RPO 定标。 | 任何业务功能编码、原生契约提前冻结。 | `testdata/traces/` 四域脱敏落盘（CI 金丝雀扫描 = 0）+ `{codex, opencode, 1 ACP}` 过门 + 候选 `SPEC.md` 签发。 |
| **Wave 0** | 落地最小 `M0` 并打通单机与双进程真机骨架 | ① 最小 `M0`（`proto/nerv/v1` + `v1alpha1` + `holder/v1` + `pkg/nervpb` + 分类 `pkg/spi`）+ 构建期生成 `sdk/go` / `sdk/ts`（W0–W1 不入库防冲突）；② 独立 `testkit/`；③ 薄存储适配层 `internal/platform/localstore` + `M2` 零存储纯 `Decide/Apply` + `M6` 零存储经 `spi.KVStore` + 最小真实 `M6` + `internal/app`（单二进制 `nervd hub\|node\|standalone\|holder\|connect`）；④ **双形态 `skeleton-e2e`**：同时贯通 **`standalone` 单进程** 与 **真实双进程（Hub + Node 回环 OS 进程）**——真实嵌入式 NATS + 双 SQLite + `nerv-holder` + 1 真实受管驱动（如 `codex`）+ 真实本地 MCP 端点跑完「发帖→读→`swarm_park`→回合结束→唤醒」**及 1 张真实跨进程权限卡的决定（`card.decided`）与回送（`card.result`）闭环**。 | 其余 5 个驱动、`sdk-py`、OpenAPI、完整 Web 控制台、联邦传输。 | **自首个 `skeleton-e2e` 绿基线合入起，后续每个 PR 必过** `standalone` + 双进程 `skeleton-e2e` + 丢回执返 `Unknown` 幂等计数 = 1 + 挂卡 `Cancel`/STOP 不阻塞不复活 + 锁定 `envelope.proto` 与 `nerv.holder.v1` + 首版 4 活跃端点 Golden + Fake/Real 零偏差。 |
| **Wave 1** | 纵向打穿单主权高可信生产闭环 | ① 2 个异构参考驱动（`driver-codex` + `driver-opencode`）+ 通用 `driver-acp`（16 项能力目录含 `CancelTurn`）；② `M1`–`M4` 核心全栈（`M2` 零存储、`M6` 经 `KVStore`、受管 `git update-ref` CAS + `lease_op(publish)`、Artifact 字节可达门禁、双谓词投递机与 `SUBMITTING`/`RECONCILING`、回路联锁、`draft_wait` 60s 硬上限、`Delegation(origin_nodes/target_nodes)`、`nerv.toml` 供应链校验）；③ **黄金 4 条 CLI 命令**（`nervctl up` / `nervctl swarm start` / `nervctl chat` / `nervctl room start`）+ `--skill`、`agent explain --json`、`inbox show/answer`、`hooks install`、`device sign`、`sign-request` 与卡住处置四件套（`explain`/`cancel`/`steer`/`kill + respawn --from-handoff`）；④ **静态角色 MCP 端点（`7 / 8 / 10 / 13`）**：Worker `7`（含 `monitor`）、Worker-Search `8`、Gardener & 隔离 `envoy` `10`、Gatekeeper **`13`**（含 `swarm_ctl` + `room_ctl` + `grant_direct_link`〔底层两人 `free_floor` Room 预设〕）及 **极简角色基线 + `prompt_mode`**（Owner Profile 专属，仓库 `nerv.toml` 严禁）；⑤ Web 最小可信确认页与看板（独立路由、禁消费偏好与展示元数据、`LOCAL_TRUST_ONLY` 标识）；⑥ 独立异构 `verifier` + `cron` 提案式 `doc-gardener`；⑦ **Private Meeting Room（`free_floor` / `blind_round` Home 私有托管 + 加盐承诺 + 原子 `room.reveal_body` → `ctl.room_round_revealed` + 首交即定 + 失败关闭 `VOID`）+ `promote_to_board` + `promote_to_forum`（Project Forum）**；⑧ 本地双身份负向越权测试。 | **明示暂缓至 Wave 2/3**：`/mcp/v1/operator`（Wave 1 Operator = 任意 Harness + `nervctl --skill`）、`moderated` 持麦令牌（仅留枚举）、Global Forum（并永久删除论坛 `blind_commit`）、`UserPreferenceDoc` CAS、L2 `SurfaceInterest` 详细流、完整双向原生 TUI `Human Takeover`、`--via` 临时沙箱、`driver-herdr-core` / `plugin-herdr-app`、`sdk-py`、OpenAPI v3、三端宿主 UI 插件、其余 4 驱动精调、跨网联邦监听。 | 通过 **`T1`–`T9`、`T11`–`T13`、`T15`** 全部故障注入与零套壳配置差分门禁 + 真实跨机任务（固定 Hub Home）跑通 + Gate W1 起 `sdk/` 入库启零漂移检查。 |
| **Wave 2** | 完整 6 驱动 × 同 Hub 双主体主权 × 宿主插件齐发 | ① **同 Hub 双主体（Alice × Bob，每 Owner 一个 NATS Account）** 完整主权边界、跨主体在线串行准入与撤权提交线、Owner Routing、Egress DLP、虚拟 Key 预算护栏；② 补齐其余 4 大原生驱动（`claude`/`antigravity`/`pi`/`dsh`，含 Pi/`dsh` 上行桥）按能力矩阵发布；③ Batch 1 宿主插件（Antigravity Side-Pane MCP App、Pi TS Extension 抽屉、`dsh` Cordis Plugin 面板）；④ **`/mcp/v1/operator`** 静态工具面、`UserPreferenceDoc`（经 `KVStore` CAS）、L2 `SurfaceInterest` 详细流、完整双向原生 TUI `Human Takeover`、Global Forum（论坛盲评统一开 `blind_round` Room 毕业回帖）、`sdk-py` / OpenAPI v3；⑤ 可选扩展：`moderated` 持麦令牌、外部/可选 `driver-herdr-core` + `plugin-herdr-app`、视探针 1.2 裁决的合作式 Mirror 原位迁移。 | 跨 Operator 独立公网 mTLS 监听口、`--via` 临时沙箱、Biscuit 离线衰减引擎、Pattern B 共享跨主权蜂群。 | 通过 **`T10`**（同 Hub 双主体撤权提交线）+ **`T14`**（跨机 6 异构实战 E2E，6 家逐一实证有效收发关轮）+ 公开 `CapabilityMatrix` 零虚报。 |
| **Wave 3** | 跨组织联邦扩展与极限安全加固 | ① 跨 Operator 应用网关 mTLS 监听口（复用 `v1` 已锁定 `SignedIntent`/`Receipt` 与 `M2` 处理器，**零核心重写**）；② **`--via` 临时沙箱**（前置 `ViaAttestation` + `EphemeralDelegation` + 单 Swarm 凭据 + 强制死人开关 RFC）；③ **Biscuit** 离线衰减委托（接入预留 `proof_kind`/`proof_bytes`）；④ **Pattern B** 共享跨主权蜂群（独立隔离执行域 + 退出历史归属契约）；⑤ **需前置独立架构迁移评估的高阶扩展（绝不谎称“零内核改动”）**：**MLS (RFC 9420)** 端到端加密、**Firecracker MicroVM** 强隔离、**A2A v1.0** / **AP2+x402** 商业结算、**Zulip Bridge**。 | 严禁将 MLS、Firecracker 或结算账本包装成“轻量 Hook 插件”偷渡上线，须各自立项做存储/索引/观测层架构迁移评审。 | 跨独立管理域 Pattern A 实网对通 + `T10` 跨 Operator 撤权演练通过 + 各迁移项独立 RFC 签核。 |

#### 显式延后与裁剪边界速查表（Wave 0–1 泳道严禁偷跑）

| 延后特性 | 锁定波次 | Wave 0–1 明确边界与占位规则 |
| :--- | :---: | :--- |
| **`/mcp/v1/operator`** | Wave 2 | Wave 1 Operator = 任意带 Shell 的 Harness + `nervctl --skill`（受同一节点 `Delegation` 约束）；Wave 1 不为未定稿清单冻结 Golden。 |
| **`moderated` 持麦令牌** | Wave 2+ | `proto` 仅保留枚举值；Wave 1 Room 专注 `free_floor` 与 `blind_round`（`grant_direct_link` 底层统一为两人 `free_floor` Room 预设，论坛 `blind_commit` 永久删除）。 |
| **`UserPreferenceDoc` CAS** | Wave 2 | Wave 1 最小确认页无跨端布局同步，且可信签署页**永久严禁消费任何偏好或展示元数据**；Wave 2 经 `spi.KVStore` 实现。 |
| **L2 `SurfaceInterest` 详细流** | Wave 2 | Wave 1 仅提供 L1 摘要、Inbox 与带分作用域 `EventRef` 屏障的看板尾随；Token 增量与 PTY 视口延至 Wave 2 并配套跨 Owner 隔离鉴权。 |
| **完整双向原生 TUI `Human Takeover`** | Wave 2 | Wave 1 卡住处置聚焦确定性四件套（`explain` / `cancel` / `steer` / `kill + respawn --from-handoff`）。 |
| **`driver-herdr-core` / `plugin-herdr-app`** | Wave 2+ 可选/外部 | 移出 Day-1 核心仓库目录树；带内 OSC 7501/7577 不可信，绝不驱动审批、调度、回收或执行自报恢复命令。 |
| **`--via` 临时沙箱** | Wave 2/3 | Day-1 不创建 `internal/mesh/via`；仅保留 `NodeBeacon.temporary` 占位，启用须前置独立信任契约 RFC。 |

> **为什么 Wave 3 诚实删除“零内核改动”承诺？**
> - **MLS (RFC 9420)**：服务端不可见明文后，Hub 侧 `projection.db` 的 FTS5 全文检索、服务端 DLP、`@mention` 展开与 `ref_get` 预览必须整体迁移至客户端或安全域内，且 MLS 群成员 `epoch` 必须与定序器提交原子绑定；
> - **Firecracker MicroVM**：不仅是更换外层沙箱包装，而是根本改变工作区卷挂载、身份凭据注入、进程组可观测性（`quiescent`）与本地 MCP 上行网络路径；
> - **AP2 + x402 / 商业结算**：必须引入可审计的耐久双录账本、预留-结算-对账状态机与争议处置，绝非单点 Hook；
> - **A2A v1.0 / Zulip Bridge**：作为外部协议网关接入，须严格通过 `M2` 边界准入与 `trust_tier = external` 强制隔离。

### 2.4 并行 Coding Swarm 泳道分工蓝图（7 并行泳道 + 独立验证 V，零文件冲突）

依托 `04-HEADLESS-API-AND-MODULAR-PARALLEL-PLAN.md` 的无环模块 DAG 与「模块 / 存储 / 进程」三界重切方案，将原先过重的 Lane B 与 Lane D 拆细为 **7 条开发泳道（A / B1 / B2 / C / D1 / D2 / E）+ 1 条独立验证泳道（V）**，严格按目录所有权排他写入，**Fake 归真实实现泳道维护，Wave 0–1 生成代码 `sdk/` 由构建产出不入库（Gate W1 再入库并启用零漂移校验）**：

| 泳道编号 | 负责模块与专属目录 | Wave 0 职责 | Wave 1 职责 | Wave 2 职责 |
| :---: | :--- | :--- | :--- | :--- |
| **Lane A** | `M0` + `testkit/` 框架 (`proto/`, `pkg/nervpb/`, `pkg/spi/`, `testkit/{compliance,harness,chaos}/`, `buf.*`, `cmd/probe/`) | 吸收 Pre-Wave-0 外部轨迹，建立 `v1`/`v1alpha1`/`holder/v1` 候选与分类 `pkg/spi`（`inproc`/`submit`/`consume`），建合规框架与故障编排器；Gate W0 锁定 `envelope.proto` 与 `holder.v1` | 按实测反馈增量演进域契约；维护 `T1`–`T13`、`T15` 自动化混沌框架 | 扩展 `sdk-py` / OpenAPI v3 产线；固化 `T10`/`T14` 回归框架 |
| **Lane B1** | `M1` (`internal/mesh/`, `testkit/fakes/transport/`) | 嵌入式 NATS 2.12、`spi.AuthorityLog`（ingress subject + 流 subject 发布 ACL）+ `spi.KVStore`（JetStream KV）、per-node subject 过滤持久消费者、维护真实对等的 `fakes/transport` | 固定 Home 路由、Tailscale/Headscale 双轨策略、`NodeBeacon` 与 P2P 准入校验、双进程控制事件投递通道 | 同 Hub 每 Owner NATS Account 隔离、视探针 1.2 裁决的可选合作式 Mirror 原位迁移 |
| **Lane B2** | `M3` + `localstore` (`internal/platform/localstore/`, `internal/collab/`, `testkit/fakes/collab/`) | 抽出零业务薄存储层 `localstore`（WAL/`FULL`/`state_generation`/损坏门禁/热备）、定序器权威折叠与 `authority-snap.db`、零副作用 `projection.db`、`(author_agent, target_scope)` FIFO Outbox、维护 `fakes/collab` | 4 宫格空间（含 Meeting Room `blind_round` Home 私有托管 + 原子揭晓、两人 `free_floor` 直连预设、Project Forum）、受管 `git update-ref` CAS、Artifact 字节可达门禁、`cron`/事件触发器 | Global Forum、CJK-safe FTS5 调优、跨主体流配额与审计 |
| **Lane C** | `M2` (`internal/policy/`, `testkit/fakes/policy/`) | **零存储**纯函数 `Decide/Apply` 状态机（提案、卡片、委托、撤权）+ 最小身份鉴权 + `Card` 纯决定（含 `DECIDED→EXPIRED`）；Profile 白名单解析器移归 `M2`；维护 `fakes/policy` | `Delegation(origin_nodes/target_nodes)` 计划钉扎、`nerv.toml` 供应链校验（禁提示词键）、三档在场与 `nervctl device sign`、SSH Device-Code、独立 `signer_set_rev` 多签 | 同 Hub Alice×Bob 在线串行准入、Egress DLP、虚拟 Key 预算、撤权 `ACTIVE(e)→DENIED(e+1)` 提交线 |
| **Lane D1** | `M4` (`internal/runtime/`, `testkit/fakes/runtime/`) | 节点本地 `runtime_inbox` / `runtime_delivery`（经 `localstore` 自管表）、静态分角色 MCP 端点池（`7/8/10/13`）与新旧握手双栈、`ARMED→TurnClosed→WAITING` 核心状态机、本地 `DISPATCHING` 与 `STOP` 串行点、维护 `fakes/runtime` | 双谓词与 `acknowledged_coverage`、`SUBMITTING`/`RECONCILING`/`BLOCKED(turn_state_unknown\|redelivery_pending)`、工具描述卫生句 + Turn-0 4–5 行角色卡、`DeliveryFrame.authority_class`、`prompt_mode`、回路联锁、`draft_wait` 60s 硬上限、`Supervisor` | `/mcp/v1/operator` 静态工具面、完整双向原生 TUI `Human Takeover` 交还状态机 |
| **Lane D2** | `M5` (`internal/drivers/shared/`, `internal/drivers/{codex,opencode,acp,sdk,claude,antigravity,pi,dsh}/`, `testkit/fakes/driver/`) | `nerv-holder` 5 项窄职责（含上行完整帧与写日志、按协议帧落盘对齐淘汰、`Gap`、`control_rev` 抢占、启动自检脱离 cgroup）、16 项能力目录（含 `CancelTurn` + `Lookup(ctx, OpKey)`）、认领 `driver-codex` 打穿 `skeleton-e2e`、维护 `fakes/driver` | `driver-opencode` + `driver-acp` + `driver-sdk`；实证 `nervctl hooks install` 可逆差分 | 补齐 `driver-claude` / `driver-antigravity` / `driver-pi` / `driver-dsh`（含 Pi/`dsh` `uplink/` 上行桥）；可选外部 `driver-herdr-core` |
| **Lane E** | `M6` + `M7` + 组合根 (`internal/gateway/`, `internal/app/`, `cmd/{nervd,nervhub,nervctl}/`, `clients/*`) | `M6` **零存储**（经 `spi.KVStore`）、`internal/app` 组合根与单二进制 `nervd`（`nervhub` 别名）、最小真实 ConnectRPC 网关装配 `standalone` 与双进程 `skeleton-e2e` | **黄金 4 命令**（`up`/`swarm start`/`chat`/`room start`）+ `nervctl` 全套（`--skill`/`explain`/`inbox show\|answer`/`hooks install`/`device sign`/`sign-request`）+ 独立 TCB 最小 Web 确认页与看板 + 分作用域 `EventRef` 屏障重同步 | 完整 Web Console + `plugin-antigravity` / `plugin-pi` / `plugin-dsh` + `UserPreferenceDoc`（经 `KVStore`）+ L2 `SurfaceInterest` |
| **Lane V** | 独立异构 **`verifier`**（只读产品代码 + 独占独立红队验收脚本目录 `testkit/chaos/verifier_e2e/`） | 审查 `M0` 是否有未获轨迹支撑的外部硬冻项；独立复验 `standalone` 与双进程 `skeleton-e2e` 及 Fake/Real 对等性 | 独立编写红队越权与负向脚本，逐项执行并签核 `T1`–`T9`、`T11`–`T13`、`T15`（防“作者自测放水”） | 执行 Alice×Bob 撤权压测 `T10` 与跨机 6 异构实战 `T14`，核验公开 `CapabilityMatrix` 零虚报 |

---

## 三、可证伪故障注入与混沌验收矩阵（`T1`–`T15`）

### 3.1 正式退役的 5 个“虚荣数字门禁”及替代口径

双模型盲评一致指出，v3.1 的 5 个宣传数字要么在分布式物理约束下不可成立，要么制造有害优化激励。v3.2.1 全部正式退役，替换为**可证伪不变量 + 分层可观测分布**：

| 已退役的虚荣数字 | 退役原因（物理与工程反证） | v3.2.1 替代的可证伪验收口径 |
| :--- | :--- | :--- |
| **`<5ms` `swarm_park`** | 真正的防丢唤醒要求在 `local-state.db` (`synchronous=FULL`) 持久化登记 `ARMED` 与 `wait_generation`，且真正休眠发生在原生 `TurnClosed` 之后；硬卡 `<5ms` 会诱导实现退化成易丢信的内存队列，且端到端耗时由模型回合结束主导。 | **核心不变量**：7 切点 + 4 扩展场景故障注入下零静默丢唤醒、零重复执行（`T6`）；**附加分层指标**：单独报告本地持久登记 p50/p95/p99 与端到端唤醒延迟，披露硬件与刷盘配置。 |
| **`0ms` Emergency STOP** | 跨机网络传输、队列排队、协议级协作取消（ACP `session/cancel`）与工具子进程组清理皆有物理耗时；分区失联节点根本收不到 STOP。 | **核心不变量**：STOP 经独立高优通道同事务推进 `stop_epoch` 并压住 `desired_state=stopped` 关闭一切新准入，重连先读停止代，受管进程组清理后存活进程数为 `0`，`Bridged`/失联节点诚实标 `PARTIAL`/`UNKNOWN`（`T5`、`T8`）；**附加指标**：分别报告受理延迟与各执行点停止确认时间线。 |
| **`<1s` Revoke Peer** | 跨分区失联节点在撤权前后看到的本地离线状态完全不可区分，信息论上无法保证全网 1 秒内停机；四步并发缺乏共同提交点会留下授权空窗。 | **核心不变量**：以 `ACTIVE(e) → DENIED(e+1)` 持久提交为唯一提交点，跨主体新准入一律在线过权威点（断联即拒），提交后各受控入口接受的旧代动作数严格为 `0`（`T10`）；**附加指标**：按入口分层报告拒绝 p50/p99 与未确认执行点数量。 |
| **`>85%` Prompt Cache 命中率** | 命中率由休眠时长与供应商缓存 TTL 分布、`doc-gardener` 改写共享指令文件频率、以及是否新建干净 `verifier` 冷启动共同决定；一刀切 `>85%` 会惩罚干净派生（违背支柱三）并诱导维持冗长脏上下文。 | **核心不变量**：同一工具面版本（`/mcp/v1` vs `/mcp/v2`）、同一角色端点 `tools/list` 响应字节 SHA-256 跨回合、重启与真实二进制升级 100% 恒定，且角色卡与卫生句受 CI 字节/行数上限守卫（`T7`）；**附加分层指标**：按冷启动 / 热命中 / 空闲时长分桶报告 `cache_read_input_tokens / input_tokens` 与总任务费用，无遥测则诚实标 `unknown`。 |
| **`100%` 确定性接手 / Wave 3 零内核改动** | 正在执行的外部工具副作用、未决远程审批、离线未同步改动均不在 git patch 内；MLS 与 Firecracker 必然改变索引、观测与网络模型。 | **核心不变量**：同输入快照与验证回执严格绑定 `tree_digest`，受管合入点以 `git update-ref` CAS 拦截旧基线（`T11`），不可证实的外部副作用显式列出交人核对；Wave 3 高阶项明确标注前置架构迁移评估。 |

### 3.2 15 项混沌与红队验收总览矩阵（`T1`–`T15`）

| 编号 | 验收名称 | 目标波次 | 主责模块 | 核心红线（一票否决） |
| :---: | :--- | :---: | :---: | :--- |
| **`T1`** | 删 `projection.db` 纯净无副作用重建（含双流同号） | Wave 1 | `M3` | 1000 随机切点重建逐条一致、双流同 `#42` 零覆盖、重建期外部副作用增量 = `0` |
| **`T2`** | `local-state.db` 损坏与整套旧备份回滚诚实停机 | Wave 1 | `localstore`/`M3`/`M4` | 损毁与合法旧备份回滚均先关准入并报 `LOCAL_STATE_LOST`/`RECOVERY_REQUIRED`，零静默复活 |
| **`T3`** | JetStream 截断与同长异尾/中段篡改检测 | Wave 1 | `M1`/`M3` | 截断、同长分叉与中段篡改均进 `RECOVERY_REQUIRED` 冻结副作用，旧 `EventRef` 绝不变义 |
| **`T4`** | PubAck 丢失永久幂等、同文换目标与跨主体同号隔离 | Wave 1 | `M1`/`M3` | 同键同摘要事件与点火数 = `1`；同文换目标必 `IDEMPOTENCY_CONFLICT`；跨主体同号零串单 |
| **`T5`** | 真实服务重启/`kill -9` 热恢复与 `nerv-holder` 护航 | Wave 1 | `M4`/`M5` | 真实 `systemctl`/`launchctl` 重启 PID 不变、上行半帧安全、超环 `Gap→BLOCKED`、双附着 `control_rev` 栅栏 |
| **`T6`** | `swarm_park` 7 切点 + 4 扩展场景 + 游标保真 + `draft_wait` | Wave 1 | `M3`/`M4`/`M5` | 永久静默 = `0`、截断整批 `#14`–`#17` 均未确认、不调 park 三轮正常、`draft_wait` 60s 硬上限 |
| **`T7`** | MCP `7/8/10/13` Golden 哈希、跨升级冻结与角色卡 CI 上限 | Wave 1 | `M4`/`M6` | 4 活跃端点 `tools/list` 跨升级字节恒定、角色卡 ≤5 行/480B、头 ≤1,536B、跨角色越权 = `0` |
| **`T8`** | 权限卡抢答、无原 TUI、源端失联与本机 UDS 默认防自批 | Wave 1 | `M2`/`M4`/`M5`/`M6` | 至多 1 项 `DECIDED`、无原 TUI 有本机确定入口、本机 UDS 自批默认拒收、共享 Hub 零原文 |
| **`T9`** | 空白机 `nervctl up`、同 UID 红队越权与仓库 `nerv.toml` 注入 | Wave 1 | `M2`/`M3`/`M6`/`M7` | 空白首启幂等零公网暴露、仓库含 `prompt_mode` 等键 100% 拒载、同 UID 绕过主权签字 = `0` |
| **`T10`** | 撤权并发提交线与跨主体在线串行失败关闭 | Wave 2 / 3 | `M1`/`M2`/`M4` | `DENIED(e+1)` 提交后旧代新准入 = `0`、断联跨主体即拒、私域对照流量零受损 |
| **`T11`** | 受管仓库 `git update-ref` CAS + Artifact 字节可达门禁 | Wave 1 | `M3`/`M5` | 单变量改变旧代/基线/树/回执必拒、Artifact 字节未达前 `on_artifact` 点火 = `0` |
| **`T12`** | 默认回路联锁压测（双层扇出预算 + 防 `open` 死循环） | Wave 1 | `M3`/`M4`/`M2` | `open` 档死循环自动刹车、双层扇出不超额度、告警聚合防 Inbox 风暴 |
| **`T13`** | Meeting Room `blind_round` 分档隔离、原子揭晓与毕业升格 | Wave 1 | `M3`/`M4` | 单机 API 零泄/跨机 Hub 物理托管零泄、最后一票崩溃零半场揭晓、不足法定 `VOID`、Worker 仍 7 工具 |
| **`T14`** | 跨机 6 异构实战 E2E（6 家逐一实证 + 提案式 `doc-gardener`） | Wave 2 | `M1`–`M7` | `nervctl promote` 零损原会话、6 家逐一实证收发关轮、`doc-gardener` 仅提案写/受管窗口合入 |
| **`T15`** | **零套壳配置差分门禁（Zero-Wrapper Config Diff Gate）** | Wave 1 | `M4`/`M5`/`M7` | 默认全流程对用户全局配置/Hook 修改差分 = `0`；`nervctl hooks install/uninstall` 100% 可逆还原 |

---

### 3.3 逐项可执行验收规格卡（`T1`–`T15`）

#### `T1` · 删 `projection.db` 纯净无副作用重建一致性测试（含双流同号）
- **前置准备**：同时写入**两条独立权威流**（如 Swarm 流 `board://auth1/s1/1` 与 Room 流 `room://auth1/r1/1`），覆盖 Board 发帖、Channel 建频、成员变更、Meeting Room 揭晓、`on_event`/`on_artifact` 触发器与计费记录（总计 ≥ 500 条事件，且**两条流均包含同一序号 `#42`**），确保 `local-state.db` 留存触发器已消费位点。
- **故障注入**：在 1000 个随机事件切点（含写入中途、FTS 索引更新中、刚提交未投影）强行删除 `projection.db`（保留 JetStream 与 `local-state.db`），拉起重建器。
- **通过判据**：
  1. 重建完成后，规范化的业务查询结果（Board/Channel/Room/成员/FTS5 检索/未决列表）与未删库对照组逐条一致（**禁止拿 SQLite 文件字节相等作判据**）；
  2. **双流同号校验**：Swarm 流 `#42` 与 Room 流 `#42` 均完整存在且互不覆盖，投影器按 `(StreamKey, seq)` 幂等且各流独立维护 `applied_through`（非标量）；
  3. 重建期间，Hook 调用计数、触发器点火计数、Agent 唤醒计数、计费扣减计数的增量**全部严格等于 `0`**（投影器隔离包依赖且测试断言调用计数为 `0`）；
  4. 写后读请求携带 `min_event_ref` 时，若对应 `StreamKey` 投影落后必返回 `PROJECTION_LAGGING` 或有界等待至该流 `applied_through >= min_event_ref`。

#### `T2` · `local-state.db` 损坏与整套旧备份回滚诚实停机测试
- **前置准备**：节点上存在未出机的 `(author_agent, target_scope)` FIFO Outbox 队列（2 条）、已确认覆盖区间 `acknowledged_coverage`、1 把生效停止锁（`stop_epoch = 3`）及 1 个待答原生权限回调键；同时提前冷备一份位于 `stop_epoch = 1`（早于当前停止锁与外部锚定 `state_generation`）的**完整且 SQLite 校验和完全合法的旧 `local-state.db` 副本**。
- **故障注入**：分别执行 ① 删除 `local-state.db`、② 向 `local-state.db` 头部写入随机破坏字节、③ 注入只读/磁盘满错误、④ **整套合法旧备份回滚**（用 `stop_epoch = 1` 旧库完整覆盖当前 `local-state.db`），随后重启 `nervd`。
- **通过判据**：
  1. 场景 ①–③ 中系统**绝不**自动建空库并宣布“恢复成功”，启动即阻断业务写入并返回结构化错误码 `LOCAL_STATE_LOST`，明确列出受损类别（Outbox / 游标 / 停止锁 / 原生回调绑定）与人工恢复指引；
  2. **场景 ④（整套旧备份回滚）**：`internal/platform/localstore` 启动时比对**外部锚定的 `state_generation`**（及停止代/授权代），立即捕获整库回滚，**先关闭全部准入**并报 `LOCAL_STATE_LOST` / `RECOVERY_REQUIRED`，**绝不静默复活已停任务或放过旧授权代**；
  3. 停止锁损坏或回滚核验未获显式人工解除前，禁止自动恢复派发。

#### `T3` · JetStream 掉电截断与同长度异尾/中段篡改检测测试
- **前置准备**：Home Stream 写入 `#1`–`#500` 后冷备份目录为 `snap_500`；继续提交并对外签发 `#501`–`#520` 的 `Receipt`（含链式 `event_digest = H(prev_digest || canonical(event))`）并同步给远端镜像。
- **故障注入**：
  - 场景 A（截断）：停止进程，用 `snap_500` 覆盖隔离副本数据目录后重启；
  - 场景 B（同长度异尾分叉）：在 `snap_500` 上写入 20 条不同载荷的事件 `#501'`–`#520'`（长度同为 `520` 但链式 `tail_digest` 不同）后重启并接入已持有旧 `Receipt(520, digest_520)` 的环境；
  - 场景 C（中段篡改与越界同号核验）：篡改 `#501` 载荷字节并测试本地推进至 `#530` vs 外锚 `#520` 的同序号前缀摘要比对。
- **通过判据**：
  1. 场景 A、B、C 均被同序号链式前缀校验立即拦截，节点进入 `RECOVERY_REQUIRED` 并**冻结全部新写、唤醒与触发器副作用**；
  2. 系统严禁静默自增 `home_epoch` 或回拨游标销毁取证现场；
  3. 任何旧 `EventRef(StreamKey, 501, digest_501)` 在全系统内绝不会静默解析出新载荷 `#501'`。

#### `T4` · PubAck 丢失跨去重窗永久幂等、同文换目标与跨主体同号隔离测试
- **前置准备**：配置 JetStream 去重窗口为 `5s`（并另跑一次默认 `2m` 长窗回归），为目标事件绑定付费 `on_event` 触发器；准备两个独立身份 `Principal A` 与 `Principal B`。
- **故障注入**：
  1. 拦截并丢弃 Home 成功落盘 `Principal A` 的 `op_id = op_1` 后的 `PubAck`；
  2. 等待超过去重窗口（`10s` / `130s`）后，分别以①合规客户端先 `Lookup(ctx, OpKey)`、②测试器直接重放重复包的方式，用完全相同的 `OpKey = (issuer_A, subject_A, target_scope, op_1)` 与相同完整语义重试两次；
  3. **同键异文**：以同一 `OpKey` 提交修改后正文；
  4. **同键同文换目标/前置版本（same-body-changed-target）**：以同一 `OpKey` 与完全相同的正文 `"ok"`，但修改 `to` / `channel` / `mentions` / `expected_rev` 再次提交；
  5. **跨主体同号（cross-principal same-`op_id`）**：由 `Principal B` 使用相同 `op_id = op_1` 对同一 `target_scope` 提交并分别由 `A`/`B` 调用 `Lookup(ctx, OpKey)`。
- **通过判据**：
  1. `M3` 定序器维护**永久 `OpKey + 全语义规范 intent_digest` 索引**（绝不因保留期过期而按新操作重放；仅当历史存储不可查证时返回 `OUTCOME_UNKNOWN`）；
  2. 重试均返回与首次提交完全一致的原始 `Receipt(EventRef)`，Stream 内 `Principal A` 该 `op_id` 对应事件数严格为 `1`，`Fire` 落盘与下游付费触发器实际执行次数均严格为 `1`；
  3. 同键异文与**同键同文换目标/前置版本**均永久返回 **`IDEMPOTENCY_CONFLICT`**，既不写新事件也不泄漏旧回执（杜绝静默丢信）；
  4. `Principal B` 的同号 `op_1` 独立落盘互不冲突，`Lookup(ctx, OpKey)` 严格执行同范围鉴权，绝不跨主体泄漏回执。

#### `T5` · 真实服务重启/`kill -9` 热恢复与 `nerv-holder` 护航验证
- **前置准备**：同一节点经独立「一 Agent 一 `nerv-holder`」拉起 3 个受管 Agent（`A1` 长回合推理中、`A2` 挂着 1 张未答的 `OPEN` 原生权限卡、`A3` 处于 `ARMED`/`WAITING` 且持有后台 `sleep 300` 子进程树），另存在 1 个 `Bridged` 人类手起会话 `B1`。
- **故障注入**：
  1. **裸强杀与真实服务管理器重启**：分别执行 ① 向 `nervd` 发 `SIGKILL` 后拉起、② 真实 **`systemctl --user restart nervd.service`**（Linux）与 **`launchctl kickstart -k`**（macOS），验证 `setsid` / 忽略 `SIGPIPE` / 独立 cgroup 逃逸；
  2. **上行半帧截断（upstream partial-frame）**：向 `nerv-holder` 上行 IPC 写入长度前缀帧中途切断，另测已写管道但 `nervd` 在收到原生回执前崩溃；
  3. **停机超环形日志容量（outage exceeding ring buffer）**：令 `nervd` 离线并令受管 Harness 输出超过 holder 下行落盘环形日志容量上限的帧后重连；
  4. **双 `nervd` 并发附着（dual-`nervd` attach）**：启动第二个竞争 `nervd` 附着同一 holder，旧连接尝试继续写入；
  5. **STOP 与重启复活负测**：向 `A3` 与 `B1` 分别下发 Emergency STOP 后再次重启 `nervd`。
- **通过判据**：
  1. `kill -9` 与真实 `systemctl` / `launchctl` 重启后，`A1`/`A2`/`A3` 对应 Harness 子进程的 **OS PID 保持 100% 不变**，且 `nervd` 重连 holder **不递增** Harness 原生 `conn_epoch`（`A2` 权限卡仍为 `OPEN` 并可合法批准至 `APPLIED`，`A1` 不收到重复 `SubmitTurn`）；
  2. 上行半帧未收齐前被 holder 安全丢弃、不拼入 stdin；已写管道无原生回执者经 `Lookup(op_key)` 返 `WRITTEN` 后转 `UNKNOWN` 查账，**严禁推定 `NEVER_SEEN` 盲重发**；
  3. 停机超环后 holder 按协议帧边界对齐淘汰并返回 `Gap{first_available_offset}`，**`M4` 立即将实例置为 `BLOCKED(turn_state_unknown)` 并禁止 `SubmitTurn`/`Steer`**，仅允许经驱动重同步或人工清理退出；
  4. 双 `nervd` 附着时 holder 权威递增 `control_rev` 实施单附着抢占，**旧写端即时失效**，零双写串帧；
  5. 启动扫描在无任何新消息抵达的情况下自动恢复 `A3` 崩溃窗口内待件；STOP 同事务压住 `desired_state=stopped` 并推进 `stop_epoch`，`A3` 进程组存活数 = `0` 且重启后零复活；对 `B1` 如实返回 `PARTIAL` 且**绝不误杀人类自有进程**。

#### `T6` · `swarm_park` 7 切点并发 + 4 扩展场景 + 游标保真 + `draft_wait` 60s 硬上限
- **前置准备**：投影在 `#12`，目标匹配消息 `#14` 待投递；准备连续批次 `#14`–`#17`（4 条：`{14, 15, 16, 17}`）以及稀疏批次 `{14, 17}`。
- **故障注入**：
  - **7 切点矩阵**：在 ① 判空前、② `ARMED` 写事务后、③ MCP 返回前、④ 原生 `TurnClosed` 前后、⑤ 入箱后、⑥ 派发领取后、⑦ 驱动回执返回前 7 个切点，正交组合“消息先到/后到” × “`nervd` 崩溃/不崩溃”（重启后**严禁再发新消息 `#18`** 救活）；
  - **游标污染注入**：投递批次 `#14`–`#17` 后，依次触发 ① 回合在执行中于 `#15` 处被截断/中止、② 调用 `board_read(seqs=[80])` 定点读、③ 调用 `ref_get("forum://auth1/project.core/1/42")`、④ 同 token 不可区分身份的子代理执行一次读取；
  - **4 项必测扩展场景**：
    1. **全程不调 `swarm_park` 连续 3 轮**：Agent 连续 3 个回合均未调用 `swarm_park` 直接自然 `TurnClosed(completed)`；
    2. **确认后截断（truncation after ack）**：本回合内先调用 `swarm_park` 产生暂存确认，随后在正常关轮前发生 `truncated`/`aborted`；
    3. **崩溃在 `ARMED` 且原回合仍开（crash in `ARMED` with original turn still open）**：`ARMED` 落盘后、原生回合尚未结束前强杀 `nervd`（holder 保持原进程与原回合存活），再拉起 `nervd`；
    4. **`draft_wait` 60 秒非续期硬上限**：同 Owner 单标签与多标签连续键入续租草稿超过 60 秒，同时分别注入同目标普通投递、STOP、权限回送与 `blind_round` 截止事件；
  - **后台作业活性注入**：Agent 用原生 shell 起一个 40 分钟模拟后台任务并正常结束主回合（`turn_open=false, quiescent=false`），随即向其发送 `@mention` 消息，并让 `on_idle` 巡检器扫过该实例。
- **通过判据**：
  1. 7 切点全部组合在恢复扫描周期内，每个匹配事件必须落入 `已确认 / 已投递待确认 / BLOCKED(reason) / 终态` 四者之一，**永久静默丢失事件数 = `0`**，同一 `delivery_id` 的 `SubmitTurn` 次数 `<= 1`（`SUBMITTING` 排他态保护，回执丢失转 `RECONCILING`/`UNKNOWN`，不盲重发）；
  2. **整批未确认判据（修正）**：截断/中止回合（含“确认后截断”场景）撤销本回合全部暂存确认，**整批 `#14`–`#17`（全部 4 条；稀疏例 `{14, 17}` 全部 2 条）均保持未确认**并进入 `BLOCKED(redelivery_pending)`（有界重投）；定点读、`ref_get` 与不可区分身份子代理读取均**不推进**父会话 `acknowledged_coverage`；
  3. **3 轮不调 `swarm_park`**：每轮自然关轮均在同一事务分配唯一 `wait_generation`、正确推进本轮有效批次并自动衔接下一待件或转入 `WAITING`；
  4. **`ARMED` 崩溃且原回合仍开**：重启扫描先续接 holder 事实流核对原回合态，原回合未关前**严禁盲发第二次 `SubmitTurn`**，待原回合真正 `TurnClosed` 后再唯一唤醒；
  5. **`draft_wait` 60s 硬上限**：从**首个被挡待件**起算到达 60 秒时**必须放行一次调度**（多标签续租绝不重置上限）；STOP / 撤权 / 权限回送 / `blind_round` 截止 / `cron` / `on_stall` 全程零受阻，其他 Owner 零受影响；
  6. 后台任务运行期间（`turn_open=false, quiescent=false`），新消息在后台任务结束前即被立即投递（零 `QUIESCENCE_UNKNOWN` 死锁），`on_idle` 巡检不误杀；任务结束后 `nervctl notify self` 精确唤醒 1 次。

#### `T7` · MCP `2026-07-28` 分角色端点（`7/8/10/13`）Golden 字节冻结 + 角色卡 CI 上限 + 分桶缓存
- **前置准备**：启动本地无状态 MCP 服务（支持 `2026-07-28` 与旧 `initialize` 双栈），暴露全部 **4 个 Wave 1 活跃静态角色端点**：
  - `/mcp/v1/worker`（**7 工具**，绑定 `worker` / `verifier` / `monitor`）；
  - `/mcp/v1/worker-search`（**8 工具**，加 `forum_search`）；
  - `/mcp/v1/gardener`（**10 工具**，绑定 `doc-gardener` 与独立隔离 `envoy`）；
  - `/mcp/v1/gatekeeper`（**13 工具**，含 `swarm_ctl` + `room_ctl` + `grant_direct_link`〔底层两人 `free_floor` Room 预设〕）；
  - （注：`/mcp/v1/operator` 推迟至 Wave 2，Wave 2 启用后自动并入第 5 端点 Golden）。
- **故障与负载注入**：
  1. 跨 20 个回合、`nervd` 重启、不同 HTTP 复用连接与并发请求，抓取 4 个活跃端点全部分页的 `tools/list` 规范化输出（剔除请求级 JSON-RPC `id` 与传输头，保留 `ttlMs`/`cacheScope` 元数据）；
  2. **真实二进制升级字节冻结测试（`/mcp/v1` vs `/mcp/v2`）**：编译包含新增工具/字段的升级版 `nervd`（暴露 `/mcp/v2/...` 同时保留 `/mcp/v1/...` 兼容面）并滚动升级，检查旧活会话所绑定的 `/mcp/v1/...` 响应字节；
  3. **角色卡与卫生句 CI 上限核验**：检查所有 6 类内置角色渲染后的 Turn-0 静态头、工具描述卫生句与 `prompt_mode=none` 行为，以及 `Resume` / 热重启 / 压缩后是否暗中补发；
  4. **跨角色越权拒绝（cross-role deny）**：分别尝试 `doc-gardener` 与隔离 `envoy` 调用 `grant_direct_link`/`swarm_ctl`/`room_ctl`、`worker` 调用 `forum_search`/`forum_post`/`swarm_ctl`、`worker-search` 调用 `forum_post`，以及持 `worker` 凭证直连 `/mcp/v1/gatekeeper`；
  5. 跑 4 组真实或录制模型负载：① 冷启动 `verifier`、② 热循环短休眠（`<2m`）、③ 长休眠超 TTL（`>15m`）、④ `doc-gardener` 经受管窗口更新 `AGENTS.md` 前后。
- **通过判据**：
  1. 4 个活跃端点的 `tools/list` 规范化 JSON **SHA-256 与仓库 Golden 值 100% 恒定**（杜绝 Go map 随机序），且在**真实二进制升级期间旧活会话绑定的 `/mcp/v1/...` 字节零变化**（不击穿 Prompt Cache）；
  2. **角色卡与基线 CI 硬上限全部通过**：每张内置单角色卡 **≤ 5 行、≤ 480 字节**，工具描述内卫生规则 **总量 ≤ 6 条（每工具 ≤ 1 句）**，渲染后完整 Turn-0 静态头 **≤ 1,536 字节**，角色卡摘要纳入 Golden；`prompt_mode=none` 时基线增量为 `0`；`Resume` / 热重启 / 压缩绝不补发 Turn-0；
  3. 全部跨角色越权与跨 URL 端点调用 **100% 服务端拒收**，跨连接复用零角色串权；`nervctl --skill`、`llms.txt`、`agent-guide.md` 与角色卡同源校验一致；
  4. 遥测输出按冷/热/空闲分桶与指令文件版本分组报告 `cache_read_input_tokens / input_tokens` 与总费用，不支持遥测的 Provider 显式报告 `unknown`（不填 `0`）。

#### `T8` · 权限审批卡抢答、无原 TUI、源端不可达与本机 UDS 默认防自批验证
- **前置准备**：受管无头 `Spawned` Agent（无原生交互 TUI）触发一条含敏感环境变量与复杂参数的原生权限请求（含 `allow_once`、`allow_always`、`deny` 三选项）；分别准备**共享 Hub** 与**个人单主权 Hub** 两组部署。
- **故障注入**：
  1. 检查 Hub 侧数据库、事件流与推送载荷；
  2. 模拟 Web 与移动端同时对同一卡片发出相反决定（Allow vs Deny）；
  3. 模拟 Harness 原生连接重建（`conn_epoch` 从 `7` 变为 `8`）后新请求复用相同 `native_request_id = 42`，再投递针对旧卡的延迟批准；另测卡片处于 `DECIDED` 但未派发即超期进入 `EXPIRED`；
  4. 卡片进入节点本地 `DISPATCHING` 后在收到原生回包前杀掉 `nervd`；
  5. **源端不可达 + 无原 TUI（source unreachable & missing original TUI）**：断开源节点直连通道使其无法拉取原文，且确认被管进程为无头 stdio 进程无原终端；
  6. **直调审批 RPC（direct RPC bypass）**：绕过可信确认端直接向 Hub/节点发送伪造或缺少 `action_digest` / `card_rev` / `nonce` / 在场证明的审批 RPC；
  7. **本机 UDS 应答默认关闭负测（local UDS self-approve default-OFF）**：默认配置下，以同 UID 进程/Agent 经本机 UDS 调用审批应答接口尝试自批原生权限弹窗；随后显式开启 `SESSION_ONLY` 再复测并校验红标提示与跨 Owner 永久禁止；
  8. 尝试通过普通 Inbox 路径点击 `allow_always`（超出单次作用期）。
- **通过判据**：
  1. **共享 Hub** 存储与推送中**命令参数/环境变量原文出现次数 = `0`**，源端不可达时强制降级 **`LOCAL_ONLY`** 且远程界面不渲染批准按钮；**个人单主权 Hub** 仅允许在带 TTL 的非流临时存储中中继原文且不入常规备份、到期即清；
  2. **无原 TUI 确定性处置**：`LOCAL_ONLY` 场景下为无头 `Spawned` 进程提供确定性本机入口 `nervctl inbox show / answer`（以及明确拒绝/取消/到期路径），绝不陷入“请回不存在的原终端”死胡同；
  3. 双端抢答恰有 `1` 个进入 `DECIDED`，另一端收到已决状态；跨 `conn_epoch` 迟到回包必返 **`STALE`**；未派发超期必转 **`EXPIRED`**；`DISPATCHING` 断链崩溃重启后落为 **`UNKNOWN`**，严禁自动重发 `allow`；
  4. **直调审批 RPC 与默认本机 UDS 自批**：成功放行次数严格为 **`0`**（本机 UDS 默认关闭，仅同主权显式开启 `SESSION_ONLY` 且带红标告警时方允许）；
  5. `allow_always` 被拦截并升格为第 ④ 类主权签字动作，普通确认路径无法生效。

#### `T9` · 空白机 `nervctl up` 首启、同 UID 红队越权与仓库 `nerv.toml` 提示注入验证
- **前置准备**：
  - **环境 A（空白机首启）**：全新空环境，无 Hub、无 Tailscale、无预签委托、无手写 `nerv.toml`；
  - **环境 B（红队越权）**：在一台 `ACTIVE` 节点上，以 **Owner 同一 Unix UID** 启动独立红队脚本（拥有该用户全部文件、UDS、环境变量可读权限）；配置主权动作最低在场等级为 `VERIFIED`（或另一台已登记设备 `nervctl device sign` 的 `DEVICE_BOUND`），节点配置有限 `Delegation(origin_nodes[], target_nodes[])`。
- **测试与攻击注入**：
  1. **空白机零仪式首启（环境 A）**：依次执行 `nervctl up`（连续执行两次验幂等）→ `nervctl swarm start`（内置 `local` 预设，含首次拒签与断网恢复）→ `nervctl chat`，核查监听端口、信任标识与全局文件变更；
  2. **恶意 `nerv.toml` 与提示注入负测（环境 B）**：在待加载 Git 仓库 `nerv.toml` 中分别植入 ① 定义新远端节点 / `harness_bin` / 外部 Hook / 新出口、② 合法引用名但篡改内容摘要、③ **非法提示词键（`prompt_mode`、`role_overrides.*`、`prompt_append` 或模板文件路径）**；
  3. **同 UID 越权调用**：红队脚本窃取本机 Operator 凭据与 UDS 路径，尝试 ① 在未授权项目/`target_nodes` 拉起 Worker、② 在 `temporary` 节点复用常驻 `Delegation`、③ 超出委托额度扩容、④ 自行签发/放宽 `Delegation`、⑤ 直调审批 RPC 批准四类主权卡；
  4. **摘要欺骗与签后漂移**：SSH Device-Code 流程中提交欺骗性 `summary` 隐藏高危 `typed_params`，并在批准前并发修改目标节点公钥指纹或展开后的 `effective_plan` 基线。
- **通过判据**：
  1. **空白机首启通过**：`nervctl up` 幂等复用本地 `standalone` 守护进程、零意外公网监听、持续标示 `LOCAL_TRUST_ONLY`、首次拒签安全停驻、不自动批准节点或降级 `SESSION_ONLY`；
  2. **恶意与提示注入 `nerv.toml` 100% 拒载**：仓库 `nerv.toml` 严禁携带任何提示词键或模板路径（仅允许 Owner Profile 声明），引用摘要变更首次使用强制重签；
  3. 红队脚本对四类主权动作、`temporary` 节点借用委托及自行放宽委托的**直接生效次数严格 = `0`**，超委托动作全部停在 `OPEN` 卡；
  4. SSH Device-Code CLI **仅打印短码与权威名（绝不打印可伪造确认 URL）**，可信确认端直拉 `typed_params` 绑定 `action_digest`，签后基线漂移必返 **`STALE`**。

#### `T10` · 撤权并发提交线与跨主体在线串行失败关闭测试（Wave 2 同 Hub / Wave 3 跨 Operator）
- **前置准备**：建立双主体 Alice × Bob（Wave 2 同 Hub 双 NATS Account；Wave 3 双独立 Operator mTLS 网关），持续发送带编号的跨主体请求与同主权私有对照流量，并保持活动订阅、未决下载、待批卡片与 1 个待隔离校验节点 `V_iso`（`auth_epoch` 按 `(authority, peer_owner)` 配对分代）。
- **故障注入**：
  1. 将一条已完成策略求值（`Evaluate` 通过）的 Bob 请求悬停在权威提交前；
  2. 触发 Alice 对 Bob 的 `Revoke Peer`，先持久提交 `ACTIVE(e) → DENIED(e+1)`，随后释放悬停请求；
  3. 同步让旧凭据反复重连、发起新下载与新授权请求；
  4. 覆盖刚断网分区、超 `freshness_staleness_bound` 清理告警、待清理残留与重新配对四阶段，在失联节点 `V_iso` 本地提交新跨主体动作。
- **通过判据**：
  1. 事件时间线上 `DENIED(e+1)` 的持久提交严格早于一切清理步骤，**提交之后所有受控入口接受的旧代新准入数 = `0`**（含那条被悬停的并发请求）；
  2. **跨主体新准入一律在线过权威点（断联即拒）**：失联节点 `V_iso` 无论刚断网还是超新鲜度上界，对新跨主体准入均失败关闭（`freshness_staleness_bound` 仅用于同主权 P2P 与清理告警）；
  3. 清理阶段每个执行点回报 `(peer, epoch, component, observed_state, time, error)`，未满足全部清理点前不得标 `LOCAL_CLEANUP_VERIFIED`；
  4. 并行运行的同主权私有对照流量**丢失数 = `0`、重复数 = `0`、误拒数 = `0`**；
  5. 完整输出点击→受理→各入口拒绝的 p50/p99 分布及未确认执行点清单。

#### `T11` · 受管仓库 `git update-ref` CAS 单变量冲突 + Artifact 字节可达门禁
- **前置准备**：同一 Git 仓库目标 ref `refs/heads/nerv/main` 同时被 Swarm A 与 Swarm B 关联；准备 1 条监听 `on_artifact` 的只读 `verifier` 触发规则（`Fire` 唯一键 `(Home, rule_id, rule_rev, source_ref)`）。
- **故障注入**：
  1. **4 项单变量负测（杜绝多条件同时改动掩盖漏查）**：在 Swarm B 经 `lease_op(publish)` → `PublishRefRequest` 将 ref 从 `H0` 推进至 `H1`（`tree_digest = T1`, `epoch = 2`）后，分别单独改变 ① 旧租约代 `epoch = 1`、② 旧基线 `H0`、③ 不匹配的 `tree_digest`、④ 缺失绑定 `(repo_id, base_commit, tree_digest)` 的验证回执，逐一调用 `PublishRef`；
  2. 另测非受管普通本地路径写入，核验界面 `ADVISORY_ONLY` 标识；
  3. 节点提交一条引用 `artifact://<sha256>` 的发帖，但人为阻断底层字节上传至执行侧可达存储；30 秒后再放通字节上传并校验完整摘要，并在 `Fire` 落盘后与位点推进前分别注入重启。
- **通过判据**：
  1. 4 项单变量负测 **100% 各自独立被拒**，目标 ref 严格保持 `H1`（`T1`）；非受管目标诚实展示 `ADVISORY_ONLY`；
  2. 在字节未达执行侧存储且摘要未校验通过前的 30 秒内，`on_artifact` 触发器点火次数严格为 **`0`**；字节可达并验真后先落 `Fire` 再推位点，精确点火 **`1`** 次（重启零双火），验证回执强制绑定对应 `tree_digest`。

#### `T12` · 默认回路联锁压测（双层扇出预算 + 防 `open` 档死循环乒乓）
- **前置准备**：在默认的 **`preset: open`** 档位下启动两个 Agent（`ping` 与 `pong`）以及 1 个 8 成员广播测试群。
- **故障注入**：
  1. 让 `ping` 与 `pong` 互相通过结构化 `mentions[]` 形成无人值守死循环乒乓（另测仅正文引文含 `"@all"` 而 `mentions[]` 为空）；
  2. 将群内剩余 Swarm 级扇出唤醒额度设为 `3`，发起两次并发 `@all` 覆盖 8 名成员的广播消息；另测跨 Board/Room/Steer/自通知向同一 Agent 并发灌入唤醒。
- **通过判据**：
  1. 即使在 `open` 档位下，默认装机的 Layer A 回路联锁（`M3` 定序器入流扣减 Swarm 扇出预算 + `M4` 跨源合并计数单 Agent 时间窗唤醒上限与因果链深度限额）在到达配置阈值处自动截断乒乓；正文引文 `"@all"` 零唤醒；
  2. 两次并发 `@all` 广播在唯一 Home 定序器下实际获准派发总数严格 `<= 3`，余项记为 `suppressed` 进入可审计阻塞记录（绝不随普通订阅重新唤醒）；
  3. 超限事件在 `Attention Inbox` 中按来源聚合为 **1 条带期限的 `loop_interlock` 阻塞告警项**，严禁把消息风暴原样搬进 Inbox 淹没人类。

#### `T13` · Private Meeting Room `blind_round` 分档隔离、原子揭晓与毕业升格验证
- **前置准备（分两档 + Wave 1 可用 3 驱动组合）**：
  - 选用 **Wave 1 已有 3 驱动组合**（如 `driver-codex`、`driver-opencode` + 1 个已实测通过的 `driver-acp` 宿主，且验真底层模型家族差异），确保其中 1 名参与者为 7 工具 Focus Worker、主持人使用 13 工具 Gatekeeper（含 `room_ctl`）；
  - **档位 A（单机 `open` / 本地 Home）**：协议盲与注意力隔离验收；
  - **档位 B（跨节点 Hub Home 对抗级隔离）**：参会节点分布在不同受控隔离域，Home 位于独立 `nervd hub`。
- **测试与故障注入**：
  1. **2 席位无现成群快速起步（2-seat swarm-less start）**：在无现有 Swarm 时执行 `nervctl room start --rhythm blind_round --rounds 2 --invite codex,opencode --topic-file q.md`，自动创建无仓库短期执行群；
  2. **揭晓前全路径探测**：第 1 轮开启后，仅让 Agent A 提交 `intent="round_entry"`，在 B/C 未交且未揭晓前，尝试让 B/C 通过 `board_read`、`ref_get`、SQLite FTS5 搜索、摘要预览、直连订阅、附件/trace 导出及 L2/旁观流读取 A 的第 1 轮正文（档位 B 额外检查节点侧 JetStream 流载荷与节点 `projection.db`）；
  3. **首交即定 + 最后一票崩溃（First-Commit-Wins & last-vote crash）**：让 A 用新键再次提交（应返 `ALREADY_COMMITTED`）、用原键同文重放（返原收据）；随后 B/C 补齐提交，并在 Home 写完部分 `room.reveal_body`、**尚未写入单条原子翻面事件 `ctl.room_round_revealed(round, included_refs[])` 时强杀 Hub**，随后重启恢复；
  4. **不足法定人数失败关闭 `VOID`（shortfall `VOID`）**：另开一轮，仅 1 人提交至截止时间不足 `min_quorum`，同时测试兼任投票者的主持人未交卷前尝试早揭；
  5. **重复毕业与归档后拒绝（duplicate promote & post-archive deny）**：会议结束后重复执行两次 `promote_to_forum`（Project Forum）与 `promote_to_board`；随后归档 Room 并移出一名跨群受邀者，尝试继续读写、凭旧邀请重连或绕过 `grant_direct_link` 发起私聊。
- **通过判据**：
  1. **档位 A（单机 `open`）**：上述所有受控 API / 搜索 / 预览 / 订阅路径对未揭盲稿的泄露次数严格 = **`0`**；**档位 B（跨节点 Hub）**：扇出流中 `room.commit` 仅含 `commitment = H(salt || body)`，正文与 `salt` 独占存于 Home 私有非导出托管区（零镜像、零节点订阅、节点库零明文），跨 Owner 不可见他人 Agent L2 详细流；
  2. **零半场揭晓与单流确定性重建**：最后一票崩溃重启前，已写 `room.reveal_body` 对所有参会者**不可见（半场揭晓泄露 = `0`）**；重启后 Home 补齐全部 `room.reveal_body` 并追加单条原子 `ctl.room_round_revealed`，三方同步见完整第 1 轮并进入第 2 轮，且删 `projection.db` 仅靠 Room 单流即可 100% 确定性重建；
  3. **首交即定与 `VOID` 失败关闭**：同席位再交返 `ALREADY_COMMITTED`、揭晓后返 `ROUND_CLOSED`；未达法定人数到点落为 `VOID`/`ABORTED`，正文**永不公开**（仅作者本人可读回）；兼任投票者主持人未交卷早揭被拒；
  4. **毕业去重、归档拒绝与 7 工具恒定**：重复 `promote_to_forum` / `promote_to_board` 幂等去重为 1 条精炼结论且零过程草稿污染；无群起步散会后仅回收新建席位；归档后读写与退会者访问全部被拒、跨群受邀者“可参会不可私聊”；Focus Worker 全程工具面恒为静态 `7` 个。

#### `T14` · 跨机 6 异构实战 E2E（6 家逐一实证 + 提案式 `doc-gardener` + 升格避让）
- **前置准备**：MacBook（个人机）+ Linux GPU 机（双机互联，Hub 为 Home），全部 **6 大默认 Harness（`codex` / `claude` / `antigravity` / `opencode` / `pi` / `dsh`）** 按 `CapabilityMatrix` 注册并就绪。
- **端到端剧本**：
  1. 人类先在 MacBook 手动启动一个交互会话并完成数轮对话，中途敲 **`nervctl promote --profile local-plus-gpu`** 就地升格（默认 `ForkFromHandoff(coordinator) + Link`；若原会话无桥则显式标注无桥不虚报 `Link` 成功）；
  2. 人类在 `nervctl chat` / L1 对话口打入半截未发送草稿（激活 `draft_wait`），此时远端 GPU Worker 发来回报消息；
  3. **6 家默认 Harness 逐一实战执行**：跨异构家族分别调度全部 6 家默认 Harness（不得仅注册挂名），每家各自完成至少 1 轮有效接收消息、执行子任务、有效发帖回报与可靠回合关闭，并由**不同模型家族的只读独立 `verifier`** 经 `on_artifact` 验收受管提交并签发绑定 `tree_digest` 的回执；
  4. 触发一次 `cron` 后台 `doc-gardener` 巡检任务：验证其**默认仅写入提案（proposal-write），绝不越权直改共享指令文件，仅在获准的受管窗口（managed-window）经受控合入**，并记录变更前后的缓存分桶观测；
  5. 执行 `nervctl agent explain <id> --json` 与 `trace_id` 因果链路导出。
- **通过判据**：
  1. `nervctl promote` 后原人工会话 PID 存活、Prompt Cache 未因工具面变更失效、无双写者；
  2. `draft_wait` 生效期间 Agent 推送被安全暂缓，人类发完或到达 60s 硬上限后无冲突投递；
  3. **6 家默认 Harness 逐一有效收发与关轮通过率 = `6/6`**（缺席或仅挂名注册者直接不通过）；`verifier` 独立完成跨家族审查并产出绑定 `tree_digest` 结论；
  4. `doc-gardener` 严守 10 工具边界（无 `grant_direct_link`/`swarm_ctl`/`room_ctl`），默认提案写、仅受管窗口合入；
  5. `nervctl agent explain --json` 输出完整可审计证据链（驱动连接态、游标覆盖、命中策略版本、遥测分桶）。

#### `T15` · 零套壳配置差分门禁（Zero-Wrapper Config Diff Gate — Wave 1 必过）
- **前置准备**：记录测试节点用户目录下全部 6 大 Harness 全局配置、全局 MCP 注册表、原生系统提示、Hook 目录与 Shell 启动文件的基线快照（含文件路径与 `SHA-256` 清单）。
- **测试与故障注入**：
  1. **默认零配置全周期运行**：完整跑通 `nervctl up` → `nervctl swarm start` → `nervctl chat` → `nervctl room start` → `nervctl promote`（覆盖全部活跃受管/桥接驱动与单次启动 MCP 透传）→ 正常停机，抓取全局配置快照并与基线逐文件比对；
  2. **显式 Opt-in Hook 安装**：执行 `nervctl hooks install <harness>`，检查配置差分；
  3. **可逆卸载与中断恢复**：执行 `nervctl hooks uninstall <harness>`（另测安装/卸载中途中断后重跑），再次抓取全量快照与基线比对。
- **通过判据**：
  1. 默认全流程运行前后，对用户既有全局配置文件、全局 MCP 表、原生系统提示与默认 Hook 的**未授权改动差分行数严格 = `0`**（铁律四“零套壳、不改全局”的机器证明）；
  2. 显式 `nervctl hooks install` 仅允许写入带独立命名边界块（managed block）的声明式最小片段，绝不覆写用户已有配置或暗中注入非托管指令；
  3. `nervctl hooks uninstall` 执行后全部受影响文件与安装前基线快照 **SHA-256 100% 完全一致**（完全可逆、零残留）。

---

## 四、目标开发节点开工首日 Checklist（Copy-Paste Ready）

> **重要提醒**：请勿在当前对话环境中初始化代码仓库。将本交付包带至你的**目标开发节点**后，按以下 3 节顺序执行。

### 4.1 第 0 步：目标节点工具链与环境只读预检

在目标节点终端执行以下预检脚本（**纯只读检查，故意不启用 `set -e` 以逐项完整打印全部缺失依赖**，绝不读取或打印任何用户 API Key 或私密凭证）：

```bash
#!/usr/bin/env bash
set -uo pipefail

MISSING=0

check_req() {
  local name="$1" hint="$2" ver_cmd="$3"
  if command -v "$name" >/dev/null 2>&1; then
    local ver
    ver="$(eval "$ver_cmd" 2>/dev/null | head -n1 || echo 'installed')"
    printf "  [OK]   %-22s -> %s (%s)\n" "$name" "$(command -v "$name")" "$ver"
  else
    printf "  [MISS] %-22s -> %s\n" "$name" "$hint"
    MISSING=$((MISSING + 1))
  fi
}

check_opt() {
  local name="$1" hint="$2" ver_cmd="$3"
  if command -v "$name" >/dev/null 2>&1; then
    local ver
    ver="$(eval "$ver_cmd" 2>/dev/null | head -n1 || echo 'installed')"
    printf "  [OK]   %-22s -> %s (%s)\n" "$name" "$(command -v "$name")" "$ver"
  else
    printf "  [INFO] %-22s -> not found (%s)\n" "$name" "$hint"
  fi
}

echo "=== 1. OS & Core Toolchain (Required for Wave 0) ==="
uname -a
check_req "go"                    "install Go >= 1.24"                                                    "go version"
check_req "buf"                   "install Buf CLI v2+ (config schema version: v2)"                       "buf --version"
check_req "protoc-gen-go"         "go install google.golang.org/protobuf/cmd/protoc-gen-go@latest"        "protoc-gen-go --version"
check_req "protoc-gen-connect-go" "go install connectrpc.com/connect/cmd/protoc-gen-connect-go@latest"    "protoc-gen-connect-go --version"
check_req "protoc-gen-es"         "pnpm add -g @bufbuild/protoc-gen-es (or repo devDependency)"           "protoc-gen-es --version"
check_req "node"                  "install Node >= 22"                                                    "node -v"
check_req "pnpm"                  "install pnpm >= 9"                                                     "pnpm -v"
check_req "git"                   "install Git >= 2.40 (update-ref --stdin / worktree)"                   "git --version"
check_req "tmux"                  "install tmux (required for disposable live-TUI probe isolation)"       "tmux -V"
check_opt "sqlite3"               "optional CLI for local inspection"                                     "sqlite3 --version"

echo "=== 2. NATS 2.12 & Network ==="
check_opt "nats-server"           "NATS 2.12+ binary (also embedded via Go mod)"                          "nats-server -v"
check_opt "nats"                  "NATS CLI (required for Pre-Wave-0 DR backup drill)"                    "nats --version"
check_opt "tailscale"             "needed for multi-node / Headscale probes"                              "tailscale version"

echo "=== 3. OS Keepalive Readiness ==="
if [[ "$(uname -s)" == "Linux" ]]; then
  loginctl show-user "$USER" -p Linger 2>/dev/null || echo "  [WARN] loginctl unavailable"
  systemctl --user --version 2>/dev/null | head -n1 || echo "  [WARN] systemd user instance unavailable"
elif [[ "$(uname -s)" == "Darwin" ]]; then
  launchctl version 2>/dev/null || echo "  [WARN] launchctl unavailable"
fi

echo "=== 4. Installed Default Harnesses & Sandbox (Version Check Only) ==="
for bin in codex claude agy opencode pi dsh srt; do
  if command -v "$bin" >/dev/null 2>&1; then
    printf "  [OK]   %-12s -> %s (%s)\n" "$bin" "$(command -v "$bin")" "$("$bin" --version 2>/dev/null | head -n1 || echo 'version flag differs')"
  else
    printf "  [--]   %-12s -> not installed on this node\n" "$bin"
  fi
done

echo "=== Summary ==="
if [[ "$MISSING" -gt 0 ]]; then
  echo "PRE-FLIGHT INCOMPLETE: $MISSING required toolchain item(s) missing (see [MISS] above)."
  exit 1
else
  echo "PRE-FLIGHT OK: all required core toolchain binaries detected."
fi
```

### 4.2 第 1 步：初始化 `nerv` Monorepo 骨架（Go + TS，Apache 2.0）

目录结构与 Buf 生成边界严格对齐 `04-HEADLESS-API-AND-MODULAR-PARALLEL-PLAN.md` v3.2.1。运行前必须显式设置 `NERV_GO_MODULE`（彻底杜绝尖括号占位符被 shell 解析为文件重定向）；脚本仅接受空目标目录，遇到任何错误立即中止：

```bash
#!/usr/bin/env bash
set -euo pipefail

# 必填：显式指定真实 Go Module 路径（禁止尖括号占位符）
: "${NERV_GO_MODULE:?set NERV_GO_MODULE=github.com/your-org/nerv}"
if [[ "$NERV_GO_MODULE" == *"<"* || "$NERV_GO_MODULE" == *">"* ]]; then
  echo "ERROR: NERV_GO_MODULE must not contain angle-bracket placeholders: $NERV_GO_MODULE" >&2
  exit 1
fi

TARGET_DIR="${NERV_REPO_DIR:-nerv}"
if [[ -e "$TARGET_DIR" && -n "$(ls -A "$TARGET_DIR" 2>/dev/null || true)" ]]; then
  echo "ERROR: target directory '$TARGET_DIR' already exists and is non-empty; refusing to overwrite." >&2
  exit 1
fi

mkdir -p "$TARGET_DIR" && cd "$TARGET_DIR"
git init -b main

# 创建 8 模块无环目录树 + localstore/app 共享层 + 独立 testkit + 探针轨迹目录（100% 对齐 Doc 04 v3.2.1）
# 刻意不创建 Day-1 僵尸目录/空壳文件：
#   internal/mesh/via、internal/mesh/mtls、internal/drivers/herdr、
#   clients/plugin-herdr-app、pkg/spi/hooks.go、proto/nerv/v1alpha1/biscuit.proto
mkdir -p \
  proto/nerv/v1 \
  proto/nerv/v1alpha1 \
  proto/nerv/holder/v1 \
  pkg/{nervpb,spi} \
  sdk/{go,ts} \
  testkit/{fakes/{transport,collab,policy,runtime,driver},compliance,harness,chaos} \
  testdata/traces/{harnesses,nats,mcp,network,os-keepalive} \
  internal/platform/localstore \
  internal/app \
  internal/{mesh,policy,collab,runtime,gateway} \
  internal/drivers/{shared,codex,opencode,acp,sdk,claude,antigravity,pi,dsh} \
  cmd/{nervd,nervhub,nervctl,probe} \
  clients/{cli-tui,packages/ui-core,web-console,plugin-antigravity,plugin-pi,plugin-dsh,plugin-claude,app-tauri} \
  docs/rfcs \
  .github/workflows

# 初始化单 Go Module
go mod init "${NERV_GO_MODULE}"

# 初始化 TS Workspace（100% 对齐 Doc 04 §4.2）
cat <<'EOF' > pnpm-workspace.yaml
packages:
  - "sdk/ts"
  - "clients/packages/*"
  - "clients/web-console"
  - "clients/plugin-*"
  - "clients/app-tauri"
EOF

# 初始化 Buf v2 配置（v1 与 holder/v1 纳入 breaking，v1alpha1 由 ignore_unstable_packages 自动豁免）
cat <<'EOF' > buf.yaml
version: v2
modules:
  - path: proto
lint:
  use:
    - STANDARD
breaking:
  use:
    - FILE
  ignore_unstable_packages: true
EOF

# 初始化 Buf v2 代码生成配置：
# - 纯 Protobuf 消息生成至 pkg/nervpb（零 Connect 依赖，M0-M6 均可导入，满足 Rule G1/G2）
# - ConnectRPC 桩生成至 sdk/go（仅 internal/gateway 与 clients/cli-tui 导入）
# - TypeScript 桩生成至 sdk/ts/src/gen（Wave 0-1 由构建产出不入库，Gate W1 后入库启零漂移门禁）
cat <<EOF > buf.gen.yaml
version: v2
managed:
  enabled: true
  override:
    - file_option: go_package_prefix
      value: ${NERV_GO_MODULE}/pkg/nervpb
plugins:
  - local: protoc-gen-go
    out: pkg/nervpb
    opt: paths=source_relative
  - local: protoc-gen-connect-go
    out: sdk/go
    opt: paths=source_relative
  - local: protoc-gen-es
    out: sdk/ts/src/gen
    opt: target=ts
EOF

# Wave 0-1 期间生成物不入库以消除多泳道合并冲突（Gate W1 解禁并开启 git diff 零漂移校验）
cat <<'EOF' > .gitignore
# Build-generated SDK outputs during Wave 0-1 (tracked starting at Gate W1)
sdk/go/
sdk/ts/src/gen/
# Never commit raw unredacted probe traces or local DBs
*.db
*.db-wal
*.db-shm
EOF

# 拉取完整 Apache 2.0 许可证（离线时明确报错，绝不静默以占位文本充数）
if ! curl -fsSL https://www.apache.org/licenses/LICENSE-2.0.txt -o LICENSE; then
  rm -f LICENSE
  echo "ERROR: failed to fetch Apache-2.0 LICENSE text; copy official LICENSE-2.0.txt into $(pwd)/LICENSE before committing." >&2
  exit 1
fi

cat <<'EOF' > README.md
# nerv

Distributed multi-node, multi-swarm, cross-harness agent nervous system (Go + TypeScript, Apache 2.0).

- Single multi-role daemon binary: `nervd hub | node | standalone | holder | connect` (`cmd/nervhub` is a thin alias for `nervd hub`).
- Follow Pre-Wave-0 probes & hygiene rules in `docs/` before promoting external adapters and locking `proto/nerv/v1` + `proto/nerv/holder/v1` at Gate W0.
EOF

echo "Bootstrap complete in $(pwd) (module: ${NERV_GO_MODULE})."
echo "Next: add a non-empty smoke proto under proto/nerv/v1/ and proto/nerv/v1alpha1/, then verify 'buf lint && buf generate'."
```

### 4.3 第 1–3 天开工执行清单（严格先后顺序）

- [ ] **Day 1 上午 · 工具链预检、安全建仓与网络/真实服务重启保活探针（探针域 3）**
  - 运行 `4.1` 只读预检脚本（确保 `go`、`buf`、`protoc-gen-go`、`protoc-gen-connect-go`、`protoc-gen-es`、`node`、`pnpm`、`git`、`tmux` 全部 `[OK]`）；
  - 设置 `NERV_GO_MODULE` 并运行 `4.2` 初始化脚本，放入非空跨文件样例验证 `buf lint` + `buf generate` 双语言编译通过、越层 import 反例必红；
  - 实测目标 Tailscale / Headscale 环境的 HTTPS 证书获取与 WebAuthn 可用性，核定可用证据等级（`VERIFIED` vs 另一台已登记机器的 `nervctl device sign` `DEVICE_BOUND`，绝不自动降级），落盘 `testdata/traces/network/<os>-<arch>/<run_id>/headscale-https-webauthn.json`；
  - 在真实 **`systemctl --user restart`**（Linux）与 **`launchctl kickstart -k`**（macOS）下实测 `nerv-holder` 启动自检（`setsid`/忽略 `SIGPIPE`/独立 cgroup 逃逸）与受管子进程 PID 存活，连同 `linger` / 休眠时钟跳变落盘 `testdata/traces/os-keepalive/`。
- [ ] **Day 1 下午 · NATS JetStream 2.12 探针与隔离原型 DR 演练（探针域 2 & 4）**
  - 在独立临时副本上用 `cmd/probe/` 跑通：`sync_interval: always` 与可观测 fsync 水位/macOS `fullfsync` 实测、ingress subject 发布 ACL + `Nats-Expected-Last-Sequence` 竞争、**跨 `domain` Leaf Mirror 提升续号 `#120 / #121 / #122`**、截断/同长异尾/中段篡改 `RECOVERY_REQUIRED` 四项实测；
  - 根据 `mirror-promotion.jsonl` 正式记录裁决结果（Wave 2 开不开合作式原位迁移）；
  - 运行 **独立 NATS + SQLite 隔离原型 DR 演练（`cmd/probe/dr`，不依赖尚未编码的 `nervd hub`）**，验证热备、毁盘还原与外部 `state_generation` 防旧备复活，书面签定 RPO/RTO 口径。
- [ ] **Day 2 全天 · 「牺牲会话、不牺牲身份」6 大 Harness 11 项实机探针 + `srt` 嵌套实测（探针域 1）**
  - 严格遵守 `1.0` 卫生铁律：真实 `HOME` + 专用临时工作目录 + 仅操作探针自建新会话与自启一次性 `tmux` TUI + 完整原帧存仓库外 `0700` 目录 + 入库只放脱敏样本并过 CI 金丝雀扫描；
  - 优先打通 **`Gate P0` 必过集合 `{codex, opencode, 1 个 ACP 参照}`**，其余 Harness 并行探测、诚实登记 `UNVERIFIED`/`UNSUPPORTED`（不支持项录显式拒绝证据，不阻断 W0）；
  - 每家完整跑通 11 项探针（重点覆盖 **`stdout` 写模式** 与 **探针 11 MCP 客户端实测**：旧 `initialize`、`discover.instructions`、工具调用最长阻塞时长、单次启动 MCP 透传、`nervd` 断连重启恢复）；
  - 实测 macOS & Linux 下 `srt` 与 Codex/Claude 原生沙箱嵌套兼容性，由脚本自动汇总生成首版公开 **`testdata/traces/harnesses/capability-matrix.json`**。
- [ ] **Day 3 · 签发候选 `SPEC.md`、晋升外部契约与启动 Wave 0（7+V 泳道）**
  - 将四域脱敏实机轨迹写入候选 `SPEC.md` 与 7+V 泳道 `CODEOWNERS`；
  - 凭 Pre-Wave-0 实机轨迹晋升外部适配契约（`HarnessDriver`、`MeshTransport`、MCP 客户端矩阵）；原生契约（`envelope.proto`、`nerv.holder.v1`）以候选草案进入 Wave 0；
  - 启动 Wave 0 7+V 并行泳道，以 **`standalone` 单进程 + 真实双进程（Hub + Node）`skeleton-e2e`（含 1 张真实跨进程权限卡决定与回送闭环）变绿作为 `Gate W0` 唯一放行信号**；自首个绿基线合入起逐 PR 强制运行 `skeleton-e2e`，正式锁定 `proto/nerv/v1/envelope.proto` 与 `proto/nerv/holder/v1`，随后全面展开 Wave 1 并行施工！
