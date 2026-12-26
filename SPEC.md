# `nerv` 系统规范与不变量真相源（`SPEC.md`）

> **状态**：Milestone 1（`16e5d13`）已正式通过 19 轮跨模型 `codex gpt-6.3-astra xhigh` 独立终审 **`APPROVE`**——Pre-Wave-0（Gate P0）、Wave 0（Gate W0）与 Wave 1（Gate W1，含 22/22 混沌套件与实机跨机 T14+T15）全部收口锁定；`proto/nerv/v1/` 与 `proto/nerv/holder/v1/` 已基于 `16e5d13` 启用 `buf breaking` 不可破坏基线，`sdk/go/` 与 `sdk/ts/src/gen/` 已在 Gate W1 解禁入库并启用零漂移校验；现进入 Wave 2 & Wave 3 最终收口。  
> **项目与许可**：`nerv`（单二进制多角色 `nervd hub|node|standalone|holder|connect`，保留 `nervhub` 别名；统一 CLI `nervctl`） ｜ **Apache 2.0**  
> **Go Module**：`github.com/nerv-project/nerv`

---

## 1. 核心架构定位与三界物理切分

`nerv` 是面向异构编码 Agent 的 **零行为套壳、Headless-First 多节点协作神经网络**，永久锁定 4 个一等实体（逻辑轴 `Project → Swarm → Agent` × 物理轴 `Owner → Node` + 一等运行时元数据 `WorkspaceBinding`），并通过清晰分离 **模块边界 / 存储边界 / 进程边界** 消灭隐式耦合：

1. **模块编译边界（Rule G1–G6，由 `internal/archtest` 正面许可矩阵与依赖闭包静态强制守护）**：
   - `M0`（`proto/nerv/{v1,v1alpha1,holder/v1}`、`pkg/nervpb/**`、`pkg/spi/**`）：全仓唯一数据模型与 SPI 真相源。`pkg/nervpb/**` 仅生成纯 Protobuf 消息（零 `connectrpc` 依赖）；ConnectRPC 桩隔离生成至 `sdk/go/**`（仅 `M6` 与 `clients/cli-tui` 导入）；TypeScript 桩生成至 `sdk/ts/src/gen/**`（Gate W1 已正式入库并启用 `buf lint && buf breaking --against '.git#ref=16e5d13' && buf generate` 零漂移校验）。
   - `M1`–`M6`（`internal/{mesh,policy,collab,runtime,drivers,gateway}`）之间 **零仓内横向导入**；`M5` 子驱动间零互导、`drivers/shared` 禁反导子驱动；`M1`/`M5` 严禁 `bufio.Scanner`。
   - `M7`（`clients/*` 与 `cmd/nervctl`）零 `internal/**` 导入，100% 消费 Headless ConnectRPC 契约；`cmd/nervd`/`cmd/nervhub` 仅可导入 `internal/app`。
   - `testkit/**` 与 `cmd/probe/**` 严禁进入任何生产发行二进制传递依赖闭包；未归类 Go 生产包在 `internal/archtest` 中硬报错。
2. **存储边界**：
   - **`M2: auth-policy` 零存储**：全部策略评估与控制账状态机（Card / Proposal / Delegation / Revocation）均为纯内存 `Evaluate` + `Decide(snapshot, intent) → events|reject` + `Apply(snapshot, event) → snapshot`，由 `M3` Home 单写定序器原子写入权威流（原子关联裁决编码进单条权威事件如 `MessagePostedEvent.fanout_decision`，或经 `spi.AtomicBatchAuthorityLog` 全成/全败提交）。
   - **`M6: api-gateway` 零存储**：每客户端 `seen` 态与 Wave 2 `UserPreferenceDoc` 全部经 `spi.KVStore` 无状态读写。
   - **物理双 SQLite**：可 100% 删库重建的只读 **`projection.db`**（WAL + `synchronous=NORMAL` + CJK FTS5 `trigram`）与不可重建节点执行态 **`local-state.db`**（WAL + `synchronous=FULL` + 单调外锚 `state_generation` 防旧备复活，由零业务基础设施 `internal/platform/localstore` 统一承接）。
3. **进程边界（端口三分类 `inproc` / `submit` / `consume`）**：
   - `nervd hub`（`nervhub`）仅挂载 `M1 + M2 + M3 + M6`，**不挂载 `M4`/`M5`**。
   - Hub↔Node 跨进程审批（`card.open` / `card.decided`〔携带完整 `open_card_rev`、`card_rev`、`resource_rev`、`policy_rev`、`pairing_epoch` 与 10 元组 `RequestKey`〕/ `card.result`）、放置、`Emergency STOP` 与触发器 `Fire` 全部通过 `spi.ControlBus` 认证控制事件跨进程流转，节点侧 `DISPATCHING` 与 `stop_epoch` 落盘本机 `local-state.db`。

---

## 2. M0 协议契约、规范哈希与路径段 URI

### 2.1 四级故障证据域、稳定 `OpKey` 与统一 `OpResult`
- 系统严格隔离 `COMMITTED`（L1）→ `PROJECTED`（L2）→ `DELIVERED`（L3）→ `EFFECT_CONFIRMED`（L4），严禁上游域替下游域宣布成功（特别约定：`nerv-holder` 上行写日志 `UPSTREAM_WRITE_STATE_WRITTEN` 仅证明完整帧已写本地 `stdin` 并落盘 `WRITTEN@up_offset`，绝不直接等同 L4 `EFFECT_CONFIRMED`；同键异帧必须返 `ERROR_CODE_IDEMPOTENCY_CONFLICT`）。
- 全系统副作用统一使用 4 元组 **`OpKey = (issuer, subject_id, target_scope, op_id)`** 与唯一三态 **`*nervv1.OpResult`**（`ACCEPTED(Receipt) | REJECTED(ErrorCode) | UNKNOWN(OpKey)`）：
  - **`target_scope` 稳定铁律**：流操作强制使用不含易变 `home_epoch` 的稳定键 `<authority_id>/<scope_kind>/<scope_id>`（由 `spi.StableStreamTargetScope` / `spi.StableScopeFromURI` 构造），资源操作使用带类型与权威前缀的稳定键；`spi.ValidateOpKey` 硬拒绝含 `://`、`#`、`?`、`..` 的易变 URI。
  - 完整 `OpKey` 直接持久化于 `CanonicalEnvelope.op_key`（字段 `28`），重启重放绝不依赖纯展示 `meta`。
- **前向安全防降级（`required_features[]`）**：所有北向写请求均支持显式 `required_features` 字段并与传输头经 `spi.WithRequiredFeatures` / `spi.MergeRequiredFeatures` 合并透传至 `CanonicalEnvelope.required_features` 与 `ComputeIntentDigest`；遇未知必选特性入口与后端双层硬拒收 `ERROR_CODE_UNSUPPORTED_REQUIRED_FEATURE`。

### 2.2 版本化语言无关规范二进制编码规范（Go `pkg/spi/digest.go` ↔ TS `sdk/ts/src/digest.ts`）
因 Protobuf 二进制编码不具跨实现确定性，Go 与 TypeScript 严格共享以下 **v1 大端定长前缀编码规范**（已通过 6 组 Go↔TS 逐字节黄金向量实测校验；注：Doc 01 §2.2 中的公式为逻辑简写，本节为唯一精确字节线规范）：
- **原子类型编码**：
  - `byte(b)`：1 字节原始值；可空对象/optional 前置存在位 `byte(0x00)`（未设）或 `byte(0x01)`（已设，后跟值）；
  - `u32(v)` / `u64(v)` / `i64(v)`：大端无符号 4 字节 / 8 字节 / 二进制补码大端 8 字节；
  - `bytes(b)`：`u32(len(b)) || b`；`str(s)`：`u32(len(utf8(s))) || utf8(s)`；
  - `strs(ss)`：`u32(len(ss)) || str(ss[0]) || ...`；`sorted_strs(ss)`：按 UTF-8 原始字节序升序排列后再按 `strs` 编码；
  - `stream_key(sk)`：`present(1B) || str(authority_id) || u32(scope_kind) || str(scope_id) || u64(home_epoch)`（`FORUM_GLOBAL` 强制 `scope_id == "global"`）；
  - `event_ref(ref)`：`present(1B) || stream_key(ref.stream_key) || u64(ref.seq) || bytes(ref.event_digest)`；
  - `principal(p)`：`present(1B) || str(issuer) || str(subject_id) || u32(kind) || str(owner_id) || str(node_id) || str(instance_id) || u64(run_epoch) || str(delegation_id)`。
- **五大域隔离 SHA-256 摘要定义**：
  1. **`intent_digest`**：`SHA-256("nerv.intent.v1\x00" || str(protocol_version) || sorted_strs(required_features) || stream_key(target_stream) || opt_u64(expected_resource_rev) || event_refs(parents) || event_refs(basis) || principal(principal) || str(authority_id) || u64(auth_epoch) || str(subject_subpath) || str(from) || str(to) || str(channel) || sorted_strs(explicit_mentions) || strs(ref_uris) || str(payload_type) || bytes(payload))`；严格排除 `meta`、`trace_id`/`span_id`、`proof_kind`/`proof_bytes` 及定序输出（`ref`/`resolved_mentions`/`membership_rev`）。
  2. **创世前驱**：`prev_digest(0) = SHA-256("nerv.genesis.v1\x00" || stream_key(sk))`。
  3. **链式 `event_digest`**：`SHA-256(prev_digest(32B) || "nerv.event.v1\x00" || stream_key(ref.stream_key) || u64(ref.seq) || str(protocol_version) || sorted_strs(required_features) || str(op_id) || bytes(intent_digest) || opt_u64(expected_resource_rev) || event_refs(parents) || event_refs(basis) || principal(principal) || str(authority_id) || u64(auth_epoch) || str(subject_subpath) || str(from) || str(to) || str(channel) || sorted_strs(explicit_mentions) || sorted_strs(resolved_mentions) || u64(membership_rev) || strs(ref_uris) || str(payload_type) || bytes(payload))`。
  4. **盲评加盐承诺**：`SHA-256("nerv.blind_commit.v1\x00" || bytes(salt) || bytes(canonical_body_or_artifact_ref))`（强制 `len(salt) >= 16` 且载荷非空）。
  5. **主权动作摘要**：`SHA-256("nerv.action.v1\x00" || str(action_type) || bytes(canonical_typed_params) || u64(resource_rev) || u64(policy_rev) || bytes(nonce) || i64(expires_at_unix_ns))`（严格排除未签名 Operator 附注）。
- **跨边界引用完整性与可信流尾校验**：跨边界因果血缘与回执必须通过 `spi.ValidateEventRef`（校验完整 `StreamKey` + `seq >= 1` + 32 字节 `event_digest`）；流恢复核验必须调用 `spi.VerifyEventChainAtTail` 同时校验目标 `StreamKey` 一致性与可信流尾（阻断截断前缀与分叉覆盖）；Swarm 扇出预算分配强制调用 `spi.AllocateFanoutBudget` 按与 `intent_digest` 一致的 UTF-8 排序去重集合语义分配。

### 2.3 路径段规范 URI（严禁 `#seq`）
- `scope_ref`（不含 `/<seq>`）：`board://<authority>/<swarm>/<epoch>`、`room://<authority>/<room>/<epoch>`、`forum://<authority>/project.<project_id>/<epoch>`、`forum://<authority>/global/<epoch>`。
- `event_ref`（含 `/<seq>`，`<epoch> >= 1`, `<seq> >= 1`）：`<scope_ref>/<seq>`。
- 位置无关制品：`artifact://<64位小写sha256>`（禁止 `<home_node>` 前缀）。
- `ref_get(uri)` 入口强制使用 `spi.ParseRefGetURI`（仅允许完整 `event_ref` 或 `artifact://`，硬拒裸 `scope_ref`、缺权威段短写、`dm://`、`local-private` 与 `#seq`）。

---

## 3. Pre-Wave-0 四域实机探针裁决与定标汇总（100% 实证驱动，零虚报）

### 3.1 探针域 2 & 4：NATS JetStream `v2.12.15` 与隔离原型 Hub DR 容灾实测（PASS）
来源轨迹：`testdata/traces/nats/2.12.15/linux-amd64/20261225T202127Z-linux01/`

1. **`sync_interval: always` 硬默认锁定**：
   - 实证 `nats-server v2.12.15` 仅支持服务器全局 `SyncAlways`（`per_stream_sync_override = false`），且 `StreamState`/`PubAck`/`JSInfo` 均无程序可观测 fsync 水位（`observable_fsync_watermark = false`）。
   - Linux `ext4` 实测 `always` 吞吐与尾延迟：1KB `p50=352µs / p99=1638µs`（2,451 ops/s）；16KB `p50=444µs / p99=3636µs`（1,671 ops/s）。macOS `F_FULLFSYNC` 诚实标为 `UNVERIFIED_ON_THIS_OS`。
   - **裁决**：所有权威 Home 流强制默认 `sync_interval: always` + `DenyDelete=true` + `DenyPurge=true` + `MaxAge=0` + `AllowRollup=false` + `DiscardNew`，严禁无水位证据的批刷。
2. **跨 `domain` Leaf Mirror 提升裁决：`APPROVED`（Wave 2 准予启用，强制三联封写配方）**：
   - 实证 `#1`–`#120` 同步 → `#121 = ctl.home_sealed` → 封写旧 Leaf → Hub 追齐 `#121` 验真链式摘要 → `Mirror=nil` 提升为主流 → 新写入严格续号 **`#122`** 且两段强杀与旧 Leaf 回归冲击均零双写。
   - **三联封写规避 2.12 空 Subjects 回填陷阱**：① 摘除业务前缀；② 置旧 Leaf 流 `Sealed=true`（返 `10109` 永久拒写，实证不阻断 Hub Mirror 追齐 `#121`）；③ Hub LeafNode 发布 ACL 封堵旧 Leaf 向已迁移前缀透传。
3. **单机 Hub 故障分级与 RPO / RTO 签定口径**：
   - **L1（进程崩溃 / OOM / `kill -9`）**：RPO = 已落盘水位（`sync_interval: always`），目标 RTO `< 10s`。
   - **L2（宿主机异常断电）**：尾部截断或链式摘要分叉强制进入 `RECOVERY_REQUIRED` 冻结副作用，零静默复用旧 `#seq`。
   - **L3（整盘损毁）**：RPO = 最近一致性冷备点（5–15 分钟），恢复先关闭准入（`LOCAL_ADMISSION_CLOSED`）并校验单调外锚 `state_generation` 与逐作用域控制态防旧备复活。
   - **隔离原型 DR 实测**：620 条链式事件 + `modernc.org/sqlite` 双库（WAL/`FULL` + CJK FTS5 `trigram` 中文子串 600/600 命中），一致性热备耗时 **6.285 ms**，毁盘还原 + 纯净投影重建实测 RTO = **`99.088 ms`**，`gen=1` 合法旧备份被外锚 `state_generation=2 / stop_epoch=2` 100% 拦截。

### 3.2 探针域 3：多节点拓扑、在场定标与 `nerv-holder` OS 重启保活实测（PASS）
来源轨迹：`testdata/traces/network/linux-amd64/20261225T201500Z-cs8000d/` 与 `testdata/traces/os-keepalive/linux-amd64/20261225T201500Z-cs8000d/`

1. **多节点网络特性（`cs8000d` Hub ↔ `l20x-2` Worker）**：
   - `l20x-2` 容器采用 Tailscale `--tun=userspace-networking`（无内核 TUN，SOCKS5 `127.0.0.1:1055`），入站监听器观测 `RemoteAddr=127.0.0.1`；因此 `M1` 鉴权严禁仅依赖 `RemoteAddr + WhoIs`，必须采用内嵌 `tsnet` 或 Hub 签发 `NodeAdmissionCred` / mTLS（fail-closed 4/4 实测通过）。
2. **在场证据定标**：
   - `tailscale cert` 可签发公信 HTTPS 证书：带平台认证器的用户浏览器访问 `https://<node>.<tailnet>.ts.net` → **`VERIFIED`**；
   - 无头 Linux 或私有 Headscale 无公信证书 → **`DEVICE_BOUND`**（Wave 1 载体 = 另一台已登记机器上的 `nervctl device sign`）；
   - 严禁自动降级 `SESSION_ONLY`（跨 Owner 永久禁止）。
3. **`nerv-holder` 真实 `systemd` 重启逃逸定案**：
   - 实证仅 `setsid` 在 `KillMode=control-group` 下会被 `systemctl --user restart` 杀死；
   - 必须通过 **`systemd-run --user --scope --unit=nerv-holder-<id> --collect` 独立 transient scope + `setsid` + stdio 重定向 + 忽略 `SIGPIPE`/`SIGHUP`** 逃逸 cgroup，实测 `nervd` 重启后 holder 与受管子进程 PID 100% 不变且安全捕获 `EPIPE`。无 `systemd` 容器环境采用 `setsid` + stdio 脱离 + 忽略 `SIGPIPE`/`SIGHUP`。

### 3.3 探针域 1：6 大原生 Harness 能力矩阵、MCP 客户端标定与沙箱嵌套实测（Gate P0 `ALL PASSED`）
来源轨迹：`testdata/traces/harnesses/capability-matrix.json`、`testdata/traces/harnesses/sandbox-nesting-report.json` 及 `testdata/traces/{harnesses,mcp}/`（`run_id=20261225T201518Z-cs8000d`，全部脱敏且零金丝雀）

1. **Gate P0 必过集合裁决：`ALL PASSED`（3/3 全通）**：
   - 必过集：`codex/app-server@0.180.0`、`opencode/serve@1.1.51`、`antigravity/acp@1.6.4`（ACP 参照）；另并行实测通过 `claude/stream-json@2.1.337` 与附带 `opencode/acp@1.1.51`。
   - 未安装项诚实登记 `UNVERIFIED`：`pi/rpc`、`dsh/acp` 与 `srt` 在 `cs8000d` 及 `l20x-2` 均未安装，按铁律零虚报、禁止静默放行。
2. **已装 4 大原生 Harness 实机能力标定表（`linux/amd64`）**：

| Harness (`mode@version`) | `Steer` | `CancelTurn` / 子树清理 | `PermissionCallback` & `ListPending` | 活 TUI `Adopt` | `stdout` 写模式 | 探针 11 MCP 协议代 / 超时 / 断连恢复 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`codex`** (`app-server@0.180.0`) | ✅ `turn/steer`（原生支持） | `turn/interrupt` 后 `unified_exec` 子进程残留，须 `holder` 进程组强杀归 0 | ✅ 区分 `accept`/`acceptForSession`/`acceptWithExecpolicyAmendment`/`decline`/`cancel`；无 `ListPending`（`ws://` 重连重放） | ❌ 否证（持 `thread-writer-locks/*.lock`） | `async_buffered_channel`（阻塞写线程、主循环涨 RSS） | HTTP 直发 `initialize(2025-06-18)`；**stdio 首帧发 `server/discover`（强校 `resultType`，`-32601` 回退 `initialize`）**；阻塞上限 **`>180s`**；单次 `-c` 透传零改配置；停启自动恢复 |
| **`opencode`** (`serve@1.1.51`) | ❌ `UNSUPPORTED`（队列化） | ✅ `POST /session/{id}/abort` 协议层清零 | ✅ SSE + `GET /permission`（`ListPending=true`）区分 `once`/`always`/`reject`；**坑**：重复答复静默 `200`、`always` 穿透兄弟会话、`--port 0` 回退 `4096` | ✅ `Adopt(Shared)` + `ForeignInputDetected` | `serve` stderr `async_buffered_or_nonblocking`；`acp` stdout `blocking_or_backpressured` | 直发 `initialize(2025-11-25)`，忽略 `instructions`，每轮重调 `tools/list`；默认上限 **`60s`**（单次 `timeout` 可提至 `>=180s`）；`OPENCODE_CONFIG_CONTENT` 透传；**断连永不自动重连，须显式 `POST /mcp/{name}/connect`** |
| **`antigravity`** (`acp@1.6.4`) | ❌ `UNSUPPORTED`（`-32601`） | ✅ `session/cancel` 立即清零 | ✅ `allow_once` vs `reject_once`（无 `allow_always`）；无 `ListPending`；断连隐式未批 | ❌ 否证（`-32601`） | `synchronous_blocking_pipe_write`（`FIONREAD=65536B` 阻塞） | 先探 `2026-07-28` `server/discover` 再回退 `initialize(2025-11-25)`；硬上限 **`180s (3m0s)`**；`session/new` `mcpServers` + 隔离 `--gemini-dir` 零污染；停启自动恢复 |
| **`claude`** (`stream-json@2.1.337`) | 🟡 `PARTIAL`（工具完后同回合并入，不抢占工具） | ✅ `control_request(interrupt)` / `SIGINT` 清零 | ✅ `can_use_tool` 经 `updatedPermissions` 区分 `allow_once`/`allow_always(session)`/`deny`；无 `ListPending` | ❌ 否证（私有 `cc-socks` 无控制协议） | `async_buffered`（`O_NONBLOCK`，涨 RSS） | 先探 `server/discover` 再回退 `initialize(2025-11-25)`；默认上限 **`~60s`**；`--mcp-config --strict-mcp-config` 零污染；父会话与子代理共用同一 MCP PID；停启自动恢复 |

3. **跨 Harness 统一工程定标（已落地至 M4/M5）**：
   - **`nerv-holder` 永不停读 stdout**：实证横跨同步阻塞（`agy`、`opencode acp`）与异步缓冲（`codex`、`claude`、`opencode serve`），停读背压必然卡死或打爆宿主内存。
   - **`quiescent` 必须使用后代进程树或 cgroup**：`codex`（`codex-linux-sandbox`）与 `antigravity`（`setsid()`）均在子命令中新建独立 `pgid`，仅查主 `pgid` 均漏报后台存活。
   - **MCP 双栈与默认 `swarm_park` 窗**：4 家均仍发起旧式 `initialize` 握手，M4 必须默认开启新旧双栈；综合默认阻塞超时上限（`claude ~60s` / `opencode 60s` / `agy 180s` / `codex >180s`），统一标定默认有界长轮询窗口 **`<= 45s`**。
   - **沙箱嵌套**：`srt` 4 项矩阵单元诚实标 `UNVERIFIED`（未安装）；补充实测 Linux 6.14 + `bwrap 0.9.0` 嵌套 `codex sandbox` 通过工作区读写与越界/外联阻断且 `silent_downgrade_detected=false`（不替代 `srt` 实机认证）。

---

## 4. 里程碑锁定状态、证据冻结门与 Wave 2/3 收口边界

- **Milestone 1（`16e5d13`，已获 19 轮跨模型终审 `APPROVE`）**：
  - **Gate P0（已通过）**：四域脱敏轨迹与 `capability-matrix.json` 落盘（零金丝雀/密文）、`{codex, opencode, antigravity/acp}` + `claude` 过门；
  - **Gate W0（已通过并锁定）**：`standalone` 单进程与真实双进程（独立 `nervd hub` + `nervd node` + 独立 OS `nervd holder` + 真实受管 SDK Worker + 生产投递泵与事实泵 + 真实 MCP `/mcp/v1/worker`）`skeleton-e2e` 全绿；`proto/nerv/v1/` 与 `proto/nerv/holder/v1/` 已基于 `16e5d13` 启用 `buf breaking` 不可破坏锁定；
  - **Gate W1（已通过并解禁 `sdk/` 入库）**：全仓 37/37 Go 测试包（`-race`）、22/22 混沌套件（T1–T13、T15、双形态真实 Gate W0、R5–R7 回归）、实机跨机 T14+T15（`cs8000d` ↔ `l20x-2` 7/7 活 Harness）、8/8 TypeScript 包与 TCB 双向物理隔离全绿；`.gitignore` 已移除 `sdk/go/` 与 `sdk/ts/src/gen/` 忽略，纳入仓库执行 `buf generate` 零漂移门禁。
- **Wave 2 & Wave 3 收口与前置架构 RFC**：
  - **Wave 2 实装收口**：合作式跨 domain Mirror Promotion（`#120 → #121 seal → #122` 续号与零双写）、`GlobalForumService`（`forum://<authority>/global/<epoch>` + `promote_to_forum`，严禁论坛 `blind_commit`）、`SurfaceDetailService`（L2 实时详情流 + 严格跨 Owner 隔离与单调 `interest_rev`）、`/mcp/v1/operator` 显式 `--enable-operator-mcp` 开关隔离（默认关闭保护 Wave 1 7/8/10/13 Golden）；
  - **Wave 3 实装与前置 RFC**：
    - 跨 Operator 双向 mTLS 应用网关（`FederationMtlsService`，零重写复用 `v1` `SignedIntent`/`Receipt` 与 `M2` 策略引擎，配跨 Operator `T10` 撤权提交线验证）；
    - `M2` 可插拔 `ProofVerifier` 注册表与 `proof_kind = "nerv.attenuated_cap.v1"` Ed25519 多跳衰减能力证明（未知 `proof_kind` fail-closed 拒收，不建僵尸 `biscuit.proto`）；
    - 前置架构 RFC 正式落盘：[RFC-0001 `nervd connect --via` 临时云沙箱信任契约](docs/rfcs/0001-via-ephemeral-sandbox.md) 与 [RFC-0002 Wave 3 高阶扩展架构迁移评估（MLS / Firecracker MicroVM / A2A & AP2+x402 / Zulip Bridge）](docs/rfcs/0002-wave3-migration-assessments.md)。
- **各泳道对接 SPI 速查**：
  - **Lane B1 (`internal/mesh`)**：实现 `spi.MeshTransport`、`spi.AuthorityLog`（及可选 `spi.AtomicBatchAuthorityLog`）、`spi.KVStore`、`spi.ControlBus`、`spi.PeerTransfer`。
  - **Lane B2 (`internal/collab` + `internal/platform/localstore`)**：实现 `spi.CollabEngine`、`spi.RefResolver`、`spi.WorkspaceManager`、`spi.TriggerScheduler`（权威事件持久化完整 `CanonicalEnvelope.op_key`，扇出预算调用 `spi.AllocateFanoutBudget` 并同提交于 `MessagePostedEvent.fanout_decision`）。
  - **Lane C (`internal/policy`)**：实现零存储纯函数 `spi.PolicyEngine`（`Evaluate`/`Decide`/`Apply`/`VerifyPresence`）、`spi.ProfileLoader`、`spi.BudgetGuard`。
  - **Lane D1 (`internal/runtime`)**：实现 `spi.AgentRunner`、`spi.Supervisor`（派发前调用 `spi.ValidateCardDecidedBinding`、使用 `spi.StableScopeFromURI` 构造无 `home_epoch` 的 `OpKey.target_scope`）与 `7/8/10/13` 双栈静态 MCP 端点池（默认有界 `swarm_park <= 45s`）。
  - **Lane D2 (`internal/drivers/*`)**：实现 5 项职责 `nerv-holder`（`proto/nerv/holder/v1` 含结构化 `ErrorCode`/`OpResult`）与 16 方法 `spi.HarnessDriver` + `spi.DriverRegistry`。
  - **Lane E (`internal/gateway` + `internal/app` + `clients/*`)**：基于 `sdk/go`、`sdk/ts` 与 `spi.*` 实现零存储 ConnectRPC 网关（透传 `required_features` 至 `spi.WithRequiredFeatures`）、组合根与 Wave 1 黄金四命令 / TCB Web 确认页。
