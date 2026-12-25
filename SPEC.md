# `nerv` 系统规范与不变量真相源（`SPEC.md`）

> **状态**：Wave 0 候选契约基线（基于 `nerv` v3.2.1 终版交付包 + Pre-Wave-0 域 2/3/4 实机轨迹；域 1 Harness/MCP 能力矩阵待 `@probe-harnesses` 实机轨迹汇总补全，原生契约将于 `Gate W0` 双进程 `skeleton-e2e` 绿基线后锁定 `buf breaking`）  
> **项目与许可**：`nerv`（单二进制多角色 `nervd hub|node|standalone|holder|connect`，保留 `nervhub` 别名；统一 CLI `nervctl`） ｜ **Apache 2.0**  
> **Go Module**：`github.com/nerv-project/nerv`

---

## 1. 核心架构定位与三界物理切分

`nerv` 是面向异构编码 Agent 的 **零行为套壳、Headless-First 多节点协作神经网络**，永久锁定 4 个一等实体（逻辑轴 `Project → Swarm → Agent` × 物理轴 `Owner → Node` + 一等运行时元数据 `WorkspaceBinding`），并通过清晰分离 **模块边界 / 存储边界 / 进程边界** 消灭隐式耦合：

1. **模块编译边界（Rule G1–G6，由 `internal/archtest` 静态强制守护）**：
   - `M0`（`proto/nerv/{v1,v1alpha1,holder/v1}`、`pkg/nervpb/**`、`pkg/spi/**`）：全仓唯一数据模型与 SPI 真相源。`pkg/nervpb/**` 仅生成纯 Protobuf 消息（零 `connectrpc` 依赖）；ConnectRPC 桩隔离生成至 `sdk/go/**`（仅 `M6` 与 `clients/cli-tui` 导入）；TypeScript 桩生成至 `sdk/ts/src/gen/**`（Wave 0–1 构建产物不入库，Gate W1 起入库）。
   - `M1`–`M6`（`internal/{mesh,policy,collab,runtime,drivers,gateway}`）之间 **零仓内横向导入**，所有跨模块协作通过 `pkg/spi` 与 `internal/app` 组合根注入。
   - `M7`（`clients/*` 与 `cmd/nervctl`）零 `internal/**` 导入，100% 消费 Headless ConnectRPC 契约。
   - `testkit/**` 仅允许 `*_test.go` 导入，绝不进入生产二进制闭包。
2. **存储边界**：
   - **`M2: auth-policy` 零存储**：全部策略评估与控制账状态机（Card / Proposal / Delegation / Revocation）均为纯内存 `Evaluate` + `Decide(snapshot, intent) → events|reject` + `Apply(snapshot, event) → snapshot`，由 `M3` Home 单写定序器原子写入权威流。
   - **`M6: api-gateway` 零存储**：每客户端 `seen` 态与 Wave 2 `UserPreferenceDoc` 全部经 `spi.KVStore` 无状态读写。
   - **物理双 SQLite**：可 100% 删库重建的只读 **`projection.db`**（WAL + `synchronous=NORMAL` + CJK FTS5 `trigram`）与不可重建节点执行态 **`local-state.db`**（WAL + `synchronous=FULL` + 外锚 `state_generation` 防旧备复活，由零业务基础设施 `internal/platform/localstore` 统一承接）。
3. **进程边界（端口三分类 `inproc` / `submit` / `consume`）**：
   - `nervd hub`（`nervhub`）仅挂载 `M1 + M2 + M3 + M6`，**不挂载 `M4`/`M5`**。
   - Hub↔Node 跨进程审批（`card.open` / `card.decided` / `card.result`）、放置、`Emergency STOP` 与触发器 `Fire` 全部通过 `spi.ControlBus` 认证控制事件跨进程流转，节点侧 `DISPATCHING` 与 `stop_epoch` 落盘本机 `local-state.db`。

---

## 2. M0 协议契约、规范哈希与路径段 URI

### 2.1 四级故障证据域与唯一 `OpKey` / `OpResult`
系统严格隔离 `COMMITTED`（L1）→ `PROJECTED`（L2）→ `DELIVERED`（L3）→ `EFFECT_CONFIRMED`（L4），严禁上游域替下游域宣布成功。全系统副作用统一使用 4 元组 **`OpKey = (issuer, subject_id, target_scope, op_id)`** 与唯一三态 **`*nervv1.OpResult`**（`ACCEPTED(Receipt) | REJECTED(ErrorCode) | UNKNOWN(OpKey)`），收到 `UNKNOWN` 严禁静默盲重试，须通过同范围鉴权的 `EffectAuthority.Lookup(ctx, OpKey)` 核查。

### 2.2 语言无关规范哈希编码规则（Go ↔ TypeScript 共享黄金向量）
因 Protobuf 二进制编码不具跨实现确定性，所有密码学摘要统一采用大端定长前缀编码（`uint32` 长度前缀 + 原始字节；`uint64` 大端 8 字节；可空字段前置 `0x00`/`0x01` 存在位；集合字段先按 UTF-8 字典序排序）：
- **`intent_digest`**：`SHA-256("nerv.intent.v1\x00" || canonical_intent)`，覆盖 `protocol_version`、排序后 `required_features[]`、`target_stream`、`expected_resource_rev`（区分 `nil` 与 `0`）、`parents[]`、`basis[]`、`principal`、`authority_id`、`auth_epoch`、`subject_subpath`、`from`、`to`、`channel`、排序后 `explicit_mentions[]`、`ref_uris[]`、`payload_type`、`payload`；**严格排除** `meta`、`trace_id`/`span_id`、`proof_kind`/`proof_bytes` 及定序输出（`ref`/`resolved_mentions`/`membership_rev`）。
- **创世前驱**：`prev_digest(0) = SHA-256("nerv.genesis.v1\x00" || canonical(StreamKey))`。
- **链式 `event_digest`**：`event_digest(seq) = SHA-256(prev_digest || "nerv.event.v1\x00" || canonical(decided_event_without_event_digest_and_receipt_sig))`。
- **盲评加盐承诺**：`commitment = SHA-256("nerv.blind_commit.v1\x00" || len(salt) || salt || len(payload) || payload)`（`len(salt) >= 16`）。
- **主权签字动作摘要**：`action_digest = SHA-256("nerv.action.v1\x00" || action_type || typed_params || resource_rev || policy_rev || nonce || expires_at_unix_ns)`（排除未签名 Operator 附注）。

### 2.3 路径段规范 URI（严禁 `#seq`）
- `scope_ref`（不含 `/<seq>`）：`board://<authority>/<swarm>/<epoch>`、`room://<authority>/<room>/<epoch>`、`forum://<authority>/project.<project_id>/<epoch>`、`forum://<authority>/global/<epoch>`。
- `event_ref`（含 `/<seq>`，`<epoch> >= 1`, `<seq> >= 1`）：`<scope_ref>/<seq>`。
- 位置无关制品：`artifact://<64位小写sha256>`（禁止 `<home_node>` 前缀）。
- `dm://` 与 `local-private` 严禁进入外部 `ref_get` 命名空间。

---

## 3. Pre-Wave-0 实机探针裁决与定标汇总（持续由实证驱动更新）

### 3.1 探针域 2 & 4：NATS JetStream `v2.12.15` 与隔离原型 Hub DR 容灾实测（已验真）
来源轨迹：`testdata/traces/nats/2.12.15/linux-amd64/20261225T202127Z-linux01/`

1. **`sync_interval: always` 硬默认锁定**：
   - 实证 `nats-server v2.12.15` 仅支持服务器全局 `SyncAlways`（`per_stream_sync_override = false`），且 `StreamState`/`PubAck`/`JSInfo` 均无程序可观测 fsync 水位（`observable_fsync_watermark = false`）。
   - Linux `ext4` 实测 `always` 吞吐与尾延迟：1KB `p50=352µs / p99=1638µs`（2,451 ops/s）；16KB `p50=444µs / p99=3636µs`（1,671 ops/s）。macOS `F_FULLFSYNC` 标为 `UNVERIFIED_ON_THIS_OS`。
   - **裁决**：所有权威 Home 流强制默认 `sync_interval: always` + `DenyDelete=true` + `DenyPurge=true` + `MaxAge=0` + `AllowRollup=false` + `DiscardNew`，严禁无水位证据的批刷。
2. **跨 `domain` Leaf Mirror 提升裁决：`APPROVED`（Wave 2 准予启用，强制三联封写配方）**：
   - 实证 `#1`–`#120` 同步 → `#121 = ctl.home_sealed` → 封写旧 Leaf → Hub 追齐 `#121` 验真链式摘要 → `Mirror=nil` 提升为主流 → 新写入严格续号 **`#122`** 且两段强杀与旧 Leaf 回归冲击均零双写。
   - **关键协议陷阱规避（三联封写）**：JetStream `2.12.15` 对非 Mirror 流置 `Subjects=[]` 时会自动回填 `[StreamName]`；故封旧步骤强制执行：① 摘除业务前缀；② 置旧 Leaf 流 `Sealed=true`（返 `10109` 永久拒写，实证不阻断 Hub Mirror 追齐 `#121`）；③ Hub LeafNode 发布 ACL 封堵旧 Leaf 向已迁移前缀透传。
3. **单机 Hub 故障分级与 RPO / RTO 签定口径**：
   - **L1（进程崩溃 / OOM / `kill -9`）**：RPO = 已落盘水位（`sync_interval: always`），目标 RTO `< 10s`。
   - **L2（宿主机异常断电）**：尾部截断或链式摘要分叉强制进入 `RECOVERY_REQUIRED` 冻结副作用，零静默复用旧 `#seq`。
   - **L3（整盘损毁）**：RPO = 最近一致性冷备点（5–15 分钟），恢复先关闭准入（`LOCAL_ADMISSION_CLOSED`）并校验外部 `state_generation` 防旧备复活。
   - **隔离原型 DR 实测**：620 条链式事件 + `modernc.org/sqlite` 双库（WAL/`FULL` + CJK FTS5 `trigram` 中文子串 600/600 命中），一致性热备耗时 **6.285 ms**，毁盘还原 + 纯净投影重建实测 RTO = **`99.088 ms`**，`gen=1` 合法旧备份被外锚 `state_generation=2 / stop_epoch=2` 100% 拦截。

### 3.2 探针域 3：多节点拓扑、在场定标与 `nerv-holder` OS 重启保活实测（已验真）
来源轨迹：`testdata/traces/network/linux-amd64/20261225T201500Z-cs8000d/` 与 `testdata/traces/os-keepalive/linux-amd64/20261225T201500Z-cs8000d/`

1. **多节点网络特性（`cs8000d` Hub ↔ `l20x-2` Worker）**：
   - `l20x-2` 容器采用 Tailscale `--tun=userspace-networking`（无内核 TUN），入站监听器观测 `RemoteAddr=127.0.0.1`；因此 `M1` 鉴权严禁仅依赖 `RemoteAddr + WhoIs`，必须采用内嵌 `tsnet` 或 Hub 签发 `NodeAdmissionCred` / mTLS。
2. **在场证据定标**：
   - `tailscale cert` 可签发公信 HTTPS 证书：带平台认证器的用户浏览器访问 `https://<node>.<tailnet>.ts.net` → **`VERIFIED`**；
   - 无头 Linux 或私有 Headscale 无公信证书 → **`DEVICE_BOUND`**（Wave 1 载体 = 另一台已登记机器上的 `nervctl device sign`）；
   - 严禁自动降级 `SESSION_ONLY`（跨 Owner 永久禁止）。
3. **`nerv-holder` 真实 `systemd` 重启逃逸定案**：
   - 实证仅 `setsid` 在 `KillMode=control-group` 下会被 `systemctl --user restart` 杀死；
   - 必须通过 **`systemd-run --user --scope --unit=nerv-holder-<id> --collect` 独立 transient scope + `setsid` + stdio 重定向 + 忽略 `SIGPIPE`/`SIGHUP`** 逃逸 cgroup，实测 `nervd` 重启后 holder 与受管子进程 PID 100% 不变且安全捕获 `EPIPE`。无 `systemd` 容器环境采用 `setsid` + stdio 脱离 + 忽略 `SIGPIPE`/`SIGHUP`。

### 3.3 探针域 1：6 大原生 Harness 与 MCP 客户端实机矩阵（待补全）
- `[待 Pre-Wave-0 @probe-harnesses 实机轨迹汇总补全]`：将写入 `testdata/traces/harnesses/capability-matrix.json`、Gate P0 必过集 `{codex, opencode, 1 ACP}` 实测 verdict、`stdout` 写模式、探针 11 MCP 客户端协议代/阻塞上限/断连恢复结论与 `srt` 嵌套结果。

---

## 4. 两级证据冻结门与 Wave 0 泳道接口清单

- **Gate P0 → Wave 0**：四域脱敏轨迹落盘（零金丝雀/密文）、`{codex, opencode, 1 ACP}` 过门、M0 契约通过 `buf lint && buf generate && go test -race ./pkg/... ./internal/archtest/...`。
- **Gate W0（锁定 `proto/nerv/v1/` 与 `proto/nerv/holder/v1/` 的 `buf breaking`）**：通过 `standalone` 单进程与真实双进程（Hub + Node）`skeleton-e2e`（含至少 1 张真实跨进程 `card.decided` / `card.result` 闭环）。
- **Wave 0 并行泳道对接 SPI**：
  - **Lane B1 (`internal/mesh`)**：实现 `spi.MeshTransport`、`spi.AuthorityLog`、`spi.KVStore`、`spi.ControlBus`、`spi.PeerTransfer`。
  - **Lane B2 (`internal/collab` + `internal/platform/localstore`)**：实现 `spi.CollabEngine`、`spi.RefResolver`、`spi.WorkspaceManager`、`spi.TriggerScheduler`（`localstore` 零业务底座已就绪）。
  - **Lane C (`internal/policy`)**：实现零存储纯函数 `spi.PolicyEngine`（`Evaluate`/`Decide`/`Apply`/`VerifyPresence`）、`spi.ProfileLoader`、`spi.BudgetGuard`。
  - **Lane D1 (`internal/runtime`)**：实现 `spi.AgentRunner`、`spi.Supervisor` 与 `7/8/10/13` 静态 MCP 端点池。
  - **Lane D2 (`internal/drivers/*`)**：实现 5 项职责 `nerv-holder`（`proto/nerv/holder/v1`）与 16 方法 `spi.HarnessDriver` + `spi.DriverRegistry`。
  - **Lane E (`internal/gateway` + `internal/app` + `clients/*`)**：基于 `sdk/go`、`sdk/ts` 与 `spi.*` 实现零存储 ConnectRPC 网关、组合根与 Wave 1 黄金四命令 / TCB Web 确认页。
