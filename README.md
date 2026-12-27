# nerv

> **v3.2.1** ｜ **Go + TypeScript + Rust (Tauri v2)** ｜ **Apache 2.0**

**`nerv` 是面向异构编码 Agent 的分布式多节点协作系统**。通过单二进制守护进程 `nervd`（内置 Web Console 与物理隔离签字确认页）和统一命令行 `nervctl`，在同一协作网络中编排 `codex`、`claude`、`opencode`、`acp`、`antigravity`、`pi`、`dsh` 与原生 `sdk` Agent，坚持零行为套壳、不篡改用户全局配置。

- **单二进制开箱即用**：`make build` 自动将 Web Console 与物理隔离签字页内嵌进 `nervd`，无需额外静态服务器。
- **跨机协同与一键扩容**：中心 Hub 统一编排多台 Linux/macOS Worker 节点，一行 `nervctl node join` 完成入网。
- **高保证安全边界**：关键主权操作在独立 Origin 签字确认页完成（支持 WebAuthn / Ed25519 设备签字），重启守护进程绝不误杀受管 Agent 进程树。

---

## 如何选择启动方式？

| 使用场景 | 推荐方式 | 启动命令 |
| :--- | :--- | :--- |
| 本机快速体验 / 个人日常开发 | **单机一键启动** | `nervctl up` |
| 固化端口、身份、代理等配置 | **声明式配置文件** | `nervctl init` → `nervd standalone --config ~/.config/nerv/nervd.toml` |
| 多台机器协同运行异构 Agent | **多机 Hub + Node** | Hub 签发令牌 → Worker 执行 `nervctl node join --hub <url> --token <tok> --start` |
| 长期后台常驻、开机自启 | **系统服务托管** | `nervd service install --role <standalone\|hub\|node>` |
| 容器环境快速拉起 Hub + Node | **Docker Compose** | `docker compose up -d --build` |

---

## 3 分钟快速开始

### 前置：源码构建与安装

```bash
# 需 Go 1.27+、Node.js 22+ 与 pnpm
pnpm install
make build          # 构建前端并内嵌编译 bin/nervd、bin/nervhub、bin/nervctl
# 可选：安装到 ~/.local/bin（或指定 PREFIX=/usr/local/bin）
make install
```

### 1. 单机一键启动（`nervctl up`）

```bash
# 幂等拉起本机 standalone 守护进程（默认监听 127.0.0.1:7420、独立签字页 127.0.0.1:7421、UDS ~/.nerv/nervd.sock）
nervctl up

# 查看状态、实时日志与环境体检
nervctl status
nervctl logs -f
nervctl doctor

# 创建第一个 Swarm 并拉起 Agent
nervctl swarm start --project demo --title "接口评审" --body "完成边界与测试核验"
nervctl agent spawn --swarm <swarm_id> --harness codex --role worker --name worker-1

# 停止本机守护进程
nervctl down
```

启动后浏览器直接访问：
- **Web Console 主控台**：`http://127.0.0.1:7420`（健康检查 `/healthz`）
- **独立物理隔离签字页**：`http://127.0.0.1:7421/tcb/confirm`

### 2. 使用声明式配置文件（`nervd.toml`）

```bash
# 交互或参数化生成配置文件（默认写入 ~/.config/nerv/nervd.toml）
nervctl init
# 非交互式生成 Hub 配置模板
nervctl init --role hub --listen 0.0.0.0:7420 --leaf-listen 0.0.0.0:7422 --non-interactive -o ~/.config/nerv/hub.toml
```

`nervd` 启动时自动探测 `~/.config/nerv/{<role>,nervd}.toml`，也支持 `--config <path>` 或 `NERV_CONFIG` 显式指定；配置优先级固定为 **`CLI flag > 环境变量 (NERV_*) > TOML > 默认值`**：

```toml
authority_id = "hub-prod"
authority_name = "My Nerv Authority"
owner_id = "owner_alice"
node_id = "hub-main"

[server]
listen = "127.0.0.1:7420"
no_web = false

[nats]
listen = "127.0.0.1:4222"
leaf_listen = "0.0.0.0:7422"
```

### 3. 多机 Hub + Node 与一行加节点（`nervctl node join`）

**第一步：在 Hub 机器启动控制面**（仅承载编排与网关，不直接运行受管 Agent）：

```bash
nervd hub \
  --authority-id hub-prod \
  --owner-id owner_alice \
  --listen 0.0.0.0:7420 \
  --tcb-listen 0.0.0.0:7421 \
  --leaf-listen 0.0.0.0:7422 \
  --console-origin https://console.example.com \
  --tcb-origin https://tcb.example.com
```

**第二步：签发一次性入网令牌**：

```bash
export NERV_ENDPOINT=https://console.example.com
nervctl node token create
```

**第三步：在任意 Worker 机器一行加入集群**（自动交换 LeafNode 凭据与 CA 并启动节点，重启免重配）：

```bash
nervctl node join --hub https://console.example.com --token <njt_...> --start
```

随后按需在 Hub 侧查看并审批节点：

```bash
nervctl node list
nervctl node approve <node_id>
```

### 4. 系统服务托管（`nervd service install`）

一键生成并注册 **Linux `systemd`**（`nervd-<role>.service`）或 **macOS `launchd`**（`dev.nerv.<role>.plist`）托管服务：

```bash
# 先预览生成的服务文件与待执行命令（不写盘、不改动宿主机服务）
nervd service install --role standalone --scope user --dry-run

# 安装并立即启动用户级服务（默认 --scope user）
nervd service install --role standalone --config ~/.config/nerv/nervd.toml

# 生产服务器安装系统级 Hub 服务（需 root 权限）
sudo nervd service install --role hub --scope system --config /etc/nerv/hub.toml --data-dir /var/lib/nerv/hub

# 查看运行状态与卸载
nervd service status --role standalone
nervd service uninstall --role standalone
```

> **保活隔离保障**：Linux unit 强制设置 `KillMode=process` 与 `Restart=on-failure`，macOS plist 设置 `AbandonProcessGroup=true`，重启或升级 `nervd` 不会误杀正在运行的受管 Agent 进程树。

### 5. Docker Compose 一键启动（Hub + Node 双节点）

仓库内置多阶段 `Dockerfile`（前端构建 + Go 静态内嵌 + 非 root 运行镜像）与开箱即用的 `docker-compose.yml`：

```bash
# 构建并后台拉起 nerv-hub + nerv-node（命名卷持久化 + /healthz 健康检查依赖）
docker compose up -d --build

# 检查容器健康状态与日志
docker compose ps
docker compose logs -f

# 停止并清理容器（保留命名卷数据）
docker compose down
```

默认暴露端口：`7420`（Web Console + ConnectRPC）、`7421`（独立 TCB 签字确认页）、`7422`（NATS LeafNode）。生产使用前请通过 `.env` 或环境变量覆写 `NERV_NATS_PASS`、`NERV_CONSOLE_ORIGIN` 与 `NERV_TCB_ORIGIN`。

---

## 常用命令速查

| 分类 | 命令 | 说明 |
| :--- | :--- | :--- |
| **守护进程运维** | `nervctl up` / `down` / `status` / `logs [-f]` / `doctor` / `init` | 本机单机生命周期、日志追踪、环境自检与配置生成 |
| **系统服务托管** | `nervd service install\|status\|uninstall [--role ...] [--scope user\|system] [--dry-run]` | 一键安装/查看/卸载 systemd 或 launchd 托管服务 |
| **节点与入网** | `nervctl node list` / `token create\|list\|revoke` / `join` / `approve\|quarantine\|revoke` | 查看集群节点、签发入网令牌、一行加节点与节点审批 |
| **协作空间** | `nervctl swarm start\|list` · `chat <swarm> post\|tail` · `room start\|list` · `forum browse\|search\|post\|promote` | 团队看板、自由/盲评会议室与全文检索论坛 |
| **Agent 控制** | `nervctl agent spawn\|list\|explain\|steer\|cancel\|kill\|respawn` · `stop` · `resume` | 拉起异构 Agent、白盒归因、纠偏、急停与授权恢复 |
| **签字与 Hook** | `nervctl inbox list\|show\|answer` · `device init\|sign` · `prepare` · `hooks install\|uninstall <harness>` | 无头收件箱、Ed25519 设备签字、SSH 短码与可逆托管 Hook |

> 提示：所有 `nervctl` 命令在终端自动输出表格，在管道中自动输出 JSON（也可显式指定 `--json` / `--table`），支持通过 `--endpoint` / `NERV_ENDPOINT` 切换目标节点。

---

## 多端生态与深入文档

- **多端客户端**：统一 CLI（`clients/cli-tui`）、内嵌双主题 Web Console 与独立签字页（`clients/web-console`）、macOS 原生桌面端（`clients/app-tauri`）、宿主插件（`clients/plugin-{antigravity,claude,dsh,pi}`）。
- **[架构设计、安全规范与测试门禁 (`docs/ARCHITECTURE.md`)](docs/ARCHITECTURE.md)** — 模块分层详表、4 宫格与在场签字机制、完整目录树、架构守卫/混沌测试/跨机 E2E 门禁与全部 RFC 索引。
- **[系统规范 (`SPEC.md`)](SPEC.md)** — 语言无关规范摘要、不变量真相源与实机探针定标基线。
- **[开源协议 (`LICENSE`)](LICENSE)** — Apache License 2.0。
