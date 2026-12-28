---
name: nerv-heterogeneous
description: >-
  ONLY load when orchestrating heterogeneous harnesses (codex, claude, antigravity, opencode, pi, dsh, sdk) or tuning harness-specific permissions and steering. Do not load for homogeneous swarms.
disable-slash-command: true
---

# NERV 异构 Harness 混编与权限档位指南

> **防误载门禁**：ONLY load when 你需要在一个 Swarm 中混编多种 Harness，或调整不同驱动的权限档位与回合控制策略；同构默认继承场景请勿加载。

## 一、异构选型原则

- **默认继承优先**：用户未要求异构时，`swarm_ctl(add)` 省略 `harness`/`model`/`effort` 即可自动继承协调员配置，避免无谓跨厂切换增加变量。
- **典型异构场景**：用户要求交叉审校（例如 `codex` 实现 + `claude` 或 `antigravity` 担任独立 `verifier`）、或某节点仅装了特定驱动。显式指定前先调 `swarm_ctl(nodes)` 核验目标节点支持的驱动与模型。
- **换驱动不默认继承原模型**：切换到与协调员不同的 `harness` 时，请同时确认对应 `model`（或省略让目标驱动使用默认模型），避免把 A 厂模型名传给 B 厂驱动。

```json
{"action": "add", "name": "verifier", "role": "verifier",
 "harness": "antigravity", "permission_mode": "read_only",
 "brief": "只审不改产品文件，待 @coder 交付后复核边界与回归并按 #seq 回报。"}
```

## 二、常见 Harness 能力差异表

| Harness | 典型定位 | 回合中 `steer` | 改向方式 | 关键注意事项 |
| :--- | :--- | :---: | :--- | :--- |
| `codex` | 深度编码、构建与大改动实现 | 支持 | `steer` 或 `cancel_turn` | 支持 `effort`（`low`/`medium`/`high`/`xhigh`）；缺省沙箱无外网 |
| `claude` | 架构分析、编码实现与细致审校 | 支持 | `steer` 或 `cancel_turn` | 权限过严易弹审批卡，常规编码建议 `auto_workspace` |
| `antigravity` / `acp` | 交叉评审、代码核验与多工具协作 | **不支持** | **`cancel_turn` + `board_post`** | 严禁调用 `steer`；服务端自动放行 `nerv` MCP 工具 |
| `opencode` | 开源多模型编码执行 | 支持 | `steer` 或 `cancel_turn` | 依赖节点侧已配置的 Provider 与模型名 |
| `pi` | 轻量扩展型终端编码 Agent | 支持 | `steer` 或 `cancel_turn` | 适合轻量切片与扩展脚本验证 |
| `dsh` | Cordis 宿主集成环境 | 按宿主能力 | 优先 `cancel_turn` | 遵守宿主安全策略边界 |
| `sdk` | 纯协议控制 / 自动化测试桩 | 支持 | `steer` 或 `cancel_turn` | **无原生代码编辑与终端执行能力，严禁用于常规编码任务** |

## 三、权限档位（`permission_mode`）选型建议

| 档位 | 适用角色与场景 | 风险与体验提示 |
| :--- | :--- | :--- |
| `read_only` | `verifier`、只读审校员、风险排查（`verifier` 默认） | 禁止写文件，天然保障 Verifier 不改作者代码 |
| `auto_workspace` | 常规编码 `worker`、`coordinator`（默认推荐） | 允许在目标 `work_dir` 内读写改测，兼顾安全与流畅度 |
| `full_auto` | 需联网拉依赖、跨目录构建或复杂工具链且获主权允许时 | 减少弹窗阻塞；仅在可信任务中使用 |
| `ask` | 高敏操作需要人类逐条签字确认 | 会频繁触发 `BLOCKED(permission)` 审批卡，需人工值守 |

## 四、高频踩坑

- **绝不对 `antigravity` / `acp` 调 `steer`**：需调整方向时直接 `swarm_ctl(action="cancel_turn", name=...)`，待回合终止后再发 `board_post` 下达新指示。
- **审批卡挂起不是驱动崩溃**：选了 `ask` 或触发沙箱外操作时成员会转入 `blocked`，先查 `swarm_ctl(status)` 判断是否提醒人类放行，或调整合理档位后重派。
- **绝不手工用 shell 拉起野生 CLI**：即使某驱动受阻，也应通过 `swarm_ctl(respawn)` 或切换合规驱动解决，禁止绕开 NERV 私起进程。
