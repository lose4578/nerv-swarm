---
name: pool
description: >-
  ONLY load when you need to inspect multi-node or heterogeneous harness/model pools or override placement in agent(spawn).
disable-slash-command: true
---

> **ONLY load when** 你需要查看多机/多 Harness 资源池、显式覆盖 `node`/`harness`/`model`/`effort`，或核对跨驱动能力差异。默认继承本机环境时无需加载。

# 跨节点与异构驱动资源池指南（`guide://pool`）

## 1. 查看与按需调度资源池

- 调用 `agent(action="pool")` 获取当前全部在线节点（本机与远端）、各节点支持的 Harness、可用模型与当前负载。
- `agent(spawn)` 默认省略 `node`/`harness`/`model`/`effort` 以继承主控配置；仅当任务需要**远端机器环境/算力**或**特定模型/推理强度专长**时显式覆写。
- 跨节点传递上下文继续统一使用 `artifact://` 与 `msg://` 指针，底层透明按需拉取，无需手工搬运文件。

```json
{"action": "spawn", "name": "rust-bench", "node": "linux-gpu-1",
 "harness": "codex", "model": "gpt-5.4", "effort": "high",
 "workspace": "worktree", "brief": "..."}
```

## 2. 实测跨驱动能力矩阵（内置 6 套 CLI + `launchers.json` 自定义模板）

内置超薄 CLI 启动器（`claude`/`codex`/`antigravity`/`opencode`/`pi`/`dsh`）+ `launchers.json` 自定义模板：

| 能力维度 | 实测支持情况 | 编排守则 |
| :--- | :--- | :--- |
| **原生 `fork_from`** | 仅 **`claude`**（`--fork-session`）与 **`codex`**（`codex exec fork`）支持 `native_session` | 其余（`antigravity`/`opencode`/`pi`/`dsh`/自定义）及跨驱动自动退化为 `ground_truth_handoff`；以回包 `fork_mode` 为准 |
| **中断与改向** | 全量支持进程组 `cancel`，无中途 `steer` | 统一用 `agent(action="cancel")` 终止当前回合再 `@name` 下发新指令，勿依赖 `steer` |
| **用量遥测** | `claude`/`codex`/`antigravity`/`opencode` 上报原生遥测，其余返回 `unknown` | 旁路监测全量通用（`age_turns`/同指纹 `error_streak`/diff 停滞），`unknown` 属诚实上报 |
| **跨重启复活** | 零常驻 holder，按回合拉起 + 原生会话 ID 持久化 | 重启后 `agent(status)` 查看并 `@name` 唤醒 `stopped` 成员（优先 `--resume` 续聊，否则 `ground_truth_handoff` 重建） |

## 3. 异构路由与模型分级实证指引

- **主控与高耦合长程 Worker 守住前沿强模型**：蜂群协同会显著放大强弱模型的能力差距；主控编排、复杂架构修改与高耦合长程代码实现，切勿为省单价盲目降级弱小模型。
- **按任务形态异构混编降本**：前沿强模型承担高耦合写代码与主控拍板；大规模记忆/文档综合、长上下文日志归因或只读交叉审验，可经 `agent(action="pool")` 路由至高性价比大上下文模型家族，并用跨模型家族盲评降低同源偏误。
