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

## 2. 实测跨驱动能力矩阵（绝不虚报能力）

| 能力维度 | 实测支持情况 | 编排守则 |
| :--- | :--- | :--- |
| **原生会话 `fork_from`** | 仅 **`claude`**（`--fork-session`）与 **`opencode`**（`/session/{id}/fork`）同驱动原生支持 `native_session` | 其余 6 驱动（`codex`/`acp`/`antigravity`/`dsh`/`pi`/`sdk`）或跨驱动调用自动退化为 `ground_truth_handoff`；务必以回包 `fork_mode` 为准，勿假定全历史克隆 |
| **回合中断与改向** | 8 套驱动全量支持 `cancel`；部分驱动不支持中途 `steer` | 跨驱动统一用 `agent(action="cancel")` 终止当前回合，再用 `@name` 下发新指令，绝不依赖 `steer` |
| **Compact / Token 用量遥测** | `claude`/`codex` 增量上报原生遥测；其余驱动返回 `unknown` | 旁路腐化监测对全部 8 驱动通用（依赖 `age_turns`/同指纹 `error_streak`/diff 停滞），`unknown` 属正常诚实上报 |
| **跨重启保活** | 全驱动复用 `nerv-swarm holder` OS 级保活 | 守护进程重启后直接 `agent(status)` 查看状态并 `@name` 唤醒 `stopped`/`waiting` 成员 |
