---
name: nerv-multi-node
description: >-
  ONLY load when scheduling workers across multiple NERV nodes (explicit node_id) or handing off artifacts across machines. Do not load for single-node swarms.
disable-slash-command: true
---

# NERV 跨节点调度与跨机产物交接

> **防误载门禁**：ONLY load when 你需要显式指定 `node_id` 将 Worker 调度到其他机器（如 GPU 节点、macOS 节点）或跨机移交产物；单机 Swarm 请勿加载。

## 一、节点探测与选址

1. 先调用 `swarm_ctl(action="nodes")` 查看全网在线节点列表，逐项核对：
   - `node_id` 与在线状态（跳过离线、未审批或隔离节点）；
   - OS / 硬件特征（如 Linux GPU、macOS Apple Silicon）；
   - 该节点实际已探测到的可用 `harness` 与模型清单。
2. 仅当任务明确依赖目标机器的硬件、OS 或私有环境时，才在 `swarm_ctl(add)` 中显式传 `node_id`；其余常规切片省略 `node_id` 落在本地节点，减少跨机同步成本。

## 二、远端 `work_dir` 与工作区契约

- **绝不把本机路径直接套到远端节点**：调用方本机 `cwd` 在远端节点通常不存在或指向不同仓库。跨节点拉起 Worker 时，必须显式传入**远端节点真实存在的 `work_dir`**。
- **对齐基线 Commit**：在 Brief 中写明远端仓库的起始分支/Commit SHA；需要隔离修改时传 `workspace:"worktree"`（在目标节点本地 Git 仓库创建隔离工作树），失败即刻退回 `inherit` 并按文件切分所有权。
- **跨 Owner 节点提醒**：若目标节点归属其他 Owner 或受 Delegation 包络约束，超界参数会触发主权签字审批卡（`BLOCKED`），不可强行重试。

```json
{"action": "add", "name": "gpu-bench", "role": "worker",
 "node_id": "node-gpu-1", "work_dir": "/srv/repos/nerv",
 "brief": "在基线 main 上跑 GPU 基准并调用 artifact_put 上传报告，发 @coordinator [done] 附 artifact:// URI。"}
```

## 三、跨机产物与状态交接

不同机器的本地文件系统互不可见，跨机协作禁止假设对方能直接读到本机文件：

1. **代码改动走 Git**：在 Brief 中要求远端作者提交至约定分支并提供 commit SHA，或生成 patch 上传制品，再由合入节点拉取验证。
2. **大文本/补丁/日志走内容寻址制品 CAS**：
   - 产出一侧调 `artifact_put(media_type="text/x-diff", bytes="...")` 获取位置无关的 `artifact://<sha256>`；
   - 在主板 `board_post` 中仅附简短摘要与 `artifact://<sha256>`（以及关联 `#seq`）；
   - 接收一侧调 `ref_get(uri="artifact://<sha256>")` 原样拉取，**严禁把数千行 diff 或日志贴满看板正文**。
3. **严禁绕道 SSH 野生拉进程**：不要自己在 shell 里 `ssh <host> ...` 替代远端 Worker 执行或私起野生 Agent，所有跨机执行统一通过 `swarm_ctl(add, node_id=...)` 受控编排与审计。

## 四、跨机收尾

- 确认所有远端节点上的代码分支或 `artifact://<sha256>` 已在目标集成节点完成合入与验收；
- 再对远端 Worker 执行 `swarm_ctl(retire)` 或 `kill`，防止误删尚未收回的远端 worktree 改动。
