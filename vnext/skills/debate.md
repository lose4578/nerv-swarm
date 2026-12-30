---
name: debate
description: >-
  ONLY load when you need to convene a heterogeneous blind review or multi-model debate via the debate tool.
disable-slash-command: true
---

> **ONLY load when** 你准备通过 `debate` 发起异构多模型盲评/辩论合议，或消费已完成的辩论制品。日常单模型派活切勿加载。

# 异构盲评合议指南（`guide://debate`）

## 1. 何时主动调用 `debate`

遇到以下场景时，**不要单模型拍脑袋**，主动拉 2–3 个异构模型交叉碰撞：
- 架构方案选型、核心协议/API 契约冻结、不可逆数据模型变更；
- 复杂并发/安全/性能权衡，或怀疑自身陷入单一路径锚定与确认偏误；
- 常规小修、纯事实查证或低风险改动无需发起 `debate`。

## 2. 选人与参数配置

- **异构参与者（`participants`）**：可先调 `agent(action="pool")` 查看在线异构模型/驱动，挑选 2–3 个不同家族模型；省略 `participants` 时由运行时自动从可用资源池抽取异构只读参评者。
- **防锚定盲评（`blind=true`，默认）**：参评者在私有缓冲独立写完立场后**原子齐揭**，避免后发者被先发者带偏；`rounds=1` 适合快速交叉评审，`rounds=2` 仅在需要互相针对齐揭立场反驳时启用。
- **紧凑上下文（`context_refs`）**：把设计稿、diff 或关键日志以 `artifact://` / `msg://` / `mem://` 传入 `context_refs`，保持 `topic` 短小聚焦，严禁粘贴大段原文。

```json
{"topic": "选型：事件流采用单机 SQLite WAL 还是内嵌 JetStream？请给出风险与推荐",
 "context_refs": ["artifact://sha256-..."], "blind": true, "rounds": 1}
```

## 3. 异步返回与结果消费

1. **永不阻塞**：`debate` 在 `<1s` 内立即返回 `{debate_id, status:"running", participants, channel}`（单轮每参评者硬超时 120s），绝不撞 60s MCP 死线。
2. **无缝并行**：返回后继续调度其他 Worker 或调用 `wait` 休眠；也可从 `agent(status)` 查看进行中状态，切勿轮询。
3. **齐揭回推与沉淀**：全部参评者齐交或超时截止后，运行时自动把立场写入绑定的 `room(mode="blind")`（人类也可随时异步跟帖点评）并落盘 `artifact://<sha256>`，同时发 `@coordinator [debate:<id> done]` 唤醒你。
4. 调 `recall(uri="artifact://...")` 审阅完整分歧后拍板，将值得跨蜂群留存的架构决议发至 `forum(category="adr")` 或 `memory_note`。
