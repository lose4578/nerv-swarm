#!/usr/bin/env node
// 真实受管 SDK Worker 子进程（经 nerv-holder + sdk.Driver 拉起），零外部 LLM 费用、100% 确定性：
// - 完整走完 Hub → NATS LeafNode TLS → Node → Holder → SDK Driver → MCP/AutoReply → Hub Projection → TailScope SSE → Browser DOM 全链路；
// - 支持：
//   1. 显式 MCP board_post（不传 selector，严格校验 #126 主对话默认频道契约）；
//   2. 纯文本自动回板（不调 board_post，由 Runtime auto_reply 回板到原频道/DM）；
//   3. 自定义频道回复（留在目标频道不串主对话）；
//   4. 私信 DM 回复（支持显式 dm_send 与自动回板）；
//   5. 实时 L2 surface_chunk（reasoning_delta / tool_call / pty_viewport / tool_result / tool_diff / token_delta）；
//   6. 支持 [USE_DONE_POST]（intent=done 交付回板）与 [MENTION:<agent>] 跨代理点名协作；
//   7. 可控长回合（[WAIT_CONTROL] 响应 Steer 热转向或 CancelTurn 实时中止）；
//   8. 异常回合错误上报（[TRIGGER_ERROR]）。

import readline from "node:readline";

let mcpUrl = "";
let instanceId = "";
let modelName = "";
let workDir = "";
let permissionMode = "";

/** @type {Map<string, { steerResolve?: (body: string) => void; cancelResolve?: () => void; cancelled: boolean }>} */
const activeTurns = new Map();

function send(msg) {
  process.stdout.write(`${JSON.stringify(msg)}\n`);
}

/** 解析运行时注入的 [nerv.message scope=... channel=... seq=... from=...] 头部与正文（兼容与 Turn-0 角色卡合批投递）。 */
function parseIncomingPayload(rawPayload) {
  const raw = String(rawPayload ?? "");
  const lastIdx = raw.lastIndexOf("[nerv.message ");
  if (lastIdx >= 0) {
    const slice = raw.slice(lastIdx);
    const headerMatch = slice.match(/^\[nerv\.message\s+([^\]]+)\]\r?\n([\s\S]*)$/);
    if (headerMatch) {
      const attrs = {};
      for (const part of headerMatch[1].trim().split(/\s+/)) {
        const eq = part.indexOf("=");
        if (eq > 0) {
          attrs[part.slice(0, eq)] = part.slice(eq + 1);
        }
      }
      return {
        isNervMessage: true,
        scope: attrs.scope || "",
        channel: attrs.channel || "",
        seq: attrs.seq || "",
        from: attrs.from || "",
        body: headerMatch[2].trim(),
      };
    }
  }
  return {
    isNervMessage: false,
    scope: "",
    channel: "",
    seq: "",
    from: "",
    body: raw.trim(),
  };
}

/** 通过能力路径 MCP URL 发起真实 JSON-RPC tools/call。 */
async function callMcpTool(name, args) {
  if (!mcpUrl) {
    throw new Error("worker missing mcp_endpoint_url");
  }
  const res = await fetch(mcpUrl, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      jsonrpc: "2.0",
      id: Date.now(),
      method: "tools/call",
      params: { name, arguments: args },
    }),
  });
  const text = await res.text();
  if (!res.ok) {
    throw new Error(`MCP HTTP ${res.status}: ${text}`);
  }
  const parsed = JSON.parse(text);
  if (parsed.error) {
    throw new Error(`MCP RPC error: ${JSON.stringify(parsed.error)}`);
  }
  if (parsed.result?.isError) {
    throw new Error(`MCP tool error: ${text}`);
  }
  return parsed.result;
}

/** 提取正文中的 [MENTION:<target>] 标记并返回去标签后的正文与 mentions 列表。 */
function extractMentionTags(text) {
  const mentions = [];
  const cleaned = String(text ?? "").replace(/\[MENTION:([^\]]+)\]/g, (_, target) => {
    const trimmed = String(target || "").trim();
    if (trimmed) mentions.push(trimmed);
    return "";
  });
  return { cleaned: cleaned.trim(), mentions };
}

/** 在真实回合中发射完整结构化活动序列（思考 → 工具调用 → 命令输出 → 工具结果 → 文件变更），同时写入 L2 缓冲。 */
function emitStructuredActivitySequence(turnId, bodySummary) {
  const preview = String(bodySummary || "").replace(/\s+/g, " ").trim().slice(0, 80);
  send({
    type: "surface_chunk",
    turn_id: turnId,
    chunk_kind: "reasoning_delta",
    chunk_payload: `分析请求并制定执行计划：${preview || turnId}`,
  });
  send({
    type: "surface_chunk",
    turn_id: turnId,
    chunk_kind: "tool_call",
    chunk_payload: JSON.stringify({
      tool: "workspace_probe",
      command: "git status -sb",
      turn_id: turnId,
    }),
    activity_title: "workspace_probe",
    activity_summary: "检查仓库工作区与测试基线",
    activity_status: "running",
  });
  send({
    type: "surface_chunk",
    turn_id: turnId,
    chunk_kind: "pty_viewport",
    chunk_payload: `$ git status -sb\n## main\nPASS workspace_probe (${turnId})\n`,
  });
  send({
    type: "surface_chunk",
    turn_id: turnId,
    chunk_kind: "tool_result",
    chunk_payload: JSON.stringify({
      tool: "workspace_probe",
      status: "ok",
      output: `基线检查通过 (${turnId})`,
    }),
    activity_title: "workspace_probe",
    activity_summary: "工作区基线检查通过 (exit=0)",
    activity_status: "ok",
  });
  send({
    type: "surface_chunk",
    turn_id: turnId,
    chunk_kind: "tool_diff",
    chunk_payload: `--- a/work\n+++ b/work\n@@ -1 +1 @@\n+turn=${turnId} model=${modelName || "default"} perm=${permissionMode || "default"}`,
  });
}

async function handleSubmitTurn(msg) {
  const turnId = msg.turn_id;
  const ctrl = { cancelled: false };
  activeTurns.set(turnId, ctrl);
  send({ type: "turn_opened", turn_id: turnId });

  try {
    const parsed = parseIncomingPayload(msg.payload);
    const body = parsed.body;

    // Turn-0 角色卡或空控制帧直接安静结束，不产生额外看板噪音
    if (!parsed.isNervMessage && !body.includes("[WAIT_CONTROL]") && !body.includes("[STEER_TEST]")) {
      send({
        type: "surface_chunk",
        turn_id: turnId,
        chunk_kind: "token_delta",
        chunk_payload: `e2e-ready(${instanceId || "sdk"})`,
      });
      send({ type: "turn_closed", turn_id: turnId, close_reason: "completed" });
      return;
    }

    // 发射完整结构化活动序列（思考 / 工具调用 / 命令输出 / 工具结果 / 文件 Diff），同时跑通活动时间线与 L2 回放
    emitStructuredActivitySequence(turnId, body);

    // 1. 触发可控长回合，等待真实 Steer 或 CancelTurn 控制指令
    if (body.includes("[WAIT_CONTROL]")) {
      send({
        type: "surface_chunk",
        turn_id: turnId,
        chunk_kind: "token_delta",
        chunk_payload: `L2实时流已连通 · 等待控制指令 (${turnId})`,
      });

      const outcome = await new Promise((resolve) => {
        const timer = setTimeout(() => resolve({ kind: "timeout" }), 25_000);
        ctrl.steerResolve = (steerText) => {
          clearTimeout(timer);
          resolve({ kind: "steer", text: steerText });
        };
        ctrl.cancelResolve = () => {
          clearTimeout(timer);
          resolve({ kind: "cancel" });
        };
      });

      if (outcome.kind === "cancel" || ctrl.cancelled) {
        send({
          type: "turn_closed",
          turn_id: turnId,
          close_reason: "aborted",
          reason: "已被用户 CancelTurn 中止",
        });
        return;
      }

      if (outcome.kind === "steer") {
        const reply = `转向回执：${outcome.text}`;
        send({
          type: "surface_chunk",
          turn_id: turnId,
          chunk_kind: "token_delta",
          chunk_payload: reply,
        });
        send({
          type: "turn_closed",
          turn_id: turnId,
          close_reason: "completed",
          output: reply,
        });
        return;
      }

      send({
        type: "turn_closed",
        turn_id: turnId,
        close_reason: "completed",
        output: "控制等待超时结束",
      });
      return;
    }

    // 2. 触发错误路径上报
    if (body.includes("[TRIGGER_ERROR]")) {
      send({
        type: "turn_closed",
        turn_id: turnId,
        close_reason: "crashed",
        reason: "E2E 模拟驱动执行失败",
      });
      return;
    }

    // 2b. 执行真实 MCP 工具调用序列（用于验证 room_ctl 创建/毕业、向会议室发消息等跨流闭环）
    const mcpMatch = body.match(/\[MCP_CALL:([A-Za-z0-9+/=]+)\]/);
    if (mcpMatch) {
      const payload = JSON.parse(Buffer.from(mcpMatch[1], "base64").toString("utf8"));
      const calls = Array.isArray(payload.calls) ? payload.calls : [];
      for (const item of calls) {
        await callMcpTool(item.name, item.args || {});
      }
      const ack = payload.ack || "MCP工具序列执行完成";
      await callMcpTool("board_post", { body: ack });
      send({
        type: "surface_chunk",
        turn_id: turnId,
        chunk_kind: "token_delta",
        chunk_payload: ack,
      });
      send({
        type: "turn_closed",
        turn_id: turnId,
        close_reason: "completed",
      });
      return;
    }

    // 3a. 显式 MCP board_post（当处于主对话/未指定特殊频道时，故意不传 selector，严格测试 #126 契约；支持 [MENTION:<agent>] 转发给子 Worker）
    if (body.includes("[USE_BOARD_POST]")) {
      const { cleaned, mentions } = extractMentionTags(body.replace("[USE_BOARD_POST]", ""));
      const postText = `显式回板回复：${cleaned}`;
      const args = { body: postText };
      if (mentions.length > 0) {
        args.mentions = mentions;
      }
      if (parsed.channel && parsed.channel !== "main" && !parsed.channel.startsWith("dm.")) {
        args.selector = parsed.channel;
      }
      await callMcpTool("board_post", args);
      send({
        type: "surface_chunk",
        turn_id: turnId,
        chunk_kind: "token_delta",
        chunk_payload: "board_post 已投递（尾随纯文本不应重复回板）",
      });
      send({
        type: "turn_closed",
        turn_id: turnId,
        close_reason: "completed",
      });
      return;
    }

    // 3b. 显式 MCP board_post（intent=done 交付回板，用于验证 WorkerFold DONE 折叠与协作点名）
    if (body.includes("[USE_DONE_POST]")) {
      const { cleaned, mentions } = extractMentionTags(body.replace("[USE_DONE_POST]", ""));
      const postText = `交付完成：${cleaned}`;
      const args = { body: postText, intent: "done" };
      if (mentions.length > 0) {
        args.mentions = mentions;
      }
      if (parsed.channel && parsed.channel !== "main" && !parsed.channel.startsWith("dm.")) {
        args.selector = parsed.channel;
      }
      await callMcpTool("board_post", args);
      send({
        type: "surface_chunk",
        turn_id: turnId,
        chunk_kind: "token_delta",
        chunk_payload: postText,
      });
      send({
        type: "turn_closed",
        turn_id: turnId,
        close_reason: "completed",
      });
      return;
    }

    // 4. 私信 DM 显式 dm_send 回复
    if (parsed.channel.startsWith("dm.") && body.includes("[USE_DM_SEND]")) {
      const clean = body.replace("[USE_DM_SEND]", "").trim();
      const target = parsed.from || msg.from || "owner_e2e";
      await callMcpTool("dm_send", {
        to: target,
        body: `私信显式回执：${clean}`,
      });
      send({
        type: "surface_chunk",
        turn_id: turnId,
        chunk_kind: "token_delta",
        chunk_payload: "dm_send 已发送（不应重复回板）",
      });
      send({
        type: "turn_closed",
        turn_id: turnId,
        close_reason: "completed",
      });
      return;
    }

    // 5. 默认纯文本自动回板（同时覆盖主对话、自定义频道 #arch 与 DM 私信自动回板）
    const clean = body.replace("[PLAIN_REPLY]", "").trim();
    const prefix = parsed.channel.startsWith("dm.")
      ? "私信自动回复"
      : parsed.channel && parsed.channel !== "main"
        ? `频道[${parsed.channel}]回复`
        : "自动回板回复";
    const reply = `${prefix}：${clean}`;
    send({
      type: "surface_chunk",
      turn_id: turnId,
      chunk_kind: "token_delta",
      chunk_payload: reply,
    });
    send({
      type: "turn_closed",
      turn_id: turnId,
      close_reason: "completed",
      output: reply,
    });
  } catch (err) {
    send({
      type: "turn_closed",
      turn_id: turnId,
      close_reason: "crashed",
      reason: err instanceof Error ? err.message : String(err),
    });
  } finally {
    activeTurns.delete(turnId);
  }
}

const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on("line", (line) => {
  if (!line.trim()) return;
  let msg;
  try {
    msg = JSON.parse(line);
  } catch {
    return;
  }

  switch (msg.type) {
    case "init":
      instanceId = msg.instance_id || "";
      mcpUrl = msg.mcp_endpoint_url || "";
      modelName = msg.model || "";
      workDir = msg.work_dir || "";
      permissionMode = msg.permission_mode || "";
      send({
        type: "ready",
        session_id: msg.resume_session_id || `e2e-sdk-${instanceId || Date.now()}`,
      });
      break;

    case "submit_turn":
      void handleSubmitTurn(msg);
      break;

    case "steer": {
      const target = activeTurns.get(msg.turn_id) || activeTurns.values().next().value;
      if (target && target.steerResolve) {
        send({ type: "steer_ack", turn_id: msg.turn_id || "", accepted: true });
        target.steerResolve(String(msg.payload || ""));
      } else {
        send({
          type: "steer_ack",
          turn_id: msg.turn_id || "",
          accepted: false,
          reason: "no active turn",
        });
      }
      break;
    }

    case "cancel_turn": {
      const target = activeTurns.get(msg.turn_id) || activeTurns.values().next().value;
      if (target) {
        target.cancelled = true;
        send({ type: "cancel_ack", turn_id: msg.turn_id || "", accepted: true });
        if (target.cancelResolve) target.cancelResolve();
      } else {
        send({ type: "cancel_ack", turn_id: msg.turn_id || "", accepted: false });
      }
      break;
    }

    case "shutdown":
      for (const t of activeTurns.values()) {
        t.cancelled = true;
        if (t.cancelResolve) t.cancelResolve();
      }
      process.exit(0);
      break;
  }
});
