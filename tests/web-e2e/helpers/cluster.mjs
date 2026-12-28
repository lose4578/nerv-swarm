// 真实多节点 nervd 测试集群编排器：
// - 启动真实编译的 nervd hub（--nats-tls + --bootstrap-token + 独立 --tcb-listen + 内嵌 Web Console/TCB）；
// - 启动本地单域反向代理（完全复刻生产 nginx /tcb/* 与 6 个 TCB RPC 分流规则）；
// - 通过真实 Join Token + NATS LeafNode TLS 启动真实 nervd node（挂载隔离目录树、真实能力探测与可控真实 SDK Worker 子进程）；
// - 通过在线登记的 Ed25519 设备密钥经真实 TCB DecideCard 将 Worker Node 审批至 ACTIVE 态。

import { spawn } from "node:child_process";
import crypto from "node:crypto";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { prepareNodeSandbox } from "./fake-cli-stubs.mjs";
import { startSingleDomainReverseProxy } from "./reverse-proxy.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
export const REPO_ROOT = path.resolve(__dirname, "..", "..", "..");
export const NERVD_BIN = path.join(REPO_ROOT, "bin", "nervd");
export const E2E_SDK_WORKER = path.join(__dirname, "..", "worker", "e2e-sdk-worker.mjs");

async function allocateFreePort(host = "127.0.0.1") {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.once("error", reject);
    srv.listen(0, host, () => {
      const addr = srv.address();
      const port = typeof addr === "object" && addr ? addr.port : 0;
      srv.close((err) => (err ? reject(err) : resolve(port)));
    });
  });
}

async function waitUntil(desc, fn, timeoutMs = 25_000, intervalMs = 150) {
  const deadline = Date.now() + timeoutMs;
  let lastErr;
  while (Date.now() < deadline) {
    try {
      const val = await fn();
      if (val) return val;
    } catch (err) {
      lastErr = err;
    }
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  throw new Error(
    `等待超时(${timeoutMs}ms): ${desc}${lastErr ? ` (最后错误: ${lastErr instanceof Error ? lastErr.message : String(lastErr)})` : ""}`,
  );
}

/** 从 Node crypto Ed25519 公钥提取原始 32 字节裸公钥（剥离 12 字节 SPKI 头）。 */
export function generateEd25519RawKeyPair() {
  const { publicKey, privateKey } = crypto.generateKeyPairSync("ed25519");
  const spki = publicKey.export({ format: "der", type: "spki" });
  const rawPub = spki.subarray(spki.length - 32);
  return {
    publicKey,
    privateKey,
    rawPublicKey: rawPub,
    publicKeyHex: rawPub.toString("hex"),
    publicKeyBase64: rawPub.toString("base64"),
  };
}

/** 对 ConnectRPC JSON 端点发起真实 HTTP POST 请求。 */
async function connectJsonPost(baseUrl, procedurePath, body, extraHeaders = {}, signal = undefined) {
  const res = await fetch(`${baseUrl}${procedurePath}`, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      ...extraHeaders,
    },
    body: JSON.stringify(body),
    ...(signal ? { signal } : {}),
  });
  const text = await res.text();
  let json = null;
  try {
    json = text ? JSON.parse(text) : {};
  } catch {
    json = null;
  }
  if (!res.ok) {
    throw new Error(`RPC ${procedurePath} HTTP ${res.status}: ${text}`);
  }
  return { status: res.status, headers: res.headers, body: json };
}

function attachProcessLogs(proc, label, logSink) {
  const onData = (streamName) => (chunk) => {
    const lines = chunk.toString("utf8").split(/\r?\n/).filter(Boolean);
    for (const line of lines) {
      logSink.push(`[${label}:${streamName}] ${line}`);
      if (logSink.length > 400) logSink.shift();
    }
  };
  proc.stdout?.on("data", onData("out"));
  proc.stderr?.on("data", onData("err"));
}

async function stopChild(proc) {
  if (!proc || proc.exitCode !== null || proc.killed) return;
  proc.kill("SIGTERM");
  await new Promise((resolve) => {
    const t = setTimeout(() => {
      if (proc.exitCode === null) proc.kill("SIGKILL");
      resolve();
    }, 5_000);
    proc.once("exit", () => {
      clearTimeout(t);
      resolve();
    });
  });
}

/**
 * 启动一套完全真实的本地多节点集群（1 Hub + 1 Worker Node over NATS LeafNode TLS + 1 单域反代）。
 */
export async function startRealCluster(opts = {}) {
  if (!fs.existsSync(NERVD_BIN)) {
    throw new Error(`未找到编译产物 ${NERVD_BIN}，请先运行 make build`);
  }
  fs.chmodSync(E2E_SDK_WORKER, 0o755);

  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), "nerv-web-e2e-"));
  const hubDataDir = path.join(tmpRoot, "hub-data");
  const nodeDataDir = path.join(tmpRoot, "node-data");
  fs.mkdirSync(hubDataDir, { recursive: true });
  fs.mkdirSync(nodeDataDir, { recursive: true });

  const sandbox = prepareNodeSandbox(tmpRoot);
  const logs = [];

  const [
    proxyPort,
    hubListenPort,
    hubTcbPort,
    hubNatsPort,
    hubLeafPort,
    nodeListenPort,
    nodeNatsPort,
    nodeMcpPort,
  ] = await Promise.all([
    allocateFreePort(),
    allocateFreePort(),
    allocateFreePort(),
    allocateFreePort(),
    allocateFreePort(),
    allocateFreePort(),
    allocateFreePort(),
    allocateFreePort(),
  ]);

  const authorityId = opts.authorityId || "hub-web-e2e";
  const authorityName = opts.authorityName || "Nerv Web E2E Hub";
  const ownerId = opts.ownerId || "owner_e2e";
  const hubNodeId = opts.hubNodeId || "hub-e2e-main";
  const workerNodeId = opts.workerNodeId || "worker-e2e-1";
  const bootstrapToken =
    opts.bootstrapToken || `nbt_e2e_${crypto.randomBytes(16).toString("hex")}`;
  const baseUrl = `http://127.0.0.1:${proxyPort}`;

  let proxy = null;
  let hubProc = null;
  let nodeProc = null;
  let adminCookieHeader = "";

  // 停机前主动优雅回收所有存活 Agent（触发 CloseTerminateOwned），防止独立 holder 与 SDK Worker 进程残留。
  const teardownLiveAgents = async () => {
    if (!adminCookieHeader || !hubProc || hubProc.exitCode !== null || !nodeProc || nodeProc.exitCode !== null) {
      return;
    }
    try {
      const liveAgentIds = [];
      let pageToken = "";
      for (let page = 0; page < 10; page++) {
        const listRes = await connectJsonPost(
          baseUrl,
          "/nerv.v1.SwarmService/ListAgents",
          { pageSize: 200, ...(pageToken ? { pageToken } : {}) },
          { cookie: adminCookieHeader },
          AbortSignal.timeout(5_000),
        );
        const agents = Array.isArray(listRes.body?.agents) ? listRes.body.agents : [];
        for (const ag of agents) {
          if (ag?.agentId && ag.runtimeState !== "RUNTIME_STATE_DEAD") {
            liveAgentIds.push(ag.agentId);
          }
        }
        pageToken = listRes.body?.nextPageToken || "";
        if (!pageToken) break;
      }
      if (liveAgentIds.length === 0) return;
      await Promise.allSettled(
        liveAgentIds.map((agentId) =>
          connectJsonPost(
            baseUrl,
            "/nerv.v1.SwarmService/ControlAgent",
            {
              opKey: {
                issuer: authorityId,
                subjectId: ownerId,
                targetScope: `${authorityId}/agent/${agentId}`,
                opId: `e2e-cleanup-kill-${crypto.randomBytes(6).toString("hex")}`,
              },
              agentId,
              action: "AGENT_CONTROL_ACTION_KILL",
              reason: "E2E 集群清理主动终止存活 Agent",
            },
            { cookie: adminCookieHeader },
            AbortSignal.timeout(5_000),
          ),
        ),
      );
    } catch {
      // 集群异常中断时忽略 RPC 清理错误，确保后续进程停止与临时目录回收继续执行。
    }
  };

  const cleanup = async () => {
    await teardownLiveAgents();
    await stopChild(nodeProc);
    await stopChild(hubProc);
    if (proxy) {
      await proxy.close();
    }
    fs.rmSync(tmpRoot, { recursive: true, force: true });
  };

  try {
    // 1. 启动单域反向代理（提前绑定确定端口，供 Hub 配置 console-origin 与 tcb-origin）
    proxy = await startSingleDomainReverseProxy({
      proxyPort,
      listenPort: hubListenPort,
      tcbListenPort: hubTcbPort,
    });

    // 2. 启动真实编译的 nervd hub（启用 --nats-tls、--bootstrap-token、独立 --tcb-listen、内嵌前端）
    const hubArgs = [
      "hub",
      "--data-dir",
      hubDataDir,
      "--listen",
      `127.0.0.1:${hubListenPort}`,
      "--tcb-listen",
      `127.0.0.1:${hubTcbPort}`,
      "--nats-listen",
      `127.0.0.1:${hubNatsPort}`,
      "--leaf-listen",
      `127.0.0.1:${hubLeafPort}`,
      "--nats-tls",
      "--authority-id",
      authorityId,
      "--authority-name",
      authorityName,
      "--node-id",
      hubNodeId,
      "--owner-id",
      ownerId,
      "--bootstrap-token",
      bootstrapToken,
      "--local-trust-only=false",
      "--trust-identity-headers=false",
      "--console-origin",
      baseUrl,
      "--tcb-origin",
      baseUrl,
      "--allowed-origins",
      baseUrl,
    ];
    hubProc = spawn(NERVD_BIN, hubArgs, {
      env: {
        ...process.env,
        HOME: hubDataDir,
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    attachProcessLogs(hubProc, "hub", logs);

    await waitUntil("Hub /healthz 就绪", async () => {
      if (hubProc.exitCode !== null) {
        throw new Error(`nervd hub 提前退出 code=${hubProc.exitCode}\n${logs.join("\n")}`);
      }
      const res = await fetch(`${baseUrl}/healthz`);
      return res.ok;
    });

    // 3. 通过真实 POST /auth/login 获取管理员会话 Cookie（仅用于集群初始化入网）
    const loginRes = await fetch(`${baseUrl}/auth/login`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ token: bootstrapToken }),
    });
    if (!loginRes.ok) {
      throw new Error(`集群初始化登录失败 HTTP ${loginRes.status}: ${await loginRes.text()}`);
    }
    const setCookie = loginRes.headers.get("set-cookie") || "";
    const cookieMatch = setCookie.match(/nerv_session=([^;]+)/);
    if (!cookieMatch) {
      throw new Error(`登录响应缺少 nerv_session Cookie: ${setCookie}`);
    }
    adminCookieHeader = `nerv_session=${cookieMatch[1]}`;

    const mkOpKey = (targetScope, prefix) => ({
      issuer: authorityId,
      subjectId: ownerId,
      targetScope,
      opId: `${prefix}-${crypto.randomBytes(6).toString("hex")}`,
    });

    // 4. 签发真实一次性 Join Token，启动真实 nervd node 经 NATS LeafNode TLS 入网
    const jtRes = await connectJsonPost(
      baseUrl,
      "/nerv.v1alpha1.NodeJoinService/CreateJoinToken",
      {
        opKey: mkOpKey(`${authorityId}/mesh/join-token`, "jt-init"),
        ownerId,
        ttlSeconds: "900",
        suggestedNodeId: workerNodeId,
        suggestedTrack: "NODE_TRACK_USER_OWNED",
        hubEndpointHint: baseUrl,
      },
      { cookie: adminCookieHeader },
    );
    const joinToken = jtRes.body.joinToken;
    if (!joinToken || !joinToken.startsWith("njt_")) {
      throw new Error(`CreateJoinToken 返回异常: ${JSON.stringify(jtRes.body)}`);
    }

    const nodePathEnv = [
      sandbox.fakeBinDir,
      path.dirname(process.execPath),
      "/usr/local/bin",
      "/usr/bin",
      "/bin",
    ].join(":");

    const nodeArgs = [
      "node",
      "--data-dir",
      nodeDataDir,
      "--hub",
      baseUrl,
      "--join-token",
      joinToken,
      "--listen",
      `127.0.0.1:${nodeListenPort}`,
      "--mcp-listen",
      `127.0.0.1:${nodeMcpPort}`,
      "--nats-listen",
      `127.0.0.1:${nodeNatsPort}`,
      "--no-web",
      "--beacon-interval",
      "500ms",
    ];
    nodeProc = spawn(NERVD_BIN, nodeArgs, {
      env: {
        ...process.env,
        HOME: sandbox.homeDir,
        PATH: nodePathEnv,
        NERV_SDK_WORKER_BINARY: E2E_SDK_WORKER,
        NERV_HOLDER_BINARY: NERVD_BIN,
        // 禁止 E2E 派生独立 systemd user scope，防止测试异常退出后向宿主机泄漏持久进程。
        NERV_HOLDER_DISABLE_SYSTEMD: "1",
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    attachProcessLogs(nodeProc, "node", logs);

    // 确认 Node 已自动落盘 Hub TLS Root CA 并以 LeafNode TLS 上报 Beacon
    await waitUntil("Worker Node 经 TLS LeafNode 上报在线 Beacon", async () => {
      if (nodeProc.exitCode !== null) {
        throw new Error(`nervd node 提前退出 code=${nodeProc.exitCode}\n${logs.join("\n")}`);
      }
      const r = await connectJsonPost(
        baseUrl,
        "/nerv.v1.MeshService/GetNode",
        { nodeId: workerNodeId },
        { cookie: adminCookieHeader },
      );
      const n = r.body.node;
      return Boolean(n?.online && Array.isArray(n?.beacon?.harnesses) && n.beacon.harnesses.length >= 2);
    });

    // 校验节点确实以 TLS CA 入网
    const nodeCaPath = path.join(nodeDataDir, "hub-nats-ca.pem");
    if (!fs.existsSync(nodeCaPath)) {
      throw new Error(`Worker Node 未落盘 hub-nats-ca.pem（NATS LeafNode TLS 未生效）`);
    }

    // 等待能力矩阵落盘（至少包含 codex / claude / sdk）
    await waitUntil("Worker Node 能力矩阵写入完成", async () => {
      const r = await connectJsonPost(
        baseUrl,
        "/nerv.v1.DiagnosticService/ListCapabilityEvidence",
        { nodeId: workerNodeId },
        { cookie: adminCookieHeader },
      );
      return Array.isArray(r.body.items) && r.body.items.length >= 3;
    });

    // 5. 在线热登记临时 Ed25519 设备 → 发起 UpdateNodeState(ACTIVE) → 经 /tcb DecideCard 签名激活 Worker Node
    const devKey = generateEd25519RawKeyPair();
    const bootstrapDeviceId = "e2e-bootstrap-signer";
    await connectJsonPost(
      baseUrl,
      "/nerv.v1alpha1.DeviceAuthService/EnrollDevice",
      {
        opKey: mkOpKey(`${authorityId}/device/${bootstrapDeviceId}`, "enroll-init"),
        deviceId: bootstrapDeviceId,
        ownerId,
        publicKey: devKey.publicKeyBase64,
        label: "E2E 集群初始化签字设备",
      },
      { cookie: adminCookieHeader },
    );

    const updRes = await connectJsonPost(
      baseUrl,
      "/nerv.v1.MeshService/UpdateNodeState",
      {
        opKey: mkOpKey(`${authorityId}/node/${workerNodeId}`, "act-worker"),
        nodeId: workerNodeId,
        targetState: "NODE_LIFECYCLE_STATE_ACTIVE",
      },
      { cookie: adminCookieHeader },
    );
    const pendingCardId = updRes.body.pendingCardId;
    if (pendingCardId) {
      const cardRes = await connectJsonPost(
        baseUrl,
        "/nerv.v1.InboxService/GetCard",
        { cardId: pendingCardId },
        { cookie: adminCookieHeader },
      );
      const card = cardRes.body.card;
      const digestBytes = Buffer.from(card.actionDigest || "", "base64");
      const nonceBytes = Buffer.from(card.nonce || "", "base64");
      const signPayload = Buffer.concat([digestBytes, nonceBytes]);
      const sigBytes = crypto.sign(null, signPayload, devKey.privateKey);

      await connectJsonPost(
        baseUrl,
        "/nerv.v1.InboxService/DecideCard",
        {
          opKey: mkOpKey(`${authorityId}/card/${pendingCardId}`, "decide-worker"),
          cardId: pendingCardId,
          expectedCardRev: card.cardRev,
          actionDigest: card.actionDigest,
          decisionOptionId: "approve",
          presenceProof: {
            tier: "PRESENCE_TIER_DEVICE_BOUND",
            challengeNonce: card.nonce,
            actionDigest: card.actionDigest,
            deviceId: bootstrapDeviceId,
            deviceSignature: sigBytes.toString("base64"),
            signedAt: new Date().toISOString(),
          },
        },
        { cookie: adminCookieHeader },
      );
    }

    await waitUntil("Worker Node 进入 ACTIVE 状态", async () => {
      const r = await connectJsonPost(
        baseUrl,
        "/nerv.v1.MeshService/GetNode",
        { nodeId: workerNodeId },
        { cookie: adminCookieHeader },
      );
      return r.body.node?.state === "NODE_LIFECYCLE_STATE_ACTIVE";
    });

    // 提前等待节点模型目录探测就绪，避免首次打开抽屉命中空缓存
    await waitUntil("Worker Node 驱动模型目录就绪", async () => {
      const r = await connectJsonPost(
        baseUrl,
        "/nerv.v1alpha1.AgentLifecycleService/ListNodeHarnessModels",
        { nodeId: workerNodeId, refresh: false },
        { cookie: adminCookieHeader },
      );
      const installed = (r.body.harnesses || []).filter((h) => h.installed).map((h) => h.harness);
      return installed.includes("codex") && installed.includes("claude") && installed.includes("sdk");
    });

    return {
      baseUrl,
      proxyPort,
      hubListenPort,
      hubTcbPort,
      authorityId,
      authorityName,
      ownerId,
      hubNodeId,
      workerNodeId,
      bootstrapToken,
      adminCookieHeader,
      sandbox,
      logs,
      connectJsonPost: (procedurePath, body, headers = {}) =>
        connectJsonPost(baseUrl, procedurePath, body, { cookie: adminCookieHeader, ...headers }),
      stop: cleanup,
    };
  } catch (err) {
    await cleanup();
    const tail = logs.slice(-40).join("\n");
    throw new Error(
      `启动真实 nervd 测试集群失败: ${err instanceof Error ? err.message : String(err)}\n--- 进程日志 ---\n${tail}`,
    );
  }
}
