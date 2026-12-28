// 轻量本地单域反向代理：完全复刻生产 nginx 路由规则。
// /tcb、/tcb/* 与 6 个 TCB 签字/Passkey 最小面 RPC 转发到 tcb_listen，其余（含长连接 SSE/Connect 流）转发到主 listen。

import http from "node:http";

export const TCB_RPC_PATHS = new Set([
  "/nerv.v1.InboxService/GetCard",
  "/nerv.v1.InboxService/DecideCard",
  "/nerv.v1.InboxService/GetNativePayload",
  "/nerv.v1.FederationService/SignProposal",
  "/nerv.v1alpha1.DeviceAuthService/BeginWebAuthnRegister",
  "/nerv.v1alpha1.DeviceAuthService/FinishWebAuthnRegister",
]);

/** 判断请求路径是否应分流至独立 TCB 监听器。 */
export function isTcbRoute(urlPath) {
  const pathname = (urlPath || "/").split("?")[0];
  if (pathname === "/tcb" || pathname.startsWith("/tcb/")) {
    return true;
  }
  return TCB_RPC_PATHS.has(pathname);
}

/**
 * 启动单域反向代理，返回 { port, baseUrl, close }。
 * 保持原生流式转发（零响应缓冲），兼容 WatchMeshSummary / TailScope / WatchSurfaceDetail 等长连接。
 */
export async function startSingleDomainReverseProxy({
  listenPort,
  tcbListenPort,
  host = "127.0.0.1",
  proxyPort = 0,
}) {
  const activeSockets = new Set();

  const server = http.createServer((clientReq, clientRes) => {
    clientReq.setTimeout(0);
    clientRes.setTimeout(0);

    const routeToTcb = isTcbRoute(clientReq.url);
    const targetPort = routeToTcb ? tcbListenPort : listenPort;

    const headers = { ...clientReq.headers };
    // 透传客户端原有 X-Forwarded-Proto（若未提供则按当前明文监听标 http），确保 Cookie Secure 与来源识别与 nginx 一致
    if (!headers["x-forwarded-proto"]) {
      headers["x-forwarded-proto"] = "http";
    }
    if (!headers["x-forwarded-host"] && headers.host) {
      headers["x-forwarded-host"] = headers.host;
    }
    const remoteIp = clientReq.socket.remoteAddress || "127.0.0.1";
    headers["x-real-ip"] = headers["x-real-ip"] || remoteIp;
    headers["x-forwarded-for"] = headers["x-forwarded-for"]
      ? `${headers["x-forwarded-for"]}, ${remoteIp}`
      : remoteIp;

    const upstreamReq = http.request(
      {
        hostname: "127.0.0.1",
        port: targetPort,
        method: clientReq.method,
        path: clientReq.url,
        headers,
      },
      (upstreamRes) => {
        clientRes.writeHead(upstreamRes.statusCode || 502, upstreamRes.headers);
        clientRes.flushHeaders();
        upstreamRes.pipe(clientRes);
      },
    );

    upstreamReq.setTimeout(0);
    upstreamReq.on("error", (err) => {
      if (!clientRes.headersSent) {
        clientRes.writeHead(502, { "content-type": "text/plain; charset=utf-8" });
        clientRes.end(`reverse proxy upstream error: ${err.message}\n`);
      } else {
        clientRes.destroy(err);
      }
    });

    clientReq.on("aborted", () => upstreamReq.destroy());
    clientRes.on("close", () => {
      if (!clientRes.writableEnded) upstreamReq.destroy();
    });

    clientReq.pipe(upstreamReq);
  });

  server.on("connection", (sock) => {
    activeSockets.add(sock);
    sock.on("close", () => activeSockets.delete(sock));
  });

  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(proxyPort, host, resolve);
  });

  const addr = server.address();
  const boundPort = typeof addr === "object" && addr ? addr.port : proxyPort;
  const baseUrl = `http://${host}:${boundPort}`;

  return {
    host,
    port: boundPort,
    baseUrl,
    async close() {
      for (const sock of activeSockets) {
        sock.destroy();
      }
      await new Promise((resolve) => server.close(() => resolve()));
    },
  };
}
