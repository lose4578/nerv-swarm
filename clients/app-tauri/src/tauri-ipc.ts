// Tauri v2 原生 IPC 类型安全封装与浏览器预览降级直连层（零第三方依赖）。
// 1. Tauri 运行时：直调 Rust 侧 5 个核心 IPC 命令与托盘/端点事件监听；
// 2. 浏览器预览模式：自动降级直连 nerv-swarm HTTP/JSON API（GET /healthz、GET /v1/status、POST /v1/swarms/{id}/stop）。

import { createNervClient } from "@nerv/api-client";

export const DEFAULT_LOCAL_ENDPOINT = "http://127.0.0.1:7620";

export interface EndpointStatus {
  readonly endpoint_url: string;
  readonly endpoint_epoch: number;
  readonly committed_seq: number;
  readonly mode: string;
  readonly is_https: boolean;
  readonly is_loopback: boolean;
}

export interface DesktopStatus {
  readonly os: string;
  readonly arch: string;
  readonly version: string;
  readonly endpoint: EndpointStatus;
  readonly remote_hint: string;
}

export interface DiscoveredEndpoint {
  readonly endpoint_url: string;
  readonly source: string;
  readonly addr_file?: string | null;
}

export interface DaemonProbeResult {
  readonly reachable: boolean;
  readonly endpoint_url: string;
  readonly version: string;
  readonly node_id: string;
  readonly active_swarms: number;
  readonly total_swarms: number;
  readonly latency_ms: number;
  readonly error?: string | null;
}

export interface StopSwarmResult {
  readonly endpoint_url: string;
  readonly swarm_id: string;
  readonly status: string;
  readonly title?: string | null;
}

export interface TauriGlobalBridge {
  core?: {
    invoke: <T>(cmd: string, args?: Record<string, unknown>) => Promise<T>;
  };
  event?: {
    listen: <T>(
      event: string,
      handler: (ev: { payload: T }) => void,
    ) => Promise<() => void>;
  };
}

interface TauriInternals {
  invoke?: <T>(cmd: string, args?: Record<string, unknown>) => Promise<T>;
}

function resolveInvoke():
  | (<T>(cmd: string, args?: Record<string, unknown>) => Promise<T>)
  | null {
  const g = globalThis as unknown as {
    __TAURI__?: TauriGlobalBridge;
    __TAURI_INTERNALS__?: TauriInternals;
  };
  if (typeof g.__TAURI__?.core?.invoke === "function") {
    return g.__TAURI__.core.invoke;
  }
  if (typeof g.__TAURI_INTERNALS__?.invoke === "function") {
    return g.__TAURI_INTERNALS__.invoke;
  }
  return null;
}

export function isTauriRuntime(): boolean {
  return resolveInvoke() !== null;
}

export async function invokeTauri<T>(
  cmd: string,
  args?: Record<string, unknown>,
): Promise<T> {
  const fn = resolveInvoke();
  if (!fn) {
    throw new Error(`当前不在 Tauri 原生运行时中，无法调用命令：${cmd}`);
  }
  return fn<T>(cmd, args);
}

export async function listenTrayAction(
  handler: (action: string) => void,
): Promise<(() => void) | null> {
  const g = globalThis as unknown as { __TAURI__?: TauriGlobalBridge };
  const listen = g.__TAURI__?.event?.listen;
  if (typeof listen !== "function") {
    return null;
  }
  return listen<string>("nerv://tray-action", (ev) => {
    handler(ev.payload);
  });
}

export async function listenEndpointChanged(
  handler: (endpointUrl: string) => void,
): Promise<(() => void) | null> {
  const g = globalThis as unknown as { __TAURI__?: TauriGlobalBridge };
  const listen = g.__TAURI__?.event?.listen;
  if (typeof listen !== "function") {
    return null;
  }
  return listen<string>("nerv://endpoint-changed", (ev) => {
    handler(ev.payload);
  });
}

/** 强类型封装 Rust 侧 5 个 Tauri v2 IPC 命令。 */
export const tauriCommands = {
  getDesktopStatus: () => invokeTauri<DesktopStatus>("get_desktop_status"),
  discoverLocalEndpoint: () => invokeTauri<DiscoveredEndpoint>("discover_local_endpoint"),
  configureEndpoint: (endpoint: string, expectedEpoch?: number) =>
    invokeTauri<EndpointStatus>("configure_endpoint", {
      endpoint,
      expectedEpoch: expectedEpoch ?? null,
    }),
  probeDaemon: (endpoint?: string, authToken?: string) =>
    invokeTauri<DaemonProbeResult>("probe_daemon", {
      endpoint: endpoint?.trim() ? endpoint.trim() : null,
      authToken: authToken?.trim() ? authToken.trim() : null,
    }),
  stopSwarm: (swarmId: string, authToken?: string) =>
    invokeTauri<StopSwarmResult>("stop_swarm", {
      swarmId,
      authToken: authToken?.trim() ? authToken.trim() : null,
    }),
};

export function normalizeEndpointUrl(raw: string): string {
  const trimmed = raw.trim().replace(/\/+$/, "");
  if (!trimmed) {
    throw new Error("端点地址不能为空");
  }
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch (err) {
    throw new Error(`端点 URL 非法：${err instanceof Error ? err.message : String(err)}`);
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw new Error(`仅支持 http/https 协议，实际为 ${parsed.protocol}`);
  }
  if (parsed.search || parsed.hash) {
    throw new Error("基础端点 URL 不得包含查询参数或片段");
  }
  return trimmed;
}

function isLoopbackHost(hostname: string): boolean {
  const h = hostname.toLowerCase();
  return (
    h === "localhost" ||
    h === "127.0.0.1" ||
    h === "::1" ||
    h === "[::1]" ||
    h.endsWith(".localhost") ||
    /^127\.\d+\.\d+\.\d+$/.test(h)
  );
}

function isTailscaleHost(hostname: string): boolean {
  const h = hostname.toLowerCase();
  if (h.endsWith(".ts.net")) return true;
  const m = h.match(/^100\.(\d+)\.\d+\.\d+$/);
  if (!m) return false;
  const second = Number(m[1]);
  return second >= 64 && second <= 127;
}

function classifyEndpointLocal(
  rawUrl: string,
  epoch: number,
  committedSeq: number,
): EndpointStatus {
  const normalized = normalizeEndpointUrl(rawUrl);
  const parsed = new URL(normalized);
  const loopback = isLoopbackHost(parsed.hostname);
  const mode = loopback
    ? "local"
    : isTailscaleHost(parsed.hostname)
      ? "tailscale"
      : "remote";
  return {
    endpoint_url: normalized,
    endpoint_epoch: epoch,
    committed_seq: committedSeq,
    mode,
    is_https: parsed.protocol === "https:",
    is_loopback: loopback,
  };
}

/** 浏览器直接预览时的统一桥接接口（Tauri 运行时走原生 IPC，非 Tauri 优雅降级直连 fetch）。 */
export interface DesktopBridge {
  readonly isNative: () => boolean;
  readonly getDesktopStatus: () => Promise<DesktopStatus>;
  readonly discoverLocalEndpoint: () => Promise<DiscoveredEndpoint>;
  readonly configureEndpoint: (
    endpoint: string,
    expectedEpoch?: number,
  ) => Promise<EndpointStatus>;
  readonly probeDaemon: (
    endpoint?: string,
    authToken?: string,
  ) => Promise<DaemonProbeResult>;
  readonly stopSwarm: (
    swarmId: string,
    authToken?: string,
  ) => Promise<StopSwarmResult>;
}

export function createDesktopBridge(opts?: {
  readonly defaultEndpoint?: string;
  readonly fetch?: typeof globalThis.fetch;
}): DesktopBridge {
  let browserEndpoint = opts?.defaultEndpoint?.trim().replace(/\/+$/, "") || DEFAULT_LOCAL_ENDPOINT;
  let browserEpoch = 0;
  let browserMaxSeenEpoch = 0;
  let browserCommittedSeq = 0;

  const resolveFetch = (): typeof globalThis.fetch => {
    const fn = opts?.fetch ?? globalThis.fetch;
    if (typeof fn !== "function") {
      throw new Error("当前运行时缺少可用的 fetch 实现");
    }
    return opts?.fetch ? fn : fn.bind(globalThis);
  };

  return {
    isNative: () => isTauriRuntime(),

    getDesktopStatus: async () => {
      if (isTauriRuntime()) {
        return tauriCommands.getDesktopStatus();
      }
      return {
        os: "browser",
        arch: "web",
        version: "0.1.5",
        endpoint: classifyEndpointLocal(
          browserEndpoint,
          Math.max(browserEpoch, browserMaxSeenEpoch),
          browserCommittedSeq,
        ),
        remote_hint: "",
      };
    },

    discoverLocalEndpoint: async () => {
      if (isTauriRuntime()) {
        return tauriCommands.discoverLocalEndpoint();
      }
      return {
        endpoint_url: browserEndpoint || DEFAULT_LOCAL_ENDPOINT,
        source: "default",
        addr_file: null,
      };
    },

    configureEndpoint: async (endpoint: string, expectedEpoch?: number) => {
      if (isTauriRuntime()) {
        return tauriCommands.configureEndpoint(endpoint, expectedEpoch);
      }
      const floor = Math.max(browserEpoch, browserMaxSeenEpoch);
      if (typeof expectedEpoch === "number") {
        if (expectedEpoch < floor) {
          throw new Error(
            `过期的端点切换代次（收到 ${expectedEpoch}，当前水位已为 ${floor}）`,
          );
        }
        browserMaxSeenEpoch = Math.max(browserMaxSeenEpoch, expectedEpoch);
      }
      const normalized = normalizeEndpointUrl(endpoint);
      const appliedEpoch =
        typeof expectedEpoch === "number" ? expectedEpoch : floor + 1;
      browserEpoch = appliedEpoch;
      browserMaxSeenEpoch = Math.max(browserMaxSeenEpoch, appliedEpoch);
      browserEndpoint = normalized;
      browserCommittedSeq += 1;
      return classifyEndpointLocal(normalized, appliedEpoch, browserCommittedSeq);
    },

    probeDaemon: async (endpoint?: string, authToken?: string) => {
      if (isTauriRuntime()) {
        return tauriCommands.probeDaemon(endpoint, authToken);
      }
      const rawTarget = endpoint?.trim() || browserEndpoint || DEFAULT_LOCAL_ENDPOINT;
      let base: string;
      try {
        base = normalizeEndpointUrl(rawTarget);
      } catch (err) {
        return {
          reachable: false,
          endpoint_url: rawTarget,
          version: "",
          node_id: "",
          active_swarms: 0,
          total_swarms: 0,
          latency_ms: 0,
          error: err instanceof Error ? err.message : String(err),
        };
      }

      const fetchImpl = resolveFetch();
      const start = Date.now();
      let healthVersion = "";
      let healthNodeId = "";

      try {
        const hzRes = await fetchImpl(`${base}/healthz`, {
          method: "GET",
          headers: { Accept: "application/json" },
        });
        if (!hzRes.ok) {
          return {
            reachable: false,
            endpoint_url: base,
            version: "",
            node_id: "",
            active_swarms: 0,
            total_swarms: 0,
            latency_ms: Date.now() - start,
            error: `GET /healthz HTTP ${hzRes.status}`,
          };
        }
        const hzJson = (await hzRes.json().catch(() => ({}))) as {
          version?: string;
          node_id?: string;
        };
        healthVersion = typeof hzJson.version === "string" ? hzJson.version : "";
        healthNodeId = typeof hzJson.node_id === "string" ? hzJson.node_id : "";

        const headers: Record<string, string> = { Accept: "application/json" };
        const tok = authToken?.trim();
        if (tok) {
          headers.Authorization = `Bearer ${tok}`;
        }
        const stRes = await fetchImpl(`${base}/v1/status`, { method: "GET", headers });
        const latencyMs = Date.now() - start;

        if (!stRes.ok) {
          if (stRes.status === 401 || stRes.status === 403) {
            return {
              reachable: true,
              endpoint_url: base,
              version: healthVersion,
              node_id: healthNodeId,
              active_swarms: 0,
              total_swarms: 0,
              latency_ms: latencyMs,
              error: `HTTP ${stRes.status}：服务端需要 Bearer Token 鉴权`,
            };
          }
          return {
            reachable: false,
            endpoint_url: base,
            version: healthVersion,
            node_id: healthNodeId,
            active_swarms: 0,
            total_swarms: 0,
            latency_ms: latencyMs,
            error: `GET /v1/status HTTP ${stRes.status}`,
          };
        }

        const stJson = (await stRes.json()) as {
          version?: string;
          node_id?: string;
          active_swarms?: number;
          total_swarms?: number;
        };
        return {
          reachable: true,
          endpoint_url: base,
          version: stJson.version || healthVersion,
          node_id: stJson.node_id || healthNodeId,
          active_swarms: Number(stJson.active_swarms ?? 0),
          total_swarms: Number(stJson.total_swarms ?? 0),
          latency_ms: latencyMs,
          error: null,
        };
      } catch (err) {
        return {
          reachable: false,
          endpoint_url: base,
          version: healthVersion,
          node_id: healthNodeId,
          active_swarms: 0,
          total_swarms: 0,
          latency_ms: Date.now() - start,
          error: err instanceof Error ? err.message : String(err),
        };
      }
    },

    stopSwarm: async (swarmId: string, authToken?: string) => {
      if (isTauriRuntime()) {
        return tauriCommands.stopSwarm(swarmId, authToken);
      }
      const trimmedId = swarmId.trim();
      if (!trimmedId) {
        throw new Error("蜂群 ID 不能为空");
      }
      const client = createNervClient({
        baseUrl: browserEndpoint,
        token: authToken?.trim() || undefined,
        fetch: resolveFetch(),
      });
      const res = await client.stopSwarm(trimmedId);
      return {
        endpoint_url: browserEndpoint,
        swarm_id: res.swarm.id || trimmedId,
        status: res.swarm.status || "stopped",
        title: res.swarm.title || null,
      };
    },
  };
}
