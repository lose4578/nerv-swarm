import { createClient, type Client, type Interceptor, type Transport } from "@connectrpc/connect";
import { createTransport } from "@connectrpc/connect/protocol-connect";
import type {
  UniversalClientFn,
  UniversalClientRequest,
  UniversalClientResponse,
} from "@connectrpc/connect/protocol";
import { CollabService } from "./gen/nerv/v1/collab_pb";
import { DiagnosticService } from "./gen/nerv/v1/diagnostic_pb";
import { FederationService } from "./gen/nerv/v1/federation_pb";
import { InboxService } from "./gen/nerv/v1/inbox_pb";
import { MeshService } from "./gen/nerv/v1/mesh_pb";
import { StreamService } from "./gen/nerv/v1/stream_pb";
import { SwarmService } from "./gen/nerv/v1/swarm_pb";

export interface NervTransportOptions {
  /** 权威网关根地址（例如 window.location.origin 或 https://hub.tailnet.ts.net）。 */
  baseUrl: string;
  /** 是否使用 Protobuf 二进制线格式；默认 false（Connect HTTP/JSON，便于零代理穿透与排障）。 */
  useBinaryFormat?: boolean;
  /** 可选自定义 fetch 实现（用于单元测试或受控宿主环境）。 */
  fetch?: typeof globalThis.fetch;
  /** 可选附加请求头（如本机调试凭据）。 */
  headers?: HeadersInit;
  /** 可选 ConnectRPC 拦截器链。 */
  interceptors?: Interceptor[];
  /** 可选默认超时（毫秒）。 */
  defaultTimeoutMs?: number;
}

/** 全量 Wave 1 v1 ConnectRPC 客户端集合（严格不含 Wave 2 v1alpha1 PreferenceService）。 */
export interface NervClients {
  readonly transport: Transport;
  readonly mesh: Client<typeof MeshService>;
  readonly swarm: Client<typeof SwarmService>;
  readonly collab: Client<typeof CollabService>;
  readonly inbox: Client<typeof InboxService>;
  readonly stream: Client<typeof StreamService>;
  readonly diagnostic: Client<typeof DiagnosticService>;
  readonly federation: Client<typeof FederationService>;
}

/** 基于标准 Fetch API 构造跨浏览器与 Node 24 通用的 ConnectRPC 传输客户端。 */
function createFetchHttpClient(
  fetchImpl: typeof globalThis.fetch,
  extraHeaders?: HeadersInit,
): UniversalClientFn {
  return async (req: UniversalClientRequest): Promise<UniversalClientResponse> => {
    const headers = new Headers(extraHeaders);
    req.header.forEach((value, key) => {
      headers.set(key, value);
    });

    let body: Uint8Array<ArrayBuffer> | undefined;
    if (req.body !== undefined) {
      const chunks: Uint8Array[] = [];
      let total = 0;
      for await (const chunk of req.body) {
        chunks.push(chunk);
        total += chunk.length;
      }
      body = new Uint8Array(new ArrayBuffer(total));
      let offset = 0;
      for (const chunk of chunks) {
        body.set(chunk, offset);
        offset += chunk.length;
      }
    }

    const res = await fetchImpl(req.url, {
      method: req.method,
      headers,
      body,
      signal: req.signal,
      credentials: "same-origin",
    });

    const responseBody: AsyncIterable<Uint8Array> = {
      async *[Symbol.asyncIterator]() {
        if (!res.body) return;
        const reader = res.body.getReader();
        try {
          while (true) {
            const { done, value } = await reader.read();
            if (done) break;
            if (value) yield value;
          }
        } finally {
          reader.releaseLock();
        }
      },
    };

    // Fetch API（浏览器与 Node Undici）会自动透明解压 HTTP Content-Encoding 响应体，
    // 解压后原始 content-encoding 与压缩态 content-length 均不再匹配解压流长度，
    // 需一并剔除（与官方 @connectrpc/connect-web 行为一致）。
    const responseHeaders = new Headers(res.headers);
    if (responseHeaders.has("content-encoding")) {
      responseHeaders.delete("content-encoding");
      responseHeaders.delete("content-length");
    }

    return {
      status: res.status,
      header: responseHeaders,
      body: responseBody,
      trailer: new Headers(),
    };
  };
}

/** 创建指向 nervd 单端口网关的 ConnectRPC Transport。 */
export function createNervTransport(options: NervTransportOptions): Transport {
  if (!options.baseUrl) {
    throw new Error("baseUrl 不能为空");
  }
  const fetchImpl = options.fetch ?? globalThis.fetch.bind(globalThis);
  return createTransport({
    httpClient: createFetchHttpClient(fetchImpl, options.headers),
    baseUrl: options.baseUrl.replace(/\/+$/, ""),
    useBinaryFormat: options.useBinaryFormat ?? false,
    interceptors: options.interceptors ?? [],
    acceptCompression: [],
    sendCompression: null,
    compressMinBytes: 1024,
    readMaxBytes: 0xffffffff,
    writeMaxBytes: 0xffffffff,
    defaultTimeoutMs: options.defaultTimeoutMs,
  });
}

function isTransport(x: NervTransportOptions | Transport): x is Transport {
  return typeof (x as Transport).unary === "function";
}

/** 创建全量 v1 ConnectRPC 客户端工厂（Mesh/Swarm/Collab/Inbox/Stream/Diagnostic/Federation）。 */
export function createNervClients(options: NervTransportOptions | Transport): NervClients {
  const transport = isTransport(options) ? options : createNervTransport(options);
  return {
    transport,
    mesh: createClient(MeshService, transport),
    swarm: createClient(SwarmService, transport),
    collab: createClient(CollabService, transport),
    inbox: createClient(InboxService, transport),
    stream: createClient(StreamService, transport),
    diagnostic: createClient(DiagnosticService, transport),
    federation: createClient(FederationService, transport),
  };
}

/** 专供 TCB 确认页使用的最小客户端工厂，仅暴露 InboxService，物理隔离其他服务与偏好接口。 */
export function createTcbInboxClient(
  options: NervTransportOptions | Transport,
): Client<typeof InboxService> {
  const transport = isTransport(options) ? options : createNervTransport(options);
  return createClient(InboxService, transport);
}
