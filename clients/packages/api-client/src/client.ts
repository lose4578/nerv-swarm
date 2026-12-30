// NERV vNext 纯标准库 HTTP/JSON + SSE 客户端（零第三方运行时依赖，浏览器与 Node v24 全兼容）。

import { parseApiErrorResponse } from "./errors";
import { openSSESubscription, type SSESubscription, type SubscribeSSEOptions } from "./sse";
import type {
  AgentDiffResponse,
  ArtifactMeta,
  ArtifactPayload,
  ChatRequest,
  ChatResponse,
  CloseRoomRequest,
  CreateForumThreadRequest,
  CreateRoomRequest,
  ForumThreadDetailResponse,
  ForumThreadResponse,
  GetAgentDiffParams,
  GetForumThreadParams,
  GetMessagesParams,
  GetRoomParams,
  GetSwarmParams,
  HealthzResponse,
  ListForumThreadsParams,
  ListForumThreadsResponse,
  ListRoomsParams,
  ListRoomsResponse,
  ListSwarmsParams,
  ListSwarmsResponse,
  MemorySearchResponse,
  MessagesResponse,
  PostForumReplyRequest,
  PostForumReplyResponse,
  PostRoomMessageRequest,
  PostRoomMessageResponse,
  ResolveEscalationResponse,
  RoomDetailResponse,
  RoomResponse,
  SearchMemoryParams,
  StartSwarmRequest,
  StatusResponse,
  SwarmDetailResponse,
  SwarmResponse,
  UpdateForumThreadRequest,
} from "./types";
import { formatArtifactURI, normalizeArtifactSha256 } from "./uri";

export interface NervClientOptions {
  /** 服务根地址，如 "http://127.0.0.1:8080"；同源托管时可传 ""。 */
  readonly baseUrl: string;
  /** 可选 Bearer 访问令牌。 */
  readonly token?: string;
  /** 动态读取 Bearer 令牌的回调（优先于静态 token）。 */
  readonly getToken?: () => string | undefined;
  /** 可选调用方身份提示（X-Nerv-Actor）。 */
  readonly actor?: string;
  /** 可选调用方归属租户提示（X-Nerv-Owner）。 */
  readonly owner?: string;
  /** 自定义 fetch 实现（单测注入或代理适配）。 */
  readonly fetch?: typeof globalThis.fetch;
  /** 附加默认请求头。 */
  readonly headers?: Readonly<Record<string, string>>;
}

export interface RequestOptions {
  readonly signal?: AbortSignal;
  readonly headers?: Readonly<Record<string, string>>;
}

const BINARY_CONTENT_TYPE_PREFIXES = [
  "image/",
  "audio/",
  "video/",
  "font/",
  "application/octet-stream",
  "application/pdf",
  "application/zip",
  "application/gzip",
  "application/wasm",
] as const;

const utf8FatalDecoder = new TextDecoder("utf-8", { fatal: true });

const BASE64_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/** 纯标准跨运行时 Uint8Array -> Base64 编码，不依赖 Node Buffer 或窗口 btoa 限制。 */
export function bytesToBase64(bytes: Uint8Array): string {
  let out = "";
  const len = bytes.length;
  for (let i = 0; i < len; i += 3) {
    const b0 = bytes[i];
    const hasB1 = i + 1 < len;
    const hasB2 = i + 2 < len;
    const b1 = hasB1 ? bytes[i + 1] : 0;
    const b2 = hasB2 ? bytes[i + 2] : 0;

    out += BASE64_ALPHABET[b0 >> 2];
    out += BASE64_ALPHABET[((b0 & 0x03) << 4) | (b1 >> 4)];
    out += hasB1 ? BASE64_ALPHABET[((b1 & 0x0f) << 2) | (b2 >> 6)] : "=";
    out += hasB2 ? BASE64_ALPHABET[b2 & 0x3f] : "=";
  }
  return out;
}

function isBinaryContentType(contentType: string): boolean {
  const lower = contentType.toLowerCase().trim();
  return BINARY_CONTENT_TYPE_PREFIXES.some((prefix) => lower.startsWith(prefix));
}

function parseContentDispositionFilename(header: string | null): string | undefined {
  if (!header) return undefined;
  const utf8Match = header.match(/filename\*=UTF-8''([^;]+)/i);
  if (utf8Match?.[1]) {
    try {
      return decodeURIComponent(utf8Match[1].trim());
    } catch {
      return utf8Match[1].trim();
    }
  }
  const quotedMatch = header.match(/filename="([^"]+)"/i);
  if (quotedMatch?.[1]) return quotedMatch[1];
  const bareMatch = header.match(/filename=([^;\s]+)/i);
  return bareMatch?.[1];
}

function normalizeBaseUrl(baseUrl: string): string {
  return baseUrl.trim().replace(/\/+$/, "");
}

function requireNonEmptyParam(value: string, name: string): string {
  const trimmed = value.trim();
  if (!trimmed) {
    throw new Error(`${name} 不能为空`);
  }
  return trimmed;
}

export function buildApiUrl(
  baseUrl: string,
  path: string,
  query?: Readonly<Record<string, string | number | boolean | undefined>>,
): string {
  const cleanBase = normalizeBaseUrl(baseUrl);
  const normalizedPath = path.startsWith("/") ? path : `/${path}`;
  const search = new URLSearchParams();

  if (query) {
    for (const [key, val] of Object.entries(query)) {
      if (val === undefined) continue;
      if (typeof val === "string" && val === "") continue;
      search.set(key, String(val));
    }
  }

  const qs = search.toString();
  return `${cleanBase}${normalizedPath}${qs ? `?${qs}` : ""}`;
}

export class NervClient {
  private readonly baseUrl: string;
  private readonly staticToken?: string;
  private readonly getToken?: () => string | undefined;
  private readonly actor?: string;
  private readonly owner?: string;
  private readonly defaultHeaders?: Readonly<Record<string, string>>;
  private readonly fetchImpl: typeof globalThis.fetch;

  constructor(options: NervClientOptions) {
    this.baseUrl = normalizeBaseUrl(options.baseUrl);
    this.staticToken = options.token?.trim() || undefined;
    this.getToken = options.getToken;
    this.actor = options.actor?.trim() || undefined;
    this.owner = options.owner?.trim() || undefined;
    this.defaultHeaders = options.headers;

    const rawFetch = options.fetch ?? globalThis.fetch;
    if (typeof rawFetch !== "function") {
      throw new Error("未检测到可用的 fetch 实现，请通过 NervClientOptions.fetch 显式传入");
    }
    this.fetchImpl = options.fetch ? rawFetch : rawFetch.bind(globalThis);
  }

  private buildHeaders(extra?: Readonly<Record<string, string>>): Headers {
    const headers = new Headers();
    if (this.defaultHeaders) {
      for (const [k, v] of Object.entries(this.defaultHeaders)) {
        headers.set(k, v);
      }
    }
    const token = (this.getToken?.() ?? this.staticToken)?.trim();
    if (token) {
      headers.set("Authorization", `Bearer ${token}`);
    }
    if (this.actor) {
      headers.set("X-Nerv-Actor", this.actor);
    }
    if (this.owner) {
      headers.set("X-Nerv-Owner", this.owner);
    }
    if (extra) {
      for (const [k, v] of Object.entries(extra)) {
        headers.set(k, v);
      }
    }
    return headers;
  }

  private async requestJson<T>(
    method: "GET" | "POST" | "PATCH",
    path: string,
    opts?: {
      readonly query?: Readonly<Record<string, string | number | boolean | undefined>>;
      readonly body?: unknown;
      readonly request?: RequestOptions;
    },
  ): Promise<T> {
    const url = buildApiUrl(this.baseUrl, path, opts?.query);
    const headers = this.buildHeaders(opts?.request?.headers);
    headers.set("Accept", "application/json");

    let serializedBody: string | undefined;
    if (opts?.body !== undefined) {
      headers.set("Content-Type", "application/json");
      serializedBody = JSON.stringify(opts.body);
    }

    const res = await this.fetchImpl(url, {
      method,
      headers,
      body: serializedBody,
      signal: opts?.request?.signal,
    });

    if (!res.ok) {
      throw await parseApiErrorResponse(res);
    }
    return (await res.json()) as T;
  }

  // ---------- 1. 健康探活与全局状态 ----------

  healthz(reqOpts?: RequestOptions): Promise<HealthzResponse> {
    return this.requestJson<HealthzResponse>("GET", "/healthz", { request: reqOpts });
  }

  getStatus(reqOpts?: RequestOptions): Promise<StatusResponse> {
    return this.requestJson<StatusResponse>("GET", "/v1/status", { request: reqOpts });
  }

  // ---------- 2. 蜂群生命周期与观测 ----------

  listSwarms(params?: ListSwarmsParams, reqOpts?: RequestOptions): Promise<ListSwarmsResponse> {
    const include = params?.include ?? (params?.includeAgents ? "agents" : undefined);
    return this.requestJson<ListSwarmsResponse>("GET", "/v1/swarms", {
      query: {
        status: params?.status,
        include,
      },
      request: reqOpts,
    });
  }

  createSwarm(req: StartSwarmRequest = {}, reqOpts?: RequestOptions): Promise<SwarmResponse> {
    return this.requestJson<SwarmResponse>("POST", "/v1/swarms", {
      body: req,
      request: reqOpts,
    });
  }

  getSwarm(
    swarmId: string,
    params?: GetSwarmParams,
    reqOpts?: RequestOptions,
  ): Promise<SwarmDetailResponse> {
    const id = requireNonEmptyParam(swarmId, "swarmId");
    return this.requestJson<SwarmDetailResponse>("GET", `/v1/swarms/${encodeURIComponent(id)}`, {
      query:
        params?.include_resolved !== undefined
          ? { include_resolved: params.include_resolved ? "1" : "0" }
          : undefined,
      request: reqOpts,
    });
  }

  stopSwarm(swarmId: string, reqOpts?: RequestOptions): Promise<SwarmResponse> {
    const id = requireNonEmptyParam(swarmId, "swarmId");
    return this.requestJson<SwarmResponse>(
      "POST",
      `/v1/swarms/${encodeURIComponent(id)}/stop`,
      { request: reqOpts },
    );
  }

  // ---------- 3. 消息流与人类主对话 ----------

  getMessages(
    swarmId: string,
    params?: GetMessagesParams,
    reqOpts?: RequestOptions,
  ): Promise<MessagesResponse> {
    const id = requireNonEmptyParam(swarmId, "swarmId");
    const seqsParam =
      params?.seqs && params.seqs.length > 0 ? params.seqs.join(",") : undefined;
    return this.requestJson<MessagesResponse>(
      "GET",
      `/v1/swarms/${encodeURIComponent(id)}/messages`,
      {
        query: {
          since: params?.since,
          seqs: seqsParam,
          tail: params?.tail,
          channel: params?.channel,
          limit: params?.limit,
        },
        request: reqOpts,
      },
    );
  }

  postChat(swarmId: string, req: ChatRequest, reqOpts?: RequestOptions): Promise<ChatResponse> {
    const id = requireNonEmptyParam(swarmId, "swarmId");
    return this.requestJson<ChatResponse>(
      "POST",
      `/v1/swarms/${encodeURIComponent(id)}/chat`,
      {
        body: req,
        request: reqOpts,
      },
    );
  }

  resolveEscalation(
    swarmId: string,
    escalationId: string,
    reqOpts?: RequestOptions,
  ): Promise<ResolveEscalationResponse> {
    const sid = requireNonEmptyParam(swarmId, "swarmId");
    const eid = requireNonEmptyParam(escalationId, "escalationId");
    return this.requestJson<ResolveEscalationResponse>(
      "POST",
      `/v1/swarms/${encodeURIComponent(sid)}/escalations/${encodeURIComponent(eid)}/resolve`,
      { request: reqOpts },
    );
  }

  // ---------- 4. 成员工作树只读 Unified Diff ----------

  getAgentDiff(
    swarmId: string,
    agentName: string,
    params?: GetAgentDiffParams,
    reqOpts?: RequestOptions,
  ): Promise<AgentDiffResponse> {
    const sid = requireNonEmptyParam(swarmId, "swarmId");
    const name = requireNonEmptyParam(agentName, "agentName");
    return this.requestJson<AgentDiffResponse>(
      "GET",
      `/v1/swarms/${encodeURIComponent(sid)}/agents/${encodeURIComponent(name)}/diff`,
      {
        query: {
          base: params?.base,
          file: params?.file,
          max_bytes: params?.max_bytes,
        },
        request: reqOpts,
      },
    );
  }

  // ---------- 5. 全局与单蜂群 SSE 实时事件流 ----------

  subscribeEvents(options: SubscribeSSEOptions): SSESubscription {
    const url = buildApiUrl(this.baseUrl, "/v1/events");
    return openSSESubscription({
      url,
      fetchImpl: this.fetchImpl,
      buildHeaders: (lastEventId) => {
        const headers = this.buildHeaders();
        if (lastEventId) headers.set("Last-Event-ID", lastEventId);
        return headers;
      },
      options,
    });
  }

  subscribeSwarmEvents(swarmId: string, options: SubscribeSSEOptions): SSESubscription {
    const id = requireNonEmptyParam(swarmId, "swarmId");
    const url = buildApiUrl(this.baseUrl, `/v1/swarms/${encodeURIComponent(id)}/events`);
    return openSSESubscription({
      url,
      fetchImpl: this.fetchImpl,
      buildHeaders: (lastEventId) => {
        const headers = this.buildHeaders();
        if (lastEventId) headers.set("Last-Event-ID", lastEventId);
        return headers;
      },
      options,
    });
  }

  // ---------- 6. SHA-256 制品对象柜 ----------

  getArtifactMeta(sha256OrUri: string, reqOpts?: RequestOptions): Promise<ArtifactMeta> {
    const sha256 = normalizeArtifactSha256(sha256OrUri);
    return this.requestJson<ArtifactMeta>("GET", `/v1/artifacts/${sha256}`, {
      query: { meta: "1" },
      request: reqOpts,
    });
  }

  async getArtifact(sha256OrUri: string, reqOpts?: RequestOptions): Promise<ArtifactPayload> {
    const sha256 = normalizeArtifactSha256(sha256OrUri);
    const url = buildApiUrl(this.baseUrl, `/v1/artifacts/${sha256}`);
    const headers = this.buildHeaders(reqOpts?.headers);

    const res = await this.fetchImpl(url, {
      method: "GET",
      headers,
      signal: reqOpts?.signal,
    });
    if (!res.ok) {
      throw await parseApiErrorResponse(res);
    }

    const bytes = new Uint8Array(await res.arrayBuffer());
    const contentType = res.headers.get("Content-Type")?.trim() || "application/octet-stream";
    const resolvedSha = res.headers.get("X-Nerv-Artifact-SHA256")?.trim() || sha256;
    const resolvedUri = res.headers.get("X-Nerv-Artifact-URI")?.trim() || formatArtifactURI(resolvedSha);
    const filename = parseContentDispositionFilename(res.headers.get("Content-Disposition"));

    if (!isBinaryContentType(contentType)) {
      try {
        const text = utf8FatalDecoder.decode(bytes);
        return {
          sha256: resolvedSha,
          uri: resolvedUri,
          content_type: contentType,
          filename,
          size: bytes.byteLength,
          encoding: "utf-8",
          content: text,
          text,
          bytes,
        };
      } catch {
        // 非合法 UTF-8 载荷按 base64 呈现
      }
    }

    const base64 = bytesToBase64(bytes);
    return {
      sha256: resolvedSha,
      uri: resolvedUri,
      content_type: contentType,
      filename,
      size: bytes.byteLength,
      encoding: "base64",
      content: base64,
      base64,
      bytes,
    };
  }

  // ---------- 7. 项目活记忆检索 ----------

  searchMemory(
    params?: SearchMemoryParams,
    reqOpts?: RequestOptions,
  ): Promise<MemorySearchResponse> {
    return this.requestJson<MemorySearchResponse>("GET", "/v1/memory", {
      query: {
        project_id: params?.project_id,
        q: params?.q,
        limit: params?.limit,
      },
      request: reqOpts,
    });
  }

  // ---------- 8. 异步会议室（Rooms） ----------

  listRooms(params?: ListRoomsParams, reqOpts?: RequestOptions): Promise<ListRoomsResponse> {
    return this.requestJson<ListRoomsResponse>("GET", "/v1/rooms", {
      query: { swarm_id: params?.swarm_id },
      request: reqOpts,
    });
  }

  createRoom(req: CreateRoomRequest, reqOpts?: RequestOptions): Promise<RoomResponse> {
    return this.requestJson<RoomResponse>("POST", "/v1/rooms", {
      body: req,
      request: reqOpts,
    });
  }

  getRoom(
    roomId: string,
    params?: GetRoomParams,
    reqOpts?: RequestOptions,
  ): Promise<RoomDetailResponse> {
    const id = requireNonEmptyParam(roomId, "roomId");
    return this.requestJson<RoomDetailResponse>("GET", `/v1/rooms/${encodeURIComponent(id)}`, {
      query: {
        since: params?.since,
        limit: params?.limit,
      },
      request: reqOpts,
    });
  }

  postRoomMessage(
    roomId: string,
    req: PostRoomMessageRequest,
    reqOpts?: RequestOptions,
  ): Promise<PostRoomMessageResponse> {
    const id = requireNonEmptyParam(roomId, "roomId");
    return this.requestJson<PostRoomMessageResponse>(
      "POST",
      `/v1/rooms/${encodeURIComponent(id)}/messages`,
      {
        body: req,
        request: reqOpts,
      },
    );
  }

  closeRoom(
    roomId: string,
    req: CloseRoomRequest = {},
    reqOpts?: RequestOptions,
  ): Promise<RoomResponse> {
    const id = requireNonEmptyParam(roomId, "roomId");
    return this.requestJson<RoomResponse>(
      "POST",
      `/v1/rooms/${encodeURIComponent(id)}/close`,
      {
        body: req,
        request: reqOpts,
      },
    );
  }

  // ---------- 9. 异步论坛（Forum） ----------

  listForumThreads(
    params?: ListForumThreadsParams,
    reqOpts?: RequestOptions,
  ): Promise<ListForumThreadsResponse> {
    return this.requestJson<ListForumThreadsResponse>("GET", "/v1/forum/threads", {
      query: {
        project_id: params?.project_id,
        q: params?.q,
        category: params?.category,
        status: params?.status,
        limit: params?.limit,
      },
      request: reqOpts,
    });
  }

  createForumThread(
    req: CreateForumThreadRequest,
    reqOpts?: RequestOptions,
  ): Promise<ForumThreadResponse> {
    return this.requestJson<ForumThreadResponse>("POST", "/v1/forum/threads", {
      body: req,
      request: reqOpts,
    });
  }

  getForumThread(
    threadId: string,
    params?: GetForumThreadParams,
    reqOpts?: RequestOptions,
  ): Promise<ForumThreadDetailResponse> {
    const id = requireNonEmptyParam(threadId, "threadId");
    return this.requestJson<ForumThreadDetailResponse>(
      "GET",
      `/v1/forum/threads/${encodeURIComponent(id)}`,
      {
        query: {
          since: params?.since,
          limit: params?.limit,
        },
        request: reqOpts,
      },
    );
  }

  postForumReply(
    threadId: string,
    req: PostForumReplyRequest,
    reqOpts?: RequestOptions,
  ): Promise<PostForumReplyResponse> {
    const id = requireNonEmptyParam(threadId, "threadId");
    return this.requestJson<PostForumReplyResponse>(
      "POST",
      `/v1/forum/threads/${encodeURIComponent(id)}/replies`,
      {
        body: req,
        request: reqOpts,
      },
    );
  }

  updateForumThread(
    threadId: string,
    req: UpdateForumThreadRequest,
    reqOpts?: RequestOptions,
  ): Promise<ForumThreadResponse> {
    const id = requireNonEmptyParam(threadId, "threadId");
    return this.requestJson<ForumThreadResponse>(
      "PATCH",
      `/v1/forum/threads/${encodeURIComponent(id)}`,
      {
        body: req,
        request: reqOpts,
      },
    );
  }
}

export function createNervClient(options: NervClientOptions): NervClient {
  return new NervClient(options);
}
