// 基于标准 fetch + ReadableStream 的 SSE 流式解析与自动重连客户端（浏览器与 Node v24 全兼容）。
// 规避标准 EventSource 无法附带 Authorization: Bearer 头的限制，完整支持 Last-Event-ID 断线续传。

import { NervApiError, parseApiErrorResponse } from "./errors";
import type { BusEvent, BusEventKind, NervSSEEvent, SSESnapshotPayload } from "./types";

export type SSEConnectionState = "connecting" | "open" | "reconnecting" | "closed";

export interface RawSSEFrame {
  readonly event: string;
  readonly data: string;
  readonly id?: string;
  readonly retry?: number;
}

export interface SSEParserCallbacks {
  readonly onFrame: (frame: RawSSEFrame) => void;
  readonly onComment?: (comment: string) => void;
}

/** 有状态增量 SSE 帧解析器，兼容任意字节切片边界与 CRLF/LF/CR 换行。 */
export class SSEFrameParser {
  private buffer = "";
  private eventName = "";
  private dataLines: string[] = [];
  private hasEventId = false;
  private eventId = "";
  private retryMs?: number;
  private readonly callbacks: SSEParserCallbacks;

  constructor(callbacks: SSEParserCallbacks) {
    this.callbacks = callbacks;
  }

  feed(chunk: string): void {
    if (!chunk) return;
    // 归一化 \r\n 与孤立 \r；若末尾是孤立 \r，暂留待下个分片判定是否紧跟 \n
    this.buffer += chunk;
    let start = 0;

    for (let i = 0; i < this.buffer.length; i++) {
      const ch = this.buffer.charCodeAt(i);
      if (ch === 10 /* \n */) {
        this.processLine(this.buffer.slice(start, i));
        start = i + 1;
      } else if (ch === 13 /* \r */) {
        if (i + 1 === this.buffer.length) {
          // 末尾 \r 留到下个 chunk 决定是否与 \n 配对
          break;
        }
        this.processLine(this.buffer.slice(start, i));
        if (this.buffer.charCodeAt(i + 1) === 10) {
          i += 1;
        }
        start = i + 1;
      }
    }

    this.buffer = this.buffer.slice(start);
  }

  flush(): void {
    if (this.buffer.length > 0) {
      const tail = this.buffer.endsWith("\r") ? this.buffer.slice(0, -1) : this.buffer;
      this.buffer = "";
      this.processLine(tail);
    }
    this.dispatchFrame();
  }

  private processLine(line: string): void {
    if (line === "") {
      this.dispatchFrame();
      return;
    }
    if (line.startsWith(":")) {
      this.callbacks.onComment?.(line.slice(1).trim());
      return;
    }

    const colonIdx = line.indexOf(":");
    const field = colonIdx === -1 ? line : line.slice(0, colonIdx);
    let value = colonIdx === -1 ? "" : line.slice(colonIdx + 1);
    if (value.startsWith(" ")) {
      value = value.slice(1);
    }

    switch (field) {
      case "event":
        this.eventName = value;
        break;
      case "data":
        this.dataLines.push(value);
        break;
      case "id":
        // 按 WHATWG SSE 规范忽略包含 NUL 的 id
        if (!value.includes("\0")) {
          this.hasEventId = true;
          this.eventId = value;
        }
        break;
      case "retry": {
        if (/^\d+$/.test(value)) {
          this.retryMs = Number(value);
        }
        break;
      }
      default:
        break;
    }
  }

  private dispatchFrame(): void {
    const hasPayload = this.dataLines.length > 0;
    const retry = this.retryMs;
    const event = this.eventName || "message";
    const id = this.hasEventId ? this.eventId : undefined;
    const data = this.dataLines.join("\n");

    this.eventName = "";
    this.dataLines = [];
    this.hasEventId = false;
    this.eventId = "";
    this.retryMs = undefined;

    if (!hasPayload) return;
    this.callbacks.onFrame({ event, data, id, retry });
  }
}

const BUS_EVENT_KINDS = new Set<string>([
  "message",
  "agent_state",
  "debate",
  "arbiter",
  "room",
  "forum",
]);

/** 将原始 SSE 帧解码为强类型 NervSSEEvent；无法识别的事件类型返回 null。 */
export function decodeNervSSEFrame(frame: RawSSEFrame): NervSSEEvent | null {
  const parsed: unknown = JSON.parse(frame.data);
  if (frame.event === "snapshot") {
    return {
      event: "snapshot",
      id: frame.id,
      data: parsed as SSESnapshotPayload,
    };
  }
  const eventName = BUS_EVENT_KINDS.has(frame.event)
    ? (frame.event as BusEventKind)
    : typeof (parsed as Partial<BusEvent>)?.kind === "string" &&
        BUS_EVENT_KINDS.has((parsed as Partial<BusEvent>).kind!)
      ? ((parsed as BusEvent).kind as BusEventKind)
      : null;

  if (!eventName) return null;
  return {
    event: eventName,
    id: frame.id,
    data: parsed as BusEvent,
  };
}

export interface SubscribeSSEOptions {
  readonly lastEventId?: string | number;
  readonly signal?: AbortSignal;
  readonly reconnect?: boolean;
  readonly maxRetries?: number;
  readonly initialRetryMs?: number;
  readonly maxRetryMs?: number;
  readonly onEvent: (event: NervSSEEvent) => void;
  readonly onStateChange?: (state: SSEConnectionState) => void;
  readonly onError?: (error: Error) => void;
  readonly onHeartbeat?: (comment: string) => void;
}

export interface SSESubscription {
  close(): void;
  readonly lastEventId: string | undefined;
  readonly done: Promise<void>;
}

export interface InternalSSEConnectParams {
  readonly url: string;
  readonly fetchImpl: typeof globalThis.fetch;
  readonly buildHeaders: (lastEventId?: string) => Headers;
  readonly options: SubscribeSSEOptions;
}

function isNonRetryableApiError(err: unknown): boolean {
  if (!(err instanceof NervApiError)) return false;
  return err.status >= 400 && err.status < 500 && err.status !== 408 && err.status !== 429;
}

function sleepWithAbort(ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise((resolve) => {
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      resolve();
    };
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

/** 建立可自动重连、携带 Bearer Token 与 Last-Event-ID 的 SSE 订阅流。 */
export function openSSESubscription(params: InternalSSEConnectParams): SSESubscription {
  const { url, fetchImpl, buildHeaders, options } = params;
  const controller = new AbortController();
  const reconnect = options.reconnect ?? true;
  const initialRetryMs = Math.max(10, options.initialRetryMs ?? 500);
  const maxRetryMs = Math.max(initialRetryMs, options.maxRetryMs ?? 15_000);
  const maxRetries = options.maxRetries;

  let currentLastEventId =
    options.lastEventId !== undefined && String(options.lastEventId).trim() !== ""
      ? String(options.lastEventId).trim()
      : undefined;
  let closed = false;

  const onExternalAbort = () => {
    closed = true;
    controller.abort();
  };
  if (options.signal) {
    if (options.signal.aborted) {
      closed = true;
      controller.abort();
    } else {
      options.signal.addEventListener("abort", onExternalAbort, { once: true });
    }
  }

  let serverRetryHintMs: number | undefined;

  const run = async (): Promise<void> => {
    let attempt = 0;

    try {
      while (!closed && !controller.signal.aborted) {
        options.onStateChange?.(attempt === 0 ? "connecting" : "reconnecting");

        try {
          const headers = buildHeaders(currentLastEventId);
          headers.set("Accept", "text/event-stream");
          const res = await fetchImpl(url, {
            method: "GET",
            headers,
            signal: controller.signal,
            cache: "no-store",
          });

          if (!res.ok) {
            throw await parseApiErrorResponse(res);
          }
          if (!res.body) {
            throw new Error("SSE 响应缺少可读流 (response.body 为空)");
          }

          attempt = 0;
          options.onStateChange?.("open");

          const reader = res.body.getReader();
          const decoder = new TextDecoder("utf-8");
          const parser = new SSEFrameParser({
            onComment: (comment) => options.onHeartbeat?.(comment),
            onFrame: (frame) => {
              if (frame.retry !== undefined && frame.retry > 0) {
                serverRetryHintMs = frame.retry;
              }
              if (frame.id !== undefined && frame.id !== "") {
                currentLastEventId = frame.id;
              }
              try {
                const decoded = decodeNervSSEFrame(frame);
                if (decoded) {
                  options.onEvent(decoded);
                }
              } catch (parseErr) {
                options.onError?.(
                  parseErr instanceof Error ? parseErr : new Error(String(parseErr)),
                );
              }
            },
          });

          try {
            while (!closed && !controller.signal.aborted) {
              const { value, done } = await reader.read();
              if (done) break;
              parser.feed(decoder.decode(value, { stream: true }));
            }
            const tail = decoder.decode();
            if (tail) parser.feed(tail);
            parser.flush();
          } finally {
            reader.releaseLock();
          }
        } catch (err) {
          if (closed || controller.signal.aborted) break;
          const error = err instanceof Error ? err : new Error(String(err));
          options.onError?.(error);
          if (isNonRetryableApiError(error)) {
            break;
          }
        }

        if (closed || controller.signal.aborted || !reconnect) {
          break;
        }
        attempt += 1;
        if (maxRetries !== undefined && attempt > maxRetries) {
          break;
        }
        const backoff =
          serverRetryHintMs ?? Math.min(maxRetryMs, initialRetryMs * 2 ** (attempt - 1));
        await sleepWithAbort(backoff, controller.signal);
      }
    } finally {
      closed = true;
      options.signal?.removeEventListener("abort", onExternalAbort);
      options.onStateChange?.("closed");
    }
  };

  const done = run();

  return {
    close() {
      if (closed) return;
      closed = true;
      controller.abort();
    },
    get lastEventId() {
      return currentLastEventId;
    },
    done,
  };
}
