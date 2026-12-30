// NERV API 统一结构化错误类型，精确解包后端 { code, error } JSON 响应。

import type { ErrorResponse } from "./types";

export class NervApiError extends Error {
  readonly status: number;
  readonly code: string;
  readonly body?: unknown;

  constructor(status: number, code: string, message: string, body?: unknown) {
    super(message);
    this.name = "NervApiError";
    this.status = status;
    this.code = code;
    this.body = body;
  }
}

export function isNervApiError(err: unknown): err is NervApiError {
  return err instanceof NervApiError;
}

/** 从非 2xx HTTP Response 解包 NervApiError，拒绝掩盖后端根因。 */
export async function parseApiErrorResponse(res: Response): Promise<NervApiError> {
  const status = res.status;
  const fallbackCode = statusToDefaultCode(status);
  const rawText = await res.text().catch(() => "");
  const trimmed = rawText.trim();

  if (trimmed) {
    try {
      const parsed = JSON.parse(trimmed) as Partial<ErrorResponse>;
      if (parsed && typeof parsed === "object") {
        const code =
          typeof parsed.code === "string" && parsed.code.trim()
            ? parsed.code.trim()
            : fallbackCode;
        const msg =
          typeof parsed.error === "string" && parsed.error.trim()
            ? parsed.error.trim()
            : `HTTP ${status} (${code})`;
        return new NervApiError(status, code, msg, parsed);
      }
    } catch {
      // 非 JSON 错误体直接透出原始文本
      return new NervApiError(status, fallbackCode, trimmed, trimmed);
    }
  }

  return new NervApiError(
    status,
    fallbackCode,
    res.statusText ? `HTTP ${status} ${res.statusText}` : `HTTP ${status}`,
  );
}

function statusToDefaultCode(status: number): string {
  switch (status) {
    case 400:
      return "invalid_argument";
    case 401:
      return "unauthenticated";
    case 403:
      return "forbidden";
    case 404:
      return "not_found";
    case 409:
      return "conflict";
    case 413:
      return "payload_too_large";
    case 501:
      return "unsupported";
    case 503:
      return "unavailable";
    default:
      return "internal_error";
  }
}
