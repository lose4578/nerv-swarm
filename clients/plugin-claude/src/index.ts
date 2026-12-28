// Claude Code Hook 与伴生面板配置生成器：
// 100% 非侵入、幂等、基于原始文本备份的 SHA-256 逐字节可逆零残留卸载（满足 T15 门禁）。

import { bytesToHex } from "@nerv/sdk-ts";

export const NERV_CLAUDE_HOOK_MARKER = "nerv-managed-hook-v1";

export interface ClaudeHookSpec {
  readonly nervctlBin: string;
  readonly endpoint?: string;
}

export interface ReversibleHookState {
  /** 首次安装前原始配置文件完整字节（空字符串代表原文件不存在），用于 100% SHA-256 逐字节还原。 */
  readonly originalExisted: boolean;
  readonly originalContent: string;
  readonly originalSha256: string;
  readonly installedContent: string;
  readonly installedSha256: string;
}

const encoder = new TextEncoder();

export async function sha256Hex(text: string): Promise<string> {
  const buf = await globalThis.crypto.subtle.digest("SHA-256", encoder.encode(text));
  return bytesToHex(new Uint8Array(buf));
}

function buildManagedHookEntry(spec: ClaudeHookSpec) {
  const endpointArg = spec.endpoint ? ` --endpoint ${spec.endpoint}` : "";
  return {
    matcher: "*",
    hooks: [
      {
        type: "command",
        command: `${spec.nervctlBin}${endpointArg} notify self --note hook-event`,
        _nerv_marker: NERV_CLAUDE_HOOK_MARKER,
      },
    ],
  };
}

function isManagedEntry(entry: unknown): boolean {
  if (!entry || typeof entry !== "object") return false;
  const hooks = (entry as { hooks?: unknown }).hooks;
  if (!Array.isArray(hooks)) return false;
  return hooks.some(
    (h) =>
      h &&
      typeof h === "object" &&
      (h as { _nerv_marker?: unknown })._nerv_marker === NERV_CLAUDE_HOOK_MARKER,
  );
}

/**
 * 幂等生成注入 Nerv Hook 后的 Claude settings.json 内容，并记录原始 SHA-256 状态。
 * 保留用户原有全部键与非托管 Hook。
 */
export async function generateClaudeHooksInstall(
  originalContent: string | null,
  spec: ClaudeHookSpec,
): Promise<ReversibleHookState> {
  if (!spec.nervctlBin) {
    throw new Error("nervctlBin 不能为空");
  }
  const originalExisted = originalContent !== null;
  const rawOriginal = originalContent ?? "";
  const originalSha256 = await sha256Hex(rawOriginal);

  const parsed: Record<string, unknown> =
    rawOriginal.trim() === "" ? {} : (JSON.parse(rawOriginal) as Record<string, unknown>);

  const hooksObj: Record<string, unknown[]> =
    parsed.hooks && typeof parsed.hooks === "object" && !Array.isArray(parsed.hooks)
      ? { ...(parsed.hooks as Record<string, unknown[]>) }
      : {};

  const existingStop = Array.isArray(hooksObj.Stop) ? hooksObj.Stop.filter((e) => !isManagedEntry(e)) : [];
  existingStop.push(buildManagedHookEntry(spec));
  hooksObj.Stop = existingStop;

  const updated = { ...parsed, hooks: hooksObj };
  const installedContent = `${JSON.stringify(updated, null, 2)}\n`;
  const installedSha256 = await sha256Hex(installedContent);

  return {
    originalExisted,
    originalContent: rawOriginal,
    originalSha256,
    installedContent,
    installedSha256,
  };
}

/**
 * 卸载 Nerv Hook：若存在原始快照则逐字节还原（保证 SHA-256 100% 一致零残留）；
 * 否则精准剔除带 _nerv_marker 的托管项。
 */
export async function generateClaudeHooksUninstall(
  currentContent: string,
  savedState?: Pick<ReversibleHookState, "originalExisted" | "originalContent" | "originalSha256">,
): Promise<{ shouldDeleteFile: boolean; content: string; sha256: string }> {
  if (savedState) {
    if (!savedState.originalExisted) {
      return { shouldDeleteFile: true, content: "", sha256: await sha256Hex("") };
    }
    const restoredSha = await sha256Hex(savedState.originalContent);
    if (restoredSha !== savedState.originalSha256) {
      throw new Error("原始配置快照 SHA-256 校验不一致，拒绝写回");
    }
    return {
      shouldDeleteFile: false,
      content: savedState.originalContent,
      sha256: restoredSha,
    };
  }

  const parsed = JSON.parse(currentContent) as Record<string, unknown>;
  if (parsed.hooks && typeof parsed.hooks === "object" && !Array.isArray(parsed.hooks)) {
    const hooksObj = { ...(parsed.hooks as Record<string, unknown[]>) };
    if (Array.isArray(hooksObj.Stop)) {
      const remaining = hooksObj.Stop.filter((e) => !isManagedEntry(e));
      if (remaining.length === 0) {
        delete hooksObj.Stop;
      } else {
        hooksObj.Stop = remaining;
      }
    }
    if (Object.keys(hooksObj).length === 0) {
      delete parsed.hooks;
    } else {
      parsed.hooks = hooksObj;
    }
  }
  const content = `${JSON.stringify(parsed, null, 2)}\n`;
  return { shouldDeleteFile: false, content, sha256: await sha256Hex(content) };
}

/** 生成 IDE 伴生面板的 trace_id 跳转指令描述符。 */
export function buildTraceJumpDescriptor(traceId: string, boundOrigin: string) {
  if (!traceId) {
    throw new Error("traceId 不能为空");
  }
  const url = new URL("/", boundOrigin);
  url.searchParams.set("trace_id", traceId);
  return {
    traceId,
    consoleUrl: url.toString(),
  };
}

export { NERV_CLAUDE_MOD_META } from "./mod_manifest";
export type { NervBoardSnapshotRaw, NervBoardTab } from "./mod_manifest";
