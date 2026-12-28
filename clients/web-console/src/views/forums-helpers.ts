// 论坛广场纯函数辅助模块：作用域解析、最新倒序合并去重、短词本地检索与深链匹配。

import type { Agent, BoardMessage, Project } from "@nerv/sdk-ts";
import {
  extractSeqFromRefUri,
  resolveAgentDisplayName,
  timestampToMs,
} from "@nerv/ui-core";

export type ForumScopeMode = "all" | "global" | "project";

/** 解析项目论坛规范 scope_ref（优先使用后端下发的 project.forumScopeRef）。 */
export function resolveProjectForumScopeRef(
  project: Pick<Project, "projectId" | "forumScopeRef">,
  authorityId: string,
): string {
  const explicit = project.forumScopeRef?.trim();
  if (explicit) return explicit;
  const auth = authorityId.trim() || "local";
  return `forum://${auth}/project.${project.projectId || "default"}/1`;
}

/** 按项目 ID 解析论坛 scope_ref（先查项目快照，再按权威域回退）。 */
export function resolveProjectScopeRefById(
  projectId: string,
  projects: readonly Project[],
  authorityId: string,
): string {
  const hit = projects.find((p) => p.projectId === projectId);
  if (hit) return resolveProjectForumScopeRef(hit, authorityId);
  const auth = authorityId.trim() || "local";
  return `forum://${auth}/project.${projectId || "default"}/1`;
}

/** 构造论坛规范 URL 路径（供 history.replaceState 同步使用）。 */
export function buildForumRoutePath(
  mode: ForumScopeMode,
  projectId: string,
  query = "",
): string {
  const base =
    mode === "global"
      ? "/forums/global"
      : mode === "project" && projectId.trim()
        ? `/forums/project/${encodeURIComponent(projectId.trim())}`
        : "/forums";
  const q = query.trim();
  return q ? `${base}?q=${encodeURIComponent(q)}` : base;
}

/** 提取帖子的规范消息序号（优先 EventRef.seq，次选 eventUri 末尾 /<seq>）。 */
export function getForumPostSeq(post: BoardMessage): bigint | undefined {
  if (post.ref?.seq && post.ref.seq > 0n) return post.ref.seq;
  return extractSeqFromRefUri(post.eventUri);
}

/** 帖子默认排序比较器：按最新创建时间降序，同时间按 seq 降序（最新帖在前）。 */
export function compareForumPostsNewestFirst(a: BoardMessage, b: BoardMessage): number {
  const ta = timestampToMs(a.createdAt) ?? 0;
  const tb = timestampToMs(b.createdAt) ?? 0;
  if (ta !== tb) return tb - ta;
  const sa = getForumPostSeq(a) ?? 0n;
  const sb = getForumPostSeq(b) ?? 0n;
  if (sa !== sb) return sb > sa ? 1 : -1;
  return b.eventUri.localeCompare(a.eventUri);
}

/** 合并多个作用域的帖子列表，按 eventUri 去重并按最新时间/seq 降序排列。 */
export function dedupeAndSortForumPosts(
  lists: readonly (readonly BoardMessage[])[],
): BoardMessage[] {
  const seen = new Set<string>();
  const out: BoardMessage[] = [];
  for (const list of lists) {
    for (const p of list) {
      const key = p.eventUri || `${p.scopeRef}|${getForumPostSeq(p)?.toString() ?? ""}|${p.title}`;
      if (seen.has(key)) continue;
      seen.add(key);
      out.push(p);
    }
  }
  out.sort(compareForumPostsNewestFirst);
  return out;
}

/** 解析帖子归属论坛的可读标签（「全局论坛」或项目可读名称）。 */
export function resolveForumPostOriginLabel(
  post: BoardMessage,
  projects: readonly Project[],
): string {
  const ref = (post.scopeRef || post.eventUri || "").trim();
  if (/^forum:\/\/[^/]+\/global(?:\/|$)/.test(ref)) {
    return "全局论坛";
  }
  for (const p of projects) {
    const scope = p.forumScopeRef?.trim();
    if (scope && (ref === scope || ref.startsWith(`${scope}/`))) {
      return p.name?.trim() || p.projectId;
    }
  }
  const match = ref.match(/^forum:\/\/[^/]+\/project\.([^/]+)/);
  if (match?.[1]) {
    const pid = match[1];
    const proj = projects.find((p) => p.projectId === pid);
    return proj?.name?.trim() || pid;
  }
  return "全局论坛";
}

/**
 * 短词（< 3 字符）本地子串过滤：覆盖标题、正文、原始作者、可读 Agent 名、频道/标签、来源引用与论坛归属。
 * 彻底解决后端 FTS5 trigram 对 1~2 字中文搜索必空的问题。
 */
export function filterForumPostsLocally(
  posts: readonly BoardMessage[],
  query: string,
  opts: {
    readonly agents?: readonly Pick<Agent, "agentId" | "name">[];
    readonly projects?: readonly Project[];
  } = {},
): BoardMessage[] {
  const q = query.trim().toLowerCase();
  if (!q) return posts.slice();
  return posts.filter((p) => {
    const authorDisplay = resolveAgentDisplayName(p.from || "", opts.agents);
    const originLabel = resolveForumPostOriginLabel(p, opts.projects ?? []);
    const graduatedTag = p.refUris.some((u) => u.startsWith("room://")) ? "room→forum" : "";
    const haystack = [
      p.title,
      p.body,
      p.from,
      authorDisplay,
      p.channel,
      originLabel,
      graduatedTag,
      ...p.refUris,
    ]
      .join("\n")
      .toLowerCase();
    return haystack.includes(q);
  });
}

/** 按深链 ?uri= 或 ?seq= 定位目标帖子。 */
export function findForumPostByTarget(
  posts: readonly BoardMessage[],
  targetSeq?: bigint,
  targetUri?: string,
): BoardMessage | undefined {
  const uri = (targetUri || "").trim();
  if (uri) {
    const byUri = posts.find((p) => p.eventUri === uri);
    if (byUri) return byUri;
  }
  if (targetSeq !== undefined) {
    return posts.find((p) => getForumPostSeq(p) === targetSeq);
  }
  return undefined;
}
