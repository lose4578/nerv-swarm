// 论坛广场纯函数辅助模块：作用域解析、最新倒序合并去重、跟帖楼层归拢、短词本地检索与深链匹配。

import { ScopeKind, type Agent, type BoardMessage, type EventRef, type Project } from "@nerv/sdk-ts";
import {
  extractSeqFromRefUri,
  resolveAgentDisplayName,
  timestampToMs,
} from "@nerv/ui-core";

export type ForumScopeMode = "all" | "global" | "project";

export interface ForumReplyEntry {
  readonly post: BoardMessage;
  /** 本列表内解析到的直接父帖（主帖或某条跟帖），用于渲染回复对象提示。 */
  readonly directParent?: BoardMessage;
  /** 直接父帖是否就是所属主帖根。 */
  readonly isReplyToRoot: boolean;
}

export interface ForumThread {
  readonly root: BoardMessage;
  /** 按时间 / seq 正序排列的全部跟帖楼层（含多级回复）。 */
  readonly replies: readonly ForumReplyEntry[];
  /** 本主题最新活跃消息（主帖与全部跟帖中最新者），用于左栏最新活跃排序。 */
  readonly lastActivityPost: BoardMessage;
}

export interface ForumThreadIndex {
  /** 按最新活跃倒序排列的顶层主帖（含未匹配到父帖的孤儿跟帖，确保零丢内容）。 */
  readonly threads: readonly ForumThread[];
  /** 任意消息（主帖或跟帖）eventUri -> 所属 ForumThread。 */
  readonly threadByUri: ReadonlyMap<string, ForumThread>;
  /** 任意消息 EventRef 键 -> 所属 ForumThread。 */
  readonly threadByRefKey: ReadonlyMap<string, ForumThread>;
  /** 任意消息 eventUri -> 原始 BoardMessage。 */
  readonly postByUri: ReadonlyMap<string, BoardMessage>;
}

export interface ForumTargetResolution {
  readonly thread: ForumThread;
  readonly targetPost: BoardMessage;
  readonly isReply: boolean;
}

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

/** 构造 EventRef 的精确匹配键（严格包含 streamKey 四元组与 seq，避免跨作用域 seq 碰撞）。 */
export function forumEventRefKey(ref?: EventRef): string | undefined {
  const sk = ref?.streamKey;
  if (!ref || !sk || ref.seq <= 0n) return undefined;
  return `${sk.authorityId}|${sk.scopeKind}|${sk.scopeId}|${sk.homeEpoch.toString()}|${ref.seq.toString()}`;
}

/** 帖子正序比较器：按时间升序，同时间按 seq 升序（用于回复楼层正序展示）。 */
export function compareForumPostsOldestFirst(a: BoardMessage, b: BoardMessage): number {
  const ta = timestampToMs(a.createdAt) ?? 0;
  const tb = timestampToMs(b.createdAt) ?? 0;
  if (ta !== tb) return ta - tb;
  const sa = getForumPostSeq(a) ?? 0n;
  const sb = getForumPostSeq(b) ?? 0n;
  if (sa !== sb) return sa < sb ? -1 : 1;
  return a.eventUri.localeCompare(b.eventUri);
}

/** 判断帖子是否归属全局论坛。 */
export function isGlobalForumPost(post: BoardMessage): boolean {
  if (post.ref?.streamKey?.scopeKind === ScopeKind.FORUM_GLOBAL) return true;
  const ref = (post.scopeRef || post.eventUri || "").trim();
  return /^forum:\/\/[^/]+\/global(?:\/|$)/.test(ref);
}

/** 解析帖子所属论坛的规范 scope_ref（用于回帖投递与 OpKey target_scope 构造）。 */
export function resolveForumPostScopeRef(post: BoardMessage, authorityId: string): string {
  const explicit = post.scopeRef?.trim();
  if (explicit) return explicit;
  const uri = post.eventUri?.trim();
  if (uri && uri.startsWith("forum://")) {
    const idx = uri.lastIndexOf("/");
    if (idx > "forum://".length) return uri.slice(0, idx);
  }
  const sk = post.ref?.streamKey;
  const auth = sk?.authorityId?.trim() || authorityId.trim() || "local";
  if (sk) {
    const epoch = sk.homeEpoch > 0n ? sk.homeEpoch.toString() : "1";
    if (sk.scopeKind === ScopeKind.FORUM_GLOBAL) {
      return `forum://${auth}/global/${epoch}`;
    }
    return `forum://${auth}/project.${sk.scopeId || "default"}/${epoch}`;
  }
  return `forum://${auth}/global/1`;
}

/**
 * 依据 BoardMessage.parents（精确匹配 ref.streamKey + ref.seq）将跟帖归拢到顶层主帖：
 * - 兼容多级嵌套回复（回复跟帖仍归属同一顶层主帖，并保留直接父帖信息）；
 * - 遇到引用环时自动按环中最早帖子破环，绝不死循环也不丢消息；
 * - 若带 parents 的跟帖父帖不在当前列表内（孤儿跟帖），仍保留为独立可见顶层条目不丢内容；
 * - 顶层主帖按「最新活跃在前」排序，主帖内跟帖按时间 / seq 正序排列。
 */
export function groupForumThreads(posts: readonly BoardMessage[]): ForumThreadIndex {
  const uniquePosts = dedupeAndSortForumPosts([posts]);
  const byRefKey = new Map<string, BoardMessage>();
  const postByUri = new Map<string, BoardMessage>();

  for (const post of uniquePosts) {
    if (post.eventUri) postByUri.set(post.eventUri, post);
    const key = forumEventRefKey(post.ref);
    if (key) byRefKey.set(key, post);
  }

  const findDirectParent = (post: BoardMessage): BoardMessage | undefined => {
    for (const parentRef of post.parents) {
      const key = forumEventRefKey(parentRef);
      if (!key) continue;
      const parent = byRefKey.get(key);
      if (parent && parent !== post) return parent;
    }
    return undefined;
  };

  const directParentMap = new Map<BoardMessage, BoardMessage>();
  const rootMap = new Map<BoardMessage, BoardMessage>();

  for (const post of uniquePosts) {
    const directParent = findDirectParent(post);
    if (!directParent) {
      rootMap.set(post, post);
      continue;
    }
    directParentMap.set(post, directParent);

    const visited = new Set<BoardMessage>([post]);
    let cur = directParent;
    while (true) {
      visited.add(cur);
      const next = findDirectParent(cur);
      if (!next) {
        rootMap.set(post, cur);
        break;
      }
      if (visited.has(next)) {
        // 检测到环：选取环中时间/seq 最早的帖子作为稳定主帖根，保证零消息丢失。
        const cycleNodes: BoardMessage[] = [next];
        let walker = findDirectParent(next);
        while (walker && walker !== next && !cycleNodes.includes(walker)) {
          cycleNodes.push(walker);
          walker = findDirectParent(walker);
        }
        cycleNodes.sort(compareForumPostsOldestFirst);
        rootMap.set(post, cycleNodes[0]!);
        break;
      }
      cur = next;
    }
  }

  const repliesByRoot = new Map<BoardMessage, ForumReplyEntry[]>();
  const roots: BoardMessage[] = [];
  for (const post of uniquePosts) {
    const root = rootMap.get(post) ?? post;
    if (root === post) {
      roots.push(post);
      if (!repliesByRoot.has(post)) repliesByRoot.set(post, []);
    } else {
      const list = repliesByRoot.get(root) ?? [];
      const directParent = directParentMap.get(post);
      list.push({
        post,
        directParent,
        isReplyToRoot: directParent === root,
      });
      repliesByRoot.set(root, list);
    }
  }

  const threads: ForumThread[] = roots.map((root) => {
    const replies = (repliesByRoot.get(root) ?? []).slice().sort((a, b) =>
      compareForumPostsOldestFirst(a.post, b.post),
    );
    let lastActivityPost = root;
    for (const entry of replies) {
      if (compareForumPostsNewestFirst(entry.post, lastActivityPost) < 0) {
        lastActivityPost = entry.post;
      }
    }
    return { root, replies, lastActivityPost };
  });

  threads.sort((a, b) => compareForumPostsNewestFirst(a.lastActivityPost, b.lastActivityPost));

  const threadByUri = new Map<string, ForumThread>();
  const threadByRefKey = new Map<string, ForumThread>();
  for (const thread of threads) {
    const members = [thread.root, ...thread.replies.map((r) => r.post)];
    for (const member of members) {
      if (member.eventUri) threadByUri.set(member.eventUri, thread);
      const key = forumEventRefKey(member.ref);
      if (key) threadByRefKey.set(key, thread);
    }
  }

  return { threads, threadByUri, threadByRefKey, postByUri };
}

/** 按深链 ?uri= 或 ?seq= 定位目标帖子及其归属主帖（命中跟帖时返回对应主帖并标记 isReply=true）。 */
export function resolveForumTargetInThreads(
  index: ForumThreadIndex,
  posts: readonly BoardMessage[],
  targetSeq?: bigint,
  targetUri?: string,
): ForumTargetResolution | undefined {
  const hit = findForumPostByTarget(posts, targetSeq, targetUri);
  if (!hit) return undefined;
  const thread =
    (hit.eventUri ? index.threadByUri.get(hit.eventUri) : undefined) ??
    (forumEventRefKey(hit.ref) ? index.threadByRefKey.get(forumEventRefKey(hit.ref)!) : undefined);
  if (!thread) return undefined;
  return {
    thread,
    targetPost: hit,
    isReply: thread.root.eventUri !== hit.eventUri,
  };
}
