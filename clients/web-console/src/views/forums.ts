// 模块 ⑤：论坛广场（全部聚合 ↔ 全局论坛 ↔ 各项目论坛 + 跟帖楼层聚合与回帖 + 短词本地检索/FTS5 + 来源追溯与深链定位）— RFC-0003 §4.5。

import { IntentKind, OutcomeStatus, type BoardMessage } from "@nerv/sdk-ts";
import {
  formatClockTime,
  formatId,
  resolveAgentDisplayName,
  stableScopeFromURI,
} from "@nerv/ui-core";
import { icon } from "../components/icons";
import { openFormModal } from "../components/modal";
import {
  createRefCallbacks,
  renderEmptyState,
  renderHighlightedText,
  renderMarkdown,
  renderRefChip,
} from "../components/primitives";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";
import {
  buildForumRoutePath,
  dedupeAndSortForumPosts,
  filterForumPostsLocally,
  getForumPostSeq,
  groupForumThreads,
  isGlobalForumPost,
  resolveForumPostOriginLabel,
  resolveForumPostScopeRef,
  resolveForumTargetInThreads,
  resolveProjectForumScopeRef,
  resolveProjectScopeRefById,
  type ForumScopeMode,
  type ForumThread,
  type ForumThreadIndex,
} from "./forums-helpers";

export interface ForumsMountOptions {
  readonly targetSeq?: bigint;
  readonly targetUri?: string;
  readonly onRouteSync?: (path: string) => void;
}

export interface ForumsViewHandle {
  readonly update: () => void;
  readonly destroy: () => void;
}

export function mountForumsView(
  container: HTMLElement,
  ctx: AppContext,
  initialScope: ForumScopeMode = "all",
  initialProjectId?: string,
  initialQuery = "",
  opts: ForumsMountOptions = {},
): ForumsViewHandle {
  let scopeMode: ForumScopeMode = initialScope;
  let projectId = initialProjectId || (scopeMode === "project" ? ctx.store.get().projects[0]?.projectId || "" : "");
  let query = initialQuery;
  let allScopePosts: BoardMessage[] = [];
  let searchHits: BoardMessage[] = [];
  let threadIndex: ForumThreadIndex = groupForumThreads([]);
  let selectedThread: ForumThread | undefined;
  let pendingTargetSeq = opts.targetSeq;
  let pendingTargetUri = opts.targetUri?.trim() || undefined;
  let highlightedPostUri = "";
  let highlightedReplyUri = "";
  let highlightedReplyEl: HTMLElement | null = null;
  let pendingScrollToHighlight = false;
  let pendingScrollToReplyHighlight = false;
  let pendingScrollToReplyUri = "";
  let highlightTimer = 0;
  let replyHighlightTimer = 0;
  let replyTargetPost: BoardMessage | undefined;
  let replyDraft = "";
  let replySubmitting = false;
  let debounceTimer = 0;
  let loadEpoch = 0;
  let disposed = false;

  // 各作用域缓存（支撑「全部 (N) | 全局论坛 (N) | 各项目 (N)」真实主帖计数与 <3 字本地秒搜）
  let globalPostsCache: BoardMessage[] = [];
  const projectPostsCache = new Map<string, BoardMessage[]>();
  let loadedScopeSig = "";
  let loadedBucketsSig = "";
  let lastTabsSig = "";
  let lastAgentsSig = "";

  const refCb = createRefCallbacks(ctx);
  const root = el("div", { class: "view-container" });
  const scopeTabsBar = el("div", {
    class: "tabs forum-scope-tabs",
    "data-forum-scope-tabs": "true",
    role: "tablist",
    "aria-label": "论坛作用域切换",
  });
  const listSlot = el("div", { class: "panel panel-body flush" });
  const detailSlot = el("div", { class: "panel panel-body form-stack" });
  const hintLine = el("div", { class: "mono muted text-11" });

  const searchInput = el("input", {
    class: "input minw-260",
    type: "search",
    placeholder: "搜索帖子标题、正文、作者或引用…",
    value: query,
  }) as HTMLInputElement;

  const computeProjectsSig = (): string =>
    ctx.store
      .get()
      .projects.map((p) => `${p.projectId}:${p.name}:${p.forumScopeRef}`)
      .join(",");

  const computeBucketsSig = (): string => {
    const st = ctx.store.get();
    const extraProject =
      scopeMode === "project" && projectId && !st.projects.some((p) => p.projectId === projectId)
        ? projectId
        : "";
    return `${st.authorityId}|${computeProjectsSig()}|${extraProject}`;
  };

  const computeScopeSig = (): string => {
    const st = ctx.store.get();
    return `${st.authorityId}|${computeProjectsSig()}|${scopeMode}|${projectId}`;
  };

  const computeAgentsSig = (): string =>
    ctx.store
      .get()
      .agents.map((a) => `${a.agentId}:${a.name}`)
      .join(",");

  const syncRouteUrl = () => {
    const nextPath = buildForumRoutePath(scopeMode, projectId, query);
    if (opts.onRouteSync) {
      opts.onRouteSync(nextPath);
      return;
    }
    if (
      typeof window !== "undefined" &&
      window.history?.replaceState &&
      window.location &&
      `${window.location.pathname}${window.location.search}` !== nextPath
    ) {
      window.history.replaceState({}, "", nextPath);
    }
  };

  const getCachedPostsForActiveScope = (): BoardMessage[] => {
    if (scopeMode === "global") {
      return dedupeAndSortForumPosts([globalPostsCache]);
    }
    if (scopeMode === "project") {
      return dedupeAndSortForumPosts([projectPostsCache.get(projectId) ?? []]);
    }
    return dedupeAndSortForumPosts([globalPostsCache, ...projectPostsCache.values()]);
  };

  const triggerReplyHighlight = (replyUri: string) => {
    highlightedReplyUri = replyUri;
    pendingScrollToReplyHighlight = true;
    window.clearTimeout(replyHighlightTimer);
    replyHighlightTimer = window.setTimeout(() => {
      if (disposed) return;
      highlightedReplyUri = "";
      highlightedReplyEl?.classList.remove("forum-reply-highlight");
      highlightedReplyEl = null;
    }, 3200);
  };

  const resetReplyComposerState = () => {
    replyTargetPost = undefined;
    replyDraft = "";
  };

  // 仅当作用域/项目列表/主帖数签名变化时重绘顶部分段切换栏，防止心跳打断点击
  const renderScopeTabs = () => {
    const projects = ctx.store.get().projects;
    const allTotal = groupForumThreads(
      dedupeAndSortForumPosts([globalPostsCache, ...projectPostsCache.values()]),
    ).threads.length;
    const globalCount = groupForumThreads(globalPostsCache).threads.length;
    const projParts = projects.map((p) => ({
      project: p,
      label: p.name?.trim() || p.projectId,
      count: groupForumThreads(projectPostsCache.get(p.projectId) ?? []).threads.length,
    }));

    const sig = [
      scopeMode,
      projectId,
      allTotal,
      globalCount,
      ...projParts.map((x) => `${x.project.projectId}:${x.label}:${x.count}`),
    ].join("|");
    if (sig === lastTabsSig && scopeTabsBar.childElementCount > 0) return;
    lastTabsSig = sig;

    clearChildren(scopeTabsBar);

    const appendTab = (
      key: string,
      label: string,
      count: number,
      active: boolean,
      onClick: () => void,
      title?: string,
    ) => {
      const btn = el(
        "button",
        {
          type: "button",
          class: active ? "tab-btn active" : "tab-btn",
          "data-forum-scope-tab": key,
          "aria-selected": active ? "true" : "false",
          title,
        },
        label,
        el("span", { class: "tab-count mono" }, `(${count})`),
      );
      btn.addEventListener("click", onClick);
      scopeTabsBar.appendChild(btn);
    };

    appendTab("all", "全部", allTotal, scopeMode === "all", () => switchScope("all", ""));
    appendTab("global", "全局论坛", globalCount, scopeMode === "global", () => switchScope("global", ""));
    for (const item of projParts) {
      const pid = item.project.projectId;
      appendTab(
        `project:${pid}`,
        item.label,
        item.count,
        scopeMode === "project" && projectId === pid,
        () => switchScope("project", pid),
        pid,
      );
    }
  };

  const openComposeDrawer = () => {
    const st = ctx.store.get();
    const projects = st.projects;
    const defaultTarget =
      scopeMode === "global"
        ? "global"
        : scopeMode === "project" && projectId
          ? `project:${projectId}`
          : projects[0]
            ? `project:${projects[0].projectId}`
            : "global";

    ctx.openDrawer({
      title:
        scopeMode === "global"
          ? "发帖至全局论坛"
          : scopeMode === "project"
            ? `发帖至项目论坛 (${projects.find((p) => p.projectId === projectId)?.name || projectId})`
            : "发布论坛帖子",
      badge: "FORUM POST",
      render: (body) => {
        const targetSel = el(
          "select",
          { class: "select", "data-forum-compose-target": "true" },
          el("option", { value: "global", selected: defaultTarget === "global" }, "全局论坛 (Global Forum)"),
          ...projects.map((p) =>
            el(
              "option",
              { value: `project:${p.projectId}`, selected: defaultTarget === `project:${p.projectId}` },
              `项目论坛 · ${p.name?.trim() || p.projectId}`,
            ),
          ),
          ...(scopeMode === "project" && projectId && !projects.some((p) => p.projectId === projectId)
            ? [el("option", { value: `project:${projectId}`, selected: true }, `项目论坛 · ${projectId}`)]
            : []),
        ) as HTMLSelectElement;

        const titleIn = el("input", { class: "input", type: "text", placeholder: "帖子标题" }) as HTMLInputElement;
        const bodyIn = el("textarea", {
          class: "textarea",
          rows: "6",
          placeholder: "正文（支持安全 Markdown 与 board:// / room:// / forum:// / artifact:// 引用）…",
        }) as HTMLTextAreaElement;
        const refsIn = el("input", {
          class: "input mono",
          type: "text",
          placeholder: "引用 URI，逗号分隔（可选）",
        }) as HTMLInputElement;
        const btn = el("button", { type: "submit", class: "btn btn-primary" }, "发布帖子");
        const form = el(
          "form",
          { class: "form-stack" },
          el("div", { class: "field" }, el("label", undefined, "发布目标"), targetSel),
          el("div", { class: "field" }, el("label", undefined, "标题"), titleIn),
          el("div", { class: "field" }, el("label", undefined, "正文"), bodyIn),
          el("div", { class: "field" }, el("label", undefined, "关联引用 (ref_uris)"), refsIn),
          btn,
        );
        form.addEventListener("submit", (ev) => {
          ev.preventDefault();
          void (async () => {
            btn.disabled = true;
            const refs = refsIn.value
              .split(",")
              .map((s) => s.trim())
              .filter(Boolean);
            const curState = ctx.store.get();
            const auth = curState.authorityId || "local";
            const chosen = targetSel.value || defaultTarget;
            if (chosen === "global") {
              // R2-P1-01：OpKey.target_scope 严格使用不含 home_epoch 的稳定作用域 <auth>/forum_global/global
              const opKey = ctx.makeOpKey(stableScopeFromURI(`forum://${auth}/global/1`));
              await ctx.executeOp("发布全局论坛帖", opKey, () =>
                ctx.v1alpha1.globalForum.postGlobalForum({
                  opKey,
                  title: titleIn.value.trim(),
                  body: bodyIn.value.trim(),
                  refUris: refs,
                }),
              );
            } else {
              const targetProjId = chosen.replace(/^project:/, "") || projectId || "default";
              const scopeRef = resolveProjectScopeRefById(targetProjId, curState.projects, auth);
              // R2-P1-01：OpKey.target_scope 严格使用不含 home_epoch 的稳定作用域 <auth>/forum_project/<projectId>
              const opKey = ctx.makeOpKey(stableScopeFromURI(scopeRef));
              await ctx.executeOp("发布项目论坛帖", opKey, () =>
                ctx.clients.collab.postMessage({
                  opKey,
                  scopeRef,
                  intent: IntentKind.MESSAGE,
                  title: titleIn.value.trim(),
                  body: bodyIn.value.trim(),
                  refUris: refs,
                }),
              );
            }
            btn.disabled = false;
            ctx.closeDrawer();
            void loadPosts(true);
          })();
        });
        body.appendChild(form);
      },
    });
  };

  const renderDetail = () => {
    clearChildren(detailSlot);
    highlightedReplyEl = null;
    if (!selectedThread) {
      detailSlot.appendChild(renderEmptyState("点击左侧帖子查看全文、跟帖楼层、来源追溯与 trace_id 因果回放。"));
      return;
    }
    const thread = selectedThread;
    const st = ctx.store.get();
    const p = thread.root;
    const seq = getForumPostSeq(p);
    const authorLabel = resolveAgentDisplayName(p.from || "", st.agents);
    const originLabel = resolveForumPostOriginLabel(p, st.projects);
    const isGraduated = p.refUris.some((u) => u.startsWith("room://"));
    const traceBtn = el("button", { type: "button", class: "btn btn-sm" }, "因果回放 (QueryTrace)");
    const traceSlot = el("div", { class: "form-stack" });

    // 若之前选中的回复目标楼层属于当前主帖，同步到最新对象；否则回落回复主帖
    if (replyTargetPost) {
      const matched = thread.replies.find((e) => e.post.eventUri === replyTargetPost!.eventUri);
      replyTargetPost = matched?.post;
    }

    traceBtn.addEventListener("click", () => {
      void (async () => {
        const vals = await openFormModal({
          title: "因果回放 (QueryTrace)",
          badge: "CAUSAL TRACE",
          confirmLabel: "查询因果链",
          fields: [
            {
              name: "traceId",
              label: "Trace ID 或事件 URI",
              value: p.eventUri,
              placeholder: "输入 trace_id 或事件 URI",
              required: true,
              mono: true,
            },
          ],
        });
        const traceId = vals?.traceId.trim();
        if (!traceId) return;
        clearChildren(traceSlot);
        traceSlot.appendChild(el("div", { class: "muted mono" }, "正在拉取因果链…"));
        try {
          const res = await ctx.clients.collab.queryTrace({ traceId });
          clearChildren(traceSlot);
          traceSlot.appendChild(el("div", { class: "caps" }, `CAUSAL TRACE · ${res.events.length} EVENTS`));
          for (const ev of res.events) {
            const evAuthor = resolveAgentDisplayName(ev.from || "", ctx.store.get().agents);
            traceSlot.appendChild(
              el(
                "div",
                { class: "mono trace-row" },
                `${formatClockTime(ev.createdAt)} · ${evAuthor} · ${ev.body.slice(0, 80)}`,
              ),
            );
          }
        } catch (err) {
          clearChildren(traceSlot);
          traceSlot.appendChild(
            el("div", { class: "muted" }, `查询失败：${err instanceof Error ? err.message : String(err)}`),
          );
        }
      })();
    });

    detailSlot.append(
      el(
        "div",
        { class: "inline-bar row-between" },
        el(
          "div",
          { class: "inline-bar" },
          seq !== undefined ? el("span", { class: "room-seq-badge mono" }, `#${seq.toString()}`) : null,
          el("h2", { class: "text-16" }, renderHighlightedText(p.title || "(无标题)", query)),
        ),
        el(
          "div",
          { class: "inline-bar" },
          el("span", { class: "id-chip" }, originLabel),
          isGraduated ? el("span", { class: "status-code tone-ok" }, "room → forum") : null,
        ),
      ),
      el(
        "div",
        { class: "mono muted", "data-forum-detail-author": p.from || "" },
        `作者：${authorLabel}${p.from && authorLabel !== p.from ? ` (${formatId(p.from, 8, 4)})` : ""} · ${formatClockTime(p.createdAt)} · uri=${formatId(p.eventUri, 14, 8)}`,
      ),
      renderMarkdown(p.body, refCb, query),
    );
    if (p.refUris.length > 0) {
      detailSlot.appendChild(
        el(
          "div",
          { class: "form-stack" },
          el("div", { class: "caps" }, "来源追溯 REFS"),
          el("div", { class: "inline-bar" }, ...p.refUris.map((u) => renderRefChip(u, refCb))),
        ),
      );
    }
    detailSlot.append(el("div", { class: "inline-bar" }, traceBtn), traceSlot);

    // ===== 回复楼层列表与底部回帖区 =====
    const repliesList = el("div", {
      class: "forum-replies-list",
      "data-forum-replies-list": "true",
    });

    const targetBar = el("div", {
      class: "forum-reply-target-bar",
      "data-forum-reply-target": "true",
    });
    const replyBodyIn = el("textarea", {
      class: "textarea forum-reply-textarea",
      rows: "3",
      "data-forum-reply-field": "body",
      placeholder: "回复主帖…（Ctrl/Cmd+Enter 快捷发送，支持 Markdown）",
    }) as HTMLTextAreaElement;
    replyBodyIn.value = replyDraft;

    const syncReplyTargetUI = () => {
      clearChildren(targetBar);
      const agents = ctx.store.get().agents;
      if (replyTargetPost) {
        const targetSeq = getForumPostSeq(replyTargetPost);
        const targetAuthor = resolveAgentDisplayName(replyTargetPost.from || "", agents);
        const seqLabel = targetSeq !== undefined ? `#${targetSeq.toString()}` : "该楼层";
        const cancelBtn = el(
          "button",
          {
            type: "button",
            class: "btn btn-sm",
            "data-forum-reply-action": "cancel-target",
          },
          "取消回复此楼",
        );
        cancelBtn.addEventListener("click", () => {
          replyTargetPost = undefined;
          syncReplyTargetUI();
          if (typeof replyBodyIn.focus === "function") replyBodyIn.focus();
        });
        targetBar.append(
          el("span", { class: "mono" }, `正在回复 ${seqLabel} · ${targetAuthor}`),
          cancelBtn,
        );
        replyBodyIn.setAttribute(
          "placeholder",
          `回复 ${seqLabel}…（Ctrl/Cmd+Enter 快捷发送，支持 Markdown）`,
        );
      } else {
        targetBar.appendChild(
          el("span", { class: "mono" }, seq !== undefined ? `回复主帖 #${seq.toString()}` : "回复主帖"),
        );
        replyBodyIn.setAttribute(
          "placeholder",
          "回复主帖…（Ctrl/Cmd+Enter 快捷发送，支持 Markdown）",
        );
      }
    };

    let highlightedReplyCard: HTMLElement | null = null;
    let scrollToReplyCard: HTMLElement | null = null;

    if (thread.replies.length === 0) {
      repliesList.appendChild(el("div", { class: "forum-reply-empty" }, "暂无回复，在下方发表第一条跟帖。"));
    } else {
      for (const entry of thread.replies) {
        const reply = entry.post;
        const rSeq = getForumPostSeq(reply);
        const rAuthor = resolveAgentDisplayName(reply.from || "", st.agents);
        const isHighlighted = Boolean(highlightedReplyUri && reply.eventUri === highlightedReplyUri);
        const parentSeq = entry.directParent ? getForumPostSeq(entry.directParent) : undefined;
        const parentHintText = entry.directParent
          ? entry.isReplyToRoot
            ? `回复主帖${parentSeq !== undefined ? ` #${parentSeq.toString()}` : ""}`
            : `回复 #${parentSeq?.toString() ?? "?"} · ${resolveAgentDisplayName(entry.directParent.from || "", st.agents)}`
          : "";

        const replyFloorBtn = el(
          "button",
          {
            type: "button",
            class: "btn btn-sm",
            "data-forum-reply-to-uri": reply.eventUri,
            "data-forum-reply-to-seq": rSeq?.toString(),
          },
          "回复此楼",
        );
        replyFloorBtn.addEventListener("click", () => {
          replyTargetPost = reply;
          syncReplyTargetUI();
          if (typeof replyBodyIn.focus === "function") replyBodyIn.focus();
        });

        const card = el(
          "article",
          {
            class: isHighlighted ? "forum-reply-card forum-reply-highlight" : "forum-reply-card",
            "data-forum-reply-uri": reply.eventUri,
            "data-forum-reply-seq": rSeq?.toString(),
          },
          el(
            "div",
            { class: "forum-reply-head" },
            el(
              "div",
              { class: "inline-bar" },
              rSeq !== undefined
                ? el("span", { class: "room-seq-badge mono", "data-forum-reply-floor-seq": rSeq.toString() }, `#${rSeq.toString()}`)
                : null,
              el("span", { class: "forum-reply-author", "data-forum-reply-author": reply.from || "" }, rAuthor),
              el("span", { class: "mono muted text-11" }, formatClockTime(reply.createdAt)),
              parentHintText
                ? el(
                    "span",
                    {
                      class: "forum-reply-parent-hint mono",
                      "data-forum-reply-parent-seq": parentSeq?.toString(),
                    },
                    parentHintText,
                  )
                : null,
            ),
            replyFloorBtn,
          ),
          renderMarkdown(reply.body, refCb, query),
          reply.refUris.length > 0
            ? el("div", { class: "inline-bar forum-reply-refs" }, ...reply.refUris.map((u) => renderRefChip(u, refCb)))
            : null,
        );

        if (isHighlighted) highlightedReplyCard = card;
        if (pendingScrollToReplyUri && reply.eventUri === pendingScrollToReplyUri) scrollToReplyCard = card;
        repliesList.appendChild(card);
      }
    }

    const submitBtn = el(
      "button",
      {
        type: "submit",
        class: "btn btn-primary btn-sm",
        "data-forum-reply-action": "submit",
      },
      "发送回复",
    ) as HTMLButtonElement;
    submitBtn.disabled = replySubmitting;

    const submitReply = async () => {
      if (replySubmitting) return;
      const bodyText = replyBodyIn.value.trim();
      if (!bodyText) return;

      replySubmitting = true;
      submitBtn.disabled = true;

      const curState = ctx.store.get();
      const auth = curState.authorityId || "local";
      const target = replyTargetPost ?? thread.root;
      const isGlobal = isGlobalForumPost(thread.root);
      const scopeRef = resolveForumPostScopeRef(thread.root, auth);
      // R2-P1-01：OpKey.target_scope 严格使用不含 home_epoch 的稳定作用域
      const opKey = ctx.makeOpKey(stableScopeFromURI(scopeRef));
      // 后端 ValidateEventRef 校验完整 EventRef（含 32 字节 eventDigest），直接透传目标帖原始 ref
      const parents = target.ref ? [target.ref] : [];

      let submitted = false;
      try {
        // 后端 PostMessage / PostGlobalForum 均不要求 title 非空，回复留空以避免 FTS5 误命中主帖标题
        const res = isGlobal
          ? await ctx.executeOp("发表全局论坛回复", opKey, () =>
              ctx.v1alpha1.globalForum.postGlobalForum({
                opKey,
                title: "",
                body: bodyText,
                parents,
                refUris: [],
              }),
            )
          : await ctx.executeOp("发表项目论坛回复", opKey, () =>
              ctx.clients.collab.postMessage({
                opKey,
                scopeRef,
                intent: IntentKind.MESSAGE,
                title: "",
                body: bodyText,
                parents,
                refUris: [],
              }),
            );

        if (res && res.result?.status !== OutcomeStatus.REJECTED) {
          submitted = true;
          replyDraft = "";
          replyBodyIn.value = "";
          replyTargetPost = undefined;
          const created = isGlobal
            ? (res as { post?: BoardMessage }).post
            : (res as { message?: BoardMessage }).message;
          if (created?.eventUri) pendingScrollToReplyUri = created.eventUri;
        }
      } finally {
        replySubmitting = false;
        submitBtn.disabled = false;
      }

      if (submitted && !disposed) {
        await loadPosts(true, true);
      }
    };

    replyBodyIn.addEventListener("input", () => {
      replyDraft = replyBodyIn.value;
    });
    replyBodyIn.addEventListener("keydown", (ev) => {
      const ke = ev as KeyboardEvent;
      if ((ke.ctrlKey || ke.metaKey) && ke.key === "Enter") {
        ke.preventDefault();
        void submitReply();
      }
    });
    submitBtn.addEventListener("click", (ev) => {
      ev.preventDefault();
      void submitReply();
    });

    const replyForm = el(
      "form",
      { class: "forum-reply-form", "data-forum-reply-form": "true" },
      targetBar,
      replyBodyIn,
      el(
        "div",
        { class: "forum-reply-actions" },
        el("span", { class: "mono muted text-12" }, "Ctrl/Cmd + Enter 快捷发送"),
        submitBtn,
      ),
    );
    replyForm.addEventListener("submit", (ev) => {
      ev.preventDefault();
      void submitReply();
    });

    syncReplyTargetUI();

    const repliesSection = el(
      "section",
      { class: "forum-replies-section", "data-forum-replies-section": "true" },
      el(
        "div",
        { class: "forum-replies-header" },
        el("h3", { class: "forum-replies-title" }, `回复楼层 (${thread.replies.length})`),
      ),
      repliesList,
      replyForm,
    );
    detailSlot.appendChild(repliesSection);

    if (highlightedReplyCard) {
      highlightedReplyEl = highlightedReplyCard;
      if (pendingScrollToReplyHighlight) {
        pendingScrollToReplyHighlight = false;
        if (typeof highlightedReplyCard.scrollIntoView === "function") {
          highlightedReplyCard.scrollIntoView({ block: "center" });
        }
      }
    } else if (scrollToReplyCard) {
      pendingScrollToReplyUri = "";
      if (typeof scrollToReplyCard.scrollIntoView === "function") {
        scrollToReplyCard.scrollIntoView({ block: "center" });
      }
    }
  };

  const renderList = () => {
    clearChildren(listSlot);
    const isSearchMode = query.trim().length > 0;
    const isEmpty = isSearchMode ? searchHits.length === 0 : threadIndex.threads.length === 0;

    if (isEmpty) {
      listSlot.appendChild(
        renderEmptyState(
          isSearchMode ? `未找到包含「${query.trim()}」的帖子。` : "暂无帖子。",
          "发布新帖",
          openComposeDrawer,
        ),
      );
      return;
    }

    const st = ctx.store.get();
    const tbody = el("tbody");
    let highlightedRow: HTMLTableRowElement | null = null;

    if (!isSearchMode) {
      // 浏览模式：仅平铺顶层主帖（最新活跃在前），回帖收归主帖并展示「N 条回复」徽标
      for (const thread of threadIndex.threads) {
        const p = thread.root;
        const seq = getForumPostSeq(p);
        const authorLabel = resolveAgentDisplayName(p.from || "", st.agents);
        const originLabel = resolveForumPostOriginLabel(p, st.projects);
        const replyCount = thread.replies.length;
        const isGraduated = p.refUris.some((u) => u.startsWith("room://"));
        const isSelected = selectedThread?.root.eventUri === p.eventUri;
        const isHighlighted = Boolean(highlightedPostUri && p.eventUri === highlightedPostUri);
        const rowCls = [
          "cursor-pointer",
          isSelected ? "selected" : "",
          isHighlighted ? "forum-row-highlight" : "",
        ]
          .filter(Boolean)
          .join(" ");

        const row = el(
          "tr",
          {
            class: rowCls,
            "data-forum-post-uri": p.eventUri,
            "data-forum-post-seq": seq?.toString(),
            "data-forum-reply-count": String(replyCount),
          },
          el(
            "td",
            undefined,
            el(
              "div",
              { class: "inline-bar" },
              seq !== undefined ? el("span", { class: "mono muted" }, `#${seq.toString()}`) : null,
              el("span", { class: "fw-500" }, renderHighlightedText(p.title || p.body.slice(0, 48), query)),
              scopeMode === "all" ? el("span", { class: "id-chip" }, originLabel) : null,
            ),
            el(
              "div",
              { class: "mono muted mt-2", title: p.from || undefined },
              `${authorLabel} · ${formatClockTime(p.createdAt)}`,
            ),
          ),
          el(
            "td",
            { class: "num-right" },
            el(
              "div",
              { class: "forum-list-meta-col" },
              isGraduated ? el("span", { class: "status-code tone-ok" }, "room→forum") : null,
              replyCount > 0
                ? el(
                    "span",
                    { class: "forum-reply-count-badge mono", "data-forum-reply-badge": String(replyCount) },
                    `${replyCount} 条回复`,
                  )
                : !isGraduated && p.parents.length > 0
                  ? el("span", { class: "muted mono text-12" }, "跟帖")
                  : null,
            ),
          ),
        );
        row.addEventListener("click", () => {
          if (selectedThread?.root.eventUri !== thread.root.eventUri) {
            resetReplyComposerState();
          }
          selectedThread = thread;
          highlightedPostUri = "";
          highlightedReplyUri = "";
          pendingScrollToReplyHighlight = false;
          renderList();
          renderDetail();
        });
        if (isHighlighted) highlightedRow = row;
        tbody.appendChild(row);
      }
    } else {
      // 搜索模式：展示命中条目；若命中跟帖，点击自动打开所属主帖并高亮定位该跟帖楼层
      for (const hit of searchHits) {
        const seq = getForumPostSeq(hit);
        const authorLabel = resolveAgentDisplayName(hit.from || "", st.agents);
        const originLabel = resolveForumPostOriginLabel(hit, st.projects);
        const ownerThread = threadIndex.threadByUri.get(hit.eventUri);
        const isReplyHit = Boolean(ownerThread && ownerThread.root.eventUri !== hit.eventUri);
        const isGraduated = hit.refUris.some((u) => u.startsWith("room://"));
        const isSelected = ownerThread
          ? isReplyHit
            ? selectedThread?.root.eventUri === ownerThread.root.eventUri && highlightedReplyUri === hit.eventUri
            : selectedThread?.root.eventUri === ownerThread.root.eventUri && !highlightedReplyUri
          : selectedThread?.root.eventUri === hit.eventUri;
        const isHighlighted = Boolean(highlightedPostUri && hit.eventUri === highlightedPostUri);
        const rowCls = [
          "cursor-pointer",
          isSelected ? "selected" : "",
          isHighlighted ? "forum-row-highlight" : "",
        ]
          .filter(Boolean)
          .join(" ");
        const rootTitle =
          ownerThread?.root.title ||
          (ownerThread ? `#${getForumPostSeq(ownerThread.root)?.toString() ?? ""}` : "");

        const row = el(
          "tr",
          {
            class: rowCls,
            "data-forum-post-uri": hit.eventUri,
            "data-forum-post-seq": seq?.toString(),
            "data-forum-hit-kind": isReplyHit ? "reply" : "root",
          },
          el(
            "td",
            undefined,
            el(
              "div",
              { class: "inline-bar" },
              seq !== undefined ? el("span", { class: "mono muted" }, `#${seq.toString()}`) : null,
              isReplyHit ? el("span", { class: "forum-search-reply-tag" }, "跟帖") : null,
              el("span", { class: "fw-500" }, renderHighlightedText(hit.title || hit.body.slice(0, 48), query)),
              scopeMode === "all" ? el("span", { class: "id-chip" }, originLabel) : null,
            ),
            el(
              "div",
              { class: "mono muted mt-2", title: hit.from || undefined },
              isReplyHit && rootTitle
                ? `${authorLabel} · ${formatClockTime(hit.createdAt)} · 主帖：${rootTitle}`
                : `${authorLabel} · ${formatClockTime(hit.createdAt)}`,
            ),
          ),
          el(
            "td",
            { class: "num-right" },
            el(
              "div",
              { class: "forum-list-meta-col" },
              isReplyHit
                ? el("span", { class: "muted mono text-12" }, "定位楼层")
                : ownerThread && ownerThread.replies.length > 0
                  ? el(
                      "span",
                      {
                        class: "forum-reply-count-badge mono",
                        "data-forum-reply-badge": String(ownerThread.replies.length),
                      },
                      `${ownerThread.replies.length} 条回复`,
                    )
                  : isGraduated
                    ? el("span", { class: "status-code tone-ok" }, "room→forum")
                    : null,
            ),
          ),
        );
        row.addEventListener("click", () => {
          const nextThread: ForumThread = ownerThread ?? {
            root: hit,
            replies: [],
            lastActivityPost: hit,
          };
          if (selectedThread?.root.eventUri !== nextThread.root.eventUri) {
            resetReplyComposerState();
          }
          selectedThread = nextThread;
          highlightedPostUri = "";
          if (isReplyHit) {
            triggerReplyHighlight(hit.eventUri);
          } else {
            highlightedReplyUri = "";
            pendingScrollToReplyHighlight = false;
          }
          renderList();
          renderDetail();
        });
        if (isHighlighted) highlightedRow = row;
        tbody.appendChild(row);
      }
    }

    listSlot.appendChild(el("table", { class: "data-table" }, tbody));
    if (pendingScrollToHighlight && highlightedRow) {
      pendingScrollToHighlight = false;
      if (typeof highlightedRow.scrollIntoView === "function") {
        highlightedRow.scrollIntoView({ block: "center" });
      }
    }
  };

  const applySelectionAndHighlight = (preserveSelectedRoot = false) => {
    const isSearchMode = query.trim().length > 0;
    const allAvailable = dedupeAndSortForumPosts([allScopePosts, searchHits]);

    if (pendingTargetSeq !== undefined || pendingTargetUri) {
      const resolved = resolveForumTargetInThreads(
        threadIndex,
        allAvailable,
        pendingTargetSeq,
        pendingTargetUri,
      );
      if (resolved) {
        selectedThread = resolved.thread;
        pendingTargetSeq = undefined;
        pendingTargetUri = undefined;
        if (resolved.isReply) {
          highlightedPostUri = "";
          pendingScrollToHighlight = false;
          triggerReplyHighlight(resolved.targetPost.eventUri);
        } else {
          highlightedReplyUri = "";
          pendingScrollToReplyHighlight = false;
          highlightedPostUri = resolved.thread.root.eventUri;
          pendingScrollToHighlight = true;
          window.clearTimeout(highlightTimer);
          highlightTimer = window.setTimeout(() => {
            if (disposed) return;
            highlightedPostUri = "";
            renderList();
          }, 3200);
        }
        return;
      }
    }

    if (isSearchMode) {
      if (preserveSelectedRoot && selectedThread) {
        const kept = threadIndex.threadByUri.get(selectedThread.root.eventUri);
        if (kept) {
          selectedThread = kept;
          return;
        }
      }
      if (searchHits.length === 0) {
        selectedThread = undefined;
        return;
      }
      if (selectedThread) {
        const currentStillHit = searchHits.some(
          (h) => threadIndex.threadByUri.get(h.eventUri)?.root.eventUri === selectedThread!.root.eventUri,
        );
        if (currentStillHit) {
          selectedThread = threadIndex.threadByUri.get(selectedThread.root.eventUri) ?? selectedThread;
          return;
        }
      }
      const firstHit = searchHits[0]!;
      const owner = threadIndex.threadByUri.get(firstHit.eventUri) ?? {
        root: firstHit,
        replies: [],
        lastActivityPost: firstHit,
      };
      selectedThread = owner;
      if (owner.root.eventUri !== firstHit.eventUri) {
        triggerReplyHighlight(firstHit.eventUri);
      } else {
        highlightedReplyUri = "";
        pendingScrollToReplyHighlight = false;
      }
      return;
    }

    if (selectedThread) {
      const kept = threadIndex.threadByUri.get(selectedThread.root.eventUri);
      selectedThread = kept ?? threadIndex.threads[0];
    } else if (threadIndex.threads.length > 0) {
      selectedThread = threadIndex.threads[0];
    }
  };

  const fetchAllScopeBuckets = async (): Promise<{
    globalPosts: BoardMessage[];
    projectMap: Map<string, BoardMessage[]>;
  }> => {
    const st = ctx.store.get();
    const auth = st.authorityId || "local";
    const projects = st.projects;

    const globalPromise = ctx.v1alpha1?.globalForum?.browseGlobalForum
      ? ctx.v1alpha1.globalForum
          .browseGlobalForum({ limit: 50 })
          .then((res) => res.posts)
          .catch(() => [] as BoardMessage[])
      : Promise.resolve([] as BoardMessage[]);

    const projectTargets: Array<{ projectId: string; scopeRef: string }> = projects.map((p) => ({
      projectId: p.projectId,
      scopeRef: resolveProjectForumScopeRef(p, auth),
    }));
    if (
      scopeMode === "project" &&
      projectId &&
      !projectTargets.some((t) => t.projectId === projectId)
    ) {
      projectTargets.push({
        projectId,
        scopeRef: resolveProjectScopeRefById(projectId, projects, auth),
      });
    }

    const projectPromises = projectTargets.map(async (target) => {
      const list = ctx.clients?.collab?.browseForum
        ? await ctx.clients.collab
            .browseForum({ scopeRef: target.scopeRef, limit: 50 })
            .then((res) => res.posts)
            .catch(() => [] as BoardMessage[])
        : [];
      return [target.projectId, dedupeAndSortForumPosts([list])] as const;
    });

    const [globalRaw, projEntries] = await Promise.all([globalPromise, Promise.all(projectPromises)]);
    return {
      globalPosts: dedupeAndSortForumPosts([globalRaw]),
      projectMap: new Map(projEntries),
    };
  };

  const searchBackendScopes = async (trimmed: string): Promise<BoardMessage[]> => {
    const st = ctx.store.get();
    const auth = st.authorityId || "local";
    const projects = st.projects;

    if (scopeMode === "global") {
      if (!ctx.v1alpha1?.globalForum?.searchGlobalForum) return [];
      const res = await ctx.v1alpha1.globalForum
        .searchGlobalForum({ query: trimmed, limit: 50 })
        .catch(() => ({ matches: [] as BoardMessage[] }));
      return dedupeAndSortForumPosts([res.matches]);
    }

    if (scopeMode === "project") {
      if (!ctx.clients?.collab?.searchForum) return [];
      const scopeRef = resolveProjectScopeRefById(projectId, projects, auth);
      const res = await ctx.clients.collab
        .searchForum({ scopeRef, query: trimmed, limit: 50 })
        .catch(() => ({ matches: [] as BoardMessage[] }));
      return dedupeAndSortForumPosts([res.matches]);
    }

    // 「全部」视图：并发检索全局论坛 + 全部项目论坛并合并去重
    const globalSearch = ctx.v1alpha1?.globalForum?.searchGlobalForum
      ? ctx.v1alpha1.globalForum
          .searchGlobalForum({ query: trimmed, limit: 50 })
          .then((res) => res.matches)
          .catch(() => [] as BoardMessage[])
      : Promise.resolve([] as BoardMessage[]);

    const projectSearches = projects.map((p) => {
      if (!ctx.clients?.collab?.searchForum) return Promise.resolve([] as BoardMessage[]);
      const scopeRef = resolveProjectForumScopeRef(p, auth);
      return ctx.clients.collab
        .searchForum({ scopeRef, query: trimmed, limit: 50 })
        .then((res) => res.matches)
        .catch(() => [] as BoardMessage[]);
    });

    const [globalHits, ...projHits] = await Promise.all([globalSearch, ...projectSearches]);
    return dedupeAndSortForumPosts([globalHits, ...projHits]);
  };

  const loadPosts = async (forceBucketsRefresh = false, preserveSelectedRoot = false) => {
    const myEpoch = ++loadEpoch;
    const st = ctx.store.get();
    if (scopeMode === "project" && !projectId && st.projects[0]) {
      projectId = st.projects[0].projectId;
    }
    const scopeSig = computeScopeSig();
    const bucketsSig = computeBucketsSig();
    loadedScopeSig = scopeSig;
    lastAgentsSig = computeAgentsSig();

    const needBuckets = forceBucketsRefresh || bucketsSig !== loadedBucketsSig;
    if (needBuckets) {
      const fetched = await fetchAllScopeBuckets();
      if (disposed || myEpoch !== loadEpoch) return;
      globalPostsCache = fetched.globalPosts;
      projectPostsCache.clear();
      for (const [pid, list] of fetched.projectMap) {
        projectPostsCache.set(pid, list);
      }
      loadedBucketsSig = bucketsSig;
    }

    allScopePosts = getCachedPostsForActiveScope();
    const trimmed = query.trim();
    if (trimmed.length === 0) {
      hintLine.textContent = "";
      searchHits = [];
      threadIndex = groupForumThreads(allScopePosts);
    } else if (trimmed.length < 3) {
      const cur = ctx.store.get();
      searchHits = filterForumPostsLocally(allScopePosts, trimmed, {
        agents: cur.agents,
        projects: cur.projects,
      });
      threadIndex = groupForumThreads(allScopePosts);
      hintLine.textContent = `本地即时匹配「${trimmed}」命中 ${searchHits.length} 条（输入 ≥3 字同步启用后端 FTS5 检索）`;
    } else {
      searchHits = await searchBackendScopes(trimmed);
      if (disposed || myEpoch !== loadEpoch) return;
      threadIndex = groupForumThreads(dedupeAndSortForumPosts([allScopePosts, searchHits]));
      hintLine.textContent = `全文检索「${trimmed}」命中 ${searchHits.length} 条`;
    }

    applySelectionAndHighlight(preserveSelectedRoot);
    renderScopeTabs();
    renderList();
    renderDetail();
  };

  const switchScope = (nextMode: ForumScopeMode, nextProjectId: string) => {
    if (scopeMode === nextMode && projectId === nextProjectId) return;
    scopeMode = nextMode;
    projectId = nextProjectId;
    selectedThread = undefined;
    highlightedPostUri = "";
    highlightedReplyUri = "";
    pendingTargetSeq = undefined;
    pendingTargetUri = undefined;
    resetReplyComposerState();
    syncRouteUrl();
    renderScopeTabs();
    void loadPosts(false);
  };

  searchInput.addEventListener("input", () => {
    query = searchInput.value;
    window.clearTimeout(debounceTimer);
    debounceTimer = window.setTimeout(() => {
      syncRouteUrl();
      void loadPosts(false);
    }, 180);
  });

  const postBtn = el("button", { type: "button", class: "btn btn-primary" }, icon("plus", 14), "发帖");
  postBtn.addEventListener("click", openComposeDrawer);

  root.append(
    el(
      "div",
      { class: "view-header" },
      el("h1", { class: "view-title" }, "论坛广场"),
      el("div", { class: "inline-bar" }, searchInput, postBtn),
    ),
    scopeTabsBar,
    hintLine,
    el("div", { class: "two-col-grid" }, listSlot, detailSlot),
  );
  clearChildren(container);
  container.appendChild(root);
  renderScopeTabs();
  void loadPosts(true);

  return {
    update: () => {
      if (disposed) return;
      const st = ctx.store.get();
      if (scopeMode === "project" && !projectId && st.projects[0]) {
        projectId = st.projects[0].projectId;
      }
      const nextScopeSig = computeScopeSig();
      if (nextScopeSig !== loadedScopeSig) {
        void loadPosts(true);
        return;
      }
      renderScopeTabs();
      const nextAgentsSig = computeAgentsSig();
      if (nextAgentsSig !== lastAgentsSig) {
        lastAgentsSig = nextAgentsSig;
        renderList();
        renderDetail();
      }
    },
    destroy: () => {
      disposed = true;
      window.clearTimeout(debounceTimer);
      window.clearTimeout(highlightTimer);
      window.clearTimeout(replyHighlightTimer);
    },
  };
}
