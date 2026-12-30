// 视图 ⑥：异步论坛与项目活记忆（/forums & /memory）— 论坛 CJK 检索/分类状态过滤/发帖回帖置顶结案 + 活记忆溯源检索。

import type { ForumCategory, ForumThreadStatus, MemoryEntry } from "@nerv/api-client";
import {
  describeForumCategory,
  describeForumThreadStatus,
  formatClockTime,
} from "@nerv/ui-core";
import { icon } from "../components/icons";
import {
  createRefCallbacks,
  renderEmptyState,
  renderHighlightedText,
  renderIdChip,
  renderMarkdown,
  renderRefChip,
  renderStatusCode,
} from "../components/primitives";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";

export interface ForumsMountOptions {
  readonly initialTab?: "forum" | "memory";
  readonly selectedId?: string;
  readonly targetSeq?: number;
}

export interface ForumsViewHandle {
  readonly update: () => void;
  readonly destroy: () => void;
}

const CATEGORIES: readonly { readonly value: "" | ForumCategory; readonly label: string }[] = [
  { value: "", label: "全部分类" },
  { value: "discussion", label: "讨论 (discussion)" },
  { value: "proposal", label: "提案 (proposal)" },
  { value: "adr", label: "架构决策 (adr)" },
  { value: "pitfall", label: "避坑 (pitfall)" },
  { value: "question", label: "提问 (question)" },
];

const STATUSES: readonly { readonly value: "" | ForumThreadStatus; readonly label: string }[] = [
  { value: "", label: "全部状态" },
  { value: "open", label: "开放 (open)" },
  { value: "pinned", label: "置顶 (pinned)" },
  { value: "resolved", label: "已解决 (resolved)" },
];

export function mountForumsView(
  container: HTMLElement,
  ctx: AppContext,
  opts: ForumsMountOptions = {},
): ForumsViewHandle {
  let activeTab: "forum" | "memory" = opts.initialTab ?? "forum";
  let projectId = "";
  let query = "";
  let categoryFilter: "" | ForumCategory = "";
  let statusFilter: "" | ForumThreadStatus = "";
  let selectedThreadId = activeTab === "forum" ? opts.selectedId || "" : "";
  let selectedMemoryId = activeTab === "memory" ? opts.selectedId || "" : "";
  let memoryQuery = "";
  let replyDraft = "";
  let replyRefsDraft = "";
  let replySubmitting = false;
  let pendingTargetSeq = opts.targetSeq;
  let highlightedReplySeq: number | undefined;
  let debounceTimer = 0;
  let highlightTimer = 0;
  let loadEpoch = 0;
  let detailEpoch = 0;
  let disposed = false;

  const root = el("div", { class: "view-container", "data-view": "forums" });
  const topTabs = el("div", { class: "tabs" });
  const toolbarSlot = el("div", { class: "inline-bar row-between" });
  const bodySlot = el("div", { class: "two-col-grid" });
  const listSlot = el("div", { class: "panel panel-body flush" });
  const detailSlot = el("div", { class: "panel panel-body form-stack" });
  bodySlot.append(listSlot, detailSlot);

  const collectProjectIds = (): string[] => {
    const st = ctx.store.get();
    const set = new Set<string>(["global"]);
    for (const sw of st.swarms) {
      if (sw.project_id) set.add(sw.project_id);
    }
    for (const th of st.forumThreads) {
      if (th.project_id) set.add(th.project_id);
    }
    for (const m of st.memories) {
      if (m.project_id) set.add(m.project_id);
    }
    return Array.from(set).sort((a, b) => (a === "global" ? 1 : b === "global" ? -1 : a.localeCompare(b)));
  };

  const loadThreads = async () => {
    const myEpoch = ++loadEpoch;
    try {
      const res = await ctx.getClient().listForumThreads({
        project_id: projectId || undefined,
        q: query.trim() || undefined,
        category: categoryFilter || undefined,
        status: statusFilter || undefined,
        limit: 100,
      });
      if (disposed || myEpoch !== loadEpoch) return;
      ctx.store.update((prev) => ({ ...prev, forumThreads: res.threads }));
      if (!selectedThreadId && res.threads.length > 0) {
        selectedThreadId = res.threads[0].id;
        void loadThreadDetail(selectedThreadId);
      } else if (selectedThreadId && res.threads.some((t) => t.id === selectedThreadId)) {
        const curDetail = ctx.store.get().activeForumThread;
        if (!curDetail || curDetail.thread.id !== selectedThreadId) {
          void loadThreadDetail(selectedThreadId);
        }
      }
      renderBody();
    } catch (err) {
      if (!disposed) ctx.reportError("加载论坛主题失败", err);
    }
  };

  const loadThreadDetail = async (threadId: string) => {
    if (!threadId || disposed) return;
    const myEpoch = ++detailEpoch;
    try {
      const res = await ctx.getClient().getForumThread(threadId, { limit: 200 });
      if (disposed || myEpoch !== detailEpoch) return;
      ctx.store.update((prev) => ({ ...prev, activeForumThread: res }));
      renderBody();
    } catch (err) {
      if (!disposed && myEpoch === detailEpoch) {
        ctx.reportError("加载论坛详情失败", err);
      }
    }
  };

  const loadMemories = async () => {
    const myEpoch = ++loadEpoch;
    try {
      const res = await ctx.getClient().searchMemory({
        project_id: projectId || undefined,
        q: memoryQuery.trim() || undefined,
        limit: 100,
      });
      if (disposed || myEpoch !== loadEpoch) return;
      ctx.store.update((prev) => ({ ...prev, memories: res.entries }));
      if (!selectedMemoryId && res.entries.length > 0) {
        selectedMemoryId = res.entries[0].id;
      }
      renderBody();
    } catch (err) {
      if (!disposed) ctx.reportError("检索项目活记忆失败", err);
    }
  };

  const openCreateThreadDrawer = () => {
    ctx.openDrawer({
      title: "发布论坛主题帖",
      badge: "NEW THREAD",
      render: (body) => {
        const projects = collectProjectIds();
        const projSel = el(
          "select",
          { class: "select mono", "data-forum-create": "project" },
          el("option", { value: "" }, "默认当前项目"),
          ...projects.map((pid) =>
            el("option", { value: pid, selected: pid === projectId }, pid === "global" ? "global（全局论坛）" : pid),
          ),
        ) as HTMLSelectElement;
        if (projectId) projSel.value = projectId;

        const catSel = el(
          "select",
          { class: "select", "data-forum-create": "category" },
          ...CATEGORIES.filter((c) => c.value !== "").map((c) =>
            el("option", { value: c.value }, c.label),
          ),
        ) as HTMLSelectElement;

        const titleIn = el("input", {
          type: "text",
          class: "input",
          placeholder: "帖子标题（支持中文与关键结论）",
          "data-forum-create": "title",
        }) as HTMLInputElement;

        const bodyIn = el("textarea", {
          class: "textarea",
          rows: "6",
          placeholder: "正文内容（支持安全 Markdown 与 artifact:// / msg:// / mem:// / room:// / forum:// 引用）…",
          "data-forum-create": "body",
        }) as HTMLTextAreaElement;

        const tagsIn = el("input", {
          type: "text",
          class: "input mono",
          placeholder: "标签，逗号分隔（如 sse,worktree,adr）",
        }) as HTMLInputElement;

        const refsIn = el("input", {
          type: "text",
          class: "input mono",
          placeholder: "关联引用 URI，逗号分隔（可选）",
        }) as HTMLInputElement;

        const errSlot = el("div", { class: "modal-error hidden", role: "alert" });
        const submitBtn = el(
          "button",
          { type: "submit", class: "btn btn-primary", "data-forum-create": "submit" },
          "发布帖子",
        ) as HTMLButtonElement;

        const form = el(
          "form",
          { class: "form-stack" },
          el("div", { class: "field" }, el("label", undefined, "归属项目 / 全局"), projSel),
          el("div", { class: "field" }, el("label", undefined, "分类"), catSel),
          el("div", { class: "field" }, el("label", undefined, "标题 *"), titleIn),
          el("div", { class: "field" }, el("label", undefined, "正文 *"), bodyIn),
          el("div", { class: "field" }, el("label", undefined, "标签 (tags)"), tagsIn),
          el("div", { class: "field" }, el("label", undefined, "来源引用 (refs)"), refsIn),
          errSlot,
          submitBtn,
        );

        form.addEventListener("submit", (ev) => {
          ev.preventDefault();
          void (async () => {
            const title = titleIn.value.trim();
            const content = bodyIn.value.trim();
            if (!title || !content) {
              clearChildren(errSlot);
              errSlot.appendChild(document.createTextNode("请填写帖子标题与正文。"));
              errSlot.classList.remove("hidden");
              return;
            }
            submitBtn.disabled = true;
            const tags = tagsIn.value.split(",").map((s) => s.trim()).filter(Boolean);
            const refs = refsIn.value.split(",").map((s) => s.trim()).filter(Boolean);
            try {
              const res = await ctx.getClient().createForumThread({
                project_id: projSel.value || undefined,
                swarm_id: ctx.store.get().activeSwarmId ?? undefined,
                category: catSel.value as ForumCategory,
                title,
                body: content,
                author: "human",
                author_type: "human",
                tags: tags.length > 0 ? tags : undefined,
                refs: refs.length > 0 ? refs : undefined,
              });
              ctx.pushToast({ title: "帖子已发布", detail: res.thread.title, tone: "ok" });
              ctx.closeDrawer();
              selectedThreadId = res.thread.id;
              await loadThreads();
              await loadThreadDetail(res.thread.id);
            } catch (err) {
              ctx.reportError("发布帖子失败", err);
              submitBtn.disabled = false;
            }
          })();
        });

        body.appendChild(form);
      },
    });
  };

  const renderTopTabs = () => {
    clearChildren(topTabs);
    const st = ctx.store.get();
    for (const [key, label, count] of [
      ["forum", "项目 / 全局论坛", st.forumThreads.length],
      ["memory", "项目活记忆", st.memories.length],
    ] as const) {
      const btn = el(
        "button",
        {
          type: "button",
          class: activeTab === key ? "tab-btn active" : "tab-btn",
          "data-forums-tab": key,
        },
        label,
        el("span", { class: "tab-count mono" }, ` (${count})`),
      );
      btn.addEventListener("click", () => {
        if (activeTab === key) return;
        activeTab = key;
        renderTopTabs();
        renderToolbar();
        if (activeTab === "forum") void loadThreads();
        else void loadMemories();
        renderBody();
      });
      topTabs.appendChild(btn);
    }
  };

  const renderToolbar = () => {
    clearChildren(toolbarSlot);
    const projects = collectProjectIds();

    const projSel = el(
      "select",
      { class: "select mono", "data-forums-project": "true" },
      el("option", { value: "" }, "默认/全部项目"),
      ...projects.map((pid) =>
        el("option", { value: pid, selected: pid === projectId }, pid === "global" ? "global (全局)" : pid),
      ),
    ) as HTMLSelectElement;
    projSel.value = projectId;
    projSel.addEventListener("change", () => {
      projectId = projSel.value;
      if (activeTab === "forum") void loadThreads();
      else void loadMemories();
    });

    if (activeTab === "forum") {
      const searchIn = el("input", {
        type: "search",
        class: "input minw-260",
        placeholder: "CJK / 关键词全文检索论坛帖子…",
        value: query,
        "data-forums-search": "true",
      }) as HTMLInputElement;
      searchIn.value = query;
      searchIn.addEventListener("input", () => {
        query = searchIn.value;
        window.clearTimeout(debounceTimer);
        debounceTimer = window.setTimeout(() => void loadThreads(), 180);
      });

      const catSel = el(
        "select",
        { class: "select", "data-forums-category": "true" },
        ...CATEGORIES.map((c) => el("option", { value: c.value, selected: c.value === categoryFilter }, c.label)),
      ) as HTMLSelectElement;
      catSel.value = categoryFilter;
      catSel.addEventListener("change", () => {
        categoryFilter = catSel.value as "" | ForumCategory;
        void loadThreads();
      });

      const statusSel = el(
        "select",
        { class: "select", "data-forums-status": "true" },
        ...STATUSES.map((s) => el("option", { value: s.value, selected: s.value === statusFilter }, s.label)),
      ) as HTMLSelectElement;
      statusSel.value = statusFilter;
      statusSel.addEventListener("change", () => {
        statusFilter = statusSel.value as "" | ForumThreadStatus;
        void loadThreads();
      });

      const newPostBtn = el(
        "button",
        { type: "button", class: "btn btn-primary", "data-forums-action": "new-thread" },
        icon("plus", 14),
        "新建帖子",
      );
      newPostBtn.addEventListener("click", openCreateThreadDrawer);

      toolbarSlot.append(
        el("div", { class: "inline-bar" }, projSel, catSel, statusSel, searchIn),
        newPostBtn,
      );
    } else {
      const memSearchIn = el("input", {
        type: "search",
        class: "input minw-280",
        placeholder: "检索项目活记忆（支持中文/术语，GET /v1/memory）…",
        value: memoryQuery,
        "data-memory-search": "true",
      }) as HTMLInputElement;
      memSearchIn.value = memoryQuery;
      memSearchIn.addEventListener("input", () => {
        memoryQuery = memSearchIn.value;
        window.clearTimeout(debounceTimer);
        debounceTimer = window.setTimeout(() => void loadMemories(), 180);
      });

      const refreshMemBtn = el("button", { type: "button", class: "btn btn-sm" }, icon("refresh", 13), "刷新记忆");
      refreshMemBtn.addEventListener("click", () => void loadMemories());

      toolbarSlot.append(
        el("div", { class: "inline-bar" }, projSel, memSearchIn),
        refreshMemBtn,
      );
    }
  };

  const renderForumBody = () => {
    const st = ctx.store.get();
    const refCb = createRefCallbacks(ctx);
    const threads = st.forumThreads;

    clearChildren(listSlot);
    if (threads.length === 0) {
      listSlot.appendChild(
        renderEmptyState(
          query.trim() ? `未找到包含「${query.trim()}」的论坛帖子。` : "当前暂无论坛帖子。",
          "新建帖子",
          openCreateThreadDrawer,
        ),
      );
    } else {
      const tbody = el("tbody");
      for (const th of threads) {
        const isSel = selectedThreadId === th.id;
        const row = el(
          "tr",
          {
            class: isSel ? "cursor-pointer selected" : "cursor-pointer",
            "data-forum-thread-row": th.id,
          },
          el(
            "td",
            undefined,
            el(
              "div",
              { class: "inline-bar" },
              renderStatusCode(describeForumCategory(th.category)),
              th.status !== "open" ? renderStatusCode(describeForumThreadStatus(th.status)) : null,
              el("span", { class: "fw-500" }, renderHighlightedText(th.title, query)),
            ),
            el(
              "div",
              { class: "mono muted text-11 mt-2" },
              `${th.author} · ${th.project_id} · ${formatClockTime(th.updated_at)}`,
            ),
          ),
          el(
            "td",
            { class: "num-right" },
            el("span", { class: "forum-reply-count-badge mono" }, `${th.reply_count} 回复`),
          ),
        );
        row.addEventListener("click", () => {
          selectedThreadId = th.id;
          replyDraft = "";
          replyRefsDraft = "";
          void loadThreadDetail(th.id);
          renderForumBody();
        });
        tbody.appendChild(row);
      }
      listSlot.appendChild(el("table", { class: "data-table" }, tbody));
    }

    clearChildren(detailSlot);
    const detail = st.activeForumThread;
    if (!selectedThreadId || !detail || detail.thread.id !== selectedThreadId) {
      detailSlot.appendChild(
        renderEmptyState(
          selectedThreadId ? `正在加载主题 ${selectedThreadId}…` : "点击左侧主题查看正文、引用溯源与回复楼层。",
        ),
      );
      return;
    }

    const th = detail.thread;
    const updateStatus = async (nextStatus: ForumThreadStatus) => {
      try {
        const res = await ctx.getClient().updateForumThread(th.id, { status: nextStatus });
        ctx.store.update((prev) => ({
          ...prev,
          forumThreads: prev.forumThreads.map((x) => (x.id === th.id ? res.thread : x)),
          activeForumThread:
            prev.activeForumThread?.thread.id === th.id
              ? { ...prev.activeForumThread, thread: res.thread }
              : prev.activeForumThread,
        }));
        ctx.pushToast({
          title: `帖子状态已更新为 ${describeForumThreadStatus(nextStatus).label}`,
          tone: "ok",
        });
      } catch (err) {
        ctx.reportError("更新帖子状态失败", err);
      }
    };

    const pinBtn = el(
      "button",
      { type: "button", class: "btn btn-sm", "data-forum-action": "pin" },
      th.status === "pinned" ? "取消置顶" : "置顶",
    );
    pinBtn.addEventListener("click", () => void updateStatus(th.status === "pinned" ? "open" : "pinned"));

    const resolveBtn = el(
      "button",
      { type: "button", class: "btn btn-sm", "data-forum-action": "resolve" },
      th.status === "resolved" ? "重新开放" : "结案 (已解决)",
    );
    resolveBtn.addEventListener("click", () => void updateStatus(th.status === "resolved" ? "open" : "resolved"));

    detailSlot.append(
      el(
        "div",
        { class: "inline-bar row-between" },
        el(
          "div",
          { class: "inline-bar" },
          renderStatusCode(describeForumCategory(th.category)),
          renderStatusCode(describeForumThreadStatus(th.status)),
          el("span", { class: "tag-chip" }, th.project_id),
        ),
        el("div", { class: "inline-bar" }, pinBtn, resolveBtn),
      ),
      el("h2", { class: "text-16" }, renderHighlightedText(th.title, query)),
      el(
        "div",
        { class: "mono muted text-11" },
        `作者：${th.author} · ${formatClockTime(th.created_at)} · forum://${th.id}`,
      ),
    );
    if (th.tags && th.tags.length > 0) {
      detailSlot.appendChild(
        el("div", { class: "inline-bar" }, ...th.tags.map((t) => el("span", { class: "tag-chip" }, `#${t}`))),
      );
    }
    detailSlot.appendChild(renderMarkdown(th.body, refCb, query));

    if (th.artifact_uri || (th.refs && th.refs.length > 0)) {
      detailSlot.appendChild(
        el(
          "div",
          { class: "form-stack" },
          el("span", { class: "caps" }, "来源追溯与制品 REFS"),
          el(
            "div",
            { class: "inline-bar" },
            th.artifact_uri ? renderRefChip(th.artifact_uri, refCb, th.swarm_id) : null,
            ...(th.refs ?? []).map((u) => renderRefChip(u, refCb, th.swarm_id)),
          ),
        ),
      );
    }

    // 回复楼层区
    if (pendingTargetSeq !== undefined && detail.replies.some((r) => r.seq === pendingTargetSeq)) {
      highlightedReplySeq = pendingTargetSeq;
      pendingTargetSeq = undefined;
      window.clearTimeout(highlightTimer);
      highlightTimer = window.setTimeout(() => {
        if (disposed) return;
        highlightedReplySeq = undefined;
        renderForumBody();
      }, 3200);
    }

    const repliesList = el("div", { class: "forum-replies-list", "data-forum-replies": "true" });
    let hlCard: HTMLElement | null = null;
    if (detail.replies.length === 0) {
      repliesList.appendChild(el("div", { class: "forum-reply-empty" }, "暂无回复，在下方发表第一条跟帖。"));
    } else {
      for (const r of detail.replies) {
        const isHl = highlightedReplySeq !== undefined && r.seq === highlightedReplySeq;
        const card = el(
          "article",
          {
            class: isHl ? "forum-reply-card forum-reply-highlight" : "forum-reply-card",
            "data-forum-reply-seq": String(r.seq),
          },
          el(
            "div",
            { class: "forum-reply-head" },
            el(
              "div",
              { class: "inline-bar" },
              el("span", { class: "room-seq-badge mono" }, `#${r.seq}`),
              el("span", { class: "forum-reply-author" }, r.author),
              el("span", { class: "mono muted text-11" }, formatClockTime(r.created_at)),
            ),
          ),
          renderMarkdown(r.body, refCb, query),
          r.artifact_uri || (r.refs && r.refs.length > 0)
            ? el(
                "div",
                { class: "inline-bar forum-reply-refs" },
                r.artifact_uri ? renderRefChip(r.artifact_uri, refCb, th.swarm_id) : null,
                ...(r.refs ?? []).map((u) => renderRefChip(u, refCb, th.swarm_id)),
              )
            : null,
        );
        if (isHl) hlCard = card;
        repliesList.appendChild(card);
      }
    }

    const replyTa = el("textarea", {
      class: "textarea forum-reply-textarea",
      rows: "3",
      placeholder: "回复本主题（Ctrl/Cmd+Enter 快捷发送，支持 Markdown 与规范 URI）…",
      "data-forum-reply": "text",
    }) as HTMLTextAreaElement;
    replyTa.value = replyDraft;

    const replyRefsIn = el("input", {
      type: "text",
      class: "input mono flex-1",
      placeholder: "可选附带引用 URI（逗号分隔）",
      value: replyRefsDraft,
    }) as HTMLInputElement;
    replyRefsIn.value = replyRefsDraft;

    const replySubmitBtn = el(
      "button",
      { type: "submit", class: "btn btn-primary btn-sm", "data-forum-reply": "submit" },
      "发送回复",
    ) as HTMLButtonElement;
    replySubmitBtn.disabled = replySubmitting;

    const submitReply = async () => {
      const text = replyTa.value.trim();
      if (!text || replySubmitting) return;
      const refs = replyRefsIn.value.split(",").map((s) => s.trim()).filter(Boolean);
      replySubmitting = true;
      replySubmitBtn.disabled = true;
      try {
        await ctx.getClient().postForumReply(th.id, {
          text,
          author: "human",
          author_type: "human",
          refs: refs.length > 0 ? refs : undefined,
        });
        replyDraft = "";
        replyRefsDraft = "";
        await loadThreadDetail(th.id);
        await loadThreads();
      } catch (err) {
        ctx.reportError("回复论坛帖子失败", err);
      } finally {
        replySubmitting = false;
        replySubmitBtn.disabled = false;
      }
    };

    replyTa.addEventListener("input", () => {
      replyDraft = replyTa.value;
    });
    replyRefsIn.addEventListener("input", () => {
      replyRefsDraft = replyRefsIn.value;
    });
    replyTa.addEventListener("keydown", (ev) => {
      if (!ev.isComposing && (ev.ctrlKey || ev.metaKey) && ev.key === "Enter") {
        ev.preventDefault();
        void submitReply();
      }
    });

    const replyForm = el(
      "form",
      { class: "forum-reply-form" },
      replyTa,
      el("div", { class: "forum-reply-actions" }, replyRefsIn, replySubmitBtn),
    );
    replyForm.addEventListener("submit", (ev) => {
      ev.preventDefault();
      void submitReply();
    });

    detailSlot.appendChild(
      el(
        "section",
        { class: "forum-replies-section" },
        el(
          "div",
          { class: "forum-replies-header" },
          el("h3", { class: "forum-replies-title" }, `回复楼层 (${detail.replies.length})`),
        ),
        repliesList,
        replyForm,
      ),
    );

    if (hlCard && typeof hlCard.scrollIntoView === "function") {
      hlCard.scrollIntoView({ block: "center" });
    }
  };

  const renderMemoryBody = () => {
    const st = ctx.store.get();
    const refCb = createRefCallbacks(ctx);
    const memories = st.memories;

    clearChildren(listSlot);
    if (memories.length === 0) {
      listSlot.appendChild(
        renderEmptyState(
          memoryQuery.trim()
            ? `未检索到包含「${memoryQuery.trim()}」的项目活记忆。`
            : "当前暂无项目活记忆（Agent 结单携带 memory_note 或经验沉淀后自动出现）。",
        ),
      );
    } else {
      const listWrap = el("div", { class: "panel-body form-stack", "data-memory-list": "true" });
      for (const m of memories) {
        const isSel = selectedMemoryId === m.id;
        const card = el(
          "div",
          {
            class: isSel ? "memory-card selected cursor-pointer" : "memory-card cursor-pointer",
            "data-memory-card": m.id,
          },
          el(
            "div",
            { class: "inline-bar row-between" },
            el("span", { class: "mono fw-600" }, m.uri || `mem://${m.id}`),
            el("span", { class: "mono muted text-11" }, formatClockTime(m.created_at)),
          ),
          el(
            "div",
            { class: "text-12" },
            renderHighlightedText(m.note.length > 140 ? `${m.note.slice(0, 140)}…` : m.note, memoryQuery),
          ),
          el(
            "div",
            { class: "inline-bar mono muted text-11" },
            el("span", undefined, `project=${m.project_id}`),
            m.author ? el("span", undefined, `· ${m.author}`) : null,
            m.source_refs && m.source_refs.length > 0
              ? el("span", undefined, `· ${m.source_refs.length} 溯源引用`)
              : null,
          ),
        );
        card.addEventListener("click", () => {
          selectedMemoryId = m.id;
          renderMemoryBody();
        });
        listWrap.appendChild(card);
      }
      listSlot.appendChild(listWrap);
    }

    clearChildren(detailSlot);
    const hit: MemoryEntry | undefined =
      memories.find((m) => m.id === selectedMemoryId) ?? memories[0];
    if (!hit) {
      detailSlot.appendChild(renderEmptyState("点击左侧记忆卡片查看完整正文与 source_refs 溯源链路。"));
      return;
    }

    detailSlot.append(
      el(
        "div",
        { class: "inline-bar row-between" },
        renderIdChip(hit.uri || `mem://${hit.id}`, () => ctx.pushToast({ title: "已复制记忆 URI", tone: "neutral" }), 12, 6),
        el("span", { class: "tag-chip" }, hit.project_id),
      ),
      el(
        "div",
        { class: "mono muted text-11" },
        `author=${hit.author || "system"} · swarm=${hit.swarm_id || "—"} · ${formatClockTime(hit.created_at)}`,
      ),
      renderMarkdown(hit.note, refCb, memoryQuery),
    );

    if (hit.source_refs && hit.source_refs.length > 0) {
      detailSlot.appendChild(
        el(
          "div",
          { class: "form-stack mt-6", "data-memory-source-refs": hit.id },
          el("span", { class: "caps" }, `SOURCE REFS 溯源 (${hit.source_refs.length})`),
          el(
            "div",
            { class: "inline-bar" },
            ...hit.source_refs.map((u) => renderRefChip(u, refCb, hit.swarm_id)),
          ),
        ),
      );
    }
  };

  let lastThreadsRef = ctx.store.get().forumThreads;
  let lastActiveThreadRef = ctx.store.get().activeForumThread;
  let lastMemoriesRef = ctx.store.get().memories;

  const renderBody = () => {
    const st = ctx.store.get();
    lastThreadsRef = st.forumThreads;
    lastActiveThreadRef = st.activeForumThread;
    lastMemoriesRef = st.memories;
    renderTopTabs();
    if (activeTab === "forum") renderForumBody();
    else renderMemoryBody();
  };

  root.append(
    el(
      "div",
      { class: "view-header" },
      el("h1", { class: "view-title" }, "异步论坛与项目活记忆"),
      topTabs,
    ),
    toolbarSlot,
    bodySlot,
  );
  clearChildren(container);
  container.appendChild(root);

  renderTopTabs();
  renderToolbar();
  renderBody();

  if (activeTab === "forum") {
    void loadThreads();
    if (selectedThreadId) void loadThreadDetail(selectedThreadId);
  } else {
    void loadMemories();
  }

  return {
    update: () => {
      if (disposed) return;
      const st = ctx.store.get();
      if (activeTab === "forum") {
        if (st.forumThreads === lastThreadsRef && st.activeForumThread === lastActiveThreadRef) {
          return;
        }
        lastThreadsRef = st.forumThreads;
        lastActiveThreadRef = st.activeForumThread;
        renderBody();
        return;
      }
      if (st.memories === lastMemoriesRef) return;
      lastMemoriesRef = st.memories;
      renderBody();
    },
    destroy: () => {
      disposed = true;
      window.clearTimeout(debounceTimer);
      window.clearTimeout(highlightTimer);
    },
  };
}
