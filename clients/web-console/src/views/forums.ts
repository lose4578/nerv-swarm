// 模块 ⑤：论坛广场（Project Forum ↔ Global Forum + CJK 即时检索 + 来源追溯与因果回放）— RFC-0003 §4.5。

import { IntentKind, type BoardMessage } from "@nerv/sdk-ts";
import { formatClockTime, formatId, stableScopeFromURI } from "@nerv/ui-core";
import { icon } from "../components/icons";
import { openFormModal } from "../components/modal";
import {
  renderEmptyState,
  renderHighlightedText,
  renderMarkdown,
  renderRefChip,
} from "../components/primitives";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";

export function mountForumsView(
  container: HTMLElement,
  ctx: AppContext,
  initialScope: "project" | "global" = "global",
  initialProjectId?: string,
  initialQuery = "",
): { update: () => void } {
  let scopeMode: "project" | "global" = initialScope;
  let projectId = initialProjectId || ctx.store.get().projects[0]?.projectId || "";
  let query = initialQuery;
  let posts: BoardMessage[] = [];
  let selectedPost: BoardMessage | undefined;
  let debounceTimer = 0;

  const refCb = { resolveRef: (uri: string) => ctx.resolveRefCached(uri) };
  const root = el("div", { class: "view-container" });
  const listSlot = el("div", { class: "panel panel-body flush" });
  const detailSlot = el("div", { class: "panel panel-body form-stack" });
  const hintLine = el("div", { class: "mono muted text-11" });

  const searchInput = el("input", {
    class: "input minw-260",
    type: "search",
    placeholder: "CJK 即时全文检索（FTS5 trigram）…",
    value: query,
  }) as HTMLInputElement;

  const scopeSel = el("select", { class: "select" }) as HTMLSelectElement;

  // S2-P2-01：冷启动 projects 快照到达后动态刷新论坛作用域下拉项
  const syncScopeOptions = () => {
    const projects = ctx.store.get().projects;
    if (!projectId && projects[0]) projectId = projects[0].projectId;
    clearChildren(scopeSel);
    scopeSel.appendChild(
      el("option", { value: "global", selected: scopeMode === "global" }, "Global Forum（全局广场）"),
    );
    for (const p of projects) {
      scopeSel.appendChild(
        el(
          "option",
          { value: `project:${p.projectId}`, selected: scopeMode === "project" && projectId === p.projectId },
          `Project: ${p.name} (${p.projectId})`,
        ),
      );
    }
  };
  syncScopeOptions();

  const openComposeDrawer = () => {
    ctx.openDrawer({
      title: scopeMode === "global" ? "发帖至 Global Forum" : `发帖至 Project Forum (${projectId})`,
      badge: "FORUM POST",
      render: (body) => {
        const titleIn = el("input", { class: "input", type: "text", placeholder: "帖子标题" }) as HTMLInputElement;
        const bodyIn = el("textarea", { class: "textarea", rows: "6", placeholder: "正文（支持安全 Markdown 与 board:// / room:// / artifact:// 引用）…" }) as HTMLTextAreaElement;
        const refsIn = el("input", { class: "input mono", type: "text", placeholder: "引用 URI，逗号分隔（可选）" }) as HTMLInputElement;
        const btn = el("button", { type: "submit", class: "btn btn-primary" }, "发布帖子");
        const form = el(
          "form",
          { class: "form-stack" },
          el("div", { class: "field" }, el("label", undefined, "标题"), titleIn),
          el("div", { class: "field" }, el("label", undefined, "正文"), bodyIn),
          el("div", { class: "field" }, el("label", undefined, "关联引用 (ref_uris)"), refsIn),
          btn,
        );
        form.addEventListener("submit", (ev) => {
          ev.preventDefault();
          void (async () => {
            btn.disabled = true;
            const refs = refsIn.value.split(",").map((s) => s.trim()).filter(Boolean);
            const auth = ctx.store.get().authorityId || "local";
            if (scopeMode === "global") {
              // R2-P1-01：OpKey.target_scope 严格使用不含 home_epoch 的稳定作用域 <auth>/forum_global/global
              const opKey = ctx.makeOpKey(stableScopeFromURI(`forum://${auth}/global/1`));
              await ctx.executeOp("发布 Global 论坛帖", opKey, () =>
                ctx.v1alpha1.globalForum.postGlobalForum({
                  opKey,
                  title: titleIn.value.trim(),
                  body: bodyIn.value.trim(),
                  refUris: refs,
                }),
              );
            } else {
              const scopeRef = `forum://${auth}/project.${projectId || "default"}/1`;
              // R2-P1-01：OpKey.target_scope 严格使用不含 home_epoch 的稳定作用域 <auth>/forum_project/<projectId>
              const opKey = ctx.makeOpKey(stableScopeFromURI(scopeRef));
              await ctx.executeOp("发布 Project 论坛帖", opKey, () =>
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
            void loadPosts();
          })();
        });
        body.appendChild(form);
      },
    });
  };

  const renderDetail = () => {
    clearChildren(detailSlot);
    if (!selectedPost) {
      detailSlot.appendChild(renderEmptyState("点击左侧帖子查看全文、来源追溯与 trace_id 因果回放。"));
      return;
    }
    const p = selectedPost;
    const isGraduated = p.refUris.some((u) => u.startsWith("room://"));
    const traceBtn = el("button", { type: "button", class: "btn btn-sm" }, "因果回放 (QueryTrace)");
    const traceSlot = el("div", { class: "form-stack" });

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
            traceSlot.appendChild(
              el(
                "div",
                { class: "mono trace-row" },
                `${formatClockTime(ev.createdAt)} · ${ev.from} · ${ev.body.slice(0, 80)}`,
              ),
            );
          }
        } catch (err) {
          clearChildren(traceSlot);
          traceSlot.appendChild(el("div", { class: "muted" }, `查询失败：${err instanceof Error ? err.message : String(err)}`));
        }
      })();
    });

    detailSlot.append(
      el(
        "div",
        { class: "inline-bar row-between" },
        el("h2", { class: "text-16" }, renderHighlightedText(p.title || "(无标题)", query)),
        isGraduated ? el("span", { class: "status-code tone-ok" }, "room → forum") : null,
      ),
      el(
        "div",
        { class: "mono muted" },
        `author=${p.from || "—"} · ${formatClockTime(p.createdAt)} · uri=${formatId(p.eventUri, 14, 8)}`,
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
  };

  const renderList = () => {
    clearChildren(listSlot);
    if (posts.length === 0) {
      listSlot.appendChild(renderEmptyState("暂无帖子。", "发布新帖", openComposeDrawer));
      return;
    }
    const tbody = el("tbody");
    for (const p of posts) {
      const row = el(
        "tr",
        { class: selectedPost?.eventUri === p.eventUri ? "selected cursor-pointer" : "cursor-pointer" },
        el(
          "td",
          undefined,
          el("div", { class: "fw-500" }, renderHighlightedText(p.title || p.body.slice(0, 48), query)),
          el("div", { class: "mono muted" }, `${p.from || "—"} · ${formatClockTime(p.createdAt)}`),
        ),
        el(
          "td",
          { class: "num-right" },
          p.refUris.some((u) => u.startsWith("room://")) ? "room→forum" : `${p.parents.length} ↳`,
        ),
      );
      row.addEventListener("click", () => {
        selectedPost = p;
        renderList();
        renderDetail();
      });
      tbody.appendChild(row);
    }
    listSlot.appendChild(el("table", { class: "data-table" }, tbody));
  };

  const loadPosts = async () => {
    const trimmed = query.trim();
    hintLine.textContent =
      trimmed.length > 0 && trimmed.length < 3
        ? "提示：FTS5 trigram 索引建议输入 ≥3 字以获得精确中文子串命中"
        : "";
    try {
      if (scopeMode === "global") {
        if (trimmed.length >= 2) {
          const res = await ctx.v1alpha1.globalForum.searchGlobalForum({ query: trimmed, limit: 50 });
          posts = res.matches;
        } else {
          const res = await ctx.v1alpha1.globalForum.browseGlobalForum({ limit: 50 });
          posts = res.posts;
        }
      } else {
        const auth = ctx.store.get().authorityId || "local";
        const scopeRef = `forum://${auth}/project.${projectId || "default"}/1`;
        if (trimmed.length >= 2) {
          const res = await ctx.clients.collab.searchForum({ scopeRef, query: trimmed, limit: 50 });
          posts = res.matches;
        } else {
          const res = await ctx.clients.collab.browseForum({ scopeRef, limit: 50 });
          posts = res.posts;
        }
      }
      if (!selectedPost && posts.length > 0) selectedPost = posts[0];
    } catch {
      posts = [];
    }
    renderList();
    renderDetail();
  };

  scopeSel.addEventListener("change", () => {
    if (scopeSel.value === "global") {
      scopeMode = "global";
    } else {
      scopeMode = "project";
      projectId = scopeSel.value.replace(/^project:/, "");
    }
    selectedPost = undefined;
    void loadPosts();
  });

  searchInput.addEventListener("input", () => {
    query = searchInput.value;
    window.clearTimeout(debounceTimer);
    debounceTimer = window.setTimeout(() => void loadPosts(), 200);
  });

  const postBtn = el("button", { type: "button", class: "btn btn-primary" }, icon("plus", 14), "发帖");
  postBtn.addEventListener("click", openComposeDrawer);

  root.append(
    el(
      "div",
      { class: "view-header" },
      el("h1", { class: "view-title" }, "论坛广场"),
      el("div", { class: "inline-bar" }, scopeSel, searchInput, postBtn),
    ),
    hintLine,
    el("div", { class: "two-col-grid" }, listSlot, detailSlot),
  );
  clearChildren(container);
  container.appendChild(root);
  void loadPosts();

  return {
    update: () => {
      syncScopeOptions();
    },
  };
}
