// 「添加节点」抽屉向导：签发一次性 Join Token、展示一键入网命令、倒计时、实时上线反馈与令牌管理。

import { NodeLifecycleState, NodeTrack, type Node as NervNode } from "@nerv/sdk-ts";
import { JoinTokenState, type JoinTokenRecord } from "@nerv/sdk-ts/v1alpha1";
import {
  formatId,
  formatRelativeTime,
  NODE_STATE_SEMANTICS,
  NODE_TRACK_LABELS,
} from "@nerv/ui-core";
import { openConfirmModal } from "../components/modal";
import { renderIdChip, renderStatusCode } from "../components/primitives";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";

const TOKEN_STATE_LABELS: Record<JoinTokenState, { code: string; tone: "ok" | "idle" | "danger" | "warn" }> = {
  [JoinTokenState.UNSPECIFIED]: { code: "UNKNOWN", tone: "idle" },
  [JoinTokenState.ACTIVE]: { code: "ACTIVE", tone: "ok" },
  [JoinTokenState.USED]: { code: "USED", tone: "idle" },
  [JoinTokenState.REVOKED]: { code: "REVOKED", tone: "danger" },
  [JoinTokenState.EXPIRED]: { code: "EXPIRED", tone: "warn" },
};

function quoteShellArg(val: string): string {
  return /[\s"'\\]/.test(val) ? JSON.stringify(val) : val;
}

/** 构造默认入网命令（优先展示服务端返回的 join_command，缺失时兜底拼装）。 */
export function buildJoinCommandFallback(hubUrl: string, joinToken: string): string {
  const hub = hubUrl.trim() || "http://127.0.0.1:7420";
  return `nervctl node join --hub ${quoteShellArg(hub)} --token ${quoteShellArg(joinToken)}`;
}

/** 将过期时间戳格式化为可读倒计时文本。 */
export function formatCountdownSeconds(expiresAtSeconds: bigint, nowMs = Date.now()): string {
  const remainSec = Math.floor(Number(expiresAtSeconds) - nowMs / 1000);
  if (remainSec <= 0) return "已过期";
  const hrs = Math.floor(remainSec / 3600);
  const mins = Math.floor((remainSec % 3600) / 60);
  const secs = remainSec % 60;
  const pad = (n: number) => String(n).padStart(2, "0");
  return hrs > 0 ? `${hrs}:${pad(mins)}:${pad(secs)}` : `${pad(mins)}:${pad(secs)}`;
}

export interface NodeJoinWizardOptions {
  readonly onApproveNode?: (node: NervNode) => void;
}

/** 打开「添加节点」抽屉向导（对接 v1alpha1.nodeJoin 与实时 watchNodeBeacons）。 */
export function openNodeJoinWizardDrawer(
  ctx: AppContext,
  opts: NodeJoinWizardOptions = {},
): void {
  ctx.openDrawer({
    title: "添加节点向导",
    badge: "NODE JOIN",
    render: (body) => {
      let disposed = false;
      let countdownTimer = 0;
      let issuedExpiresSec: bigint | null = null;
      let expectedNodeId = "";
      const beaconAbort = new AbortController();
      const baselineNodeIds = new Set(ctx.store.get().nodes.map((n) => n.nodeId));
      let arrivedNode: NervNode | undefined;
      let tokens: readonly JoinTokenRecord[] = [];
      let tokensError = "";

      const trackSel = el(
        "select",
        { class: "select", "data-wizard-field": "track" },
        el("option", { value: String(NodeTrack.USER_OWNED), selected: true }, "USER_OWNED（本人常驻节点）"),
        el("option", { value: String(NodeTrack.TAGGED) }, "TAGGED（共享/计费标签节点）"),
        el("option", { value: String(NodeTrack.TEMPORARY) }, "TEMPORARY（临时沙箱节点）"),
        el("option", { value: String(NodeTrack.STANDALONE) }, "STANDALONE（单机节点）"),
      ) as HTMLSelectElement;

      const ttlSel = el(
        "select",
        { class: "select", "data-wizard-field": "ttl" },
        el("option", { value: "600" }, "10 分钟 (600s)"),
        el("option", { value: "1800", selected: true }, "30 分钟 (1800s)"),
        el("option", { value: "3600" }, "1 小时 (3600s)"),
        el("option", { value: "86400" }, "24 小时 (86400s)"),
      ) as HTMLSelectElement;

      const nodeIdIn = el("input", {
        class: "input mono",
        type: "text",
        placeholder: "可选：建议节点 ID（如 gpu-worker-1）",
        "data-wizard-field": "suggestedNodeId",
      }) as HTMLInputElement;

      const hubHintIn = el("input", {
        class: "input mono",
        type: "text",
        value: ctx.origin,
        placeholder: "Hub HTTP 地址（如 http://100.64.0.10:7420）",
        "data-wizard-field": "hubEndpointHint",
      }) as HTMLInputElement;

      const swarmsIn = el("input", {
        class: "input mono",
        type: "text",
        placeholder: "可选：允许接入的 Swarm ID，逗号分隔",
        "data-wizard-field": "allowedSwarms",
      }) as HTMLInputElement;

      const submitBtn = el(
        "button",
        { type: "submit", class: "btn btn-primary", "data-wizard-action": "create-token" },
        "生成一次性入网令牌",
      ) as HTMLButtonElement;

      const issuedSlot = el("div", { class: "form-stack" });
      const liveArrivalSlot = el("div", { class: "form-stack" });
      const tokensSlot = el("div", { class: "form-stack" });

      const copyText = (label: string, text: string) => {
        if (typeof navigator !== "undefined" && navigator.clipboard) {
          void navigator.clipboard.writeText(text);
        }
        ctx.pushToast({ title: `已复制${label}`, tone: "ok" });
      };

      const renderLiveArrival = () => {
        clearChildren(liveArrivalSlot);
        if (!arrivedNode) {
          liveArrivalSlot.appendChild(
            el(
              "div",
              { class: "muted mono text-11" },
              "正在监听 watchNodeBeacons… 目标机器执行上方入网命令后将在此实时反馈上线状态。",
            ),
          );
          return;
        }
        const n = arrivedNode;
        const goApproveBtn = el(
          "button",
          {
            type: "button",
            class: n.state === NodeLifecycleState.PENDING ? "btn btn-signal btn-sm" : "btn btn-sm",
            "data-wizard-action": "approve-arrived-node",
          },
          n.state === NodeLifecycleState.PENDING ? "一键直达审批 →" : "查看节点详情 →",
        );
        goApproveBtn.addEventListener("click", () => {
          if (opts.onApproveNode) {
            opts.onApproveNode(n);
          } else {
            ctx.navigate(`/nodes/${encodeURIComponent(n.nodeId)}`);
          }
        });

        liveArrivalSlot.appendChild(
          el(
            "div",
            { class: "wizard-live-banner", "data-wizard-arrived-node": n.nodeId },
            el(
              "div",
              { class: "inline-bar row-between" },
              el(
                "div",
                { class: "inline-bar" },
                renderStatusCode(NODE_STATE_SEMANTICS[n.state]),
                el("strong", { class: "mono" }, n.nodeId),
              ),
              goApproveBtn,
            ),
            el(
              "div",
              { class: "mono muted text-11 mt-4" },
              `${n.beacon?.os || "—"}/${n.beacon?.arch || "—"} · Harness: ${n.beacon?.harnesses.join(", ") || "探测中"}`,
            ),
          ),
        );
      };

      const maybeCaptureArrivedNode = (n: NervNode) => {
        if (!n.nodeId) return;
        const matchesSuggested = expectedNodeId !== "" && n.nodeId === expectedNodeId;
        const isFreshPending = n.state === NodeLifecycleState.PENDING && !baselineNodeIds.has(n.nodeId);
        const isFreshAny = !baselineNodeIds.has(n.nodeId);
        if (matchesSuggested || isFreshPending || isFreshAny || arrivedNode?.nodeId === n.nodeId) {
          arrivedNode = n;
          renderLiveArrival();
        }
      };

      const startBeaconWatch = () => {
        void (async () => {
          try {
            for await (const frame of ctx.clients.mesh.watchNodeBeacons({}, { signal: beaconAbort.signal })) {
              if (disposed || beaconAbort.signal.aborted) break;
              if (frame.node?.nodeId) {
                maybeCaptureArrivedNode(frame.node);
              }
            }
          } catch {
            // 流断开或关闭抽屉时静默结束，store 订阅仍作补充
          }
        })();
      };

      const unsubStore = ctx.store.subscribe((st) => {
        if (disposed) return;
        for (const n of st.nodes) {
          maybeCaptureArrivedNode(n);
        }
      });

      const renderTokenList = () => {
        clearChildren(tokensSlot);
        if (tokensError) {
          tokensSlot.appendChild(el("div", { class: "muted text-12" }, `读取令牌列表失败：${tokensError}`));
          return;
        }
        if (tokens.length === 0) {
          tokensSlot.appendChild(el("div", { class: "muted text-12" }, "当前无活跃的一次性入网令牌。"));
          return;
        }
        const tbody = el("tbody");
        for (const t of tokens) {
          const stMeta = TOKEN_STATE_LABELS[t.state] ?? TOKEN_STATE_LABELS[JoinTokenState.UNSPECIFIED];
          const revokeBtn =
            t.state === JoinTokenState.ACTIVE
              ? el("button", { type: "button", class: "btn btn-danger btn-sm", "data-revoke-token": t.tokenId }, "吊销")
              : el("span", { class: "muted text-11" }, "—");
          if (t.state === JoinTokenState.ACTIVE) {
            revokeBtn.addEventListener("click", () => {
              void (async () => {
                const ok = await openConfirmModal({
                  title: "吊销入网令牌",
                  badge: "REVOKE TOKEN",
                  message: `确认吊销一次性入网令牌 ${formatId(t.tokenId, 8, 4)}？吊销后尚未接入的节点将无法使用该令牌。`,
                  confirmLabel: "确认吊销",
                  tone: "danger",
                });
                if (!ok || disposed) return;
                const opKey = ctx.makeOpKey(`join-token:${t.tokenId}`);
                await ctx.executeOp("吊销入网令牌", opKey, () =>
                  ctx.v1alpha1.nodeJoin.revokeJoinToken({
                    opKey,
                    tokenId: t.tokenId,
                    reason: "revoked from web-console",
                  }),
                );
                await loadTokens();
              })();
            });
          }
          tbody.appendChild(
            el(
              "tr",
              undefined,
              el("td", undefined, renderIdChip(t.tokenId)),
              el("td", { class: "mono fg2" }, t.suggestedNodeId || "任意"),
              el("td", { class: "mono fg2" }, NODE_TRACK_LABELS[t.suggestedTrack] || "—"),
              el("td", undefined, renderStatusCode({ code: stMeta.code, label: stMeta.code, tone: stMeta.tone, needsHuman: false })),
              el("td", { class: "mono muted" }, formatRelativeTime(t.expiresAt)),
              el("td", undefined, revokeBtn),
            ),
          );
        }
        tokensSlot.appendChild(
          el(
            "table",
            { class: "data-table" },
            el(
              "thead",
              undefined,
              el(
                "tr",
                undefined,
                el("th", undefined, "TOKEN"),
                el("th", undefined, "NODE"),
                el("th", undefined, "TRACK"),
                el("th", undefined, "STATE"),
                el("th", undefined, "EXPIRES"),
                el("th", undefined, "ACTION"),
              ),
            ),
            tbody,
          ),
        );
      };

      const loadTokens = async () => {
        try {
          const res = await ctx.v1alpha1.nodeJoin.listJoinTokens({ includeInactive: false });
          if (disposed) return;
          tokens = res.tokens;
          tokensError = "";
        } catch (err) {
          if (disposed) return;
          tokensError = err instanceof Error ? err.message : String(err);
        }
        renderTokenList();
      };

      const renderIssuedToken = (params: {
        tokenId: string;
        joinToken: string;
        joinCommand: string;
        expiresAtSeconds: bigint;
      }) => {
        clearChildren(issuedSlot);
        window.clearInterval(countdownTimer);
        issuedExpiresSec = params.expiresAtSeconds;

        const countdownEl = el(
          "span",
          { class: "wizard-countdown mono", "data-wizard-countdown": "true" },
          `剩余有效期：${formatCountdownSeconds(params.expiresAtSeconds)}`,
        );

        countdownTimer = window.setInterval(() => {
          if (disposed || issuedExpiresSec === null) return;
          countdownEl.textContent = `剩余有效期：${formatCountdownSeconds(issuedExpiresSec)}`;
        }, 1000);

        const copyCmdBtn = el(
          "button",
          { type: "button", class: "btn btn-primary btn-sm", "data-wizard-action": "copy-command" },
          "一键复制入网命令",
        );
        copyCmdBtn.addEventListener("click", () => copyText("入网命令", params.joinCommand));

        const copyTokBtn = el("button", { type: "button", class: "btn btn-sm" }, "仅复制 Token");
        copyTokBtn.addEventListener("click", () => copyText("一次性 Token", params.joinToken));

        issuedSlot.append(
          el(
            "div",
            { class: "panel wizard-step", "data-wizard-issued": params.tokenId },
            el(
              "div",
              { class: "panel-head" },
              el("span", { class: "caps" }, "STEP 2 · 在目标节点执行入网命令"),
              countdownEl,
            ),
            el(
              "div",
              { class: "panel-body form-stack" },
              el("div", { class: "muted text-12" }, "明文 Token 仅此次签发可见（服务端仅保存 SHA-256），首次兑换后立即失效。"),
              el("code", { class: "wizard-cmd-box mono", "data-wizard-command": "true" }, params.joinCommand),
              el("div", { class: "inline-bar" }, copyCmdBtn, copyTokBtn, renderIdChip(params.tokenId)),
              liveArrivalSlot,
            ),
          ),
        );
        renderLiveArrival();
      };

      const form = el(
        "form",
        { class: "form-stack panel panel-body" },
        el("div", { class: "caps" }, "STEP 1 · 签发一次性入网令牌"),
        el("div", { class: "field" }, el("label", undefined, "节点运行轨道 (Track)"), trackSel),
        el("div", { class: "field" }, el("label", undefined, "令牌有效期 (TTL)"), ttlSel),
        el("div", { class: "field" }, el("label", undefined, "Hub 接入地址提示 (hub_endpoint_hint)"), hubHintIn),
        el("div", { class: "field" }, el("label", undefined, "建议节点 ID（可选）"), nodeIdIn),
        el("div", { class: "field" }, el("label", undefined, "预设允许接入 Swarm（可选）"), swarmsIn),
        submitBtn,
      );

      form.addEventListener("submit", (ev) => {
        ev.preventDefault();
        void (async () => {
          submitBtn.disabled = true;
          const ttlSeconds = BigInt(Number.parseInt(ttlSel.value, 10) || 1800);
          const suggestedTrack = Number(trackSel.value) as NodeTrack;
          const suggestedNodeId = nodeIdIn.value.trim();
          const hubEndpointHint = hubHintIn.value.trim() || ctx.origin;
          const allowedSwarms = swarmsIn.value
            .split(",")
            .map((s) => s.trim())
            .filter(Boolean);

          expectedNodeId = suggestedNodeId;
          const opKey = ctx.makeOpKey("node-join-token");
          const res = await ctx.executeOp("签发节点入网令牌", opKey, () =>
            ctx.v1alpha1.nodeJoin.createJoinToken({
              opKey,
              ownerId: ctx.store.get().principal?.ownerId || "",
              ttlSeconds,
              suggestedNodeId,
              suggestedTrack,
              allowedSwarms,
              hubEndpointHint,
            }),
          );
          submitBtn.disabled = false;
          if (disposed || !res?.joinToken) return;

          const expiresSec = res.expiresAt?.seconds ?? BigInt(Math.floor(Date.now() / 1000) + Number(ttlSeconds));
          const cmd = res.joinCommand?.trim() || buildJoinCommandFallback(hubEndpointHint, res.joinToken);
          renderIssuedToken({
            tokenId: res.tokenId || "token",
            joinToken: res.joinToken,
            joinCommand: cmd,
            expiresAtSeconds: expiresSec,
          });
          await loadTokens();
        })();
      });

      const tokensPanel = el(
        "section",
        { class: "panel" },
        el("div", { class: "panel-head" }, el("span", { class: "caps" }, "活跃入网令牌")),
        el("div", { class: "panel-body flush" }, tokensSlot),
      );

      body.append(form, issuedSlot, tokensPanel);
      startBeaconWatch();
      void loadTokens();

      return () => {
        disposed = true;
        window.clearInterval(countdownTimer);
        beaconAbort.abort();
        unsubStore();
      };
    },
  });
}
