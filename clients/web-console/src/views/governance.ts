// 模块 ⑦-B：联邦与多签治理（Proposals / Delegations / Peers & Revocation / Operations 查账）— RFC-0003 §4.7.2–4.7.5。

import { create } from "@bufbuild/protobuf";
import {
  BudgetCapSchema,
  DelegationQuotaSchema,
  DelegationSchema,
  EvidenceLevel,
  GovernedResourceKind,
  NodeTrack,
  ProposalState,
  RevocationPhase,
} from "@nerv/sdk-ts";
import { MtlsLinkState } from "@nerv/sdk-ts/v1alpha1";
import {
  formatId,
  formatRelativeTime,
  OUTCOME_STATUS_SEMANTICS,
  PROPOSAL_STATE_SEMANTICS,
  REVOCATION_PHASE_SEMANTICS,
} from "@nerv/ui-core";
import { renderCardApprovalAction } from "../components/card-approval";
import { icon } from "../components/icons";
import {
  openConfirmModal,
  openDangerTypeConfirmModal,
  openFormModal,
} from "../components/modal";
import {
  renderEmptyState,
  renderEvidenceLadder,
  renderIdChip,
  renderStatusCode,
} from "../components/primitives";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";
import { mountDevicesSection, type DevicesSectionHandle } from "./devices";

type GovTab = "proposals" | "delegations" | "peers" | "devices" | "operations";

/**
 * S2-P0-03：严格按当前 changeId 精确查找服务端返回的个人签字卡 ID（my_card_ids[changeId]），
 * 严禁回落到收件箱第一张提案卡，无映射时返回 undefined（仅展示只读状态）。
 */
export function resolveMyProposalCardId(
  changeId: string,
  proposalCardIds: Readonly<Record<string, string>>,
): string | undefined {
  if (!changeId || !Object.prototype.hasOwnProperty.call(proposalCardIds, changeId)) {
    return undefined;
  }
  const cid = (proposalCardIds[changeId] ?? "").trim();
  return cid || undefined;
}

export function mountGovernanceView(
  container: HTMLElement,
  ctx: AppContext,
  initialTab = "proposals",
): { update: () => void } {
  let tab: GovTab =
    initialTab === "delegations" ||
    initialTab === "peers" ||
    initialTab === "devices" ||
    initialTab === "operations"
      ? initialTab
      : "proposals";

  let devicesHandle: DevicesSectionHandle | undefined;
  const root = el("div", { class: "view-container" });
  const tabsBar = el("div", { class: "tabs" });
  const contentSlot = el("div", { class: "form-stack" });

  const renderTabs = () => {
    clearChildren(tabsBar);
    for (const [k, label] of [
      ["proposals", "多签提案"],
      ["delegations", "节点委托"],
      ["peers", "联邦对端与撤权"],
      ["devices", "设备与安全密钥"],
      ["operations", "操作回执查账"],
    ] as const) {
      const b = el("button", { type: "button", class: tab === k ? "tab-btn active" : "tab-btn" }, label);
      b.addEventListener("click", () => {
        tab = k;
        ctx.navigate(`/governance/${k}`);
      });
      tabsBar.appendChild(b);
    }
  };

  // 1. 多签提案（分段签字进度条 + signer_set_rev + Propose 表单 + 跳 TCB 签字）
  const renderProposals = () => {
    const st = ctx.store.get();
    const me = st.principal?.ownerId || st.principal?.subjectId || "";
    const proposeBtn = el("button", { type: "button", class: "btn btn-primary btn-sm" }, icon("plus", 12), "发起多签提案");
    proposeBtn.addEventListener("click", () => {
      ctx.openDrawer({
        title: "发起统一多签提案 (Propose)",
        badge: "PROPOSE",
        render: (body) => {
          const kindSel = el(
            "select",
            { class: "select" },
            el("option", { value: String(GovernedResourceKind.SWARM_BRIEF) }, "SWARM_BRIEF（修改 Swarm 目标文档）"),
            el("option", { value: String(GovernedResourceKind.CROSS_OWNER_ROOM) }, "CROSS_OWNER_ROOM（跨 Owner 建房/直连）"),
            el("option", { value: String(GovernedResourceKind.FEDERATION_PAIRING) }, "FEDERATION_PAIRING（联邦配对）"),
            el("option", { value: String(GovernedResourceKind.GOVERNANCE_POLICY) }, "GOVERNANCE_POLICY（治理规则）"),
          ) as HTMLSelectElement;
          const keyIn = el("input", { class: "input mono", type: "text", placeholder: "resource_key（如 swarm_id）" }) as HTMLInputElement;
          const baseRevIn = el("input", { class: "input mono", type: "number", value: "0", min: "0" }) as HTMLInputElement;
          const deltaIn = el("textarea", { class: "textarea mono", placeholder: '{"title":"...","body":"..."}' }) as HTMLTextAreaElement;
          const btn = el("button", { type: "submit", class: "btn btn-primary" }, "提交提案");
          const cardSlot = el("div");
          const form = el(
            "form",
            { class: "form-stack" },
            el("div", { class: "field" }, el("label", undefined, "受控资源类别"), kindSel),
            el("div", { class: "field" }, el("label", undefined, "资源键 (resource_key)"), keyIn),
            el("div", { class: "field" }, el("label", undefined, "当前基线版本 (base_rev)"), baseRevIn),
            el("div", { class: "field" }, el("label", undefined, "结构化变更 (typed_delta JSON)"), deltaIn),
            btn,
            cardSlot,
          );
          form.addEventListener("submit", (ev) => {
            ev.preventDefault();
            void (async () => {
              btn.disabled = true;
              const resourceKey = keyIn.value.trim();
              const opKey = ctx.makeOpKey(resourceKey || "governance");
              const res = await ctx.executeOp("发起多签提案", opKey, () =>
                ctx.clients.federation.propose({
                  opKey,
                  resourceKind: Number(kindSel.value) as GovernedResourceKind,
                  resourceKey,
                  baseRev: BigInt(baseRevIn.value || "0"),
                  typedDelta: new TextEncoder().encode(deltaIn.value.trim() || "{}"),
                }),
              );
              btn.disabled = false;
              // R2-P0-04：严禁取 openedCardIds[0]（多签提案可能属他人），严格使用服务端返回给当前主体的 myCardId
              const myCardId = (res?.myCardId ?? "").trim();
              clearChildren(cardSlot);
              if (myCardId) {
                cardSlot.appendChild(
                  renderCardApprovalAction(ctx, {
                    cardId: myCardId,
                    label: "前往 TCB 签署提案",
                    onDone: () => clearChildren(cardSlot),
                  }),
                );
              } else if (res?.proposal) {
                cardSlot.appendChild(
                  el("div", { class: "mono muted text-12", "data-proposal-readonly": "true" }, "提案已创建（无本人待签卡）"),
                );
              }
              await ctx.refreshAll();
            })();
          });
          body.appendChild(form);
        },
      });
    });

    const panel = el(
      "section",
      { class: "panel" },
      el("div", { class: "panel-head" }, el("span", { class: "caps" }, `PROPOSALS · ${st.proposals.length}`), proposeBtn),
    );
    if (st.proposals.length === 0) {
      panel.appendChild(renderEmptyState("暂无多签提案。"));
      contentSlot.appendChild(panel);
      return;
    }

    const tbody = el("tbody");
    for (const p of st.proposals) {
      const sigBar = el(
        "div",
        { class: "sig-bar", title: `signed: ${p.signedBy.join(", ") || "无"}` },
        ...p.requiredSigners.map((signer) => {
          const signed = p.signedBy.includes(signer);
          const minePending = !signed && signer === me;
          return el("span", {
            class: signed ? "sig-seg signed" : minePending ? "sig-seg mine-pending" : "sig-seg",
            title: `${signer}: ${signed ? "已签" : "未签"}`,
          });
        }),
      );
      tbody.appendChild(
        el(
          "tr",
          undefined,
          el("td", { class: "mono" }, GovernedResourceKind[p.resourceKind] ?? "—"),
          el("td", undefined, renderIdChip(p.resourceKey)),
          el("td", undefined, renderStatusCode(PROPOSAL_STATE_SEMANTICS[p.state])),
          el(
            "td",
            undefined,
            el("div", { class: "inline-bar" }, sigBar, el("span", { class: "mono fg2" }, `${p.signedBy.length}/${p.requiredSigners.length}`)),
          ),
          el("td", { class: "mono fg2", title: "仅跟踪人类主权签字人集合，与 Worker 扩缩容无关" }, `srev#${p.signerSetRev.toString()}`),
          el("td", { class: "mono muted" }, formatRelativeTime(p.expiresAt)),
          el(
            "td",
            undefined,
            (() => {
              const actions = el("div", { class: "inline-bar" });
              // S2-P0-03：仅允许使用当前 changeId 精确对应的个人卡；无本人卡的行严格只读（绝不渲染撤回或签字按钮）
              const matchedCard = resolveMyProposalCardId(p.changeId, st.proposalCardIds);
              if (p.state === ProposalState.PROPOSED) {
                if (!matchedCard) {
                  return el("span", { class: "mono muted", "data-proposal-readonly": "true" }, "只读（无本人待签卡）");
                }
                actions.appendChild(renderCardApprovalAction(ctx, { cardId: matchedCard, label: "签署" }));
                // G-25：撤回未提交提案（仅具备本人活跃签字/治理关系时渲染）
                const withdrawBtn = el("button", { type: "button", class: "btn btn-ghost btn-sm" }, "撤回");
                withdrawBtn.addEventListener("click", () => {
                  void (async () => {
                    const vals = await openFormModal({
                      title: `撤回多签提案 ${p.changeId}`,
                      badge: "WITHDRAW PROPOSAL",
                      confirmLabel: "确认撤回",
                      tone: "danger",
                      fields: [
                        {
                          name: "reason",
                          label: "撤回原因",
                          value: "withdrawn by proposer",
                          required: true,
                        },
                      ],
                    });
                    if (!vals) return;
                    const opKey = ctx.makeOpKey(p.changeId);
                    void ctx
                      .executeOp(`撤回提案 ${p.changeId}`, opKey, () =>
                        ctx.clients.federation.withdrawProposal({
                          opKey,
                          changeId: p.changeId,
                          reason: vals.reason.trim() || "withdrawn from web-console",
                        }),
                      )
                      .then(() => void ctx.refreshAll());
                  })();
                });
                actions.appendChild(withdrawBtn);
                return actions;
              }
              return el("span", { class: "muted" }, "—");
            })(),
          ),
        ),
      );
    }

    panel.appendChild(
      el(
        "table",
        { class: "data-table" },
        el(
          "thead",
          undefined,
          el(
            "tr",
            undefined,
            el("th", undefined, "RESOURCE KIND"),
            el("th", undefined, "KEY"),
            el("th", undefined, "STATE"),
            el("th", undefined, "SIGNATURES"),
            el("th", undefined, "SIGNER_SET_REV"),
            el("th", undefined, "EXPIRES"),
            el("th", undefined, "ACTION"),
          ),
        ),
        tbody,
      ),
    );
    contentSlot.appendChild(panel);
  };

  // 2. 节点委托（origin_nodes 禁 temporary + delegable=false + Grant/Revoke）
  const renderDelegations = () => {
    const st = ctx.store.get();
    const grantBtn = el("button", { type: "button", class: "btn btn-signal btn-sm" }, icon("plus", 12), "签发 / 放宽委托");
    grantBtn.addEventListener("click", () => {
      ctx.openDrawer({
        title: "签发节点无人在场委托 (GrantDelegation)",
        badge: "SOVEREIGN CLASS 3",
        render: (body) => {
          const originsIn = el("input", { class: "input mono", type: "text", placeholder: "origin_nodes 逗号分隔（禁 temporary）" }) as HTMLInputElement;
          const targetsIn = el("input", { class: "input mono", type: "text", placeholder: "target_nodes 逗号分隔" }) as HTMLInputElement;
          const usdCapIn = el("input", { class: "input mono", type: "number", value: "20", min: "1" }) as HTMLInputElement;
          const cardSlot = el("div");
          const btn = el("button", { type: "submit", class: "btn btn-signal" }, "申请签发（将生成主权确认卡）");
          const form = el(
            "form",
            { class: "form-stack" },
            el("div", { class: "muted text-12" }, "硬约束：temporary 云沙箱节点严禁加入 origin_nodes；delegable 永久锁定 false。"),
            el("div", { class: "field" }, el("label", undefined, "发起节点 origin_nodes[]"), originsIn),
            el("div", { class: "field" }, el("label", undefined, "目标节点 target_nodes[]"), targetsIn),
            el("div", { class: "field" }, el("label", undefined, "日预算硬顶 USD"), usdCapIn),
            btn,
            cardSlot,
          );
          form.addEventListener("submit", (ev) => {
            ev.preventDefault();
            const originNodes = originsIn.value.split(",").map((s) => s.trim()).filter(Boolean);
            const hasTemp = originNodes.some((id) =>
              st.nodes.some((n) => n.nodeId === id && n.track === NodeTrack.TEMPORARY),
            );
            if (hasTemp) {
              ctx.pushToast({ title: "拦截：temporary 节点不可进入 origin_nodes", tone: "danger" });
              return;
            }
            const targetNodes = targetsIn.value.split(",").map((s) => s.trim()).filter(Boolean);
            const opKey = ctx.makeOpKey("delegations");
            void ctx
              .executeOp("签发节点委托", opKey, () =>
                ctx.clients.federation.grantDelegation({
                  opKey,
                  delegation: create(DelegationSchema, {
                    ownerId: st.principal?.ownerId || "owner-local",
                    originNodes,
                    targetNodes,
                    delegable: false,
                    quota: create(DelegationQuotaSchema, {
                      maxConcurrency: 8,
                      maxUsdWindow: create(BudgetCapSchema, {
                        currency: "USD",
                        windowSeconds: 86400n,
                        maxAmountMicros: BigInt(Math.round(Number(usdCapIn.value || "20") * 1_000_000)),
                        isHardCap: true,
                      }),
                    }),
                  }),
                }),
              )
              .then((res) => {
                // S2-P0-04：签发/放宽委托在主权签字应用前绝不展示为已生效
                if (res?.pendingCardId) {
                  clearChildren(cardSlot);
                  cardSlot.appendChild(
                    el(
                      "div",
                      { class: "needs-you-strip", "data-pending-signoff": "true" },
                      el("span", undefined, "委托申请处于待签态（主权签字并应用前尚未生效）"),
                      renderCardApprovalAction(ctx, {
                        cardId: res.pendingCardId,
                        label: "前往 TCB 签字批准委托",
                        onDone: () => clearChildren(cardSlot),
                      }),
                    ),
                  );
                }
                void ctx.refreshAll();
              });
          });
          body.appendChild(form);
        },
      });
    });

    const panel = el(
      "section",
      { class: "panel" },
      el("div", { class: "panel-head" }, el("span", { class: "caps" }, `DELEGATIONS · ${st.delegations.length}`), grantBtn),
    );
    if (st.delegations.length === 0) {
      panel.appendChild(renderEmptyState("暂无节点无人在场委托。"));
      contentSlot.appendChild(panel);
      return;
    }

    const tbody = el("tbody");
    for (const d of st.delegations) {
      const revBtn = el("button", { type: "button", class: "btn btn-danger btn-sm" }, "撤销");
      revBtn.addEventListener("click", () => {
        void (async () => {
          const ok = await openConfirmModal({
            title: `撤销节点委托 ${d.delegationId}`,
            badge: "REVOKE DELEGATION",
            message: "收紧权限将立即生效，无需额外主权签字，确认撤销？",
            confirmLabel: "立即撤销",
            tone: "danger",
          });
          if (!ok) return;
          const opKey = ctx.makeOpKey(d.delegationId);
          void ctx
            .executeOp(`撤销委托 ${d.delegationId}`, opKey, () =>
              ctx.clients.federation.revokeDelegation({
                opKey,
                delegationId: d.delegationId,
                reason: "web-console revoke",
              }),
            )
            .then(() => void ctx.refreshAll());
        })();
      });

      tbody.appendChild(
        el(
          "tr",
          undefined,
          el("td", undefined, renderIdChip(d.delegationId)),
          el("td", { class: "mono" }, `${d.originNodes.join(",") || "*"} → ${d.targetNodes.join(",") || "*"}`),
          el("td", { class: "mono fg2" }, d.quota?.maxUsdWindow?.isHardCap ? "硬顶 HARD_CAP" : "估算告警"),
          el("td", { class: "mono" }, "delegable=false"),
          el("td", { class: "mono muted" }, formatRelativeTime(d.expiresAt)),
          el("td", undefined, revBtn),
        ),
      );
    }
    panel.appendChild(
      el(
        "table",
        { class: "data-table" },
        el(
          "thead",
          undefined,
          el(
            "tr",
            undefined,
            el("th", undefined, "ID"),
            el("th", undefined, "ORIGIN → TARGET"),
            el("th", undefined, "BUDGET MODE"),
            el("th", undefined, "SUB-DELEGATION"),
            el("th", undefined, "EXPIRES"),
            el("th", undefined, "ACTION"),
          ),
        ),
        tbody,
      ),
    );
    contentSlot.appendChild(panel);
  };

  // 3. 联邦对端与四阶段可证伪撤权步进器
  const renderPeers = () => {
    const st = ctx.store.get();
    const panel = el(
      "section",
      { class: "panel" },
      el("div", { class: "panel-head" }, el("span", { class: "caps" }, `FEDERATION PEERS & REVOCATION · ${st.peers.length}`)),
    );
    if (st.peers.length === 0) {
      panel.appendChild(renderEmptyState("暂无联邦对端配置。"));
      contentSlot.appendChild(panel);
      return;
    }

    const tbody = el("tbody");
    for (const peer of st.peers) {
      const revokeBtn = el("button", { type: "button", class: "btn btn-danger btn-sm" }, "撤权 (RevokePeer)");
      revokeBtn.addEventListener("click", () => {
        void (async () => {
          const ok = await openDangerTypeConfirmModal({
            title: `原子撤权联邦对端 ${peer.peerOwnerId}`,
            badge: "DANGER · REVOKE PEER",
            message: "将立即切断对端准入并进入清理验真阶段。",
            expectedText: peer.peerOwnerId,
            inputLabel: `请输入对端 Owner ID（${peer.peerOwnerId}）确认撤权`,
            confirmLabel: "确认撤权",
          });
          if (!ok) return;
          const opKey = ctx.makeOpKey(peer.peerOwnerId);
          void ctx
            .executeOp(`撤权对端 ${peer.peerOwnerId}`, opKey, () =>
              ctx.clients.federation.revokePeer({
                opKey,
                peerOwnerId: peer.peerOwnerId,
                expectedAuthEpoch: peer.authEpoch,
                reason: "web-console revoke peer",
              }),
            )
            .then(() => void ctx.refreshAll());
        })();
      });

      const phaseSteps = [
        RevocationPhase.ACTIVE,
        RevocationPhase.DENIED,
        RevocationPhase.CLEANUP_PENDING,
        RevocationPhase.LOCAL_CLEANUP_VERIFIED,
      ];
      const curIdx = Math.max(0, phaseSteps.indexOf(peer.revocationPhase));
      const stepper = el(
        "div",
        { class: "ladder" },
        ...["ACTIVE", "DENIED", "CLEANUP", "VERIFIED"].map((lbl, i) =>
          el("span", { class: i <= curIdx ? "ladder-step reached" : "ladder-step" }, lbl),
        ),
      );

      tbody.appendChild(
        el(
          "tr",
          undefined,
          el("td", { class: "mono" }, peer.peerOwnerId),
          el("td", { class: "mono fg2" }, `${peer.peerAuthorityId || "—"} · e#${peer.authEpoch.toString()}`),
          el("td", { class: "mono fg2" }, `${MtlsLinkState[peer.mtls?.state ?? MtlsLinkState.UNSPECIFIED]} · ${formatId(peer.mtls?.certFingerprintSha256 || "", 8, 6)}`),
          el("td", undefined, el("div", { class: "inline-bar" }, renderStatusCode(REVOCATION_PHASE_SEMANTICS[peer.revocationPhase]), stepper)),
          el("td", undefined, peer.revocationPhase === RevocationPhase.ACTIVE ? revokeBtn : el("span", { class: "muted" }, "已撤权")),
        ),
      );
    }

    panel.appendChild(
      el(
        "table",
        { class: "data-table" },
        el(
          "thead",
          undefined,
          el(
            "tr",
            undefined,
            el("th", undefined, "PEER OWNER"),
            el("th", undefined, "AUTHORITY / EPOCH"),
            el("th", undefined, "mTLS LINK"),
            el("th", undefined, "REVOCATION PHASE"),
            el("th", undefined, "ACTION"),
          ),
        ),
        tbody,
      ),
    );
    contentSlot.appendChild(panel);
  };

  // 4. 操作回执查账（LookupOperation + ListOperations + 会话 OpLedger + 四级证据阶梯）
  const renderOperations = () => {
    const st = ctx.store.get();
    const lookupIn = el("input", {
      class: "input mono minw-280",
      type: "text",
      placeholder: "输入 op_id 查账 (LookupOperation)",
    }) as HTMLInputElement;
    const scopeIn = el("input", {
      class: "input mono",
      type: "text",
      placeholder: "target_scope（默认 global）",
      value: "global",
    }) as HTMLInputElement;
    const lookupBtn = el("button", { type: "submit", class: "btn btn-primary btn-sm" }, "查账");
    const lookupResultSlot = el("div");

    const lookupForm = el("form", { class: "inline-bar" }, lookupIn, scopeIn, lookupBtn);
    lookupForm.addEventListener("submit", (ev) => {
      ev.preventDefault();
      const opId = lookupIn.value.trim();
      if (!opId) return;
      const opKey = ctx.makeOpKey(scopeIn.value.trim() || "global", opId);
      void (async () => {
        clearChildren(lookupResultSlot);
        try {
          const res = await ctx.clients.diagnostic.lookupOperation({ key: opKey });
          const r = res.result;
          lookupResultSlot.appendChild(
            el(
              "div",
              { class: "inline-bar mt-8" },
              renderStatusCode(OUTCOME_STATUS_SEMANTICS[r?.status ?? 0]),
              renderEvidenceLadder(r?.receipt?.evidenceLevel ?? EvidenceLevel.UNSPECIFIED),
              el("span", { class: "mono fg2" }, r?.reason || "—"),
            ),
          );
        } catch (err) {
          lookupResultSlot.appendChild(
            el("div", { class: "muted" }, `查账失败：${err instanceof Error ? err.message : String(err)}`),
          );
        }
      })();
    });

    const sessionRecords = ctx.ledger.list();
    const tbody = el("tbody");
    for (const rec of sessionRecords) {
      tbody.appendChild(
        el(
          "tr",
          undefined,
          el("td", undefined, renderIdChip(rec.opKey.opId)),
          el("td", undefined, rec.label),
          el("td", { class: "mono fg2" }, rec.opKey.targetScope),
          el(
            "td",
            undefined,
            renderStatusCode({
              code: rec.lifecycle.toUpperCase(),
              label: rec.errorMessage || rec.lifecycle,
              tone:
                rec.lifecycle === "accepted"
                  ? "ok"
                  : rec.lifecycle === "pending_card"
                    ? "signal"
                    : rec.lifecycle === "rejected"
                      ? "danger"
                      : "warn",
              needsHuman: rec.lifecycle === "pending_card" || rec.lifecycle === "unknown",
              dashed: rec.lifecycle === "unknown",
            }),
          ),
          el("td", undefined, renderEvidenceLadder(rec.evidenceLevel)),
        ),
      );
    }
    for (const srv of st.serverOperations) {
      tbody.appendChild(
        el(
          "tr",
          undefined,
          el("td", undefined, renderIdChip(srv.key?.opId || "—")),
          el("td", { class: "muted" }, "服务端历史记录"),
          el("td", { class: "mono fg2" }, srv.key?.targetScope || "—"),
          el("td", undefined, renderStatusCode(OUTCOME_STATUS_SEMANTICS[srv.status])),
          el("td", undefined, renderEvidenceLadder(srv.receipt?.evidenceLevel ?? EvidenceLevel.UNSPECIFIED)),
        ),
      );
    }

    contentSlot.append(
      el("section", { class: "panel panel-body" }, lookupForm, lookupResultSlot),
      el(
        "section",
        { class: "panel" },
        el("div", { class: "panel-head" }, el("span", { class: "caps" }, `OPERATION LEDGER · ${sessionRecords.length + st.serverOperations.length}`)),
        sessionRecords.length + st.serverOperations.length === 0
          ? renderEmptyState("暂无操作回执记录。")
          : el(
              "table",
              { class: "data-table" },
              el(
                "thead",
                undefined,
                el(
                  "tr",
                  undefined,
                  el("th", undefined, "OP_ID"),
                  el("th", undefined, "ACTION"),
                  el("th", undefined, "TARGET SCOPE"),
                  el("th", undefined, "OUTCOME"),
                  el("th", undefined, "EVIDENCE LADDER"),
                ),
              ),
              tbody,
            ),
      ),
    );
  };

  const renderContent = () => {
    if (tab === "devices") {
      if (!devicesHandle) {
        devicesHandle = mountDevicesSection(contentSlot, ctx);
      } else {
        devicesHandle.render();
      }
      return;
    }
    devicesHandle = undefined;
    clearChildren(contentSlot);
    if (tab === "delegations") renderDelegations();
    else if (tab === "peers") renderPeers();
    else if (tab === "operations") renderOperations();
    else renderProposals();
  };

  root.append(
    el("div", { class: "view-header" }, el("h1", { class: "view-title" }, "联邦与多签治理"), tabsBar),
    contentSlot,
  );
  renderTabs();
  renderContent();
  clearChildren(container);
  container.appendChild(root);

  return {
    update: () => {
      // 若用户正在查账输入框键入，避免打断焦点
      const active = document.activeElement;
      if (tab === "operations" && active && contentSlot.contains(active) && active.tagName === "INPUT") {
        return;
      }
      renderContent();
    },
  };
}
