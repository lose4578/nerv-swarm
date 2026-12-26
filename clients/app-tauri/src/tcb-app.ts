// 桌面端物理隔离 TCB 确认独立窗口入口（tcb.html / /tcb/confirm/index.html）。
// 严格遵守 Doc 03 & Doc 04 安全红线：
// 1. 严禁消费任何偏好文档或未签名展示元数据；
// 2. 全部内容仅通过安全 DOM 文本节点渲染；
// 3. 跨 Owner 主权动作永久禁止 SESSION_ONLY 降级；
// 4. 优先支持 macOS Keychain Ed25519 DEVICE_BOUND 原生签字，并兼容 WebAuthn VERIFIED。

import { create } from "@bufbuild/protobuf";
import { TimestampSchema } from "@bufbuild/protobuf/wkt";
import {
  bytesToHex,
  CardState,
  createTcbInboxClient,
  OpKeySchema,
  PresenceProofSchema,
  PresenceTier,
  type PendingConfirmationCard,
  type PresenceProof,
} from "@nerv/sdk-ts";
import {
  buildSessionOnlyPresenceProof,
  buildTcbCardView,
  detectLocalTrustOnly,
  formatPresenceTier,
  requestWebAuthnPresenceProof,
  type TcbCardView,
} from "@nerv/ui-core/tcb";
import { clearChildren, el } from "./dom";
import {
  base64ToBytes,
  bytesToBase64,
  isTauriRuntime,
  tauriCommands,
  type EnrolledDeviceInfo,
} from "./tauri-ipc";

function randomOpId(): string {
  if (typeof globalThis.crypto?.randomUUID === "function") {
    return globalThis.crypto.randomUUID();
  }
  return `tcb-desktop-${Date.now()}-${Math.random().toString(16).slice(2)}`;
}

export interface DesktopTcbSignCallbacks {
  readonly enrolledDevices: readonly EnrolledDeviceInfo[];
  readonly onSignDeviceBound: (deviceId: string, optionId: string) => Promise<void>;
  readonly onSignVerified: (optionId: string) => Promise<void>;
  readonly onSignSessionOnly: (optionId: string) => Promise<void>;
}

/** 渲染桌面端 TCB 待确认卡片（纯确定性、零偏好、跨 Owner 禁 SESSION_ONLY），导出供单测验证。 */
export function renderDesktopTcbCard(
  container: HTMLElement,
  card: PendingConfirmationCard,
  boundEndpoint: string,
  callbacks: DesktopTcbSignCallbacks,
): TcbCardView {
  clearChildren(container);
  const view = buildTcbCardView(card, boundEndpoint);

  if (view.localTrustOnly) {
    container.appendChild(
      el(
        "div",
        { class: "banner-danger", role: "alert", "data-tcb-banner": "LOCAL_TRUST_ONLY" },
        "LOCAL_TRUST_ONLY — 当前权威地址非公信 HTTPS 源，请优先使用 macOS Keychain (DEVICE_BOUND) 签字。",
      ),
    );
  }

  const metaList = el(
    "dl",
    { class: "kv-grid" },
    el("dt", undefined, "权威域 (Authority)"),
    el("dd", { "data-tcb-field": "authority" }, `${view.authorityName} (${view.authorityId})`),
    el("dt", undefined, "动作类型 (action_type)"),
    el("dd", { "data-tcb-field": "action-type" }, view.actionType),
    el("dt", undefined, "卡片 ID / 版本"),
    el("dd", undefined, `${view.cardId} · rev ${view.cardRev.toString()}`),
    el("dt", undefined, "资源 / 策略版本"),
    el(
      "dd",
      undefined,
      `resource_rev=${view.resourceRev.toString()} · policy_rev=${view.policyRev.toString()}`,
    ),
    el("dt", undefined, "要求在场等级"),
    el("dd", undefined, formatPresenceTier(view.requiredPresence)),
    el("dt", undefined, "跨 Owner 主权动作"),
    el(
      "dd",
      { class: view.crossOwner ? "badge-danger" : "badge-neutral" },
      view.crossOwner ? "是（永久禁止 SESSION_ONLY 降级）" : "否（同主权动作）",
    ),
    el("dt", undefined, "过期时间"),
    el("dd", undefined, view.expiresAtIso || "未指定"),
  );

  const digestBox = el(
    "div",
    { class: "digest-box" },
    el("div", { class: "label" }, "规范签名摘要 (action_digest · SHA-256)"),
    el("code", { class: "mono-block", "data-tcb-field": "action-digest" }, view.actionDigestHex),
  );

  const paramTable = el(
    "table",
    { class: "data-table" },
    el(
      "thead",
      undefined,
      el(
        "tr",
        undefined,
        el("th", undefined, "参数字段"),
        el("th", undefined, "原值"),
        el("th", undefined, "新值"),
        el("th", undefined, "级别"),
      ),
    ),
    el(
      "tbody",
      undefined,
      ...(view.renderedParams.length > 0
        ? view.renderedParams.map((line) =>
            el(
              "tr",
              { class: line.critical ? "row-critical" : undefined },
              el("td", undefined, line.label),
              el("td", { class: "mono" }, line.oldValue || "—"),
              el("td", { class: "mono" }, line.newValue || "—"),
              el("td", undefined, line.critical ? "关键" : "常规"),
            ),
          )
        : [
            el(
              "tr",
              undefined,
              el("td", { colspan: "4", class: "muted" }, "服务端未附带额外参数对比行"),
            ),
          ]),
    ),
  );

  const cardBody = el(
    "section",
    { class: "panel", "data-tcb-card-id": view.cardId },
    el("h2", undefined, "后端渲染规范参数（绑定 action_digest）"),
    metaList,
    digestBox,
    paramTable,
  );

  // 未签名 Operator 附注严格置于默认折叠区
  if (view.unsignedOperatorSummary) {
    cardBody.appendChild(
      el(
        "details",
        { class: "unsigned-details", "data-tcb-unsigned-operator": "true" },
        el("summary", undefined, "Operator 摘要（未参与签名，请以服务端参数为准）"),
        el("p", { class: "unsigned-note" }, view.unsignedOperatorSummary),
      ),
    );
  }

  // §7.4 安全加固：存在选项时绝不预选第一项，强制人类显式选择决策选项前禁用全部签字按钮
  const requiresExplicitSelection = view.options.length > 0;
  let selectedOptionId = requiresExplicitSelection ? "" : "approve";
  let selectedDeviceId = callbacks.enrolledDevices[0]?.deviceId ?? "";

  const actions = el("div", { class: "action-bar" });

  // macOS Keychain Ed25519 DEVICE_BOUND 原生签字按钮
  const deviceBtn = el(
    "button",
    {
      type: "button",
      class: "btn btn-primary",
      "data-tcb-action": "device-bound-keychain",
      disabled: !selectedDeviceId || requiresExplicitSelection ? true : undefined,
    },
    selectedDeviceId
      ? "使用 macOS Keychain (DEVICE_BOUND · Ed25519) 签字"
      : "未登记 Keychain 设备密钥（请先在主窗口登记）",
  ) as HTMLButtonElement;
  deviceBtn.addEventListener("click", () => {
    if (!selectedDeviceId || !selectedOptionId) return;
    void callbacks.onSignDeviceBound(selectedDeviceId, selectedOptionId);
  });

  // WebAuthn VERIFIED 物理签字按钮
  const webauthnBtn = el(
    "button",
    {
      type: "button",
      class: "btn",
      "data-tcb-action": "verified-webauthn",
      disabled: view.localTrustOnly || requiresExplicitSelection ? true : undefined,
    },
    view.localTrustOnly
      ? "WebAuthn VERIFIED 不可用（需公信 HTTPS 源）"
      : "使用 WebAuthn (VERIFIED) 物理签字",
  ) as HTMLButtonElement;
  webauthnBtn.addEventListener("click", () => {
    if (!selectedOptionId) return;
    void callbacks.onSignVerified(selectedOptionId);
  });

  // 红线：跨 Owner 动作永久不渲染 SESSION_ONLY 降级按钮
  let sessionBtn: HTMLButtonElement | undefined;
  if (view.allowSessionOnly && !view.crossOwner) {
    sessionBtn = el(
      "button",
      {
        type: "button",
        class: "btn btn-warn",
        "data-tcb-action": "session-only",
        disabled: requiresExplicitSelection ? true : undefined,
      },
      "仅会话确认 (SESSION_ONLY · LOCAL_TRUST_ONLY)",
    ) as HTMLButtonElement;
    sessionBtn.addEventListener("click", () => {
      if (!selectedOptionId) return;
      void callbacks.onSignSessionOnly(selectedOptionId);
    });
  }

  const syncSignButtons = (): void => {
    const missingOption = selectedOptionId === "";
    deviceBtn.disabled = !selectedDeviceId || missingOption;
    webauthnBtn.disabled = view.localTrustOnly || missingOption;
    if (sessionBtn) {
      sessionBtn.disabled = missingOption;
    }
  };

  if (requiresExplicitSelection) {
    const select = el(
      "select",
      { id: "tcb-option-select", class: "input", "data-tcb-option-select": "true" },
      el("option", { value: "", selected: true, disabled: true }, "— 请明确选择决策选项 —"),
      ...view.options.map((opt) =>
        el(
          "option",
          { value: opt.optionId },
          opt.requiresSovereignSignoff
            ? `${opt.label} [${opt.optionId}]（需主权在场签字）`
            : `${opt.label} [${opt.optionId}]`,
        ),
      ),
    ) as HTMLSelectElement;
    select.addEventListener("change", () => {
      selectedOptionId = select.value;
      syncSignButtons();
    });
    cardBody.appendChild(
      el(
        "div",
        { class: "form-row" },
        el("label", { for: "tcb-option-select" }, "结构化决策选项（必选）"),
        select,
      ),
    );
  }

  if (callbacks.enrolledDevices.length > 0) {
    const deviceSelect = el(
      "select",
      { id: "tcb-device-select", class: "input mono" },
      ...callbacks.enrolledDevices.map((dev) =>
        el(
          "option",
          { value: dev.deviceId },
          `${dev.deviceId} (${dev.backend} · ${dev.publicKeyHex.slice(0, 12)}…)`,
        ),
      ),
    ) as HTMLSelectElement;
    deviceSelect.addEventListener("change", () => {
      selectedDeviceId = deviceSelect.value;
      syncSignButtons();
    });
    cardBody.appendChild(
      el(
        "div",
        { class: "form-row" },
        el("label", { for: "tcb-device-select" }, "Keychain 签字设备"),
        deviceSelect,
      ),
    );
  }

  actions.appendChild(deviceBtn);
  actions.appendChild(webauthnBtn);
  if (sessionBtn) {
    actions.appendChild(sessionBtn);
  }

  cardBody.appendChild(actions);

  // 异机 DEVICE_BOUND CLI 引导（仅权威名与卡 ID，绝不印 URL）
  cardBody.appendChild(
    el(
      "div",
      { class: "device-guide", "data-tcb-device-bound": "true" },
      el("div", { class: "label" }, "无头 / 异机 DEVICE_BOUND 签字命令"),
      el("code", { class: "mono-block" }, view.deviceBoundCommand),
    ),
  );

  container.appendChild(cardBody);
  return view;
}

async function mountDesktopTcbApp(): Promise<void> {
  const root = document.getElementById("tcb-root");
  if (!root) return;

  // 绑定权威地址仅从原生 Rust 后端读取，严禁从 URL 参数注入
  let boundEndpoint = window.location.origin;
  let enrolledDevices: readonly EnrolledDeviceInfo[] = [];
  if (isTauriRuntime()) {
    try {
      const status = await tauriCommands.getDesktopStatus();
      boundEndpoint = status.endpoint.endpointUrl;
      enrolledDevices = status.enrolledDevices;
    } catch {
      // 维持默认回落，由状态条报错
    }
  }

  const inbox = createTcbInboxClient({ baseUrl: boundEndpoint });
  const isLocalOrigin = detectLocalTrustOnly(boundEndpoint, false);

  const headerBanner = isLocalOrigin
    ? el(
        "div",
        { class: "banner-danger", role: "alert", "data-tcb-banner": "LOCAL_TRUST_ONLY" },
        `LOCAL_TRUST_ONLY — 绑定权威 ${boundEndpoint} 非公信 HTTPS 源，请使用 macOS Keychain DEVICE_BOUND 签字。`,
      )
    : el("div", { class: "banner-ok" }, `可信绑定权威源：${boundEndpoint}（HTTPS）`);

  const codeInput = el("input", {
    id: "tcb-lookup-input",
    class: "input mono",
    type: "text",
    placeholder: "输入短码 (XXXX-XXXX) 或 card_id",
  }) as HTMLInputElement;
  const lookupBtn = el("button", { type: "submit", class: "btn btn-primary" }, "拉取待确认卡");
  const statusBox = el("div", { class: "status-box", role: "status" }, "隔离无偏好 TCB 窗口已就绪。");
  const cardSlot = el("div", { id: "tcb-card-slot" });

  let activeCard: PendingConfirmationCard | undefined;

  async function submitDecision(
    card: PendingConfirmationCard,
    optionId: string,
    presenceProof: PresenceProof,
  ): Promise<void> {
    statusBox.textContent = "正在向权威提交签字凭证…";
    try {
      const res = await inbox.decideCard({
        opKey: create(OpKeySchema, {
          issuer: card.authorityId,
          subjectId: card.ownerId || presenceProof.deviceId || "owner-desktop",
          targetScope: card.authorityId,
          opId: randomOpId(),
        }),
        cardId: card.cardId,
        expectedCardRev: card.cardRev,
        actionDigest: card.actionDigest,
        decisionOptionId: optionId,
        presenceProof,
      });
      statusBox.textContent = `签字回执：card_state=${CardState[res.cardState] ?? res.cardState} · new_card_rev=${res.newCardRev.toString()}`;
    } catch (err) {
      statusBox.textContent = `提交签字失败：${err instanceof Error ? err.message : String(err)}`;
    }
  }

  async function loadCard(query: string): Promise<void> {
    const trimmed = query.trim();
    if (!trimmed) {
      statusBox.textContent = "请输入 short_code 或 card_id。";
      return;
    }
    statusBox.textContent = "正在向绑定权威拉取待确认卡片…";
    try {
      const isShortCode = /^[A-Z0-9]{4}-[A-Z0-9]{4}$/i.test(trimmed);
      const res = await inbox.getCard(
        isShortCode ? { shortCode: trimmed } : { cardId: trimmed },
      );
      if (!res.card) {
        statusBox.textContent = "未找到对应待确认卡片。";
        clearChildren(cardSlot);
        return;
      }
      activeCard = res.card;
      statusBox.textContent = `已加载卡片 ${res.card.cardId}，请逐项核对参数与 action_digest。`;
      renderDesktopTcbCard(cardSlot, res.card, boundEndpoint, {
        enrolledDevices,
        onSignDeviceBound: async (deviceId, optionId) => {
          if (!activeCard) return;
          statusBox.textContent = `正在调用 macOS Keychain (${deviceId}) 执行 Ed25519 签字…`;
          try {
            const dto = await tauriCommands.signCardDeviceBound({
              deviceId,
              actionDigest: bytesToHex(activeCard.actionDigest),
              nonceBase64: bytesToBase64(activeCard.nonce),
            });
            const proof = create(PresenceProofSchema, {
              tier: PresenceTier.DEVICE_BOUND,
              challengeNonce: base64ToBytes(dto.challengeNonce),
              actionDigest: base64ToBytes(dto.actionDigest),
              deviceId: dto.deviceId,
              deviceSignature: base64ToBytes(dto.deviceSignature),
              signedAt: create(TimestampSchema, {
                seconds: BigInt(dto.signedAtSeconds),
                nanos: dto.signedAtNanos,
              }),
            });
            await submitDecision(activeCard, optionId, proof);
          } catch (err) {
            statusBox.textContent = `Keychain DEVICE_BOUND 签字失败：${err instanceof Error ? err.message : String(err)}`;
          }
        },
        onSignVerified: async (optionId) => {
          if (!activeCard) return;
          statusBox.textContent = "等待 WebAuthn (UV=required) 物理认证器签字…";
          try {
            const proof = await requestWebAuthnPresenceProof({
              card: activeCard,
              origin: boundEndpoint,
            });
            await submitDecision(activeCard, optionId, proof);
          } catch (err) {
            statusBox.textContent = `WebAuthn 签字失败：${err instanceof Error ? err.message : String(err)}`;
          }
        },
        onSignSessionOnly: async (optionId) => {
          if (!activeCard) return;
          try {
            const proof = buildSessionOnlyPresenceProof(
              activeCard,
              `desktop-local-${Date.now()}`,
            );
            await submitDecision(activeCard, optionId, proof);
          } catch (err) {
            statusBox.textContent = `SESSION_ONLY 签字被拒绝：${err instanceof Error ? err.message : String(err)}`;
          }
        },
      });
    } catch (err) {
      statusBox.textContent = `拉取卡片失败：${err instanceof Error ? err.message : String(err)}`;
    }
  }

  const form = el(
    "form",
    { class: "lookup-form" },
    el("label", { for: "tcb-lookup-input" }, "短码 / 卡片 ID"),
    codeInput,
    lookupBtn,
  );
  form.addEventListener("submit", (ev) => {
    ev.preventDefault();
    void loadCard(codeInput.value);
  });

  clearChildren(root);
  root.appendChild(
    el(
      "main",
      { class: "tcb-container" },
      el(
        "header",
        { class: "page-header" },
        el("h1", undefined, "Nerv TCB 可信主权确认（隔离窗口）"),
        el("span", { class: "badge-neutral" }, "零偏好 · 独立 Webview"),
      ),
      headerBanner,
      form,
      statusBox,
      cardSlot,
    ),
  );

  // 仅读取 card_id / short_code 定位参数；严禁从 URL 读取权威地址或展示元数据
  const params = new URLSearchParams(window.location.search);
  const initialQuery = params.get("short_code") ?? params.get("card_id") ?? "";
  if (initialQuery) {
    codeInput.value = initialQuery;
    void loadCard(initialQuery);
  }
}

if (typeof document !== "undefined") {
  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", () => {
      void mountDesktopTcbApp();
    });
  } else {
    void mountDesktopTcbApp();
  }
}
