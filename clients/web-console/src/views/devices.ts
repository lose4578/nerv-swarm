// 「设备与安全密钥」治理视图（挂接于 /governance/devices）：
// - 在线管理 Ed25519 独立签名设备（DEVICE_BOUND）：列表、在线公钥登记表单与吊销；
// - 管理 WebAuthn / Passkey 凭证（VERIFIED）：列表、吊销与跳转至隔离 TCB 窗口完成注册；
// 安全红线：主控台绝不调用浏览器认证器注册或签字接口，Passkey 注册仅跳转至独立 TCB Origin。

import type {
  EnrolledDeviceRecord,
  WebAuthnCredentialRecord,
} from "@nerv/sdk-ts/v1alpha1";
import { detectLocalTrustOnly, formatId, formatRelativeTime } from "@nerv/ui-core";
import { icon } from "../components/icons";
import {
  openConfirmModal,
  openDangerTypeConfirmModal,
  openFormModal,
} from "../components/modal";
import {
  renderEmptyState,
  renderIdChip,
  renderStatusCode,
} from "../components/primitives";
import type { AppContext } from "../context";
import { clearChildren, el } from "../dom";

/** 解析 32 字节 Ed25519 公钥（支持 64 位十六进制或 Base64 / Base64URL）。 */
export function decodeEd25519PublicKey(raw: string): Uint8Array {
  const cleaned = raw.trim().replace(/\s+/g, "");
  if (!cleaned) {
    throw new Error("Ed25519 公钥不能为空");
  }
  if (/^[0-9a-fA-F]{64}$/.test(cleaned)) {
    const out = new Uint8Array(32);
    for (let i = 0; i < 32; i++) {
      out[i] = Number.parseInt(cleaned.slice(i * 2, i * 2 + 2), 16);
    }
    return out;
  }
  const normalized = cleaned.replace(/-/g, "+").replace(/_/g, "/");
  const padLen = (4 - (normalized.length % 4)) % 4;
  const padded = normalized + "=".repeat(padLen);
  let bin: string;
  try {
    bin = globalThis.atob(padded);
  } catch {
    throw new Error("公钥格式非法：请输入 64 位 Hex 或 32 字节 Base64 编码的 Ed25519 公钥");
  }
  if (bin.length !== 32) {
    throw new Error(`Ed25519 公钥长度必须为 32 字节（当前解码为 ${bin.length} 字节）`);
  }
  const bytes = new Uint8Array(32);
  for (let i = 0; i < 32; i++) {
    bytes[i] = bin.charCodeAt(i);
  }
  return bytes;
}

/**
 * 构造隔离 TCB 窗口的 Passkey 注册链接（fail-closed）：
 * 仅当网关下发合法 http(s) tcb_origin 时返回链接，为空时拒绝构造。
 */
export function buildTcbPasskeyRegisterHref(tcbOrigin?: string): string | null {
  if (!tcbOrigin) return null;
  try {
    const parsed = new URL(tcbOrigin);
    if (parsed.protocol === "http:" || parsed.protocol === "https:") {
      return `${parsed.origin}/tcb/confirm?mode=register_passkey`;
    }
  } catch {
    // 非法 URL 拒绝构造链接
  }
  return null;
}

export interface DevicesSectionHandle {
  readonly reload: () => Promise<void>;
  readonly render: () => void;
}

/** 渲染「设备与安全密钥」完整治理区块（供 governance.ts 子标签页挂载）。 */
export function mountDevicesSection(
  container: HTMLElement,
  ctx: AppContext,
): DevicesSectionHandle {
  let includeRevoked = false;
  let devices: readonly EnrolledDeviceRecord[] = [];
  let credentials: readonly WebAuthnCredentialRecord[] = [];
  let loadError = "";
  let loading = false;

  const host = el("div", { class: "form-stack" });
  clearChildren(container);
  container.appendChild(host);

  const openEnrollDeviceModal = async () => {
    const st = ctx.store.get();
    const vals = await openFormModal({
      title: "在线登记独立签名设备 (Ed25519)",
      badge: "DEVICE_BOUND",
      description: "登记 32 字节 Ed25519 公钥后立即热生效，可用于无 HTTPS 或异机物理在场签字。",
      confirmLabel: "登记设备",
      tone: "primary",
      fields: [
        {
          name: "deviceId",
          label: "设备 ID (device_id)",
          placeholder: "例如 laptop-ed25519",
          required: true,
          mono: true,
        },
        {
          name: "publicKey",
          label: "Ed25519 公钥（64 位 Hex 或 Base64）",
          type: "textarea",
          placeholder: "粘贴 32 字节原始公钥的 Hex 或 Base64 字符串",
          required: true,
          mono: true,
        },
        {
          name: "label",
          label: "可读备注（可选）",
          placeholder: "例如 办公笔记本 Keychain",
        },
        {
          name: "nodeId",
          label: "关联节点 ID（可选，防工作节点自签）",
          type: "select",
          value: "",
          options: [
            { value: "", label: "不绑定工作节点（独立设备）" },
            ...st.nodes.map((n) => ({ value: n.nodeId, label: n.nodeId })),
          ],
          hint: "若填写节点 ID，该节点将禁止为自身发起的主权变更签字。",
        },
      ],
      validate: (v) => {
        try {
          decodeEd25519PublicKey(v.publicKey);
          return null;
        } catch (err) {
          return err instanceof Error ? err.message : String(err);
        }
      },
    });
    if (!vals) return;

    const publicKey = decodeEd25519PublicKey(vals.publicKey);
    const deviceId = vals.deviceId.trim();
    const opKey = ctx.makeOpKey(`device:${deviceId}`);
    await ctx.executeOp(`登记签名设备 ${deviceId}`, opKey, () =>
      ctx.v1alpha1.deviceAuth.enrollDevice({
        opKey,
        deviceId,
        ownerId: ctx.store.get().principal?.ownerId || "",
        nodeId: vals.nodeId.trim(),
        publicKey,
        label: vals.label.trim(),
      }),
    );
    await reload();
  };

  const render = () => {
    clearChildren(host);
    const st = ctx.store.get();

    const toggleRevokedBtn = el(
      "button",
      {
        type: "button",
        class: includeRevoked ? "btn btn-primary btn-sm" : "btn btn-sm",
        "data-devices-action": "toggle-revoked",
      },
      includeRevoked ? "隐藏已吊销" : "显示已吊销",
    );
    toggleRevokedBtn.addEventListener("click", () => {
      includeRevoked = !includeRevoked;
      void reload();
    });

    const enrollBtn = el(
      "button",
      {
        type: "button",
        class: "btn btn-primary btn-sm",
        "data-devices-action": "enroll-device",
      },
      icon("plus", 12),
      "登记 Ed25519 设备",
    );
    enrollBtn.addEventListener("click", () => void openEnrollDeviceModal());

    const refreshBtn = el("button", { type: "button", class: "btn btn-sm" }, icon("refresh", 12), "刷新");
    refreshBtn.addEventListener("click", () => void reload());

    if (loadError) {
      host.appendChild(
        el("div", { class: "panel panel-body muted text-12" }, `加载设备列表失败：${loadError}`),
      );
    }

    // 1. Ed25519 独立签名设备面板
    const devPanel = el(
      "section",
      { class: "panel", "data-devices-panel": "ed25519" },
      el(
        "div",
        { class: "panel-head" },
        el("span", { class: "caps" }, `ED25519 SIGNING DEVICES · ${devices.length}`),
        el("div", { class: "inline-bar" }, toggleRevokedBtn, refreshBtn, enrollBtn),
      ),
    );

    if (loading && devices.length === 0) {
      devPanel.appendChild(el("div", { class: "panel-body muted mono text-12" }, "正在加载设备列表…"));
    } else if (devices.length === 0) {
      devPanel.appendChild(
        renderEmptyState("尚未登记独立 Ed25519 签名设备。", "登记 Ed25519 设备", () => void openEnrollDeviceModal()),
      );
    } else {
      const tbody = el("tbody");
      for (const dev of devices) {
        const revBtn = dev.revoked
          ? el("span", { class: "muted text-11" }, "已吊销")
          : el(
              "button",
              {
                type: "button",
                class: "btn btn-danger btn-sm",
                "data-revoke-device": dev.deviceId,
              },
              "吊销",
            );
        if (!dev.revoked) {
          revBtn.addEventListener("click", () => {
            void (async () => {
              const ok = await openDangerTypeConfirmModal({
                title: `吊销独立签名设备 ${dev.deviceId}`,
                badge: "REVOKE DEVICE",
                message: "吊销后该设备公钥将立即失效（含静态配置覆盖），无法再用于 DEVICE_BOUND 签字。",
                expectedText: dev.deviceId,
                inputLabel: `请输入设备 ID（${dev.deviceId}）确认吊销`,
                confirmLabel: "确认吊销",
              });
              if (!ok) return;
              const opKey = ctx.makeOpKey(`device:${dev.deviceId}`);
              await ctx.executeOp(`吊销设备 ${dev.deviceId}`, opKey, () =>
                ctx.v1alpha1.deviceAuth.revokeDevice({
                  opKey,
                  deviceId: dev.deviceId,
                  reason: "revoked from web-console",
                }),
              );
              await reload();
            })();
          });
        }

        tbody.appendChild(
          el(
            "tr",
            { class: dev.revoked ? "seen-row" : undefined },
            el("td", { class: "mono" }, dev.deviceId),
            el("td", undefined, dev.label || "—"),
            el("td", { class: "mono fg2" }, dev.nodeId || "独立设备"),
            el("td", undefined, renderIdChip(dev.publicKeyFingerprint || "—", undefined, 10, 6)),
            el(
              "td",
              { class: "mono text-11" },
              el("span", { class: dev.staticConfig ? "badge-static" : "badge-dynamic" }, dev.staticConfig ? "静态启动项" : "在线登记"),
            ),
            el(
              "td",
              undefined,
              renderStatusCode(
                dev.revoked
                  ? { code: "REVOKED", label: "已吊销", tone: "danger", needsHuman: false }
                  : { code: "ACTIVE", label: "有效", tone: "ok", needsHuman: false },
              ),
            ),
            el("td", { class: "mono muted" }, formatRelativeTime(dev.enrolledAt)),
            el("td", undefined, revBtn),
          ),
        );
      }
      devPanel.appendChild(
        el(
          "table",
          { class: "data-table" },
          el(
            "thead",
            undefined,
            el(
              "tr",
              undefined,
              el("th", undefined, "DEVICE ID"),
              el("th", undefined, "LABEL"),
              el("th", undefined, "BOUND NODE"),
              el("th", undefined, "FINGERPRINT"),
              el("th", undefined, "SOURCE"),
              el("th", undefined, "STATE"),
              el("th", undefined, "ENROLLED"),
              el("th", undefined, "ACTION"),
            ),
          ),
          tbody,
        ),
      );
    }

    // 2. WebAuthn / Passkey 安全密钥面板（注册仪式严格跳转至隔离 TCB Origin）
    const registerHref = buildTcbPasskeyRegisterHref(st.tcbOrigin);
    const tcbLocalWarning = st.tcbOrigin ? detectLocalTrustOnly(st.tcbOrigin, false) : true;
    const registerAction = registerHref
      ? el(
          "a",
          {
            href: registerHref,
            target: "_blank",
            rel: "noopener noreferrer",
            class: "btn btn-signal btn-sm",
            "data-devices-action": "open-tcb-passkey-register",
          },
          "在隔离 TCB 窗口注册 Passkey",
          icon("external", 12),
        )
      : el(
          "span",
          {
            class: "mono muted text-11",
            "data-devices-action": "tcb-passkey-unavailable",
          },
          "未配置独立 tcb_origin，无法开启 Passkey 注册页",
        );

    const passkeyPanel = el(
      "section",
      { class: "panel", "data-devices-panel": "passkeys" },
      el(
        "div",
        { class: "panel-head" },
        el("span", { class: "caps" }, `PASSKEYS / WEBAUTHN · ${credentials.length}`),
        el("div", { class: "inline-bar" }, registerAction),
      ),
      el(
        "div",
        { class: "table-footer-note" },
        el(
          "span",
          undefined,
          "安全隔离：Passkey 注册与物理认证仪式仅在独立 TCB Origin 中执行，主控台仅查看元数据与吊销。",
        ),
        tcbLocalWarning && registerHref
          ? el("span", { class: "mono" }, "提示：VERIFIED 需公信 HTTPS TCB 源")
          : null,
      ),
    );

    if (credentials.length === 0) {
      passkeyPanel.appendChild(renderEmptyState("尚未登记 WebAuthn Passkey 凭证。"));
    } else {
      const tbody = el("tbody");
      for (const cred of credentials) {
        const revBtn = cred.revoked
          ? el("span", { class: "muted text-11" }, "已吊销")
          : el(
              "button",
              {
                type: "button",
                class: "btn btn-danger btn-sm",
                "data-revoke-credential": cred.credentialId,
              },
              "吊销",
            );
        if (!cred.revoked) {
          revBtn.addEventListener("click", () => {
            void (async () => {
              const ok = await openConfirmModal({
                title: "吊销 Passkey 安全密钥",
                badge: "REVOKE PASSKEY",
                message: `确认吊销安全密钥「${cred.label || formatId(cred.credentialId, 8, 6)}」？吊销后将无法再用于 VERIFIED 主权签字。`,
                confirmLabel: "确认吊销",
                tone: "danger",
              });
              if (!ok) return;
              const opKey = ctx.makeOpKey(`webauthn:${cred.credentialId}`);
              await ctx.executeOp("吊销 Passkey 凭证", opKey, () =>
                ctx.v1alpha1.deviceAuth.revokeWebAuthnCredential({
                  opKey,
                  credentialId: cred.credentialId,
                  reason: "revoked from web-console",
                }),
              );
              await reload();
            })();
          });
        }

        tbody.appendChild(
          el(
            "tr",
            { class: cred.revoked ? "seen-row" : undefined },
            el("td", undefined, renderIdChip(cred.credentialId, undefined, 10, 6)),
            el("td", undefined, cred.label || "—"),
            el("td", { class: "mono fg2" }, cred.rpId || "—"),
            el("td", { class: "mono" }, cred.algorithm || "—"),
            el("td", undefined, renderIdChip(cred.publicKeyFingerprint || "—", undefined, 10, 6)),
            el(
              "td",
              undefined,
              renderStatusCode(
                cred.revoked
                  ? { code: "REVOKED", label: "已吊销", tone: "danger", needsHuman: false }
                  : { code: "ACTIVE", label: "有效", tone: "ok", needsHuman: false },
              ),
            ),
            el("td", { class: "mono muted" }, formatRelativeTime(cred.registeredAt)),
            el("td", undefined, revBtn),
          ),
        );
      }
      passkeyPanel.appendChild(
        el(
          "table",
          { class: "data-table" },
          el(
            "thead",
            undefined,
            el(
              "tr",
              undefined,
              el("th", undefined, "CREDENTIAL ID"),
              el("th", undefined, "LABEL"),
              el("th", undefined, "RP ID"),
              el("th", undefined, "ALG"),
              el("th", undefined, "FINGERPRINT"),
              el("th", undefined, "STATE"),
              el("th", undefined, "REGISTERED"),
              el("th", undefined, "ACTION"),
            ),
          ),
          tbody,
        ),
      );
    }

    host.append(devPanel, passkeyPanel);
  };

  const reload = async (): Promise<void> => {
    loading = true;
    render();
    try {
      const ownerId = ctx.store.get().principal?.ownerId || "";
      const [devRes, credRes] = await Promise.all([
        ctx.v1alpha1.deviceAuth.listDevices({ ownerId, includeRevoked }),
        ctx.v1alpha1.deviceAuth.listWebAuthnCredentials({ ownerId, includeRevoked }),
      ]);
      devices = devRes.devices;
      credentials = credRes.credentials;
      loadError = "";
    } catch (err) {
      loadError = err instanceof Error ? err.message : String(err);
    } finally {
      loading = false;
      render();
    }
  };

  void reload();
  return { reload, render };
}
