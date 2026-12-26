// 物理隔离 TCB 确认独立原生窗口与策略校验引擎（Doc 03 & Doc 04 红线）。
// 红线约束：
// 1. 独立无偏好 Webview 窗口（incognito = true，与主窗口物理隔离存储）；
// 2. 导航白名单仅放行受控内置 /tcb/confirm 或 /tcb.html，严禁外部导航或 URL 注入权威地址/展示元数据；
// 3. 跨 Owner 主权动作永久禁止 SESSION_ONLY 降级；非公信 HTTPS 或 localhost 强制标红 LOCAL_TRUST_ONLY；
// 4. 窗口按权威端点哈希隔离标签，切换端点时自动关闭旧权威的 TCB 窗口防错签。

use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tauri::{AppHandle, Manager, WebviewUrl, WebviewWindowBuilder};
use thiserror::Error;
use url::Url;

pub const TCB_WINDOW_LABEL_PREFIX: &str = "tcb-confirm-";

/// TCB 确认页永久禁止出现的偏好/展示元数据/非安全 DOM 标识。
pub const TCB_FORBIDDEN_SYMBOLS: &[&str] = &[
    "UserPreferenceDoc",
    "PreferenceService",
    "GetUserPreferenceDoc",
    "PutUserPreferenceDoc",
    "displayMeta",
    "display_meta",
    "displayTitle",
    "display_title",
    "dangerouslySetInnerHTML",
    "innerHTML",
    "outerHTML",
];

#[derive(Debug, Error, PartialEq, Eq)]
pub enum TcbPolicyError {
    #[error("TCB 窗口导航被安全白名单阻断：{0}")]
    NavigationBlocked(String),
    #[error("TCB 查询参数非法：{0}")]
    InvalidQueryParam(String),
    #[error("创建 TCB 独立窗口失败：{0}")]
    WindowCreationFailed(String),
    #[error("关闭旧权威 TCB 独立窗口失败：{0}")]
    WindowCloseFailed(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenTcbWindowRequest {
    pub card_id: Option<String>,
    pub short_code: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TcbPolicyInput {
    pub sovereign_class: String,
    pub action_type: String,
    pub owner_id: String,
    pub required_signers: Vec<String>,
    pub required_presence: String,
    pub endpoint_url: String,
    pub server_local_trust_only: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TcbPolicyDecision {
    pub cross_owner: bool,
    pub local_trust_only: bool,
    pub allow_session_only: bool,
}

/// 判定是否为本地或非公信 HTTPS 源（与 @nerv/ui-core detectLocalTrustOnly 严格一致）。
pub fn detect_local_trust_only(endpoint_url: &str, server_local_trust_only: bool) -> bool {
    if server_local_trust_only || endpoint_url.trim().is_empty() {
        return true;
    }
    let parsed = match Url::parse(endpoint_url) {
        Ok(u) => u,
        Err(_) => return true,
    };
    if parsed.scheme() != "https" {
        return true;
    }
    let host = match parsed.host_str() {
        Some(h) => h.to_ascii_lowercase(),
        None => return true,
    };
    host == "localhost"
        || host == "127.0.0.1"
        || host == "::1"
        || host == "[::1]"
        || host.ends_with(".localhost")
}

/// 判定动作是否涉及跨 Owner / 跨组织主权边界（与 Go presence.IsCrossOwnerAction 与 TS ui-core 一致）。
pub fn is_cross_owner_action(
    sovereign_class: &str,
    action_type: &str,
    required_signers: &[String],
    owner_id: &str,
) -> bool {
    if sovereign_class == "SOVEREIGN_ACTION_CLASS_ACCEPT_FEDERATION"
        || sovereign_class == "SOVEREIGN_ACTION_CLASS_RELAX_GOVERNANCE_OR_CROSS_OWNER"
    {
        return true;
    }
    let lower = action_type.to_ascii_lowercase();
    for kw in [
        "accept_federation",
        "federation_pairing",
        "cross_owner",
        "grant_direct_link_cross_owner",
    ] {
        if lower.contains(kw) {
            return true;
        }
    }
    let mut distinct = HashSet::new();
    for signer in required_signers {
        if signer.is_empty() {
            continue;
        }
        distinct.insert(signer.as_str());
        if !owner_id.is_empty() && signer != owner_id {
            return true;
        }
    }
    distinct.len() > 1
}

/// 评估 TCB 窗口策略：跨 Owner 永久禁止 SESSION_ONLY。
pub fn evaluate_tcb_policy(input: &TcbPolicyInput) -> TcbPolicyDecision {
    let cross_owner = is_cross_owner_action(
        &input.sovereign_class,
        &input.action_type,
        &input.required_signers,
        &input.owner_id,
    );
    let local_trust_only =
        detect_local_trust_only(&input.endpoint_url, input.server_local_trust_only);
    let allow_session_only =
        !cross_owner && input.required_presence == "PRESENCE_TIER_SESSION_ONLY";

    TcbPolicyDecision {
        cross_owner,
        local_trust_only,
        allow_session_only,
    }
}

/// 严格校验 TCB 窗口允许加载的导航 URL：
/// - 仅允许 Tauri 内置包源（tauri://localhost / http(s)://tauri.localhost）
/// - 路径仅允许 /tcb/confirm、/tcb/confirm/index.html 或 /tcb.html
/// - 查询参数白名单仅允许 card_id / short_code，严禁 URL 注入权威地址或展示元数据
pub fn validate_tcb_navigation(url: &Url) -> Result<(), TcbPolicyError> {
    let scheme = url.scheme();
    let host = url.host_str().unwrap_or("");
    let is_bundled_origin = (scheme == "tauri" && host == "localhost")
        || ((scheme == "http" || scheme == "https") && host == "tauri.localhost");

    if !is_bundled_origin {
        return Err(TcbPolicyError::NavigationBlocked(format!(
            "禁止 TCB 窗口访问非受控源：{url}"
        )));
    }

    let path = url.path();
    let path_allowed = matches!(
        path,
        "/tcb/confirm" | "/tcb/confirm/" | "/tcb/confirm/index.html" | "/tcb.html"
    );
    if !path_allowed {
        return Err(TcbPolicyError::NavigationBlocked(format!(
            "禁止 TCB 窗口访问非 TCB 路径：{path}"
        )));
    }

    for (k, v) in url.query_pairs() {
        if k != "card_id" && k != "short_code" {
            return Err(TcbPolicyError::NavigationBlocked(format!(
                "TCB 窗口禁止携带未授权查询参数：{k}"
            )));
        }
        validate_identifier_token(&v)?;
    }
    Ok(())
}

fn validate_identifier_token(token: &str) -> Result<(), TcbPolicyError> {
    if token.is_empty() || token.len() > 128 {
        return Err(TcbPolicyError::InvalidQueryParam(
            "标识长度必须在 1..=128 之间".into(),
        ));
    }
    if !token
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    {
        return Err(TcbPolicyError::InvalidQueryParam(format!(
            "标识包含非法字符：{token}"
        )));
    }
    Ok(())
}

/// 构造受控的相对 TCB 窗口路径（仅含 card_id 或 short_code）。
pub fn build_tcb_window_path(req: &OpenTcbWindowRequest) -> Result<String, TcbPolicyError> {
    if let Some(code) = req.short_code.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        validate_identifier_token(code)?;
        return Ok(format!("tcb/confirm/index.html?short_code={code}"));
    }
    if let Some(card_id) = req.card_id.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        validate_identifier_token(card_id)?;
        return Ok(format!("tcb/confirm/index.html?card_id={card_id}"));
    }
    Ok("tcb/confirm/index.html".to_string())
}

/// 计算权威端点的 8 位十六进制短哈希标签。
pub fn endpoint_auth_tag(endpoint_url: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(endpoint_url.trim().trim_end_matches('/').as_bytes());
    hex::encode(&hasher.finalize()[..4])
}

/// 生成绑定特定权威端点的 TCB 窗口唯一标签，杜绝跨权威复用同一手工确认窗。
pub fn make_authority_window_label(endpoint_url: &str, req: &OpenTcbWindowRequest) -> String {
    let auth_tag = endpoint_auth_tag(endpoint_url);

    let raw = req
        .card_id
        .as_deref()
        .or(req.short_code.as_deref())
        .unwrap_or("manual");
    let sanitized: String = raw
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .take(28)
        .collect();
    let suffix = if sanitized.is_empty() {
        "manual"
    } else {
        sanitized.as_str()
    };
    format!("{TCB_WINDOW_LABEL_PREFIX}{auth_tag}-{suffix}")
}

/// 判断给定窗口标签是否属于非目标权威端点的旧 TCB 窗口。
pub fn is_stale_tcb_window_label(label: &str, target_endpoint: &str) -> bool {
    if !label.starts_with(TCB_WINDOW_LABEL_PREFIX) {
        return false;
    }
    let expected_prefix = format!("{TCB_WINDOW_LABEL_PREFIX}{}-", endpoint_auth_tag(target_endpoint));
    !label.starts_with(&expected_prefix)
}

/// 关闭列表中所有不属于 target_endpoint 的旧 TCB 窗口；任意关闭失败均显式返回错误（支持可测注入）。
pub fn close_stale_tcb_labels_with<F>(
    labels: &[String],
    target_endpoint: &str,
    mut close_fn: F,
) -> Result<usize, TcbPolicyError>
where
    F: FnMut(&str) -> Result<(), String>,
{
    let mut closed = 0;
    let mut errors = Vec::new();
    for label in labels {
        if is_stale_tcb_window_label(label, target_endpoint) {
            match close_fn(label) {
                Ok(()) => closed += 1,
                Err(e) => errors.push(format!("{label}: {e}")),
            }
        }
    }
    if !errors.is_empty() {
        return Err(TcbPolicyError::WindowCloseFailed(errors.join("; ")));
    }
    Ok(closed)
}

/// 切换端点（或同端点重试）时无条件关闭所有不属于目标权威端点的残留旧 TCB 窗口；
/// 任意关闭失败必须显式报错，绝不静默忽略。
pub fn close_stale_tcb_windows(
    app: &AppHandle,
    target_endpoint: &str,
) -> Result<usize, TcbPolicyError> {
    let windows = app.webview_windows();
    let labels: Vec<String> = windows.keys().cloned().collect();
    close_stale_tcb_labels_with(&labels, target_endpoint, |label| {
        if let Some(win) = windows.get(label) {
            win.close().map_err(|e| e.to_string())
        } else {
            Ok(())
        }
    })
}

/// 打开物理隔离的原生 TCB 确认窗口：
/// - incognito(true) 彻底隔离 Cookie/LocalStorage/WebStorage（零偏好共享）
/// - on_navigation 硬拦截全部外部或非 TCB 路由跳转
/// - 窗口标签严格绑定当前权威端点哈希
pub fn open_isolated_tcb_window(
    app: &AppHandle,
    bound_endpoint: &str,
    req: OpenTcbWindowRequest,
) -> Result<String, TcbPolicyError> {
    let rel_path = build_tcb_window_path(&req)?;
    let label = make_authority_window_label(bound_endpoint, &req);

    if let Some(existing) = app.get_webview_window(&label) {
        let _ = existing.show();
        let _ = existing.set_focus();
        return Ok(label);
    }

    let url = WebviewUrl::App(rel_path.into());
    WebviewWindowBuilder::new(app, &label, url)
        .title(format!(
            "Nerv TCB 可信主权确认（隔离无偏好 · {}）",
            bound_endpoint.trim()
        ))
        .inner_size(860.0, 760.0)
        .min_inner_size(700.0, 560.0)
        .resizable(true)
        .always_on_top(true)
        .incognito(true)
        .on_navigation(|target_url| validate_tcb_navigation(target_url).is_ok())
        .build()
        .map_err(|e| TcbPolicyError::WindowCreationFailed(e.to_string()))?;

    Ok(label)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tcb_navigation_whitelist_blocks_external_and_non_tcb_routes() {
        let ok_urls = [
            "tauri://localhost/tcb/confirm/index.html",
            "tauri://localhost/tcb/confirm/index.html?card_id=card-tauri-1",
            "tauri://localhost/tcb.html?short_code=ABCD-EFGH",
            "http://tauri.localhost/tcb/confirm?card_id=card_99",
        ];
        for raw in ok_urls {
            let u = Url::parse(raw).unwrap();
            assert!(validate_tcb_navigation(&u).is_ok(), "应放行受控 TCB URL: {raw}");
        }

        let blocked_urls = [
            "https://evil.example.com/tcb/confirm",
            "http://127.0.0.1:7420/tcb/confirm",
            "tauri://localhost/index.html",
            "tauri://localhost/tcb/confirm?authority_url=https://evil.com",
            "tauri://localhost/tcb/confirm?display_title=fake",
            "tauri://localhost/tcb/confirm?card_id=../etc/passwd",
            "javascript:alert(1)",
        ];
        for raw in blocked_urls {
            let u = Url::parse(raw).unwrap();
            assert!(
                validate_tcb_navigation(&u).is_err(),
                "必须阻断非受控/越界 TCB URL: {raw}"
            );
        }
    }

    #[test]
    fn cross_owner_permanently_disables_session_only() {
        let cross = evaluate_tcb_policy(&TcbPolicyInput {
            sovereign_class: "SOVEREIGN_ACTION_CLASS_ACCEPT_FEDERATION".into(),
            action_type: "accept_federation".into(),
            owner_id: "owner-alice".into(),
            required_signers: vec!["owner-alice".into(), "owner-bob".into()],
            required_presence: "PRESENCE_TIER_SESSION_ONLY".into(),
            endpoint_url: "https://hub.example.ts.net".into(),
            server_local_trust_only: false,
        });
        assert!(cross.cross_owner);
        assert!(!cross.local_trust_only);
        assert!(!cross.allow_session_only);

        let same_owner_local = evaluate_tcb_policy(&TcbPolicyInput {
            sovereign_class: "SOVEREIGN_ACTION_CLASS_APPROVE_NODE".into(),
            action_type: "approve_node".into(),
            owner_id: "owner-alice".into(),
            required_signers: vec!["owner-alice".into()],
            required_presence: "PRESENCE_TIER_SESSION_ONLY".into(),
            endpoint_url: "http://127.0.0.1:7420".into(),
            server_local_trust_only: false,
        });
        assert!(!same_owner_local.cross_owner);
        assert!(same_owner_local.local_trust_only);
        assert!(same_owner_local.allow_session_only);
    }

    #[test]
    fn authority_window_labels_are_isolated_across_endpoints() {
        let req = OpenTcbWindowRequest {
            card_id: None,
            short_code: None,
        };
        let label_a = make_authority_window_label("http://127.0.0.1:7420", &req);
        let label_b = make_authority_window_label("http://100.126.211.29:7420", &req);
        assert!(label_a.starts_with(TCB_WINDOW_LABEL_PREFIX));
        assert!(label_b.starts_with(TCB_WINDOW_LABEL_PREFIX));
        assert_ne!(label_a, label_b);
        assert!(is_stale_tcb_window_label(&label_a, "http://100.126.211.29:7420"));
        assert!(!is_stale_tcb_window_label(&label_b, "http://100.126.211.29:7420"));
        assert!(!is_stale_tcb_window_label("main", "http://100.126.211.29:7420"));
    }

    #[test]
    fn retrying_same_endpoint_after_close_failure_retries_closing_stale_tcb_windows() {
        let req = OpenTcbWindowRequest {
            card_id: Some("card-old".into()),
            short_code: None,
        };
        let old_label = make_authority_window_label("http://hub-a.local:7420", &req);
        let target_b = "http://hub-b.local:7420";
        let mut open_labels = vec!["main".to_string(), old_label.clone()];
        let mut attempts = 0usize;

        // 第 1 次切换至 B：关闭旧窗失败，必须显式报错且旧窗仍存在
        let err1 = close_stale_tcb_labels_with(&open_labels, target_b, |_| {
            attempts += 1;
            Err("simulated close failure".into())
        });
        assert!(matches!(err1, Err(TcbPolicyError::WindowCloseFailed(_))));
        assert_eq!(attempts, 1);

        // 第 2 次重试同端点 B：必须再次尝试关闭残留旧窗，成功后彻底清除
        let ok2 = close_stale_tcb_labels_with(&open_labels, target_b, |lbl| {
            attempts += 1;
            assert_eq!(lbl, old_label);
            Ok(())
        })
        .unwrap();
        assert_eq!(ok2, 1);
        assert_eq!(attempts, 2);
        open_labels.retain(|l| l != &old_label);
        assert!(!open_labels.iter().any(|l| is_stale_tcb_window_label(l, target_b)));
    }

    #[test]
    fn build_tcb_window_path_rejects_injection() {
        assert_eq!(
            build_tcb_window_path(&OpenTcbWindowRequest {
                card_id: Some("card-123".into()),
                short_code: None,
            })
            .unwrap(),
            "tcb/confirm/index.html?card_id=card-123"
        );
        assert!(build_tcb_window_path(&OpenTcbWindowRequest {
            card_id: Some("card-1&authority=evil".into()),
            short_code: None,
        })
        .is_err());
    }
}
