// 本地/远端 nervd 守护进程连接器、端点代次保护、Emergency STOP 目标契约与 macOS 状态栏（Tray）菜单。

use std::net::Ipv4Addr;
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use reqwest::Client;
use serde::{Deserialize, Serialize};
use tauri::menu::{Menu, MenuItem, PredefinedMenuItem};
use tauri::tray::TrayIconBuilder;
use tauri::{App, AppHandle, Emitter, Manager};
use thiserror::Error;
use url::Url;

use crate::tcb_window::{detect_local_trust_only, open_isolated_tcb_window, OpenTcbWindowRequest};
use crate::AppState;

/// 与 Go internal/app/app.go 默认监听端口（Hub/Standalone 7420、Node 7421）保持一致。
pub const DEFAULT_LOCAL_ENDPOINT: &str = "http://127.0.0.1:7420";

/// 可选远端 Hub 端点提示：仅从环境变量 NERV_REMOTE_HUB 读取，未配置时返回空串（严禁硬编码开发者私网地址）。
pub fn default_remote_hub_hint() -> String {
    std::env::var("NERV_REMOTE_HUB")
        .ok()
        .map(|v| v.trim().to_string())
        .unwrap_or_default()
}

#[derive(Debug, Error)]
pub enum DaemonError {
    #[error("端点 URL 非法：{0}")]
    InvalidEndpoint(String),
    #[error("过期的端点切换代次（收到 {provided}，当前已为 {current}），已忽略以防分裂")]
    StaleEndpointEpoch { provided: u64, current: u64 },
    #[error("Emergency STOP 目标非法：{0}")]
    InvalidStopTarget(String),
    #[error("连接 nervd 网关失败：{0}")]
    TransportFailed(String),
    #[error("nervd 网关返回异常状态 HTTP {status}：{body}")]
    RpcHttpError { status: u16, body: String },
    #[error("Emergency STOP 被后端拒绝：{0}")]
    StopRejected(String),
}

/// 统一 Emergency STOP 目标模型（严格对齐 proto/nerv/v1/swarm.proto EmergencyStopRequest 四选一互斥契约）。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", content = "id", rename_all = "snake_case")]
pub enum EmergencyStopTarget {
    AllOwnedNodes,
    Node(String),
    Swarm(String),
    Agent(String),
}

impl EmergencyStopTarget {
    /// 校验目标合法性并推导稳定 opKey.targetScope（符合 spi.ValidateOpKey，不含易变 URI 字符）。
    pub fn validate_and_scope(&self) -> Result<String, DaemonError> {
        match self {
            Self::AllOwnedNodes => Ok("all_owned_nodes".to_string()),
            Self::Node(id) => {
                let id = id.trim();
                if id.is_empty() {
                    return Err(DaemonError::InvalidStopTarget("node_id 不能为空".into()));
                }
                Ok(format!("node/{id}"))
            }
            Self::Swarm(id) => {
                let id = id.trim();
                if id.is_empty() {
                    return Err(DaemonError::InvalidStopTarget("swarm_id 不能为空".into()));
                }
                Ok(format!("swarm/{id}"))
            }
            Self::Agent(id) => {
                let id = id.trim();
                if id.is_empty() {
                    return Err(DaemonError::InvalidStopTarget("agent_id 不能为空".into()));
                }
                Ok(format!("agent/{id}"))
            }
        }
    }
}

/// 构造严格符合 nerv.v1.EmergencyStopRequest 契约的 JSON 载荷（四者互斥且必有其一）。
pub fn build_emergency_stop_payload(
    target: &EmergencyStopTarget,
    reason: &str,
    op_id: &str,
) -> Result<serde_json::Value, DaemonError> {
    let target_scope = target.validate_and_scope()?;
    let trimmed_reason = if reason.trim().is_empty() {
        "macOS desktop emergency stop"
    } else {
        reason.trim()
    };

    let mut obj = serde_json::Map::new();
    obj.insert(
        "opKey".into(),
        serde_json::json!({
            "issuer": "nerv-desktop",
            "subjectId": "macos-desktop",
            "targetScope": target_scope,
            "opId": op_id,
        }),
    );
    obj.insert("reason".into(), serde_json::Value::String(trimmed_reason.into()));

    match target {
        EmergencyStopTarget::AllOwnedNodes => {
            obj.insert("allOwnedNodes".into(), serde_json::Value::Bool(true));
        }
        EmergencyStopTarget::Node(id) => {
            obj.insert("nodeId".into(), serde_json::Value::String(id.trim().into()));
        }
        EmergencyStopTarget::Swarm(id) => {
            obj.insert("swarmId".into(), serde_json::Value::String(id.trim().into()));
        }
        EmergencyStopTarget::Agent(id) => {
            obj.insert("agentId".into(), serde_json::Value::String(id.trim().into()));
        }
    }

    Ok(serde_json::Value::Object(obj))
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct EndpointStatus {
    pub endpoint_url: String,
    pub endpoint_epoch: u64,
    /// 原生端单调递增值：仅在真实提交新端点时递增（validate 绝不递增），彻底隔离未提交预校验与已提交读回。
    pub committed_seq: u64,
    pub mode: String,
    pub is_https: bool,
    pub is_tailscale_ip: bool,
    pub local_trust_only: bool,
    pub recommended_presence_tier: String,
    pub presence_reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonProbeResult {
    pub endpoint_url: String,
    pub reachable: bool,
    pub latency_ms: u64,
    pub swarms_count: usize,
    pub pending_cards_total: u64,
    pub server_local_trust_only: bool,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct StopTargetReceipt {
    pub target_id: String,
    #[serde(default)]
    pub target_kind: String,
    #[serde(default)]
    pub stop_epoch: String,
    pub phase: String,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EmergencyStopReceipt {
    pub endpoint_url: String,
    pub target_scope: String,
    /// ACCEPTED | UNKNOWN（REJECTED 直接以 DaemonError::StopRejected 返回错误）。
    pub outcome_status: String,
    pub outcome_reason: String,
    pub overall_phase: String,
    pub stop_epoch: String,
    pub confirmed_stopped: bool,
    pub partial_or_unknown: bool,
    pub empty_targets: bool,
    pub targets_count: usize,
    pub targets: Vec<StopTargetReceipt>,
    pub raw_response: serde_json::Value,
}

/// 严格解析并分类 EmergencyStopResponse：
/// - OUTCOME_STATUS_REJECTED -> 返回 Err(StopRejected)
/// - OUTCOME_STATUS_UNKNOWN -> confirmed_stopped=false, partial_or_unknown=true
/// - OUTCOME_STATUS_ACCEPTED -> 仅当 overallPhase == STOP_PHASE_STOPPED 且所有目标均已确认停止时 confirmed_stopped=true
pub fn parse_emergency_stop_receipt(
    endpoint_url: String,
    target_scope: String,
    parsed: serde_json::Value,
) -> Result<EmergencyStopReceipt, DaemonError> {
    let result = parsed.get("result");
    let raw_status = result
        .and_then(|r| r.get("status"))
        .and_then(|s| s.as_str())
        .unwrap_or("OUTCOME_STATUS_UNSPECIFIED");
    let outcome_reason = result
        .and_then(|r| r.get("reason"))
        .and_then(|m| m.as_str())
        .unwrap_or("")
        .to_string();

    if raw_status == "OUTCOME_STATUS_REJECTED" {
        let msg = if !outcome_reason.is_empty() {
            outcome_reason
        } else {
            result
                .and_then(|r| r.get("errorCode"))
                .and_then(|c| c.as_str())
                .unwrap_or("OUTCOME_STATUS_REJECTED")
                .to_string()
        };
        return Err(DaemonError::StopRejected(msg));
    }

    let overall_phase = parsed
        .get("overallPhase")
        .and_then(|v| v.as_str())
        .unwrap_or("STOP_PHASE_UNSPECIFIED")
        .to_string();
    let stop_epoch = parsed
        .get("stopEpoch")
        .map(|v| v.to_string().trim_matches('"').to_string())
        .unwrap_or_else(|| "0".to_string());

    let targets: Vec<StopTargetReceipt> = parsed
        .get("targets")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .map(|item| StopTargetReceipt {
                    target_id: item
                        .get("targetId")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string(),
                    target_kind: item
                        .get("targetKind")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string(),
                    stop_epoch: item
                        .get("stopEpoch")
                        .map(|v| v.to_string().trim_matches('"').to_string())
                        .unwrap_or_default(),
                    phase: item
                        .get("phase")
                        .and_then(|v| v.as_str())
                        .unwrap_or("STOP_PHASE_UNSPECIFIED")
                        .to_string(),
                    detail: item
                        .get("detail")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string(),
                })
                .collect()
        })
        .unwrap_or_default();

    let empty_targets = targets.is_empty();
    let (outcome_status, confirmed_stopped, partial_or_unknown) = match raw_status {
        "OUTCOME_STATUS_ACCEPTED" => {
            // R3-P2-02：all_owned_nodes 空目标集合不可判为已确认停止（无法证明存在已停自有节点）；
            // 其余定向作用域按 overallPhase 与全部 targets.phase == STOP_PHASE_STOPPED 判定。
            let all_targets_stopped = if target_scope == "all_owned_nodes" {
                !empty_targets && targets.iter().all(|t| t.phase == "STOP_PHASE_STOPPED")
            } else {
                targets.iter().all(|t| t.phase == "STOP_PHASE_STOPPED")
            };
            let confirmed = overall_phase == "STOP_PHASE_STOPPED" && all_targets_stopped;
            let partial_unknown = !confirmed
                || matches!(
                    overall_phase.as_str(),
                    "STOP_PHASE_PARTIAL" | "STOP_PHASE_UNKNOWN" | "STOP_PHASE_UNSPECIFIED"
                );
            ("ACCEPTED".to_string(), confirmed, partial_unknown)
        }
        "OUTCOME_STATUS_UNKNOWN" => ("UNKNOWN".to_string(), false, true),
        other => (other.to_string(), false, true),
    };

    Ok(EmergencyStopReceipt {
        endpoint_url,
        target_scope,
        outcome_status,
        outcome_reason,
        overall_phase,
        stop_epoch,
        confirmed_stopped,
        partial_or_unknown,
        empty_targets,
        targets_count: targets.len(),
        targets,
        raw_response: parsed,
    })
}

/// 判定 IPv4 地址是否落于 Tailscale CGNAT 网段 100.64.0.0/10。
pub fn is_tailscale_cgnat(host: &str) -> bool {
    if let Ok(ip) = host.parse::<Ipv4Addr>() {
        let octets = ip.octets();
        return octets[0] == 100 && (octets[1] & 0xc0) == 64;
    }
    host.ends_with(".ts.net")
}

/// 分析目标 nervd/Hub 端点的网络形态与可用最高物理在场等级（VERIFIED / DEVICE_BOUND / LOCAL_TRUST_ONLY）。
pub fn classify_endpoint(
    raw_url: &str,
    has_enrolled_device: bool,
) -> Result<EndpointStatus, DaemonError> {
    classify_endpoint_with_epoch(raw_url, has_enrolled_device, 0, 0)
}

pub fn classify_endpoint_with_epoch(
    raw_url: &str,
    has_enrolled_device: bool,
    endpoint_epoch: u64,
    committed_seq: u64,
) -> Result<EndpointStatus, DaemonError> {
    let trimmed = raw_url.trim().trim_end_matches('/');
    let parsed = Url::parse(trimmed).map_err(|e| DaemonError::InvalidEndpoint(e.to_string()))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(DaemonError::InvalidEndpoint(format!(
            "仅支持 http/https 协议，实际为 {}",
            parsed.scheme()
        )));
    }
    let host = parsed
        .host_str()
        .ok_or_else(|| DaemonError::InvalidEndpoint("缺少主机名".into()))?
        .to_ascii_lowercase();

    let is_https = parsed.scheme() == "https";
    let is_tailscale_ip = is_tailscale_cgnat(&host);
    let is_local = host == "localhost"
        || host == "127.0.0.1"
        || host == "::1"
        || host == "[::1]"
        || host.ends_with(".localhost");
    let local_trust_only = detect_local_trust_only(trimmed, false);

    let mode = if is_local {
        "local-nervd".to_string()
    } else if is_tailscale_ip {
        "remote-tailscale-hub".to_string()
    } else {
        "remote-hub".to_string()
    };

    let (recommended_presence_tier, presence_reason) = if !local_trust_only {
        (
            "VERIFIED".to_string(),
            "公信 HTTPS 源，支持平台 WebAuthn（若已登记）与 Keychain DEVICE_BOUND".to_string(),
        )
    } else if has_enrolled_device {
        (
            "DEVICE_BOUND".to_string(),
            "非公信 HTTPS 源，已使用 macOS Keychain Ed25519 设备密钥提供 DEVICE_BOUND 签字"
                .to_string(),
        )
    } else {
        (
            "LOCAL_TRUST_ONLY".to_string(),
            "本机或纯 HTTP 源且尚未登记设备密钥，仅限同主权 SESSION_ONLY 开发模式".to_string(),
        )
    };

    Ok(EndpointStatus {
        endpoint_url: trimmed.to_string(),
        endpoint_epoch,
        committed_seq,
        mode,
        is_https,
        is_tailscale_ip,
        local_trust_only,
        recommended_presence_tier,
        presence_reason,
    })
}

struct EndpointState {
    url: String,
    epoch: u64,
    /// 仅在真实提交端点时递增的单调提交序号（validate_endpoint_switch 绝不推进）。
    committed_seq: u64,
    /// 记录已受理/校验过的最高前端切换代次，确保较新请求 C(11) 即使失败也能阻断更早乱序 B(10) 迟到覆盖。
    max_seen_epoch: u64,
}

/// 管理当前连接的 nervd/Hub 网关地址，并封装单调代次保护、ConnectRPC 探活与 Emergency STOP。
pub struct DaemonConnector {
    state: Mutex<EndpointState>,
    http: Client,
}

impl DaemonConnector {
    pub fn new(initial_endpoint: impl Into<String>) -> Self {
        let http = Client::builder()
            .timeout(Duration::from_secs(8))
            .build()
            .expect("reqwest client build");
        Self {
            state: Mutex::new(EndpointState {
                url: initial_endpoint.into(),
                epoch: 0,
                committed_seq: 0,
                max_seen_epoch: 0,
            }),
            http,
        }
    }

    pub fn current_endpoint(&self) -> String {
        self.state.lock().expect("endpoint lock poisoned").url.clone()
    }

    pub fn current_endpoint_and_epoch(&self) -> (String, u64, u64) {
        let guard = self.state.lock().expect("endpoint lock poisoned");
        (
            guard.url.clone(),
            guard.epoch.max(guard.max_seen_epoch),
            guard.committed_seq,
        )
    }

    /// 预校验单调 switch_epoch 与目标 URL：
    /// R6-P1-03：必须先校验并推进 max_seen_epoch，再校验 URL 格式，
    /// 确保更高代次的非法 URL 请求（如 C#3）同样能推进水位、彻底阻断更早乱序请求（如 B#2）迟到提交。
    pub fn validate_endpoint_switch(
        &self,
        raw_url: &str,
        switch_epoch: Option<u64>,
    ) -> Result<String, DaemonError> {
        {
            let mut guard = self.state.lock().expect("endpoint lock poisoned");
            let floor = guard.epoch.max(guard.max_seen_epoch);
            if let Some(ev) = switch_epoch {
                if ev < floor {
                    return Err(DaemonError::StaleEndpointEpoch {
                        provided: ev,
                        current: floor,
                    });
                }
                if ev > guard.max_seen_epoch {
                    guard.max_seen_epoch = ev;
                }
            }
        }
        let status = classify_endpoint(raw_url, false)?;
        Ok(status.endpoint_url)
    }

    /// 更新当前端点；若显式传入 switch_epoch，先单调推进 max_seen_epoch 再校验 URL，严拒乱序旧代次覆盖新端点。
    pub fn set_endpoint_with_epoch(
        &self,
        raw_url: &str,
        switch_epoch: Option<u64>,
    ) -> Result<(String, u64, u64, bool), DaemonError> {
        if let Some(ev) = switch_epoch {
            let mut guard = self.state.lock().expect("endpoint lock poisoned");
            let floor = guard.epoch.max(guard.max_seen_epoch);
            if ev < floor {
                return Err(DaemonError::StaleEndpointEpoch {
                    provided: ev,
                    current: floor,
                });
            }
            if ev > guard.max_seen_epoch {
                guard.max_seen_epoch = ev;
            }
        }
        let status = classify_endpoint(raw_url, false)?;
        let mut guard = self.state.lock().expect("endpoint lock poisoned");
        let floor = guard.epoch.max(guard.max_seen_epoch);
        if let Some(ev) = switch_epoch {
            if ev < floor {
                return Err(DaemonError::StaleEndpointEpoch {
                    provided: ev,
                    current: floor,
                });
            }
            guard.epoch = ev;
            guard.max_seen_epoch = guard.max_seen_epoch.max(ev);
        } else {
            let next = floor.saturating_add(1);
            guard.epoch = next;
            guard.max_seen_epoch = next;
        }
        let changed = guard.url != status.endpoint_url;
        guard.url = status.endpoint_url.clone();
        guard.committed_seq = guard.committed_seq.saturating_add(1);
        Ok((guard.url.clone(), guard.epoch, guard.committed_seq, changed))
    }

    /// 探活指定或当前 nervd 网关（调用 SwarmService/GetMeshOverview）。
    pub async fn probe(&self, endpoint_override: Option<&str>) -> DaemonProbeResult {
        let base = endpoint_override
            .map(|s| s.trim().trim_end_matches('/').to_string())
            .unwrap_or_else(|| self.current_endpoint());
        let start = Instant::now();

        let overview_url = format!("{base}/nerv.v1.SwarmService/GetMeshOverview");
        let overview_res = self
            .http
            .post(&overview_url)
            .header("content-type", "application/json")
            .body(r#"{"pageSize":50}"#)
            .send()
            .await;

        let latency_ms = start.elapsed().as_millis() as u64;
        let resp = match overview_res {
            Ok(r) => r,
            Err(e) => {
                return DaemonProbeResult {
                    endpoint_url: base,
                    reachable: false,
                    latency_ms,
                    swarms_count: 0,
                    pending_cards_total: 0,
                    server_local_trust_only: true,
                    error: Some(e.to_string()),
                };
            }
        };

        if !resp.status().is_success() {
            let status = resp.status().as_u16();
            let body = resp.text().await.unwrap_or_default();
            return DaemonProbeResult {
                endpoint_url: base,
                reachable: false,
                latency_ms,
                swarms_count: 0,
                pending_cards_total: 0,
                server_local_trust_only: true,
                error: Some(format!("HTTP {status}: {body}")),
            };
        }

        let json: serde_json::Value = match resp.json().await {
            Ok(v) => v,
            Err(e) => {
                return DaemonProbeResult {
                    endpoint_url: base,
                    reachable: false,
                    latency_ms,
                    swarms_count: 0,
                    pending_cards_total: 0,
                    server_local_trust_only: true,
                    error: Some(format!("解析 GetMeshOverview JSON 失败：{e}")),
                };
            }
        };

        let swarms_count = json
            .get("swarms")
            .and_then(|v| v.as_array())
            .map(|a| a.len())
            .unwrap_or(0);
        let pending_cards_total = json
            .get("pendingCardsTotal")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let server_local_trust_only = json
            .get("localTrustOnly")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);

        DaemonProbeResult {
            endpoint_url: base,
            reachable: true,
            latency_ms,
            swarms_count,
            pending_cards_total,
            server_local_trust_only,
            error: None,
        }
    }

    /// 经高优控制通道向当前 nervd 网关触发带明确目标的 Emergency STOP，并严格解析回执状态。
    pub async fn trigger_emergency_stop(
        &self,
        target: &EmergencyStopTarget,
        reason: &str,
    ) -> Result<EmergencyStopReceipt, DaemonError> {
        let target_scope = target.validate_and_scope()?;
        let base = self.current_endpoint();
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_millis();
        let op_id = format!("desktop-stop-{now_ms}");
        let body = build_emergency_stop_payload(target, reason, &op_id)?;

        let url = format!("{base}/nerv.v1.SwarmService/EmergencyStop");
        let resp = self
            .http
            .post(&url)
            .header("content-type", "application/json")
            .json(&body)
            .send()
            .await
            .map_err(|e| DaemonError::TransportFailed(e.to_string()))?;

        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| DaemonError::TransportFailed(e.to_string()))?;
        if !status.is_success() {
            return Err(DaemonError::RpcHttpError {
                status: status.as_u16(),
                body: text,
            });
        }
        let parsed: serde_json::Value = serde_json::from_str(&text)
            .map_err(|e| DaemonError::TransportFailed(format!("解析 EmergencyStop 回执失败：{e}")))?;

        parse_emergency_stop_receipt(base, target_scope, parsed)
    }
}

fn focus_main_window(app: &AppHandle) {
    if let Some(win) = app.get_webview_window("main") {
        let _ = win.show();
        let _ = win.unminimize();
        let _ = win.set_focus();
    }
}

/// 初始化 macOS 状态栏/菜单栏托盘菜单（快捷打开 Inbox、卡住处置、TCB 窗口与 Emergency STOP）。
pub fn setup_tray(app: &mut App) -> tauri::Result<()> {
    let open_console =
        MenuItem::with_id(app, "open_console", "打开 L1 Swarm 控制台", true, None::<&str>)?;
    let focus_inbox =
        MenuItem::with_id(app, "focus_inbox", "查看 Attention Inbox 待批", true, None::<&str>)?;
    let focus_recovery = MenuItem::with_id(
        app,
        "focus_recovery",
        "Agent 卡住处置 (Explain/Cancel/Steer/Kill)",
        true,
        None::<&str>,
    )?;
    let open_tcb = MenuItem::with_id(
        app,
        "open_tcb",
        "打开 TCB 隔离签字窗口 (DEVICE_BOUND)",
        true,
        None::<&str>,
    )?;
    let sep1 = PredefinedMenuItem::separator(app)?;
    let emergency_stop = MenuItem::with_id(
        app,
        "emergency_stop",
        "⚠ Emergency STOP（停止全部自有节点）",
        true,
        None::<&str>,
    )?;
    let sep2 = PredefinedMenuItem::separator(app)?;
    let quit = MenuItem::with_id(app, "quit", "退出 Nerv Desktop", true, None::<&str>)?;

    let menu = Menu::with_items(
        app,
        &[
            &open_console,
            &focus_inbox,
            &focus_recovery,
            &open_tcb,
            &sep1,
            &emergency_stop,
            &sep2,
            &quit,
        ],
    )?;

    let mut builder = TrayIconBuilder::with_id("nerv-tray")
        .menu(&menu)
        .tooltip("Nerv Desktop — L1 Swarm & TCB")
        .on_menu_event(|app, event| match event.id().as_ref() {
            "open_console" => focus_main_window(app),
            "focus_inbox" => {
                focus_main_window(app);
                let _ = app.emit("nerv://tray-action", "focus-inbox");
            }
            "focus_recovery" => {
                focus_main_window(app);
                let _ = app.emit("nerv://tray-action", "focus-recovery");
            }
            "open_tcb" => {
                let endpoint = app.state::<AppState>().daemon.current_endpoint();
                let _ = open_isolated_tcb_window(
                    app,
                    &endpoint,
                    OpenTcbWindowRequest {
                        card_id: None,
                        short_code: None,
                    },
                );
            }
            "emergency_stop" => {
                focus_main_window(app);
                // 明确发出 all_owned_nodes 专属动作，严禁被主窗口局部下拉框覆写
                let _ = app.emit("nerv://tray-action", "emergency-stop-all-owned");
            }
            "quit" => app.exit(0),
            _ => {}
        });

    if let Some(icon) = app.default_window_icon() {
        builder = builder.icon(icon.clone());
    }
    builder.build(app)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_classification_distinguishes_verified_device_bound_and_local_trust() {
        let https_ts = classify_endpoint("https://hub.example.ts.net", true).unwrap();
        assert_eq!(https_ts.recommended_presence_tier, "VERIFIED");
        assert!(!https_ts.local_trust_only);
        assert!(https_ts.is_tailscale_ip);

        let ts_http_with_key = classify_endpoint("http://100.64.0.10:7420", true).unwrap();
        assert_eq!(ts_http_with_key.recommended_presence_tier, "DEVICE_BOUND");
        assert!(ts_http_with_key.local_trust_only);
        assert!(ts_http_with_key.is_tailscale_ip);
        assert_eq!(ts_http_with_key.mode, "remote-tailscale-hub");

        let local_no_key = classify_endpoint("http://127.0.0.1:7420", false).unwrap();
        assert_eq!(local_no_key.recommended_presence_tier, "LOCAL_TRUST_ONLY");
        assert!(local_no_key.local_trust_only);
        assert_eq!(local_no_key.mode, "local-nervd");

        assert!(classify_endpoint("ftp://127.0.0.1:21", false).is_err());
    }

    #[test]
    fn stale_endpoint_epoch_is_rejected_to_prevent_split_brain() {
        let conn = DaemonConnector::new(DEFAULT_LOCAL_ENDPOINT);
        let (ep_c, epoch_c, seq_c, _) = conn
            .set_endpoint_with_epoch("http://100.64.0.10:7420", Some(2))
            .unwrap();
        assert_eq!(ep_c, "http://100.64.0.10:7420");
        assert_eq!(epoch_c, 2);
        assert_eq!(seq_c, 1);

        // validate_endpoint_switch 推进 max_seen_epoch 但绝不提前推进 committed_seq
        conn.validate_endpoint_switch("http://127.0.0.1:7421", Some(3))
            .unwrap();
        let (url_mid, epoch_mid, seq_mid) = conn.current_endpoint_and_epoch();
        assert_eq!(url_mid, "http://100.64.0.10:7420");
        assert_eq!(epoch_mid, 3);
        assert_eq!(seq_mid, 1);

        // 迟到的代次 2 切换必须被拒绝，当前原生端点保持不变
        let stale = conn.set_endpoint_with_epoch("http://127.0.0.1:7421", Some(2));
        assert!(matches!(stale, Err(DaemonError::StaleEndpointEpoch { provided: 2, current: 3 })));
        assert_eq!(conn.current_endpoint(), "http://100.64.0.10:7420");
    }

    #[test]
    fn emergency_stop_payload_sets_mutually_exclusive_target_and_rejects_empty() {
        let p_all = build_emergency_stop_payload(
            &EmergencyStopTarget::AllOwnedNodes,
            "panic",
            "op-1",
        )
        .unwrap();
        assert_eq!(p_all["allOwnedNodes"], true);
        assert!(p_all.get("nodeId").is_none());
        assert!(p_all.get("swarmId").is_none());
        assert!(p_all.get("agentId").is_none());
        assert_eq!(p_all["opKey"]["targetScope"], "all_owned_nodes");

        let p_node = build_emergency_stop_payload(
            &EmergencyStopTarget::Node("node-tr-mac".into()),
            "freeze node",
            "op-2",
        )
        .unwrap();
        assert_eq!(p_node["nodeId"], "node-tr-mac");
        assert!(p_node.get("allOwnedNodes").is_none());
        assert_eq!(p_node["opKey"]["targetScope"], "node/node-tr-mac");

        let p_swarm = build_emergency_stop_payload(
            &EmergencyStopTarget::Swarm("sw-1".into()),
            "",
            "op-3",
        )
        .unwrap();
        assert_eq!(p_swarm["swarmId"], "sw-1");
        assert_eq!(p_swarm["opKey"]["targetScope"], "swarm/sw-1");

        let p_agent = build_emergency_stop_payload(
            &EmergencyStopTarget::Agent("ag-1".into()),
            "halt agent",
            "op-4",
        )
        .unwrap();
        assert_eq!(p_agent["agentId"], "ag-1");
        assert_eq!(p_agent["opKey"]["targetScope"], "agent/ag-1");

        assert!(build_emergency_stop_payload(&EmergencyStopTarget::Node("  ".into()), "x", "op-5").is_err());
        assert!(build_emergency_stop_payload(&EmergencyStopTarget::Swarm("".into()), "x", "op-6").is_err());
        assert!(build_emergency_stop_payload(&EmergencyStopTarget::Agent("".into()), "x", "op-7").is_err());
    }

    #[test]
    fn emergency_stop_receipt_distinguishes_confirmed_partial_unknown_and_rejected() {
        // 1. 全部确认停止
        let ok = parse_emergency_stop_receipt(
            "http://127.0.0.1:7420".into(),
            "all_owned_nodes".into(),
            serde_json::json!({
                "result": { "status": "OUTCOME_STATUS_ACCEPTED" },
                "overallPhase": "STOP_PHASE_STOPPED",
                "stopEpoch": "3",
                "targets": [
                    { "targetId": "node-a", "phase": "STOP_PHASE_STOPPED", "detail": "ok" }
                ]
            }),
        )
        .unwrap();
        assert_eq!(ok.outcome_status, "ACCEPTED");
        assert!(ok.confirmed_stopped);
        assert!(!ok.partial_or_unknown);
        assert_eq!(ok.stop_epoch, "3");

        // 2. 部分失败 / PARTIAL 不可误报 confirmed_stopped
        let partial = parse_emergency_stop_receipt(
            "http://127.0.0.1:7420".into(),
            "all_owned_nodes".into(),
            serde_json::json!({
                "result": { "status": "OUTCOME_STATUS_ACCEPTED" },
                "overallPhase": "STOP_PHASE_PARTIAL",
                "stopEpoch": "4",
                "targets": [
                    { "targetId": "node-a", "phase": "STOP_PHASE_STOPPED", "detail": "ok" },
                    { "targetId": "node-b", "phase": "STOP_PHASE_UNKNOWN", "detail": "offline" }
                ]
            }),
        )
        .unwrap();
        assert!(!partial.confirmed_stopped);
        assert!(partial.partial_or_unknown);
        assert_eq!(partial.targets.len(), 2);

        // 3. OUTCOME_STATUS_UNKNOWN 不可误报 confirmed_stopped
        let unknown = parse_emergency_stop_receipt(
            "http://127.0.0.1:7420".into(),
            "node/node-b".into(),
            serde_json::json!({
                "result": { "status": "OUTCOME_STATUS_UNKNOWN", "reason": "node unreachable" },
                "overallPhase": "STOP_PHASE_UNKNOWN",
                "stopEpoch": "4"
            }),
        )
        .unwrap();
        assert_eq!(unknown.outcome_status, "UNKNOWN");
        assert!(!unknown.confirmed_stopped);
        assert!(unknown.partial_or_unknown);

        // 4. OUTCOME_STATUS_REJECTED 必须返回 Err(StopRejected)
        let rej = parse_emergency_stop_receipt(
            "http://127.0.0.1:7420".into(),
            "node/node-c".into(),
            serde_json::json!({
                "result": { "status": "OUTCOME_STATUS_REJECTED", "reason": "auth denied" }
            }),
        );
        assert!(matches!(rej, Err(DaemonError::StopRejected(_))));

        // 5. R3-P2-02: all_owned_nodes 空目标不可误判为 confirmed_stopped
        let empty_all = parse_emergency_stop_receipt(
            "http://127.0.0.1:7420".into(),
            "all_owned_nodes".into(),
            serde_json::json!({
                "result": { "status": "OUTCOME_STATUS_ACCEPTED" },
                "overallPhase": "STOP_PHASE_STOPPED",
                "stopEpoch": "5",
                "targets": []
            }),
        )
        .unwrap();
        assert!(empty_all.empty_targets);
        assert!(!empty_all.confirmed_stopped);
        assert!(empty_all.partial_or_unknown);
    }

    #[test]
    fn r6_p1_03_invalid_url_with_higher_epoch_still_advances_floor_and_blocks_older_commit() {
        let connector = DaemonConnector::new("http://hub-a.local:7420");
        // 1. B#2 先通过预校验
        assert!(connector
            .validate_endpoint_switch("http://hub-b.local:7420", Some(2))
            .is_ok());
        // 2. 更高代次非法 URL C#3 被拒，但必须推进 max_seen_epoch=3
        let err = connector.validate_endpoint_switch("ftp://invalid-c", Some(3));
        assert!(matches!(err, Err(DaemonError::InvalidEndpoint(_))));
        assert_eq!(
            connector.current_endpoint_and_epoch(),
            ("http://hub-a.local:7420".to_string(), 3, 0)
        );
        // 3. 迟到 B#2 提交必须因 StaleEndpointEpoch(2 < 3) 被硬拒，绝不造成 UI=A / native=B 分裂
        let commit_b = connector.set_endpoint_with_epoch("http://hub-b.local:7420", Some(2));
        assert!(matches!(
            commit_b,
            Err(DaemonError::StaleEndpointEpoch {
                provided: 2,
                current: 3
            })
        ));
        assert_eq!(connector.current_endpoint(), "http://hub-a.local:7420");
    }
}
