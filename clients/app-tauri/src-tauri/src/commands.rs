// Tauri v2 IPC 命令桥接层：向前端主窗口与隔离 TCB 窗口提供强类型原生能力。

use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use serde::{Deserialize, Serialize};
use tauri::{AppHandle, Emitter, State};

use crate::daemon::{
    classify_endpoint_with_epoch, DaemonProbeResult, EmergencyStopReceipt, EmergencyStopTarget,
    EndpointStatus, DEFAULT_REMOTE_HUB_HINT,
};
use crate::keychain::{compute_action_digest, DeviceBoundProof, EnrolledDeviceInfo};
use crate::tcb_window::{
    close_stale_tcb_windows, evaluate_tcb_policy, open_isolated_tcb_window, OpenTcbWindowRequest,
    TcbPolicyDecision, TcbPolicyInput,
};
use crate::AppState;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DesktopStatus {
    pub os: String,
    pub arch: String,
    pub keychain_backend: String,
    pub keychain_error: Option<String>,
    pub endpoint: EndpointStatus,
    pub remote_hub_hint: String,
    pub enrolled_devices: Vec<EnrolledDeviceInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignCardRequest {
    pub device_id: String,
    /// 32 字节 action_digest（支持 64 位 hex 或标准 base64）。
    pub action_digest: String,
    /// 非空 challenge nonce（base64 编码）。
    pub nonce_base64: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ComputeDigestRequest {
    pub action_type: String,
    pub canonical_typed_params_base64: String,
    pub resource_rev: u64,
    pub policy_rev: u64,
    pub nonce_base64: String,
    pub expires_at_unix_ns: i64,
}

fn decode_digest_32(input: &str) -> Result<Vec<u8>, String> {
    let trimmed = input.trim();
    if trimmed.len() == 64 && trimmed.chars().all(|c| c.is_ascii_hexdigit()) {
        return hex::decode(trimmed).map_err(|e| format!("hex 解码失败：{e}"));
    }
    BASE64
        .decode(trimmed)
        .map_err(|e| format!("base64 解码 action_digest 失败：{e}"))
}

#[tauri::command]
pub fn get_desktop_status(state: State<'_, AppState>) -> Result<DesktopStatus, String> {
    // R2-P0-02：Keychain 锁定/暂时不可读不得阻断桌面端点与代次同步或托盘 Emergency STOP 初始化；
    // 通过 keychain_error 显式透传异常，同时 list_device_keys/enroll/sign 仍严格 fail-closed 报错。
    let (devices, keychain_error) = match state.key_manager.list_devices() {
        Ok(list) => (list, None),
        Err(err) => (Vec::new(), Some(err.to_string())),
    };
    let (current_url, current_epoch, committed_seq) = state.daemon.current_endpoint_and_epoch();
    let endpoint = classify_endpoint_with_epoch(
        &current_url,
        !devices.is_empty(),
        current_epoch,
        committed_seq,
    )
    .map_err(|e| e.to_string())?;
    Ok(DesktopStatus {
        os: std::env::consts::OS.to_string(),
        arch: std::env::consts::ARCH.to_string(),
        keychain_backend: state.key_manager.backend_name().to_string(),
        keychain_error,
        endpoint,
        remote_hub_hint: DEFAULT_REMOTE_HUB_HINT.to_string(),
        enrolled_devices: devices,
    })
}

#[tauri::command]
pub async fn configure_endpoint(
    app: AppHandle,
    endpoint_url: String,
    switch_epoch: Option<u64>,
    state: State<'_, AppState>,
) -> Result<EndpointStatus, String> {
    // 1. 先预校验 URL 与单调代次（不提前改写端点，防止关窗失败后同端点重试跳过关窗）
    let normalized = state
        .daemon
        .validate_endpoint_switch(&endpoint_url, switch_epoch)
        .map_err(|e| e.to_string())?;
    // 2. 无论端点是否已变化，均无条件关闭所有不属于目标权威的残留旧 TCB 窗口；关闭失败直接报错中止切换
    close_stale_tcb_windows(&app, &normalized).map_err(|e| e.to_string())?;
    // 3. 确认全部旧权威 TCB 窗口已关闭后，原子提交新端点、代次与单调 committed_seq
    let (committed, applied_epoch, committed_seq, changed) = state
        .daemon
        .set_endpoint_with_epoch(&normalized, switch_epoch)
        .map_err(|e| e.to_string())?;
    if changed {
        let _ = app.emit("nerv://endpoint-changed", &committed);
    }
    let has_device = state.key_manager.has_enrolled_device().unwrap_or(false);
    classify_endpoint_with_epoch(&committed, has_device, applied_epoch, committed_seq)
        .map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn probe_daemon(
    endpoint_url: Option<String>,
    state: State<'_, AppState>,
) -> Result<DaemonProbeResult, String> {
    Ok(state.daemon.probe(endpoint_url.as_deref()).await)
}

#[tauri::command]
pub fn enroll_device_key(
    device_id: String,
    state: State<'_, AppState>,
) -> Result<EnrolledDeviceInfo, String> {
    state
        .key_manager
        .enroll_new_device(&device_id)
        .map_err(|e| e.to_string())
}

#[tauri::command]
pub fn rotate_device_key(
    device_id: String,
    state: State<'_, AppState>,
) -> Result<EnrolledDeviceInfo, String> {
    state
        .key_manager
        .rotate_device_key(&device_id)
        .map_err(|e| e.to_string())
}

#[tauri::command]
pub fn list_device_keys(state: State<'_, AppState>) -> Result<Vec<EnrolledDeviceInfo>, String> {
    state.key_manager.list_devices().map_err(|e| e.to_string())
}

#[tauri::command]
pub fn compute_card_action_digest(req: ComputeDigestRequest) -> Result<String, String> {
    let params = BASE64
        .decode(req.canonical_typed_params_base64.trim())
        .map_err(|e| format!("params base64 非法：{e}"))?;
    let nonce = BASE64
        .decode(req.nonce_base64.trim())
        .map_err(|e| format!("nonce base64 非法：{e}"))?;
    let digest = compute_action_digest(
        &req.action_type,
        &params,
        req.resource_rev,
        req.policy_rev,
        &nonce,
        req.expires_at_unix_ns,
    )
    .map_err(|e| e.to_string())?;
    Ok(hex::encode(digest))
}

#[tauri::command]
pub fn sign_card_device_bound(
    req: SignCardRequest,
    state: State<'_, AppState>,
) -> Result<DeviceBoundProof, String> {
    let digest = decode_digest_32(&req.action_digest)?;
    let nonce = BASE64
        .decode(req.nonce_base64.trim())
        .map_err(|e| format!("nonce base64 非法：{e}"))?;
    state
        .key_manager
        .sign_device_bound(&req.device_id, &digest, &nonce)
        .map_err(|e| e.to_string())
}

#[tauri::command]
pub fn open_tcb_window(
    app: AppHandle,
    req: OpenTcbWindowRequest,
    state: State<'_, AppState>,
) -> Result<String, String> {
    let endpoint = state.daemon.current_endpoint();
    open_isolated_tcb_window(&app, &endpoint, req).map_err(|e| e.to_string())
}

#[tauri::command]
pub fn inspect_tcb_policy(input: TcbPolicyInput) -> TcbPolicyDecision {
    evaluate_tcb_policy(&input)
}

#[tauri::command]
pub async fn trigger_emergency_stop(
    target: EmergencyStopTarget,
    reason: Option<String>,
    state: State<'_, AppState>,
) -> Result<EmergencyStopReceipt, String> {
    state
        .daemon
        .trigger_emergency_stop(&target, reason.as_deref().unwrap_or(""))
        .await
        .map_err(|e| e.to_string())
}
