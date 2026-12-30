// Tauri v2 IPC 命令桥接层：仅暴露 5 个极简核心命令，彻底去除旧 Keychain/TCB 包袱。

use serde::{Deserialize, Serialize};
use tauri::{AppHandle, Emitter, State};

use crate::daemon::{
    default_remote_hint, discover_local_endpoint as discover_local, DaemonProbeResult,
    DiscoveredEndpoint, EndpointStatus, StopSwarmResult,
};
use crate::AppState;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DesktopStatus {
    pub os: String,
    pub arch: String,
    pub version: String,
    pub endpoint: EndpointStatus,
    pub remote_hint: String,
}

#[tauri::command]
pub fn get_desktop_status(state: State<'_, AppState>) -> Result<DesktopStatus, String> {
    let endpoint = state.daemon.current_status().map_err(|e| e.to_string())?;
    Ok(DesktopStatus {
        os: std::env::consts::OS.to_string(),
        arch: std::env::consts::ARCH.to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        endpoint,
        remote_hint: default_remote_hint(),
    })
}

#[tauri::command]
pub fn discover_local_endpoint() -> DiscoveredEndpoint {
    discover_local()
}

#[tauri::command]
pub async fn configure_endpoint(
    app: AppHandle,
    endpoint: String,
    expected_epoch: Option<u64>,
    state: State<'_, AppState>,
) -> Result<EndpointStatus, String> {
    let (status, changed) = state
        .daemon
        .configure_endpoint(&endpoint, expected_epoch)
        .map_err(|e| e.to_string())?;
    if changed {
        let _ = app.emit("nerv://endpoint-changed", &status.endpoint_url);
    }
    Ok(status)
}

#[tauri::command]
pub async fn probe_daemon(
    endpoint: Option<String>,
    auth_token: Option<String>,
    state: State<'_, AppState>,
) -> Result<DaemonProbeResult, String> {
    Ok(state
        .daemon
        .probe(endpoint.as_deref(), auth_token.as_deref())
        .await)
}

#[tauri::command]
pub async fn stop_swarm(
    swarm_id: String,
    auth_token: Option<String>,
    state: State<'_, AppState>,
) -> Result<StopSwarmResult, String> {
    state
        .daemon
        .stop_swarm(&swarm_id, auth_token.as_deref())
        .await
        .map_err(|e| e.to_string())
}
