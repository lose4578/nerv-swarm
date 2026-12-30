// Nerv macOS 桌面端（Tauri v2）库入口：组装极简 DaemonConnector、原生托盘与 5 个 IPC 命令。

pub mod commands;
pub mod daemon;

use daemon::{DaemonConnector, DEFAULT_LOCAL_ENDPOINT};

/// 全局共享桌面端运行态（通过 Tauri State 注入命令处理器）。
pub struct AppState {
    pub daemon: DaemonConnector,
}

impl AppState {
    pub fn new(initial_endpoint: impl Into<String>) -> Self {
        Self {
            daemon: DaemonConnector::new(initial_endpoint),
        }
    }
}

/// 无头冒烟自检模式（供远程真机验证 Mach-O 产物、端点校验与 nerv-swarm `/healthz` + `/v1/status` 连通性）。
/// 若显式传入 endpoint 且探活不可达，直接返回 Err（非零退出码），严禁误绿。
pub fn run_smoke_check(endpoint: Option<String>) -> Result<serde_json::Value, String> {
    // 校验默认端点规范与非法协议拦截
    let default_status =
        daemon::classify_endpoint(DEFAULT_LOCAL_ENDPOINT).map_err(|e| e.to_string())?;
    if daemon::classify_endpoint("ftp://127.0.0.1:21").is_ok() {
        return Err("端点协议校验异常：未拦截非法 ftp:// 协议".into());
    }

    let discovered = daemon::discover_local_endpoint();

    let endpoint_probe = if let Some(ep) = endpoint {
        let target_status = daemon::classify_endpoint(&ep).map_err(|e| e.to_string())?;
        let connector = DaemonConnector::new(target_status.endpoint_url.clone());
        let auth_token = std::env::var("NERV_AUTH_TOKEN")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty());
        let rt = tokio::runtime::Runtime::new().map_err(|e| e.to_string())?;
        let result = rt.block_on(connector.probe(
            Some(&target_status.endpoint_url),
            auth_token.as_deref(),
        ));
        if !result.reachable {
            return Err(format!(
                "显式端点探活失败（{}）：{}",
                result.endpoint_url,
                result.error.unwrap_or_else(|| "unreachable".into())
            ));
        }
        Some(serde_json::json!({
            "endpoint": target_status,
            "probe": result,
        }))
    } else {
        None
    };

    Ok(serde_json::json!({
        "ok": true,
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "version": env!("CARGO_PKG_VERSION"),
        "default_endpoint": default_status.endpoint_url,
        "discovered": discovered,
        "endpoint_probe": endpoint_probe,
    }))
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    let initial_endpoint = std::env::var("NERV_ENDPOINT")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| daemon::discover_local_endpoint().endpoint_url);

    tauri::Builder::default()
        .manage(AppState::new(initial_endpoint))
        .setup(|app| {
            daemon::setup_tray(app)?;
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            commands::get_desktop_status,
            commands::discover_local_endpoint,
            commands::configure_endpoint,
            commands::probe_daemon,
            commands::stop_swarm,
        ])
        .run(tauri::generate_context!())
        .expect("启动 Nerv Desktop (Tauri v2) 失败");
}
