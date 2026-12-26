// Nerv macOS 桌面端（Tauri v2）库入口：组装 Keychain 签字器、TCB 隔离窗口、守护进程连接与状态栏菜单。

pub mod commands;
pub mod daemon;
pub mod keychain;
pub mod tcb_window;

use daemon::{DaemonConnector, DEFAULT_LOCAL_ENDPOINT};
use keychain::{compute_action_digest, DeviceKeyManager, MemoryKeyStore};

/// 全局共享桌面端运行态（通过 Tauri State 注入命令处理器）。
pub struct AppState {
    pub key_manager: DeviceKeyManager,
    pub daemon: DaemonConnector,
}

impl AppState {
    pub fn new(initial_endpoint: impl Into<String>) -> Self {
        Self {
            key_manager: DeviceKeyManager::default_platform(),
            daemon: DaemonConnector::new(initial_endpoint),
        }
    }
}

/// 无头自检/冒烟验证模式（供 SSH 远程真机验证 Mach-O 产物、黄金向量与 cs8000d Hub 连通性）。
/// 若显式传入 endpoint 且探活不可达，直接返回 Err（非零退出码），严禁误绿。
pub fn run_smoke_check(endpoint: Option<String>) -> Result<serde_json::Value, String> {
    let golden = compute_action_digest(
        "approve_node",
        b"node=gpu1",
        1,
        2,
        b"nonce-1",
        1_700_000_000,
    )
    .map_err(|e| e.to_string())?;
    let golden_hex = hex::encode(golden);
    let expected = "7da13061f18a2a1561743e857628e3b8f133f9beb22c6de91be0b9869e84ec74";
    if golden_hex != expected {
        return Err(format!("黄金向量失配：got={golden_hex}, want={expected}"));
    }

    // 隔离内存签字验签闭环（不碰用户默认 Keychain）
    let mem_mgr = DeviceKeyManager::new(Box::new(MemoryKeyStore::new()));
    let dev = mem_mgr
        .enroll_new_device("smoke-device")
        .map_err(|e| e.to_string())?;
    let proof = mem_mgr
        .sign_device_bound("smoke-device", &golden, b"nonce-1")
        .map_err(|e| e.to_string())?;
    let pub_bytes: [u8; 32] = hex::decode(&dev.public_key_hex)
        .map_err(|e| e.to_string())?
        .try_into()
        .map_err(|_| "public key length".to_string())?;
    let sig_bytes = hex::decode(&proof.device_signature_hex).map_err(|e| e.to_string())?;
    let sig_ok = DeviceKeyManager::verify_device_bound(&pub_bytes, &golden, b"nonce-1", &sig_bytes)
        .map_err(|e| e.to_string())?;
    if !sig_ok {
        return Err("Ed25519 DEVICE_BOUND 冒烟验签失败".into());
    }

    let probe = if let Some(ep) = endpoint {
        let rt = tokio::runtime::Runtime::new().map_err(|e| e.to_string())?;
        let connector = DaemonConnector::new(ep.clone());
        let status = daemon::classify_endpoint(&ep, true).map_err(|e| e.to_string())?;
        let result = rt.block_on(connector.probe(Some(&ep)));
        if !result.reachable {
            return Err(format!(
                "显式端点探活失败（{}）：{}",
                result.endpoint_url,
                result.error.unwrap_or_else(|| "unreachable".into())
            ));
        }
        Some(serde_json::json!({
            "classification": status,
            "probe": result,
        }))
    } else {
        None
    };

    Ok(serde_json::json!({
        "ok": true,
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "goldenActionDigestHex": golden_hex,
        "deviceBoundSignVerified": sig_ok,
        "endpointProbe": probe,
    }))
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    let initial_endpoint = std::env::var("NERV_ENDPOINT")
        .unwrap_or_else(|_| DEFAULT_LOCAL_ENDPOINT.to_string());

    tauri::Builder::default()
        .manage(AppState::new(initial_endpoint))
        .setup(|app| {
            daemon::setup_tray(app)?;
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            commands::get_desktop_status,
            commands::configure_endpoint,
            commands::probe_daemon,
            commands::enroll_device_key,
            commands::rotate_device_key,
            commands::list_device_keys,
            commands::compute_card_action_digest,
            commands::sign_card_device_bound,
            commands::open_tcb_window,
            commands::inspect_tcb_policy,
            commands::trigger_emergency_stop,
        ])
        .run(tauri::generate_context!())
        .expect("启动 Nerv Desktop (Tauri v2) 失败");
}
