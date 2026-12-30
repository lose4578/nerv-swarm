// 本机/远端 nerv-swarm serve 连接管理、serve.addr 自动发现、单调代次防分裂切换、
// HTTP/JSON 探活与停止蜂群、以及 macOS 原生状态栏（Tray）菜单。

use std::net::{Ipv4Addr, Ipv6Addr};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use reqwest::Client;
use serde::{Deserialize, Serialize};
use tauri::menu::{Menu, MenuItem, PredefinedMenuItem};
use tauri::tray::TrayIconBuilder;
use tauri::{App, AppHandle, Emitter, Manager};
use thiserror::Error;
use url::Url;

/// 对齐 cmd/nerv-swarm serve 默认监听端口（127.0.0.1:7620）。
pub const DEFAULT_LOCAL_ENDPOINT: &str = "http://127.0.0.1:7620";

const SERVE_ADDR_FILENAME: &str = "serve.addr";
const HTTP_TIMEOUT_SECS: u64 = 6;

/// 可选远端服务端点提示（仅从环境变量 NERV_REMOTE_ENDPOINT 读取，严禁硬编码私网地址）。
pub fn default_remote_hint() -> String {
    std::env::var("NERV_REMOTE_ENDPOINT")
        .ok()
        .map(|v| v.trim().to_string())
        .unwrap_or_default()
}

#[derive(Debug, Error)]
pub enum DaemonError {
    #[error("端点 URL 非法：{0}")]
    InvalidEndpoint(String),
    #[error("过期的端点切换代次（收到 {provided}，当前水位已为 {current}），已拒绝以防分裂")]
    StaleEndpointEpoch { provided: u64, current: u64 },
    #[error("蜂群 ID 不能为空")]
    InvalidSwarmId,
    #[error("请求 nerv-swarm 失败：{0}")]
    TransportFailed(String),
    #[error("nerv-swarm 返回异常状态 HTTP {status}：{body}")]
    HttpError { status: u16, body: String },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DiscoveredEndpoint {
    pub endpoint_url: String,
    /// 发现来源："serve-addr" | "default"
    pub source: String,
    pub addr_file: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EndpointStatus {
    pub endpoint_url: String,
    pub endpoint_epoch: u64,
    /// 仅在真实提交端点变更时递增的单调提交序号。
    pub committed_seq: u64,
    /// "local" | "tailscale" | "remote"
    pub mode: String,
    pub is_https: bool,
    pub is_loopback: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DaemonProbeResult {
    pub reachable: bool,
    pub endpoint_url: String,
    pub version: String,
    pub node_id: String,
    pub active_swarms: usize,
    pub total_swarms: usize,
    pub latency_ms: u64,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StopSwarmResult {
    pub endpoint_url: String,
    pub swarm_id: String,
    pub status: String,
    pub title: Option<String>,
}

#[derive(Debug, Deserialize)]
struct HealthzPayload {
    #[serde(default)]
    node_id: String,
    #[serde(default)]
    version: String,
}

#[derive(Debug, Deserialize)]
struct StatusPayload {
    #[serde(default)]
    node_id: String,
    #[serde(default)]
    version: String,
    #[serde(default)]
    active_swarms: usize,
    #[serde(default)]
    total_swarms: usize,
}

#[derive(Debug, Deserialize)]
struct StopSwarmEnvelope {
    swarm: Option<StopSwarmInfo>,
}

#[derive(Debug, Deserialize)]
struct StopSwarmInfo {
    #[serde(default)]
    id: String,
    #[serde(default)]
    title: String,
    #[serde(default)]
    status: String,
}

/// 判定主机名是否位于 Tailscale CGNAT 网段（100.64.0.0/10）或 `.ts.net`。
pub fn is_tailscale_host(host: &str) -> bool {
    if let Ok(ip) = host.parse::<Ipv4Addr>() {
        let octets = ip.octets();
        return octets[0] == 100 && (octets[1] & 0xc0) == 64;
    }
    host.ends_with(".ts.net")
}

/// 判定主机名是否为本机回环地址。
pub fn is_loopback_host(host: &str) -> bool {
    let lower = host.trim().to_ascii_lowercase();
    if lower == "localhost" || lower.ends_with(".localhost") {
        return true;
    }
    if let Ok(ip) = lower.parse::<Ipv4Addr>() {
        return ip.is_loopback();
    }
    let bare_v6 = lower.trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = bare_v6.parse::<Ipv6Addr>() {
        return ip.is_loopback();
    }
    false
}

/// 规范化并校验 HTTP/HTTPS 端点地址（去尾斜杠、拒绝非 http/https、拒绝 query/fragment）。
pub fn normalize_endpoint_url(raw_url: &str) -> Result<String, DaemonError> {
    let trimmed = raw_url.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return Err(DaemonError::InvalidEndpoint("端点地址不能为空".into()));
    }
    let parsed = Url::parse(trimmed).map_err(|e| DaemonError::InvalidEndpoint(e.to_string()))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(DaemonError::InvalidEndpoint(format!(
            "仅支持 http/https 协议，实际为 {}",
            parsed.scheme()
        )));
    }
    if parsed.host_str().is_none() {
        return Err(DaemonError::InvalidEndpoint("缺少主机名".into()));
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err(DaemonError::InvalidEndpoint(
            "基础端点 URL 不得包含查询参数或片段".into(),
        ));
    }
    Ok(trimmed.to_string())
}

/// 解析端点形态元数据。
pub fn classify_endpoint_with_epoch(
    raw_url: &str,
    endpoint_epoch: u64,
    committed_seq: u64,
) -> Result<EndpointStatus, DaemonError> {
    let normalized = normalize_endpoint_url(raw_url)?;
    let parsed =
        Url::parse(&normalized).map_err(|e| DaemonError::InvalidEndpoint(e.to_string()))?;
    let host = parsed
        .host_str()
        .ok_or_else(|| DaemonError::InvalidEndpoint("缺少主机名".into()))?
        .to_ascii_lowercase();

    let is_https = parsed.scheme() == "https";
    let is_loopback = is_loopback_host(&host);
    let mode = if is_loopback {
        "local".to_string()
    } else if is_tailscale_host(&host) {
        "tailscale".to_string()
    } else {
        "remote".to_string()
    };

    Ok(EndpointStatus {
        endpoint_url: normalized,
        endpoint_epoch,
        committed_seq,
        mode,
        is_https,
        is_loopback,
    })
}

pub fn classify_endpoint(raw_url: &str) -> Result<EndpointStatus, DaemonError> {
    classify_endpoint_with_epoch(raw_url, 0, 0)
}

/// 按 `NERV_SWARM_DATA_DIR` > `NERV_DATA_DIR` > `$HOME/.nerv-swarm` 推导本机状态目录。
fn resolve_data_dir() -> Option<PathBuf> {
    for key in ["NERV_SWARM_DATA_DIR", "NERV_DATA_DIR"] {
        if let Ok(val) = std::env::var(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(PathBuf::from(trimmed));
            }
        }
    }
    let home = std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .ok()?;
    let trimmed = home.trim();
    if trimmed.is_empty() {
        return None;
    }
    Some(PathBuf::from(trimmed).join(".nerv-swarm"))
}

/// 从指定数据目录读取 `serve.addr`；缺失或内容非法时回退 `DEFAULT_LOCAL_ENDPOINT`。
pub fn discover_endpoint_in_dir(data_dir: Option<&Path>) -> DiscoveredEndpoint {
    if let Some(dir) = data_dir {
        let addr_path = dir.join(SERVE_ADDR_FILENAME);
        if let Ok(raw) = std::fs::read_to_string(&addr_path) {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                let candidate = if trimmed.starts_with("http://") || trimmed.starts_with("https://")
                {
                    trimmed.to_string()
                } else {
                    format!("http://{trimmed}")
                };
                if let Ok(normalized) = normalize_endpoint_url(&candidate) {
                    return DiscoveredEndpoint {
                        endpoint_url: normalized,
                        source: "serve-addr".to_string(),
                        addr_file: Some(addr_path.to_string_lossy().into_owned()),
                    };
                }
            }
        }
    }
    DiscoveredEndpoint {
        endpoint_url: DEFAULT_LOCAL_ENDPOINT.to_string(),
        source: "default".to_string(),
        addr_file: None,
    }
}

/// 自动探测本机运行中的 `nerv-swarm serve` 地址（按 `NERV_SWARM_DATA_DIR` > `NERV_DATA_DIR` > `$HOME/.nerv-swarm`）。
pub fn discover_local_endpoint() -> DiscoveredEndpoint {
    let dir = resolve_data_dir();
    discover_endpoint_in_dir(dir.as_deref())
}

struct EndpointState {
    url: String,
    epoch: u64,
    committed_seq: u64,
    /// 记录已受理/校验过的最高切换代次，防止较新失败请求后被更早乱序请求覆盖分裂。
    max_seen_epoch: u64,
}

/// 管理当前 nerv-swarm 端点状态、代次防分裂切换、双客户端代理隔离（loopback 强制 `.no_proxy()`）与控制请求。
pub struct DaemonConnector {
    state: Mutex<EndpointState>,
    http_loopback: Client,
    http_remote: Client,
}

impl DaemonConnector {
    pub fn new(initial_endpoint: impl Into<String>) -> Self {
        let raw = initial_endpoint.into();
        let initial =
            normalize_endpoint_url(&raw).unwrap_or_else(|_| DEFAULT_LOCAL_ENDPOINT.to_string());
        let timeout = Duration::from_secs(HTTP_TIMEOUT_SECS);
        let http_loopback = Client::builder()
            .timeout(timeout)
            .no_proxy()
            .build()
            .expect("构建 loopback reqwest Client 失败");
        let http_remote = Client::builder()
            .timeout(timeout)
            .build()
            .expect("构建 remote reqwest Client 失败");
        Self {
            state: Mutex::new(EndpointState {
                url: initial,
                epoch: 0,
                committed_seq: 0,
                max_seen_epoch: 0,
            }),
            http_loopback,
            http_remote,
        }
    }

    fn client_for(&self, base_url: &str) -> &Client {
        let is_loopback = Url::parse(base_url)
            .ok()
            .and_then(|u| u.host_str().map(is_loopback_host))
            .unwrap_or(false);
        if is_loopback {
            &self.http_loopback
        } else {
            &self.http_remote
        }
    }

    pub fn current_endpoint(&self) -> String {
        self.state.lock().expect("endpoint lock poisoned").url.clone()
    }

    pub fn current_status(&self) -> Result<EndpointStatus, DaemonError> {
        let (url, epoch, seq) = {
            let guard = self.state.lock().expect("endpoint lock poisoned");
            (
                guard.url.clone(),
                guard.epoch.max(guard.max_seen_epoch),
                guard.committed_seq,
            )
        };
        classify_endpoint_with_epoch(&url, epoch, seq)
    }

    /// 原子校验并切换端点：先校验并推进单调水位 `max_seen_epoch`，再校验 URL，
    /// 确保更高代次的非法 URL 请求也能阻断更早乱序提交，杜绝前后端端点分裂。
    pub fn configure_endpoint(
        &self,
        raw_url: &str,
        expected_epoch: Option<u64>,
    ) -> Result<(EndpointStatus, bool), DaemonError> {
        let mut guard = self.state.lock().expect("endpoint lock poisoned");
        let floor = guard.epoch.max(guard.max_seen_epoch);
        if let Some(ev) = expected_epoch {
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

        let classified = classify_endpoint(raw_url)?;

        let applied_epoch = match expected_epoch {
            Some(ev) => {
                guard.epoch = ev;
                guard.max_seen_epoch = guard.max_seen_epoch.max(ev);
                ev
            }
            None => {
                let next = floor.saturating_add(1);
                guard.epoch = next;
                guard.max_seen_epoch = next;
                next
            }
        };

        let changed = guard.url != classified.endpoint_url;
        guard.url = classified.endpoint_url.clone();
        guard.committed_seq = guard.committed_seq.saturating_add(1);

        let status = EndpointStatus {
            endpoint_url: classified.endpoint_url,
            endpoint_epoch: applied_epoch,
            committed_seq: guard.committed_seq,
            mode: classified.mode,
            is_https: classified.is_https,
            is_loopback: classified.is_loopback,
        };
        Ok((status, changed))
    }

    /// 探活指定或当前 nerv-swarm 端点：依次请求 `GET /healthz` 与 `GET /v1/status`（可选 Bearer Token）。
    pub async fn probe(
        &self,
        endpoint_override: Option<&str>,
        auth_token: Option<&str>,
    ) -> DaemonProbeResult {
        let base = match endpoint_override.map(str::trim).filter(|s| !s.is_empty()) {
            Some(raw) => match normalize_endpoint_url(raw) {
                Ok(n) => n,
                Err(e) => {
                    return DaemonProbeResult {
                        reachable: false,
                        endpoint_url: raw.to_string(),
                        version: String::new(),
                        node_id: String::new(),
                        active_swarms: 0,
                        total_swarms: 0,
                        latency_ms: 0,
                        error: Some(e.to_string()),
                    };
                }
            },
            None => self.current_endpoint(),
        };

        let client = self.client_for(&base);
        let token = auth_token.map(str::trim).filter(|s| !s.is_empty());
        let start = Instant::now();

        // 1. GET /healthz（免鉴权连通性探活）
        let healthz_url = format!("{base}/healthz");
        let healthz_resp = match client.get(&healthz_url).send().await {
            Ok(r) => r,
            Err(e) => {
                return DaemonProbeResult {
                    reachable: false,
                    endpoint_url: base,
                    version: String::new(),
                    node_id: String::new(),
                    active_swarms: 0,
                    total_swarms: 0,
                    latency_ms: start.elapsed().as_millis() as u64,
                    error: Some(e.to_string()),
                };
            }
        };

        if !healthz_resp.status().is_success() {
            let status = healthz_resp.status().as_u16();
            let body = healthz_resp.text().await.unwrap_or_default();
            return DaemonProbeResult {
                reachable: false,
                endpoint_url: base,
                version: String::new(),
                node_id: String::new(),
                active_swarms: 0,
                total_swarms: 0,
                latency_ms: start.elapsed().as_millis() as u64,
                error: Some(format!("GET /healthz HTTP {status}: {}", body.trim())),
            };
        }

        let healthz = healthz_resp
            .json::<HealthzPayload>()
            .await
            .unwrap_or(HealthzPayload {
                node_id: String::new(),
                version: String::new(),
            });

        // 2. GET /v1/status（可选 Bearer Token，获取节点与蜂群摘要）
        let status_url = format!("{base}/v1/status");
        let mut status_req = client.get(&status_url);
        if let Some(tok) = token {
            status_req = status_req.bearer_auth(tok);
        }

        let status_resp = match status_req.send().await {
            Ok(r) => r,
            Err(e) => {
                return DaemonProbeResult {
                    reachable: false,
                    endpoint_url: base,
                    version: healthz.version,
                    node_id: healthz.node_id,
                    active_swarms: 0,
                    total_swarms: 0,
                    latency_ms: start.elapsed().as_millis() as u64,
                    error: Some(format!("GET /v1/status 失败：{e}")),
                };
            }
        };

        let latency_ms = start.elapsed().as_millis() as u64;
        let status_code = status_resp.status();
        if !status_code.is_success() {
            let code = status_code.as_u16();
            let body = status_resp.text().await.unwrap_or_default();
            // /healthz 已通但 /v1/status 返回 401/403：服务端可达但需要 Bearer Token
            if code == 401 || code == 403 {
                return DaemonProbeResult {
                    reachable: true,
                    endpoint_url: base,
                    version: healthz.version,
                    node_id: healthz.node_id,
                    active_swarms: 0,
                    total_swarms: 0,
                    latency_ms,
                    error: Some(format!("HTTP {code}：服务端需要 Bearer Token 鉴权")),
                };
            }
            return DaemonProbeResult {
                reachable: false,
                endpoint_url: base,
                version: healthz.version,
                node_id: healthz.node_id,
                active_swarms: 0,
                total_swarms: 0,
                latency_ms,
                error: Some(format!("GET /v1/status HTTP {code}: {}", body.trim())),
            };
        }

        let payload = match status_resp.json::<StatusPayload>().await {
            Ok(p) => p,
            Err(e) => {
                return DaemonProbeResult {
                    reachable: false,
                    endpoint_url: base,
                    version: healthz.version,
                    node_id: healthz.node_id,
                    active_swarms: 0,
                    total_swarms: 0,
                    latency_ms,
                    error: Some(format!("解析 /v1/status JSON 失败：{e}")),
                };
            }
        };

        let version = if !payload.version.is_empty() {
            payload.version
        } else {
            healthz.version
        };
        let node_id = if !payload.node_id.is_empty() {
            payload.node_id
        } else {
            healthz.node_id
        };

        DaemonProbeResult {
            reachable: true,
            endpoint_url: base,
            version,
            node_id,
            active_swarms: payload.active_swarms,
            total_swarms: payload.total_swarms,
            latency_ms,
            error: None,
        }
    }

    /// 调用 `POST /v1/swarms/{id}/stop` 停止指定蜂群。
    pub async fn stop_swarm(
        &self,
        swarm_id: &str,
        auth_token: Option<&str>,
    ) -> Result<StopSwarmResult, DaemonError> {
        let trimmed_id = swarm_id.trim();
        if trimmed_id.is_empty() {
            return Err(DaemonError::InvalidSwarmId);
        }

        let base = self.current_endpoint();
        let mut url =
            Url::parse(&base).map_err(|e| DaemonError::InvalidEndpoint(e.to_string()))?;
        {
            let mut segs = url
                .path_segments_mut()
                .map_err(|_| DaemonError::InvalidEndpoint("端点 URL 无法拼接路径段".into()))?;
            segs.pop_if_empty()
                .push("v1")
                .push("swarms")
                .push(trimmed_id)
                .push("stop");
        }

        let client = self.client_for(&base);
        let mut req = client.post(url);
        if let Some(tok) = auth_token.map(str::trim).filter(|s| !s.is_empty()) {
            req = req.bearer_auth(tok);
        }

        let resp = req
            .send()
            .await
            .map_err(|e| DaemonError::TransportFailed(e.to_string()))?;
        let status_code = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| DaemonError::TransportFailed(e.to_string()))?;
        if !status_code.is_success() {
            return Err(DaemonError::HttpError {
                status: status_code.as_u16(),
                body: text,
            });
        }

        let envelope: StopSwarmEnvelope = serde_json::from_str(&text)
            .map_err(|e| DaemonError::TransportFailed(format!("解析停止蜂群响应失败：{e}")))?;
        let swarm = envelope.swarm;
        let id = swarm
            .as_ref()
            .map(|s| s.id.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| trimmed_id.to_string());
        let status = swarm
            .as_ref()
            .map(|s| s.status.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "stopped".to_string());
        let title = swarm
            .as_ref()
            .map(|s| s.title.trim().to_string())
            .filter(|s| !s.is_empty());

        Ok(StopSwarmResult {
            endpoint_url: base,
            swarm_id: id,
            status,
            title,
        })
    }
}

fn focus_main_window(app: &AppHandle) {
    if let Some(win) = app.get_webview_window("main") {
        let _ = win.show();
        let _ = win.unminimize();
        let _ = win.set_focus();
    }
}

/// 初始化简洁的 macOS 状态栏托盘菜单（打开主控制台 / 刷新连接 / 停止当前蜂群 / 退出）。
pub fn setup_tray(app: &mut App) -> tauri::Result<()> {
    let open_console = MenuItem::with_id(app, "open_console", "打开主控制台", true, None::<&str>)?;
    let refresh = MenuItem::with_id(app, "refresh", "刷新连接", true, None::<&str>)?;
    let stop_swarm = MenuItem::with_id(app, "stop_swarm", "停止当前蜂群", true, None::<&str>)?;
    let sep = PredefinedMenuItem::separator(app)?;
    let quit = MenuItem::with_id(app, "quit", "退出 Nerv Desktop", true, None::<&str>)?;

    let menu = Menu::with_items(app, &[&open_console, &refresh, &stop_swarm, &sep, &quit])?;

    let mut builder = TrayIconBuilder::with_id("nerv-tray")
        .menu(&menu)
        .tooltip("Nerv Desktop — nerv-swarm 控制台")
        .on_menu_event(|app, event| match event.id().as_ref() {
            "open_console" => focus_main_window(app),
            "refresh" => {
                let _ = app.emit("nerv://tray-action", "refresh");
            }
            "stop_swarm" => {
                focus_main_window(app);
                let _ = app.emit("nerv://tray-action", "stop-swarm");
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
    fn normalize_and_classify_endpoints() {
        let local = classify_endpoint("http://127.0.0.1:7620/").unwrap();
        assert_eq!(local.endpoint_url, "http://127.0.0.1:7620");
        assert_eq!(local.mode, "local");
        assert!(local.is_loopback);
        assert!(!local.is_https);

        let ts = classify_endpoint("https://hub.example.ts.net").unwrap();
        assert_eq!(ts.mode, "tailscale");
        assert!(ts.is_https);
        assert!(!ts.is_loopback);

        assert!(classify_endpoint("ftp://127.0.0.1:21").is_err());
        assert!(classify_endpoint("http://127.0.0.1:7620?a=1").is_err());
        assert!(classify_endpoint("   ").is_err());
    }

    #[test]
    fn discover_reads_serve_addr_and_falls_back_to_default() {
        let fallback = discover_endpoint_in_dir(None);
        assert_eq!(fallback.endpoint_url, DEFAULT_LOCAL_ENDPOINT);
        assert_eq!(fallback.source, "default");

        let dir = std::env::temp_dir().join(format!("nerv-desktop-test-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let addr_file = dir.join(SERVE_ADDR_FILENAME);
        std::fs::write(&addr_file, "127.0.0.1:17620\n").unwrap();

        let found = discover_endpoint_in_dir(Some(&dir));
        assert_eq!(found.endpoint_url, "http://127.0.0.1:17620");
        assert_eq!(found.source, "serve-addr");
        assert!(found.addr_file.is_some());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn epoch_floor_prevents_split_brain_even_after_invalid_higher_epoch() {
        let connector = DaemonConnector::new(DEFAULT_LOCAL_ENDPOINT);
        let (st, changed) = connector
            .configure_endpoint("http://100.64.0.10:7620", Some(2))
            .unwrap();
        assert!(changed);
        assert_eq!(st.endpoint_url, "http://100.64.0.10:7620");
        assert_eq!(st.endpoint_epoch, 2);
        assert_eq!(st.committed_seq, 1);

        // 更高代次非法 URL 仍需推进 max_seen_epoch=3，阻断迟到的 epoch 2 切换
        let bad = connector.configure_endpoint("ftp://bad.local", Some(3));
        assert!(matches!(bad, Err(DaemonError::InvalidEndpoint(_))));

        let stale = connector.configure_endpoint("http://127.0.0.1:7621", Some(2));
        assert!(matches!(
            stale,
            Err(DaemonError::StaleEndpointEpoch {
                provided: 2,
                current: 3
            })
        ));
        assert_eq!(connector.current_endpoint(), "http://100.64.0.10:7620");
    }
}
