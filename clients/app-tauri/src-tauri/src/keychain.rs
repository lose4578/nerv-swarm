// macOS Keychain + Ed25519 DEVICE_BOUND 硬件/系统钥匙串签字模块。
// 严格遵循 SPEC.md §2.2 规范编码：
// - action_digest = SHA-256("nerv.action.v1\0" || str(action_type) || bytes(params) || u64(resource_rev) || u64(policy_rev) || bytes(nonce) || i64(expires_at_unix_ns))
// - 签字载荷 = action_digest (32B) || nonce，产出 PRESENCE_TIER_DEVICE_BOUND 凭证。
// - 设备索引持久化在 Keychain 中，重启后完整恢复；
// - 严格区分 DeviceNotFound 与 Keychain 暂时读取失败（绝不误判为不存在而覆盖原密钥）；
// - 种子已存在但索引缺失时，同名重试自动自愈补写 __nerv_device_index__ 并复用原密钥；轮换必须显式调用 rotate_device_key。

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};
use rand::rngs::OsRng;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

const DOMAIN_ACTION_V1: &[u8] = b"nerv.action.v1\x00";
pub const KEYCHAIN_SERVICE_NAME: &str = "dev.nerv.desktop.device-key";
/// 持久化在 Keychain 内的非密钥设备索引账号名（禁止作为普通 device_id）。
const KEYCHAIN_INDEX_ACCOUNT: &str = "__nerv_device_index__";

#[derive(Debug, Error)]
pub enum KeychainError {
    #[error("device_id 不能为空")]
    EmptyDeviceId,
    #[error("device_id 使用了保留内部标识：{0}")]
    ReservedDeviceId(String),
    #[error("action_type 与 nonce 均不能为空")]
    InvalidDigestInput,
    #[error("DEVICE_BOUND 签字载荷非法：action_digest 必须为 32 字节且 nonce 非空")]
    InvalidSignPayload,
    #[error("未登记的 DEVICE_BOUND 设备密钥：{0}")]
    DeviceNotFound(String),
    #[error("设备私钥种子格式非法：{0}")]
    InvalidKeySeed(String),
    #[error("macOS Keychain 调用失败：{0}")]
    KeychainCommandFailed(String),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct EnrolledDeviceInfo {
    pub device_id: String,
    pub public_key_hex: String,
    pub public_key_base64: String,
    pub backend: String,
    pub newly_created: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DeviceBoundProof {
    pub tier: String,
    pub tier_code: u32,
    pub challenge_nonce: String,
    pub action_digest: String,
    pub device_id: String,
    pub device_signature: String,
    pub device_signature_hex: String,
    pub signed_at_seconds: i64,
    pub signed_at_nanos: u32,
}

fn validate_device_id(device_id: &str) -> Result<&str, KeychainError> {
    let trimmed = device_id.trim();
    if trimmed.is_empty() {
        return Err(KeychainError::EmptyDeviceId);
    }
    if trimmed == KEYCHAIN_INDEX_ACCOUNT {
        return Err(KeychainError::ReservedDeviceId(trimmed.to_string()));
    }
    Ok(trimmed)
}

/// 按 SPEC.md §2.2 计算主权确认卡签字绑定的规范 action_digest，与 Go pkg/spi/digest.go 与 TS sdk/ts/src/digest.ts 逐字节一致。
pub fn compute_action_digest(
    action_type: &str,
    canonical_typed_params: &[u8],
    resource_rev: u64,
    policy_rev: u64,
    nonce: &[u8],
    expires_at_unix_ns: i64,
) -> Result<[u8; 32], KeychainError> {
    if action_type.is_empty() || nonce.is_empty() {
        return Err(KeychainError::InvalidDigestInput);
    }
    let mut hasher = Sha256::new();
    hasher.update(DOMAIN_ACTION_V1);
    write_str(&mut hasher, action_type);
    write_bytes(&mut hasher, canonical_typed_params);
    hasher.update(resource_rev.to_be_bytes());
    hasher.update(policy_rev.to_be_bytes());
    write_bytes(&mut hasher, nonce);
    hasher.update(expires_at_unix_ns.to_be_bytes());
    let digest = hasher.finalize();
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    Ok(out)
}

fn write_bytes(hasher: &mut Sha256, b: &[u8]) {
    let len = u32::try_from(b.len()).expect("canonical bytes length exceeds u32");
    hasher.update(len.to_be_bytes());
    hasher.update(b);
}

fn write_str(hasher: &mut Sha256, s: &str) {
    write_bytes(hasher, s.as_bytes());
}

/// 构造 DEVICE_BOUND 待签字节载荷：action_digest (32B) || nonce。
pub fn build_device_sign_payload(
    action_digest: &[u8],
    nonce: &[u8],
) -> Result<Vec<u8>, KeychainError> {
    if action_digest.len() != 32 || nonce.is_empty() {
        return Err(KeychainError::InvalidSignPayload);
    }
    let mut out = Vec::with_capacity(action_digest.len() + nonce.len());
    out.extend_from_slice(action_digest);
    out.extend_from_slice(nonce);
    Ok(out)
}

/// 设备私钥种子存储抽象（支持 macOS Keychain 持久化与隔离内存后端）。
pub trait KeyStore: Send + Sync {
    fn backend_name(&self) -> &'static str;
    fn save_seed(&self, device_id: &str, seed: &[u8; 32]) -> Result<(), KeychainError>;
    fn load_seed(&self, device_id: &str) -> Result<[u8; 32], KeychainError>;
    fn delete_seed(&self, device_id: &str) -> Result<(), KeychainError>;
    /// 确保已存在的 device_id 写入持久化索引（自愈上次种子已写但索引写入失败的场景）。
    fn ensure_indexed(&self, device_id: &str) -> Result<(), KeychainError>;
    /// 列出已登记设备 ID；读取后端失败时必须返回错误，严禁静默吞错或误剪索引。
    fn list_ids(&self) -> Result<Vec<String>, KeychainError>;
}

/// 内存密钥存储（供跨平台单元测试与无钥匙串环境使用，零污染宿主 Keychain）。
#[derive(Default)]
pub struct MemoryKeyStore {
    seeds: Mutex<BTreeMap<String, [u8; 32]>>,
}

impl MemoryKeyStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl KeyStore for MemoryKeyStore {
    fn backend_name(&self) -> &'static str {
        "memory-isolated"
    }

    fn save_seed(&self, device_id: &str, seed: &[u8; 32]) -> Result<(), KeychainError> {
        self.seeds
            .lock()
            .expect("memory keystore lock poisoned")
            .insert(device_id.to_string(), *seed);
        Ok(())
    }

    fn load_seed(&self, device_id: &str) -> Result<[u8; 32], KeychainError> {
        self.seeds
            .lock()
            .expect("memory keystore lock poisoned")
            .get(device_id)
            .copied()
            .ok_or_else(|| KeychainError::DeviceNotFound(device_id.to_string()))
    }

    fn delete_seed(&self, device_id: &str) -> Result<(), KeychainError> {
        self.seeds
            .lock()
            .expect("memory keystore lock poisoned")
            .remove(device_id);
        Ok(())
    }

    fn ensure_indexed(&self, _device_id: &str) -> Result<(), KeychainError> {
        Ok(())
    }

    fn list_ids(&self) -> Result<Vec<String>, KeychainError> {
        Ok(self
            .seeds
            .lock()
            .expect("memory keystore lock poisoned")
            .keys()
            .cloned()
            .collect())
    }
}

/// macOS 原生 Keychain 存储（通过 /usr/bin/security 读写 generic password）。
/// 设备索引持久化保存在同一 Keychain 的 __nerv_device_index__ 条目中，进程重启后可直接恢复并逐项核验条目存在性。
/// 严格区分 exit code 44（NotFound）与其他 Keychain 锁定/I/O 故障，绝不误剪索引或误覆写私钥。
pub struct MacOsKeychainStore {
    service: String,
    keychain_path: Option<PathBuf>,
    index_lock: Mutex<()>,
}

impl MacOsKeychainStore {
    pub fn login_default() -> Self {
        Self {
            service: KEYCHAIN_SERVICE_NAME.to_string(),
            keychain_path: None,
            index_lock: Mutex::new(()),
        }
    }

    pub fn with_isolated_keychain(service: impl Into<String>, keychain_path: PathBuf) -> Self {
        Self {
            service: service.into(),
            keychain_path: Some(keychain_path),
            index_lock: Mutex::new(()),
        }
    }

    /// 创建并解锁独立临时 macOS Keychain 文件（仅供隔离真机测试使用）。
    #[cfg(target_os = "macos")]
    pub fn create_isolated_keychain(path: &Path, password: &str) -> Result<(), KeychainError> {
        let create = Command::new("/usr/bin/security")
            .args(["create-keychain", "-p", password])
            .arg(path)
            .output()
            .map_err(|e| KeychainError::KeychainCommandFailed(e.to_string()))?;
        if !create.status.success() {
            return Err(KeychainError::KeychainCommandFailed(
                String::from_utf8_lossy(&create.stderr).trim().to_string(),
            ));
        }

        let unlock = Command::new("/usr/bin/security")
            .args(["unlock-keychain", "-p", password])
            .arg(path)
            .output()
            .map_err(|e| KeychainError::KeychainCommandFailed(e.to_string()))?;
        if !unlock.status.success() {
            return Err(KeychainError::KeychainCommandFailed(
                String::from_utf8_lossy(&unlock.stderr).trim().to_string(),
            ));
        }
        Ok(())
    }

    #[cfg(target_os = "macos")]
    pub fn delete_isolated_keychain(path: &Path) -> Result<(), KeychainError> {
        let output = Command::new("/usr/bin/security")
            .arg("delete-keychain")
            .arg(path)
            .output()
            .map_err(|e| KeychainError::KeychainCommandFailed(e.to_string()))?;
        if !output.status.success() {
            let _ = std::fs::remove_file(path);
        }
        Ok(())
    }

    fn write_generic_password(&self, account: &str, secret: &str) -> Result<(), KeychainError> {
        let mut cmd = Command::new("/usr/bin/security");
        cmd.args([
            "add-generic-password",
            "-U",
            "-s",
            &self.service,
            "-a",
            account,
            "-w",
            secret,
        ]);
        if let Some(path) = &self.keychain_path {
            cmd.arg(path);
        }
        let output = cmd
            .output()
            .map_err(|e| KeychainError::KeychainCommandFailed(e.to_string()))?;
        if !output.status.success() {
            return Err(KeychainError::KeychainCommandFailed(
                String::from_utf8_lossy(&output.stderr).trim().to_string(),
            ));
        }
        Ok(())
    }

    fn read_generic_password(&self, account: &str) -> Result<Option<String>, KeychainError> {
        let mut cmd = Command::new("/usr/bin/security");
        cmd.args([
            "find-generic-password",
            "-s",
            &self.service,
            "-a",
            account,
            "-w",
        ]);
        if let Some(path) = &self.keychain_path {
            cmd.arg(path);
        }
        let output = cmd
            .output()
            .map_err(|e| KeychainError::KeychainCommandFailed(e.to_string()))?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            // 仅 macOS security errSecItemNotFound (44) 明确视作条目不存在；其余（如钥匙串锁定 36 / 拒绝授权）一律返回错误
            if output.status.code() == Some(44)
                || stderr.contains("The specified item could not be found in the keychain")
            {
                return Ok(None);
            }
            return Err(KeychainError::KeychainCommandFailed(
                stderr.trim().to_string(),
            ));
        }
        Ok(Some(
            String::from_utf8_lossy(&output.stdout).trim().to_string(),
        ))
    }

    fn delete_generic_password(&self, account: &str) -> Result<(), KeychainError> {
        let mut cmd = Command::new("/usr/bin/security");
        cmd.args(["delete-generic-password", "-s", &self.service, "-a", account]);
        if let Some(path) = &self.keychain_path {
            cmd.arg(path);
        }
        let output = cmd
            .output()
            .map_err(|e| KeychainError::KeychainCommandFailed(e.to_string()))?;
        if !output.status.success() && output.status.code() != Some(44) {
            return Err(KeychainError::KeychainCommandFailed(
                String::from_utf8_lossy(&output.stderr).trim().to_string(),
            ));
        }
        Ok(())
    }

    fn read_persisted_index_locked(&self) -> Result<BTreeSet<String>, KeychainError> {
        let Some(raw) = self.read_generic_password(KEYCHAIN_INDEX_ACCOUNT)? else {
            return Ok(BTreeSet::new());
        };
        let list: Vec<String> = serde_json::from_str(&raw).map_err(|e| {
            KeychainError::KeychainCommandFailed(format!("解析设备索引 JSON 失败：{e}"))
        })?;
        Ok(list.into_iter().collect())
    }

    fn write_persisted_index_locked(
        &self,
        ids: &BTreeSet<String>,
    ) -> Result<(), KeychainError> {
        let list: Vec<&String> = ids.iter().collect();
        let encoded = serde_json::to_string(&list)
            .map_err(|e| KeychainError::KeychainCommandFailed(e.to_string()))?;
        self.write_generic_password(KEYCHAIN_INDEX_ACCOUNT, &encoded)
    }
}

impl KeyStore for MacOsKeychainStore {
    fn backend_name(&self) -> &'static str {
        if self.keychain_path.is_some() {
            "macos-keychain-isolated"
        } else {
            "macos-keychain"
        }
    }

    fn save_seed(&self, device_id: &str, seed: &[u8; 32]) -> Result<(), KeychainError> {
        let _guard = self.index_lock.lock().expect("index_lock poisoned");
        let seed_hex = hex::encode(seed);
        self.write_generic_password(device_id, &seed_hex)?;
        let mut ids = self.read_persisted_index_locked()?;
        ids.insert(device_id.to_string());
        self.write_persisted_index_locked(&ids)?;
        Ok(())
    }

    fn load_seed(&self, device_id: &str) -> Result<[u8; 32], KeychainError> {
        let raw_hex = self
            .read_generic_password(device_id)?
            .ok_or_else(|| KeychainError::DeviceNotFound(device_id.to_string()))?;
        let bytes = hex::decode(&raw_hex)
            .map_err(|e| KeychainError::InvalidKeySeed(e.to_string()))?;
        let seed: [u8; 32] = bytes
            .try_into()
            .map_err(|_| KeychainError::InvalidKeySeed("私钥种子长度必须为 32 字节".into()))?;
        Ok(seed)
    }

    fn delete_seed(&self, device_id: &str) -> Result<(), KeychainError> {
        let _guard = self.index_lock.lock().expect("index_lock poisoned");
        self.delete_generic_password(device_id)?;
        let mut ids = self.read_persisted_index_locked()?;
        if ids.remove(device_id) {
            self.write_persisted_index_locked(&ids)?;
        }
        Ok(())
    }

    fn ensure_indexed(&self, device_id: &str) -> Result<(), KeychainError> {
        let _guard = self.index_lock.lock().expect("index_lock poisoned");
        let mut ids = self.read_persisted_index_locked()?;
        if ids.insert(device_id.to_string()) {
            self.write_persisted_index_locked(&ids)?;
        }
        Ok(())
    }

    fn list_ids(&self) -> Result<Vec<String>, KeychainError> {
        let _guard = self.index_lock.lock().expect("index_lock poisoned");
        let indexed = self.read_persisted_index_locked()?;
        let mut valid = BTreeSet::new();
        let mut pruned_missing = false;
        for id in &indexed {
            match self.load_seed(id) {
                Ok(_) => {
                    valid.insert(id.clone());
                }
                // 仅明确 DeviceNotFound 时才清理失效索引；遇到锁定/暂时读取失败立即报错且绝不误剪索引！
                Err(KeychainError::DeviceNotFound(_)) => {
                    pruned_missing = true;
                }
                Err(err) => {
                    return Err(err);
                }
            }
        }
        if pruned_missing {
            self.write_persisted_index_locked(&valid)?;
        }
        Ok(valid.into_iter().collect())
    }
}

/// DEVICE_BOUND 设备密钥管理器（Ed25519 签字/验签 + 可插拔 Keychain 持久化存储）。
pub struct DeviceKeyManager {
    store: Box<dyn KeyStore>,
}

impl DeviceKeyManager {
    pub fn new(store: Box<dyn KeyStore>) -> Self {
        Self { store }
    }

    pub fn default_platform() -> Self {
        #[cfg(target_os = "macos")]
        {
            if std::env::var("NERV_DESKTOP_KEYCHAIN_MODE").as_deref() == Ok("memory") {
                return Self::new(Box::new(MemoryKeyStore::new()));
            }
            return Self::new(Box::new(MacOsKeychainStore::login_default()));
        }
        #[cfg(not(target_os = "macos"))]
        {
            Self::new(Box::new(MemoryKeyStore::new()))
        }
    }

    pub fn backend_name(&self) -> &'static str {
        self.store.backend_name()
    }

    /// 幂等登记设备密钥：
    /// - 若同 device_id 种子已存在：复用既有公钥/私钥，并自愈补写索引（防止上次写索引失败导致列表缺失）；
    /// - 仅在明确确认 DeviceNotFound 时才生成新密钥；
    /// - 遇 Keychain 暂时不可读/锁定错误直接 fail-closed 返回 Err，严禁覆盖原密钥。
    pub fn enroll_new_device(&self, device_id: &str) -> Result<EnrolledDeviceInfo, KeychainError> {
        let id = validate_device_id(device_id)?;
        match self.get_device_info(id) {
            Ok(mut existing) => {
                self.store.ensure_indexed(id)?;
                existing.newly_created = false;
                Ok(existing)
            }
            Err(KeychainError::DeviceNotFound(_)) => {
                let signing_key = SigningKey::generate(&mut OsRng);
                self.import_device_seed(id, signing_key.to_bytes())
            }
            Err(err) => Err(err),
        }
    }

    /// 显式轮换指定设备的 Ed25519 私钥（需用户显式触发并同步新公钥至 Hub）。
    pub fn rotate_device_key(&self, device_id: &str) -> Result<EnrolledDeviceInfo, KeychainError> {
        let id = validate_device_id(device_id)?;
        let signing_key = SigningKey::generate(&mut OsRng);
        self.import_device_seed(id, signing_key.to_bytes())
    }

    pub fn import_device_seed(
        &self,
        device_id: &str,
        seed: [u8; 32],
    ) -> Result<EnrolledDeviceInfo, KeychainError> {
        let id = validate_device_id(device_id)?;
        self.store.save_seed(id, &seed)?;
        let signing_key = SigningKey::from_bytes(&seed);
        let pub_bytes = signing_key.verifying_key().to_bytes();
        Ok(EnrolledDeviceInfo {
            device_id: id.to_string(),
            public_key_hex: hex::encode(pub_bytes),
            public_key_base64: BASE64.encode(pub_bytes),
            backend: self.store.backend_name().to_string(),
            newly_created: true,
        })
    }

    pub fn get_device_info(&self, device_id: &str) -> Result<EnrolledDeviceInfo, KeychainError> {
        let id = validate_device_id(device_id)?;
        let seed = self.store.load_seed(id)?;
        let signing_key = SigningKey::from_bytes(&seed);
        let pub_bytes = signing_key.verifying_key().to_bytes();
        Ok(EnrolledDeviceInfo {
            device_id: id.to_string(),
            public_key_hex: hex::encode(pub_bytes),
            public_key_base64: BASE64.encode(pub_bytes),
            backend: self.store.backend_name().to_string(),
            newly_created: false,
        })
    }

    pub fn list_devices(&self) -> Result<Vec<EnrolledDeviceInfo>, KeychainError> {
        let ids = self.store.list_ids()?;
        let mut out = Vec::with_capacity(ids.len());
        for id in ids {
            out.push(self.get_device_info(&id)?);
        }
        Ok(out)
    }

    pub fn has_enrolled_device(&self) -> Result<bool, KeychainError> {
        Ok(!self.store.list_ids()?.is_empty())
    }

    pub fn delete_device(&self, device_id: &str) -> Result<(), KeychainError> {
        let id = validate_device_id(device_id)?;
        self.store.delete_seed(id)
    }

    /// 对规范载荷 action_digest (32B) || nonce 执行 Ed25519 签字并产出 PRESENCE_TIER_DEVICE_BOUND 凭证。
    pub fn sign_device_bound(
        &self,
        device_id: &str,
        action_digest: &[u8],
        nonce: &[u8],
    ) -> Result<DeviceBoundProof, KeychainError> {
        let id = validate_device_id(device_id)?;
        let seed = self.store.load_seed(id)?;
        let payload = build_device_sign_payload(action_digest, nonce)?;
        let signing_key = SigningKey::from_bytes(&seed);
        let sig = signing_key.sign(&payload);
        let sig_bytes = sig.to_bytes();

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock before unix epoch");

        Ok(DeviceBoundProof {
            tier: "PRESENCE_TIER_DEVICE_BOUND".to_string(),
            tier_code: 2,
            challenge_nonce: BASE64.encode(nonce),
            action_digest: BASE64.encode(action_digest),
            device_id: id.to_string(),
            device_signature: BASE64.encode(sig_bytes),
            device_signature_hex: hex::encode(sig_bytes),
            signed_at_seconds: now.as_secs() as i64,
            signed_at_nanos: now.subsec_nanos(),
        })
    }

    /// 使用公钥验证 DEVICE_BOUND Ed25519 签字。
    pub fn verify_device_bound(
        public_key: &[u8; 32],
        action_digest: &[u8],
        nonce: &[u8],
        signature: &[u8],
    ) -> Result<bool, KeychainError> {
        let payload = build_device_sign_payload(action_digest, nonce)?;
        let verifying_key = VerifyingKey::from_bytes(public_key)
            .map_err(|e| KeychainError::InvalidKeySeed(e.to_string()))?;
        let sig = Signature::from_slice(signature)
            .map_err(|e| KeychainError::InvalidKeySeed(e.to_string()))?;
        Ok(verifying_key.verify(&payload, &sig).is_ok())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    // 与 Go pkg/spi/digest.go 与 TS sdk/ts/test/sdk.test.ts 逐字节一致的黄金向量
    const GO_TS_GOLDEN_ACTION_DIGEST: &str =
        "7da13061f18a2a1561743e857628e3b8f133f9beb22c6de91be0b9869e84ec74";

    /// 故障注入 KeyStore：用于复现 S1-P1-06（写种子成功但写索引失败、以及 Keychain 暂时锁定不可读）。
    struct FaultyKeyStore {
        seeds: Mutex<BTreeMap<String, [u8; 32]>>,
        index: Mutex<BTreeSet<String>>,
        fail_index_write: Arc<AtomicBool>,
        fail_read_locked: Arc<AtomicBool>,
    }

    impl FaultyKeyStore {
        fn new() -> (Self, Arc<AtomicBool>, Arc<AtomicBool>) {
            let fail_index = Arc::new(AtomicBool::new(false));
            let fail_read = Arc::new(AtomicBool::new(false));
            (
                Self {
                    seeds: Mutex::new(BTreeMap::new()),
                    index: Mutex::new(BTreeSet::new()),
                    fail_index_write: fail_index.clone(),
                    fail_read_locked: fail_read.clone(),
                },
                fail_index,
                fail_read,
            )
        }
    }

    impl KeyStore for FaultyKeyStore {
        fn backend_name(&self) -> &'static str {
            "faulty-test-store"
        }

        fn save_seed(&self, device_id: &str, seed: &[u8; 32]) -> Result<(), KeychainError> {
            self.seeds.lock().unwrap().insert(device_id.to_string(), *seed);
            if self.fail_index_write.load(Ordering::SeqCst) {
                return Err(KeychainError::KeychainCommandFailed(
                    "simulated index write failure".into(),
                ));
            }
            self.index.lock().unwrap().insert(device_id.to_string());
            Ok(())
        }

        fn load_seed(&self, device_id: &str) -> Result<[u8; 32], KeychainError> {
            if self.fail_read_locked.load(Ordering::SeqCst) {
                return Err(KeychainError::KeychainCommandFailed(
                    "user interaction is not allowed (keychain locked)".into(),
                ));
            }
            self.seeds
                .lock()
                .unwrap()
                .get(device_id)
                .copied()
                .ok_or_else(|| KeychainError::DeviceNotFound(device_id.to_string()))
        }

        fn delete_seed(&self, device_id: &str) -> Result<(), KeychainError> {
            self.seeds.lock().unwrap().remove(device_id);
            self.index.lock().unwrap().remove(device_id);
            Ok(())
        }

        fn ensure_indexed(&self, device_id: &str) -> Result<(), KeychainError> {
            if self.fail_index_write.load(Ordering::SeqCst) {
                return Err(KeychainError::KeychainCommandFailed(
                    "simulated index heal failure".into(),
                ));
            }
            self.index.lock().unwrap().insert(device_id.to_string());
            Ok(())
        }

        fn list_ids(&self) -> Result<Vec<String>, KeychainError> {
            if self.fail_read_locked.load(Ordering::SeqCst) {
                return Err(KeychainError::KeychainCommandFailed(
                    "keychain locked".into(),
                ));
            }
            Ok(self.index.lock().unwrap().iter().cloned().collect())
        }
    }

    #[test]
    fn action_digest_matches_go_and_ts_golden_vector() {
        let digest = compute_action_digest(
            "approve_node",
            b"node=gpu1",
            1,
            2,
            b"nonce-1",
            1_700_000_000,
        )
        .expect("compute_action_digest should succeed");
        assert_eq!(hex::encode(digest), GO_TS_GOLDEN_ACTION_DIGEST);
    }

    #[test]
    fn deterministic_ed25519_device_bound_sign_and_verify() {
        let mgr = DeviceKeyManager::new(Box::new(MemoryKeyStore::new()));
        let seed = [0x42u8; 32];
        let info = mgr
            .import_device_seed("tr-mac-golden", seed)
            .expect("import seed");
        assert_eq!(info.public_key_hex.len(), 64);

        let digest = compute_action_digest(
            "approve_node",
            b"node=gpu1",
            1,
            2,
            b"nonce-1",
            1_700_000_000,
        )
        .unwrap();
        let proof = mgr
            .sign_device_bound("tr-mac-golden", &digest, b"nonce-1")
            .expect("sign_device_bound");

        assert_eq!(proof.tier, "PRESENCE_TIER_DEVICE_BOUND");
        assert_eq!(proof.tier_code, 2);
        assert_eq!(proof.device_id, "tr-mac-golden");

        let pub_bytes: [u8; 32] = hex::decode(&info.public_key_hex)
            .unwrap()
            .try_into()
            .unwrap();
        let sig_bytes = hex::decode(&proof.device_signature_hex).unwrap();
        assert_eq!(sig_bytes.len(), 64);
        assert!(
            DeviceKeyManager::verify_device_bound(&pub_bytes, &digest, b"nonce-1", &sig_bytes)
                .unwrap()
        );
        assert!(
            !DeviceKeyManager::verify_device_bound(&pub_bytes, &digest, b"nonce-2", &sig_bytes)
                .unwrap()
        );
    }

    #[test]
    fn idempotent_enroll_preserves_key_and_explicit_rotate_replaces_it() {
        let mgr = DeviceKeyManager::new(Box::new(MemoryKeyStore::new()));
        let first = mgr.enroll_new_device("mac-idempotent").unwrap();
        assert!(first.newly_created);

        let second = mgr.enroll_new_device("mac-idempotent").unwrap();
        assert!(!second.newly_created);
        assert_eq!(first.public_key_hex, second.public_key_hex);

        let rotated = mgr.rotate_device_key("mac-idempotent").unwrap();
        assert!(rotated.newly_created);
        assert_ne!(first.public_key_hex, rotated.public_key_hex);

        assert!(mgr.enroll_new_device(KEYCHAIN_INDEX_ACCOUNT).is_err());
    }

    #[test]
    fn s1_p1_06_heals_missing_index_and_never_overwrites_on_transient_keychain_lock() {
        let (store, fail_index, fail_read) = FaultyKeyStore::new();
        let mgr = DeviceKeyManager::new(Box::new(store));

        // 1. 模拟首次登记：种子写入成功，但写入索引失败
        fail_index.store(true, Ordering::SeqCst);
        assert!(mgr.enroll_new_device("mac-heal").is_err());
        // 此时种子已存在但索引为空
        let existing_pub = mgr.get_device_info("mac-heal").unwrap().public_key_hex;
        assert!(mgr.list_devices().unwrap().is_empty());

        // 2. 索引故障恢复后同名重试：必须复用原公钥并自动补写索引！
        fail_index.store(false, Ordering::SeqCst);
        let healed = mgr.enroll_new_device("mac-heal").unwrap();
        assert!(!healed.newly_created);
        assert_eq!(healed.public_key_hex, existing_pub);
        let listed = mgr.list_devices().unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].device_id, "mac-heal");
        assert_eq!(listed[0].public_key_hex, existing_pub);

        // 3. 模拟 Keychain 锁定/暂时不可读：enroll 与 list 必须返回错误，绝不把锁定误判为不存在而覆写密钥！
        fail_read.store(true, Ordering::SeqCst);
        assert!(matches!(
            mgr.enroll_new_device("mac-heal"),
            Err(KeychainError::KeychainCommandFailed(_))
        ));
        assert!(matches!(
            mgr.list_devices(),
            Err(KeychainError::KeychainCommandFailed(_))
        ));

        // 4. 解锁后原公钥与索引完整无损
        fail_read.store(false, Ordering::SeqCst);
        let after_unlock = mgr.list_devices().unwrap();
        assert_eq!(after_unlock.len(), 1);
        assert_eq!(after_unlock[0].public_key_hex, existing_pub);
    }

    #[test]
    fn rejects_invalid_sign_payload_lengths() {
        let mgr = DeviceKeyManager::new(Box::new(MemoryKeyStore::new()));
        mgr.enroll_new_device("mac-1").unwrap();
        assert!(mgr.sign_device_bound("mac-1", &[0u8; 16], b"n").is_err());
        assert!(mgr.sign_device_bound("mac-1", &[0u8; 32], b"").is_err());
    }

    #[cfg(target_os = "macos")]
    struct TempKeychainGuard(PathBuf);

    #[cfg(target_os = "macos")]
    impl Drop for TempKeychainGuard {
        fn drop(&mut self) {
            let _ = MacOsKeychainStore::delete_isolated_keychain(&self.0);
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn isolated_macos_keychain_persists_across_restart_and_heals_missing_index() {
        let pid = std::process::id();
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let kc_path = PathBuf::from(format!("/tmp/nerv-mac-app-kc-{pid}-{nanos}.keychain-db"));
        let service = format!("dev.nerv.desktop.test.{pid}.{nanos}");
        let password = "nerv-isolated-test-pass";

        MacOsKeychainStore::create_isolated_keychain(&kc_path, password)
            .expect("create isolated macOS keychain");
        let _guard = TempKeychainGuard(kc_path.clone());

        let digest = compute_action_digest(
            "approve_node",
            b"node=gpu1",
            1,
            2,
            b"nonce-1",
            1_700_000_000,
        )
        .unwrap();

        // 阶段 1：首次登记 + 模拟仅删除索引（保留种子）后同名重试自愈索引
        let original_pub_hex = {
            let store = MacOsKeychainStore::with_isolated_keychain(service.clone(), kc_path.clone());
            let mgr = DeviceKeyManager::new(Box::new(store));

            let enrolled = mgr
                .enroll_new_device("tr-mac-persist-1")
                .expect("enroll in isolated keychain");
            assert!(enrolled.newly_created);

            // 删除 __nerv_device_index__ 模拟上次索引丢失，种子仍在 Keychain
            let raw_store =
                MacOsKeychainStore::with_isolated_keychain(service.clone(), kc_path.clone());
            raw_store
                .delete_generic_password(KEYCHAIN_INDEX_ACCOUNT)
                .expect("delete index item");
            assert!(mgr.list_devices().unwrap().is_empty());

            // 同名重试必须复用原公钥并补写索引
            let healed = mgr
                .enroll_new_device("tr-mac-persist-1")
                .expect("heal missing index on re-enroll");
            assert!(!healed.newly_created);
            assert_eq!(healed.public_key_hex, enrolled.public_key_hex);
            assert_eq!(mgr.list_devices().unwrap().len(), 1);
            enrolled.public_key_hex
        };

        // 阶段 2：模拟进程重启——销毁旧管理器，重建指向同一钥匙串的新实例
        let rotated_pub_hex = {
            let store_restarted =
                MacOsKeychainStore::with_isolated_keychain(service.clone(), kc_path.clone());
            let mgr_restarted = DeviceKeyManager::new(Box::new(store_restarted));

            let recovered = mgr_restarted.list_devices().unwrap();
            assert_eq!(recovered.len(), 1);
            assert_eq!(recovered[0].device_id, "tr-mac-persist-1");
            assert_eq!(recovered[0].public_key_hex, original_pub_hex);

            let proof = mgr_restarted
                .sign_device_bound("tr-mac-persist-1", &digest, b"nonce-1")
                .expect("sign after restart");
            let pub_bytes: [u8; 32] = hex::decode(&original_pub_hex)
                .unwrap()
                .try_into()
                .unwrap();
            let sig_bytes = hex::decode(&proof.device_signature_hex).unwrap();
            assert!(
                DeviceKeyManager::verify_device_bound(&pub_bytes, &digest, b"nonce-1", &sig_bytes)
                    .unwrap()
            );

            let rotated = mgr_restarted
                .rotate_device_key("tr-mac-persist-1")
                .expect("explicit rotate");
            assert_ne!(rotated.public_key_hex, original_pub_hex);
            rotated.public_key_hex
        };

        // 阶段 3：二次重启核验轮换后的新公钥生效，删除后索引自动清空
        {
            let store_final =
                MacOsKeychainStore::with_isolated_keychain(service, kc_path.clone());
            let mgr_final = DeviceKeyManager::new(Box::new(store_final));

            let recovered2 = mgr_final.list_devices().unwrap();
            assert_eq!(recovered2.len(), 1);
            assert_eq!(recovered2[0].public_key_hex, rotated_pub_hex);

            mgr_final
                .delete_device("tr-mac-persist-1")
                .expect("delete key from isolated keychain");
            assert!(mgr_final.list_devices().unwrap().is_empty());
        }
    }
}
