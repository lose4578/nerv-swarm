package presence

import (
	"crypto/ed25519"
	"slices"
	"strings"
	"sync"
)

// DynamicRegistry 提供并发安全、纯内存、零存储的在线设备与 WebAuthn 凭证热更新注册表。
// 查询时自动与静态 --enrolled-devices / WebAuthnCredentials 合并，且动态吊销优先覆盖静态配置（fail-closed）。
type DynamicRegistry struct {
	mu             sync.RWMutex
	devices        map[string]EnrolledDevice
	revokedDevices map[string]bool
	webAuthnCreds  map[string]WebAuthnCredential // 按 credential_id 索引
	revokedCreds   map[string]bool
}

// NewDynamicRegistry 创建空的纯内存热登记注册表。
func NewDynamicRegistry() *DynamicRegistry {
	return &DynamicRegistry{
		devices:        make(map[string]EnrolledDevice),
		revokedDevices: make(map[string]bool),
		webAuthnCreds:  make(map[string]WebAuthnCredential),
		revokedCreds:   make(map[string]bool),
	}
}

func cloneEnrolledDevice(d EnrolledDevice) EnrolledDevice {
	d.PublicKey = slices.Clone(d.PublicKey)
	return d
}

// UpsertDevice 写入或更新一台动态登记的独立签名设备。
func (r *DynamicRegistry) UpsertDevice(dev EnrolledDevice) {
	if r == nil {
		return
	}
	id := strings.TrimSpace(dev.DeviceID)
	if id == "" {
		return
	}
	dev.DeviceID = id
	cp := cloneEnrolledDevice(dev)

	r.mu.Lock()
	defer r.mu.Unlock()
	r.devices[id] = cp
	if cp.Revoked {
		r.revokedDevices[id] = true
	} else {
		delete(r.revokedDevices, id)
	}
}

// RevokeDevice 动态吊销指定设备；即使该设备来自静态启动配置，吊销标记也会 fail-closed 覆盖生效。
func (r *DynamicRegistry) RevokeDevice(deviceID string) {
	if r == nil {
		return
	}
	id := strings.TrimSpace(deviceID)
	if id == "" {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	r.revokedDevices[id] = true
	if dev, ok := r.devices[id]; ok {
		dev.Revoked = true
		r.devices[id] = dev
	}
}

// LookupDevice 合并查询静态配置与动态注册表中的设备记录（动态吊销优先覆盖静态配置）。
func (r *DynamicRegistry) LookupDevice(static map[string]EnrolledDevice, deviceID string) (EnrolledDevice, bool) {
	id := strings.TrimSpace(deviceID)
	if id == "" {
		return EnrolledDevice{}, false
	}
	if r != nil {
		r.mu.RLock()
		revoked := r.revokedDevices[id]
		dynDev, hasDyn := r.devices[id]
		r.mu.RUnlock()

		if revoked {
			if hasDyn {
				cp := cloneEnrolledDevice(dynDev)
				cp.Revoked = true
				return cp, true
			}
			if stDev, ok := static[id]; ok {
				cp := cloneEnrolledDevice(stDev)
				cp.Revoked = true
				return cp, true
			}
			return EnrolledDevice{DeviceID: id, Revoked: true}, true
		}
		if hasDyn {
			return cloneEnrolledDevice(dynDev), true
		}
	}
	if stDev, ok := static[id]; ok {
		return cloneEnrolledDevice(stDev), true
	}
	return EnrolledDevice{}, false
}

// HasActiveDevice 检查指定主权者在合并静态与动态注册表后是否存在至少一台有效未吊销设备。
func (r *DynamicRegistry) HasActiveDevice(static map[string]EnrolledDevice, ownerID string) bool {
	if ownerID == "" {
		return false
	}
	if r != nil {
		r.mu.RLock()
		for id, dev := range r.devices {
			if r.revokedDevices[id] || dev.Revoked {
				continue
			}
			if dev.OwnerID == ownerID && len(dev.PublicKey) == ed25519.PublicKeySize {
				r.mu.RUnlock()
				return true
			}
		}
		for id, dev := range static {
			if r.revokedDevices[id] {
				continue
			}
			if _, overridden := r.devices[id]; overridden {
				continue
			}
			if !dev.Revoked && dev.OwnerID == ownerID && len(dev.PublicKey) == ed25519.PublicKeySize {
				r.mu.RUnlock()
				return true
			}
		}
		r.mu.RUnlock()
		return false
	}
	for _, dev := range static {
		if !dev.Revoked && dev.OwnerID == ownerID && len(dev.PublicKey) == ed25519.PublicKeySize {
			return true
		}
	}
	return false
}

// UpsertWebAuthnCredential 写入或更新一条动态登记的 WebAuthn 认证器公钥。
func (r *DynamicRegistry) UpsertWebAuthnCredential(cred WebAuthnCredential) {
	if r == nil {
		return
	}
	id := strings.TrimSpace(cred.CredentialID)
	if id == "" {
		return
	}
	cred.CredentialID = id

	r.mu.Lock()
	defer r.mu.Unlock()
	r.webAuthnCreds[id] = cred
	if cred.Revoked {
		r.revokedCreds[id] = true
	} else {
		delete(r.revokedCreds, id)
	}
}

// RevokeWebAuthnCredential 动态吊销指定 WebAuthn 凭证；即使该凭证来自静态配置，吊销标记也会 fail-closed 覆盖生效。
func (r *DynamicRegistry) RevokeWebAuthnCredential(credentialID string) {
	if r == nil {
		return
	}
	id := strings.TrimSpace(credentialID)
	if id == "" {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	r.revokedCreds[id] = true
	if cred, ok := r.webAuthnCreds[id]; ok {
		cred.Revoked = true
		r.webAuthnCreds[id] = cred
	}
}

// WebAuthnCredentialsForOwner 合并返回指定主权者的全部静态与动态 WebAuthn 凭证（动态吊销优先覆盖静态）。
func (r *DynamicRegistry) WebAuthnCredentialsForOwner(static map[string][]WebAuthnCredential, ownerID string) []WebAuthnCredential {
	if ownerID == "" {
		return nil
	}
	if r == nil {
		return slices.Clone(static[ownerID])
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	out := make([]WebAuthnCredential, 0, len(static[ownerID])+len(r.webAuthnCreds))
	seen := make(map[string]struct{})

	// 优先纳入动态凭证（按 credential_id 覆写静态项并应用动态吊销）
	for id, cred := range r.webAuthnCreds {
		if cred.OwnerID != ownerID {
			continue
		}
		if r.revokedCreds[id] {
			cred.Revoked = true
		}
		seen[id] = struct{}{}
		out = append(out, cred)
	}

	// 补充未被动态项覆写的静态凭证，并强制应用动态吊销集合
	for _, cred := range static[ownerID] {
		id := strings.TrimSpace(cred.CredentialID)
		if id != "" {
			if _, ok := seen[id]; ok {
				continue
			}
			if r.revokedCreds[id] {
				cred.Revoked = true
			}
		}
		out = append(out, cred)
	}
	return out
}

// HasActiveWebAuthnCredential 检查指定主权者在合并静态与动态注册表后是否存在至少一条有效未吊销 WebAuthn 凭证。
func (r *DynamicRegistry) HasActiveWebAuthnCredential(static map[string][]WebAuthnCredential, ownerID string) bool {
	for _, cred := range r.WebAuthnCredentialsForOwner(static, ownerID) {
		if !cred.Revoked && cred.PublicKey != nil {
			return true
		}
	}
	return false
}
