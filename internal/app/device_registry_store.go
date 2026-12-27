package app

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/mesh"
	"github.com/nerv-project/nerv/internal/policy"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	kvBucketEnrolledDevices    = "nerv_enrolled_devices"
	kvBucketWebAuthnCreds      = "nerv_webauthn_creds"
	kvBucketWebAuthnChallenges = "nerv_webauthn_challenges"

	webAuthnChallengeTTL = 5 * time.Minute
)

var _ gateway.DeviceAuthBackend = (*DeviceRegistryStore)(nil)

type storedEnrolledDevice struct {
	DeviceID     string    `json:"device_id"`
	OwnerID      string    `json:"owner_id"`
	NodeID       string    `json:"node_id,omitempty"`
	PublicKey    []byte    `json:"public_key"`
	Label        string    `json:"label,omitempty"`
	Revoked      bool      `json:"revoked"`
	StaticConfig bool      `json:"static_config,omitempty"`
	EnrolledAt   time.Time `json:"enrolled_at,omitempty"`
	RevokedAt    time.Time `json:"revoked_at,omitempty"`
}

func (d storedEnrolledDevice) toProto() *nervv1alpha1.EnrolledDeviceRecord {
	sum := sha256.Sum256(d.PublicKey)
	rec := &nervv1alpha1.EnrolledDeviceRecord{
		DeviceId:             d.DeviceID,
		OwnerId:              d.OwnerID,
		NodeId:               d.NodeID,
		PublicKey:            slices.Clone(d.PublicKey),
		PublicKeyFingerprint: hex.EncodeToString(sum[:]),
		Label:                d.Label,
		Revoked:              d.Revoked,
		StaticConfig:         d.StaticConfig,
	}
	if !d.EnrolledAt.IsZero() {
		rec.EnrolledAt = timestamppb.New(d.EnrolledAt)
	}
	if !d.RevokedAt.IsZero() {
		rec.RevokedAt = timestamppb.New(d.RevokedAt)
	}
	return rec
}

type storedWebAuthnCred struct {
	CredentialID     string    `json:"credential_id"`
	OwnerID          string    `json:"owner_id"`
	RPID             string    `json:"rp_id"`
	PublicKeySPKIDER []byte    `json:"public_key_spki_der"`
	Algorithm        string    `json:"algorithm"`
	Label            string    `json:"label,omitempty"`
	Revoked          bool      `json:"revoked"`
	StaticConfig     bool      `json:"static_config,omitempty"`
	RegisteredAt     time.Time `json:"registered_at,omitempty"`
	RevokedAt        time.Time `json:"revoked_at,omitempty"`
}

func (c storedWebAuthnCred) toProto() *nervv1alpha1.WebAuthnCredentialRecord {
	sum := sha256.Sum256(c.PublicKeySPKIDER)
	rec := &nervv1alpha1.WebAuthnCredentialRecord{
		CredentialId:         c.CredentialID,
		OwnerId:              c.OwnerID,
		RpId:                 c.RPID,
		PublicKeySpkiDer:     slices.Clone(c.PublicKeySPKIDER),
		Algorithm:            c.Algorithm,
		PublicKeyFingerprint: hex.EncodeToString(sum[:]),
		Label:                c.Label,
		Revoked:              c.Revoked,
		StaticConfig:         c.StaticConfig,
	}
	if !c.RegisteredAt.IsZero() {
		rec.RegisteredAt = timestamppb.New(c.RegisteredAt)
	}
	if !c.RevokedAt.IsZero() {
		rec.RevokedAt = timestamppb.New(c.RevokedAt)
	}
	return rec
}

type storedWebAuthnChallenge struct {
	ChallengeID string    `json:"challenge_id"`
	OwnerID     string    `json:"owner_id"`
	Challenge   []byte    `json:"challenge"`
	Origin      string    `json:"origin"`
	RPID        string    `json:"rp_id"`
	Label       string    `json:"label,omitempty"`
	ExpiresAt   time.Time `json:"expires_at"`
}

type webAuthnCreateClientData struct {
	Type      string `json:"type"`
	Challenge string `json:"challenge"`
	Origin    string `json:"origin"`
}

// DeviceRegistryStore 持久化在线独立设备（DEVICE_BOUND）与 WebAuthn（VERIFIED）公钥到 Hub KV，
// 并在启动加载与在线变更时实时热刷新 M2 DynamicRegistry。
type DeviceRegistryStore struct {
	cfg                    CommonFlags
	transport              *mesh.Transport
	policyEngine           *policy.Engine
	staticDevices          map[string]policy.EnrolledDevice
	staticWebAuthn         map[string][]policy.WebAuthnCredential
	allowedWebAuthnOrigins []string
	nowFn                  func() time.Time
}

// NewDeviceRegistryStore 创建在线设备与 WebAuthn 热登记仓库。
func NewDeviceRegistryStore(
	cfg CommonFlags,
	tr *mesh.Transport,
	pe *policy.Engine,
	staticDevices map[string]policy.EnrolledDevice,
	staticWebAuthn map[string][]policy.WebAuthnCredential,
) *DeviceRegistryStore {
	allowed := collectTrustedWebAuthnOrigins(cfg)
	stDevs := make(map[string]policy.EnrolledDevice, len(staticDevices))
	for k, v := range staticDevices {
		v.PublicKey = slices.Clone(v.PublicKey)
		stDevs[k] = v
	}
	stWeb := make(map[string][]policy.WebAuthnCredential, len(staticWebAuthn))
	for owner, list := range staticWebAuthn {
		stWeb[owner] = slices.Clone(list)
	}
	return &DeviceRegistryStore{
		cfg:                    cfg,
		transport:              tr,
		policyEngine:           pe,
		staticDevices:          stDevs,
		staticWebAuthn:         stWeb,
		allowedWebAuthnOrigins: allowed,
	}
}

func (s *DeviceRegistryStore) now() time.Time {
	if s.nowFn != nil {
		return s.nowFn().UTC()
	}
	return time.Now().UTC()
}

func collectTrustedWebAuthnOrigins(cfg CommonFlags) []string {
	seen := make(map[string]struct{})
	var out []string
	add := func(raw string) {
		o := strings.TrimRight(strings.TrimSpace(raw), "/")
		if o == "" || !policy.IsTrustedWebAuthnOrigin(o) {
			return
		}
		if _, ok := seen[o]; ok {
			return
		}
		seen[o] = struct{}{}
		out = append(out, o)
	}
	for _, o := range cfg.AllowedWebAuthnOrigins {
		add(o)
	}
	add(cfg.TCBOrigin)
	return out
}

// LoadFromKV 启动时从 Hub KV 桶加载已登记设备与 WebAuthn 凭证，并热注入 M2 DynamicRegistry。
func (s *DeviceRegistryStore) LoadFromKV(ctx context.Context) error {
	if s == nil || s.transport == nil || s.policyEngine == nil {
		return nil
	}
	dyn := s.policyEngine.PresenceDynamicRegistry()
	if dyn == nil {
		return nil
	}

	devs, err := s.loadAllDynamicDevices(ctx)
	if err != nil {
		return fmt.Errorf("从 KV 加载已登记设备失败: %w", err)
	}
	for _, d := range devs {
		if d.Revoked {
			dyn.UpsertDevice(policy.EnrolledDevice{
				DeviceID:  d.DeviceID,
				OwnerID:   d.OwnerID,
				NodeID:    d.NodeID,
				PublicKey: ed25519.PublicKey(slices.Clone(d.PublicKey)),
				Revoked:   true,
			})
			dyn.RevokeDevice(d.DeviceID)
			continue
		}
		if len(d.PublicKey) != ed25519.PublicKeySize {
			continue
		}
		dyn.UpsertDevice(policy.EnrolledDevice{
			DeviceID:  d.DeviceID,
			OwnerID:   d.OwnerID,
			NodeID:    d.NodeID,
			PublicKey: ed25519.PublicKey(slices.Clone(d.PublicKey)),
			Revoked:   false,
		})
	}

	creds, err := s.loadAllDynamicWebAuthn(ctx)
	if err != nil {
		return fmt.Errorf("从 KV 加载 WebAuthn 凭证失败: %w", err)
	}
	for _, c := range creds {
		if c.Revoked {
			dyn.RevokeWebAuthnCredential(c.CredentialID)
			continue
		}
		pub, _, pErr := parseWebAuthnSPKI(c.PublicKeySPKIDER)
		if pErr != nil {
			continue
		}
		dyn.UpsertWebAuthnCredential(policy.WebAuthnCredential{
			CredentialID: c.CredentialID,
			OwnerID:      c.OwnerID,
			RPID:         c.RPID,
			PublicKey:    pub,
			Revoked:      false,
		})
	}
	return nil
}

func (s *DeviceRegistryStore) requireHumanCaller(ctx context.Context) (*nervv1.Principal, error) {
	ac, ok := gateway.AuthFromContext(ctx)
	if !ok || ac.Principal == nil || ac.Principal.GetKind() != nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN || strings.TrimSpace(ac.Principal.GetOwnerId()) == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "仅已认证人类主体可管理在线设备与 WebAuthn 认证器")
	}
	return ac.Principal, nil
}

func resolveCallerOwner(caller *nervv1.Principal, requestedOwner string) (string, error) {
	owner := strings.TrimSpace(requestedOwner)
	if owner == "" {
		return caller.GetOwnerId(), nil
	}
	if owner != caller.GetOwnerId() {
		return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨主权者操作他人设备或 WebAuthn 凭证")
	}
	return owner, nil
}

func (s *DeviceRegistryStore) acceptedOpResult(opKey *nervv1.OpKey) *nervv1.OpResult {
	var cloned *nervv1.OpKey
	if opKey != nil {
		cloned = proto.Clone(opKey).(*nervv1.OpKey)
	}
	return &nervv1.OpResult{
		Key:    cloned,
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Receipt: &nervv1.Receipt{
			OpKey:         cloned,
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED,
			AuthorityId:   s.cfg.AuthorityID,
			IssuedAt:      timestamppb.New(s.now()),
		},
	}
}

// EnrollDevice 在线登记一台独立 Ed25519 签名设备，持久化至 KV 并立即热刷新 DynamicRegistry。
func (s *DeviceRegistryStore) EnrollDevice(ctx context.Context, req *nervv1alpha1.EnrollDeviceRequest) (*nervv1alpha1.EnrollDeviceResponse, error) {
	caller, err := s.requireHumanCaller(ctx)
	if err != nil {
		return nil, err
	}
	ownerID, err := resolveCallerOwner(caller, req.GetOwnerId())
	if err != nil {
		return nil, err
	}
	deviceID := strings.TrimSpace(req.GetDeviceId())
	if deviceID == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "device_id 不能为空")
	}
	pub := req.GetPublicKey()
	if len(pub) != ed25519.PublicKeySize {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "public_key 必须为 32 字节 Ed25519 公钥")
	}
	if s.transport == nil || s.transport.KVStore() == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪")
	}

	rec := storedEnrolledDevice{
		DeviceID:   deviceID,
		OwnerID:    ownerID,
		NodeID:     strings.TrimSpace(req.GetNodeId()),
		PublicKey:  slices.Clone(pub),
		Label:      strings.TrimSpace(req.GetLabel()),
		Revoked:    false,
		EnrolledAt: s.now(),
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return nil, err
	}
	if _, err := s.transport.KVStore().Put(ctx, kvBucketEnrolledDevices, encodeSafeKVKey(deviceID), raw); err != nil {
		return nil, err
	}
	if s.policyEngine != nil && s.policyEngine.PresenceDynamicRegistry() != nil {
		s.policyEngine.PresenceDynamicRegistry().UpsertDevice(policy.EnrolledDevice{
			DeviceID:  rec.DeviceID,
			OwnerID:   rec.OwnerID,
			NodeID:    rec.NodeID,
			PublicKey: ed25519.PublicKey(slices.Clone(rec.PublicKey)),
			Revoked:   false,
		})
	}
	return &nervv1alpha1.EnrollDeviceResponse{
		Result: s.acceptedOpResult(req.GetOpKey()),
		Device: rec.toProto(),
	}, nil
}

// ListDevices 合并列举当前主权者的静态与动态独立签名设备。
func (s *DeviceRegistryStore) ListDevices(ctx context.Context, req *nervv1alpha1.ListDevicesRequest) (*nervv1alpha1.ListDevicesResponse, error) {
	caller, err := s.requireHumanCaller(ctx)
	if err != nil {
		return nil, err
	}
	ownerID, err := resolveCallerOwner(caller, req.GetOwnerId())
	if err != nil {
		return nil, err
	}

	merged := make(map[string]storedEnrolledDevice)
	for id, dev := range s.staticDevices {
		merged[id] = storedEnrolledDevice{
			DeviceID:     dev.DeviceID,
			OwnerID:      dev.OwnerID,
			NodeID:       dev.NodeID,
			PublicKey:    slices.Clone(dev.PublicKey),
			Revoked:      dev.Revoked,
			StaticConfig: true,
		}
	}
	dynDevs, err := s.loadAllDynamicDevices(ctx)
	if err != nil {
		return nil, err
	}
	for id, dev := range dynDevs {
		merged[id] = dev
	}

	var ids []string
	for id, dev := range merged {
		if dev.OwnerID != ownerID {
			continue
		}
		if !req.GetIncludeRevoked() && dev.Revoked {
			continue
		}
		ids = append(ids, id)
	}
	slices.Sort(ids)

	out := make([]*nervv1alpha1.EnrolledDeviceRecord, 0, len(ids))
	for _, id := range ids {
		out = append(out, merged[id].toProto())
	}
	return &nervv1alpha1.ListDevicesResponse{Devices: out}, nil
}

// RevokeDevice 吊销指定设备（对静态与动态设备均持久化吊销并 fail-closed 热覆盖 DynamicRegistry）。
func (s *DeviceRegistryStore) RevokeDevice(ctx context.Context, req *nervv1alpha1.RevokeDeviceRequest) (*nervv1alpha1.RevokeDeviceResponse, error) {
	caller, err := s.requireHumanCaller(ctx)
	if err != nil {
		return nil, err
	}
	deviceID := strings.TrimSpace(req.GetDeviceId())
	if deviceID == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "device_id 不能为空")
	}
	if s.transport == nil || s.transport.KVStore() == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪")
	}

	var rec storedEnrolledDevice
	found := false
	if ent, gErr := s.transport.KVStore().Get(ctx, kvBucketEnrolledDevices, encodeSafeKVKey(deviceID)); gErr == nil {
		if uErr := json.Unmarshal(ent.Value, &rec); uErr != nil {
			return nil, uErr
		}
		found = true
	} else if spi.ErrorCodeOf(gErr) != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
		return nil, gErr
	}
	if !found {
		if st, ok := s.staticDevices[deviceID]; ok {
			rec = storedEnrolledDevice{
				DeviceID:     st.DeviceID,
				OwnerID:      st.OwnerID,
				NodeID:       st.NodeID,
				PublicKey:    slices.Clone(st.PublicKey),
				Revoked:      st.Revoked,
				StaticConfig: true,
			}
			found = true
		}
	}
	if !found {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "设备 %q 不存在", deviceID)
	}
	if rec.OwnerID != caller.GetOwnerId() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止吊销他人归属的设备 %q", deviceID)
	}

	rec.Revoked = true
	rec.RevokedAt = s.now()
	raw, err := json.Marshal(rec)
	if err != nil {
		return nil, err
	}
	if _, err := s.transport.KVStore().Put(ctx, kvBucketEnrolledDevices, encodeSafeKVKey(deviceID), raw); err != nil {
		return nil, err
	}
	if s.policyEngine != nil && s.policyEngine.PresenceDynamicRegistry() != nil {
		s.policyEngine.PresenceDynamicRegistry().RevokeDevice(deviceID)
	}
	return &nervv1alpha1.RevokeDeviceResponse{
		Result: s.acceptedOpResult(req.GetOpKey()),
		Device: rec.toProto(),
	}, nil
}

// BeginWebAuthnRegister 生成 32 字节一次性 WebAuthn 注册挑战，以 5m TTL 落入 KV。
func (s *DeviceRegistryStore) BeginWebAuthnRegister(ctx context.Context, req *nervv1alpha1.BeginWebAuthnRegisterRequest) (*nervv1alpha1.BeginWebAuthnRegisterResponse, error) {
	caller, err := s.requireHumanCaller(ctx)
	if err != nil {
		return nil, err
	}
	ownerID, err := resolveCallerOwner(caller, req.GetOwnerId())
	if err != nil {
		return nil, err
	}
	if len(s.allowedWebAuthnOrigins) == 0 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "未配置可信 HTTPS AllowedWebAuthnOrigins 白名单，拒绝发起 WebAuthn 注册")
	}

	origin := strings.TrimRight(strings.TrimSpace(req.GetOrigin()), "/")
	if origin == "" {
		if ac, ok := gateway.AuthFromContext(ctx); ok && ac.BrowserOrigin != "" {
			cand := strings.TrimRight(strings.TrimSpace(ac.BrowserOrigin), "/")
			if slices.Contains(s.allowedWebAuthnOrigins, cand) {
				origin = cand
			}
		}
		if origin == "" {
			origin = s.allowedWebAuthnOrigins[0]
		}
	}
	if !policy.IsTrustedWebAuthnOrigin(origin) || !slices.Contains(s.allowedWebAuthnOrigins, origin) {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "WebAuthn origin %q 不在可信 HTTPS 白名单内", origin)
	}

	rpID := strings.TrimSpace(s.cfg.WebAuthnRPID)
	if rpID == "" {
		u, err := url.Parse(origin)
		if err != nil || u.Hostname() == "" {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "无法从 origin %q 推导合法 rp_id", origin)
		}
		rpID = u.Hostname()
	}
	rpName := strings.TrimSpace(s.cfg.AuthorityName)
	if rpName == "" {
		rpName = s.cfg.AuthorityID
	}

	challengeBytes := make([]byte, 32)
	if _, err := rand.Read(challengeBytes); err != nil {
		return nil, fmt.Errorf("生成 WebAuthn 挑战失败: %w", err)
	}
	idRand := make([]byte, 16)
	if _, err := rand.Read(idRand); err != nil {
		return nil, fmt.Errorf("生成 challenge_id 失败: %w", err)
	}
	challengeID := "wac_" + hex.EncodeToString(idRand)
	expiresAt := s.now().Add(webAuthnChallengeTTL)

	chgRec := storedWebAuthnChallenge{
		ChallengeID: challengeID,
		OwnerID:     ownerID,
		Challenge:   challengeBytes,
		Origin:      origin,
		RPID:        rpID,
		Label:       strings.TrimSpace(req.GetLabel()),
		ExpiresAt:   expiresAt,
	}
	raw, err := json.Marshal(chgRec)
	if err != nil {
		return nil, err
	}
	if err := s.putChallenge(ctx, challengeID, raw); err != nil {
		return nil, err
	}

	userID := []byte(ownerID)
	if len(userID) > 64 {
		sum := sha256.Sum256(userID)
		userID = sum[:]
	}

	var excludeIDs []string
	if listResp, lErr := s.ListWebAuthnCredentials(ctx, &nervv1alpha1.ListWebAuthnCredentialsRequest{OwnerId: ownerID}); lErr == nil {
		for _, c := range listResp.GetCredentials() {
			if c.GetCredentialId() != "" && !c.GetRevoked() {
				excludeIDs = append(excludeIDs, c.GetCredentialId())
			}
		}
	}

	return &nervv1alpha1.BeginWebAuthnRegisterResponse{
		ChallengeId:          challengeID,
		Challenge:            challengeBytes,
		RpId:                 rpID,
		RpName:               rpName,
		UserId:               userID,
		UserName:             ownerID,
		Origin:               origin,
		PubKeyCredParams:     []int32{-7, -8}, // ES256 (-7) 与 EdDSA (-8)
		ExcludeCredentialIds: excludeIDs,
		ExpiresAt:            timestamppb.New(expiresAt),
	}, nil
}

// FinishWebAuthnRegister 一次性消费挑战、强验 clientDataJSON 与标准库 x509.ParsePKIXPublicKey SPKI 公钥，落盘并热刷新。
func (s *DeviceRegistryStore) FinishWebAuthnRegister(ctx context.Context, req *nervv1alpha1.FinishWebAuthnRegisterRequest) (*nervv1alpha1.FinishWebAuthnRegisterResponse, error) {
	caller, err := s.requireHumanCaller(ctx)
	if err != nil {
		return nil, err
	}
	challengeID := strings.TrimSpace(req.GetChallengeId())
	credID := strings.TrimSpace(req.GetCredentialId())
	if challengeID == "" || credID == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "challenge_id 与 credential_id 不能为空")
	}

	// 1. 读取并校验挑战归属与有效期，随后执行原子一次性消费（CAS Delete 防重放双花）
	chg, rev, err := s.getChallenge(ctx, challengeID)
	if err != nil {
		if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "WebAuthn 注册挑战不存在、已过期或已被消费")
		}
		return nil, err
	}
	if chg.OwnerID != caller.GetOwnerId() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "WebAuthn 注册挑战与当前主体 owner_id 不匹配")
	}
	if err := s.consumeChallenge(ctx, challengeID, rev); err != nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "WebAuthn 注册挑战已被消费或并发冲突")
	}
	if s.now().After(chg.ExpiresAt) {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "WebAuthn 注册挑战已过期")
	}

	// 2. 强验 clientDataJSON：type=="webauthn.create"、challenge 常量时间一致、origin 命中公信 HTTPS 白名单
	var cd webAuthnCreateClientData
	if err := json.Unmarshal(req.GetClientDataJson(), &cd); err != nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "解析 WebAuthn clientDataJSON 失败: %v", err)
	}
	if cd.Type != "webauthn.create" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "WebAuthn clientData.type 必须为 webauthn.create，实际 %q", cd.Type)
	}
	gotChallenge, err := base64.RawURLEncoding.DecodeString(cd.Challenge)
	if err != nil || subtle.ConstantTimeCompare(gotChallenge, chg.Challenge) != 1 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "WebAuthn clientData.challenge 与服务端挑战不匹配")
	}
	cdOrigin := strings.TrimRight(strings.TrimSpace(cd.Origin), "/")
	if reqOrigin := strings.TrimRight(strings.TrimSpace(req.GetOrigin()), "/"); reqOrigin != "" && reqOrigin != cdOrigin {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "声明的 origin 与 clientDataJSON.origin 不一致")
	}
	if cdOrigin != chg.Origin || !policy.IsTrustedWebAuthnOrigin(cdOrigin) || !slices.Contains(s.allowedWebAuthnOrigins, cdOrigin) {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "WebAuthn origin %q 不在 AllowedWebAuthnOrigins 白名单内或与挑战不匹配", cd.Origin)
	}

	// 3. 标准库 x509.ParsePKIXPublicKey 校验 ECDSA P-256 / Ed25519 SPKI DER 公钥
	pub, alg, err := parseWebAuthnSPKI(req.GetPublicKeySpkiDer())
	if err != nil {
		return nil, err
	}

	label := strings.TrimSpace(req.GetLabel())
	if label == "" {
		label = chg.Label
	}
	rec := storedWebAuthnCred{
		CredentialID:     credID,
		OwnerID:          chg.OwnerID,
		RPID:             chg.RPID,
		PublicKeySPKIDER: slices.Clone(req.GetPublicKeySpkiDer()),
		Algorithm:        alg,
		Label:            label,
		Revoked:          false,
		RegisteredAt:     s.now(),
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return nil, err
	}
	if _, err := s.transport.KVStore().Put(ctx, kvBucketWebAuthnCreds, encodeSafeKVKey(credID), raw); err != nil {
		return nil, err
	}
	if s.policyEngine != nil && s.policyEngine.PresenceDynamicRegistry() != nil {
		s.policyEngine.PresenceDynamicRegistry().UpsertWebAuthnCredential(policy.WebAuthnCredential{
			CredentialID: rec.CredentialID,
			OwnerID:      rec.OwnerID,
			RPID:         rec.RPID,
			PublicKey:    pub,
			Revoked:      false,
		})
	}

	return &nervv1alpha1.FinishWebAuthnRegisterResponse{
		Result:     s.acceptedOpResult(req.GetOpKey()),
		Credential: rec.toProto(),
	}, nil
}

// ListWebAuthnCredentials 合并列举当前主权者的静态与动态 WebAuthn 认证器公钥记录。
func (s *DeviceRegistryStore) ListWebAuthnCredentials(ctx context.Context, req *nervv1alpha1.ListWebAuthnCredentialsRequest) (*nervv1alpha1.ListWebAuthnCredentialsResponse, error) {
	caller, err := s.requireHumanCaller(ctx)
	if err != nil {
		return nil, err
	}
	ownerID, err := resolveCallerOwner(caller, req.GetOwnerId())
	if err != nil {
		return nil, err
	}

	merged := make(map[string]storedWebAuthnCred)
	for _, st := range s.staticWebAuthn[ownerID] {
		if strings.TrimSpace(st.CredentialID) == "" {
			continue
		}
		spki, alg := marshalPublicKeySPKI(st.PublicKey)
		merged[st.CredentialID] = storedWebAuthnCred{
			CredentialID:     st.CredentialID,
			OwnerID:          st.OwnerID,
			RPID:             st.RPID,
			PublicKeySPKIDER: spki,
			Algorithm:        alg,
			Revoked:          st.Revoked,
			StaticConfig:     true,
		}
	}
	dynCreds, err := s.loadAllDynamicWebAuthn(ctx)
	if err != nil {
		return nil, err
	}
	for id, c := range dynCreds {
		merged[id] = c
	}

	var ids []string
	for id, c := range merged {
		if c.OwnerID != ownerID {
			continue
		}
		if !req.GetIncludeRevoked() && c.Revoked {
			continue
		}
		ids = append(ids, id)
	}
	slices.Sort(ids)

	out := make([]*nervv1alpha1.WebAuthnCredentialRecord, 0, len(ids))
	for _, id := range ids {
		out = append(out, merged[id].toProto())
	}
	return &nervv1alpha1.ListWebAuthnCredentialsResponse{Credentials: out}, nil
}

// RevokeWebAuthnCredential 吊销指定 WebAuthn 凭证，持久化并 fail-closed 热覆盖 DynamicRegistry。
func (s *DeviceRegistryStore) RevokeWebAuthnCredential(ctx context.Context, req *nervv1alpha1.RevokeWebAuthnCredentialRequest) (*nervv1alpha1.RevokeWebAuthnCredentialResponse, error) {
	caller, err := s.requireHumanCaller(ctx)
	if err != nil {
		return nil, err
	}
	credID := strings.TrimSpace(req.GetCredentialId())
	if credID == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "credential_id 不能为空")
	}
	if s.transport == nil || s.transport.KVStore() == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪")
	}

	var rec storedWebAuthnCred
	found := false
	if ent, gErr := s.transport.KVStore().Get(ctx, kvBucketWebAuthnCreds, encodeSafeKVKey(credID)); gErr == nil {
		if uErr := json.Unmarshal(ent.Value, &rec); uErr != nil {
			return nil, uErr
		}
		found = true
	} else if spi.ErrorCodeOf(gErr) != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
		return nil, gErr
	}
	if !found {
		for _, list := range s.staticWebAuthn {
			for _, st := range list {
				if st.CredentialID == credID {
					spki, alg := marshalPublicKeySPKI(st.PublicKey)
					rec = storedWebAuthnCred{
						CredentialID:     st.CredentialID,
						OwnerID:          st.OwnerID,
						RPID:             st.RPID,
						PublicKeySPKIDER: spki,
						Algorithm:        alg,
						Revoked:          st.Revoked,
						StaticConfig:     true,
					}
					found = true
					break
				}
			}
			if found {
				break
			}
		}
	}
	if !found {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "WebAuthn 凭证 %q 不存在", credID)
	}
	if rec.OwnerID != caller.GetOwnerId() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止吊销他人归属的 WebAuthn 凭证 %q", credID)
	}

	rec.Revoked = true
	rec.RevokedAt = s.now()
	raw, err := json.Marshal(rec)
	if err != nil {
		return nil, err
	}
	if _, err := s.transport.KVStore().Put(ctx, kvBucketWebAuthnCreds, encodeSafeKVKey(credID), raw); err != nil {
		return nil, err
	}
	if s.policyEngine != nil && s.policyEngine.PresenceDynamicRegistry() != nil {
		s.policyEngine.PresenceDynamicRegistry().RevokeWebAuthnCredential(credID)
	}
	return &nervv1alpha1.RevokeWebAuthnCredentialResponse{
		Result:     s.acceptedOpResult(req.GetOpKey()),
		Credential: rec.toProto(),
	}, nil
}

func parseWebAuthnSPKI(der []byte) (crypto.PublicKey, string, error) {
	if len(der) == 0 {
		return nil, "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "WebAuthn SPKI 公钥不能为空")
	}
	pub, err := x509.ParsePKIXPublicKey(der)
	if err != nil {
		return nil, "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "解析 WebAuthn X.509 SPKI DER 公钥失败: %v", err)
	}
	switch k := pub.(type) {
	case *ecdsa.PublicKey:
		if k.Curve != elliptic.P256() {
			return nil, "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "ECDSA WebAuthn 公钥仅支持 P-256 曲线")
		}
		return k, "ES256", nil
	case ed25519.PublicKey:
		if len(k) != ed25519.PublicKeySize {
			return nil, "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "Ed25519 WebAuthn 公钥长度非法")
		}
		return k, "EdDSA", nil
	default:
		return nil, "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "不支持的 WebAuthn 公钥类型 %T（仅支持 ECDSA P-256 与 Ed25519）", pub)
	}
}

func marshalPublicKeySPKI(pub crypto.PublicKey) ([]byte, string) {
	if pub == nil {
		return nil, ""
	}
	der, _ := x509.MarshalPKIXPublicKey(pub)
	switch pub.(type) {
	case *ecdsa.PublicKey:
		return der, "ES256"
	case ed25519.PublicKey:
		return der, "EdDSA"
	default:
		return der, ""
	}
}

func (s *DeviceRegistryStore) challengeBucket(ctx context.Context) (jetstream.KeyValue, error) {
	if s.transport == nil || s.transport.KVJetStream() == nil {
		return nil, nil
	}
	return s.transport.KVJetStream().CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:  kvBucketWebAuthnChallenges,
		Storage: jetstream.FileStorage,
		History: 1,
		TTL:     webAuthnChallengeTTL,
	})
}

func (s *DeviceRegistryStore) putChallenge(ctx context.Context, challengeID string, raw []byte) error {
	key := encodeSafeKVKey(challengeID)
	if kv, err := s.challengeBucket(ctx); err == nil && kv != nil {
		_, err = kv.Create(ctx, key, raw)
		return err
	}
	if s.transport == nil || s.transport.KVStore() == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪")
	}
	_, err := s.transport.KVStore().Create(ctx, kvBucketWebAuthnChallenges, key, raw)
	return err
}

func (s *DeviceRegistryStore) getChallenge(ctx context.Context, challengeID string) (storedWebAuthnChallenge, uint64, error) {
	key := encodeSafeKVKey(challengeID)
	if kv, err := s.challengeBucket(ctx); err == nil && kv != nil {
		ent, gErr := kv.Get(ctx, key)
		if gErr != nil {
			if errors.Is(gErr, jetstream.ErrKeyNotFound) {
				return storedWebAuthnChallenge{}, 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "挑战不存在")
			}
			return storedWebAuthnChallenge{}, 0, gErr
		}
		var rec storedWebAuthnChallenge
		if err := json.Unmarshal(ent.Value(), &rec); err != nil {
			return storedWebAuthnChallenge{}, 0, err
		}
		return rec, ent.Revision(), nil
	}
	ent, err := s.transport.KVStore().Get(ctx, kvBucketWebAuthnChallenges, key)
	if err != nil {
		return storedWebAuthnChallenge{}, 0, err
	}
	var rec storedWebAuthnChallenge
	if err := json.Unmarshal(ent.Value, &rec); err != nil {
		return storedWebAuthnChallenge{}, 0, err
	}
	return rec, ent.Revision, nil
}

func (s *DeviceRegistryStore) consumeChallenge(ctx context.Context, challengeID string, expectedRev uint64) error {
	key := encodeSafeKVKey(challengeID)
	if kv, err := s.challengeBucket(ctx); err == nil && kv != nil {
		return kv.Delete(ctx, key, jetstream.LastRevision(expectedRev))
	}
	return s.transport.KVStore().Delete(ctx, kvBucketWebAuthnChallenges, key, expectedRev)
}

func (s *DeviceRegistryStore) listBucketKeys(ctx context.Context, bucket string) ([]string, error) {
	if s.transport == nil || s.transport.KVJetStream() == nil {
		return nil, nil
	}
	kv, err := s.transport.KVJetStream().KeyValue(ctx, bucket)
	if err != nil {
		if errors.Is(err, jetstream.ErrBucketNotFound) {
			return nil, nil
		}
		return nil, err
	}
	if st, sErr := kv.Status(ctx); sErr == nil && st != nil && st.Values() == 0 {
		return nil, nil
	}
	lister, err := kv.ListKeys(ctx)
	if err != nil {
		if errors.Is(err, jetstream.ErrNoKeysFound) {
			return nil, nil
		}
		return nil, err
	}
	var out []string
	for k := range lister.Keys() {
		if k != "" {
			out = append(out, k)
		}
	}
	return out, nil
}

func (s *DeviceRegistryStore) loadAllDynamicDevices(ctx context.Context) (map[string]storedEnrolledDevice, error) {
	out := make(map[string]storedEnrolledDevice)
	keys, err := s.listBucketKeys(ctx, kvBucketEnrolledDevices)
	if err != nil {
		return nil, err
	}
	for _, k := range keys {
		ent, gErr := s.transport.KVStore().Get(ctx, kvBucketEnrolledDevices, k)
		if gErr != nil {
			if spi.ErrorCodeOf(gErr) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				continue
			}
			return nil, gErr
		}
		var rec storedEnrolledDevice
		if uErr := json.Unmarshal(ent.Value, &rec); uErr != nil {
			return nil, uErr
		}
		if rec.DeviceID != "" {
			out[rec.DeviceID] = rec
		}
	}
	return out, nil
}

func (s *DeviceRegistryStore) loadAllDynamicWebAuthn(ctx context.Context) (map[string]storedWebAuthnCred, error) {
	out := make(map[string]storedWebAuthnCred)
	keys, err := s.listBucketKeys(ctx, kvBucketWebAuthnCreds)
	if err != nil {
		return nil, err
	}
	for _, k := range keys {
		ent, gErr := s.transport.KVStore().Get(ctx, kvBucketWebAuthnCreds, k)
		if gErr != nil {
			if spi.ErrorCodeOf(gErr) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				continue
			}
			return nil, gErr
		}
		var rec storedWebAuthnCred
		if uErr := json.Unmarshal(ent.Value, &rec); uErr != nil {
			return nil, uErr
		}
		if rec.CredentialID != "" {
			out[rec.CredentialID] = rec
		}
	}
	return out, nil
}

// buildMeshTLSOptions 按 CommonFlags 组装可选 NATS TLS 配置（未启用时返回 nil 保持明文兼容）。
func buildMeshTLSOptions(cfg CommonFlags) *mesh.TLSOptions {
	if !cfg.NATSTLS &&
		strings.TrimSpace(cfg.NATSTLSCertFile) == "" &&
		strings.TrimSpace(cfg.NATSTLSKeyFile) == "" &&
		strings.TrimSpace(cfg.NATSTLSCAFile) == "" &&
		strings.TrimSpace(cfg.HubNATSCAFile) == "" &&
		len(cfg.HubNATSCAPEM) == 0 {
		return nil
	}
	return &mesh.TLSOptions{
		Enabled:   cfg.NATSTLS,
		CertFile:  strings.TrimSpace(cfg.NATSTLSCertFile),
		KeyFile:   strings.TrimSpace(cfg.NATSTLSKeyFile),
		CAFile:    strings.TrimSpace(cfg.NATSTLSCAFile),
		ExtraSANs: slices.Clone(cfg.NATSTLSSANs),
		HubCAFile: strings.TrimSpace(cfg.HubNATSCAFile),
		HubCAPEM:  slices.Clone(cfg.HubNATSCAPEM),
	}
}

// ensureHubBootstrapToken 在非 LocalTrustOnly 且未开 TrustIdentityHeaders 的 Hub 首次启动且无任何令牌时，
// 生成 256-bit nbt_... 引导令牌（或采用 --bootstrap-token / NERV_BOOTSTRAP_TOKEN），以 0600 落盘并输出提示。
func ensureHubBootstrapToken(ctx context.Context, cfg CommonFlags, store *gateway.TokenAuthStore) (string, error) {
	if store == nil || cfg.LocalTrustOnly || cfg.TrustIdentityHeaders {
		return "", nil
	}
	hasAny, err := store.HasAnyToken(ctx)
	if err != nil {
		return "", fmt.Errorf("检查 Hub 认证令牌状态失败: %w", err)
	}
	if hasAny {
		return "", nil
	}

	secret, _, err := store.CreateToken(ctx, gateway.CreateTokenRequest{
		Kind:          gateway.TokenKindBootstrap,
		Label:         "hub-bootstrap",
		Issuer:        cfg.AuthorityID,
		SubjectID:     cfg.OwnerID,
		OwnerID:       cfg.OwnerID,
		PrincipalKind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN,
		NodeID:        cfg.NodeID,
		FixedSecret:   strings.TrimSpace(cfg.BootstrapToken),
	})
	if err != nil {
		return "", fmt.Errorf("创建 Hub 引导令牌失败: %w", err)
	}

	tokenPath := filepath.Join(cfg.DataDir, "bootstrap-token")
	if err := os.MkdirAll(cfg.DataDir, 0o700); err != nil {
		return "", fmt.Errorf("创建引导令牌目录失败: %w", err)
	}
	if err := os.WriteFile(tokenPath, []byte(secret+"\n"), 0o600); err != nil {
		return "", fmt.Errorf("写入引导令牌文件 %s 失败: %w", tokenPath, err)
	}
	if err := os.Chmod(tokenPath, 0o600); err != nil {
		return "", fmt.Errorf("设置引导令牌文件权限 0600 失败: %w", err)
	}
	fmt.Fprintf(os.Stderr, "nervd[hub] 已生成管理员引导令牌并写入 %s（0600），登录命令：nervctl auth login --token-file %s\n", tokenPath, tokenPath)
	return secret, nil
}
