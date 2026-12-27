// Package presence 实现 M2 三档物理在场验签（VERIFIED / DEVICE_BOUND / SESSION_ONLY）、
// 4 类主权动作下限裁决、SSH Device-Code 短码（绝不输出 URL）与节点级 Delegation 校验。
package presence

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"slices"
	"strings"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

// EnrolledDevice 表示经可信安装仪式预先登记的独立签名设备（Wave 1 载体为异机 nervctl device sign）。
type EnrolledDevice struct {
	DeviceID  string
	OwnerID   string
	NodeID    string // 可选：登记该设备对应的节点 ID，禁止工作节点为自己签名
	PublicKey ed25519.PublicKey
	Revoked   bool
}

// WebAuthnCredential 表示已登记的人类 WebAuthn / FIDO2 认证器公钥（支持 ECDSA P-256 与 Ed25519）。
type WebAuthnCredential struct {
	CredentialID string
	OwnerID      string
	RPID         string
	PublicKey    crypto.PublicKey
	Revoked      bool
}

// Config 控制三档在场证明验签与载体可用性（不可变配置，零存储）。
type Config struct {
	// AllowSessionOnly 仅允许同主权显式人工降级（默认 false；跨 Owner 永久禁止降级）。
	AllowSessionOnly bool
	// AllowHeadscaleDeviceBoundFallback 允许明确无法提供公信 WebAuthn HTTPS 源的私有 Headscale 环境，
	// 将跨 Owner 主权动作回退至已登记独立设备的 DEVICE_BOUND（绝不降级至 SESSION_ONLY）。
	AllowHeadscaleDeviceBoundFallback bool
	// AllowedWebAuthnOrigins 允许的公信 HTTPS Origin 白名单（严禁 http:// 或 localhost）。
	AllowedWebAuthnOrigins []string
	// ExpectedRPID 期望的 WebAuthn RP ID（留空时从已校验 HTTPS origin 的主机名提取）。
	ExpectedRPID string
	// WebAuthnCredentials 按 owner_id 索引的已登记硬件/平台认证器列表。
	WebAuthnCredentials map[string][]WebAuthnCredential
	// EnrolledDevices 按 device_id 索引的已登记独立设备。
	EnrolledDevices map[string]EnrolledDevice
	// Dynamic 可选的并发安全纯内存热登记注册表（动态吊销优先覆盖静态配置，零存储）。
	Dynamic *DynamicRegistry
	// SessionValidator 可选的同主权会话令牌纯内存校验器。
	SessionValidator func(ownerID, sessionTokenID string) bool
}

// Verifier 负责无状态校验人类物理在场证明与动作强度下限。
type Verifier struct {
	cfg Config
}

// NewVerifier 创建物理在场验签器。
func NewVerifier(cfg Config) *Verifier {
	return &Verifier{cfg: cfg}
}

// Config 返回当前只读配置副本。
func (v *Verifier) Config() Config {
	return v.cfg
}

// DynamicRegistry 返回当前验签器绑定的动态注册表（可能为 nil）。
func (v *Verifier) DynamicRegistry() *DynamicRegistry {
	return v.cfg.Dynamic
}

// PresenceSignPayload 构造 DEVICE_BOUND 与 VERIFIED 签字绑定的统一挑战载荷（action_digest || challenge_nonce）。
func PresenceSignPayload(actionDigest, challengeNonce []byte) []byte {
	out := make([]byte, 0, len(actionDigest)+len(challengeNonce))
	out = append(out, actionDigest...)
	out = append(out, challengeNonce...)
	return out
}

// Crockford Base32 字符表（排除易混淆的 I/L/O/U）。
const shortCodeAlphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

// DeriveShortCode 基于确定性种子派生 8 位 SSH Device-Code 短码（格式 XXXX-XXXX）。
func DeriveShortCode(seed []byte) string {
	sum := sha256.Sum256(seed)
	var b strings.Builder
	b.Grow(9)
	for i := 0; i < 8; i++ {
		if i == 4 {
			b.WriteByte('-')
		}
		b.WriteByte(shortCodeAlphabet[int(sum[i])%len(shortCodeAlphabet)])
	}
	return b.String()
}

// FormatDeviceCodeNotice 格式化无头 SSH Device-Code 提示（严格仅含短码、权威名与摘要，绝不含任何 URL）。
func FormatDeviceCodeNotice(shortCode, authorityName, authorityID string, actionDigest []byte, expiresAt time.Time) string {
	auth := authorityName
	if auth == "" {
		auth = authorityID
	}
	return fmt.Sprintf(
		"请在已绑定的独立可信端确认签字｜权威: %s (%s)｜短码: %s｜action_digest: %s｜过期: %s",
		auth,
		authorityID,
		shortCode,
		hex.EncodeToString(actionDigest),
		expiresAt.UTC().Format(time.RFC3339),
	)
}

// IsCrossOwnerAction 判断动作类型或主权类别是否属于跨 Owner / 跨组织主权动作。
func IsCrossOwnerAction(sovereignClass nervv1.SovereignActionClass, actionType string, requiredSigners []string, cardOwnerID string) bool {
	if sovereignClass == nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_ACCEPT_FEDERATION {
		return true
	}
	lower := strings.ToLower(actionType)
	for _, kw := range []string{
		"accept_federation",
		"federation_pairing",
		"cross_owner",
		"grant_direct_link_cross_owner",
	} {
		if strings.Contains(lower, kw) {
			return true
		}
	}
	distinct := make(map[string]struct{}, len(requiredSigners))
	for _, s := range requiredSigners {
		if s == "" {
			continue
		}
		distinct[s] = struct{}{}
		if cardOwnerID != "" && s != cardOwnerID {
			return true
		}
	}
	return len(distinct) > 1
}

// IsCrossOwnerCard 判断确认卡是否涉及跨 Owner / 跨组织主权边界。
func IsCrossOwnerCard(card *nervv1.PendingConfirmationCard) bool {
	if card == nil {
		return false
	}
	return IsCrossOwnerAction(card.GetSovereignClass(), card.GetActionType(), card.GetRequiredSigners(), card.GetOwnerId())
}

// HasWebAuthnCarrier 检查指定主权者是否已具备可用的公信 WebAuthn 载体。
func (v *Verifier) HasWebAuthnCarrier(ownerID string) bool {
	if len(v.cfg.AllowedWebAuthnOrigins) == 0 {
		return false
	}
	hasHTTPSOrigin := false
	for _, o := range v.cfg.AllowedWebAuthnOrigins {
		if isTrustedWebAuthnOrigin(o) {
			hasHTTPSOrigin = true
			break
		}
	}
	if !hasHTTPSOrigin {
		return false
	}
	return v.cfg.Dynamic.HasActiveWebAuthnCredential(v.cfg.WebAuthnCredentials, ownerID)
}

// HasDeviceCarrier 检查指定主权者是否至少登记了一台有效的独立签名设备。
func (v *Verifier) HasDeviceCarrier(ownerID string) bool {
	return v.cfg.Dynamic.HasActiveDevice(v.cfg.EnrolledDevices, ownerID)
}

// RequiredTierForAction 按动作类别、跨主权边界与当前可用高保证载体计算最低物理在场等级。
// 若缺少高保证载体，fail-closed 直接报错关闭动作，绝不静默降级至 SESSION_ONLY。
func (v *Verifier) RequiredTierForAction(ownerID string, sovereignClass nervv1.SovereignActionClass, crossOwner bool) (nervv1.PresenceTier, error) {
	if crossOwner || sovereignClass == nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_ACCEPT_FEDERATION {
		if v.HasWebAuthnCarrier(ownerID) {
			return nervv1.PresenceTier_PRESENCE_TIER_VERIFIED, nil
		}
		if v.cfg.AllowHeadscaleDeviceBoundFallback && v.HasDeviceCarrier(ownerID) {
			return nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND, nil
		}
		// 无高保证载体一律 fail-closed 关闭动作，跨 Owner 永久禁止降级为 SESSION_ONLY
		return nervv1.PresenceTier_PRESENCE_TIER_UNSPECIFIED, spi.NewError(
			nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			"跨 Owner 主权动作缺少可用高保证在场载体（VERIFIED/受控 Headscale DEVICE_BOUND），已 fail-closed 禁用且严禁降级为 SESSION_ONLY",
		)
	}

	// 同主权主权动作：默认要求 VERIFIED 或 DEVICE_BOUND；仅显式配置 AllowSessionOnly 时允许降级
	if sovereignClass != nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_UNSPECIFIED {
		if v.HasWebAuthnCarrier(ownerID) {
			return nervv1.PresenceTier_PRESENCE_TIER_VERIFIED, nil
		}
		if v.HasDeviceCarrier(ownerID) {
			return nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND, nil
		}
		if v.cfg.AllowSessionOnly {
			return nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY, nil
		}
		return nervv1.PresenceTier_PRESENCE_TIER_UNSPECIFIED, spi.NewError(
			nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			"主权动作缺少可用高保证在场载体且未显式启用同主权 SESSION_ONLY，已 fail-closed 关闭",
		)
	}

	// 非主权动作（如普通单次原生权限卡）默认仍优选高保证载体，仅显式 AllowSessionOnly 允许同主权降级
	if v.HasWebAuthnCarrier(ownerID) {
		return nervv1.PresenceTier_PRESENCE_TIER_VERIFIED, nil
	}
	if v.HasDeviceCarrier(ownerID) {
		return nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND, nil
	}
	if v.cfg.AllowSessionOnly {
		return nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY, nil
	}
	return nervv1.PresenceTier_PRESENCE_TIER_UNSPECIFIED, spi.NewError(
		nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
		"当前环境无可用高保证确认载体且未显式开启 SESSION_ONLY",
	)
}

func tierStrength(t nervv1.PresenceTier) int {
	switch t {
	case nervv1.PresenceTier_PRESENCE_TIER_VERIFIED:
		return 3
	case nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND:
		return 2
	case nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY:
		return 1
	default:
		return 0
	}
}

// VerifyPresence 校验人类物理在场证明是否满足卡片声明的动作下限、挑战绑定与密码学签名。
func (v *Verifier) VerifyPresence(card *nervv1.PendingConfirmationCard, proof *nervv1.PresenceProof, now time.Time) error {
	if card == nil || proof == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "确认卡与在场证明均不能为空")
	}
	if card.GetOwnerId() == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "确认卡缺少 owner_id")
	}
	if card.GetExpiresAt() == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "确认卡缺少强制过期时间 expires_at")
	}
	if now.After(card.GetExpiresAt().AsTime()) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "确认卡已过期，拒绝迟到签字")
	}
	if len(card.GetNonce()) == 0 || subtle.ConstantTimeCompare(proof.GetChallengeNonce(), card.GetNonce()) != 1 {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "在场证明 challenge_nonce 与卡片不匹配")
	}
	if len(card.GetActionDigest()) != sha256.Size || subtle.ConstantTimeCompare(proof.GetActionDigest(), card.GetActionDigest()) != 1 {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "在场证明 action_digest 与卡片不匹配")
	}
	if proof.GetSignedAt() != nil {
		signedAt := proof.GetSignedAt().AsTime()
		if signedAt.After(card.GetExpiresAt().AsTime()) {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "签字时间晚于卡片过期时间")
		}
		if card.GetCreatedAt() != nil && signedAt.Before(card.GetCreatedAt().AsTime().Add(-5*time.Second)) {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "签字时间早于卡片创建时间")
		}
	}

	crossOwner := IsCrossOwnerCard(card)

	// 跨 Owner 动作永久禁止 SESSION_ONLY（无论卡片声明或本地配置如何）
	if crossOwner && proof.GetTier() == nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "跨 Owner 主权动作永久禁止降级为 SESSION_ONLY")
	}

	// 计算不可弱化的最低在场等级下限
	minTier := card.GetRequiredPresence()
	if crossOwner {
		if !v.cfg.AllowHeadscaleDeviceBoundFallback {
			minTier = nervv1.PresenceTier_PRESENCE_TIER_VERIFIED
		} else if tierStrength(minTier) < tierStrength(nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND) {
			minTier = nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND
		}
	} else if minTier == nervv1.PresenceTier_PRESENCE_TIER_UNSPECIFIED {
		minTier = nervv1.PresenceTier_PRESENCE_TIER_VERIFIED
	}

	if tierStrength(proof.GetTier()) == 0 || tierStrength(proof.GetTier()) < tierStrength(minTier) {
		return spi.NewError(
			nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			"在场等级不足：要求至少 %s，实际提交 %s",
			minTier.String(),
			proof.GetTier().String(),
		)
	}

	switch proof.GetTier() {
	case nervv1.PresenceTier_PRESENCE_TIER_VERIFIED:
		return v.verifyWebAuthn(card, proof)
	case nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND:
		if crossOwner && !v.cfg.AllowHeadscaleDeviceBoundFallback {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "跨 Owner 动作未启用私有 Headscale DEVICE_BOUND 回退，强制要求 VERIFIED")
		}
		return v.verifyDeviceBound(card, proof)
	case nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY:
		return v.verifySessionOnly(card, proof)
	default:
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "未知在场等级：%v", proof.GetTier())
	}
}

type webAuthnClientData struct {
	Type      string `json:"type"`
	Challenge string `json:"challenge"`
	Origin    string `json:"origin"`
}

func (v *Verifier) verifyWebAuthn(card *nervv1.PendingConfirmationCard, proof *nervv1.PresenceProof) error {
	if len(proof.GetWebauthnClientDataJson()) == 0 || len(proof.GetWebauthnAuthenticatorData()) < 37 || len(proof.GetWebauthnSignature()) == 0 {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "VERIFIED WebAuthn 断言字段不完整")
	}

	var cd webAuthnClientData
	if err := json.Unmarshal(proof.GetWebauthnClientDataJson(), &cd); err != nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "解析 WebAuthn clientDataJSON 失败: %v", err)
	}
	if cd.Type != "webauthn.get" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "WebAuthn clientData.type 必须为 webauthn.get，实际 %q", cd.Type)
	}
	if proof.GetWebauthnOrigin() != "" && proof.GetWebauthnOrigin() != cd.Origin {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "WebAuthn origin 字段与 clientDataJSON 不一致")
	}
	if !isTrustedWebAuthnOrigin(cd.Origin) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "WebAuthn origin 必须为非 localhost 的公信 HTTPS 源：%q", cd.Origin)
	}
	if len(v.cfg.AllowedWebAuthnOrigins) == 0 || !slices.Contains(v.cfg.AllowedWebAuthnOrigins, cd.Origin) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "WebAuthn origin 不在权威白名单中：%q", cd.Origin)
	}

	gotChallenge, err := base64.RawURLEncoding.DecodeString(cd.Challenge)
	if err != nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "WebAuthn challenge Base64URL 解码失败: %v", err)
	}
	expectedChallenge := PresenceSignPayload(card.GetActionDigest(), card.GetNonce())
	if subtle.ConstantTimeCompare(gotChallenge, expectedChallenge) != 1 {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "WebAuthn challenge 未绑定当前卡片 action_digest 与 nonce")
	}

	authData := proof.GetWebauthnAuthenticatorData()
	flags := authData[32]
	const (
		flagUP = 0x01 // User Present
		flagUV = 0x04 // User Verified (userVerification: required)
	)
	if flags&flagUP == 0 || flags&flagUV == 0 {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "WebAuthn 断言未满足 UP+UV（userVerification=required）标志，flags=0x%02x", flags)
	}
	_ = binary.BigEndian.Uint32(authData[33:37]) // signCount 已校验长度边界

	u, err := url.Parse(cd.Origin)
	if err != nil || u.Hostname() == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "非法 WebAuthn origin 主机名")
	}
	expectedRPID := v.cfg.ExpectedRPID
	if expectedRPID == "" {
		expectedRPID = u.Hostname()
	}

	creds := v.cfg.Dynamic.WebAuthnCredentialsForOwner(v.cfg.WebAuthnCredentials, card.GetOwnerId())
	if len(creds) == 0 {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "主权者 %q 未登记任何 WebAuthn 认证器公钥", card.GetOwnerId())
	}

	cdHash := sha256.Sum256(proof.GetWebauthnClientDataJson())
	signedData := make([]byte, 0, len(authData)+len(cdHash))
	signedData = append(signedData, authData...)
	signedData = append(signedData, cdHash[:]...)
	signedDigest := sha256.Sum256(signedData)

	for _, cred := range creds {
		if cred.Revoked || cred.PublicKey == nil {
			continue
		}
		rpID := cred.RPID
		if rpID == "" {
			rpID = expectedRPID
		}
		rpHash := sha256.Sum256([]byte(rpID))
		if subtle.ConstantTimeCompare(authData[:32], rpHash[:]) != 1 {
			continue
		}
		switch pub := cred.PublicKey.(type) {
		case *ecdsa.PublicKey:
			if pub.Curve == elliptic.P256() && ecdsa.VerifyASN1(pub, signedDigest[:], proof.GetWebauthnSignature()) {
				return nil
			}
		case ed25519.PublicKey:
			if len(pub) == ed25519.PublicKeySize && ed25519.Verify(pub, signedData, proof.GetWebauthnSignature()) {
				return nil
			}
		}
	}

	return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "WebAuthn 签名或 rpIdHash 校验失败")
}

func (v *Verifier) verifyDeviceBound(card *nervv1.PendingConfirmationCard, proof *nervv1.PresenceProof) error {
	if proof.GetDeviceId() == "" || len(proof.GetDeviceSignature()) != ed25519.SignatureSize {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "DEVICE_BOUND 缺少 device_id 或合法 64 字节 Ed25519 签名")
	}
	dev, ok := v.cfg.Dynamic.LookupDevice(v.cfg.EnrolledDevices, proof.GetDeviceId())
	if !ok || dev.Revoked || len(dev.PublicKey) != ed25519.PublicKeySize {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "签名设备 %q 未登记或已吊销", proof.GetDeviceId())
	}
	if dev.OwnerID != card.GetOwnerId() {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "设备归属 %q 与卡片主权者 %q 不匹配，拒绝跨主权代签", dev.OwnerID, card.GetOwnerId())
	}
	// 独立可信设备隔离：若设备登记了物理节点 ID，禁止被调度的同一工作节点为自身原生弹窗签字
	if dev.NodeID != "" && card.GetRequestKey() != nil && dev.NodeID == card.GetRequestKey().GetNodeId() {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "DEVICE_BOUND 必须由独立于受管工作节点 %q 的另一台已登记设备签出", dev.NodeID)
	}
	payload := PresenceSignPayload(card.GetActionDigest(), card.GetNonce())
	if !ed25519.Verify(dev.PublicKey, payload, proof.GetDeviceSignature()) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "DEVICE_BOUND Ed25519 签名校验失败")
	}
	return nil
}

func (v *Verifier) verifySessionOnly(card *nervv1.PendingConfirmationCard, proof *nervv1.PresenceProof) error {
	if IsCrossOwnerCard(card) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "跨 Owner 动作永久禁止 SESSION_ONLY")
	}
	if !v.cfg.AllowSessionOnly {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "未在初始化时显式启用同主权 SESSION_ONLY 降级，拒绝放行")
	}
	if proof.GetSessionTokenId() == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "SESSION_ONLY 缺少 session_token_id")
	}
	if v.cfg.SessionValidator != nil && !v.cfg.SessionValidator(card.GetOwnerId(), proof.GetSessionTokenId()) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "SESSION_ONLY 会话令牌无效或归属不匹配")
	}
	return nil
}

// IsTrustedWebAuthnOrigin 校验 origin 是否为非 localhost / 非回环 IP 的公信 HTTPS 源。
func IsTrustedWebAuthnOrigin(origin string) bool {
	return isTrustedWebAuthnOrigin(origin)
}

func isTrustedWebAuthnOrigin(origin string) bool {
	u, err := url.Parse(origin)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return false
	}
	host := strings.ToLower(u.Hostname())
	if host == "" || host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return false
	}
	if ip := net.ParseIP(host); ip != nil && (ip.IsLoopback() || ip.IsUnspecified()) {
		return false
	}
	return true
}
