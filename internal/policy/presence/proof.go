package presence

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

const (
	// ProofKindAttenuatedCapV1 内置 Wave 3 基于 Ed25519 签名衰减链的可证伪能力证明类型。
	ProofKindAttenuatedCapV1 = "nerv.attenuated_cap.v1"
	// ProofKindEd25519GrantV1 对应枚举 PROOF_KIND_ED25519_GRANT 的规范证明类型名。
	ProofKindEd25519GrantV1 = "nerv.ed25519_grant.v1"
	// ProofKindMTLSSignedIntentV1 对应枚举 PROOF_KIND_MTLS_SIGNED_INTENT 的规范证明类型名。
	ProofKindMTLSSignedIntentV1 = "nerv.mtls_signed_intent.v1"
	// ProofKindSpiffeJWTV1 对应枚举 PROOF_KIND_SPIFFE_JWT 的规范证明类型名。
	ProofKindSpiffeJWTV1 = "nerv.spiffe_jwt.v1"

	// MaxAttenuationHops 限制最大衰减跳数，防止恶意超长链消耗 CPU。
	MaxAttenuationHops = 16

	domainCapRootV1   = "nerv.attenuated_cap.root.v1\x00"
	domainCapAttenV1  = "nerv.attenuated_cap.atten.v1\x00"
	domainCapOpBindV1 = "nerv.attenuated_cap.op_bind.v1\x00"
)

// ProofVerifyRequest 封装传递给可插拔 ProofVerifier 的不可变上下文（零存储、零 I/O）。
type ProofVerifyRequest struct {
	Snapshot   *spi.PolicyStateSnapshot
	Envelope   *nervv1.CanonicalEnvelope
	ProofKind  string
	ProofBytes []byte
	Now        time.Time
}

// ProofVerifier 定义按 proof_kind 可插拔注册的能力证明校验器接口。
type ProofVerifier interface {
	VerifyProof(req ProofVerifyRequest) error
}

// ProofVerifierFunc 允许用纯函数实现 ProofVerifier。
type ProofVerifierFunc func(req ProofVerifyRequest) error

// VerifyProof 调用底层校验函数。
func (f ProofVerifierFunc) VerifyProof(req ProofVerifyRequest) error {
	return f(req)
}

// ProofVerifierRegistry 维护按 string proof_kind 分派的可插拔校验器注册表（线程安全）。
// 对任意非空但未注册的未知 proof_kind 默认严格 fail-closed 拒收（ERROR_CODE_AUTH_DENIED）。
type ProofVerifierRegistry struct {
	mu        sync.RWMutex
	verifiers map[string]ProofVerifier
}

// NewProofVerifierRegistry 创建可插拔能力证明注册表；若提供根公钥表则自动注册内置 nerv.attenuated_cap.v1 校验器。
func NewProofVerifierRegistry(rootKeys map[string]RootCapKey) *ProofVerifierRegistry {
	r := &ProofVerifierRegistry{
		verifiers: make(map[string]ProofVerifier),
	}
	r.verifiers[ProofKindAttenuatedCapV1] = NewAttenuatedCapVerifier(rootKeys)
	return r
}

// Register 按非空 proof_kind 注册或替换校验器。
func (r *ProofVerifierRegistry) Register(proofKind string, v ProofVerifier) error {
	kind := strings.TrimSpace(proofKind)
	if kind == "" || v == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "proof_kind 与 ProofVerifier 均不能为空")
	}
	r.mu.Lock()
	r.verifiers[kind] = v
	r.mu.Unlock()
	return nil
}

// Verify 按显式字符串 proof_kind 分派验签；对任何非空未知 proof_kind 严格 fail-closed 拒收。
func (r *ProofVerifierRegistry) Verify(proofKind string, req ProofVerifyRequest) error {
	kind := strings.TrimSpace(proofKind)
	if kind == "" {
		if len(req.ProofBytes) == 0 {
			return nil
		}
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "携带非空 proof_bytes 但缺少 proof_kind")
	}
	if len(req.ProofBytes) == 0 {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "proof_kind %q 的 proof_bytes 不能为空", kind)
	}
	r.mu.RLock()
	v, ok := r.verifiers[kind]
	r.mu.RUnlock()
	if !ok || v == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "未知或未启用的能力证明类型 proof_kind=%q，严格 fail-closed 拒收", kind)
	}
	req.ProofKind = kind
	return v.VerifyProof(req)
}

// VerifyEnvelope 检查 CanonicalEnvelope 上的 proof_kind 与 proof_bytes 钩子：
// - 若 ProofKind == UNSPECIFIED 且 ProofBytes 为空，则保持既有路径零回归放行；
// - 只要任一非空，则解析规范 proof_kind 并强制经注册表验签，任何未知类型或验签失败一律 fail-closed 拒收。
func (r *ProofVerifierRegistry) VerifyEnvelope(snapshot *spi.PolicyStateSnapshot, env *nervv1.CanonicalEnvelope, now time.Time) error {
	if env == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "envelope 不能为空")
	}
	enumKind := env.GetProofKind()
	proofBytes := env.GetProofBytes()
	if enumKind == nervv1.ProofKind_PROOF_KIND_UNSPECIFIED && len(proofBytes) == 0 {
		return nil
	}

	kind, err := ResolveEnvelopeProofKind(enumKind, proofBytes)
	if err != nil {
		return err
	}
	return r.Verify(kind, ProofVerifyRequest{
		Snapshot:   snapshot,
		Envelope:   env,
		ProofKind:  kind,
		ProofBytes: proofBytes,
		Now:        now,
	})
}

type proofKindHeader struct {
	ProofKind string `json:"proof_kind"`
}

// ResolveEnvelopeProofKind 将冻结的 CanonicalEnvelope.proof_kind 枚举与 proof_bytes 自描述头解析为注册表字符串键。
func ResolveEnvelopeProofKind(enumKind nervv1.ProofKind, proofBytes []byte) (string, error) {
	var headerKind string
	if len(proofBytes) > 0 {
		var hdr proofKindHeader
		if json.Unmarshal(proofBytes, &hdr) == nil {
			headerKind = strings.TrimSpace(hdr.ProofKind)
		}
	}

	switch enumKind {
	case nervv1.ProofKind_PROOF_KIND_UNSPECIFIED:
		if len(proofBytes) == 0 {
			return "", nil
		}
		if headerKind == "" {
			return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "携带非空 proof_bytes 但未声明有效 proof_kind")
		}
		return headerKind, nil
	case nervv1.ProofKind_PROOF_KIND_BISCUIT_V3:
		if headerKind != "" && headerKind != ProofKindAttenuatedCapV1 {
			return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "proof_bytes 内声明 proof_kind=%q 与信封 PROOF_KIND_BISCUIT_V3 不匹配", headerKind)
		}
		return ProofKindAttenuatedCapV1, nil
	case nervv1.ProofKind_PROOF_KIND_ED25519_GRANT:
		if headerKind != "" && headerKind != ProofKindEd25519GrantV1 {
			return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "proof_bytes 内声明 proof_kind=%q 与信封 PROOF_KIND_ED25519_GRANT 不匹配", headerKind)
		}
		return ProofKindEd25519GrantV1, nil
	case nervv1.ProofKind_PROOF_KIND_MTLS_SIGNED_INTENT:
		if headerKind != "" && headerKind != ProofKindMTLSSignedIntentV1 {
			return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "proof_bytes 内声明 proof_kind=%q 与信封 PROOF_KIND_MTLS_SIGNED_INTENT 不匹配", headerKind)
		}
		return ProofKindMTLSSignedIntentV1, nil
	case nervv1.ProofKind_PROOF_KIND_SPIFFE_JWT:
		if headerKind != "" && headerKind != ProofKindSpiffeJWTV1 {
			return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "proof_bytes 内声明 proof_kind=%q 与信封 PROOF_KIND_SPIFFE_JWT 不匹配", headerKind)
		}
		return ProofKindSpiffeJWTV1, nil
	default:
		return fmt.Sprintf("nerv.unknown_enum.%d", int32(enumKind)), nil
	}
}

// RootCapKey 表示受信任的权威能力根签名公钥（不可变内存配置，零存储）。
type RootCapKey struct {
	KeyID       string
	AuthorityID string
	PublicKey   ed25519.PublicKey
	Revoked     bool
}

// CapScope 定义能力证明单跳的最小权限边界；子跳只能向更窄方向衰减，绝不可放宽。
type CapScope struct {
	AuthorityID         string   `json:"authority_id"`
	OwnerID             string   `json:"owner_id"`
	MinAuthEpoch        uint64   `json:"min_auth_epoch"`
	AllowedStreams      []string `json:"allowed_streams"`
	AllowedPayloadTypes []string `json:"allowed_payload_types"`
	AllowedSubjects     []string `json:"allowed_subjects,omitempty"`
	AllowedOpID         string   `json:"allowed_op_id,omitempty"`
	ExpiresAtUnixNs     int64    `json:"expires_at_unix_ns"`
}

// CapBlock 表示 Ed25519 签名衰减链中的单个块（HopIndex=0 为权威根块，HopIndex>=1 为离线衰减块）。
type CapBlock struct {
	HopIndex      uint32   `json:"hop_index"`
	IssuerKeyID   string   `json:"issuer_key_id,omitempty"`
	Scope         CapScope `json:"scope"`
	NextPublicKey []byte   `json:"next_public_key"`
	Signature     []byte   `json:"signature"`
}

// AttenuatedCapToken 是内置 proof_kind="nerv.attenuated_cap.v1" 的可证伪多跳衰减能力证明载荷。
type AttenuatedCapToken struct {
	ProofKind           string     `json:"proof_kind"`
	Blocks              []CapBlock `json:"blocks"`
	OperationBindingSig []byte     `json:"operation_binding_sig"`
}

// AttenuatedCapVerifier 实现 nerv.attenuated_cap.v1 多跳 Ed25519 衰减链校验器。
type AttenuatedCapVerifier struct {
	rootKeys map[string]RootCapKey
}

// NewAttenuatedCapVerifier 创建内置可衰减能力证明校验器。
func NewAttenuatedCapVerifier(rootKeys map[string]RootCapKey) *AttenuatedCapVerifier {
	cp := make(map[string]RootCapKey, len(rootKeys))
	for k, v := range rootKeys {
		v.PublicKey = slices.Clone(v.PublicKey)
		cp[k] = v
	}
	return &AttenuatedCapVerifier{rootKeys: cp}
}

// IssueAttenuatedCap 使用权威根私钥签发第 0 跳根能力令牌，并返回持有人用于离线衰减或绑定操作的下一跳私钥。
func IssueAttenuatedCap(keyID string, rootPriv ed25519.PrivateKey, scope CapScope, nextPub ed25519.PublicKey) (*AttenuatedCapToken, error) {
	if keyID == "" || len(rootPriv) != ed25519.PrivateKeySize || len(nextPub) != ed25519.PublicKeySize {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "签发根能力令牌缺少合法 keyID、rootPriv 或 nextPub")
	}
	if err := validateBaseCapScope(scope); err != nil {
		return nil, err
	}
	blk := CapBlock{
		HopIndex:      0,
		IssuerKeyID:   keyID,
		Scope:         normalizeCapScope(scope),
		NextPublicKey: slices.Clone(nextPub),
	}
	msg := rootBlockSignMessage(blk)
	blk.Signature = ed25519.Sign(rootPriv, msg)
	return &AttenuatedCapToken{
		ProofKind: ProofKindAttenuatedCapV1,
		Blocks:    []CapBlock{blk},
	}, nil
}

// AttenuateCap 在不持有根私钥的情况下，使用上一跳私钥离线追加单向收窄的衰减块。
func AttenuateCap(parent *AttenuatedCapToken, prevHolderPriv ed25519.PrivateKey, narrowedScope CapScope, nextPub ed25519.PublicKey) (*AttenuatedCapToken, error) {
	if parent == nil || len(parent.Blocks) == 0 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "父能力令牌不能为空")
	}
	if len(parent.Blocks) >= MaxAttenuationHops {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "能力令牌衰减跳数已达上限 %d", MaxAttenuationHops)
	}
	if len(prevHolderPriv) != ed25519.PrivateKeySize || len(nextPub) != ed25519.PublicKeySize {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "衰减能力令牌缺少合法 Ed25519 密钥")
	}
	prevBlock := parent.Blocks[len(parent.Blocks)-1]
	prevPub := prevHolderPriv.Public().(ed25519.PublicKey)
	if subtle.ConstantTimeCompare(prevPub, prevBlock.NextPublicKey) != 1 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "持有人私钥与父块 next_public_key 不匹配")
	}
	if err := validateScopeNarrowing(prevBlock.Scope, narrowedScope); err != nil {
		return nil, err
	}
	prevDigest, err := chainTailDigest(parent.Blocks)
	if err != nil {
		return nil, err
	}
	child := CapBlock{
		HopIndex:      uint32(len(parent.Blocks)),
		Scope:         normalizeCapScope(narrowedScope),
		NextPublicKey: slices.Clone(nextPub),
	}
	child.Signature = ed25519.Sign(prevHolderPriv, attenBlockSignMessage(prevDigest, child))

	out := &AttenuatedCapToken{
		ProofKind: ProofKindAttenuatedCapV1,
		Blocks:    make([]CapBlock, len(parent.Blocks)+1),
	}
	for i, b := range parent.Blocks {
		out.Blocks[i] = cloneCapBlock(b)
	}
	out.Blocks[len(parent.Blocks)] = child
	return out, nil
}

// BindAttenuatedCapToEnvelope 使用链尾持有人私钥将能力令牌密码学绑定到目标 CanonicalEnvelope 的规范 intent_digest，并编码为 proof_bytes。
func BindAttenuatedCapToEnvelope(token *AttenuatedCapToken, tailHolderPriv ed25519.PrivateKey, env *nervv1.CanonicalEnvelope) ([]byte, error) {
	if token == nil || len(token.Blocks) == 0 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "能力令牌不能为空")
	}
	if len(tailHolderPriv) != ed25519.PrivateKeySize {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "链尾持有人私钥长度非法")
	}
	intentDigest, err := spi.ComputeIntentDigest(env)
	if err != nil {
		return nil, err
	}
	tailDigest, err := chainTailDigest(token.Blocks)
	if err != nil {
		return nil, err
	}
	tailBlock := token.Blocks[len(token.Blocks)-1]
	pub := tailHolderPriv.Public().(ed25519.PublicKey)
	if subtle.ConstantTimeCompare(pub, tailBlock.NextPublicKey) != 1 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "绑定操作的私钥与衰减链尾 next_public_key 不匹配")
	}

	bound := &AttenuatedCapToken{
		ProofKind:           ProofKindAttenuatedCapV1,
		Blocks:              make([]CapBlock, len(token.Blocks)),
		OperationBindingSig: ed25519.Sign(tailHolderPriv, opBindSignMessage(tailDigest, intentDigest, env.GetOpId())),
	}
	for i, b := range token.Blocks {
		bound.Blocks[i] = cloneCapBlock(b)
	}
	return json.Marshal(bound)
}

// VerifyProof 完整核验 nerv.attenuated_cap.v1 令牌：
// 1) 校验根权威公钥与第 0 跳 Ed25519 签名；
// 2) 逐跳校验衰减块链式摘要签名、严禁放宽任意作用域维度、严禁延期；
// 3) 校验链尾私钥对当前 CanonicalEnvelope 规范 intent_digest 的操作绑定签名（防跨操作重放与截断去尾）；
// 4) 校验最终生效边界覆盖当前快照、权威域、主权者、未撤权代次、流目标、载荷类型、主体与 op_id，且未过期。
func (v *AttenuatedCapVerifier) VerifyProof(req ProofVerifyRequest) error {
	if req.Envelope == nil || req.Snapshot == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "能力证明校验缺少快照或意图信封")
	}
	var tok AttenuatedCapToken
	if err := json.Unmarshal(req.ProofBytes, &tok); err != nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "解析 nerv.attenuated_cap.v1 能力证明失败: %v", err)
	}
	if tok.ProofKind != ProofKindAttenuatedCapV1 {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "能力证明 proof_kind 非法: %q", tok.ProofKind)
	}
	if len(tok.Blocks) == 0 || len(tok.Blocks) > MaxAttenuationHops {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "能力证明衰减链块数非法: %d", len(tok.Blocks))
	}
	if len(tok.OperationBindingSig) != ed25519.SignatureSize {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "能力证明缺少合法 64 字节操作绑定签名")
	}

	// 1. 核验根块（HopIndex=0）及权威根公钥
	root := tok.Blocks[0]
	if root.HopIndex != 0 || root.IssuerKeyID == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "能力证明根块缺少 hop_index=0 或 issuer_key_id")
	}
	if len(root.NextPublicKey) != ed25519.PublicKeySize || len(root.Signature) != ed25519.SignatureSize {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "能力证明根块密钥或签名长度非法")
	}
	if err := validateBaseCapScope(root.Scope); err != nil {
		return err
	}
	rootKey, ok := v.rootKeys[root.IssuerKeyID]
	if !ok || rootKey.Revoked || len(rootKey.PublicKey) != ed25519.PublicKeySize {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "能力证明根密钥 %q 未登记或已吊销", root.IssuerKeyID)
	}
	if rootKey.AuthorityID != "" && rootKey.AuthorityID != root.Scope.AuthorityID {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "能力证明根密钥归属权威 %q 与令牌权威 %q 不一致", rootKey.AuthorityID, root.Scope.AuthorityID)
	}
	if !ed25519.Verify(rootKey.PublicKey, rootBlockSignMessage(root), root.Signature) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "能力证明根块 Ed25519 签名校验失败")
	}

	prevDigest := blockChainDigest(nil, root)
	prevBlock := root

	// 2. 逐跳核验衰减块：连续跳号、单向收窄不变量与链式 Ed25519 签名
	for i := 1; i < len(tok.Blocks); i++ {
		blk := tok.Blocks[i]
		if blk.HopIndex != uint32(i) {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "衰减块跳号不连续：期望 %d，实际 %d", i, blk.HopIndex)
		}
		if blk.IssuerKeyID != "" {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "非根衰减块 #%d 禁止声明 issuer_key_id", i)
		}
		if len(blk.NextPublicKey) != ed25519.PublicKeySize || len(blk.Signature) != ed25519.SignatureSize {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "衰减块 #%d 密钥或签名长度非法", i)
		}
		if err := validateScopeNarrowing(prevBlock.Scope, blk.Scope); err != nil {
			return err
		}
		if !ed25519.Verify(prevBlock.NextPublicKey, attenBlockSignMessage(prevDigest, blk), blk.Signature) {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "衰减块 #%d Ed25519 链式签名校验失败", i)
		}
		prevDigest = blockChainDigest(prevDigest, blk)
		prevBlock = blk
	}

	// 3. 核验链尾操作绑定签名（重算规范 intent_digest 并同时绑定 op_id，防跨操作与跨 op_id 重放）
	intentDigest, err := spi.ComputeIntentDigest(req.Envelope)
	if err != nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "计算意图规范摘要失败: %v", err)
	}
	if len(req.Envelope.GetIntentDigest()) > 0 && subtle.ConstantTimeCompare(req.Envelope.GetIntentDigest(), intentDigest) != 1 {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "信封 intent_digest 与规范语义摘要不一致")
	}
	if !ed25519.Verify(prevBlock.NextPublicKey, opBindSignMessage(prevDigest, intentDigest, req.Envelope.GetOpId()), tok.OperationBindingSig) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "能力证明操作绑定签名（operation_binding_sig）校验失败")
	}

	// 4. 核验最终收窄后的有效作用域覆盖当前请求、未过期且未落后于撤权代次
	eff := prevBlock.Scope
	if req.Now.After(time.Unix(0, eff.ExpiresAtUnixNs)) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "能力证明已过期")
	}
	if req.Snapshot.AuthorityID != "" && eff.AuthorityID != req.Snapshot.AuthorityID {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "能力证明权威域 %q 与目标权威 %q 不匹配", eff.AuthorityID, req.Snapshot.AuthorityID)
	}
	if req.Envelope.GetAuthorityId() != eff.AuthorityID {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "能力证明权威域与信封 authority_id 不匹配")
	}
	if req.Envelope.GetPrincipal() == nil || req.Envelope.GetPrincipal().GetOwnerId() != eff.OwnerID {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "能力证明 owner_id 与调用主体归属不匹配")
	}
	if req.Envelope.GetAuthEpoch() < eff.MinAuthEpoch {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE, "信封 auth_epoch 低于能力证明要求的 min_auth_epoch")
	}
	if req.Snapshot.PeerAuthEpochs != nil {
		if curEpoch, tracked := req.Snapshot.PeerAuthEpochs[eff.OwnerID]; tracked && eff.MinAuthEpoch < curEpoch {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE, "能力证明 min_auth_epoch=%d 已落后于撤权配对代 %d", eff.MinAuthEpoch, curEpoch)
		}
	}

	streamDesc := CanonicalStreamDescriptor(req.Envelope.GetTargetStream())
	if !matchesAllowlist(eff.AllowedStreams, streamDesc) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "目标流 %q 超出能力证明允许的 allowed_streams 范围", streamDesc)
	}
	if !matchesAllowlist(eff.AllowedPayloadTypes, req.Envelope.GetPayloadType()) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "操作载荷类型 %q 超出能力证明允许的 allowed_payload_types 范围", req.Envelope.GetPayloadType())
	}
	if len(eff.AllowedSubjects) > 0 && !slices.Contains(eff.AllowedSubjects, req.Envelope.GetPrincipal().GetSubjectId()) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "主体 %q 不在能力证明 allowed_subjects 范围内", req.Envelope.GetPrincipal().GetSubjectId())
	}
	if eff.AllowedOpID != "" && req.Envelope.GetOpId() != eff.AllowedOpID {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "操作 op_id %q 与能力证明钉扎的 allowed_op_id %q 不匹配", req.Envelope.GetOpId(), eff.AllowedOpID)
	}

	return nil
}

// CanonicalStreamDescriptor 返回用于能力证明边界匹配的稳定流描述符（不含易变 home_epoch）。
func CanonicalStreamDescriptor(sk *nervv1.StreamKey) string {
	if sk == nil {
		return ""
	}
	switch sk.GetScopeKind() {
	case nervv1.ScopeKind_SCOPE_KIND_SWARM:
		return "swarm:" + sk.GetScopeId()
	case nervv1.ScopeKind_SCOPE_KIND_ROOM:
		return "room:" + sk.GetScopeId()
	case nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT:
		return "forum_project:" + sk.GetScopeId()
	case nervv1.ScopeKind_SCOPE_KIND_FORUM_GLOBAL:
		return "forum_global:" + sk.GetScopeId()
	default:
		return ""
	}
}

func validateBaseCapScope(s CapScope) error {
	if s.AuthorityID == "" || s.OwnerID == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "能力证明缺少 authority_id 或 owner_id")
	}
	if s.ExpiresAtUnixNs <= 0 {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "能力证明必须设置合法 expires_at_unix_ns")
	}
	if len(s.AllowedStreams) == 0 || len(s.AllowedPayloadTypes) == 0 {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "能力证明必须声明非空 allowed_streams 与 allowed_payload_types")
	}
	for _, st := range s.AllowedStreams {
		trimmed := strings.TrimSpace(st)
		if trimmed == "" || trimmed == ":*" {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "allowed_streams 含非法空项或空前缀通配符")
		}
	}
	for _, pt := range s.AllowedPayloadTypes {
		trimmed := strings.TrimSpace(pt)
		if trimmed == "" || trimmed == ":*" {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "allowed_payload_types 含非法空项或空前缀通配符")
		}
	}
	for _, sub := range s.AllowedSubjects {
		if strings.TrimSpace(sub) == "" {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "allowed_subjects 不得含空项")
		}
	}
	return nil
}

// validateScopeNarrowing 强制单向衰减不变量：子块所有维度只能保持或收窄，绝不可放宽。
func validateScopeNarrowing(parent, child CapScope) error {
	if err := validateBaseCapScope(child); err != nil {
		return err
	}
	if child.AuthorityID != parent.AuthorityID {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "衰减块禁止修改 authority_id")
	}
	if child.OwnerID != parent.OwnerID {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "衰减块禁止修改 owner_id")
	}
	if child.MinAuthEpoch < parent.MinAuthEpoch {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "衰减块禁止降低 min_auth_epoch（%d < %d）", child.MinAuthEpoch, parent.MinAuthEpoch)
	}
	if child.ExpiresAtUnixNs > parent.ExpiresAtUnixNs {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "衰减块禁止延长过期时间 expires_at_unix_ns")
	}
	if !isAllowlistSubset(parent.AllowedStreams, child.AllowedStreams) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "衰减块试图放宽 allowed_streams 作用域")
	}
	if !isAllowlistSubset(parent.AllowedPayloadTypes, child.AllowedPayloadTypes) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "衰减块试图放宽 allowed_payload_types 操作集")
	}
	if len(parent.AllowedSubjects) > 0 {
		if len(child.AllowedSubjects) == 0 {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "衰减块禁止移除父块已限定的 allowed_subjects")
		}
		for _, sub := range child.AllowedSubjects {
			if !slices.Contains(parent.AllowedSubjects, sub) {
				return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "衰减块试图引入父块未授权主体 %q", sub)
			}
		}
	}
	if parent.AllowedOpID != "" && child.AllowedOpID != parent.AllowedOpID {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "衰减块禁止解除或篡改父块已钉扎的 allowed_op_id")
	}
	return nil
}

func matchesAllowlist(allowlist []string, target string) bool {
	if target == "" {
		return false
	}
	for _, pat := range allowlist {
		if pat == "*" || pat == target {
			return true
		}
		if prefix, ok := strings.CutSuffix(pat, ":*"); ok && strings.HasPrefix(target, prefix+":") {
			return true
		}
	}
	return false
}

func isAllowlistSubset(parent, child []string) bool {
	if len(child) == 0 {
		return false
	}
	parentHasWildcard := slices.Contains(parent, "*")
	for _, c := range child {
		if c == "*" {
			if !parentHasWildcard {
				return false
			}
			continue
		}
		if prefix, ok := strings.CutSuffix(c, ":*"); ok {
			if !parentHasWildcard && !slices.Contains(parent, prefix+":*") {
				return false
			}
			continue
		}
		if !matchesAllowlist(parent, c) {
			return false
		}
	}
	return true
}

func normalizeCapScope(s CapScope) CapScope {
	out := s
	out.AllowedStreams = slices.Clone(s.AllowedStreams)
	slices.Sort(out.AllowedStreams)
	out.AllowedPayloadTypes = slices.Clone(s.AllowedPayloadTypes)
	slices.Sort(out.AllowedPayloadTypes)
	out.AllowedSubjects = slices.Clone(s.AllowedSubjects)
	slices.Sort(out.AllowedSubjects)
	return out
}

func cloneCapBlock(b CapBlock) CapBlock {
	return CapBlock{
		HopIndex:      b.HopIndex,
		IssuerKeyID:   b.IssuerKeyID,
		Scope:         normalizeCapScope(b.Scope),
		NextPublicKey: slices.Clone(b.NextPublicKey),
		Signature:     slices.Clone(b.Signature),
	}
}

func encodeBlockBody(b *bytes.Buffer, blk CapBlock) {
	writeU32Buf(b, blk.HopIndex)
	writeStrBuf(b, blk.IssuerKeyID)
	writeStrBuf(b, blk.Scope.AuthorityID)
	writeStrBuf(b, blk.Scope.OwnerID)
	writeU64Buf(b, blk.Scope.MinAuthEpoch)
	writeSortedStringsBuf(b, blk.Scope.AllowedStreams)
	writeSortedStringsBuf(b, blk.Scope.AllowedPayloadTypes)
	writeSortedStringsBuf(b, blk.Scope.AllowedSubjects)
	writeStrBuf(b, blk.Scope.AllowedOpID)
	writeU64Buf(b, uint64(blk.Scope.ExpiresAtUnixNs))
	writeBytesBuf(b, blk.NextPublicKey)
}

func rootBlockSignMessage(blk CapBlock) []byte {
	var b bytes.Buffer
	b.WriteString(domainCapRootV1)
	encodeBlockBody(&b, blk)
	sum := sha256.Sum256(b.Bytes())
	return sum[:]
}

func attenBlockSignMessage(prevDigest []byte, blk CapBlock) []byte {
	var b bytes.Buffer
	b.WriteString(domainCapAttenV1)
	writeBytesBuf(&b, prevDigest)
	encodeBlockBody(&b, blk)
	sum := sha256.Sum256(b.Bytes())
	return sum[:]
}

func blockChainDigest(prevDigest []byte, blk CapBlock) []byte {
	var b bytes.Buffer
	b.WriteString("nerv.attenuated_cap.chain.v1\x00")
	writeBytesBuf(&b, prevDigest)
	encodeBlockBody(&b, blk)
	writeBytesBuf(&b, blk.Signature)
	sum := sha256.Sum256(b.Bytes())
	return sum[:]
}

func opBindSignMessage(tailDigest, intentDigest []byte, opID string) []byte {
	var b bytes.Buffer
	b.WriteString(domainCapOpBindV1)
	writeBytesBuf(&b, tailDigest)
	writeBytesBuf(&b, intentDigest)
	writeStrBuf(&b, opID)
	sum := sha256.Sum256(b.Bytes())
	return sum[:]
}

func chainTailDigest(blocks []CapBlock) ([]byte, error) {
	if len(blocks) == 0 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "衰减链为空")
	}
	var prev []byte
	for _, blk := range blocks {
		prev = blockChainDigest(prev, blk)
	}
	return prev, nil
}

func writeU32Buf(b *bytes.Buffer, v uint32) {
	var tmp [4]byte
	binary.BigEndian.PutUint32(tmp[:], v)
	b.Write(tmp[:])
}

func writeU64Buf(b *bytes.Buffer, v uint64) {
	var tmp [8]byte
	binary.BigEndian.PutUint64(tmp[:], v)
	b.Write(tmp[:])
}

func writeBytesBuf(b *bytes.Buffer, p []byte) {
	writeU32Buf(b, uint32(len(p)))
	b.Write(p)
}

func writeStrBuf(b *bytes.Buffer, s string) {
	writeBytesBuf(b, []byte(s))
}

func writeSortedStringsBuf(b *bytes.Buffer, ss []string) {
	cp := slices.Clone(ss)
	slices.Sort(cp)
	writeU32Buf(b, uint32(len(cp)))
	for _, s := range cp {
		writeStrBuf(b, s)
	}
}
