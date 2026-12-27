package gateway

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

const (
	// BucketAuthTokens 是 M6 内置认证令牌使用的共享 KV 桶（严禁存明文，仅按 sha256(secret) 索引）。
	BucketAuthTokens = "nerv_auth_tokens"
	// SessionCookieName 是 /auth/login 下发的 HttpOnly 会话 Cookie 名称。
	SessionCookieName = "nerv_session"

	// TokenKindBootstrap 表示管理员引导令牌（前缀 nbt_）。
	TokenKindBootstrap = "bootstrap"
	// TokenKindAPI 表示个人长期/限期 API 令牌（前缀 npt_）。
	TokenKindAPI = "api"
	// TokenKindSession 表示 /auth/login 换发的短期会话令牌（前缀 nst_）。
	TokenKindSession = "session"

	authMetaHasTokensKey = "_meta_has_tokens"
)

// AuthTokenRecord 表示持久化在 nerv_auth_tokens 中的令牌元数据（绝不包含明文密钥）。
type AuthTokenRecord struct {
	TokenID       string               `json:"token_id"`
	SecretHash    string               `json:"secret_hash,omitempty"`
	Kind          string               `json:"kind"`
	Label         string               `json:"label,omitempty"`
	Issuer        string               `json:"issuer"`
	SubjectID     string               `json:"subject_id"`
	OwnerID       string               `json:"owner_id"`
	PrincipalKind nervv1.PrincipalKind `json:"principal_kind"`
	NodeID        string               `json:"node_id,omitempty"`
	CreatedAt     time.Time            `json:"created_at"`
	ExpiresAt     time.Time            `json:"expires_at,omitempty"`
	Revoked       bool                 `json:"revoked"`
	RevokedAt     time.Time            `json:"revoked_at,omitempty"`
}

// Principal 构造该令牌绑定的不可变 Principal。
func (r AuthTokenRecord) Principal() *nervv1.Principal {
	return &nervv1.Principal{
		Issuer:    r.Issuer,
		SubjectId: r.SubjectID,
		Kind:      r.PrincipalKind,
		OwnerId:   r.OwnerID,
		NodeId:    r.NodeID,
	}
}

// IsActive 检查令牌在指定时刻是否未吊销且未过期。
func (r AuthTokenRecord) IsActive(now time.Time) bool {
	if r.Revoked {
		return false
	}
	if !r.ExpiresAt.IsZero() && now.After(r.ExpiresAt) {
		return false
	}
	return true
}

// CreateTokenRequest 描述签发新认证令牌的参数。
type CreateTokenRequest struct {
	Kind          string
	Label         string
	Issuer        string
	SubjectID     string
	OwnerID       string
	PrincipalKind nervv1.PrincipalKind
	NodeID        string
	TTL           time.Duration
	// FixedSecret 可选外部指定明文密钥（仅用于 --bootstrap-token / NERV_BOOTSTRAP_TOKEN）。
	FixedSecret string
}

type tokenIDPointer struct {
	SecretHash string `json:"secret_hash"`
	OwnerID    string `json:"owner_id"`
}

// TokenAuthStore 基于 spi.KVStore 实现零本地存储的开箱即用认证解析器与令牌仓库。
type TokenAuthStore struct {
	kv          spi.KVStore
	authorityID string
	nowFn       func() time.Time
}

// NewTokenAuthStore 创建基于 spi.KVStore 的认证令牌仓库。
func NewTokenAuthStore(kv spi.KVStore, authorityID string) *TokenAuthStore {
	return &TokenAuthStore{
		kv:          kv,
		authorityID: authorityID,
	}
}

// WithClock 注入自定义时钟（测试专用）。
func (s *TokenAuthStore) WithClock(fn func() time.Time) *TokenAuthStore {
	s.nowFn = fn
	return s
}

func (s *TokenAuthStore) now() time.Time {
	if s.nowFn != nil {
		return s.nowFn().UTC()
	}
	return time.Now().UTC()
}

func sha256Hex(secret string) string {
	sum := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(sum[:])
}

func authSecretKey(hashHex string) string {
	return "h_" + hashHex
}

func authTokenIDKey(tokenID string) string {
	return "id_" + tokenID
}

func authOwnerIndexKey(ownerID string) string {
	return "idx_" + base64.RawURLEncoding.EncodeToString([]byte(ownerID))
}

func tokenPrefixForKind(kind string) string {
	switch kind {
	case TokenKindBootstrap:
		return "nbt_"
	case TokenKindSession:
		return "nst_"
	default:
		return "npt_"
	}
}

func generateRandomToken(prefix string) (string, error) {
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("生成随机令牌失败: %w", err)
	}
	return prefix + base64.RawURLEncoding.EncodeToString(raw), nil
}

func generateTokenID() (string, error) {
	raw := make([]byte, 12)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("生成 token_id 失败: %w", err)
	}
	return "tok_" + hex.EncodeToString(raw), nil
}

// ExtractRequestCredential 按优先顺序从请求头提取凭据：Authorization: Bearer > Cookie: nerv_session。
// 当请求未携带任何凭据时 present=false。
func ExtractRequestCredential(r *http.Request) (secret string, source string, present bool) {
	if r == nil {
		return "", "", false
	}
	if auth := strings.TrimSpace(r.Header.Get("Authorization")); auth != "" {
		scheme, rest, ok := strings.Cut(auth, " ")
		if strings.EqualFold(scheme, "Bearer") {
			if !ok {
				return "", "bearer", true
			}
			return strings.TrimSpace(rest), "bearer", true
		}
		// 非 Bearer 的 Authorization 头视为无效凭据（fail-closed）
		return "", "authorization", true
	}
	if c, err := r.Cookie(SessionCookieName); err == nil {
		val := strings.TrimSpace(c.Value)
		if val != "" {
			return val, "cookie", true
		}
	}
	return "", "", false
}

// Resolve 实现 gateway.Config.AuthResolver：
// - 未携带凭据时返回 (nil, nil)，完整保留 UDS / LocalTrustOnly 与既有匿名单测语义；
// - 携带无效、过期或已吊销凭据时严格返回 ERROR_CODE_AUTH_DENIED。
func (s *TokenAuthStore) Resolve(r *http.Request) (*nervv1.Principal, error) {
	secret, _, present := ExtractRequestCredential(r)
	if !present {
		return nil, nil
	}
	rec, err := s.ResolveToken(r.Context(), secret)
	if err != nil {
		return nil, err
	}
	return rec.Principal(), nil
}

// ResolveToken 按明文令牌计算 sha256 哈希查询并核验有效性，返回元数据副本（不含 SecretHash）。
func (s *TokenAuthStore) ResolveToken(ctx context.Context, secret string) (*AuthTokenRecord, error) {
	if s == nil || s.kv == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "认证令牌存储未就绪")
	}
	tok := strings.TrimSpace(secret)
	if tok == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "认证凭据不能为空")
	}
	entry, err := s.kv.Get(ctx, BucketAuthTokens, authSecretKey(sha256Hex(tok)))
	if err != nil {
		if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "认证凭据无效")
		}
		return nil, err
	}
	var rec AuthTokenRecord
	if err := json.Unmarshal(entry.Value, &rec); err != nil {
		return nil, fmt.Errorf("解析认证令牌记录失败: %w", err)
	}
	if !rec.IsActive(s.now()) {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "认证凭据已过期或已吊销")
	}
	rec.SecretHash = ""
	return &rec, nil
}

// ValidateSession 供 policy.PresenceConfig.SessionValidator 注入，按 (ownerID, tokenID) 核验活跃会话/令牌。
func (s *TokenAuthStore) ValidateSession(ownerID, tokenID string) bool {
	if s == nil || s.kv == nil {
		return false
	}
	owner := strings.TrimSpace(ownerID)
	tid := strings.TrimSpace(tokenID)
	if owner == "" || tid == "" {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	ptrEntry, err := s.kv.Get(ctx, BucketAuthTokens, authTokenIDKey(tid))
	if err != nil {
		return false
	}
	var ptr tokenIDPointer
	if err := json.Unmarshal(ptrEntry.Value, &ptr); err != nil || ptr.OwnerID != owner || ptr.SecretHash == "" {
		return false
	}
	recEntry, err := s.kv.Get(ctx, BucketAuthTokens, authSecretKey(ptr.SecretHash))
	if err != nil {
		return false
	}
	var rec AuthTokenRecord
	if err := json.Unmarshal(recEntry.Value, &rec); err != nil {
		return false
	}
	return rec.OwnerID == owner && rec.IsActive(s.now())
}

// HasAnyToken 检查桶内是否已签发过任意令牌（用于 Hub 启动引导流判定）。
func (s *TokenAuthStore) HasAnyToken(ctx context.Context) (bool, error) {
	if s == nil || s.kv == nil {
		return false, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "认证令牌存储未就绪")
	}
	_, err := s.kv.Get(ctx, BucketAuthTokens, authMetaHasTokensKey)
	if err != nil {
		if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// CreateToken 签发新令牌，按 sha256(secret) 写入 KV 并返回一次性明文 secret 与元数据记录。
func (s *TokenAuthStore) CreateToken(ctx context.Context, req CreateTokenRequest) (string, AuthTokenRecord, error) {
	if s == nil || s.kv == nil {
		return "", AuthTokenRecord{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "认证令牌存储未就绪")
	}
	ownerID := strings.TrimSpace(req.OwnerID)
	subjectID := strings.TrimSpace(req.SubjectID)
	if ownerID == "" {
		ownerID = subjectID
	}
	if subjectID == "" {
		subjectID = ownerID
	}
	if ownerID == "" {
		return "", AuthTokenRecord{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "owner_id 不能为空")
	}
	issuer := strings.TrimSpace(req.Issuer)
	if issuer == "" {
		issuer = s.authorityID
	}
	kind := strings.TrimSpace(req.Kind)
	if kind == "" {
		kind = TokenKindAPI
	}
	pKind := req.PrincipalKind
	if pKind == nervv1.PrincipalKind_PRINCIPAL_KIND_UNSPECIFIED {
		pKind = nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN
	}

	secret := strings.TrimSpace(req.FixedSecret)
	if secret == "" {
		var err error
		secret, err = generateRandomToken(tokenPrefixForKind(kind))
		if err != nil {
			return "", AuthTokenRecord{}, err
		}
	}

	tokenID, err := generateTokenID()
	if err != nil {
		return "", AuthTokenRecord{}, err
	}
	now := s.now()
	var expiresAt time.Time
	if req.TTL > 0 {
		expiresAt = now.Add(req.TTL)
	}
	hashHex := sha256Hex(secret)
	rec := AuthTokenRecord{
		TokenID:       tokenID,
		SecretHash:    hashHex,
		Kind:          kind,
		Label:         strings.TrimSpace(req.Label),
		Issuer:        issuer,
		SubjectID:     subjectID,
		OwnerID:       ownerID,
		PrincipalKind: pKind,
		NodeID:        strings.TrimSpace(req.NodeID),
		CreatedAt:     now,
		ExpiresAt:     expiresAt,
	}

	recRaw, err := json.Marshal(rec)
	if err != nil {
		return "", AuthTokenRecord{}, err
	}
	if _, err := s.kv.Create(ctx, BucketAuthTokens, authSecretKey(hashHex), recRaw); err != nil {
		return "", AuthTokenRecord{}, err
	}

	ptrRaw, err := json.Marshal(tokenIDPointer{SecretHash: hashHex, OwnerID: ownerID})
	if err != nil {
		return "", AuthTokenRecord{}, err
	}
	if _, err := s.kv.Put(ctx, BucketAuthTokens, authTokenIDKey(tokenID), ptrRaw); err != nil {
		return "", AuthTokenRecord{}, err
	}
	if err := s.appendOwnerTokenIndex(ctx, ownerID, tokenID); err != nil {
		return "", AuthTokenRecord{}, err
	}
	if _, err := s.kv.Put(ctx, BucketAuthTokens, authMetaHasTokensKey, []byte("1")); err != nil {
		return "", AuthTokenRecord{}, err
	}

	rec.SecretHash = ""
	return secret, rec, nil
}

// ListTokens 列举指定 owner_id 的令牌元数据（绝不返回明文或哈希）。
func (s *TokenAuthStore) ListTokens(ctx context.Context, ownerID string, includeRevoked bool) ([]AuthTokenRecord, error) {
	if s == nil || s.kv == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "认证令牌存储未就绪")
	}
	owner := strings.TrimSpace(ownerID)
	if owner == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "缺少 owner_id")
	}
	idxEntry, err := s.kv.Get(ctx, BucketAuthTokens, authOwnerIndexKey(owner))
	if err != nil {
		if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
			return nil, nil
		}
		return nil, err
	}
	var tokenIDs []string
	if err := json.Unmarshal(idxEntry.Value, &tokenIDs); err != nil {
		return nil, err
	}

	out := make([]AuthTokenRecord, 0, len(tokenIDs))
	for _, tid := range tokenIDs {
		ptrEntry, err := s.kv.Get(ctx, BucketAuthTokens, authTokenIDKey(tid))
		if err != nil {
			continue
		}
		var ptr tokenIDPointer
		if json.Unmarshal(ptrEntry.Value, &ptr) != nil || ptr.SecretHash == "" {
			continue
		}
		recEntry, err := s.kv.Get(ctx, BucketAuthTokens, authSecretKey(ptr.SecretHash))
		if err != nil {
			continue
		}
		var rec AuthTokenRecord
		if json.Unmarshal(recEntry.Value, &rec) != nil {
			continue
		}
		if rec.OwnerID != owner {
			continue
		}
		if !includeRevoked && rec.Revoked {
			continue
		}
		rec.SecretHash = ""
		out = append(out, rec)
	}
	return out, nil
}

// RevokeToken 按 token_id 吊销归属 ownerID 的令牌。
func (s *TokenAuthStore) RevokeToken(ctx context.Context, ownerID, tokenID string) (*AuthTokenRecord, error) {
	if s == nil || s.kv == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "认证令牌存储未就绪")
	}
	owner := strings.TrimSpace(ownerID)
	tid := strings.TrimSpace(tokenID)
	if tid == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "token_id 不能为空")
	}
	ptrEntry, err := s.kv.Get(ctx, BucketAuthTokens, authTokenIDKey(tid))
	if err != nil {
		return nil, err
	}
	var ptr tokenIDPointer
	if err := json.Unmarshal(ptrEntry.Value, &ptr); err != nil {
		return nil, err
	}
	if ptr.OwnerID != owner {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止吊销他人归属的令牌 %q", tid)
	}
	return s.revokeByHash(ctx, ptr.SecretHash)
}

// RevokeBySecret 按明文凭据吊销对应令牌（供 POST /auth/logout 吊销当前会话）。
func (s *TokenAuthStore) RevokeBySecret(ctx context.Context, secret string) error {
	if s == nil || s.kv == nil || strings.TrimSpace(secret) == "" {
		return nil
	}
	_, err := s.revokeByHash(ctx, sha256Hex(strings.TrimSpace(secret)))
	if err != nil && spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
		return nil
	}
	return err
}

func (s *TokenAuthStore) revokeByHash(ctx context.Context, hashHex string) (*AuthTokenRecord, error) {
	key := authSecretKey(hashHex)
	for attempt := 0; attempt < 5; attempt++ {
		entry, err := s.kv.Get(ctx, BucketAuthTokens, key)
		if err != nil {
			return nil, err
		}
		var rec AuthTokenRecord
		if err := json.Unmarshal(entry.Value, &rec); err != nil {
			return nil, err
		}
		if rec.Revoked {
			rec.SecretHash = ""
			return &rec, nil
		}
		rec.Revoked = true
		rec.RevokedAt = s.now()
		raw, err := json.Marshal(rec)
		if err != nil {
			return nil, err
		}
		if _, err := s.kv.Update(ctx, BucketAuthTokens, key, raw, entry.Revision); err != nil {
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
				continue
			}
			return nil, err
		}
		rec.SecretHash = ""
		return &rec, nil
	}
	return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "吊销令牌发生并发版本冲突")
}

func (s *TokenAuthStore) appendOwnerTokenIndex(ctx context.Context, ownerID, tokenID string) error {
	key := authOwnerIndexKey(ownerID)
	for attempt := 0; attempt < 8; attempt++ {
		entry, err := s.kv.Get(ctx, BucketAuthTokens, key)
		if err != nil {
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				raw, mErr := json.Marshal([]string{tokenID})
				if mErr != nil {
					return mErr
				}
				if _, cErr := s.kv.Create(ctx, BucketAuthTokens, key, raw); cErr != nil {
					if spi.ErrorCodeOf(cErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
						continue
					}
					return cErr
				}
				return nil
			}
			return err
		}
		var list []string
		if err := json.Unmarshal(entry.Value, &list); err != nil {
			return err
		}
		if slices.Contains(list, tokenID) {
			return nil
		}
		list = append(list, tokenID)
		raw, err := json.Marshal(list)
		if err != nil {
			return err
		}
		if _, err := s.kv.Update(ctx, BucketAuthTokens, key, raw, entry.Revision); err != nil {
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
				continue
			}
			return err
		}
		return nil
	}
	return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "更新令牌索引发生并发冲突")
}
