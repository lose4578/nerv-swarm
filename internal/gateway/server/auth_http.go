package server

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/nerv-project/nerv/internal/gateway"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

const (
	defaultSessionTTL = 24 * time.Hour
	minSessionTTL     = 60 * time.Second
	maxSessionTTL     = 30 * 24 * time.Hour
)

type authPrincipalView struct {
	Issuer    string `json:"issuer"`
	SubjectID string `json:"subject_id"`
	OwnerID   string `json:"owner_id"`
	Kind      string `json:"kind"`
	NodeID    string `json:"node_id,omitempty"`
}

func principalView(p *nervv1.Principal) *authPrincipalView {
	if p == nil {
		return nil
	}
	return &authPrincipalView{
		Issuer:    p.GetIssuer(),
		SubjectID: p.GetSubjectId(),
		OwnerID:   p.GetOwnerId(),
		Kind:      p.GetKind().String(),
		NodeID:    p.GetNodeId(),
	}
}

type authLoginRequest struct {
	Token      string `json:"token"`
	TTLSeconds int64  `json:"ttl_seconds,omitempty"`
}

type authCreateTokenRequest struct {
	Label      string `json:"label,omitempty"`
	TTLSeconds int64  `json:"ttl_seconds,omitempty"`
}

type authRevokeTokenRequest struct {
	TokenID string `json:"token_id"`
}

func isAuthPublicBootstrapPath(path string) bool {
	return path == "/auth/login" || path == "/auth/logout"
}

func isHTTPSRequest(r *http.Request) bool {
	if r.TLS != nil {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")), "https")
}

func writeAuthJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeAuthError(w http.ResponseWriter, status int, code, msg string) {
	writeAuthJSON(w, status, map[string]string{
		"code":    code,
		"message": msg,
	})
}

func (s *Server) registerAuthHTTPRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/auth/login", s.handleAuthLogin)
	mux.HandleFunc("/auth/logout", s.handleAuthLogout)
	mux.HandleFunc("/auth/me", s.handleAuthMe)
	mux.HandleFunc("/auth/tokens", s.handleAuthTokens)
	mux.HandleFunc("/auth/tokens/", s.handleAuthTokenByID)
}

func (s *Server) requireAuthHuman(r *http.Request) (*nervv1.Principal, int, string) {
	ac, ok := gateway.AuthFromContext(r.Context())
	if !ok || ac.Principal == nil || ac.Principal.GetKind() == nervv1.PrincipalKind_PRINCIPAL_KIND_UNSPECIFIED || strings.TrimSpace(ac.Principal.GetOwnerId()) == "" {
		return nil, http.StatusUnauthorized, "未认证调用，请先登录或提供有效 Bearer 令牌"
	}
	if ac.Principal.GetKind() != nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN {
		return nil, http.StatusForbidden, "仅已认证人类主体可管理认证令牌"
	}
	return ac.Principal, http.StatusOK, ""
}

// handleAuthLogin 凭引导/个人令牌换取短期会话并写入 HttpOnly; SameSite=Strict Cookie（仅挂主 mux）。
func (s *Server) handleAuthLogin(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeAuthError(w, http.StatusMethodNotAllowed, "method_not_allowed", "仅支持 POST /auth/login")
		return
	}
	if s.deps.AuthStore == nil {
		writeAuthError(w, http.StatusNotImplemented, "unimplemented", "内置认证令牌存储未启用")
		return
	}

	var req authLoginRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 16<<10)).Decode(&req); err != nil && err != io.EOF {
		writeAuthError(w, http.StatusBadRequest, "invalid_argument", "解析登录请求 JSON 失败")
		return
	}
	token := strings.TrimSpace(req.Token)
	if token == "" {
		if bearer, src, ok := gateway.ExtractRequestCredential(r); ok && src == "bearer" {
			token = bearer
		}
	}
	if token == "" {
		writeAuthError(w, http.StatusBadRequest, "invalid_argument", "登录必须提供 token")
		return
	}

	rec, err := s.deps.AuthStore.ResolveToken(r.Context(), token)
	if err != nil {
		status := http.StatusUnauthorized
		if spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
			status = http.StatusInternalServerError
		}
		writeAuthError(w, status, nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED.String(), err.Error())
		return
	}

	ttl := defaultSessionTTL
	if req.TTLSeconds > 0 {
		ttl = time.Duration(req.TTLSeconds) * time.Second
		if ttl < minSessionTTL {
			ttl = minSessionTTL
		}
		if ttl > maxSessionTTL {
			ttl = maxSessionTTL
		}
	}

	sessionSecret, sessionRec, err := s.deps.AuthStore.CreateToken(r.Context(), gateway.CreateTokenRequest{
		Kind:          gateway.TokenKindSession,
		Label:         "web-session",
		Issuer:        rec.Issuer,
		SubjectID:     rec.SubjectID,
		OwnerID:       rec.OwnerID,
		PrincipalKind: rec.PrincipalKind,
		NodeID:        rec.NodeID,
		TTL:           ttl,
	})
	if err != nil {
		writeAuthError(w, http.StatusInternalServerError, "internal", err.Error())
		return
	}

	http.SetCookie(w, &http.Cookie{
		Name:     gateway.SessionCookieName,
		Value:    sessionSecret,
		Path:     "/",
		HttpOnly: true,
		Secure:   isHTTPSRequest(r),
		SameSite: http.SameSiteStrictMode,
		MaxAge:   int(ttl.Seconds()),
		Expires:  sessionRec.ExpiresAt,
	})

	writeAuthJSON(w, http.StatusOK, map[string]any{
		"authenticated": true,
		"token_id":      sessionRec.TokenID,
		"expires_at":    sessionRec.ExpiresAt.UTC().Format(time.RFC3339),
		"authority_id":  s.cfg.AuthorityID,
		"principal":     principalView(sessionRec.Principal()),
	})
}

// handleAuthLogout 吊销当前 Cookie 会话（或显式传入的 Bearer 令牌）并清除浏览器 Cookie。
func (s *Server) handleAuthLogout(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeAuthError(w, http.StatusMethodNotAllowed, "method_not_allowed", "仅支持 POST /auth/logout")
		return
	}
	if s.deps.AuthStore != nil {
		if c, err := r.Cookie(gateway.SessionCookieName); err == nil && strings.TrimSpace(c.Value) != "" {
			_ = s.deps.AuthStore.RevokeBySecret(r.Context(), c.Value)
		} else if secret, src, ok := gateway.ExtractRequestCredential(r); ok && src == "bearer" && secret != "" {
			_ = s.deps.AuthStore.RevokeBySecret(r.Context(), secret)
		}
	}
	http.SetCookie(w, &http.Cookie{
		Name:     gateway.SessionCookieName,
		Value:    "",
		Path:     "/",
		HttpOnly: true,
		Secure:   isHTTPSRequest(r),
		SameSite: http.SameSiteStrictMode,
		MaxAge:   -1,
		Expires:  time.Unix(0, 0).UTC(),
	})
	writeAuthJSON(w, http.StatusOK, map[string]any{
		"logged_out": true,
	})
}

// handleAuthMe 返回当前已认证主体与权威信息；未认证时返回 401。
func (s *Server) handleAuthMe(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeAuthError(w, http.StatusMethodNotAllowed, "method_not_allowed", "仅支持 GET /auth/me")
		return
	}
	ac, _ := gateway.AuthFromContext(r.Context())
	if ac.Principal == nil || ac.Principal.GetKind() == nervv1.PrincipalKind_PRINCIPAL_KIND_UNSPECIFIED || strings.TrimSpace(ac.Principal.GetOwnerId()) == "" {
		writeAuthError(w, http.StatusUnauthorized, nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED.String(), "未认证会话")
		return
	}
	resp := map[string]any{
		"authenticated":    true,
		"authority_id":     s.cfg.AuthorityID,
		"authority_name":   s.cfg.AuthorityName,
		"local_trust_only": s.cfg.LocalTrustOnly || ac.LocalTrustOnly,
		"principal":        principalView(ac.Principal),
	}
	if s.deps.AuthStore != nil {
		if secret, _, ok := gateway.ExtractRequestCredential(r); ok && secret != "" {
			if rec, err := s.deps.AuthStore.ResolveToken(r.Context(), secret); err == nil {
				resp["token_id"] = rec.TokenID
				resp["token_kind"] = rec.Kind
				if !rec.ExpiresAt.IsZero() {
					resp["expires_at"] = rec.ExpiresAt.UTC().Format(time.RFC3339)
				}
			}
		}
	}
	writeAuthJSON(w, http.StatusOK, resp)
}

func (s *Server) handleAuthTokens(w http.ResponseWriter, r *http.Request) {
	if s.deps.AuthStore == nil {
		writeAuthError(w, http.StatusNotImplemented, "unimplemented", "内置认证令牌存储未启用")
		return
	}
	principal, status, msg := s.requireAuthHuman(r)
	if principal == nil {
		writeAuthError(w, status, nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED.String(), msg)
		return
	}

	switch r.Method {
	case http.MethodGet:
		includeRevoked := strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("include_revoked")), "true")
		tokens, err := s.deps.AuthStore.ListTokens(r.Context(), principal.GetOwnerId(), includeRevoked)
		if err != nil {
			writeAuthError(w, http.StatusInternalServerError, "internal", err.Error())
			return
		}
		if tokens == nil {
			tokens = []gateway.AuthTokenRecord{}
		}
		writeAuthJSON(w, http.StatusOK, map[string]any{"tokens": tokens})

	case http.MethodPost:
		var req authCreateTokenRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 16<<10)).Decode(&req); err != nil && err != io.EOF {
			writeAuthError(w, http.StatusBadRequest, "invalid_argument", "解析创建令牌请求失败")
			return
		}
		var ttl time.Duration
		if req.TTLSeconds > 0 {
			ttl = time.Duration(req.TTLSeconds) * time.Second
		}
		secret, rec, err := s.deps.AuthStore.CreateToken(r.Context(), gateway.CreateTokenRequest{
			Kind:          gateway.TokenKindAPI,
			Label:         req.Label,
			Issuer:        principal.GetIssuer(),
			SubjectID:     principal.GetSubjectId(),
			OwnerID:       principal.GetOwnerId(),
			PrincipalKind: principal.GetKind(),
			NodeID:        principal.GetNodeId(),
			TTL:           ttl,
		})
		if err != nil {
			writeAuthError(w, http.StatusInternalServerError, "internal", err.Error())
			return
		}
		out := map[string]any{
			"token_id":   rec.TokenID,
			"token":      secret,
			"kind":       rec.Kind,
			"label":      rec.Label,
			"owner_id":   rec.OwnerID,
			"subject_id": rec.SubjectID,
			"created_at": rec.CreatedAt.UTC().Format(time.RFC3339),
		}
		if !rec.ExpiresAt.IsZero() {
			out["expires_at"] = rec.ExpiresAt.UTC().Format(time.RFC3339)
		}
		writeAuthJSON(w, http.StatusCreated, out)

	case http.MethodDelete:
		tokenID := strings.TrimSpace(r.URL.Query().Get("token_id"))
		if tokenID == "" {
			var req authRevokeTokenRequest
			if err := json.NewDecoder(io.LimitReader(r.Body, 16<<10)).Decode(&req); err == nil {
				tokenID = strings.TrimSpace(req.TokenID)
			}
		}
		s.revokeTokenResponse(w, r, principal.GetOwnerId(), tokenID)

	default:
		writeAuthError(w, http.StatusMethodNotAllowed, "method_not_allowed", "仅支持 GET / POST / DELETE /auth/tokens")
	}
}

func (s *Server) handleAuthTokenByID(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		writeAuthError(w, http.StatusMethodNotAllowed, "method_not_allowed", "仅支持 DELETE /auth/tokens/{token_id}")
		return
	}
	if s.deps.AuthStore == nil {
		writeAuthError(w, http.StatusNotImplemented, "unimplemented", "内置认证令牌存储未启用")
		return
	}
	principal, status, msg := s.requireAuthHuman(r)
	if principal == nil {
		writeAuthError(w, status, nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED.String(), msg)
		return
	}
	tokenID := strings.TrimSpace(strings.TrimPrefix(r.URL.Path, "/auth/tokens/"))
	s.revokeTokenResponse(w, r, principal.GetOwnerId(), tokenID)
}

func (s *Server) revokeTokenResponse(w http.ResponseWriter, r *http.Request, ownerID, tokenID string) {
	if tokenID == "" {
		writeAuthError(w, http.StatusBadRequest, "invalid_argument", "缺少 token_id")
		return
	}
	rec, err := s.deps.AuthStore.RevokeToken(r.Context(), ownerID, tokenID)
	if err != nil {
		switch spi.ErrorCodeOf(err) {
		case nervv1.ErrorCode_ERROR_CODE_NOT_FOUND:
			writeAuthError(w, http.StatusNotFound, "not_found", err.Error())
		case nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED:
			writeAuthError(w, http.StatusForbidden, nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED.String(), err.Error())
		default:
			writeAuthError(w, http.StatusInternalServerError, "internal", err.Error())
		}
		return
	}
	writeAuthJSON(w, http.StatusOK, map[string]any{
		"revoked":  true,
		"token_id": rec.TokenID,
	})
}
