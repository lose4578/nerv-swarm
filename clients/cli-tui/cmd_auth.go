package clitui

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// StoredCredential 表示单个端点的持久化登录凭据（落盘权限严格 0600）。
type StoredCredential struct {
	Endpoint  string `json:"endpoint"`
	Token     string `json:"token"`
	Issuer    string `json:"issuer,omitempty"`
	SubjectID string `json:"subject_id,omitempty"`
	OwnerID   string `json:"owner_id,omitempty"`
	SavedAt   string `json:"saved_at"`
}

// CredentialsFile 对应 ~/.nerv/credentials.json 多端点凭据清单。
type CredentialsFile struct {
	CurrentEndpoint string                      `json:"current_endpoint,omitempty"`
	Endpoints       map[string]StoredCredential `json:"endpoints"`
}

func credentialsFilePath(homeOverride string) (string, error) {
	homeDir, err := resolveHomeDir(homeOverride)
	if err != nil {
		return "", err
	}
	return filepath.Join(homeDir, ".nerv", "credentials.json"), nil
}

func normalizeEndpointKey(ep string) string {
	return strings.TrimRight(strings.TrimSpace(ep), "/")
}

func loadCredentialsFile(homeOverride string) (*CredentialsFile, string, error) {
	p, err := credentialsFilePath(homeOverride)
	if err != nil {
		return nil, "", err
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		if os.IsNotExist(err) {
			return &CredentialsFile{Endpoints: make(map[string]StoredCredential)}, p, nil
		}
		return nil, p, err
	}
	var cf CredentialsFile
	if err := json.Unmarshal(raw, &cf); err != nil {
		return nil, p, fmt.Errorf("解析凭据文件 %s 失败: %w", p, err)
	}
	if cf.Endpoints == nil {
		cf.Endpoints = make(map[string]StoredCredential)
	}
	return &cf, p, nil
}

func saveCredentialsFile(path string, cf *CredentialsFile) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("创建凭据目录失败: %w", err)
	}
	raw, err := json.MarshalIndent(cf, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(path, append(raw, '\n'), 0o600); err != nil {
		return fmt.Errorf("写入凭据文件 %s 失败: %w", path, err)
	}
	return os.Chmod(path, 0o600)
}

// resolveAuthToken 按优先级解析 Bearer 令牌：显式 --token / NERV_TOKEN > ~/.nerv/credentials.json 匹配端点。
func resolveAuthToken(g GlobalConfig) string {
	if tok := strings.TrimSpace(g.Token); tok != "" {
		return tok
	}
	cf, _, err := loadCredentialsFile(g.HomeDir)
	if err != nil || cf == nil {
		return ""
	}
	if ent, ok := cf.Endpoints[normalizeEndpointKey(g.Endpoint)]; ok {
		return strings.TrimSpace(ent.Token)
	}
	return ""
}

// runAuth 派发 `nervctl auth login|logout|whoami|token`。
func (a *App) runAuth(ctx context.Context, g *GlobalConfig, args []string) error {
	if len(args) == 0 {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "auth 缺少子命令", "支持: login | logout | whoami | token", "")
	}
	switch args[0] {
	case "login":
		return a.runAuthLogin(ctx, g, args[1:])
	case "logout":
		return a.runAuthLogout(ctx, g, args[1:])
	case "whoami":
		return a.runAuthWhoami(ctx, g, args[1:])
	case "token":
		return a.runAuthToken(ctx, g, args[1:])
	default:
		return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("未知 auth 子命令: %s", args[0]), "支持: login | logout | whoami | token", "")
	}
}

type authMeResponse struct {
	Authenticated  bool   `json:"authenticated"`
	AuthorityID    string `json:"authority_id"`
	AuthorityName  string `json:"authority_name"`
	LocalTrustOnly bool   `json:"local_trust_only"`
	TokenID        string `json:"token_id,omitempty"`
	TokenKind      string `json:"token_kind,omitempty"`
	ExpiresAt      string `json:"expires_at,omitempty"`
	Principal      *struct {
		Issuer    string `json:"issuer"`
		SubjectID string `json:"subject_id"`
		OwnerID   string `json:"owner_id"`
		Kind      string `json:"kind"`
		NodeID    string `json:"node_id,omitempty"`
	} `json:"principal,omitempty"`
}

func (a *App) doAuthJSONRequest(ctx context.Context, c *Clients, g GlobalConfig, method, path string, reqBody any, bearer string) (int, []byte, error) {
	var bodyReader io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return 0, nil, err
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, bodyReader)
	if err != nil {
		return 0, nil, err
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	applyIdentityHeaders(req.Header, g, bearer)

	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return 0, nil, NewCLIError(ExitUnknown, "unknown", fmt.Sprintf("请求 %s 失败: %v", path, err), "请检查 --endpoint 是否可达", "")
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, data, nil
}

func authHTTPStatusError(status int, body []byte) error {
	var apiErr struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	_ = json.Unmarshal(body, &apiErr)
	msg := strings.TrimSpace(apiErr.Message)
	if msg == "" {
		msg = strings.TrimSpace(string(body))
	}
	if msg == "" {
		msg = fmt.Sprintf("HTTP %d", status)
	}
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden:
		return NewCLIError(ExitPolicyDenied, "auth_denied", msg, "请检查令牌有效性或执行 nervctl auth login 重新登录", "")
	case http.StatusNotFound:
		return NewCLIError(ExitNotFound, "not_found", msg, "请核对目标 token_id 是否存在", "")
	case http.StatusBadRequest:
		return NewCLIError(ExitInvalidArgument, "invalid_argument", msg, "请检查请求参数", "")
	default:
		return NewCLIError(ExitUnknown, "unknown", msg, "请检查服务端状态或日志", "")
	}
}

func (a *App) runAuthLogin(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("auth login")
	bindGlobalFlags(fs, g, true)
	var tokenFlag, tokenFile, homeOverride string
	fs.StringVar(&tokenFlag, "token", "", "引导令牌或个人 API 令牌明文")
	fs.StringVar(&tokenFile, "token-file", "", "从文件读取令牌（如 <data-dir>/bootstrap-token）")
	fs.StringVar(&homeOverride, "home", "", "覆写用户主目录（凭据保存到 <home>/.nerv/credentials.json）")
	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	if homeOverride != "" {
		g.HomeDir = homeOverride
		g.applyCredentialDefaults()
	}

	tok := strings.TrimSpace(tokenFlag)
	if tok == "" && strings.TrimSpace(tokenFile) != "" {
		raw, err := os.ReadFile(strings.TrimSpace(tokenFile))
		if err != nil {
			return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("读取令牌文件失败: %v", err), "请核对 --token-file 路径", "")
		}
		tok = strings.TrimSpace(string(raw))
	}
	if tok == "" && a.IO.In != nil {
		line, _ := bufio.NewReader(a.IO.In).ReadString('\n')
		tok = strings.TrimSpace(line)
	}
	if tok == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "auth login 必须提供 --token、--token-file 或标准输入令牌", "示例: nervctl auth login --endpoint http://hub:7420 --token nbt_...", "")
	}

	g.Token = tok
	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	status, body, err := a.doAuthJSONRequest(ctx, c, *g, http.MethodGet, "/auth/me", nil, tok)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return authHTTPStatusError(status, body)
	}
	var me authMeResponse
	if err := json.Unmarshal(body, &me); err != nil || !me.Authenticated || me.Principal == nil {
		return NewCLIError(ExitPolicyDenied, "auth_denied", "服务端未返回有效已认证主体", "请核实令牌与端点地址", "")
	}

	cf, credPath, err := loadCredentialsFile(g.HomeDir)
	if err != nil {
		return err
	}
	epKey := normalizeEndpointKey(g.Endpoint)
	cf.CurrentEndpoint = epKey
	cf.Endpoints[epKey] = StoredCredential{
		Endpoint:  epKey,
		Token:     tok,
		Issuer:    me.Principal.Issuer,
		SubjectID: me.Principal.SubjectID,
		OwnerID:   me.Principal.OwnerID,
		SavedAt:   time.Now().UTC().Format(time.RFC3339),
	}
	if err := saveCredentialsFile(credPath, cf); err != nil {
		return err
	}

	type loginOut struct {
		Endpoint        string `json:"endpoint"`
		AuthorityID     string `json:"authority_id"`
		OwnerID         string `json:"owner_id"`
		SubjectID       string `json:"subject_id"`
		TokenID         string `json:"token_id,omitempty"`
		CredentialsPath string `json:"credentials_path"`
	}
	out := loginOut{
		Endpoint:        epKey,
		AuthorityID:     me.AuthorityID,
		OwnerID:         me.Principal.OwnerID,
		SubjectID:       me.Principal.SubjectID,
		TokenID:         me.TokenID,
		CredentialsPath: credPath,
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, out)
	}
	return WriteKV(a.IO.Out, [][2]string{
		{"端点", out.Endpoint},
		{"权威域", out.AuthorityID},
		{"Owner ID", out.OwnerID},
		{"Subject ID", out.SubjectID},
		{"凭据文件", out.CredentialsPath},
	})
}

func (a *App) runAuthLogout(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("auth logout")
	bindGlobalFlags(fs, g, true)
	var homeOverride string
	var revokeRemote bool
	fs.StringVar(&homeOverride, "home", "", "覆写用户主目录")
	fs.BoolVar(&revokeRemote, "revoke", false, "同时向服务端调用 POST /auth/logout 吊销当前令牌")
	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	if homeOverride != "" {
		g.HomeDir = homeOverride
		g.applyCredentialDefaults()
	}

	cf, credPath, err := loadCredentialsFile(g.HomeDir)
	if err != nil {
		return err
	}
	epKey := normalizeEndpointKey(g.Endpoint)
	tok := resolveAuthToken(*g)
	if revokeRemote && tok != "" {
		c, cErr := a.clients(*g)
		if cErr != nil {
			return cErr
		}
		status, body, rErr := a.doAuthJSONRequest(ctx, c, *g, http.MethodPost, "/auth/logout", nil, tok)
		if rErr != nil {
			return rErr
		}
		if status != http.StatusOK {
			return authHTTPStatusError(status, body)
		}
	}

	delete(cf.Endpoints, epKey)
	if cf.CurrentEndpoint == epKey {
		cf.CurrentEndpoint = ""
	}
	if err := saveCredentialsFile(credPath, cf); err != nil {
		return err
	}

	type logoutOut struct {
		LoggedOut bool   `json:"logged_out"`
		Endpoint  string `json:"endpoint"`
		Revoked   bool   `json:"revoked"`
	}
	out := logoutOut{LoggedOut: true, Endpoint: epKey, Revoked: revokeRemote}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, out)
	}
	return WriteKV(a.IO.Out, [][2]string{
		{"端点", out.Endpoint},
		{"状态", "已退出登录并清除本地凭据"},
		{"服务端吊销", strconv.FormatBool(out.Revoked)},
	})
}

func (a *App) runAuthWhoami(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("auth whoami")
	bindGlobalFlags(fs, g, true)
	var homeOverride string
	fs.StringVar(&homeOverride, "home", "", "覆写用户主目录")
	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	if homeOverride != "" {
		g.HomeDir = homeOverride
		g.applyCredentialDefaults()
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	status, body, err := a.doAuthJSONRequest(ctx, c, *g, http.MethodGet, "/auth/me", nil, c.AuthToken)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return authHTTPStatusError(status, body)
	}
	var me authMeResponse
	if err := json.Unmarshal(body, &me); err != nil {
		return fmt.Errorf("解析 /auth/me 响应失败: %w", err)
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, me)
	}
	pairs := [][2]string{
		{"已认证", strconv.FormatBool(me.Authenticated)},
		{"权威域", fmt.Sprintf("%s (%s)", me.AuthorityName, me.AuthorityID)},
		{"LocalTrustOnly", strconv.FormatBool(me.LocalTrustOnly)},
	}
	if me.Principal != nil {
		pairs = append(pairs,
			[2]string{"Owner ID", me.Principal.OwnerID},
			[2]string{"Subject ID", me.Principal.SubjectID},
			[2]string{"主体类型", me.Principal.Kind},
		)
	}
	if me.TokenID != "" {
		pairs = append(pairs, [2]string{"Token ID", me.TokenID})
	}
	return WriteKV(a.IO.Out, pairs)
}

func (a *App) runAuthToken(ctx context.Context, g *GlobalConfig, args []string) error {
	if len(args) == 0 {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "auth token 缺少子命令", "支持: create | list | revoke", "")
	}
	switch args[0] {
	case "create":
		return a.runAuthTokenCreate(ctx, g, args[1:])
	case "list":
		return a.runAuthTokenList(ctx, g, args[1:])
	case "revoke":
		return a.runAuthTokenRevoke(ctx, g, args[1:])
	default:
		return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("未知 auth token 子命令: %s", args[0]), "支持: create | list | revoke", "")
	}
}

func (a *App) runAuthTokenCreate(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("auth token create")
	bindGlobalFlags(fs, g, true)
	var label, homeOverride string
	var ttlSec int64
	fs.StringVar(&label, "label", "", "个人令牌可读标签")
	fs.Int64Var(&ttlSec, "ttl-sec", 0, "令牌有效期（秒，0 表示永不过期）")
	fs.StringVar(&homeOverride, "home", "", "覆写用户主目录")
	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	if homeOverride != "" {
		g.HomeDir = homeOverride
		g.applyCredentialDefaults()
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	status, body, err := a.doAuthJSONRequest(ctx, c, *g, http.MethodPost, "/auth/tokens", map[string]any{
		"label":       label,
		"ttl_seconds": ttlSec,
	}, c.AuthToken)
	if err != nil {
		return err
	}
	if status != http.StatusCreated && status != http.StatusOK {
		return authHTTPStatusError(status, body)
	}
	var out struct {
		TokenID   string `json:"token_id"`
		Token     string `json:"token"`
		Kind      string `json:"kind"`
		Label     string `json:"label,omitempty"`
		OwnerID   string `json:"owner_id"`
		SubjectID string `json:"subject_id"`
		CreatedAt string `json:"created_at"`
		ExpiresAt string `json:"expires_at,omitempty"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return fmt.Errorf("解析创建令牌响应失败: %w", err)
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, out)
	}
	pairs := [][2]string{
		{"Token ID", out.TokenID},
		{"明文令牌（仅显示一次）", out.Token},
		{"类型", out.Kind},
		{"标签", out.Label},
		{"Owner ID", out.OwnerID},
	}
	if out.ExpiresAt != "" {
		pairs = append(pairs, [2]string{"过期时间", out.ExpiresAt})
	}
	return WriteKV(a.IO.Out, pairs)
}

func (a *App) runAuthTokenList(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("auth token list")
	bindGlobalFlags(fs, g, true)
	var includeRevoked bool
	var homeOverride string
	fs.BoolVar(&includeRevoked, "include-revoked", false, "包含已吊销令牌")
	fs.StringVar(&homeOverride, "home", "", "覆写用户主目录")
	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	if homeOverride != "" {
		g.HomeDir = homeOverride
		g.applyCredentialDefaults()
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	path := "/auth/tokens"
	if includeRevoked {
		path += "?include_revoked=true"
	}
	status, body, err := a.doAuthJSONRequest(ctx, c, *g, http.MethodGet, path, nil, c.AuthToken)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return authHTTPStatusError(status, body)
	}
	var out struct {
		Tokens []struct {
			TokenID   string `json:"token_id"`
			Kind      string `json:"kind"`
			Label     string `json:"label,omitempty"`
			OwnerID   string `json:"owner_id"`
			Revoked   bool   `json:"revoked"`
			CreatedAt string `json:"created_at"`
			ExpiresAt string `json:"expires_at,omitempty"`
		} `json:"tokens"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return fmt.Errorf("解析令牌列表响应失败: %w", err)
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, out)
	}
	rows := make([][]string, 0, len(out.Tokens))
	for _, t := range out.Tokens {
		rows = append(rows, []string{
			t.TokenID,
			t.Kind,
			t.Label,
			strconv.FormatBool(t.Revoked),
			t.CreatedAt,
			t.ExpiresAt,
		})
	}
	return WriteTable(a.IO.Out, []string{"TOKEN_ID", "KIND", "LABEL", "REVOKED", "CREATED_AT", "EXPIRES_AT"}, rows)
}

func (a *App) runAuthTokenRevoke(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("auth token revoke")
	bindGlobalFlags(fs, g, true)
	var tokenID, homeOverride string
	fs.StringVar(&tokenID, "token-id", "", "待吊销的 token_id")
	fs.StringVar(&homeOverride, "home", "", "覆写用户主目录")
	pos, err := parseFlagsInterleaved(fs, args)
	if err != nil {
		return err
	}
	if tokenID == "" && len(pos) > 0 {
		tokenID = strings.TrimSpace(pos[0])
	}
	if tokenID == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "auth token revoke 需要 <token_id>", "用法: nervctl auth token revoke <token_id>", "")
	}
	if homeOverride != "" {
		g.HomeDir = homeOverride
		g.applyCredentialDefaults()
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	path := "/auth/tokens/" + url.PathEscape(tokenID)
	status, body, err := a.doAuthJSONRequest(ctx, c, *g, http.MethodDelete, path, nil, c.AuthToken)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return authHTTPStatusError(status, body)
	}
	var out struct {
		Revoked bool   `json:"revoked"`
		TokenID string `json:"token_id"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return fmt.Errorf("解析吊销令牌响应失败: %w", err)
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, out)
	}
	return WriteKV(a.IO.Out, [][2]string{
		{"Token ID", out.TokenID},
		{"已吊销", strconv.FormatBool(out.Revoked)},
	})
}
