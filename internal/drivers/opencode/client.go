package opencode

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

// httpStatusError 表示 opencode serve 返回的非预期 HTTP 状态码。
type httpStatusError struct {
	StatusCode int
	Body       string
	Path       string
}

func (e *httpStatusError) Error() string {
	return fmt.Sprintf("opencode HTTP %d (%s): %s", e.StatusCode, e.Path, strings.TrimSpace(e.Body))
}

func (e *httpStatusError) toSPIErrorCode() nervv1.ErrorCode {
	switch e.StatusCode {
	case http.StatusUnauthorized, http.StatusForbidden:
		return nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED
	case http.StatusNotFound:
		return nervv1.ErrorCode_ERROR_CODE_NOT_FOUND
	case http.StatusBadRequest:
		return nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF
	default:
		return nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE
	}
}

// apiClient 封装面向单个 opencode serve 端点的 HTTP 与 SSE 请求。
type apiClient struct {
	baseURL    string
	authHeader string
	directory  string
	httpClient *http.Client
	sseClient  *http.Client
}

func newAPIClient(baseURL, authHeader, directory string, baseHTTP *http.Client) *apiClient {
	hc := baseHTTP
	if hc == nil {
		hc = &http.Client{}
	}
	// SSE 长连接独立客户端，严禁设置整体请求 Timeout 导致长流被误断
	sc := &http.Client{
		Transport: hc.Transport,
	}
	return &apiClient{
		baseURL:    strings.TrimRight(baseURL, "/"),
		authHeader: authHeader,
		directory:  directory,
		httpClient: hc,
		sseClient:  sc,
	}
}

func (c *apiClient) buildURL(path string, withDirectory bool) string {
	u := c.baseURL + path
	if withDirectory && c.directory != "" {
		sep := "?"
		if strings.Contains(u, "?") {
			sep = "&"
		}
		u += sep + "directory=" + url.QueryEscape(c.directory)
	}
	return u
}

func (c *apiClient) doJSON(ctx context.Context, method, path string, withDirectory bool, reqBody any, respOut any) (int, error) {
	var bodyReader io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return 0, fmt.Errorf("编码请求体失败: %w", err)
		}
		bodyReader = bytes.NewReader(raw)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.buildURL(path, withDirectory), bodyReader)
	if err != nil {
		return 0, err
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	if c.authHeader != "" {
		req.Header.Set("Authorization", c.authHeader)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()

	// 限制常规控制面响应体读取在 8 MiB 内，防止异常大响应耗尽内存
	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, 8*1024*1024))
	if readErr != nil {
		return resp.StatusCode, fmt.Errorf("读取响应体失败: %w", readErr)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, &httpStatusError{
			StatusCode: resp.StatusCode,
			Body:       string(raw),
			Path:       path,
		}
	}
	if respOut != nil && len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, respOut); err != nil {
			return resp.StatusCode, fmt.Errorf("解码 %s 响应失败: %w", path, err)
		}
	}
	return resp.StatusCode, nil
}

func (c *apiClient) health(ctx context.Context) (healthResponse, error) {
	var out healthResponse
	if _, err := c.doJSON(ctx, http.MethodGet, "/global/health", false, nil, &out); err != nil {
		return healthResponse{}, err
	}
	return out, nil
}

func (c *apiClient) createSession(ctx context.Context, title string) (sessionInfo, error) {
	payload := map[string]any{}
	if title != "" {
		payload["title"] = title
	}
	var out sessionInfo
	if _, err := c.doJSON(ctx, http.MethodPost, "/session", true, payload, &out); err != nil {
		return sessionInfo{}, err
	}
	if out.ID == "" {
		return sessionInfo{}, fmt.Errorf("POST /session 响应缺少 session id")
	}
	return out, nil
}

func (c *apiClient) getSession(ctx context.Context, sessionID string) (sessionInfo, error) {
	var out sessionInfo
	path := "/session/" + url.PathEscape(sessionID)
	if _, err := c.doJSON(ctx, http.MethodGet, path, true, nil, &out); err != nil {
		return sessionInfo{}, err
	}
	if out.ID == "" {
		out.ID = sessionID
	}
	return out, nil
}

func (c *apiClient) forkSession(ctx context.Context, sourceSessionID string) (sessionInfo, error) {
	var out sessionInfo
	path := "/session/" + url.PathEscape(sourceSessionID) + "/fork"
	if _, err := c.doJSON(ctx, http.MethodPost, path, true, map[string]any{}, &out); err != nil {
		return sessionInfo{}, err
	}
	if out.ID == "" {
		return sessionInfo{}, fmt.Errorf("POST %s 响应缺少新 session id", path)
	}
	return out, nil
}

func (c *apiClient) promptAsync(ctx context.Context, sessionID string, req promptAsyncRequest) (string, error) {
	path := "/session/" + url.PathEscape(sessionID) + "/prompt_async"
	var raw json.RawMessage
	_, err := c.doJSON(ctx, http.MethodPost, path, true, req, &raw)
	if err != nil {
		return "", err
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return "", nil
	}
	var respBody struct {
		ID   string `json:"id"`
		Info *struct {
			ID string `json:"id"`
		} `json:"info"`
	}
	if err := json.Unmarshal(trimmed, &respBody); err != nil {
		return "", nil
	}
	if respBody.Info != nil && respBody.Info.ID != "" {
		return respBody.Info.ID, nil
	}
	return respBody.ID, nil
}

func (c *apiClient) abortSession(ctx context.Context, sessionID string) error {
	path := "/session/" + url.PathEscape(sessionID) + "/abort"
	_, err := c.doJSON(ctx, http.MethodPost, path, true, nil, nil)
	return err
}

func (c *apiClient) listPermissions(ctx context.Context) ([]permissionRequestWire, error) {
	var out []permissionRequestWire
	if _, err := c.doJSON(ctx, http.MethodGet, "/permission", true, nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *apiClient) replyPermission(ctx context.Context, permID string, req permissionReplyRequest) error {
	path := "/permission/" + url.PathEscape(permID) + "/reply"
	_, err := c.doJSON(ctx, http.MethodPost, path, true, req, nil)
	return err
}

func (c *apiClient) connectMCP(ctx context.Context, serverName string) error {
	path := "/mcp/" + url.PathEscape(serverName) + "/connect"
	var raw json.RawMessage
	_, err := c.doJSON(ctx, http.MethodPost, path, true, nil, &raw)
	if err != nil {
		return err
	}
	if bytes.Equal(bytes.TrimSpace(raw), []byte("false")) {
		return fmt.Errorf("POST %s 返回 false，MCP 重连未生效", path)
	}
	return nil
}

func (c *apiClient) openSSE(ctx context.Context) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.buildURL("/event", true), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "text/event-stream")
	if c.authHeader != "" {
		req.Header.Set("Authorization", c.authHeader)
	}
	resp, err := c.sseClient.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		return nil, &httpStatusError{
			StatusCode: resp.StatusCode,
			Body:       string(raw),
			Path:       "/event",
		}
	}
	return resp, nil
}

func mapHTTPError(err error) (nervv1.ErrorCode, bool) {
	var se *httpStatusError
	if err != nil {
		if ok := errorAsHTTPStatus(err, &se); ok {
			return se.toSPIErrorCode(), true
		}
	}
	if code := spi.ErrorCodeOf(err); code != nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
		return code, true
	}
	return nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, false
}

func errorAsHTTPStatus(err error, target **httpStatusError) bool {
	if err == nil {
		return false
	}
	if se, ok := err.(*httpStatusError); ok {
		*target = se
		return true
	}
	type unwrapper interface{ Unwrap() error }
	if u, ok := err.(unwrapper); ok {
		return errorAsHTTPStatus(u.Unwrap(), target)
	}
	return false
}
