// Package opencode 实现面向 opencode serve（HTTP + SSE）的 M5 HarnessDriver。
// 严格遵守 Rule G3 与零全局配置污染铁律，协议读路径严禁使用 bufio.Scanner。
package opencode

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

const (
	// DriverName 为驱动在 DriverRegistry 中的唯一注册名。
	DriverName = "opencode"

	// DefaultMaxSSELineBytes 默认单行 SSE 上限（16 MiB），覆盖实测 4.19MB 单行且防止无界内存增长。
	DefaultMaxSSELineBytes = 16 * 1024 * 1024

	// DefaultMCPTimeoutMs 默认为 opencode 注入的 MCP 工具超时（210s，实测可覆盖 180s 长阻塞）。
	DefaultMCPTimeoutMs = 210000

	// calibratedTraceRef 指向 Pre-Wave-0 实机脱敏轨迹文件。
	calibratedTraceRef = "testdata/traces/harnesses/opencode/linux-amd64/1.1.51/serve/20261225T201518Z-cs8000d.jsonl"
)

// healthResponse 对应 GET /global/health 响应体。
type healthResponse struct {
	Healthy bool   `json:"healthy"`
	Version string `json:"version"`
}

// sessionInfo 对应 POST /session、GET /session/{id} 与 POST /session/{id}/fork 响应体。
type sessionInfo struct {
	ID       string `json:"id"`
	ParentID string `json:"parentID,omitempty"`
	Title    string `json:"title,omitempty"`
}

// promptAsyncRequest 对应 POST /session/{id}/prompt_async 请求体。
type promptAsyncRequest struct {
	MessageID string           `json:"messageID,omitempty"`
	Model     *modelRef        `json:"model,omitempty"`
	Variant   string           `json:"variant,omitempty"`
	Parts     []promptTextPart `json:"parts"`
}

type modelRef struct {
	ProviderID string `json:"providerID"`
	ModelID    string `json:"modelID"`
}

type promptTextPart struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// permissionRequestWire 对应 SSE permission.asked 与 GET /permission 的结构化权限载荷。
type permissionRequestWire struct {
	ID         string         `json:"id"`
	SessionID  string         `json:"sessionID"`
	Permission string         `json:"permission"`
	Patterns   []string       `json:"patterns"`
	Metadata   map[string]any `json:"metadata"`
	Always     []string       `json:"always"`
	Tool       *toolCallRef   `json:"tool,omitempty"`
}

type toolCallRef struct {
	MessageID string `json:"messageID"`
	CallID    string `json:"callID"`
}

// permissionReplyRequest 对应 POST /permission/{id}/reply 请求体。
type permissionReplyRequest struct {
	Reply   string `json:"reply"`
	Message string `json:"message,omitempty"`
}

// sseEnvelope 兼容 /event（直出 type/properties）与 /global/event（包裹 payload）两种 SSE 载荷格式。
type sseEnvelope struct {
	Directory  string          `json:"directory,omitempty"`
	Type       string          `json:"type,omitempty"`
	Properties json.RawMessage `json:"properties,omitempty"`
	Payload    *struct {
		Type       string          `json:"type"`
		Properties json.RawMessage `json:"properties"`
	} `json:"payload,omitempty"`
}

func (e sseEnvelope) eventTypeAndProps() (string, json.RawMessage) {
	if e.Type != "" {
		return e.Type, e.Properties
	}
	if e.Payload != nil {
		return e.Payload.Type, e.Payload.Properties
	}
	return "", nil
}

type sessionIdleProps struct {
	SessionID string `json:"sessionID"`
}

type sessionErrorProps struct {
	SessionID string          `json:"sessionID"`
	Error     *openCodeErrObj `json:"error"`
}

type openCodeErrObj struct {
	Name string `json:"name"`
	Data struct {
		Message     string `json:"message"`
		StatusCode  int    `json:"statusCode"`
		IsRetryable bool   `json:"isRetryable"`
	} `json:"data"`
}

type permissionRepliedProps struct {
	SessionID string `json:"sessionID"`
	RequestID string `json:"requestID"`
	Reply     string `json:"reply"`
}

type messageUpdatedProps struct {
	Info struct {
		ID        string `json:"id"`
		SessionID string `json:"sessionID"`
		Role      string `json:"role"`
	} `json:"info"`
}

// sseEvent 表示从 text/event-stream 解析出的单条完整 SSE 事件。
type sseEvent struct {
	Event string
	ID    string
	Data  []byte
}

// sseReader 基于 bufio.Reader 实现有界 SSE 读取器（严禁使用 bufio.Scanner）。
// 单行超过 maxLineBytes 时排空余下字节并返回 ERROR_CODE_FRAME_TOO_LARGE，确保后续事件边界不错位。
type sseReader struct {
	br           *bufio.Reader
	maxLineBytes int
}

func newSSEReader(r io.Reader, maxLineBytes int) *sseReader {
	if maxLineBytes <= 0 {
		maxLineBytes = DefaultMaxSSELineBytes
	}
	bufSize := 64 * 1024
	if maxLineBytes < bufSize {
		bufSize = maxLineBytes
		if bufSize < 4096 {
			bufSize = 4096
		}
	}
	return &sseReader{
		br:           bufio.NewReaderSize(r, bufSize),
		maxLineBytes: maxLineBytes,
	}
}

// Next 读取下一条包含 data 载荷的完整 SSE 事件。
func (sr *sseReader) Next() (sseEvent, error) {
	var (
		ev      sseEvent
		dataBuf bytes.Buffer
		hasData bool
	)

	for {
		line, err := sr.readLine()
		if err != nil {
			if errors.Is(err, io.EOF) && hasData {
				ev.Data = append([]byte(nil), dataBuf.Bytes()...)
				return ev, nil
			}
			return sseEvent{}, err
		}

		// 空行标志当前 SSE 事件结束
		if len(line) == 0 {
			if hasData {
				ev.Data = append([]byte(nil), dataBuf.Bytes()...)
				return ev, nil
			}
			ev = sseEvent{}
			continue
		}

		// 以 ':' 开头的注释/心跳行直接跳过
		if line[0] == ':' {
			continue
		}

		field, value, found := bytes.Cut(line, []byte(":"))
		if !found {
			field = line
			value = nil
		} else if len(value) > 0 && value[0] == ' ' {
			value = value[1:]
		}

		switch string(field) {
		case "event":
			ev.Event = string(value)
		case "id":
			ev.ID = string(value)
		case "data":
			if hasData {
				dataBuf.WriteByte('\n')
			}
			if dataBuf.Len()+len(value) > sr.maxLineBytes {
				return sseEvent{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE,
					"SSE 事件载荷超过上限 %d 字节", sr.maxLineBytes)
			}
			dataBuf.Write(value)
			hasData = true
		}
	}
}

func (sr *sseReader) readLine() ([]byte, error) {
	var buf bytes.Buffer
	oversized := false

	for {
		chunk, err := sr.br.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			if !oversized {
				if buf.Len()+len(chunk) > sr.maxLineBytes {
					oversized = true
					buf.Reset()
				} else {
					buf.Write(chunk)
				}
			}
			continue
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				if oversized {
					return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE,
						"SSE 单行超过上限 %d 字节", sr.maxLineBytes)
				}
				if buf.Len() == 0 && len(chunk) == 0 {
					return nil, io.EOF
				}
				if buf.Len()+len(chunk) > sr.maxLineBytes {
					return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE,
						"SSE 单行超过上限 %d 字节", sr.maxLineBytes)
				}
				buf.Write(chunk)
				return trimCRLF(buf.Bytes()), nil
			}
			return nil, err
		}

		if oversized {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE,
				"SSE 单行超过上限 %d 字节", sr.maxLineBytes)
		}
		trimmed := trimCRLF(chunk)
		if buf.Len()+len(trimmed) > sr.maxLineBytes {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE,
				"SSE 单行超过上限 %d 字节", sr.maxLineBytes)
		}
		buf.Write(chunk)
		return trimCRLF(buf.Bytes()), nil
	}
}

func trimCRLF(b []byte) []byte {
	b = bytes.TrimSuffix(b, []byte("\n"))
	b = bytes.TrimSuffix(b, []byte("\r"))
	return b
}

// allocEphemeralPort 预分配显式回环临时端口（绕开 opencode serve --port 0 回退 4096 的实测陷阱）。
func allocEphemeralPort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, fmt.Errorf("预分配回环临时端口失败: %w", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	if err := ln.Close(); err != nil {
		return 0, fmt.Errorf("释放临时端口探测监听失败: %w", err)
	}
	return port, nil
}

// buildBasicAuthHeader 按 opencode serve 约定构造 Basic Auth 头部（默认用户名 opencode）。
func buildBasicAuthHeader(username, password string) string {
	if password == "" {
		return ""
	}
	if username == "" {
		username = "opencode"
	}
	token := base64.StdEncoding.EncodeToString([]byte(username + ":" + password))
	return "Basic " + token
}

// buildIsolatedEnv 构造按次隔离的进程环境变量：
// 1. 隔离全部 XDG_* 与 OPENCODE_CONFIG_DIR 到本次会话目录，绝不修改 ~/.config/opencode；
// 2. 清洗会导致 Bun UnsupportedProxyProtocol 报错的 socks5:// 代理变量；
// 3. 通过 OPENCODE_CONFIG_CONTENT 透传单次 MCP 配置。
func buildIsolatedEnv(baseEnv []string, isoRoot string, spec spi.SpawnSpec, defaultMCPTimeoutMs int) ([]string, error) {
	dirs := map[string]string{
		"XDG_CONFIG_HOME":     filepath.Join(isoRoot, "xdg_config"),
		"OPENCODE_CONFIG_DIR": filepath.Join(isoRoot, "xdg_config", "opencode"),
		"XDG_DATA_HOME":       filepath.Join(isoRoot, "xdg_data"),
		"XDG_STATE_HOME":      filepath.Join(isoRoot, "xdg_state"),
		"XDG_CACHE_HOME":      filepath.Join(isoRoot, "xdg_cache"),
	}
	for _, p := range dirs {
		if err := os.MkdirAll(p, 0o700); err != nil {
			return nil, fmt.Errorf("创建隔离运行目录 %s 失败: %w", p, err)
		}
	}

	envMap := make(map[string]string, len(baseEnv)+len(spec.ExtraEnv)+8)
	for _, kv := range baseEnv {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		if isUnsupportedSocksProxy(k, v) {
			continue
		}
		envMap[k] = v
	}

	// 应用调用方透传的 ExtraEnv（同样过滤 socks5 代理）
	for k, v := range spec.ExtraEnv {
		if isUnsupportedSocksProxy(k, v) {
			delete(envMap, k)
			continue
		}
		envMap[k] = v
	}

	// 强制覆写隔离目录，彻底避开用户全局插件（如 moshi-hooks.ts）
	for k, v := range dirs {
		envMap[k] = v
	}

	// 通过 OPENCODE_CONFIG_CONTENT 单次注入 MCP 服务端配置与顶层 permission 策略（零全局文件改动）
	if spec.McpEndpointURL != "" {
		timeoutMs := defaultMCPTimeoutMs
		if raw := spec.ExtraEnv["NERV_OPENCODE_MCP_TIMEOUT_MS"]; raw != "" {
			if n, err := strconv.Atoi(raw); err == nil && n > 0 {
				timeoutMs = n
			}
		}
		cfgJSON, err := mergeMCPConfigContent(envMap["OPENCODE_CONFIG_CONTENT"], spec.McpEndpointURL, timeoutMs)
		if err != nil {
			return nil, err
		}
		envMap["OPENCODE_CONFIG_CONTENT"] = cfgJSON
	}
	if permCfg := buildOpenCodePermissionConfig(spec.PermissionMode); permCfg != nil {
		cfgJSON, err := mergePermissionConfigContent(envMap["OPENCODE_CONFIG_CONTENT"], permCfg)
		if err != nil {
			return nil, err
		}
		envMap["OPENCODE_CONFIG_CONTENT"] = cfgJSON
	}

	out := make([]string, 0, len(envMap))
	for k, v := range envMap {
		out = append(out, k+"="+v)
	}
	return out, nil
}

func isUnsupportedSocksProxy(key, val string) bool {
	switch key {
	case "ALL_PROXY", "all_proxy", "HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy":
		lv := strings.ToLower(strings.TrimSpace(val))
		return strings.HasPrefix(lv, "socks")
	default:
		return false
	}
}

// buildSanitizedOpenCodeProbeEnv 构造 Probe 版本探测用干净环境：
// 1. 剔除 Bun 不支持的 socks* 代理变量，避免触发 UnsupportedProxyProtocol 警告污染输出；
// 2. 隔离 XDG 与 OPENCODE_CONFIG_DIR，彻底避开用户全局插件告警。
func buildSanitizedOpenCodeProbeEnv(base []string, tempDir string) []string {
	out := make([]string, 0, len(base)+5)
	for _, entry := range base {
		k, v, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		if isUnsupportedSocksProxy(k, v) {
			continue
		}
		switch k {
		case "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_CACHE_HOME", "XDG_STATE_HOME", "OPENCODE_CONFIG_DIR":
			if tempDir != "" {
				continue
			}
		}
		out = append(out, entry)
	}
	if tempDir != "" {
		out = append(out,
			"XDG_CONFIG_HOME="+filepath.Join(tempDir, "config"),
			"XDG_DATA_HOME="+filepath.Join(tempDir, "data"),
			"XDG_CACHE_HOME="+filepath.Join(tempDir, "cache"),
			"XDG_STATE_HOME="+filepath.Join(tempDir, "state"),
			"OPENCODE_CONFIG_DIR="+filepath.Join(tempDir, "opencode-config"),
		)
	}
	return out
}

func mergeMCPConfigContent(existingJSON, mcpURL string, timeoutMs int) (string, error) {
	root := make(map[string]any)
	if strings.TrimSpace(existingJSON) != "" {
		if err := json.Unmarshal([]byte(existingJSON), &root); err != nil {
			return "", fmt.Errorf("解析已有 OPENCODE_CONFIG_CONTENT 失败: %w", err)
		}
	}
	mcpMap, _ := root["mcp"].(map[string]any)
	if mcpMap == nil {
		mcpMap = make(map[string]any)
	}
	entry := map[string]any{
		"type":    "remote",
		"url":     mcpURL,
		"enabled": true,
	}
	if timeoutMs > 0 {
		entry["timeout"] = timeoutMs
	}
	mcpMap["nerv"] = entry
	root["mcp"] = mcpMap
	raw, err := json.Marshal(root)
	if err != nil {
		return "", fmt.Errorf("序列化 OPENCODE_CONFIG_CONTENT 失败: %w", err)
	}
	return string(raw), nil
}

// buildOpenCodePermissionConfig 将 PermissionMode 映射为 opencode 原生顶层 "permission" 配置对象。
func buildOpenCodePermissionConfig(mode nervv1alpha1.PermissionMode) map[string]any {
	switch mode {
	case nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY:
		return map[string]any{
			"*":    "deny",
			"read": "allow",
			"glob": "allow",
			"grep": "allow",
			"list": "allow",
		}
	case nervv1alpha1.PermissionMode_PERMISSION_MODE_ASK:
		return map[string]any{
			"*":    "ask",
			"read": "allow",
			"glob": "allow",
			"grep": "allow",
			"list": "allow",
		}
	case nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE:
		return map[string]any{
			"*":                  "allow",
			"external_directory": "ask",
		}
	case nervv1alpha1.PermissionMode_PERMISSION_MODE_FULL_AUTO:
		return map[string]any{
			"*":                  "allow",
			"external_directory": "allow",
		}
	default:
		return nil
	}
}

func mergePermissionConfigContent(existingJSON string, permCfg map[string]any) (string, error) {
	root := make(map[string]any)
	if strings.TrimSpace(existingJSON) != "" {
		if err := json.Unmarshal([]byte(existingJSON), &root); err != nil {
			return "", fmt.Errorf("解析已有 OPENCODE_CONFIG_CONTENT 失败: %w", err)
		}
	}
	root["permission"] = permCfg
	raw, err := json.Marshal(root)
	if err != nil {
		return "", fmt.Errorf("序列化 OPENCODE_CONFIG_CONTENT(permission) 失败: %w", err)
	}
	return string(raw), nil
}

// buildPermissionOptions 构造 opencode 实测标定的 3 项结构化权限选项。
// 特别注意：实测 reply="always" 为实例/目录级规则并穿透兄弟会话，必须标 PERSISTENT_WORKSPACE + 主权签字。
func buildPermissionOptions() []*nervv1.PermissionOption {
	return []*nervv1.PermissionOption{
		{
			OptionId:                "once",
			Label:                   "仅本次允许 (once)",
			Scope:                   nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
			RequiresSovereignSignoff: false,
		},
		{
			OptionId:                "always",
			Label:                   "始终允许同类操作 (always，工作区/服务端实例级生效)",
			Scope:                   nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_WORKSPACE,
			RequiresSovereignSignoff: true,
		},
		{
			OptionId:                "reject",
			Label:                   "拒绝本次操作 (reject)",
			Scope:                   nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY,
			RequiresSovereignSignoff: false,
		},
	}
}

// mapOpenCodeErrorToCloseReason 将 OpenCode OpenAPI 错误联合体映射为规范 TurnCloseReason。
func mapOpenCodeErrorToCloseReason(errObj *openCodeErrObj) nervv1.TurnCloseReason {
	if errObj == nil {
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_UNKNOWN
	}
	switch errObj.Name {
	case "MessageAbortedError":
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED
	case "MessageOutputLengthError":
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_TRUNCATED
	case "APIError":
		if errObj.Data.StatusCode == 429 {
			return nervv1.TurnCloseReason_TURN_CLOSE_REASON_LIMIT_REACHED
		}
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED
	case "ProviderAuthError":
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED
	default:
		return nervv1.TurnCloseReason_TURN_CLOSE_REASON_UNKNOWN
	}
}

// normalizePermissionReply 校验并映射人类决策到 opencode 结构化枚举 (once | always | reject)。
func normalizePermissionReply(decision spi.PermissionDecision) (string, error) {
	opt := strings.ToLower(strings.TrimSpace(decision.OptionID))
	if opt == "" && decision.AnswerText != "" {
		return "once", nil
	}
	switch opt {
	case "once", "allow_once":
		if decision.Scope != nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_UNSPECIFIED &&
			decision.Scope != nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE {
			return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "once 选项与 Scope %v 冲突", decision.Scope)
		}
		return "once", nil
	case "always", "allow_always":
		if decision.Scope != nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_UNSPECIFIED &&
			decision.Scope != nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_WORKSPACE {
			return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "always 选项必须使用 PERSISTENT_WORKSPACE 作用域，实际为 %v", decision.Scope)
		}
		return "always", nil
	case "reject", "deny":
		if decision.Scope != nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_UNSPECIFIED &&
			decision.Scope != nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY {
			return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "reject 选项与 Scope %v 冲突", decision.Scope)
		}
		return "reject", nil
	default:
		return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "不支持的 opencode 权限答复选项: %q", decision.OptionID)
	}
}

func parseModelRef(raw string) *modelRef {
	prov, model, ok := strings.Cut(strings.TrimSpace(raw), "/")
	if !ok || prov == "" || model == "" {
		return nil
	}
	return &modelRef{ProviderID: prov, ModelID: model}
}

const base62Alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"

// formatAscendingMessageID 按 opencode 服务端 Identifier.ascending("message") 规范构造 48 位时间单调消息 ID：
// msg_<12位小写十六进制((unixMilli*0x1000+seq)&0xffffffffffff)><14位base62随机串>。
// 确保用户消息 ID 在字典序上严格小于随后生成的助手消息 ID，防止 SessionPrompt.loop() 误判未回复陷入死循环。
func formatAscendingMessageID(nowMilli int64, seq uint64) string {
	v := ((uint64(nowMilli) * 0x1000) + (seq & 0xfff)) & 0xffffffffffff
	var rnd [14]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		// 极罕见熵源故障时退化为确定性字节填充，仍保持 14 字符合法 base62 长度
		for i := range rnd {
			rnd[i] = byte(i + 1)
		}
	}
	var suffix [14]byte
	for i, b := range rnd {
		suffix[i] = base62Alphabet[int(b)%len(base62Alphabet)]
	}
	return fmt.Sprintf("msg_%012x%s", v, string(suffix[:]))
}
