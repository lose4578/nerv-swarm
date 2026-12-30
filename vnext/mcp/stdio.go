package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

// DefaultStdioMaxFrameBytes 为 Stdio JSON-RPC 单行帧上限（4 MiB，采用有界流读取，严禁使用 64KB 截断的 bufio.Scanner）。
const DefaultStdioMaxFrameBytes = 4 * 1024 * 1024

// DefaultStdioProgressInterval 为 wait 阻塞期间向宿主推送 MCP notifications/progress 的默认保活间隔。
const DefaultStdioProgressInterval = 15 * time.Second

const maxProxyHTTPBodyBytes = 32 * 1024 * 1024

// StdioClient 定义外部宿主 Stdio MCP 的可插拔后端（支持注入自定义 RPC 客户端或直连本机 *Engine）。
type StdioClient interface {
	InvokeTool(ctx context.Context, call CallContext, toolName string, rawArgs json.RawMessage) (any, error)
}

var _ StdioClient = (*Engine)(nil)

// StdioOptions 配置外部宿主 Stdio MCP 传输服务。
type StdioOptions struct {
	Engine           *Engine
	Client           StdioClient
	Actor            core.Actor
	AgentName        string
	DefaultWorkDir   string
	InitialSwarmID   string
	MaxFrameBytes    int
	ProgressInterval time.Duration // 可选覆写 wait 进度保活间隔（零值默认 DefaultStdioProgressInterval）
}

// StdioProxyConfig 配置将外部宿主 Stdio MCP 实时代理至唯一运行中的 nerv-swarm serve 实例的参数。
type StdioProxyConfig struct {
	BaseURL          string        // 运行中的 nerv-swarm serve 基地址（如 http://127.0.0.1:7620）
	AuthToken        string        // 可选 Bearer / X-Nerv-Token 访问令牌
	WorkDir          string        // 默认项目工作目录（在 nerv(start) 未显式指定 work_dir 时自动透传）
	SwarmID          string        // 可选初始已附着蜂群 ID（非空时直接解锁 8 工具）
	AgentName        string        // 可选调用者名称（默认 coordinator）
	HTTPClient       *http.Client  // 可选自定义 HTTP 客户端（零值使用支持长阻塞 wait 且自动绕过回环代理的客户端）
	MaxFrameBytes    int           // 可选单行帧上限（零值使用 DefaultStdioMaxFrameBytes）
	ProgressInterval time.Duration // 可选覆写 wait 进度保活间隔（零值默认 DefaultStdioProgressInterval）
}

// ServeStdioProxy 启动外部宿主 Stdio MCP 代理循环：
// 未启群前仅暴露冻结的 1 工具 nerv；通过唯一 nerv-swarm serve 的 /mcp/coordinator 执行 nerv(start|attach)
// 获取 swarm_id 后推送 notifications/tools/list_changed 解锁 6 工具，后续全部工具调用实时透传至同一 serve 实例，
// 彻底根除 nerv-swarm mcp 与 nerv-swarm serve 的双脑割裂。
func ServeStdioProxy(ctx context.Context, r io.Reader, w io.Writer, cfg StdioProxyConfig) error {
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if baseURL == "" {
		return fmt.Errorf("%w: ServeStdioProxy 必须提供非空 BaseURL", core.ErrInvalidArgument)
	}
	if !strings.HasPrefix(baseURL, "http://") && !strings.HasPrefix(baseURL, "https://") {
		baseURL = "http://" + baseURL
	}
	endpointURL := baseURL
	if !strings.HasSuffix(endpointURL, PathCoordinator) {
		endpointURL = baseURL + PathCoordinator
	}

	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = newLoopbackSafeHTTPClient()
	}

	agentName := strings.TrimSpace(cfg.AgentName)
	if agentName == "" {
		agentName = "coordinator"
	}

	proxyClient := &stdioHTTPProxyClient{
		endpointURL: endpointURL,
		authToken:   strings.TrimSpace(cfg.AuthToken),
		defaultDir:  strings.TrimSpace(cfg.WorkDir),
		agentName:   agentName,
		httpClient:  httpClient,
	}

	return ServeStdio(ctx, r, w, StdioOptions{
		Client:           proxyClient,
		AgentName:        agentName,
		DefaultWorkDir:   cfg.WorkDir,
		InitialSwarmID:   cfg.SwarmID,
		MaxFrameBytes:    cfg.MaxFrameBytes,
		ProgressInterval: cfg.ProgressInterval,
	})
}

type stdioHTTPProxyClient struct {
	endpointURL string
	authToken   string
	defaultDir  string
	agentName   string
	httpClient  *http.Client
	nextID      atomic.Int64
}

type proxyRPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

func (c *stdioHTTPProxyClient) InvokeTool(ctx context.Context, call CallContext, toolName string, rawArgs json.RawMessage) (any, error) {
	forwardArgs := c.prepareForwardArgs(toolName, rawArgs)
	paramsRaw, err := json.Marshal(mcpToolCallParams{
		Name:      toolName,
		Arguments: forwardArgs,
	})
	if err != nil {
		return nil, fmt.Errorf("构造远端 tools/call 参数失败: %w", err)
	}

	reqBody, err := json.Marshal(rpcRequest{
		JSONRPC: "2.0",
		ID:      json.RawMessage(strconv.FormatInt(c.nextID.Add(1), 10)),
		Method:  "tools/call",
		Params:  paramsRaw,
	})
	if err != nil {
		return nil, fmt.Errorf("序列化远端 JSON-RPC 请求失败: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpointURL, bytes.NewReader(reqBody))
	if err != nil {
		return nil, fmt.Errorf("创建远端 MCP HTTP 请求失败: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(HeaderRole, string(RoleCoordinator))
	agentName := strings.TrimSpace(call.AgentName)
	if agentName == "" {
		agentName = c.agentName
	}
	req.Header.Set(HeaderAgent, agentName)
	if sid := strings.TrimSpace(call.SwarmID); sid != "" {
		req.Header.Set(HeaderSwarm, sid)
	}
	if c.authToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.authToken)
		req.Header.Set(HeaderToken, c.authToken)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("转发 MCP 工具 %q 至 %s 失败: %w", toolName, c.endpointURL, err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxProxyHTTPBodyBytes+1))
	if err != nil {
		return nil, fmt.Errorf("读取远端 MCP 响应失败: %w", err)
	}
	if len(body) > maxProxyHTTPBodyBytes {
		return nil, fmt.Errorf("远端 MCP 响应体超过 %d 字节上限", maxProxyHTTPBodyBytes)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("远端 MCP 端点返回 HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var rpcResp proxyRPCResponse
	if err := json.Unmarshal(body, &rpcResp); err != nil {
		return nil, fmt.Errorf("解析远端 JSON-RPC 响应失败: %w", err)
	}
	if rpcResp.Error != nil {
		return nil, fmt.Errorf("远端 MCP 错误 (%d): %s", rpcResp.Error.Code, rpcResp.Error.Message)
	}

	var toolRes mcpToolCallResult
	if err := json.Unmarshal(rpcResp.Result, &toolRes); err != nil {
		return nil, fmt.Errorf("解析远端工具结果失败: %w", err)
	}

	var textParts []string
	for _, item := range toolRes.Content {
		if item.Text != "" {
			textParts = append(textParts, item.Text)
		}
	}
	joined := strings.Join(textParts, "\n")
	if toolRes.IsError {
		if joined == "" {
			joined = fmt.Sprintf("远端工具 %q 执行失败", toolName)
		}
		return nil, errors.New(joined)
	}
	if joined == "" {
		return map[string]any{}, nil
	}
	if json.Valid([]byte(joined)) {
		return json.RawMessage(joined), nil
	}
	return joined, nil
}

func (c *stdioHTTPProxyClient) prepareForwardArgs(toolName string, rawArgs json.RawMessage) json.RawMessage {
	trimmed := bytes.TrimSpace(rawArgs)
	if toolName != "nerv" || c.defaultDir == "" || len(trimmed) == 0 {
		return rawArgs
	}
	var m map[string]any
	if err := json.Unmarshal(trimmed, &m); err != nil || m == nil {
		return rawArgs
	}
	act, _ := m["action"].(string)
	if !strings.EqualFold(strings.TrimSpace(act), "start") {
		return rawArgs
	}
	if wd, ok := m["work_dir"].(string); ok && strings.TrimSpace(wd) != "" {
		return rawArgs
	}
	m["work_dir"] = c.defaultDir
	encoded, err := json.Marshal(m)
	if err != nil {
		return rawArgs
	}
	return encoded
}

func newLoopbackSafeHTTPClient() *http.Client {
	if dt, ok := http.DefaultTransport.(*http.Transport); ok {
		tr := dt.Clone()
		tr.Proxy = func(req *http.Request) (*url.URL, error) {
			if isLoopbackHost(req.URL.Hostname()) {
				return nil, nil
			}
			return http.ProxyFromEnvironment(req)
		}
		return &http.Client{Transport: tr}
	}
	return &http.Client{}
}

func isLoopbackHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	if h == "localhost" {
		return true
	}
	if ip := net.ParseIP(h); ip != nil && ip.IsLoopback() {
		return true
	}
	return false
}

// ServeStdio 启动按行收发的 JSON-RPC 2.0 外部宿主 Stdio MCP 循环：
// 未建群时仅暴露 1 工具 nerv；成功执行 nerv(start|attach) 后推送 notifications/tools/list_changed 解锁 6 工具。
func ServeStdio(ctx context.Context, r io.Reader, w io.Writer, opts StdioOptions) error {
	backend := opts.Client
	if backend == nil && opts.Engine != nil {
		backend = opts.Engine
	}
	if backend == nil {
		return fmt.Errorf("%w: ServeStdio 必须提供 Engine 或 Client", core.ErrInvalidArgument)
	}
	maxFrame := opts.MaxFrameBytes
	if maxFrame <= 0 {
		maxFrame = DefaultStdioMaxFrameBytes
	}
	progressInterval := opts.ProgressInterval
	if progressInterval <= 0 {
		progressInterval = DefaultStdioProgressInterval
	}

	agentName := strings.TrimSpace(opts.AgentName)
	if agentName == "" {
		agentName = "coordinator"
	}
	actor := opts.Actor
	if strings.TrimSpace(actor.OwnerID) == "" {
		actor.OwnerID = core.DefaultOwnerID
	}
	if strings.TrimSpace(actor.ID) == "" {
		actor.ID = agentName
	}
	if strings.TrimSpace(actor.Name) == "" {
		actor.Name = agentName
	}
	if !actor.Kind.Valid() {
		actor.Kind = core.ActorKindHuman
	}

	swarmID := strings.TrimSpace(opts.InitialSwarmID)
	unlocked := swarmID != ""

	br := bufio.NewReaderSize(r, 64*1024)
	var writeMu sync.Mutex
	writeLine := func(v any) error {
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		b = append(b, '\n')
		writeMu.Lock()
		defer writeMu.Unlock()
		_, err = w.Write(b)
		return err
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		line, err := readLineBounded(br, maxFrame)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			continue
		}

		var req rpcRequest
		if err := json.Unmarshal(trimmed, &req); err != nil {
			if werr := writeLine(rpcErrorResponse(nil, rpcCodeParseError, "非法 JSON-RPC 行")); werr != nil {
				return werr
			}
			continue
		}
		if req.Method == "" {
			if werr := writeLine(rpcErrorResponse(req.ID, rpcCodeInvalidRequest, "缺少 JSON-RPC method")); werr != nil {
				return werr
			}
			continue
		}

		// 客户端通知（无 id）静默消费。
		if len(req.ID) == 0 || string(req.ID) == "null" {
			continue
		}

		activeRole := RolePreSwarm
		if unlocked {
			activeRole = RoleCoordinator
		}

		switch req.Method {
		case "initialize":
			if err := writeLine(rpcSuccessResponse(req.ID, buildInitializeResult(req.Params, true, true))); err != nil {
				return err
			}

		case "ping":
			if err := writeLine(rpcSuccessResponse(req.ID, map[string]any{})); err != nil {
				return err
			}

		case "prompts/list":
			if err := writeLine(rpcSuccessResponse(req.ID, buildPromptsListResult(activeRole))); err != nil {
				return err
			}

		case "prompts/get":
			res, rpcErr := buildPromptsGetResult(activeRole, req.Params)
			if rpcErr != nil {
				if werr := writeLine(rpcErrorResponse(req.ID, rpcErr.Code, rpcErr.Message)); werr != nil {
					return werr
				}
				continue
			}
			if err := writeLine(rpcSuccessResponse(req.ID, res)); err != nil {
				return err
			}

		case "tools/list":
			raw, err := CanonicalToolsListJSON(activeRole)
			if err != nil {
				if werr := writeLine(rpcErrorResponse(req.ID, rpcCodeInvalidRequest, err.Error())); werr != nil {
					return werr
				}
				continue
			}
			if err := writeLine(rpcSuccessResponse(req.ID, json.RawMessage(raw))); err != nil {
				return err
			}

		case "tools/call":
			var params mcpToolCallParams
			if err := json.Unmarshal(req.Params, &params); err != nil || strings.TrimSpace(params.Name) == "" {
				if werr := writeLine(rpcErrorResponse(req.ID, rpcCodeInvalidParams, "tools/call 缺少有效工具名 name")); werr != nil {
					return werr
				}
				continue
			}

			if !isToolCallPermitted(activeRole, params.Name) {
				msg := fmt.Sprintf("当前状态 %q 不允许调用工具 %q", activeRole, params.Name)
				if !unlocked {
					msg = fmt.Sprintf("蜂群尚未启动，请先调用 nerv(action=\"start\"|\"attach\") 再调用 %q", params.Name)
				}
				if werr := writeLine(rpcErrorResponse(req.ID, rpcCodeForbidden, msg)); werr != nil {
					return werr
				}
				continue
			}

			callCtx := CallContext{
				SwarmID:   swarmID,
				AgentName: agentName,
				Role:      activeRole,
				AgentRole: core.AgentRoleCoordinator,
				Actor:     actor,
				WorkDir:   opts.DefaultWorkDir,
			}
			stopProgress := func() {}
			if params.Name == "wait" {
				if tok := extractProgressToken(params.Meta); len(tok) > 0 {
					stopProgress = startWaitProgressKeepalive(ctx, progressInterval, tok, writeLine)
				}
			}
			result, callErr := backend.InvokeTool(ctx, callCtx, params.Name, params.Arguments)
			stopProgress()
			if callErr != nil {
				if werr := writeLine(rpcSuccessResponse(req.ID, mcpToolErrorResult(callErr))); werr != nil {
					return werr
				}
				continue
			}

			emitListChanged := false
			if params.Name == "nerv" {
				var na nervArgs
				_ = json.Unmarshal(params.Arguments, &na)
				action := strings.ToLower(strings.TrimSpace(na.Action))
				switch action {
				case "start", "attach":
					if nextID := extractSwarmID(result); nextID != "" {
						swarmID = nextID
						if !unlocked {
							unlocked = true
							emitListChanged = true
						}
					}
				case "stop":
					if unlocked {
						unlocked = false
						swarmID = ""
						emitListChanged = true
					}
				}
			}

			if err := writeLine(rpcSuccessResponse(req.ID, mcpToolSuccessResult(result))); err != nil {
				return err
			}
			if emitListChanged {
				if err := writeLine(rpcNotification{
					JSONRPC: "2.0",
					Method:  "notifications/tools/list_changed",
				}); err != nil {
					return err
				}
			}

		default:
			if err := writeLine(rpcErrorResponse(req.ID, rpcCodeMethodNotFound, fmt.Sprintf("不支持的 MCP 方法 %q", req.Method))); err != nil {
				return err
			}
		}
	}
}

func extractProgressToken(meta *mcpToolCallMeta) json.RawMessage {
	if meta == nil {
		return nil
	}
	tok := bytes.TrimSpace(meta.ProgressToken)
	if len(tok) == 0 || bytes.Equal(tok, []byte("null")) || bytes.Equal(tok, []byte(`""`)) {
		return nil
	}
	return bytes.Clone(tok)
}

// startWaitProgressKeepalive 在 wait 长休眠期间按固定周期向宿主推送 MCP notifications/progress 保活，
// 返回的 stop 函数会严格停表并等待保活协程完全退出，确保绝不与最终响应交错或晚于响应写出。
func startWaitProgressKeepalive(
	ctx context.Context,
	interval time.Duration,
	token json.RawMessage,
	writeLine func(any) error,
) func() {
	if len(token) == 0 || interval <= 0 {
		return func() {}
	}
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	go func() {
		defer close(doneCh)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		progress := 0
		for {
			select {
			case <-stopCh:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				select {
				case <-stopCh:
					return
				case <-ctx.Done():
					return
				default:
				}
				progress++
				if err := writeLine(rpcNotification{
					JSONRPC: "2.0",
					Method:  "notifications/progress",
					Params: mcpProgressParams{
						ProgressToken: token,
						Progress:      progress,
						Message:       "waiting for swarm events",
					},
				}); err != nil {
					return
				}
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			close(stopCh)
			<-doneCh
		})
	}
}

func extractSwarmID(result any) string {
	switch v := result.(type) {
	case map[string]any:
		if id, ok := v["swarm_id"].(string); ok {
			return strings.TrimSpace(id)
		}
	default:
		b, err := json.Marshal(result)
		if err != nil {
			return ""
		}
		var m map[string]any
		if json.Unmarshal(b, &m) == nil {
			if id, ok := m["swarm_id"].(string); ok {
				return strings.TrimSpace(id)
			}
		}
	}
	return ""
}

// readLineBounded 使用 bufio.Reader.ReadSlice 实现有界单行读取，避免 bufio.Scanner 64KB 截断陷阱。
func readLineBounded(br *bufio.Reader, maxBytes int) ([]byte, error) {
	var buf []byte
	for {
		frag, err := br.ReadSlice('\n')
		if len(buf)+len(frag) > maxBytes {
			return nil, fmt.Errorf("%w: Stdio JSON-RPC 单行超过 %d 字节上限", core.ErrInvalidArgument, maxBytes)
		}
		buf = append(buf, frag...)
		if err == nil {
			return buf, nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(err, io.EOF) {
			if len(buf) > 0 {
				return buf, nil
			}
			return nil, io.EOF
		}
		return nil, err
	}
}
