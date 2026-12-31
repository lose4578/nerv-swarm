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
	"path/filepath"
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
	StaticTools      bool                                       // 静态暴露全部 9 枚主控工具（适配不支持 list_changed 的宿主如 Codex）
	MaxFrameBytes    int
	ProgressInterval time.Duration                              // 可选覆写 wait 进度保活间隔（零值默认 DefaultStdioProgressInterval）
	OnSwarmChanged   func(prevSwarmID, nextSwarmID string)      // 可选：会话绑定的活跃 swarm_id 变更或退出清理时触发（仅 prev != next）
}

// StdioProxyConfig 配置将外部宿主 Stdio MCP 实时代理至唯一运行中的 nerv-swarm serve 实例的参数。
type StdioProxyConfig struct {
	BaseURL          string                                     // 运行中的 nerv-swarm serve 基地址（如 http://127.0.0.1:7620）
	AuthToken        string                                     // 可选 Bearer / X-Nerv-Token 访问令牌
	WorkDir          string                                     // 默认项目工作目录（在 nerv(start|attach) 未显式指定或传入相对 work_dir 时自动解析）
	SwarmID          string                                     // 可选初始已附着蜂群 ID（非空时直接解锁 9 工具）
	AgentName        string                                     // 可选调用者名称（默认 coordinator）
	StaticTools      bool                                       // 静态暴露全部 9 枚主控工具（适配不支持 list_changed 的宿主如 Codex）
	HTTPClient       *http.Client                               // 可选自定义 HTTP 客户端（零值使用支持长阻塞 wait 且自动绕过回环代理的客户端）
	MaxFrameBytes    int                                        // 可选单行帧上限（零值使用 DefaultStdioMaxFrameBytes）
	ProgressInterval time.Duration                              // 可选覆写 wait 进度保活间隔（零值默认 DefaultStdioProgressInterval）
	OnSwarmChanged   func(prevSwarmID, nextSwarmID string)      // 可选：会话绑定的活跃 swarm_id 变更或退出清理时触发（仅 prev != next）
}

// ServeStdioProxy 启动外部宿主 Stdio MCP 代理循环：
// 未启群前默认仅暴露冻结的 1 工具 nerv（静态模式或 Codex 宿主则直接暴露 9 工具）；
// 通过唯一 nerv-swarm serve 的 /mcp/coordinator 执行 nerv(start|attach) 获取 swarm_id 后在动态模式推送
// notifications/tools/list_changed 解锁 9 工具（保留 nerv 以便随时调用 status/stop），后续全部工具调用实时透传至同一 serve 实例，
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
		StaticTools:      cfg.StaticTools,
		MaxFrameBytes:    cfg.MaxFrameBytes,
		ProgressInterval: cfg.ProgressInterval,
		OnSwarmChanged:   cfg.OnSwarmChanged,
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
	if ch := strings.TrimSpace(call.ClientHarness); ch != "" {
		req.Header.Set(HeaderClientHarness, ch)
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
	act = strings.ToLower(strings.TrimSpace(act))
	if act != "start" && act != "attach" {
		return rawArgs
	}
	wd, _ := m["work_dir"].(string)
	wd = strings.TrimSpace(wd)
	switch {
	case wd == "":
		m["work_dir"] = filepath.Clean(c.defaultDir)
	case !filepath.IsAbs(wd):
		m["work_dir"] = filepath.Clean(filepath.Join(c.defaultDir, wd))
	default:
		return rawArgs
	}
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

type mcpCancelledParams struct {
	RequestID json.RawMessage `json:"requestId"`
	Reason    string          `json:"reason,omitempty"`
}

func detectClientHarness(rawParams json.RawMessage) string {
	var p mcpInitializeParams
	if err := json.Unmarshal(rawParams, &p); err != nil || p.ClientInfo == nil {
		return ""
	}
	return detectClientHarnessName(p.ClientInfo.Name)
}

func detectClientHarnessName(name string) string {
	lower := strings.ToLower(strings.TrimSpace(name))
	if lower == "" {
		return ""
	}
	switch {
	case strings.Contains(lower, "claude"):
		return "claude"
	case strings.Contains(lower, "codex"):
		return "codex"
	case strings.Contains(lower, "antigravity") || lower == "agy" || strings.HasPrefix(lower, "agy-") || strings.HasPrefix(lower, "agy_"):
		return "antigravity"
	case strings.Contains(lower, "opencode"):
		return "opencode"
	case lower == "pi" || strings.HasPrefix(lower, "pi-") || strings.HasPrefix(lower, "pi_") || strings.HasPrefix(lower, "pi/") || strings.Contains(lower, "pi-coding") || strings.Contains(lower, "pi-agent"):
		return "pi"
	default:
		return ""
	}
}

func canonicalRequestID(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err == nil {
		return "s:" + s
	}
	var n json.Number
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	if err := dec.Decode(&n); err == nil {
		if iv, err := n.Int64(); err == nil {
			return "n:" + strconv.FormatInt(iv, 10)
		}
		if fv, err := n.Float64(); err == nil {
			return "n:" + strconv.FormatFloat(fv, 'f', -1, 64)
		}
	}
	return "raw:" + string(trimmed)
}

// ServeStdio 启动按行收发的 JSON-RPC 2.0 外部宿主 Stdio MCP 循环：
// 动态模式未建群时仅暴露 1 工具 nerv，成功执行 nerv(start|attach) 后推送 notifications/tools/list_changed 解锁 9 工具（保留 nerv）；
// 静态模式（StaticTools=true 或 Codex 宿主）直接暴露 9 工具并在无 swarmID 时透明自动附着当前目录活跃蜂群；
// nerv 保持同步执行以确保状态与通知因果顺序，其余 tools/call 在独立 goroutine 并发派发并支持 notifications/cancelled 即时取消。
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

	stdioCtx, stdioCancel := context.WithCancel(ctx)
	var callWG sync.WaitGroup

	var (
		stateMu       sync.RWMutex
		notifyMu      sync.Mutex
		swarmID       = strings.TrimSpace(opts.InitialSwarmID)
		unlocked      = swarmID != ""
		staticTools   = opts.StaticTools
		clientHarness = ""
	)
	// notifySwarmChange 串行化状态切换与外部回调，释放 stateMu 后再触发 OnSwarmChanged，确保严格因果序且零死锁。
	notifySwarmChange := func(mutate func() (prev, next string)) {
		notifyMu.Lock()
		defer notifyMu.Unlock()
		stateMu.Lock()
		prev, next := mutate()
		stateMu.Unlock()
		if prev != next && opts.OnSwarmChanged != nil {
			opts.OnSwarmChanged(prev, next)
		}
	}

	defer func() {
		stdioCancel()
		callWG.Wait()
		notifySwarmChange(func() (string, string) {
			prev := swarmID
			swarmID = ""
			unlocked = false
			return prev, ""
		})
	}()
	currentState := func() (sid string, isUnlocked, isStatic bool, harness string) {
		stateMu.RLock()
		sid, isUnlocked, isStatic, harness = swarmID, unlocked, staticTools, clientHarness
		stateMu.RUnlock()
		return
	}

	var (
		inFlightMu  sync.Mutex
		inFlight    = make(map[string]context.CancelFunc)
		inFlightSeq = make(map[string]uint64)
		nextCallSeq uint64
		attachMu    sync.Mutex
	)

	ensureStaticSwarmAttached := func(callCtx context.Context) (string, error) {
		attachMu.Lock()
		defer attachMu.Unlock()
		if err := callCtx.Err(); err != nil {
			return "", err
		}

		stateMu.RLock()
		existing := swarmID
		harness := clientHarness
		stateMu.RUnlock()
		if existing != "" {
			return existing, nil
		}

		attachMap := map[string]any{"action": "attach"}
		if wd := strings.TrimSpace(opts.DefaultWorkDir); wd != "" {
			attachMap["work_dir"] = wd
		}
		attachRaw, err := json.Marshal(attachMap)
		if err != nil {
			return "", err
		}
		res, err := backend.InvokeTool(callCtx, CallContext{
			AgentName:     agentName,
			Role:          RoleCoordinator,
			AgentRole:     core.AgentRoleCoordinator,
			Actor:         actor,
			WorkDir:       opts.DefaultWorkDir,
			ClientHarness: harness,
		}, "nerv", attachRaw)
		if err != nil {
			return "", err
		}
		if err := callCtx.Err(); err != nil {
			return "", err
		}
		nextID := extractSwarmID(res)
		if nextID == "" {
			return "", fmt.Errorf("自动附着未返回有效 swarm_id")
		}
		var resolved string
		notifySwarmChange(func() (string, string) {
			prev := swarmID
			if swarmID == "" {
				swarmID = nextID
				unlocked = true
			}
			resolved = swarmID
			return prev, swarmID
		})
		return resolved, nil
	}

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
		if err := stdioCtx.Err(); err != nil {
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

		// 客户端通知（无 id）：立即消费 notifications/cancelled，其余通知静默跳过。
		if len(req.ID) == 0 || bytes.Equal(bytes.TrimSpace(req.ID), []byte("null")) {
			if req.Method == "notifications/cancelled" {
				var cp mcpCancelledParams
				if json.Unmarshal(req.Params, &cp) == nil {
					if key := canonicalRequestID(cp.RequestID); key != "" {
						inFlightMu.Lock()
						cancelFn, ok := inFlight[key]
						delete(inFlight, key)
						delete(inFlightSeq, key)
						inFlightMu.Unlock()
						if ok && cancelFn != nil {
							cancelFn()
						}
					}
				}
			}
			continue
		}

		switch req.Method {
		case "initialize":
			detected := detectClientHarness(req.Params)
			stateMu.Lock()
			if detected != "" {
				clientHarness = detected
			}
			if clientHarness == "codex" {
				staticTools = true
			}
			listChanged := !staticTools
			stateMu.Unlock()
			if err := writeLine(rpcSuccessResponse(req.ID, buildInitializeResult(req.Params, listChanged, true))); err != nil {
				return err
			}

		case "ping":
			if err := writeLine(rpcSuccessResponse(req.ID, map[string]any{})); err != nil {
				return err
			}

		case "prompts/list":
			_, isUnlocked, isStatic, _ := currentState()
			activeRole := RolePreSwarm
			if isUnlocked || isStatic {
				activeRole = RoleCoordinator
			}
			if err := writeLine(rpcSuccessResponse(req.ID, buildPromptsListResult(activeRole))); err != nil {
				return err
			}

		case "prompts/get":
			_, isUnlocked, isStatic, _ := currentState()
			activeRole := RolePreSwarm
			if isUnlocked || isStatic {
				activeRole = RoleCoordinator
			}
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
			_, isUnlocked, isStatic, _ := currentState()
			var (
				raw []byte
				err error
			)
			if isStatic {
				raw, err = CanonicalStaticCoordinatorToolsListJSON()
			} else {
				activeRole := RolePreSwarm
				if isUnlocked {
					activeRole = RoleCoordinator
				}
				raw, err = CanonicalToolsListJSON(activeRole)
			}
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
			toolName := strings.TrimSpace(params.Name)
			curSwarmID, curUnlocked, curStatic, curHarness := currentState()

			// nerv 工具保持同步执行，严格保证 swarmID/unlocked 状态切换与 list_changed 通知的因果顺序。
			if toolName == "nerv" {
				callRole := RolePreSwarm
				if curUnlocked || curStatic {
					callRole = RoleCoordinator
				}
				callCtx := CallContext{
					SwarmID:       curSwarmID,
					AgentName:     agentName,
					Role:          callRole,
					AgentRole:     core.AgentRoleCoordinator,
					Actor:         actor,
					WorkDir:       opts.DefaultWorkDir,
					ClientHarness: curHarness,
				}
				result, callErr := backend.InvokeTool(stdioCtx, callCtx, toolName, params.Arguments)
				if callErr != nil {
					if werr := writeLine(rpcSuccessResponse(req.ID, mcpToolErrorResult(callErr))); werr != nil {
						return werr
					}
					continue
				}

				emitListChanged := false
				var na nervArgs
				_ = json.Unmarshal(params.Arguments, &na)
				switch strings.ToLower(strings.TrimSpace(na.Action)) {
				case "start", "attach":
					if nextID := extractSwarmID(result); nextID != "" {
						notifySwarmChange(func() (string, string) {
							prev := swarmID
							swarmID = nextID
							if !unlocked {
								unlocked = true
								if !staticTools {
									emitListChanged = true
								}
							}
							return prev, swarmID
						})
					}
				case "stop":
					notifySwarmChange(func() (string, string) {
						prev := swarmID
						wasUnlocked := unlocked
						unlocked = false
						swarmID = ""
						if wasUnlocked && !staticTools {
							emitListChanged = true
						}
						return prev, ""
					})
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
				continue
			}

			activeRole := RolePreSwarm
			if curUnlocked || curStatic {
				activeRole = RoleCoordinator
			}
			if !isToolCallPermitted(activeRole, toolName) {
				msg := fmt.Sprintf("当前状态 %q 不允许调用工具 %q", activeRole, toolName)
				if !curUnlocked && !curStatic {
					msg = fmt.Sprintf("蜂群尚未启动，请先调用 nerv(action=\"start\"|\"attach\") 再调用 %q", toolName)
				}
				if werr := writeLine(rpcErrorResponse(req.ID, rpcCodeForbidden, msg)); werr != nil {
					return werr
				}
				continue
			}

			reqID := bytes.Clone(req.ID)
			toolArgs := bytes.Clone(params.Arguments)
			progressTok := extractProgressToken(params.Meta)
			reqKey := canonicalRequestID(reqID)

			reqCtx, rawCancel := context.WithCancel(stdioCtx)
			var clientCancelled atomic.Bool
			cancelFromClient := func() {
				clientCancelled.Store(true)
				rawCancel()
			}
			nextCallSeq++
			mySeq := nextCallSeq
			if reqKey != "" {
				inFlightMu.Lock()
				inFlight[reqKey] = cancelFromClient
				inFlightSeq[reqKey] = mySeq
				inFlightMu.Unlock()
			}

			callWG.Add(1)
			go func(sid string, isStatic bool, harness string) {
				defer func() {
					if reqKey != "" {
						inFlightMu.Lock()
						if inFlightSeq[reqKey] == mySeq {
							delete(inFlight, reqKey)
							delete(inFlightSeq, reqKey)
						}
						inFlightMu.Unlock()
					}
					rawCancel()
					callWG.Done()
				}()

				if isStatic && sid == "" {
					resolvedID, attachErr := ensureStaticSwarmAttached(reqCtx)
					if clientCancelled.Load() || stdioCtx.Err() != nil {
						return
					}
					if attachErr != nil {
						_ = writeLine(rpcSuccessResponse(reqID, mcpToolErrorResult(
							fmt.Errorf("当前目录暂无活跃蜂群，请先调用 nerv(action=\"start\"|\"attach\") 启动或附着蜂群后再调用 %q（自动附着失败: %v）", toolName, attachErr),
						)))
						return
					}
					sid = resolvedID
				}

				callCtx := CallContext{
					SwarmID:       sid,
					AgentName:     agentName,
					Role:          RoleCoordinator,
					AgentRole:     core.AgentRoleCoordinator,
					Actor:         actor,
					WorkDir:       opts.DefaultWorkDir,
					ClientHarness: harness,
				}
				stopProgress := func() {}
				if toolName == "wait" && len(progressTok) > 0 {
					stopProgress = startWaitProgressKeepalive(reqCtx, progressInterval, progressTok, writeLine)
				}
				result, callErr := backend.InvokeTool(reqCtx, callCtx, toolName, toolArgs)
				stopProgress()
				if clientCancelled.Load() || stdioCtx.Err() != nil {
					return
				}
				if callErr != nil {
					_ = writeLine(rpcSuccessResponse(reqID, mcpToolErrorResult(callErr)))
					return
				}
				_ = writeLine(rpcSuccessResponse(reqID, mcpToolSuccessResult(result)))
			}(curSwarmID, curStatic, curHarness)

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
