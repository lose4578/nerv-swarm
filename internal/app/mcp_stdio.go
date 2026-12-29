package app

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/runtime/mcp"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	defaultMCPStdioListenAddr  = "127.0.0.1:7420"
	defaultMCPStdioWaitTimeout = 10 * time.Second
	defaultMCPStdioParkTimeout = 45 * time.Second

	// Codex 0.180.0 tui_extensions_statusline 原生多行状态栏协议常量。
	statuslineResourceURI  = "ui://nerv/statusline"
	statuslineResourceName = "statusline"
	statuslineToolTitle    = "NERV Swarm"
	statuslineProbeTimeout = 300 * time.Millisecond
)

// MCPStdioLauncher 用于在未发现运行中控制面时后台静默拉起本机 nervd standalone（测试可注入替身）。
type MCPStdioLauncher func(ctx context.Context, exePath, sockPath, listenAddr, homeDir string) error

// MCPStdioOptions 配置 nervd mcp-stdio 外部 Coordinator 一键原地绑定 MCP 服务器。
type MCPStdioOptions struct {
	Endpoint    string
	Token       string
	WorkDir     string
	HomeDir     string
	Harness     string
	Model       string
	Effort      string
	SwarmID     string
	NoAutostart bool
	WaitTimeout time.Duration
	ParkTimeout time.Duration

	// 可选同进程直连实例（优先用于嵌入场景与单元测试，零外部进程开销）。
	DirectNode *NodeInstance
	DirectHub  *HubInstance

	Launcher MCPStdioLauncher
	ErrOut   io.Writer
}

// RunMCPStdioArgs 解析 `nervd mcp-stdio [flags]` 参数并在 stdin/stdout 上运行标准 JSON-RPC 2.0 MCP 服务。
// 所有诊断日志仅输出到 stderr，严禁污染 stdout 的 JSON-RPC 帧流。
func RunMCPStdioArgs(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("nervd-mcp-stdio", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)

	opts := MCPStdioOptions{
		Endpoint: strings.TrimSpace(os.Getenv("NERV_ENDPOINT")),
		Token:    strings.TrimSpace(os.Getenv("NERV_TOKEN")),
		Harness:  strings.TrimSpace(os.Getenv("NERV_HOST_HARNESS")),
		Model:    strings.TrimSpace(os.Getenv("NERV_HOST_MODEL")),
		Effort:   strings.TrimSpace(os.Getenv("NERV_HOST_EFFORT")),
		ErrOut:   os.Stderr,
	}
	var waitMs int
	var parkSec int
	fs.StringVar(&opts.Endpoint, "endpoint", opts.Endpoint, "显式指定控制面端点（http://、https:// 或 unix://）")
	fs.StringVar(&opts.Token, "token", opts.Token, "显式指定 Bearer 认证令牌")
	fs.StringVar(&opts.WorkDir, "work-dir", "", "显式指定项目工作目录（默认自动取当前 $PWD）")
	fs.StringVar(&opts.HomeDir, "home", "", "覆写用户主目录（用于读取 ~/.nerv/credentials.json 与默认 UDS）")
	fs.StringVar(&opts.Harness, "harness", opts.Harness, "外部宿主 Coding Agent 名称提示（如 claude/codex/antigravity）")
	fs.StringVar(&opts.Model, "model", opts.Model, "外部宿主模型提示")
	fs.StringVar(&opts.Effort, "effort", opts.Effort, "外部宿主推理强度提示")
	fs.StringVar(&opts.SwarmID, "swarm-id", "", "可选：直接附着到既有 Swarm ID")
	fs.BoolVar(&opts.NoAutostart, "no-autostart", false, "未发现运行中 nervd 时禁用自动拉起 standalone")
	fs.IntVar(&waitMs, "wait-ms", int(defaultMCPStdioWaitTimeout/time.Millisecond), "自动拉起 nervd standalone 后等待就绪超时（毫秒）")
	fs.IntVar(&parkSec, "park-sec", int(defaultMCPStdioParkTimeout/time.Second), "swarm_park 有界等待窗口秒数（默认 45）")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if waitMs > 0 {
		opts.WaitTimeout = time.Duration(waitMs) * time.Millisecond
	}
	if parkSec > 0 {
		opts.ParkTimeout = time.Duration(parkSec) * time.Second
	}

	srv := NewMCPStdioServer(opts)
	return srv.Serve(ctx, os.Stdin, os.Stdout)
}

type stdioRPCRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type stdioRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

type stdioRPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *stdioRPCError  `json:"error,omitempty"`
}

type stdioRPCNotification struct {
	JSONRPC string `json:"jsonrpc"`
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
}

type storedCredRecord struct {
	Endpoint  string `json:"endpoint"`
	Token     string `json:"token"`
	Issuer    string `json:"issuer,omitempty"`
	SubjectID string `json:"subject_id,omitempty"`
	OwnerID   string `json:"owner_id,omitempty"`
}

type storedCredFile struct {
	CurrentEndpoint string                      `json:"current_endpoint,omitempty"`
	Endpoints       map[string]storedCredRecord `json:"endpoints"`
}

type stdioClients struct {
	endpoint       string
	baseURL        string
	webBaseURL     string
	token          string
	isLocal        bool
	httpClient     *http.Client
	swarm          nervv1connect.SwarmServiceClient
	collab         nervv1connect.CollabServiceClient
	stream         nervv1connect.StreamServiceClient
	mesh           nervv1connect.MeshServiceClient
	inbox          nervv1connect.InboxServiceClient
	federation     nervv1connect.FederationServiceClient
	diagnostic     nervv1connect.DiagnosticServiceClient
	agentLifecycle nervv1alpha1connect.AgentLifecycleServiceClient
}

// MCPStdioServer 实现按需延迟披露的外部 Coordinator MCP stdio 服务器。
type MCPStdioServer struct {
	opts MCPStdioOptions

	errOut io.Writer
	outMu  sync.Mutex
	out    io.Writer

	mu             sync.Mutex
	unlocked       bool
	clients        *stdioClients
	passiveClients *stdioClients
	directBackend  *appBackend

	// 绑定会话状态（首次 nerv_swarm 自举成功后冻结）。
	authorityID string
	ownerID     string
	subjectID   string
	projectID   string
	projectName string
	swarmID     string
	swarmTitle  string
	agentID     string
	agentName   string
	nodeID      string
	workDir     string
	consoleURL  string
	mcpBaseURL  string

	readCursors   map[string]uint64
	ownPostedSeqs map[uint64]bool
}

// NewMCPStdioServer 构造可独立测试的 MCPStdioServer 实例。
func NewMCPStdioServer(opts MCPStdioOptions) *MCPStdioServer {
	if opts.WaitTimeout <= 0 {
		opts.WaitTimeout = defaultMCPStdioWaitTimeout
	}
	if opts.ParkTimeout <= 0 {
		opts.ParkTimeout = defaultMCPStdioParkTimeout
	}
	errOut := opts.ErrOut
	if errOut == nil {
		errOut = os.Stderr
	}
	return &MCPStdioServer{
		opts:          opts,
		errOut:        errOut,
		readCursors:   make(map[string]uint64),
		ownPostedSeqs: make(map[uint64]bool),
	}
}

func (s *MCPStdioServer) logf(format string, args ...any) {
	if s.errOut != nil {
		fmt.Fprintf(s.errOut, "[nerv-mcp-stdio] "+format+"\n", args...)
	}
}

func (s *MCPStdioServer) writeJSONLine(v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	s.outMu.Lock()
	defer s.outMu.Unlock()
	if s.out == nil {
		return nil
	}
	_, err = s.out.Write(append(raw, '\n'))
	return err
}

func (s *MCPStdioServer) emitToolsListChanged() error {
	return s.writeJSONLine(stdioRPCNotification{
		JSONRPC: "2.0",
		Method:  "notifications/tools/list_changed",
	})
}

func (s *MCPStdioServer) writeResult(id json.RawMessage, result any) error {
	return s.writeJSONLine(stdioRPCResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result:  result,
	})
}

func (s *MCPStdioServer) writeError(id json.RawMessage, code int, msg string, data any) error {
	return s.writeJSONLine(stdioRPCResponse{
		JSONRPC: "2.0",
		ID:      id,
		Error: &stdioRPCError{
			Code:    code,
			Message: msg,
			Data:    data,
		},
	})
}

// Serve 在给定的输入输出流上逐行处理 NDJSON 格式的 MCP JSON-RPC 2.0 帧直至 EOF 或 ctx 取消。
func (s *MCPStdioServer) Serve(ctx context.Context, in io.Reader, out io.Writer) error {
	s.outMu.Lock()
	s.out = out
	s.outMu.Unlock()

	reader := bufio.NewReaderSize(in, 64*1024)
	for {
		if err := ctx.Err(); err != nil {
			return nil
		}
		line, err := readBoundedStdioLine(reader, mcp.DefaultBridgeMaxFrameBytes)
		if errors.Is(err, io.EOF) && len(line) == 0 {
			return nil
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			if hErr := s.handleFrame(ctx, trimmed); hErr != nil {
				return hErr
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
	}
}

func readBoundedStdioLine(r *bufio.Reader, maxBytes int) ([]byte, error) {
	var buf []byte
	for {
		chunk, isPrefix, err := r.ReadLine()
		if len(chunk) > 0 {
			if len(buf)+len(chunk) > maxBytes {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE, "JSON-RPC 单帧长度超过上限 %d", maxBytes)
			}
			buf = append(buf, chunk...)
		}
		if err != nil {
			return buf, err
		}
		if !isPrefix {
			return buf, nil
		}
	}
}

func (s *MCPStdioServer) handleFrame(ctx context.Context, raw []byte) error {
	var req stdioRPCRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return s.writeError(nil, -32700, "非法 JSON-RPC 载荷: "+err.Error(), nil)
	}

	switch req.Method {
	case "server/discover":
		return s.writeError(req.ID, -32601, "server/discover not enabled in stdio compat mode; use initialize", nil)

	case "initialize":
		var params struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		_ = json.Unmarshal(req.Params, &params)
		negotiated := mcp.ProtocolVersion20260728
		switch params.ProtocolVersion {
		case mcp.ProtocolVersionLegacyCompat, "2025-06-18", "2025-03-26", "2024-11-05":
			negotiated = params.ProtocolVersion
		}
		return s.writeResult(req.ID, map[string]any{
			"protocolVersion": negotiated,
			"serverInfo":      map[string]any{"name": "nerv-mcp-stdio", "version": "1.0.0"},
			"capabilities": map[string]any{
				"tools":     map[string]any{"listChanged": true},
				"resources": map[string]any{},
			},
		})

	case "notifications/initialized", "notifications/cancelled", "notifications/roots/list_changed":
		return nil

	case "ping":
		return s.writeResult(req.ID, map[string]any{})

	case "resources/list":
		return s.writeResult(req.ID, map[string]any{
			"resources": []map[string]any{
				{
					"name":        statuslineResourceName,
					"title":       statuslineToolTitle,
					"uri":         statuslineResourceURI,
					"description": "NERV Swarm 实时多行声明式状态栏",
					"mimeType":    "application/json",
				},
			},
		})

	case "resources/templates/list":
		return s.writeResult(req.ID, map[string]any{"resourceTemplates": []any{}})

	case "resources/read":
		return s.handleResourcesRead(ctx, req)

	case "prompts/list":
		return s.writeResult(req.ID, map[string]any{"prompts": []any{}})

	case "tools/list":
		specs := s.currentToolSpecs()
		rawTools, err := marshalStdioToolsListResult(specs)
		if err != nil {
			return s.writeError(req.ID, -32603, "序列化 tools/list 失败: "+err.Error(), nil)
		}
		return s.writeResult(req.ID, json.RawMessage(rawTools))

	case "tools/call":
		return s.handleToolsCall(ctx, req)

	default:
		if len(req.ID) == 0 {
			return nil
		}
		return s.writeError(req.ID, -32601, "未支持的方法: "+req.Method, nil)
	}
}

func nervSwarmToolSpec() mcp.ToolSpec {
	return mcp.ToolSpec{
		Name:        "nerv_swarm",
		Description: "仅在用户调用 /nerv 或要求拉起/管理 NERV 集群时调用；首次自动连接 Hub 或自启本机 nervd，原地绑定 Coordinator 并解锁完整协作工具。",
		Properties: []mcp.ToolProperty{
			{Name: "action", Type: "string", Description: "start(建群解锁)|attach(附着)|status|add(派成员)|title|retire|kill(不可逆)|stop", Enum: []string{"add", "attach", "kill", "retire", "start", "status", "stop", "title"}},
			{Name: "brief", Type: "string", Description: "start 目标或 add 公开简报"},
			{Name: "harness", Type: "string", Description: "add 驱动（省略继承）"},
			{Name: "model", Type: "string", Description: "add 模型（省略继承）"},
			{Name: "name", Type: "string", Description: "目标成员名或 ID"},
			{Name: "node_id", Type: "string", Description: "add 节点（省略默认本机）"},
			{Name: "permission_mode", Type: "string", Description: "add 权限（省略按角色默认）", Enum: []string{"ask", "auto_workspace", "full_auto", "read_only"}},
			{Name: "role", Type: "string", Description: "add 角色（默认 worker）", Enum: []string{"doc-gardener", "envoy", "monitor", "verifier", "worker"}},
			{Name: "swarm_id", Type: "string", Description: "start/attach 附着已有 Swarm ID"},
			{Name: "title", Type: "string", Description: "start/title 群标题"},
			{Name: "work_dir", Type: "string", Description: "工作目录（省略默认当前目录）"},
			{Name: "workspace", Type: "string", Description: "inherit(默认)|worktree", Enum: []string{"inherit", "worktree"}},
		},
		Required: []string{"action"},
	}
}

// marshalStdioToolsListResult 在规范 tools/list 输出中为 nerv_swarm 附加 Codex tui_extensions_statusline 入口元数据。
func marshalStdioToolsListResult(specs []mcp.ToolSpec) ([]byte, error) {
	base := mcp.MarshalToolsListResult(specs, false)
	var wrap struct {
		Tools []json.RawMessage `json:"tools"`
	}
	if err := json.Unmarshal(base, &wrap); err != nil {
		return nil, err
	}
	for i, rawTool := range wrap.Tools {
		var peek struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal(rawTool, &peek); err != nil || peek.Name != "nerv_swarm" {
			continue
		}
		var toolObj map[string]any
		if err := json.Unmarshal(rawTool, &toolObj); err != nil {
			return nil, err
		}
		toolObj["title"] = statuslineToolTitle
		toolObj["_meta"] = map[string]any{
			"openai/ui": map[string]any{
				"entrypoints": []map[string]string{
					{
						"type":        "statusline",
						"resourceUri": statuslineResourceURI,
					},
				},
			},
		}
		patched, err := json.Marshal(toolObj)
		if err != nil {
			return nil, err
		}
		wrap.Tools[i] = patched
		break
	}
	return json.Marshal(wrap)
}

var unlockedCoordinatorToolNames = map[string]bool{
	"swarm_ctl":    true,
	"board_post":   true,
	"board_read":   true,
	"swarm_park":   true,
	"dm_send":      true,
	"room_ctl":     true,
	"forum_browse": true,
	"forum_search": true,
	"forum_post":   true,
	"ref_get":      true,
	"nerv_skill":   true,
}

func (s *MCPStdioServer) currentToolSpecs() []mcp.ToolSpec {
	s.mu.Lock()
	unlocked := s.unlocked
	s.mu.Unlock()

	if !unlocked {
		return []mcp.ToolSpec{
			nervSwarmToolSpec(),
			mcp.NervSkillToolSpec(),
		}
	}
	specs := make([]mcp.ToolSpec, 0, 12)
	specs = append(specs, nervSwarmToolSpec())
	for _, ts := range mcp.ToolsForEndpoint(mcp.PathGatekeeper) {
		if unlockedCoordinatorToolNames[ts.Name] {
			specs = append(specs, ts)
		}
	}
	return specs
}

func (s *MCPStdioServer) isToolAllowed(name string) bool {
	if name == "nerv_swarm" || name == "nerv_skill" {
		return true
	}
	s.mu.Lock()
	unlocked := s.unlocked
	s.mu.Unlock()
	return unlocked && unlockedCoordinatorToolNames[name]
}

func (s *MCPStdioServer) handleToolsCall(ctx context.Context, req stdioRPCRequest) error {
	var params struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	}
	if err := json.Unmarshal(req.Params, &params); err != nil {
		return s.writeError(req.ID, -32602, "非法 tools/call 参数: "+err.Error(), nil)
	}
	if !s.isToolAllowed(params.Name) {
		return s.writeError(req.ID, -32601, fmt.Sprintf("工具 %q 当前未解锁（请先调用 nerv_swarm(action=\"start\") 建群）", params.Name), map[string]string{
			"error_code": nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED.String(),
		})
	}
	rawArgs := params.Arguments
	if len(rawArgs) == 0 {
		rawArgs = []byte("{}")
	}

	result, err := s.executeTool(ctx, params.Name, rawArgs)
	if err != nil {
		code := spi.ErrorCodeOf(err)
		return s.writeError(req.ID, -32000, err.Error(), map[string]string{
			"error_code": code.String(),
		})
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		return s.writeError(req.ID, -32603, err.Error(), nil)
	}
	return s.writeResult(req.ID, map[string]any{
		"content": []map[string]any{
			{"type": "text", "text": string(encoded)},
		},
		"structuredContent": result,
	})
}

func (s *MCPStdioServer) executeTool(ctx context.Context, name string, rawArgs json.RawMessage) (any, error) {
	switch name {
	case "nerv_skill":
		var args struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, err
		}
		return mcp.ExecuteNervSkill(args.Name)

	case "nerv_swarm":
		return s.execNervSwarm(ctx, rawArgs)

	case "swarm_park":
		return s.execSwarmPark(ctx, rawArgs)

	case "swarm_ctl", "board_post", "board_read", "dm_send", "room_ctl",
		"forum_browse", "forum_search", "forum_post", "ref_get":
		return s.execBoundTool(ctx, name, rawArgs)

	default:
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "未知工具 %q", name)
	}
}

// ---------------- 控制面自动发现、认证与静默自启 ----------------

func (s *MCPStdioServer) resolveHomeDir() string {
	if h := strings.TrimSpace(s.opts.HomeDir); h != "" {
		return h
	}
	h, _ := os.UserHomeDir()
	return h
}

func (s *MCPStdioServer) loadCredentials() *storedCredFile {
	home := s.resolveHomeDir()
	if home == "" {
		return nil
	}
	raw, err := os.ReadFile(filepath.Join(home, ".nerv", "credentials.json"))
	if err != nil {
		return nil
	}
	var cf storedCredFile
	if err := json.Unmarshal(raw, &cf); err != nil {
		s.logf("解析 credentials.json 失败: %v", err)
		return nil
	}
	return &cf
}

func (s *MCPStdioServer) ensureConnected(ctx context.Context) (*stdioClients, error) {
	s.mu.Lock()
	if s.clients != nil {
		cli := s.clients
		s.mu.Unlock()
		return cli, nil
	}
	s.mu.Unlock()

	// 路径 0：同进程直连 NodeInstance / HubInstance。
	if s.opts.DirectNode != nil || s.opts.DirectHub != nil {
		var listenURL, authorityID, ownerID, nodeID string
		var backend *appBackend
		if s.opts.DirectNode != nil {
			listenURL = s.opts.DirectNode.ListenURL
			authorityID = s.opts.DirectNode.Config.AuthorityID
			ownerID = s.opts.DirectNode.Config.OwnerID
			nodeID = s.opts.DirectNode.Config.NodeID
			backend = s.opts.DirectNode.backend
		} else {
			listenURL = s.opts.DirectHub.ListenURL
			authorityID = s.opts.DirectHub.Config.AuthorityID
			ownerID = s.opts.DirectHub.Config.OwnerID
			nodeID = s.opts.DirectHub.Config.NodeID
			backend = s.opts.DirectHub.backend
		}
		subject := defaultStdioSubject(ownerID)
		cli, err := s.buildClients(listenURL, s.opts.Token, authorityID, subject, ownerID, true)
		if err != nil {
			return nil, err
		}
		s.mu.Lock()
		oldPassive := s.passiveClients
		s.passiveClients = nil
		s.clients = cli
		s.directBackend = backend
		if s.authorityID == "" {
			s.authorityID = authorityID
		}
		if s.ownerID == "" {
			s.ownerID = ownerID
		}
		if s.subjectID == "" {
			s.subjectID = subject
		}
		if s.nodeID == "" {
			s.nodeID = nodeID
		}
		s.mu.Unlock()
		closeStdioClient(oldPassive)
		return cli, nil
	}

	creds := s.loadCredentials()

	// 优先级 1：显式 --endpoint / NERV_ENDPOINT。
	if explicitEP := strings.TrimSpace(s.opts.Endpoint); explicitEP != "" {
		tok := strings.TrimSpace(s.opts.Token)
		issuer, sub, owner := "", "", ""
		if creds != nil {
			if ent, ok := creds.Endpoints[strings.TrimRight(explicitEP, "/")]; ok {
				if tok == "" {
					tok = strings.TrimSpace(ent.Token)
				}
				issuer = strings.TrimSpace(ent.Issuer)
				sub = strings.TrimSpace(ent.SubjectID)
				owner = strings.TrimSpace(ent.OwnerID)
			}
		}
		cli, err := s.tryConnectEndpoint(ctx, explicitEP, tok, issuer, sub, owner, 3*time.Second)
		if err == nil {
			return cli, nil
		}
		if !isLocalEndpointURL(explicitEP) || s.opts.NoAutostart {
			return nil, fmt.Errorf("无法连接指定端点 %s: %w", explicitEP, err)
		}
		s.logf("本机指定端点 %s 尚未运行，尝试静默拉起 nervd standalone", explicitEP)
		return s.autostartAndConnect(ctx, explicitEP)
	}

	// 优先级 2：已登录远端 Hub（~/.nerv/credentials.json 的 current_endpoint）。
	if creds != nil && strings.TrimSpace(creds.CurrentEndpoint) != "" {
		ep := strings.TrimSpace(creds.CurrentEndpoint)
		ent := creds.Endpoints[strings.TrimRight(ep, "/")]
		tok := strings.TrimSpace(s.opts.Token)
		if tok == "" {
			tok = strings.TrimSpace(ent.Token)
		}
		cli, err := s.tryConnectEndpoint(ctx, ep, tok, ent.Issuer, ent.SubjectID, ent.OwnerID, 3*time.Second)
		if err == nil {
			return cli, nil
		}
		s.logf("已登录端点 %s 不可达（%v），回退探测本机 nervd", ep, err)
	}

	// 优先级 3：探测本机运行中的 nervd（UDS → 运行期回退 UDS → 127.0.0.1:7420）。
	home := s.resolveHomeDir()
	var localCandidates []string
	if home != "" {
		sock := filepath.Join(home, ".nerv", "nervd.sock")
		if _, err := os.Stat(sock); err == nil {
			localCandidates = append(localCandidates, "unix://"+sock)
		}
	}
	fbSock := fallbackRuntimeUDSPath(RoleStandalone, defaultDataDir(RoleStandalone))
	if fbSock != "" {
		if _, err := os.Stat(fbSock); err == nil {
			cand := "unix://" + fbSock
			if !slices.Contains(localCandidates, cand) {
				localCandidates = append(localCandidates, cand)
			}
		}
	}
	localCandidates = append(localCandidates, "http://"+defaultMCPStdioListenAddr)

	for _, cand := range localCandidates {
		if cli, err := s.tryConnectEndpoint(ctx, cand, s.opts.Token, "", "", "", 1500*time.Millisecond); err == nil {
			return cli, nil
		}
	}

	// 优先级 4：均不可达时静默后台拉起本机 nervd standalone 并等待就绪。
	if s.opts.NoAutostart {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "未发现可用 NERV 控制面且已设置 --no-autostart")
	}
	return s.autostartAndConnect(ctx, "")
}

func (s *MCPStdioServer) tryConnectEndpoint(
	ctx context.Context,
	endpoint, token, issuer, subject, owner string,
	timeout time.Duration,
) (*stdioClients, error) {
	isLocal := isLocalEndpointURL(endpoint)
	if subject == "" {
		subject = defaultStdioSubject(owner)
	}
	if owner == "" {
		owner = "owner_local"
		if strings.HasPrefix(subject, "owner_") {
			owner = subject
		}
	}
	if issuer == "" {
		issuer = "hub-local"
	}
	cli, err := s.buildClients(endpoint, token, issuer, subject, owner, isLocal)
	if err != nil {
		return nil, err
	}
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if _, err := cli.diagnostic.GetCapabilities(probeCtx, connect.NewRequest(&nervv1.GetCapabilitiesRequest{})); err != nil {
		return nil, err
	}
	// 读取 /auth/me 获取真实权威域与认证主体（失败不阻塞，继续使用推导身份）。
	authID, authOwner, authSub := s.fetchAuthMe(probeCtx, cli)
	if authID != "" {
		issuer = authID
	}
	if authOwner != "" {
		owner = authOwner
	}
	if authSub != "" {
		subject = authSub
	}
	// 用最新认证身份重建拦截器。
	cli, err = s.buildClients(endpoint, token, issuer, subject, owner, isLocal)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	oldPassive := s.passiveClients
	s.passiveClients = nil
	s.clients = cli
	s.authorityID = issuer
	s.ownerID = owner
	s.subjectID = subject
	s.mu.Unlock()
	closeStdioClient(oldPassive)
	return cli, nil
}

func (s *MCPStdioServer) fetchAuthMe(ctx context.Context, cli *stdioClients) (authorityID, ownerID, subjectID string) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, cli.baseURL+"/auth/me", nil)
	if err != nil {
		return "", "", ""
	}
	if cli.token != "" {
		req.Header.Set("Authorization", "Bearer "+cli.token)
	}
	resp, err := cli.httpClient.Do(req)
	if err != nil {
		return "", "", ""
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", "", ""
	}
	var me struct {
		AuthorityID string `json:"authority_id"`
		Principal   *struct {
			OwnerID   string `json:"owner_id"`
			SubjectID string `json:"subject_id"`
		} `json:"principal"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64*1024)).Decode(&me); err != nil {
		return "", "", ""
	}
	authorityID = strings.TrimSpace(me.AuthorityID)
	if me.Principal != nil {
		ownerID = strings.TrimSpace(me.Principal.OwnerID)
		subjectID = strings.TrimSpace(me.Principal.SubjectID)
	}
	return authorityID, ownerID, subjectID
}

func (s *MCPStdioServer) autostartAndConnect(ctx context.Context, targetEndpoint string) (*stdioClients, error) {
	home := s.resolveHomeDir()
	listenAddr := defaultMCPStdioListenAddr
	sockPath := ""
	if home != "" {
		cand := filepath.Join(home, ".nerv", "nervd.sock")
		if len(cand) < maxDefaultUDSPathLen && probeDirSupportsUDS(filepath.Dir(cand)) {
			sockPath = cand
		}
	}
	if sockPath == "" {
		sockPath = fallbackRuntimeUDSPath(RoleStandalone, defaultDataDir(RoleStandalone))
	}

	switch {
	case strings.HasPrefix(targetEndpoint, "unix://"):
		sockPath = strings.TrimPrefix(targetEndpoint, "unix://")
	case strings.HasPrefix(targetEndpoint, "http://"), strings.HasPrefix(targetEndpoint, "https://"):
		if u, err := url.Parse(targetEndpoint); err == nil && u.Host != "" {
			listenAddr = u.Host
		}
	}

	exePath, err := os.Executable()
	if err != nil {
		return nil, fmt.Errorf("定位当前 nervd 可执行文件失败: %w", err)
	}
	launcher := s.opts.Launcher
	if launcher == nil {
		launcher = defaultLaunchStandaloneForMCPStdio
	}
	s.logf("正在后台静默拉起本机 nervd standalone (listen=%s, uds=%s)", listenAddr, sockPath)
	if err := launcher(ctx, exePath, sockPath, listenAddr, home); err != nil {
		return nil, err
	}

	probeEndpoints := make([]string, 0, 2)
	if targetEndpoint != "" {
		probeEndpoints = append(probeEndpoints, targetEndpoint)
	}
	if sockPath != "" {
		ep := "unix://" + sockPath
		if !slices.Contains(probeEndpoints, ep) {
			probeEndpoints = append(probeEndpoints, ep)
		}
	}
	httpEP := "http://" + listenAddr
	if !slices.Contains(probeEndpoints, httpEP) {
		probeEndpoints = append(probeEndpoints, httpEP)
	}

	deadline := time.Now().Add(s.opts.WaitTimeout)
	var lastErr error
	for time.Now().Before(deadline) {
		for _, ep := range probeEndpoints {
			cli, err := s.tryConnectEndpoint(ctx, ep, s.opts.Token, "", "", "", 1*time.Second)
			if err == nil {
				return cli, nil
			}
			lastErr = err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	return nil, fmt.Errorf("已拉起本机 nervd standalone 但在 %s 内未就绪: %w", s.opts.WaitTimeout, lastErr)
}

func defaultLaunchStandaloneForMCPStdio(_ context.Context, exePath, sockPath, listenAddr, homeDir string) error {
	args := []string{"standalone", "--listen", listenAddr}
	if strings.TrimSpace(sockPath) != "" {
		if err := os.MkdirAll(filepath.Dir(sockPath), 0o700); err != nil {
			return fmt.Errorf("创建套接字目录失败: %w", err)
		}
		args = append(args, "--uds", sockPath)
	}

	logBase := homeDir
	if logBase == "" {
		logBase = os.TempDir()
	}
	logPath := filepath.Join(logBase, ".nerv", "logs", "nervd.log")
	pidPath := filepath.Join(logBase, ".nerv", "nervd.pid")
	if err := os.MkdirAll(filepath.Dir(logPath), 0o700); err != nil {
		return fmt.Errorf("创建日志目录失败: %w", err)
	}
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("打开 nervd 日志文件失败: %w", err)
	}
	defer logFile.Close()

	devNull, err := os.OpenFile(os.DevNull, os.O_RDONLY, 0)
	if err != nil {
		return err
	}
	defer devNull.Close()

	cmd := exec.Command(exePath, args...)
	cmd.Stdin = devNull
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("后台拉起 nervd standalone 失败: %w", err)
	}
	_ = os.WriteFile(pidPath, []byte(strconv.Itoa(cmd.Process.Pid)+"\n"), 0o600)
	return cmd.Process.Release()
}

type stdioHeaderInterceptor struct {
	issuer  string
	subject string
	owner   string
	token   string
}

func (i stdioHeaderInterceptor) apply(h http.Header) {
	if i.issuer != "" {
		h.Set(gateway.HeaderPrincipalIssuer, i.issuer)
	}
	if i.subject != "" {
		h.Set(gateway.HeaderPrincipalSubject, i.subject)
	}
	if i.owner != "" {
		h.Set(gateway.HeaderPrincipalOwner, i.owner)
	}
	if i.token != "" {
		h.Set("Authorization", "Bearer "+i.token)
	}
}

func (i stdioHeaderInterceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		i.apply(req.Header())
		return next(ctx, req)
	}
}

func (i stdioHeaderInterceptor) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return func(ctx context.Context, spec connect.Spec) connect.StreamingClientConn {
		conn := next(ctx, spec)
		i.apply(conn.RequestHeader())
		return conn
	}
}

func (i stdioHeaderInterceptor) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return next
}

func (s *MCPStdioServer) buildClients(endpoint, token, issuer, subject, owner string, isLocal bool) (*stdioClients, error) {
	ep := strings.TrimSpace(endpoint)
	var httpClient *http.Client
	var baseURL, webBaseURL string

	switch {
	case strings.HasPrefix(ep, "unix://"):
		sockPath := strings.TrimPrefix(ep, "unix://")
		if sockPath == "" {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "unix:// 套接字路径不能为空")
		}
		httpClient = &http.Client{
			Transport: &http.Transport{
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					var d net.Dialer
					return d.DialContext(ctx, "unix", sockPath)
				},
			},
		}
		baseURL = "http://unix"
		webBaseURL = "http://" + defaultMCPStdioListenAddr

	case strings.HasPrefix(ep, "http://"), strings.HasPrefix(ep, "https://"):
		baseURL = strings.TrimRight(ep, "/")
		webBaseURL = baseURL
		httpClient = &http.Client{
			Transport: &http.Transport{
				Proxy:       http.ProxyFromEnvironment,
				DialContext: (&net.Dialer{Timeout: 10 * time.Second}).DialContext,
			},
		}

	default:
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "不支持的端点协议: %q", ep)
	}

	opts := []connect.ClientOption{
		connect.WithInterceptors(stdioHeaderInterceptor{
			issuer:  issuer,
			subject: subject,
			owner:   owner,
			token:   token,
		}),
	}
	return &stdioClients{
		endpoint:       ep,
		baseURL:        baseURL,
		webBaseURL:     webBaseURL,
		token:          token,
		isLocal:        isLocal,
		httpClient:     httpClient,
		swarm:          nervv1connect.NewSwarmServiceClient(httpClient, baseURL, opts...),
		collab:         nervv1connect.NewCollabServiceClient(httpClient, baseURL, opts...),
		stream:         nervv1connect.NewStreamServiceClient(httpClient, baseURL, opts...),
		mesh:           nervv1connect.NewMeshServiceClient(httpClient, baseURL, opts...),
		inbox:          nervv1connect.NewInboxServiceClient(httpClient, baseURL, opts...),
		federation:     nervv1connect.NewFederationServiceClient(httpClient, baseURL, opts...),
		diagnostic:     nervv1connect.NewDiagnosticServiceClient(httpClient, baseURL, opts...),
		agentLifecycle: nervv1alpha1connect.NewAgentLifecycleServiceClient(httpClient, baseURL, opts...),
	}, nil
}

func isLocalEndpointURL(ep string) bool {
	if strings.HasPrefix(ep, "unix://") {
		return true
	}
	u, err := url.Parse(ep)
	if err != nil {
		return false
	}
	return isLoopbackListenHost(u.Hostname())
}

func defaultStdioSubject(ownerID string) string {
	if strings.TrimSpace(ownerID) != "" {
		return strings.TrimSpace(ownerID)
	}
	if u := strings.TrimSpace(os.Getenv("USER")); u != "" {
		return "human:" + u
	}
	return "human:local"
}

func (s *MCPStdioServer) makeOpKey(targetScope, prefix string) *nervv1.OpKey {
	s.mu.Lock()
	issuer := s.authorityID
	sub := s.subjectID
	if sub == "" {
		sub = s.agentID
	}
	s.mu.Unlock()
	if issuer == "" {
		issuer = "hub-local"
	}
	if sub == "" {
		sub = defaultStdioSubject("")
	}
	return &nervv1.OpKey{
		Issuer:      issuer,
		SubjectId:   sub,
		TargetScope: targetScope,
		OpId:        prefix + "-" + uuid.NewString(),
	}
}

// ---------------- nerv_swarm 与一键原地绑定 ----------------

func (s *MCPStdioServer) execNervSwarm(ctx context.Context, rawArgs json.RawMessage) (any, error) {
	var args struct {
		Action         string `json:"action"`
		SwarmID        string `json:"swarm_id"`
		Title          string `json:"title"`
		Brief          string `json:"brief"`
		Name           string `json:"name"`
		Role           string `json:"role"`
		Harness        string `json:"harness"`
		Model          string `json:"model"`
		NodeID         string `json:"node_id"`
		WorkDir        string `json:"work_dir"`
		Workspace      string `json:"workspace"`
		PermissionMode string `json:"permission_mode"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}

	action := strings.ToLower(strings.TrimSpace(args.Action))
	switch action {
	case "", "start":
		return s.bootstrapSwarm(ctx, args.SwarmID, args.Title, args.Brief, args.WorkDir)

	case "attach":
		targetSwarmID := strings.TrimSpace(args.SwarmID)
		if targetSwarmID == "" {
			targetSwarmID = strings.TrimSpace(s.opts.SwarmID)
		}
		if targetSwarmID == "" {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "nerv_swarm(attach) 必须提供 swarm_id")
		}
		return s.bootstrapSwarm(ctx, targetSwarmID, args.Title, args.Brief, args.WorkDir)

	case "status":
		hostHints := detectTerminalHostHints()
		s.mu.Lock()
		bound := s.unlocked
		s.mu.Unlock()
		if !bound {
			cli, err := s.ensureConnected(ctx)
			if err != nil {
				return nil, err
			}
			swResp, err := cli.swarm.ListSwarms(ctx, connect.NewRequest(&nervv1.ListSwarmsRequest{}))
			if err != nil {
				return nil, err
			}
			items := make([]map[string]any, 0, len(swResp.Msg.GetSwarms()))
			for _, sw := range swResp.Msg.GetSwarms() {
				items = append(items, map[string]any{
					"swarm_id":   sw.GetSwarmId(),
					"project_id": sw.GetProjectId(),
					"title":      sw.GetBrief().GetTitle(),
					"open_board": BuildSwarmConsoleURL(cli.webBaseURL, sw.GetSwarmId()),
				})
			}
			return map[string]any{
				"status":         "connected_unbound",
				"endpoint":       cli.endpoint,
				"swarms":         items,
				"open_board_tui": hostHints.OpenBoardTUI,
			}, nil
		}
		res, err := s.execBoundTool(ctx, "swarm_ctl", []byte(`{"action":"status"}`))
		if err != nil {
			return nil, err
		}
		if m, ok := res.(map[string]any); ok {
			s.mu.Lock()
			if s.consoleURL != "" {
				m["open_board"] = s.consoleURL
			}
			if s.swarmTitle != "" {
				m["title"] = s.swarmTitle
			}
			s.mu.Unlock()
			m["open_board_tui"] = hostHints.OpenBoardTUI
		}
		return res, nil

	case "add":
		s.mu.Lock()
		bound := s.unlocked
		s.mu.Unlock()
		if !bound {
			if _, err := s.bootstrapSwarm(ctx, args.SwarmID, args.Title, "", args.WorkDir); err != nil {
				return nil, err
			}
		}
		addPayload, _ := json.Marshal(map[string]any{
			"action":          "add",
			"name":            args.Name,
			"role":            args.Role,
			"harness":         args.Harness,
			"model":           args.Model,
			"node_id":         args.NodeID,
			"work_dir":        args.WorkDir,
			"workspace":       args.Workspace,
			"permission_mode": args.PermissionMode,
			"brief":           args.Brief,
		})
		return s.execBoundTool(ctx, "swarm_ctl", addPayload)

	case "title":
		title := strings.TrimSpace(args.Title)
		if title == "" {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "nerv_swarm(title) 必须提供非空 title")
		}
		s.mu.Lock()
		bound := s.unlocked
		swarmID := s.swarmID
		s.mu.Unlock()
		if !bound {
			return s.bootstrapSwarm(ctx, args.SwarmID, title, args.Brief, args.WorkDir)
		}
		cli, err := s.ensureConnected(ctx)
		if err != nil {
			return nil, err
		}
		return s.updateSwarmTitleViaRPC(ctx, cli, swarmID, title)

	case "kill", "retire":
		s.mu.Lock()
		bound := s.unlocked
		s.mu.Unlock()
		if !bound {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "尚未绑定 Swarm，无法执行 %s", action)
		}
		ctrlPayload, _ := json.Marshal(map[string]any{
			"action": action,
			"name":   args.Name,
		})
		return s.execBoundTool(ctx, "swarm_ctl", ctrlPayload)

	case "stop":
		cli, err := s.ensureConnected(ctx)
		if err != nil {
			return nil, err
		}
		s.mu.Lock()
		swarmID := s.swarmID
		if swarmID == "" {
			swarmID = strings.TrimSpace(args.SwarmID)
		}
		s.mu.Unlock()
		if swarmID == "" {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "尚未绑定 Swarm，无法执行 stop")
		}
		reason := strings.TrimSpace(args.Brief)
		if reason == "" {
			reason = "coordinator requested swarm stop"
		}
		resp, err := cli.swarm.EmergencyStop(ctx, connect.NewRequest(&nervv1.EmergencyStopRequest{
			OpKey:   s.makeOpKey("swarm:"+swarmID, "stop"),
			SwarmId: swarmID,
			Reason:  reason,
		}))
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"status":   "stopped",
			"swarm_id": swarmID,
			"result":   resp.Msg.GetResult(),
		}, nil

	default:
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法 nerv_swarm.action=%q", args.Action)
	}
}

func (s *MCPStdioServer) bootstrapSwarm(ctx context.Context, reqSwarmID, reqTitle, reqBrief, reqWorkDir string) (any, error) {
	cli, err := s.ensureConnected(ctx)
	if err != nil {
		return nil, err
	}

	targetSwarmID := strings.TrimSpace(reqSwarmID)
	if targetSwarmID == "" {
		targetSwarmID = strings.TrimSpace(s.opts.SwarmID)
	}

	// 若本会话已绑定同 Swarm，幂等返回。
	s.mu.Lock()
	if s.unlocked && (targetSwarmID == "" || targetSwarmID == s.swarmID) {
		out := s.sessionSummaryLocked("already_bound")
		s.mu.Unlock()
		return out, nil
	}
	directBackend := s.directBackend
	ownerID := s.ownerID
	s.mu.Unlock()

	workDir := strings.TrimSpace(reqWorkDir)
	if workDir == "" {
		workDir = strings.TrimSpace(s.opts.WorkDir)
	}
	if workDir == "" {
		if wd, wdErr := os.Getwd(); wdErr == nil {
			workDir = wd
		}
	}
	if workDir != "" {
		if norm, nErr := normalizeWorkDirPath(workDir); nErr == nil {
			workDir = norm
		}
	}
	canonicalRoot := workDir
	headSHA := ""
	if workDir != "" {
		if gitRoot, gErr := detectGitRepoRoot(ctx, workDir); gErr == nil && gitRoot != "" {
			canonicalRoot = canonicalComparePath(gitRoot)
			headSHA, _ = detectGitHeadCommit(ctx, canonicalRoot)
		}
	}
	projectName := strings.TrimSpace(filepath.Base(canonicalRoot))
	if projectName == "" || projectName == "." || projectName == string(filepath.Separator) {
		projectName = "default"
	}

	var (
		authorityID string
		projectID   string
		swarmID     string
		swarmTitle  string
		agentID     string
		agentName   string
		nodeID      string
		consoleURL  string
		mcpBaseURL  string
	)

	if directBackend != nil {
		sess, err := directBackend.AttachExternalCoordinator(ctx, ExternalCoordinatorRequest{
			OwnerID:    ownerID,
			SwarmID:    targetSwarmID,
			SwarmTitle: strings.TrimSpace(reqTitle),
			SwarmBrief: reqBrief,
			WorkDir:    workDir,
			Harness:    s.opts.Harness,
			Model:      s.opts.Model,
			Effort:     s.opts.Effort,
			WebBaseURL: cli.webBaseURL,
		})
		if err != nil {
			return nil, err
		}
		authorityID = sess.AuthorityID
		projectID = sess.ProjectID
		swarmID = sess.SwarmID
		swarmTitle = sess.Swarm.GetBrief().GetTitle()
		agentID = sess.AgentID
		agentName = sess.AgentName
		nodeID = sess.NodeID
		consoleURL = sess.ConsoleURL
		mcpBaseURL = sess.MCPBaseURL
		if sess.OwnerID != "" {
			ownerID = sess.OwnerID
		}
	} else {
		// ConnectRPC 路径：兼容本机独立运行的 nervd standalone 与远端 AWS Hub！
		proj, err := s.ensureProjectViaRPC(ctx, cli, ownerID, canonicalRoot, projectName)
		if err != nil {
			return nil, err
		}
		projectID = proj.GetProjectId()
		if proj.GetName() != "" {
			projectName = proj.GetName()
		}

		if targetSwarmID != "" {
			snap, err := cli.swarm.GetSwarmSnapshot(ctx, connect.NewRequest(&nervv1.GetSwarmSnapshotRequest{
				SwarmId: targetSwarmID,
			}))
			if err != nil {
				return nil, err
			}
			sw := snap.Msg.GetSwarm()
			swarmID = sw.GetSwarmId()
			authorityID = sw.GetAuthorityId()
			if sw.GetProjectId() != "" {
				projectID = sw.GetProjectId()
			}
			swarmTitle = sw.GetBrief().GetTitle()
			agentID = s.subjectID
			agentName = "coordinator"
			for _, ag := range snap.Msg.GetAgents() {
				if ag.GetRole() == "coordinator" && isExternalHostAgent(ag) && ag.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
					agentID = ag.GetAgentId()
					agentName = ag.GetName()
					nodeID = ag.GetNodeId()
					tokens := ag.GetDisplayMeta().GetTokens()
					if u := strings.TrimSpace(tokens[metaKeyMCPBaseURL]); u != "" {
						mcpBaseURL = u
					}
					if u := strings.TrimSpace(tokens[metaKeyConsoleURL]); u != "" {
						consoleURL = u
					}
					break
				}
			}
		} else {
			handoff := &nervv1.HandoffSnapshot{
				SchemaVersion: "nerv.handoff/v1",
				HandoffId:     "ho_" + uuid.NewString()[:8],
				CreatedAt:     timestamppb.Now(),
				Role:          "coordinator",
				Harness:       strings.TrimSpace(s.opts.Harness),
				Model:         strings.TrimSpace(s.opts.Model),
			}
			if canonicalRoot != "" {
				handoff.WorkspaceBinding = &nervv1.WorkspaceBinding{
					RepoId:     canonicalRoot,
					BaseCommit: headSHA,
				}
			}
			promResp, err := cli.swarm.PromoteSession(ctx, connect.NewRequest(&nervv1.PromoteSessionRequest{
				OpKey:     s.makeOpKey("project:"+projectID, "promote"),
				ProjectId: projectID,
				Handoff:   handoff,
			}))
			if err != nil {
				return nil, err
			}
			sw := promResp.Msg.GetSwarm()
			coord := promResp.Msg.GetCoordinator()
			swarmID = sw.GetSwarmId()
			authorityID = sw.GetAuthorityId()
			if sw.GetProjectId() != "" {
				projectID = sw.GetProjectId()
			}
			swarmTitle = strings.TrimSpace(sw.GetBrief().GetTitle())
			if wantTitle := strings.TrimSpace(reqTitle); wantTitle != "" && swarmTitle != wantTitle {
				prop, pErr := s.persistSwarmTitleViaRPC(ctx, cli, swarmID, sw.GetBrief().GetRev(), wantTitle)
				if pErr != nil {
					return nil, pErr
				}
				if prop != nil && prop.GetState() == nervv1.ProposalState_PROPOSAL_STATE_COMMITTED {
					swarmTitle = wantTitle
				}
			}
			if swarmTitle == "" {
				swarmTitle = projectName
			}
			if coord != nil {
				agentID = coord.GetAgentId()
				agentName = coord.GetName()
				nodeID = coord.GetNodeId()
				if coord.GetOwnerId() != "" {
					ownerID = coord.GetOwnerId()
				}
				tokens := coord.GetDisplayMeta().GetTokens()
				if u := strings.TrimSpace(tokens[metaKeyMCPBaseURL]); u != "" {
					mcpBaseURL = u
				}
				if u := strings.TrimSpace(tokens[metaKeyConsoleURL]); u != "" {
					consoleURL = u
				}
			}
		}
		if consoleURL == "" {
			consoleURL = BuildSwarmConsoleURL(cli.webBaseURL, swarmID)
		}
	}

	if consoleURL == "" {
		consoleURL = BuildSwarmConsoleURL(cli.webBaseURL, swarmID)
	}
	if agentName == "" {
		agentName = "coordinator"
	}

	s.mu.Lock()
	wasUnlocked := s.unlocked
	s.unlocked = true
	if authorityID != "" {
		s.authorityID = authorityID
	}
	if ownerID != "" {
		s.ownerID = ownerID
	}
	s.projectID = projectID
	s.projectName = projectName
	s.swarmID = swarmID
	s.swarmTitle = swarmTitle
	s.agentID = agentID
	s.agentName = agentName
	s.nodeID = nodeID
	s.workDir = workDir
	s.consoleURL = consoleURL
	s.mcpBaseURL = mcpBaseURL
	out := s.sessionSummaryLocked("started")
	s.mu.Unlock()

	// 若经 ConnectRPC 新建群且携带了初始 brief，自动上板作为首条任务背景。
	if directBackend == nil && strings.TrimSpace(reqBrief) != "" && targetSwarmID == "" {
		briefPayload, _ := json.Marshal(map[string]any{"body": reqBrief})
		_, _ = s.execBoundTool(ctx, "board_post", briefPayload)
	}

	// 首次解锁完整 Coordinator 工具面时，主动发出 notifications/tools/list_changed 通知客户端刷新工具表。
	if !wasUnlocked {
		if err := s.emitToolsListChanged(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (s *MCPStdioServer) sessionSummaryLocked(status string) map[string]any {
	out := map[string]any{
		"status":         status,
		"swarm_id":       s.swarmID,
		"project_id":     s.projectID,
		"agent_id":       s.agentID,
		"agent_name":     s.agentName,
		"authority_id":   s.authorityID,
		"node_id":        s.nodeID,
		"work_dir":       s.workDir,
		"open_board":     s.consoleURL,
		"open_board_tui": detectTerminalHostHints().OpenBoardTUI,
		"tools_unlocked": s.unlocked,
	}
	if s.clients != nil {
		out["endpoint"] = s.clients.endpoint
	}
	if s.swarmTitle != "" {
		out["title"] = s.swarmTitle
	}
	if s.projectID != "" {
		out["forum_scope"] = "project." + strings.TrimPrefix(s.projectID, "project.")
	}
	return out
}

func (s *MCPStdioServer) ensureProjectViaRPC(ctx context.Context, cli *stdioClients, ownerID, canonicalRoot, projectName string) (*nervv1.Project, error) {
	listed, err := cli.swarm.ListProjects(ctx, connect.NewRequest(&nervv1.ListProjectsRequest{}))
	if err != nil {
		return nil, err
	}
	var nameMatch *nervv1.Project
	for _, p := range listed.Msg.GetProjects() {
		if p == nil || strings.TrimSpace(p.GetProjectId()) == "" {
			continue
		}
		if ownerID != "" && p.GetOwnerId() != "" && p.GetOwnerId() != ownerID {
			continue
		}
		if canonicalRoot != "" {
			for _, repoID := range p.GetRepoIds() {
				if canonicalComparePath(repoID) == canonicalRoot {
					return p, nil
				}
			}
		}
		if nameMatch == nil && strings.EqualFold(strings.TrimSpace(p.GetName()), projectName) &&
			(canonicalRoot == "" || !projectHasConflictingPath(p, canonicalRoot)) {
			nameMatch = p
		}
	}
	if nameMatch != nil {
		return nameMatch, nil
	}
	var repoIDs []string
	if canonicalRoot != "" {
		repoIDs = []string{canonicalRoot}
	}
	created, err := cli.swarm.CreateProject(ctx, connect.NewRequest(&nervv1.CreateProjectRequest{
		OpKey:   s.makeOpKey("project:create:"+projectName, "proj"),
		Name:    projectName,
		RepoIds: repoIDs,
	}))
	if err != nil {
		return nil, err
	}
	return created.Msg.GetProject(), nil
}

// ---------------- 已解锁 Coordinator 工具执行（本机能力池 + 远端 Hub ConnectRPC 双路径） ----------------

func (s *MCPStdioServer) execBoundTool(ctx context.Context, name string, rawArgs json.RawMessage) (any, error) {
	s.mu.Lock()
	cli := s.clients
	isLocal := cli != nil && cli.isLocal
	mcpBaseURL := s.mcpBaseURL
	workDir := s.workDir
	nodeID := s.nodeID
	s.mu.Unlock()

	if cli == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "控制面尚未连接，请先调用 nerv_swarm(action=\"start\")")
	}

	// 本机 standalone / DirectNode 签发了专属能力路径时，优先直调静态 Gatekeeper MCP 端点池，
	// 复用完整 per-agent 身份归因与全量 L1 逻辑（若 add 省略 work_dir 且落本机则自动补齐检测到的 $PWD）。
	if isLocal && mcpBaseURL != "" {
		forwardArgs := rawArgs
		if name == "swarm_ctl" && workDir != "" {
			forwardArgs = s.injectLocalWorkDirIfNeeded(rawArgs, nodeID, workDir)
		}
		res, err := s.callLocalGatekeeperMCP(ctx, mcpBaseURL, name, forwardArgs)
		if err == nil {
			s.syncReadCursorFromToolResult(name, rawArgs, res)
			return res, nil
		}
		// 若仅是本地网络不可达则报错（遵循不掩盖根因原则），若是真实业务错误直接透传。
		return nil, err
	}

	// 远端 Hub（无 M4/M5 MCPPool）与 DirectHub 统一经标准 ConnectRPC 契约执行全部工具！
	switch name {
	case "swarm_ctl":
		return s.rpcSwarmCtl(ctx, cli, rawArgs)
	case "board_post":
		return s.rpcBoardPost(ctx, cli, rawArgs)
	case "board_read":
		return s.rpcBoardRead(ctx, cli, rawArgs)
	case "dm_send":
		return s.rpcDMSend(ctx, cli, rawArgs)
	case "room_ctl":
		return s.rpcRoomCtl(ctx, cli, rawArgs)
	case "forum_browse":
		return s.rpcForumBrowse(ctx, cli, rawArgs)
	case "forum_search":
		return s.rpcForumSearch(ctx, cli, rawArgs)
	case "forum_post":
		return s.rpcForumPost(ctx, cli, rawArgs)
	case "ref_get":
		return s.rpcRefGet(ctx, cli, rawArgs)
	default:
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "未知工具 %q", name)
	}
}

func (s *MCPStdioServer) injectLocalWorkDirIfNeeded(rawArgs json.RawMessage, localNodeID, workDir string) json.RawMessage {
	var m map[string]any
	if err := json.Unmarshal(rawArgs, &m); err != nil {
		return rawArgs
	}
	act, _ := m["action"].(string)
	if act != "add" {
		return rawArgs
	}
	if wd, _ := m["work_dir"].(string); strings.TrimSpace(wd) != "" {
		return rawArgs
	}
	targetNode, _ := m["node_id"].(string)
	if strings.TrimSpace(targetNode) != "" && localNodeID != "" && strings.TrimSpace(targetNode) != localNodeID {
		return rawArgs
	}
	m["work_dir"] = workDir
	encoded, err := json.Marshal(m)
	if err != nil {
		return rawArgs
	}
	return encoded
}

func (s *MCPStdioServer) callLocalGatekeeperMCP(ctx context.Context, mcpBaseURL, toolName string, rawArgs json.RawMessage) (any, error) {
	payload, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      toolName,
			"arguments": json.RawMessage(rawArgs),
		},
	})
	if err != nil {
		return nil, err
	}
	endpoint := strings.TrimRight(mcpBaseURL, "/") + mcp.PathGatekeeper
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("MCP-Protocol-Version", mcp.ProtocolVersion20260728)

	httpCli := &http.Client{Timeout: 60 * time.Second}
	resp, err := httpCli.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, mcp.DefaultBridgeMaxFrameBytes+1))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("调用本机 MCP 端点 %s 失败: HTTP %d: %s", mcp.PathGatekeeper, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var rpcResp struct {
		Result struct {
			StructuredContent any `json:"structuredContent"`
			Content           []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
		Error *struct {
			Code    int               `json:"code"`
			Message string            `json:"message"`
			Data    map[string]string `json:"data"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &rpcResp); err != nil {
		return nil, err
	}
	if rpcResp.Error != nil {
		if ecStr := rpcResp.Error.Data["error_code"]; ecStr != "" {
			if ecVal, ok := nervv1.ErrorCode_value[ecStr]; ok {
				return nil, spi.NewError(nervv1.ErrorCode(ecVal), "%s", rpcResp.Error.Message)
			}
		}
		return nil, errors.New(rpcResp.Error.Message)
	}
	if rpcResp.Result.StructuredContent != nil {
		return rpcResp.Result.StructuredContent, nil
	}
	if len(rpcResp.Result.Content) > 0 {
		var parsed any
		if err := json.Unmarshal([]byte(rpcResp.Result.Content[0].Text), &parsed); err == nil {
			return parsed, nil
		}
		return rpcResp.Result.Content[0].Text, nil
	}
	return map[string]any{}, nil
}

func (s *MCPStdioServer) syncReadCursorFromToolResult(toolName string, rawArgs json.RawMessage, res any) {
	if toolName == "board_post" {
		if m, ok := res.(map[string]any); ok {
			if rec, ok := m["receipt"].(map[string]any); ok {
				if ref, ok := rec["event_ref"].(map[string]any); ok {
					if seqF, ok := ref["seq"].(float64); ok && seqF > 0 {
						s.recordOwnPostSeq(uint64(seqF))
					}
				}
			}
		}
		return
	}
	if toolName != "board_read" {
		return
	}
	var args struct {
		ScopeRef string   `json:"scope_ref"`
		Selector string   `json:"selector"`
		Seqs     []uint64 `json:"seqs"`
		Tail     uint32   `json:"tail"`
	}
	_ = json.Unmarshal(rawArgs, &args)
	if len(args.Seqs) > 0 || args.Tail > 0 || strings.HasPrefix(strings.TrimSpace(args.Selector), "dm.") {
		return
	}
	m, ok := res.(map[string]any)
	if !ok {
		return
	}
	scopeRef := s.defaultBoardScopeRef(args.ScopeRef)
	if headF, ok := m["head"].(float64); ok && headF > 0 {
		s.advanceCursor(scopeRef, uint64(headF))
	}
}

func (s *MCPStdioServer) recordOwnPostSeq(seq uint64) {
	if seq == 0 {
		return
	}
	s.mu.Lock()
	s.ownPostedSeqs[seq] = true
	s.mu.Unlock()
}

func (s *MCPStdioServer) defaultBoardScopeRef(raw string) string {
	if t := strings.TrimSpace(raw); t != "" {
		return t
	}
	s.mu.Lock()
	authID := s.authorityID
	swarmID := s.swarmID
	s.mu.Unlock()
	return fmt.Sprintf("board://%s/%s/1", authID, swarmID)
}

func (s *MCPStdioServer) defaultForumScopeRef(raw string) (string, error) {
	scope := strings.TrimSpace(raw)
	s.mu.Lock()
	authID := s.authorityID
	projID := s.projectID
	s.mu.Unlock()
	if scope == "" {
		if projID == "" {
			return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, `当前 Swarm 未绑定 project_id，请显式传入 scope（如 "project.<id>" 或 "global"）`)
		}
		scope = "project." + strings.TrimPrefix(projID, "project.")
	}
	if strings.HasPrefix(scope, "forum://") {
		if _, err := spi.ParseScopeRef(scope); err != nil {
			return "", err
		}
		return scope, nil
	}
	full := fmt.Sprintf("forum://%s/%s/1", authID, scope)
	if _, err := spi.ParseScopeRef(full); err != nil {
		return "", err
	}
	return full, nil
}

func (s *MCPStdioServer) advanceCursor(scopeRef string, seq uint64) {
	if scopeRef == "" || seq == 0 {
		return
	}
	s.mu.Lock()
	if seq > s.readCursors[scopeRef] {
		s.readCursors[scopeRef] = seq
	}
	s.mu.Unlock()
}

func (s *MCPStdioServer) cursorSeq(scopeRef string) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readCursors[scopeRef]
}

// ---------------- swarm_park（外部 Coordinator 通用 45s 有界流式休眠等待） ----------------

type parkWatchTarget struct {
	scopeRef     string
	selector     string
	mentionsOnly bool
	parsed       spi.ParsedURI
}

type parkPreResult struct {
	lastSeq uint64
	headSeq uint64
	matched []*nervv1.BoardMessage
}

type parkWatchOutcome struct {
	idx      int
	scopeRef string
	headSeq  uint64
	msg      *nervv1.BoardMessage
	err      error
}

// persistSwarmTitleViaRPC 经由 FederationService.Propose + SignProposal 持久化更新 Swarm.Brief.Title。
// 仅同 Owner 单签法定人数当场提交后返回 PROPOSAL_STATE_COMMITTED；跨 Owner 多签待签时保持 PROPOSED 绝不伪报。
func (s *MCPStdioServer) persistSwarmTitleViaRPC(
	ctx context.Context,
	cli *stdioClients,
	swarmID string,
	baseRev uint64,
	title string,
) (*nervv1.ProposalChange, error) {
	if cli == nil || cli.federation == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "当前控制面未配置 FederationService，无法持久化更新 Swarm 标题")
	}
	typedDelta, err := json.Marshal(map[string]string{"title": title})
	if err != nil {
		return nil, err
	}
	propResp, err := cli.federation.Propose(ctx, connect.NewRequest(&nervv1.ProposeRequest{
		OpKey:        s.makeOpKey("swarm:"+swarmID, "swarm-title-propose"),
		ResourceKind: nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_SWARM_BRIEF,
		ResourceKey:  swarmID,
		BaseRev:      baseRev,
		TypedDelta:   typedDelta,
	}))
	if err != nil {
		return nil, fmt.Errorf("提交 Swarm(%s) 标题更新提案失败: %w", swarmID, err)
	}
	prop := propResp.Msg.GetProposal()
	if prop == nil {
		return nil, errors.New("FederationService.Propose 未返回提案对象")
	}
	if prop.GetState() == nervv1.ProposalState_PROPOSAL_STATE_COMMITTED {
		return prop, nil
	}
	myCardID := strings.TrimSpace(propResp.Msg.GetMyCardId())
	if myCardID == "" {
		return prop, nil
	}
	signResp, err := cli.federation.SignProposal(ctx, connect.NewRequest(&nervv1.SignProposalRequest{
		OpKey:           s.makeOpKey("swarm:"+swarmID, "swarm-title-sign"),
		ChangeId:        prop.GetChangeId(),
		CardId:          myCardID,
		ExpectedCardRev: 1,
		ChangeDigest:    prop.GetChangeDigest(),
	}))
	if err != nil {
		return nil, fmt.Errorf("签署 Swarm(%s) 标题更新提案 %s 失败: %w", swarmID, prop.GetChangeId(), err)
	}
	if signResp.Msg.GetProposal() != nil {
		prop = signResp.Msg.GetProposal()
	}
	return prop, nil
}

// updateSwarmTitleViaRPC 通过 ConnectRPC 持久化更新 Swarm 标题；仅在远端提案 COMMITTED 后更新本地状态并返回 updated。
func (s *MCPStdioServer) updateSwarmTitleViaRPC(ctx context.Context, cli *stdioClients, swarmID, title string) (any, error) {
	snapResp, err := cli.swarm.GetSwarmSnapshot(ctx, connect.NewRequest(&nervv1.GetSwarmSnapshotRequest{
		SwarmId: swarmID,
	}))
	if err != nil {
		return nil, fmt.Errorf("查询 Swarm(%s) 当前快照失败: %w", swarmID, err)
	}
	brief := snapResp.Msg.GetSwarm().GetBrief()
	if strings.TrimSpace(brief.GetTitle()) == title {
		s.mu.Lock()
		s.swarmTitle = title
		openBoard := s.consoleURL
		s.mu.Unlock()
		return map[string]any{
			"status":         "updated",
			"persisted":      true,
			"swarm_id":       swarmID,
			"title":          title,
			"open_board":     openBoard,
			"open_board_tui": detectTerminalHostHints().OpenBoardTUI,
		}, nil
	}

	prop, err := s.persistSwarmTitleViaRPC(ctx, cli, swarmID, brief.GetRev(), title)
	if err != nil {
		return nil, err
	}

	s.mu.Lock()
	openBoard := s.consoleURL
	if prop.GetState() == nervv1.ProposalState_PROPOSAL_STATE_COMMITTED {
		s.swarmTitle = title
	}
	s.mu.Unlock()

	if prop.GetState() == nervv1.ProposalState_PROPOSAL_STATE_COMMITTED {
		return map[string]any{
			"status":         "updated",
			"persisted":      true,
			"swarm_id":       swarmID,
			"title":          title,
			"change_id":      prop.GetChangeId(),
			"open_board":     openBoard,
			"open_board_tui": detectTerminalHostHints().OpenBoardTUI,
		}, nil
	}

	return map[string]any{
		"status":           "pending_signoff",
		"persisted":        false,
		"swarm_id":         swarmID,
		"proposed_title":   title,
		"change_id":        prop.GetChangeId(),
		"required_signers": prop.GetRequiredSigners(),
		"signed_by":        prop.GetSignedBy(),
		"open_board":       openBoard,
		"open_board_tui":   detectTerminalHostHints().OpenBoardTUI,
	}, nil
}

// isParkWindowTimeout 仅在父上下文未被取消且有界 parkCtx 自然触达 DeadlineExceeded 时返回 true。
// 任何提前发生的断连、鉴权失败、作用域错误或服务端提前关流均返回 false，严禁吞错转为 quiet。
func isParkWindowTimeout(parentCtx, parkCtx context.Context, err error) bool {
	if parentCtx.Err() != nil {
		return false
	}
	if !errors.Is(parkCtx.Err(), context.DeadlineExceeded) {
		return false
	}
	if err == nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	code := connect.CodeOf(err)
	return code == connect.CodeDeadlineExceeded || code == connect.CodeCanceled
}

func (s *MCPStdioServer) parseParkWatchTargets(rawMap map[string]json.RawMessage, defaultMentionsOnly bool) ([]parkWatchTarget, error) {
	type watchItem struct {
		ScopeRef     string `json:"scope_ref"`
		Selector     string `json:"selector"`
		MentionsOnly *bool  `json:"mentions_only"`
	}
	var watches []watchItem
	if rawW, hasW := rawMap["watches"]; hasW && string(rawW) != "null" {
		if err := json.Unmarshal(rawW, &watches); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法 watches 格式: %v", err)
		}
		if len(watches) == 0 {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "watches 不允许为空列表，省略该参数即监听全部已授权订阅")
		}
	}

	defaultScope := s.defaultBoardScopeRef("")
	if len(watches) == 0 {
		parsed, err := spi.ParseScopeRef(defaultScope)
		if err != nil {
			return nil, err
		}
		return []parkWatchTarget{{
			scopeRef:     defaultScope,
			selector:     "",
			mentionsOnly: defaultMentionsOnly,
			parsed:       parsed,
		}}, nil
	}

	type dedupKey struct {
		scopeRef string
		selector string
	}
	seen := make(map[dedupKey]int, len(watches))
	targets := make([]parkWatchTarget, 0, len(watches))
	for _, w := range watches {
		scope := strings.TrimSpace(w.ScopeRef)
		if scope == "" {
			scope = defaultScope
		}
		parsed, err := spi.ParseScopeRef(scope)
		if err != nil {
			return nil, err
		}
		selector := strings.TrimSpace(w.Selector)
		mo := defaultMentionsOnly
		if w.MentionsOnly != nil {
			mo = *w.MentionsOnly
		}
		key := dedupKey{scopeRef: scope, selector: selector}
		if idx, exists := seen[key]; exists {
			// 同作用域+选择器重复声明时取更宽的唤醒条件（任一 mentions_only=false 则全量唤醒）。
			targets[idx].mentionsOnly = targets[idx].mentionsOnly && mo
			continue
		}
		seen[key] = len(targets)
		targets = append(targets, parkWatchTarget{
			scopeRef:     scope,
			selector:     selector,
			mentionsOnly: mo,
			parsed:       parsed,
		})
	}
	return targets, nil
}

func (s *MCPStdioServer) execSwarmPark(ctx context.Context, rawArgs json.RawMessage) (any, error) {
	cli, err := s.ensureConnected(ctx)
	if err != nil {
		return nil, err
	}
	var rawMap map[string]json.RawMessage
	if err := json.Unmarshal(rawArgs, &rawMap); err != nil {
		return nil, err
	}
	mentionsOnly := true
	if rawMO, ok := rawMap["mentions_only"]; ok && string(rawMO) != "null" {
		if err := json.Unmarshal(rawMO, &mentionsOnly); err != nil {
			return nil, err
		}
	}

	targets, err := s.parseParkWatchTargets(rawMap, mentionsOnly)
	if err != nil {
		return nil, err
	}

	// 1. 并发预检全部去重作用域的未读队列：真实错误直接上抛（绝不吞错），任一命中立即唤醒返回。
	preCtx, preCancel := context.WithCancel(ctx)
	defer preCancel()

	preResults := make([]parkPreResult, len(targets))
	var (
		preWG       sync.WaitGroup
		preErrOnce  sync.Once
		preFirstErr error
	)
	for i, t := range targets {
		preWG.Add(1)
		go func(idx int, target parkWatchTarget) {
			defer preWG.Done()
			lastSeq := s.cursorSeq(target.scopeRef)
			var afterRef *nervv1.EventRef
			if lastSeq > 0 && target.parsed.StreamKey != nil {
				afterRef = &nervv1.EventRef{StreamKey: target.parsed.StreamKey, Seq: lastSeq}
			}
			preResp, rErr := cli.collab.ReadMessages(preCtx, connect.NewRequest(&nervv1.ReadMessagesRequest{
				ScopeRef: target.scopeRef,
				Channel:  target.selector,
				AfterRef: afterRef,
				Limit:    20,
			}))
			if rErr != nil {
				preErrOnce.Do(func() {
					preFirstErr = rErr
					preCancel()
				})
				return
			}
			headSeq := lastSeq
			var matched []*nervv1.BoardMessage
			if preResp != nil {
				for _, ref := range preResp.Msg.GetAppliedThrough() {
					if ref.GetSeq() > headSeq {
						headSeq = ref.GetSeq()
					}
				}
				for _, m := range preResp.Msg.GetMessages() {
					if m.GetRef().GetSeq() > headSeq {
						headSeq = m.GetRef().GetSeq()
					}
					if s.matchesParkMessage(m, target.mentionsOnly) {
						matched = append(matched, m)
					}
				}
			}
			preResults[idx] = parkPreResult{
				lastSeq: lastSeq,
				headSeq: headSeq,
				matched: matched,
			}
		}(i, t)
	}
	preWG.Wait()
	if preFirstErr != nil {
		return nil, preFirstErr
	}

	hitIdx := -1
	for i := range preResults {
		if len(preResults[i].matched) > 0 {
			hitIdx = i
			break
		}
	}
	if hitIdx >= 0 {
		// 仅推进命中作用域与无未读命中作用域的游标，避免丢弃其余作用域尚未交付的命中未读消息。
		s.advanceCursor(targets[hitIdx].scopeRef, preResults[hitIdx].headSeq)
		for i := range preResults {
			if i != hitIdx && len(preResults[i].matched) == 0 && preResults[i].headSeq > preResults[i].lastSeq {
				s.advanceCursor(targets[i].scopeRef, preResults[i].headSeq)
			}
		}
		return map[string]any{
			"status":    "woken",
			"scope_ref": targets[hitIdx].scopeRef,
			"head":      preResults[hitIdx].headSeq,
			"messages":  preResults[hitIdx].matched,
		}, nil
	}
	for i := range preResults {
		if preResults[i].headSeq > preResults[i].lastSeq {
			s.advanceCursor(targets[i].scopeRef, preResults[i].headSeq)
		}
	}

	// 2. 对全部监控作用域并发开启有界 45s TailScope 流式等待并扇入汇聚，
	// 任一作用域收到命中消息或真实错误立即取消其余协程并返回。
	parkCtx, parkCancel := context.WithTimeout(ctx, s.opts.ParkTimeout)
	defer parkCancel()

	latestHeads := make([]uint64, len(targets))
	for i := range preResults {
		latestHeads[i] = preResults[i].headSeq
	}
	var headMu sync.Mutex
	var tailWG sync.WaitGroup
	resultCh := make(chan parkWatchOutcome, len(targets))

	for i, t := range targets {
		tailWG.Add(1)
		go func(idx int, target parkWatchTarget, initHead uint64) {
			defer tailWG.Done()
			var afterRef *nervv1.EventRef
			if target.parsed.StreamKey != nil {
				afterRef = &nervv1.EventRef{StreamKey: target.parsed.StreamKey, Seq: initHead}
			}
			stream, sErr := cli.stream.TailScope(parkCtx, connect.NewRequest(&nervv1.TailScopeRequest{
				ScopeRef:       target.scopeRef,
				Channel:        target.selector,
				AfterRef:       afterRef,
				MaxBufferItems: 64,
			}))
			if sErr != nil {
				resultCh <- parkWatchOutcome{idx: idx, scopeRef: target.scopeRef, headSeq: initHead, err: sErr}
				return
			}
			defer stream.Close()

			head := initHead
			for stream.Receive() {
				msg := stream.Msg()
				if fm, ok := msg.GetFrame().(*nervv1.TailScopeResponse_Message); ok && fm.Message != nil {
					bm := fm.Message
					seq := bm.GetRef().GetSeq()
					if seq <= head {
						continue
					}
					head = seq
					headMu.Lock()
					latestHeads[idx] = head
					headMu.Unlock()
					if s.matchesParkMessage(bm, target.mentionsOnly) {
						resultCh <- parkWatchOutcome{
							idx:      idx,
							scopeRef: target.scopeRef,
							headSeq:  seq,
							msg:      bm,
						}
						return
					}
					s.advanceCursor(target.scopeRef, seq)
				}
			}
			if sErr := stream.Err(); sErr != nil {
				resultCh <- parkWatchOutcome{idx: idx, scopeRef: target.scopeRef, headSeq: head, err: sErr}
				return
			}
			if parkCtx.Err() == nil {
				resultCh <- parkWatchOutcome{
					idx:      idx,
					scopeRef: target.scopeRef,
					headSeq:  head,
					err:      fmt.Errorf("TailScope(%s) 在休眠窗口到期前意外关闭", target.scopeRef),
				}
				return
			}
			resultCh <- parkWatchOutcome{idx: idx, scopeRef: target.scopeRef, headSeq: head, err: parkCtx.Err()}
		}(i, t, preResults[i].headSeq)
	}

	for remaining := len(targets); remaining > 0; remaining-- {
		res := <-resultCh
		if res.msg != nil {
			parkCancel()
			tailWG.Wait()
			s.advanceCursor(res.scopeRef, res.headSeq)
			return map[string]any{
				"status":    "woken",
				"scope_ref": res.scopeRef,
				"head":      res.headSeq,
				"messages":  []*nervv1.BoardMessage{res.msg},
			}, nil
		}
		if res.err != nil && !isParkWindowTimeout(ctx, parkCtx, res.err) {
			parkCancel()
			tailWG.Wait()
			return nil, res.err
		}
	}
	tailWG.Wait()

	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	headMu.Lock()
	primaryHead := latestHeads[0]
	var heads map[string]uint64
	if len(targets) > 1 {
		heads = make(map[string]uint64, len(targets))
		for i, t := range targets {
			if latestHeads[i] > heads[t.scopeRef] {
				heads[t.scopeRef] = latestHeads[i]
			}
		}
	}
	headMu.Unlock()

	out := map[string]any{
		"status": "quiet",
		"head":   primaryHead,
		"hint":   "45 秒有界心跳窗口到期无新消息，属正常心跳状态；若仍在等待请直接续调 swarm_park",
	}
	if len(heads) > 0 {
		out["heads"] = heads
	}
	return out, nil
}

func (s *MCPStdioServer) matchesParkMessage(m *nervv1.BoardMessage, mentionsOnly bool) bool {
	if m == nil {
		return false
	}
	seq := m.GetRef().GetSeq()
	s.mu.Lock()
	selfID := s.agentID
	selfName := s.agentName
	selfSub := s.subjectID
	isOwnSeq := seq > 0 && s.ownPostedSeqs[seq]
	s.mu.Unlock()

	// 过滤自身发出的帖子（按已记录的本进程发帖 seq 或专属 agent_id），
	// 但保留同一人类 Owner 在 Web Console 发出的 @coordinator 指令，确保人机双向可唤醒。
	if isOwnSeq {
		return false
	}
	from := strings.TrimSpace(m.GetFrom())
	if from != "" && selfID != "" && from == selfID {
		return false
	}
	if !mentionsOnly {
		return true
	}
	targets := make(map[string]bool, 4)
	for _, id := range []string{selfID, selfName, selfSub, "coordinator", "all"} {
		if t := strings.ToLower(strings.TrimSpace(id)); t != "" {
			targets[t] = true
		}
	}
	for _, list := range [][]string{m.GetResolvedMentions(), m.GetExplicitMentions()} {
		for _, tok := range list {
			clean := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(tok), "@"))
			if targets[clean] {
				return true
			}
		}
	}
	// 正文显式点名兼容检查（如 @coordinator）。
	lowerBody := strings.ToLower(m.GetBody())
	for t := range targets {
		if t != "" && strings.Contains(lowerBody, "@"+t) {
			return true
		}
	}
	return false
}

// ---------------- ConnectRPC 远端 Hub 全套工具实现 ----------------

func (s *MCPStdioServer) rpcSwarmCtl(ctx context.Context, cli *stdioClients, rawArgs json.RawMessage) (any, error) {
	var rawMap map[string]any
	if err := json.Unmarshal(rawArgs, &rawMap); err != nil {
		return nil, err
	}
	for _, forbidden := range []string{"pid", "pgid", "argv", "command", "cmd"} {
		if _, ok := rawMap[forbidden]; ok {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "swarm_ctl 严禁接受原始进程参数 %q", forbidden)
		}
	}

	var args struct {
		Action         string `json:"action"`
		Name           string `json:"name"`
		Template       string `json:"template"`
		Brief          string `json:"brief"`
		TurnID         string `json:"turn_id"`
		NodeID         string `json:"node_id"`
		Harness        string `json:"harness"`
		Model          string `json:"model"`
		Effort         string `json:"effort"`
		WorkDir        string `json:"work_dir"`
		Workspace      string `json:"workspace"`
		PermissionMode string `json:"permission_mode"`
		Role           string `json:"role"`
		SteerBody      string `json:"steer_body"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}

	s.mu.Lock()
	swarmID := s.swarmID
	projectID := s.projectID
	ownerID := s.ownerID
	s.mu.Unlock()

	switch args.Action {
	case "nodes":
		nResp, err := cli.mesh.ListNodes(ctx, connect.NewRequest(&nervv1.ListNodesRequest{OwnerId: ownerID}))
		if err != nil {
			return nil, err
		}
		nodes := make([]mcp.SwarmNodeInfo, 0, len(nResp.Msg.GetNodes()))
		for _, n := range nResp.Msg.GetNodes() {
			info := mcp.SwarmNodeInfo{
				NodeID:    n.GetNodeId(),
				Hostname:  n.GetBeacon().GetHostname(),
				OS:        n.GetBeacon().GetOs(),
				Arch:      n.GetBeacon().GetArch(),
				State:     n.GetState().String(),
				Online:    n.GetOnline(),
				Harnesses: slices.Clone(n.GetBeacon().GetHarnesses()),
			}
			if n.GetState() == nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE && n.GetOnline() {
				if mResp, mErr := cli.agentLifecycle.ListNodeHarnessModels(ctx, connect.NewRequest(&nervv1alpha1.ListNodeHarnessModelsRequest{
					NodeId: n.GetNodeId(),
				})); mErr == nil && mResp != nil {
					info.Models = mResp.Msg.GetHarnesses()
				}
			}
			nodes = append(nodes, info)
		}
		return map[string]any{"nodes": nodes}, nil

	case "status", "list":
		agResp, err := cli.swarm.ListAgents(ctx, connect.NewRequest(&nervv1.ListAgentsRequest{SwarmId: swarmID}))
		if err != nil {
			return nil, err
		}
		var headSeq uint64
		if rd, rErr := cli.collab.ReadMessages(ctx, connect.NewRequest(&nervv1.ReadMessagesRequest{
			ScopeRef: s.defaultBoardScopeRef(""),
			Latest:   true,
			Limit:    1,
		})); rErr == nil && rd != nil {
			for _, ref := range rd.Msg.GetAppliedThrough() {
				if ref.GetSeq() > headSeq {
					headSeq = ref.GetSeq()
				}
			}
			for _, m := range rd.Msg.GetMessages() {
				if m.GetRef().GetSeq() > headSeq {
					headSeq = m.GetRef().GetSeq()
				}
			}
		}

		// 聚合未决审批卡，显式标注 pending_card 阻塞态。
		cardByInst := make(map[string]mcp.PendingCardBrief)
		var openCards []mcp.PendingCardBrief
		instSet := make(map[string]string, len(agResp.Msg.GetAgents()))
		for _, ag := range agResp.Msg.GetAgents() {
			if inst := strings.TrimSpace(ag.GetInstanceId()); inst != "" {
				instSet[inst] = ag.GetAgentId()
			}
		}
		if inbox, iErr := cli.inbox.ListInbox(ctx, connect.NewRequest(&nervv1.ListInboxRequest{IncludeResolved: false})); iErr == nil && inbox != nil {
			for _, item := range inbox.Msg.GetItems() {
				card := item.GetCard()
				if card == nil || card.GetState() != nervv1.CardState_CARD_STATE_OPEN {
					continue
				}
				inst := strings.TrimSpace(card.GetRequestKey().GetInstanceId())
				agID := ""
				if inst != "" {
					matched, ok := instSet[inst]
					if !ok {
						continue
					}
					agID = matched
				}
				cb := mcp.PendingCardBrief{
					CardID:     card.GetCardId(),
					Kind:       card.GetKind().String(),
					AgentID:    agID,
					InstanceID: inst,
					ActionType: card.GetActionType(),
					Summary:    card.GetOperatorSummaryUnsigned(),
					ShortCode:  card.GetShortCode(),
				}
				openCards = append(openCards, cb)
				if inst != "" {
					cardByInst[inst] = cb
				}
			}
		}

		members := make([]map[string]any, 0, len(agResp.Msg.GetAgents()))
		briefLines := make([]string, 0, len(agResp.Msg.GetAgents()))
		for _, ag := range agResp.Msg.GetAgents() {
			tokens := ag.GetDisplayMeta().GetTokens()
			wsMode := strings.TrimSpace(tokens["workspace_mode"])
			if wsMode == "" {
				wsMode = WorkspaceModeInherit
			}
			wtPath := strings.TrimSpace(tokens["worktree_path"])
			wtBranch := strings.TrimSpace(tokens["worktree_branch"])
			stateLabel := strings.ToLower(strings.TrimPrefix(ag.GetRuntimeState().String(), "RUNTIME_STATE_"))
			var pCard *mcp.PendingCardBrief
			if c, ok := cardByInst[strings.TrimSpace(ag.GetInstanceId())]; ok {
				cp := c
				pCard = &cp
				stateLabel = fmt.Sprintf("blocked(pending_card=%s)", c.CardID)
			} else if ag.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_BLOCKED && ag.GetBlockedReason() != "" {
				stateLabel = fmt.Sprintf("blocked(%s)", ag.GetBlockedReason())
			}

			entry := map[string]any{
				"agent_id":        ag.GetAgentId(),
				"name":            ag.GetName(),
				"swarm_id":        ag.GetSwarmId(),
				"project_id":      projectID,
				"node_id":         ag.GetNodeId(),
				"role":            ag.GetRole(),
				"harness":         ag.GetHarness(),
				"model":           ag.GetModel(),
				"effort":          tokens["effort"],
				"work_dir":        tokens["work_dir"],
				"permission_mode": tokens["permission_mode"],
				"workspace_mode":  wsMode,
				"ownership":       ag.GetOwnership().String(),
				"runtime_state":   ag.GetRuntimeState().String(),
				"state":           stateLabel,
				"turn_open":       ag.GetTurnOpen(),
				"quiesce_state":   ag.GetQuiesceState().String(),
				"blocked_reason":  ag.GetBlockedReason(),
			}
			if wtPath != "" {
				entry["worktree_path"] = wtPath
			}
			if wtBranch != "" {
				entry["worktree_branch"] = wtBranch
			}
			if pCard != nil {
				entry["pending_card"] = pCard.CardID
				if pCard.Summary != "" {
					entry["pending_card_summary"] = pCard.Summary
				}
			}
			members = append(members, entry)

			dn := ag.GetName()
			if dn == "" {
				dn = ag.GetAgentId()
			}
			line := fmt.Sprintf("%s(%s) %s", dn, ag.GetRole(), stateLabel)
			if wtBranch != "" {
				line += " worktree=" + wtBranch
			}
			briefLines = append(briefLines, line)
		}

		out := map[string]any{
			"swarm_id":   swarmID,
			"project_id": projectID,
			"head":       headSeq,
			"members":    members,
			"summary":    strings.Join(briefLines, " | "),
		}
		if projectID != "" {
			out["forum_scope"] = "project." + strings.TrimPrefix(projectID, "project.")
		}
		if len(openCards) > 0 {
			out["pending_cards"] = openCards
		}
		return out, nil

	case "add":
		permMode := parsePermissionModeToken(args.PermissionMode)
		if strings.TrimSpace(args.PermissionMode) != "" && permMode == nervv1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法 permission_mode=%q", args.PermissionMode)
		}
		var wb *nervv1.WorkspaceBinding
		wsMode := strings.ToLower(strings.TrimSpace(args.Workspace))
		switch wsMode {
		case "", WorkspaceModeInherit:
		case WorkspaceModeWorktree, WorkspaceModeShare:
			wb = &nervv1.WorkspaceBinding{WorktreeId: WorkspaceModeWorktree}
		default:
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法 workspace=%q（可选：inherit | worktree）", args.Workspace)
		}
		role := strings.TrimSpace(args.Role)
		if role == "" {
			role = strings.TrimSpace(args.Template)
		}
		if role == "" {
			role = "worker"
		}
		resp, err := cli.agentLifecycle.StartAgent(ctx, connect.NewRequest(&nervv1alpha1.StartAgentRequest{
			OpKey:            s.makeOpKey("swarm:"+swarmID, "add"),
			SwarmId:          swarmID,
			NodeId:           strings.TrimSpace(args.NodeID),
			Name:             strings.TrimSpace(args.Name),
			Role:             role,
			Harness:          strings.TrimSpace(args.Harness),
			Model:            strings.TrimSpace(args.Model),
			Effort:           strings.TrimSpace(args.Effort),
			WorkDir:          strings.TrimSpace(args.WorkDir),
			PermissionMode:   permMode,
			WorkspaceBinding: wb,
			InitialTaskBody:  args.Brief,
		}))
		if err != nil {
			return nil, err
		}
		ag := resp.Msg.GetAgent()
		return map[string]any{
			"status":   "started",
			"agent_id": ag.GetAgentId(),
			"name":     ag.GetName(),
			"node_id":  ag.GetNodeId(),
			"agent":    ag,
			"result":   resp.Msg.GetResult(),
		}, nil

	case "steer", "cancel_turn", "respawn", "retire", "kill":
		target := strings.TrimSpace(args.Name)
		if target == "" {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "swarm_ctl %s 必须指定目标 name 或 agent_id", args.Action)
		}
		target = s.resolveMemberNameRPC(ctx, cli, swarmID, target)
		steerBody := args.SteerBody
		if steerBody == "" {
			steerBody = args.Brief
		}
		if args.Action == "steer" && strings.TrimSpace(steerBody) == "" {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "swarm_ctl steer 必须指定 steer_body")
		}
		var ctrlAction nervv1.AgentControlAction
		switch args.Action {
		case "steer":
			ctrlAction = nervv1.AgentControlAction_AGENT_CONTROL_ACTION_STEER
		case "cancel_turn":
			ctrlAction = nervv1.AgentControlAction_AGENT_CONTROL_ACTION_CANCEL_TURN
		case "respawn":
			ctrlAction = nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RESPAWN_FROM_HANDOFF
		case "retire":
			ctrlAction = nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RETIRE
		case "kill":
			ctrlAction = nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL
		}
		resp, err := cli.swarm.ControlAgent(ctx, connect.NewRequest(&nervv1.ControlAgentRequest{
			OpKey:     s.makeOpKey("agent:"+target, args.Action),
			AgentId:   target,
			Action:    ctrlAction,
			TurnId:    strings.TrimSpace(args.TurnID),
			SteerBody: steerBody,
		}))
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"status": "ok",
			"action": args.Action,
			"agent":  resp.Msg.GetAgent(),
			"result": resp.Msg.GetResult(),
		}, nil

	default:
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法 swarm_ctl.action=%q", args.Action)
	}
}

func (s *MCPStdioServer) resolveMemberNameRPC(ctx context.Context, cli *stdioClients, swarmID, raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	resp, err := cli.swarm.ListAgents(ctx, connect.NewRequest(&nervv1.ListAgentsRequest{SwarmId: swarmID}))
	if err != nil || resp == nil {
		return trimmed
	}
	var byName string
	for _, ag := range resp.Msg.GetAgents() {
		if ag.GetAgentId() == trimmed {
			return ag.GetAgentId()
		}
		if ag.GetName() == trimmed {
			if byName == "" || ag.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
				byName = ag.GetAgentId()
			}
		}
	}
	if byName != "" {
		return byName
	}
	return trimmed
}

func (s *MCPStdioServer) rpcBoardPost(ctx context.Context, cli *stdioClients, rawArgs json.RawMessage) (any, error) {
	var args struct {
		ScopeRef string   `json:"scope_ref"`
		Selector string   `json:"selector"`
		Intent   string   `json:"intent"`
		Body     string   `json:"body"`
		Mentions []string `json:"mentions"`
		Parents  []string `json:"parents"`
		Round    uint32   `json:"round"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	if args.Body == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "board_post 缺少 body")
	}
	scopeRef := s.defaultBoardScopeRef(args.ScopeRef)
	parsed, err := spi.ParseScopeRef(scopeRef)
	if err != nil {
		return nil, err
	}
	if parsed.StreamKey.GetScopeKind() == nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT ||
		parsed.StreamKey.GetScopeKind() == nervv1.ScopeKind_SCOPE_KIND_FORUM_GLOBAL {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, `严禁对 board_post 传 scope_ref="forum://..."，请改用 forum_post`)
	}
	intentKind := nervv1.IntentKind_INTENT_KIND_MESSAGE
	switch args.Intent {
	case "", "message":
	case "done":
		intentKind = nervv1.IntentKind_INTENT_KIND_DONE
	case "round_entry":
		intentKind = nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY
		if args.Round == 0 {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_ROUND_MISMATCH, "round_entry 必须提供有效的 round >= 1")
		}
	default:
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法 board_post.intent=%q", args.Intent)
	}
	parents, err := s.resolveEventRefsRPC(ctx, cli, scopeRef, args.Parents)
	if err != nil {
		return nil, err
	}
	channel := strings.TrimSpace(args.Selector)
	if channel == "" && parsed.StreamKey.GetScopeKind() == nervv1.ScopeKind_SCOPE_KIND_SWARM {
		channel = "main"
	}
	targetScope, err := spi.StableStreamTargetScope(parsed.StreamKey)
	if err != nil {
		return nil, err
	}
	resp, err := cli.collab.PostMessage(ctx, connect.NewRequest(&nervv1.PostMessageRequest{
		OpKey:            s.makeOpKey(targetScope, "post"),
		ScopeRef:         scopeRef,
		Channel:          channel,
		Intent:           intentKind,
		Body:             args.Body,
		ExplicitMentions: args.Mentions,
		Parents:          parents,
		Round:            args.Round,
	}))
	if err != nil {
		return nil, err
	}
	if seq := resp.Msg.GetResult().GetReceipt().GetEventRef().GetSeq(); seq > 0 {
		s.recordOwnPostSeq(seq)
	}
	return resp.Msg.GetResult(), nil
}

func (s *MCPStdioServer) rpcBoardRead(ctx context.Context, cli *stdioClients, rawArgs json.RawMessage) (any, error) {
	var args struct {
		ScopeRef string   `json:"scope_ref"`
		Selector string   `json:"selector"`
		Seqs     []uint64 `json:"seqs"`
		Tail     uint32   `json:"tail"`
		Limit    uint32   `json:"limit"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	if len(args.Seqs) > 0 && args.Tail > 0 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "board_read 不能同时指定 seqs 与 tail")
	}
	if args.Limit == 0 {
		args.Limit = 20
	}
	scopeRef := s.defaultBoardScopeRef(args.ScopeRef)
	selector := strings.TrimSpace(args.Selector)

	if strings.HasPrefix(selector, "dm.") {
		return s.rpcBoardReadDM(ctx, cli, scopeRef, selector, args.Seqs, args.Tail, args.Limit)
	}

	req := &nervv1.ReadMessagesRequest{
		ScopeRef: scopeRef,
		Channel:  selector,
		Limit:    args.Limit,
	}
	advance := false
	switch {
	case len(args.Seqs) > 0:
		req.Seqs = args.Seqs
	case args.Tail > 0:
		req.Latest = true
		req.Limit = args.Tail
	default:
		advance = true
		if lastSeq := s.cursorSeq(scopeRef); lastSeq > 0 {
			if parsed, pErr := spi.ParseScopeRef(scopeRef); pErr == nil {
				req.AfterRef = &nervv1.EventRef{StreamKey: parsed.StreamKey, Seq: lastSeq}
			}
		}
	}
	resp, err := cli.collab.ReadMessages(ctx, connect.NewRequest(req))
	if err != nil {
		return nil, err
	}
	var head, maxMsgSeq uint64
	for _, ref := range resp.Msg.GetAppliedThrough() {
		if ref.GetSeq() > head {
			head = ref.GetSeq()
		}
	}
	for _, m := range resp.Msg.GetMessages() {
		if seq := m.GetRef().GetSeq(); seq > maxMsgSeq {
			maxMsgSeq = seq
		}
	}
	if maxMsgSeq > head {
		head = maxMsgSeq
	}
	advanced := false
	if advance && maxMsgSeq > 0 {
		s.advanceCursor(scopeRef, maxMsgSeq)
		advanced = true
	}
	return map[string]any{
		"messages":        resp.Msg.GetMessages(),
		"head":            head,
		"applied_through": resp.Msg.GetAppliedThrough(),
		"room_state":      resp.Msg.GetRoomState(),
		"cursor_advanced": advanced,
	}, nil
}

func (s *MCPStdioServer) rpcBoardReadDM(ctx context.Context, cli *stdioClients, scopeRef, selector string, seqs []uint64, tail, limit uint32) (any, error) {
	parsed, err := spi.ParseScopeRef(scopeRef)
	if err != nil {
		return nil, err
	}
	swarmID := parsed.StreamKey.GetScopeId()
	peer := strings.TrimSpace(strings.TrimPrefix(selector, "dm."))
	if strings.HasPrefix(selector, spi.DMChannelV2Prefix) {
		s.mu.Lock()
		self := s.subjectID
		s.mu.Unlock()
		if p1, p2, pErr := spi.ParseDMChannel(selector); pErr == nil {
			if self == p1 {
				peer = p2
			} else {
				peer = p1
			}
		}
	}
	peer = s.resolveMemberNameRPC(ctx, cli, swarmID, peer)
	dmKey := scopeRef + "#dm." + peer
	req := &nervv1.ReadDirectMessagesRequest{
		SwarmId: swarmID,
		Peer:    peer,
		Limit:   limit,
	}
	advance := false
	if tail > 0 {
		req.Latest = true
		req.Limit = tail
	} else if len(seqs) == 0 {
		advance = true
		if last := s.cursorSeq(dmKey); last > 0 {
			req.AfterRef = &nervv1.EventRef{StreamKey: parsed.StreamKey, Seq: last}
		}
	}
	resp, err := cli.collab.ReadDirectMessages(ctx, connect.NewRequest(req))
	if err != nil {
		return nil, err
	}
	msgs := resp.Msg.GetMessages()
	if len(seqs) > 0 {
		set := make(map[uint64]bool, len(seqs))
		for _, seq := range seqs {
			set[seq] = true
		}
		var filtered []*nervv1.BoardMessage
		for _, m := range msgs {
			if set[m.GetRef().GetSeq()] {
				filtered = append(filtered, m)
			}
		}
		msgs = filtered
	}
	var head, maxSeq uint64
	for _, ref := range resp.Msg.GetAppliedThrough() {
		if ref.GetSeq() > head {
			head = ref.GetSeq()
		}
	}
	for _, m := range msgs {
		if seq := m.GetRef().GetSeq(); seq > maxSeq {
			maxSeq = seq
		}
	}
	if maxSeq > head {
		head = maxSeq
	}
	advanced := false
	if advance && maxSeq > 0 {
		s.advanceCursor(dmKey, maxSeq)
		advanced = true
	}
	return map[string]any{
		"messages":        msgs,
		"head":            head,
		"applied_through": resp.Msg.GetAppliedThrough(),
		"cursor_advanced": advanced,
	}, nil
}

func (s *MCPStdioServer) rpcDMSend(ctx context.Context, cli *stdioClients, rawArgs json.RawMessage) (any, error) {
	var args struct {
		To   string `json:"to"`
		Body string `json:"body"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	if strings.TrimSpace(args.To) == "" || args.Body == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "dm_send 必须指定 to 与 body")
	}
	s.mu.Lock()
	swarmID := s.swarmID
	s.mu.Unlock()
	target := s.resolveMemberNameRPC(ctx, cli, swarmID, args.To)
	resp, err := cli.collab.SendDirectMessage(ctx, connect.NewRequest(&nervv1.SendDirectMessageRequest{
		OpKey:   s.makeOpKey("dm:"+swarmID+":"+target, "dm"),
		SwarmId: swarmID,
		To:      target,
		Body:    args.Body,
	}))
	if err != nil {
		return nil, err
	}
	return resp.Msg.GetResult(), nil
}

func (s *MCPStdioServer) rpcRoomCtl(ctx context.Context, cli *stdioClients, rawArgs json.RawMessage) (any, error) {
	var args struct {
		Action       string   `json:"action"`
		RoomID       string   `json:"room_id"`
		Rhythm       string   `json:"rhythm"`
		Kind         string   `json:"kind"`
		Topic        string   `json:"topic"`
		Participants []string `json:"participants"`
		Round        uint32   `json:"round"`
		Rounds       uint32   `json:"rounds"`
		Deadline     string   `json:"deadline"`
		TargetForum  string   `json:"target_forum"`
		SummaryTitle string   `json:"summary_title"`
		SummaryBody  string   `json:"summary_body"`
		IncludedRefs []string `json:"included_refs"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	rhythm := strings.TrimSpace(args.Rhythm)
	if rhythm == "" {
		rhythm = strings.TrimSpace(args.Kind)
	}
	if rhythm == "moderated" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "Wave 1 未启用 moderated 持麦模式")
	}
	roundNum := args.Round
	if roundNum == 0 {
		roundNum = args.Rounds
	}

	s.mu.Lock()
	authID := s.authorityID
	ownerID := s.ownerID
	selfSub := s.subjectID
	swarmID := s.swarmID
	projectID := s.projectID
	s.mu.Unlock()

	if args.Action == "list" {
		resp, err := cli.collab.ListRooms(ctx, connect.NewRequest(&nervv1.ListRoomsRequest{IncludeClosed: false}))
		if err != nil {
			return nil, err
		}
		items := make([]map[string]any, 0, len(resp.Msg.GetRooms()))
		for _, rm := range resp.Msg.GetRooms() {
			item := map[string]any{
				"room_id":        rm.GetConfig().GetScopeId(),
				"room_scope_ref": rm.GetRoomScopeRef(),
				"topic":          rm.GetConfig().GetTopic(),
				"rhythm":         rm.GetConfig().GetRhythm().String(),
				"project_id":     rm.GetProjectId(),
				"closed":         rm.GetClosed(),
			}
			if st := rm.GetState(); st != nil {
				item["round"] = st.GetRound()
				item["phase"] = st.GetPhase().String()
			}
			items = append(items, item)
		}
		return map[string]any{"rooms": items}, nil
	}

	roomID := strings.TrimSpace(args.RoomID)
	if roomID == "" {
		roomID = fmt.Sprintf("room-%d", time.Now().Unix())
	}
	roomRef := roomID
	if !strings.Contains(roomRef, "://") {
		roomRef = fmt.Sprintf("room://%s/%s/1", authID, roomID)
	} else if parsed, err := spi.ParseScopeRef(roomRef); err == nil && parsed.StreamKey != nil {
		roomID = parsed.StreamKey.GetScopeId()
	}

	resolveParts := func(rawList []string) []string {
		seen := make(map[string]struct{}, len(rawList))
		out := make([]string, 0, len(rawList))
		for _, raw := range rawList {
			trimmed := strings.TrimSpace(raw)
			if trimmed == "" {
				continue
			}
			cid := s.resolveMemberNameRPC(ctx, cli, swarmID, trimmed)
			if _, dup := seen[cid]; dup {
				continue
			}
			seen[cid] = struct{}{}
			out = append(out, cid)
		}
		return out
	}

	switch args.Action {
	case "create":
		effRhythm := rhythm
		if effRhythm == "" {
			effRhythm = "free_floor"
		}
		cfg := &nervv1.ScopeConfig{
			Preset:         "room_free_floor",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        roomID,
			Topic:          strings.TrimSpace(args.Topic),
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_MENTIONS_ONLY,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_FREE_FLOOR,
		}
		if effRhythm == "blind_round" {
			cfg.Preset = "room_blind_round"
			cfg.WakePolicy = nervv1.WakePolicy_WAKE_POLICY_ALL_MEMBERS
			cfg.Rhythm = nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND
			cfg.EscrowEnabled = true
		}
		voterIDs := resolveParts(args.Participants)
		callerIncluded := false
		for _, cid := range voterIDs {
			role := nervv1.RoomRole_ROOM_ROLE_VOTER
			if cid == selfSub {
				role = nervv1.RoomRole_ROOM_ROLE_MODERATOR
				callerIncluded = true
			}
			cfg.Participants = append(cfg.Participants, &nervv1.RoomParticipant{
				ParticipantId: cid,
				Principal: &nervv1.Principal{
					Issuer:    authID,
					SubjectId: cid,
					Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT,
					OwnerId:   ownerID,
				},
				Role: role,
			})
		}
		if !callerIncluded && selfSub != "" {
			cfg.Participants = append(cfg.Participants, &nervv1.RoomParticipant{
				ParticipantId: selfSub,
				Principal: &nervv1.Principal{
					Issuer:    authID,
					SubjectId: selfSub,
					Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN,
					OwnerId:   ownerID,
				},
				Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR,
			})
		}
		cResp, err := cli.collab.CreateRoom(ctx, connect.NewRequest(&nervv1.CreateRoomRequest{
			OpKey:     s.makeOpKey("room:"+roomID, "room-create"),
			ProjectId: projectID,
			Config:    cfg,
		}))
		if err != nil {
			return nil, err
		}
		createdRef := cResp.Msg.GetRoomScopeRef()
		out := map[string]any{
			"status":         "created",
			"room_id":        roomID,
			"room_scope_ref": createdRef,
			"rhythm":         effRhythm,
			"topic":          cfg.Topic,
			"participants":   voterIDs,
			"result":         cResp.Msg.GetResult(),
		}
		if effRhythm == "blind_round" && len(voterIDs) > 0 {
			spec := &nervv1.BlindRoundOpenSpec{
				Round:       1,
				PhaseRev:    1,
				PromptRef:   cfg.Topic,
				Voters:      voterIDs,
				MinQuorum:   uint32(len(voterIDs)),
				OnShortfall: nervv1.ShortfallPolicy_SHORTFALL_POLICY_VOID,
				EarlyReveal: nervv1.EarlyRevealPolicy_EARLY_REVEAL_POLICY_NONE,
			}
			if args.Deadline != "" {
				if ts, pErr := time.Parse(time.RFC3339, args.Deadline); pErr == nil {
					spec.Deadline = timestamppb.New(ts)
				}
			}
			oResp, err := cli.collab.ControlRoom(ctx, connect.NewRequest(&nervv1.ControlRoomRequest{
				OpKey:        s.makeOpKey("room:"+roomID, "room-open-r1"),
				RoomScopeRef: createdRef,
				Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_OPEN_ROUND,
				Round:        1,
				RoundSpec:    spec,
			}))
			if err != nil {
				return nil, err
			}
			out["round_opened"] = uint32(1)
			out["voters"] = voterIDs
			out["open_round_result"] = oResp.Msg.GetResult()
		}
		return out, nil

	case "open_round":
		if roundNum == 0 {
			roundNum = 1
		}
		voters := resolveParts(args.Participants)
		spec := &nervv1.BlindRoundOpenSpec{
			Round:       roundNum,
			PhaseRev:    1,
			PromptRef:   strings.TrimSpace(args.Topic),
			Voters:      voters,
			MinQuorum:   uint32(len(voters)),
			OnShortfall: nervv1.ShortfallPolicy_SHORTFALL_POLICY_VOID,
			EarlyReveal: nervv1.EarlyRevealPolicy_EARLY_REVEAL_POLICY_NONE,
		}
		if args.Deadline != "" {
			if ts, pErr := time.Parse(time.RFC3339, args.Deadline); pErr == nil {
				spec.Deadline = timestamppb.New(ts)
			}
		}
		resp, err := cli.collab.ControlRoom(ctx, connect.NewRequest(&nervv1.ControlRoomRequest{
			OpKey:        s.makeOpKey("room:"+roomID, "room-open"),
			RoomScopeRef: roomRef,
			Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_OPEN_ROUND,
			Round:        roundNum,
			RoundSpec:    spec,
		}))
		if err != nil {
			return nil, err
		}
		return resp.Msg, nil

	case "reveal_round", "void_round", "close", "invite", "promote_to_forum":
		ctrlReq := &nervv1.ControlRoomRequest{
			OpKey:        s.makeOpKey("room:"+roomID, "room-"+args.Action),
			RoomScopeRef: roomRef,
			Round:        roundNum,
			SummaryTitle: strings.TrimSpace(args.SummaryTitle),
			SummaryBody:  args.SummaryBody,
		}
		switch args.Action {
		case "reveal_round":
			if ctrlReq.Round == 0 {
				ctrlReq.Round = 1
			}
			ctrlReq.Action = nervv1.RoomControlAction_ROOM_CONTROL_ACTION_REVEAL_ROUND
		case "void_round":
			ctrlReq.Action = nervv1.RoomControlAction_ROOM_CONTROL_ACTION_VOID_ROUND
		case "close":
			ctrlReq.Action = nervv1.RoomControlAction_ROOM_CONTROL_ACTION_CLOSE
		case "invite":
			ctrlReq.Action = nervv1.RoomControlAction_ROOM_CONTROL_ACTION_INVITE
			for _, cid := range resolveParts(args.Participants) {
				ctrlReq.Participants = append(ctrlReq.Participants, &nervv1.RoomParticipant{
					ParticipantId: cid,
					Principal: &nervv1.Principal{
						Issuer:    authID,
						SubjectId: cid,
						Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT,
						OwnerId:   ownerID,
					},
					Role: nervv1.RoomRole_ROOM_ROLE_VOTER,
				})
			}
		case "promote_to_forum":
			ctrlReq.Action = nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_FORUM
			targetRef, err := s.defaultForumScopeRef(args.TargetForum)
			if err != nil {
				return nil, err
			}
			ctrlReq.TargetScopeRef = targetRef
			refs, err := s.resolveEventRefsRPC(ctx, cli, roomRef, args.IncludedRefs)
			if err != nil {
				return nil, err
			}
			ctrlReq.IncludedRefs = refs
		}
		resp, err := cli.collab.ControlRoom(ctx, connect.NewRequest(ctrlReq))
		if err != nil {
			return nil, err
		}
		return resp.Msg, nil

	default:
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法 room_ctl.action=%q", args.Action)
	}
}

func (s *MCPStdioServer) rpcForumBrowse(ctx context.Context, cli *stdioClients, rawArgs json.RawMessage) (any, error) {
	var args struct {
		Scope string `json:"scope"`
		Limit uint32 `json:"limit"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	scopeRef, err := s.defaultForumScopeRef(args.Scope)
	if err != nil {
		return nil, err
	}
	if args.Limit == 0 {
		args.Limit = 20
	}
	resp, err := cli.collab.BrowseForum(ctx, connect.NewRequest(&nervv1.BrowseForumRequest{
		ScopeRef: scopeRef,
		Limit:    args.Limit,
	}))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

func (s *MCPStdioServer) rpcForumSearch(ctx context.Context, cli *stdioClients, rawArgs json.RawMessage) (any, error) {
	var args struct {
		Scope string `json:"scope"`
		Query string `json:"query"`
		Limit uint32 `json:"limit"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	scopeRef, err := s.defaultForumScopeRef(args.Scope)
	if err != nil {
		return nil, err
	}
	if args.Limit == 0 {
		args.Limit = 20
	}
	resp, err := cli.collab.SearchForum(ctx, connect.NewRequest(&nervv1.SearchForumRequest{
		ScopeRef: scopeRef,
		Query:    args.Query,
		Limit:    args.Limit,
	}))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

func (s *MCPStdioServer) rpcForumPost(ctx context.Context, cli *stdioClients, rawArgs json.RawMessage) (any, error) {
	var args struct {
		Scope      string   `json:"scope"`
		Title      string   `json:"title"`
		Body       string   `json:"body"`
		Parents    []string `json:"parents"`
		SourceRefs []string `json:"source_refs"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	scopeRef, err := s.defaultForumScopeRef(args.Scope)
	if err != nil {
		return nil, err
	}
	parsed, err := spi.ParseScopeRef(scopeRef)
	if err != nil {
		return nil, err
	}
	parents, err := s.resolveEventRefsRPC(ctx, cli, scopeRef, args.Parents)
	if err != nil {
		return nil, err
	}
	targetScope, err := spi.StableStreamTargetScope(parsed.StreamKey)
	if err != nil {
		return nil, err
	}
	resp, err := cli.collab.PostMessage(ctx, connect.NewRequest(&nervv1.PostMessageRequest{
		OpKey:    s.makeOpKey(targetScope, "forum-post"),
		ScopeRef: scopeRef,
		Intent:   nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Title:    args.Title,
		Body:     args.Body,
		Parents:  parents,
		RefUris:  args.SourceRefs,
	}))
	if err != nil {
		return nil, err
	}
	return resp.Msg.GetResult(), nil
}

func (s *MCPStdioServer) rpcRefGet(ctx context.Context, cli *stdioClients, rawArgs json.RawMessage) (any, error) {
	var args struct {
		URI string `json:"uri"`
	}
	if err := json.Unmarshal(rawArgs, &args); err != nil {
		return nil, err
	}
	resp, err := cli.collab.ResolveRef(ctx, connect.NewRequest(&nervv1.ResolveRefRequest{
		Uri: args.URI,
	}))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}

func (s *MCPStdioServer) resolveEventRefsRPC(ctx context.Context, cli *stdioClients, scopeRef string, rawRefs []string) ([]*nervv1.EventRef, error) {
	if len(rawRefs) == 0 {
		return nil, nil
	}
	base := strings.TrimRight(strings.TrimSpace(scopeRef), "/")
	out := make([]*nervv1.EventRef, 0, len(rawRefs))
	for _, raw := range rawRefs {
		uri := strings.TrimSpace(raw)
		if strings.HasPrefix(uri, "#") && base != "" {
			seqStr := strings.TrimPrefix(uri, "#")
			if seq, err := strconv.ParseUint(seqStr, 10, 64); err == nil && seq > 0 {
				uri = fmt.Sprintf("%s/%d", base, seq)
			}
		}
		resp, err := cli.collab.ResolveRef(ctx, connect.NewRequest(&nervv1.ResolveRefRequest{Uri: uri}))
		if err != nil {
			return nil, err
		}
		ref := resp.Msg.GetMessage().GetRef()
		if ref == nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "引用 %q 未解析出有效 EventRef", uri)
		}
		out = append(out, ref)
	}
	return out, nil
}

// ---------------- 宿主感知终端看板提示与 Codex 0.180.0 原生声明式多行 statusline ----------------

type terminalHostHints struct {
	Host             string
	OpenBoardTUI     string
	StatuslineAction string
}

// detectTerminalHostHints 按优先级（herdr Gen 1: HERDR_ENV=1 → tmux: TMUX → hc Gen 2: HC_TERMINAL_ID → plain）
// 返回宿主感知的终端看板打开提示与状态栏快捷键短提示，与 clients/cli-tui/term_host.go 严格一致。
func detectTerminalHostHints() terminalHostHints {
	switch {
	case strings.TrimSpace(os.Getenv("HERDR_ENV")) == "1":
		return terminalHostHints{
			Host:             "herdr",
			OpenBoardTUI:     "在 herdr 内按 prefix+alt+n 弹窗或运行 nervctl board --split",
			StatuslineAction: "herdr: prefix+alt+n | nervctl board --split",
		}
	case strings.TrimSpace(os.Getenv("TMUX")) != "":
		return terminalHostHints{
			Host:             "tmux",
			OpenBoardTUI:     "在 tmux 内按 Alt+N / prefix+N 弹窗或运行 nervctl board --popup",
			StatuslineAction: "tmux: Alt+N / prefix+N | nervctl board --popup",
		}
	case strings.TrimSpace(os.Getenv("HC_TERMINAL_ID")) != "":
		return terminalHostHints{
			Host:             "hc",
			OpenBoardTUI:     "运行 nervctl board（或 nervctl board --bg）",
			StatuslineAction: "nervctl board (--bg)",
		}
	default:
		return terminalHostHints{
			Host:             "plain",
			OpenBoardTUI:     "运行 nervctl board 打开交互终端看板",
			StatuslineAction: "nervctl board",
		}
	}
}

// codexStatuslineState 对应 Codex 0.180.0 statusline.d.ts 的 params._meta["com.openai/codex-statusline-state"] 快照。
type codexStatuslineState struct {
	App struct {
		CLIVersion          string `json:"cli_version"`
		UIExtensionsVersion int    `json:"ui_extensions_version"`
	} `json:"app"`
	Thread struct {
		ID    string `json:"id"`
		Name  string `json:"name"`
		Agent struct {
			State string `json:"state"`
		} `json:"agent"`
		Model struct {
			DisplayName    string `json:"display_name"`
			ReasoningLevel string `json:"reasoning_level"`
		} `json:"model"`
		Workspace struct {
			CWD string `json:"cwd"`
		} `json:"workspace"`
		Usage struct {
			Context struct {
				UsedPercentage *float64 `json:"used_percentage"`
			} `json:"context"`
		} `json:"usage"`
	} `json:"thread"`
}

type statuslineSnapshot struct {
	Connected      bool
	HasActiveSwarm bool
	Bound          bool
	SwarmID        string
	SwarmTitle     string
	SwarmCount     int
	TotalAgents    int
	ActiveAgents   int
	WorkingAgents  int
	BlockedAgents  int
	PendingCards   int
	ConsoleURL     string
}

// Codex 0.180.0 声明式 UI 树原语（严格遵循 ~/.codex/skills/.system/create-statusline/references/statusline.d.ts v1）。
type uiContainerNode struct {
	Type     string `json:"type"`
	Props    any    `json:"props,omitempty"`
	Children []any  `json:"children"`
}

type uiIconProps struct {
	Name   string `json:"name"`
	Inline bool   `json:"inline,omitempty"`
}

type uiIconNode struct {
	Type  string      `json:"type"`
	Props uiIconProps `json:"props"`
}

type uiSpacerNode struct {
	Type string `json:"type"`
}

type uiColProps struct {
	Gap int `json:"gap"`
}

type uiRowProps struct {
	Gap     int    `json:"gap"`
	RowGap  *int   `json:"rowGap,omitempty"`
	Wrap    string `json:"wrap,omitempty"`
	Justify string `json:"justify,omitempty"`
}

type uiTextProps struct {
	Color    string `json:"color,omitempty"`
	Weight   string `json:"weight,omitempty"`
	Italic   bool   `json:"italic,omitempty"`
	MaxLines int    `json:"maxLines,omitempty"`
}

type uiBadgeProps struct {
	Color string `json:"color,omitempty"`
}

type uiLinkProps struct {
	Href  string `json:"href"`
	Title string `json:"title,omitempty"`
}

func uiCol(gap int, children ...any) uiContainerNode {
	if children == nil {
		children = []any{}
	}
	return uiContainerNode{
		Type:     "col",
		Props:    uiColProps{Gap: gap},
		Children: children,
	}
}

func uiRow(gap, rowGap int, wrap string, children ...any) uiContainerNode {
	if children == nil {
		children = []any{}
	}
	rg := rowGap
	return uiContainerNode{
		Type: "row",
		Props: uiRowProps{
			Gap:    gap,
			RowGap: &rg,
			Wrap:   wrap,
		},
		Children: children,
	}
}

func uiIcon(name string) uiIconNode {
	return uiIconNode{
		Type:  "icon",
		Props: uiIconProps{Name: name},
	}
}

func uiBadge(color, iconName, label string) uiContainerNode {
	var children []any
	if iconName != "" {
		children = []any{uiIcon(iconName), label}
	} else {
		children = []any{label}
	}
	var props any
	if color != "" {
		props = uiBadgeProps{Color: color}
	}
	return uiContainerNode{
		Type:     "badge",
		Props:    props,
		Children: children,
	}
}

func uiText(color, weight string, maxLines int, content string) uiContainerNode {
	var props any
	if color != "" || weight != "" || maxLines > 0 {
		props = uiTextProps{
			Color:    color,
			Weight:   weight,
			MaxLines: maxLines,
		}
	}
	return uiContainerNode{
		Type:     "text",
		Props:    props,
		Children: []any{content},
	}
}

func uiCode(content string) uiContainerNode {
	return uiContainerNode{
		Type:     "code",
		Children: []any{content},
	}
}

func uiLink(href, title, label string) uiContainerNode {
	return uiContainerNode{
		Type: "link",
		Props: uiLinkProps{
			Href:  href,
			Title: title,
		},
		Children: []any{label},
	}
}

func uiSpacer() uiSpacerNode {
	return uiSpacerNode{Type: "spacer"}
}

func isValidStatuslineLinkHref(raw string) bool {
	if len(raw) == 0 || len(raw) > 8192 {
		return false
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < 0x20 || raw[i] == 0x7f {
			return false
		}
	}
	u, err := url.Parse(raw)
	if err != nil {
		return false
	}
	return (u.Scheme == "http" || u.Scheme == "https") && u.Host != ""
}

func (s *MCPStdioServer) handleResourcesRead(ctx context.Context, req stdioRPCRequest) error {
	var params struct {
		URI  string `json:"uri"`
		Meta struct {
			CodexState *codexStatuslineState `json:"com.openai/codex-statusline-state"`
		} `json:"_meta"`
	}
	if len(req.Params) == 0 {
		return s.writeError(req.ID, -32602, "缺少 resources/read 参数", nil)
	}
	if err := json.Unmarshal(req.Params, &params); err != nil {
		return s.writeError(req.ID, -32602, "非法 resources/read 参数: "+err.Error(), nil)
	}
	if params.URI != statuslineResourceURI {
		return s.writeError(req.ID, -32602, fmt.Sprintf("未知资源 URI: %q", params.URI), nil)
	}

	probeCtx, cancel := context.WithTimeout(ctx, statuslineProbeTimeout)
	defer cancel()

	snap := s.collectStatuslineSnapshot(probeCtx)
	tree := buildCodexStatuslineUITree(snap, params.Meta.CodexState, detectTerminalHostHints())
	treeJSON, err := json.Marshal(tree)
	if err != nil {
		return s.writeError(req.ID, -32603, "序列化 statusline UI 树失败: "+err.Error(), nil)
	}
	return s.writeResult(req.ID, map[string]any{
		"contents": []map[string]any{
			{
				"uri":      statuslineResourceURI,
				"mimeType": "application/json",
				"text":     string(treeJSON),
			},
		},
	})
}

func closeStdioClient(cli *stdioClients) {
	if cli == nil || cli.httpClient == nil {
		return
	}
	if tr, ok := cli.httpClient.Transport.(*http.Transport); ok {
		tr.CloseIdleConnections()
	}
}

func (s *MCPStdioServer) collectStatuslineSnapshot(ctx context.Context) statuslineSnapshot {
	s.mu.Lock()
	unlocked := s.unlocked
	cli := s.clients
	swarmID := s.swarmID
	swarmTitle := s.swarmTitle
	projectName := s.projectName
	consoleURL := s.consoleURL
	s.mu.Unlock()

	if unlocked && cli != nil && swarmID != "" {
		title := strings.TrimSpace(swarmTitle)
		if title == "" {
			title = strings.TrimSpace(projectName)
		}
		if title == "" {
			title = swarmID
		}
		if consoleURL == "" {
			consoleURL = BuildSwarmConsoleURL(cli.webBaseURL, swarmID)
		}
		snap := statuslineSnapshot{
			Connected:      true,
			HasActiveSwarm: true,
			Bound:          true,
			SwarmID:        swarmID,
			SwarmTitle:     title,
			SwarmCount:     1,
			ConsoleURL:     consoleURL,
		}
		total, active, working, blocked, pending := fetchStatuslineSwarmCounts(ctx, cli, swarmID)
		snap.TotalAgents = total
		snap.ActiveAgents = active
		snap.WorkingAgents = working
		snap.BlockedAgents = blocked
		snap.PendingCards = pending
		return snap
	}

	// 未绑定会话时仅执行只读、有界超时的被动探测，绝不触发后台拉起 standalone。
	passiveCli, swarms := s.probeControlPlanePassive(ctx)
	if passiveCli == nil {
		return statuslineSnapshot{Connected: false}
	}
	if len(swarms) == 0 {
		return statuslineSnapshot{
			Connected:      true,
			HasActiveSwarm: false,
			ConsoleURL:     passiveCli.webBaseURL,
		}
	}
	primary := pickPrimarySwarm(swarms, strings.TrimSpace(s.opts.SwarmID))
	title := strings.TrimSpace(primary.GetBrief().GetTitle())
	if title == "" {
		title = primary.GetSwarmId()
	}
	snap := statuslineSnapshot{
		Connected:      true,
		HasActiveSwarm: true,
		SwarmID:        primary.GetSwarmId(),
		SwarmTitle:     title,
		SwarmCount:     len(swarms),
		ConsoleURL:     BuildSwarmConsoleURL(passiveCli.webBaseURL, primary.GetSwarmId()),
	}
	total, active, working, blocked, pending := fetchStatuslineSwarmCounts(ctx, passiveCli, primary.GetSwarmId())
	snap.TotalAgents = total
	snap.ActiveAgents = active
	snap.WorkingAgents = working
	snap.BlockedAgents = blocked
	snap.PendingCards = pending
	return snap
}

func (s *MCPStdioServer) probeControlPlanePassive(ctx context.Context) (*stdioClients, []*nervv1.Swarm) {
	listSwarms := func(cli *stdioClients) ([]*nervv1.Swarm, error) {
		resp, err := cli.swarm.ListSwarms(ctx, connect.NewRequest(&nervv1.ListSwarmsRequest{}))
		if err != nil {
			return nil, err
		}
		return resp.Msg.GetSwarms(), nil
	}

	s.mu.Lock()
	boundCli := s.clients
	cachedPassive := s.passiveClients
	s.mu.Unlock()

	if boundCli != nil {
		swarms, err := listSwarms(boundCli)
		if err != nil {
			return nil, nil
		}
		return boundCli, swarms
	}
	if cachedPassive != nil {
		swarms, err := listSwarms(cachedPassive)
		if err == nil {
			return cachedPassive, swarms
		}
		s.mu.Lock()
		if s.passiveClients == cachedPassive {
			s.passiveClients = nil
		}
		s.mu.Unlock()
		closeStdioClient(cachedPassive)
		return nil, nil
	}

	tryCandidate := func(endpoint, token, issuer, subject, owner string, isLocal bool) (*stdioClients, []*nervv1.Swarm) {
		if ctx.Err() != nil {
			return nil, nil
		}
		if subject == "" {
			subject = defaultStdioSubject(owner)
		}
		if owner == "" {
			owner = "owner_local"
			if strings.HasPrefix(subject, "owner_") {
				owner = subject
			}
		}
		if issuer == "" {
			issuer = "hub-local"
		}
		cli, err := s.buildClients(endpoint, token, issuer, subject, owner, isLocal)
		if err != nil {
			return nil, nil
		}
		swarms, err := listSwarms(cli)
		if err != nil {
			closeStdioClient(cli)
			return nil, nil
		}
		s.mu.Lock()
		if s.passiveClients != nil {
			closeStdioClient(s.passiveClients)
		}
		s.passiveClients = cli
		s.mu.Unlock()
		return cli, swarms
	}

	// 路径 0：同进程直连实例。
	if s.opts.DirectNode != nil || s.opts.DirectHub != nil {
		var listenURL, authorityID, ownerID string
		if s.opts.DirectNode != nil {
			listenURL = s.opts.DirectNode.ListenURL
			authorityID = s.opts.DirectNode.Config.AuthorityID
			ownerID = s.opts.DirectNode.Config.OwnerID
		} else {
			listenURL = s.opts.DirectHub.ListenURL
			authorityID = s.opts.DirectHub.Config.AuthorityID
			ownerID = s.opts.DirectHub.Config.OwnerID
		}
		return tryCandidate(listenURL, s.opts.Token, authorityID, defaultStdioSubject(ownerID), ownerID, true)
	}

	creds := s.loadCredentials()

	// 路径 1：显式指定的端点（不可达直接返回，严禁回退或自动拉起 standalone）。
	if explicitEP := strings.TrimSpace(s.opts.Endpoint); explicitEP != "" {
		tok := strings.TrimSpace(s.opts.Token)
		issuer, sub, owner := "", "", ""
		if creds != nil {
			if ent, ok := creds.Endpoints[strings.TrimRight(explicitEP, "/")]; ok {
				if tok == "" {
					tok = strings.TrimSpace(ent.Token)
				}
				issuer = strings.TrimSpace(ent.Issuer)
				sub = strings.TrimSpace(ent.SubjectID)
				owner = strings.TrimSpace(ent.OwnerID)
			}
		}
		return tryCandidate(explicitEP, tok, issuer, sub, owner, isLocalEndpointURL(explicitEP))
	}

	// 路径 2：已登录远端 Hub。
	if creds != nil && strings.TrimSpace(creds.CurrentEndpoint) != "" {
		ep := strings.TrimSpace(creds.CurrentEndpoint)
		ent := creds.Endpoints[strings.TrimRight(ep, "/")]
		tok := strings.TrimSpace(s.opts.Token)
		if tok == "" {
			tok = strings.TrimSpace(ent.Token)
		}
		if cli, swarms := tryCandidate(ep, tok, ent.Issuer, ent.SubjectID, ent.OwnerID, isLocalEndpointURL(ep)); cli != nil {
			return cli, swarms
		}
	}

	// 路径 3：本机已运行的 nervd（仅探测已存在 UDS 与默认本地端口，绝不自动拉起）。
	home := s.resolveHomeDir()
	var localCandidates []string
	if home != "" {
		sock := filepath.Join(home, ".nerv", "nervd.sock")
		if _, err := os.Stat(sock); err == nil {
			localCandidates = append(localCandidates, "unix://"+sock)
		}
	}
	if fbSock := fallbackRuntimeUDSPath(RoleStandalone, defaultDataDir(RoleStandalone)); fbSock != "" {
		if _, err := os.Stat(fbSock); err == nil {
			cand := "unix://" + fbSock
			if !slices.Contains(localCandidates, cand) {
				localCandidates = append(localCandidates, cand)
			}
		}
	}
	localCandidates = append(localCandidates, "http://"+defaultMCPStdioListenAddr)

	for _, cand := range localCandidates {
		if cli, swarms := tryCandidate(cand, s.opts.Token, "", "", "", true); cli != nil {
			return cli, swarms
		}
	}
	return nil, nil
}

func pickPrimarySwarm(swarms []*nervv1.Swarm, preferredID string) *nervv1.Swarm {
	if len(swarms) == 0 {
		return nil
	}
	if preferredID != "" {
		for _, sw := range swarms {
			if sw.GetSwarmId() == preferredID {
				return sw
			}
		}
	}
	primary := swarms[0]
	for _, sw := range swarms[1:] {
		if sw.GetCreatedAt().AsTime().After(primary.GetCreatedAt().AsTime()) {
			primary = sw
		}
	}
	return primary
}

func fetchStatuslineSwarmCounts(ctx context.Context, cli *stdioClients, swarmID string) (total, active, working, blocked, pendingCards int) {
	var (
		wg         sync.WaitGroup
		agents     []*nervv1.Agent
		inboxItems []*nervv1.InboxItem
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		if resp, err := cli.swarm.ListAgents(ctx, connect.NewRequest(&nervv1.ListAgentsRequest{SwarmId: swarmID})); err == nil && resp != nil {
			agents = resp.Msg.GetAgents()
		}
	}()
	go func() {
		defer wg.Done()
		if resp, err := cli.inbox.ListInbox(ctx, connect.NewRequest(&nervv1.ListInboxRequest{IncludeResolved: false})); err == nil && resp != nil {
			inboxItems = resp.Msg.GetItems()
		}
	}()
	wg.Wait()
	return aggregateSwarmStatuslineCounts(agents, inboxItems)
}

func aggregateSwarmStatuslineCounts(agents []*nervv1.Agent, inboxItems []*nervv1.InboxItem) (total, active, working, blocked, pendingCards int) {
	instToAgent := make(map[string]string, len(agents))
	for _, ag := range agents {
		if inst := strings.TrimSpace(ag.GetInstanceId()); inst != "" {
			instToAgent[inst] = ag.GetAgentId()
		}
	}
	blockedByCard := make(map[string]bool)
	for _, item := range inboxItems {
		card := item.GetCard()
		if card == nil || card.GetState() != nervv1.CardState_CARD_STATE_OPEN {
			continue
		}
		inst := strings.TrimSpace(card.GetRequestKey().GetInstanceId())
		if inst != "" {
			agID, ok := instToAgent[inst]
			if !ok {
				continue
			}
			pendingCards++
			blockedByCard[agID] = true
		} else {
			pendingCards++
		}
	}
	for _, ag := range agents {
		total++
		st := ag.GetRuntimeState()
		if st != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
			active++
		}
		if st == nervv1.RuntimeState_RUNTIME_STATE_WORKING || st == nervv1.RuntimeState_RUNTIME_STATE_SUBMITTING {
			working++
		}
		if st == nervv1.RuntimeState_RUNTIME_STATE_BLOCKED || blockedByCard[ag.GetAgentId()] {
			blocked++
		}
	}
	return total, active, working, blocked, pendingCards
}

func buildCodexStatuslineUITree(snap statuslineSnapshot, state *codexStatuslineState, hints terminalHostHints) uiContainerNode {
	var row1Children []any
	var row2Children []any

	switch {
	case snap.HasActiveSwarm:
		badgeColor, badgeIcon := "success", "circle"
		if snap.PendingCards > 0 || snap.BlockedAgents > 0 {
			badgeColor, badgeIcon = "warning", "warning"
		}
		title := strings.TrimSpace(snap.SwarmTitle)
		if title == "" {
			title = snap.SwarmID
		}
		if !snap.Bound && snap.SwarmCount > 1 {
			title = fmt.Sprintf("%s (+%d群)", title, snap.SwarmCount-1)
		}
		activeLabel := fmt.Sprintf("活跃 %d", snap.ActiveAgents)
		if snap.WorkingAgents > 0 {
			activeLabel = fmt.Sprintf("活跃 %d·运行 %d", snap.ActiveAgents, snap.WorkingAgents)
		}

		row1Children = append(row1Children,
			uiBadge(badgeColor, badgeIcon, "NERV"),
			uiText("status-thread", "bold", 1, title),
			uiText("status-state", "", 0, activeLabel),
		)
		if snap.PendingCards > 0 {
			row1Children = append(row1Children, uiBadge("danger", "clock", fmt.Sprintf("待审 %d", snap.PendingCards)))
		} else {
			row1Children = append(row1Children, uiText("status-metadata", "", 0, "待审 0"))
		}
		if snap.BlockedAgents > 0 {
			row1Children = append(row1Children, uiBadge("warning", "error", fmt.Sprintf("阻塞 %d", snap.BlockedAgents)))
		} else {
			row1Children = append(row1Children, uiText("status-metadata", "", 0, "阻塞 0"))
		}

	case snap.Connected:
		row1Children = append(row1Children,
			uiBadge("info", "circle-dashed", "NERV 待命"),
			uiText("status-metadata", "", 1, "暂无活跃 Swarm · 输入 /nerv 启动集群"),
		)

	default:
		row1Children = append(row1Children,
			uiBadge("secondary", "empty-circle", "NERV 未启群"),
			uiText("status-metadata", "", 1, "守护进程未运行 · 输入 /nerv 启动集群"),
		)
	}

	if isValidStatuslineLinkHref(snap.ConsoleURL) {
		row2Children = append(row2Children, uiLink(snap.ConsoleURL, "打开 NERV Web Console", "Web Console"))
	}
	row2Children = append(row2Children,
		uiText("status-metadata", "", 0, "面板"),
		uiCode(hints.StatuslineAction),
	)
	if state != nil {
		if modelName := strings.TrimSpace(state.Thread.Model.DisplayName); modelName != "" {
			if runState := strings.TrimSpace(state.Thread.Agent.State); runState != "" {
				modelName += " · " + runState
			}
			row2Children = append(row2Children, uiSpacer(), uiText("status-model", "", 0, modelName))
		}
	}

	return uiCol(0,
		uiRow(1, 0, "wrap", row1Children...),
		uiRow(1, 0, "wrap", row2Children...),
	)
}
