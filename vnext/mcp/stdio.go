package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"

	"github.com/nerv-project/nerv/vnext/core"
)

// DefaultStdioMaxFrameBytes 为 Stdio JSON-RPC 单行帧上限（4 MiB，采用有界流读取，严禁使用 64KB 截断的 bufio.Scanner）。
const DefaultStdioMaxFrameBytes = 4 * 1024 * 1024

// StdioClient 定义外部宿主 Stdio MCP 的可插拔后端（支持注入自定义 RPC 客户端或直连本机 *Engine）。
type StdioClient interface {
	InvokeTool(ctx context.Context, call CallContext, toolName string, rawArgs json.RawMessage) (any, error)
}

var _ StdioClient = (*Engine)(nil)

// StdioOptions 配置外部宿主 Stdio MCP 传输服务。
type StdioOptions struct {
	Engine         *Engine
	Client         StdioClient
	Actor          core.Actor
	AgentName      string
	DefaultWorkDir string
	InitialSwarmID string
	MaxFrameBytes  int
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
			if err := writeLine(rpcSuccessResponse(req.ID, buildInitializeResult(req.Params, true))); err != nil {
				return err
			}

		case "ping":
			if err := writeLine(rpcSuccessResponse(req.ID, map[string]any{})); err != nil {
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

			allowed := IsToolAllowed(activeRole, params.Name) || (unlocked && params.Name == "nerv")
			if !allowed {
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
			result, callErr := backend.InvokeTool(ctx, callCtx, params.Name, params.Arguments)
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
