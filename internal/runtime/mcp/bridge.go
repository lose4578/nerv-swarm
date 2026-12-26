package mcp

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

const (
	// DefaultBridgeMaxFrameBytes 为本地 stdio 桥接器单行 JSON-RPC 帧上限（4 MiB，绝不用 bufio.Scanner）。
	DefaultBridgeMaxFrameBytes = 4 * 1024 * 1024

	// 本地归因 HTTP 请求头，仅由进程内 UDS stdio 桥或受信本机通道注入。
	HeaderAgentID    = "X-Nerv-Agent-Id"
	HeaderInstanceID = "X-Nerv-Instance-Id"
	HeaderRunEpoch   = "X-Nerv-Run-Epoch"
	HeaderSessionID  = "X-Nerv-Session-Id"
	HeaderTurnID     = "X-Nerv-Turn-Id"
	HeaderToolCallID = "X-Nerv-Tool-Call-Id"
	HeaderSubagent   = "X-Nerv-Subagent"
)

// CallAttribution 描述单次 MCP 工具调用的进程归因上下文（由 UDS stdio 桥或请求头提供）。
type CallAttribution struct {
	AgentID    string
	InstanceID string
	RunEpoch   uint64
	SessionID  string
	TurnID     string
	ToolCallID string
	IsSubagent bool
}

// OpIDDeriver 实现桥接稳定 op_id 派生与同键异参冲突检测（T-3 锁定）：
// 按 (instance, run_epoch, native_session, turn, native_tool_call_id) 持久化分配稳定 op_id；
// 严禁拿 JSON-RPC 传输序号或正文哈希冒充调用身份；缺少可靠调用 ID 时绝不复用旧键盲重放。
type OpIDDeriver struct {
	scoped *localstore.ScopedStore
	now    func() time.Time
}

// NewOpIDDeriver 创建基于 local-state.db runtime_tool_calls 表的桥接 op_id 派生器。
func NewOpIDDeriver(store *localstore.LocalStateDB, now func() time.Time) (*OpIDDeriver, error) {
	if store == nil {
		return nil, nil
	}
	scoped, err := store.Scope("runtime")
	if err != nil {
		return nil, err
	}
	if now == nil {
		now = time.Now
	}
	return &OpIDDeriver{scoped: scoped, now: now}, nil
}

// Derive 为单次工具调用分配或复查稳定 op_id；同调用 ID 变更参数立即报 IDEMPOTENCY_CONFLICT。
func (d *OpIDDeriver) Derive(ctx context.Context, attr CallAttribution, toolName string, rawArgs []byte) (string, error) {
	argsDigest := sha256.Sum256(append([]byte(toolName+"\x00"), rawArgs...))

	// 缺少可靠原生 ToolCallID 时绝不拿传输序号或正文哈希冒充身份，直接生成一次性新键（严禁盲重放）。
	if attr.ToolCallID == "" {
		var ts int64
		if d != nil && d.now != nil {
			ts = d.now().UnixNano()
		} else {
			ts = time.Now().UnixNano()
		}
		h := sha256.Sum256([]byte(fmt.Sprintf("oneshot:%s:%d:%s:%d:%x", attr.InstanceID, attr.RunEpoch, toolName, ts, argsDigest)))
		return "op-oneshot-" + hex.EncodeToString(h[:12]), nil
	}

	callKey := fmt.Sprintf("%s|%d|%s|%s|%s", attr.InstanceID, attr.RunEpoch, attr.SessionID, attr.TurnID, attr.ToolCallID)
	sum := sha256.Sum256([]byte("nerv.bridge.opid.v1\x00" + callKey))
	candidateOpID := "op-" + hex.EncodeToString(sum[:16])

	if d == nil || d.scoped == nil {
		return candidateOpID, nil
	}

	var outOpID string
	err := d.scoped.InTx(ctx, func(tx *localstore.ScopedTx) error {
		row, err := tx.QueryRow(ctx, "SELECT op_id, args_digest FROM runtime_tool_calls WHERE call_key = ?", callKey)
		if err != nil {
			return err
		}
		var prevOpID string
		var prevDigest []byte
		scanErr := row.Scan(&prevOpID, &prevDigest)
		if scanErr == nil {
			if !bytes.Equal(prevDigest, argsDigest[:]) {
				return spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "同一原生 tool_call_id(%s) 参数发生变更，拒绝重放", attr.ToolCallID)
			}
			outOpID = prevOpID
			return nil
		}
		if !errors.Is(scanErr, sql.ErrNoRows) {
			return scanErr
		}
		if _, err := tx.Exec(ctx,
			"INSERT INTO runtime_tool_calls (call_key, op_id, args_digest, created_at) VALUES (?, ?, ?, ?)",
			callKey, candidateOpID, argsDigest[:], d.now().UnixNano(),
		); err != nil {
			return err
		}
		outOpID = candidateOpID
		return nil
	})
	return outOpID, err
}

// UDSServer 在本机 Unix Domain Socket 上承载分角色 MCP HTTP 端点池，并注入该 Agent 专属归因上下文。
type UDSServer struct {
	socketPath string
	listener   net.Listener
	server     *http.Server
}

// StartUDSServer 在指定 UDS 路径启动本地归因 MCP 监听器（权限 0600，自动绑定 Agent 归因头）。
func StartUDSServer(socketPath string, pool *Pool, fixedAttr CallAttribution) (*UDSServer, error) {
	if socketPath == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "UDS 路径不能为空")
	}
	if err := os.MkdirAll(filepath.Dir(socketPath), 0o700); err != nil {
		return nil, err
	}
	_ = os.Remove(socketPath)

	ln, err := net.Listen("unix", socketPath)
	if err != nil {
		return nil, err
	}
	_ = os.Chmod(socketPath, 0o600)

	wrapped := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fixedAttr.AgentID != "" && r.Header.Get(HeaderAgentID) == "" {
			r.Header.Set(HeaderAgentID, fixedAttr.AgentID)
		}
		if fixedAttr.InstanceID != "" && r.Header.Get(HeaderInstanceID) == "" {
			r.Header.Set(HeaderInstanceID, fixedAttr.InstanceID)
		}
		if fixedAttr.RunEpoch > 0 && r.Header.Get(HeaderRunEpoch) == "" {
			r.Header.Set(HeaderRunEpoch, strconv.FormatUint(fixedAttr.RunEpoch, 10))
		}
		pool.ServeHTTP(w, r)
	})

	srv := &http.Server{
		Handler:           wrapped,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		_ = srv.Serve(ln)
	}()

	return &UDSServer{
		socketPath: socketPath,
		listener:   ln,
		server:     srv,
	}, nil
}

// SocketPath 返回监听中的 UDS 文件路径。
func (u *UDSServer) SocketPath() string {
	return u.socketPath
}

// Close 优雅关闭 UDS 监听器并清理套接字文件。
func (u *UDSServer) Close(ctx context.Context) error {
	err := u.server.Shutdown(ctx)
	_ = os.Remove(u.socketPath)
	return err
}

// StdioBridge 是面向仅支持 stdio MCP 的原生 Harness 的可归因本地桥接器：
// 使用有界 bufio.Reader（严禁 64KB 截断陷阱的 bufio.Scanner）读取 NDJSON JSON-RPC 帧并经 UDS 转发。
type StdioBridge struct {
	SocketPath    string
	EndpointPath  string
	Attribution   CallAttribution
	MaxFrameBytes int
}

// Serve 将 stdin 中的 NDJSON JSON-RPC 请求转发至本地 UDS MCP 端点并将响应逐行写回 stdout。
func (b *StdioBridge) Serve(ctx context.Context, in io.Reader, out io.Writer) error {
	maxBytes := b.MaxFrameBytes
	if maxBytes <= 0 {
		maxBytes = DefaultBridgeMaxFrameBytes
	}
	client := &http.Client{
		Transport: &http.Transport{
			DialContext: func(dctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(dctx, "unix", b.SocketPath)
			},
		},
	}
	defer client.CloseIdleConnections()

	reader := bufio.NewReaderSize(in, 64*1024)
	for {
		line, err := readBoundedLine(reader, maxBytes)
		if errors.Is(err, io.EOF) && len(line) == 0 {
			return nil
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			if errors.Is(err, io.EOF) {
				return nil
			}
			continue
		}

		req, reqErr := http.NewRequestWithContext(ctx, http.MethodPost, "http://nerv.local"+b.EndpointPath, bytes.NewReader(trimmed))
		if reqErr != nil {
			return reqErr
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("MCP-Protocol-Version", ProtocolVersion20260728)
		if b.Attribution.AgentID != "" {
			req.Header.Set(HeaderAgentID, b.Attribution.AgentID)
		}
		if b.Attribution.InstanceID != "" {
			req.Header.Set(HeaderInstanceID, b.Attribution.InstanceID)
		}
		if b.Attribution.RunEpoch > 0 {
			req.Header.Set(HeaderRunEpoch, strconv.FormatUint(b.Attribution.RunEpoch, 10))
		}
		if b.Attribution.SessionID != "" {
			req.Header.Set(HeaderSessionID, b.Attribution.SessionID)
		}
		if b.Attribution.TurnID != "" {
			req.Header.Set(HeaderTurnID, b.Attribution.TurnID)
		}
		if b.Attribution.IsSubagent {
			req.Header.Set(HeaderSubagent, "true")
		}

		resp, doErr := client.Do(req)
		if doErr != nil {
			// 后端 UDS 在 nervd 滚动重启期间短暂不可达：返回结构化 UDS_DISCONNECTED JSON-RPC 错误并保活桥进程，
			// 使 codex/claude/agy 下一次 tools/call 免 reload 自动恢复（对齐探针 11 #61/#63 实测）。
			var reqPeek struct {
				ID json.RawMessage `json:"id,omitempty"`
			}
			_ = json.Unmarshal(trimmed, &reqPeek)
			if len(reqPeek.ID) > 0 {
				errPayload, _ := json.Marshal(rpcResponse{
					JSONRPC: "2.0",
					ID:      reqPeek.ID,
					Error: &rpcError{
						Code:    -32000,
						Message: "UDS_DISCONNECTED: " + doErr.Error(),
					},
				})
				if _, wErr := out.Write(append(errPayload, '\n')); wErr != nil {
					return wErr
				}
			}
			if errors.Is(err, io.EOF) {
				return nil
			}
			continue
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, int64(maxBytes)+1))
		resp.Body.Close()
		if readErr != nil {
			return readErr
		}
		if len(body) > maxBytes {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE, "MCP 响应超过最大帧上限 %d", maxBytes)
		}
		if len(bytes.TrimSpace(body)) > 0 {
			if _, wErr := out.Write(append(bytes.TrimRight(body, "\r\n"), '\n')); wErr != nil {
				return wErr
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
	}
}

// readBoundedLine 使用 bufio.Reader 读取单行并强制上限，超限直接返 FRAME_TOO_LARGE，绝不静默截断半条 JSON。
func readBoundedLine(r *bufio.Reader, maxBytes int) ([]byte, error) {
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

func parseAttributionFromRequest(r *http.Request) CallAttribution {
	runEpoch, _ := strconv.ParseUint(r.Header.Get(HeaderRunEpoch), 10, 64)
	isSub := strings.EqualFold(r.Header.Get(HeaderSubagent), "true") || r.Header.Get(HeaderSubagent) == "1"
	return CallAttribution{
		AgentID:    r.Header.Get(HeaderAgentID),
		InstanceID: r.Header.Get(HeaderInstanceID),
		RunEpoch:   runEpoch,
		SessionID:  r.Header.Get(HeaderSessionID),
		TurnID:     r.Header.Get(HeaderTurnID),
		ToolCallID: r.Header.Get(HeaderToolCallID),
		IsSubagent: isSub,
	}
}
