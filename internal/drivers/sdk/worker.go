package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
)

// PermissionReply 表示经驱动回送至 Worker 的结构化权限或提问自由文本决议。
type PermissionReply struct {
	NativeRequestID string
	OptionID        string
	Scope           string
	Reason          string
	AnswerText      string
}

// TurnContext 提供单回合执行期向驱动发起权限回调、发射 L2 遥测块、接收转向与取消信号的能力。
type TurnContext struct {
	Context        context.Context
	TurnID         string
	DeliveryID     string
	From           string
	Payload        string
	McpURL         string
	WorkDir        string
	PermissionMode string
	Model          string
	Effort         string
	SteerCh        <-chan string
	requestPermFn  func(ctx context.Context, kind, reqID, summary, rawPayload string, opts []WirePermissionOption) (PermissionReply, error)
	emitSurfaceFn  func(kind string, payload []byte)
	emitActivityFn func(kind, title, summary, detail, status string)
}

// EmitSurfaceChunk 向上发射有界 L2 实时遥测块（token_delta | reasoning_delta | tool_call | tool_result | tool_diff | pty_viewport | error），仅用于展示绝不驱动状态机。
func (tc *TurnContext) EmitSurfaceChunk(kind string, payload []byte) {
	if tc.emitSurfaceFn != nil && kind != "" && len(payload) > 0 {
		tc.emitSurfaceFn(kind, shared.BoundSurfacePayload(payload))
	}
}

// EmitActivity 向上发射带结构化标题、摘要与状态的标准化活动块（供活动时间线持久化与 L2 实时推送）。
func (tc *TurnContext) EmitActivity(kind, title, summary, detail, status string) {
	if tc.emitActivityFn != nil && kind != "" {
		tc.emitActivityFn(kind, title, summary, detail, status)
	}
}

// RequestPermission 发起一次原生权限回调并阻塞等待决议或回合取消（绝不阻塞 Worker 主读循环）。
func (tc *TurnContext) RequestPermission(ctx context.Context, reqID, summary, rawPayload string, opts []WirePermissionOption) (PermissionReply, error) {
	return tc.requestPermFn(ctx, "permission", reqID, summary, rawPayload, opts)
}

// RequestQuestion 发起一次原生自由文本提问请求（映射 BLOCKED_KIND_QUESTION）并阻塞等待人类自由文本回答。
func (tc *TurnContext) RequestQuestion(ctx context.Context, reqID, summary, rawPayload string, opts []WirePermissionOption) (PermissionReply, error) {
	return tc.requestPermFn(ctx, "question", reqID, summary, rawPayload, opts)
}

// WorkerHandler 定义自定义 SDK Worker 的业务回调接口。
type WorkerHandler interface {
	HandleTurn(tc *TurnContext) (output string, closeReason string)
}

// WorkerHandlerFunc 允许以普通函数实现 WorkerHandler。
type WorkerHandlerFunc func(tc *TurnContext) (output string, closeReason string)

func (f WorkerHandlerFunc) HandleTurn(tc *TurnContext) (string, string) {
	return f(tc)
}

// RunWorkerProcess 以当前进程 stdin/stdout 运行标准 SDK Worker 事件循环（供子进程靶机直接调用）。
func RunWorkerProcess(ctx context.Context, handler WorkerHandler) error {
	return RunWorkerLoop(ctx, os.Stdin, os.Stdout, handler)
}

// RunWorkerLoop 基于有界 FrameReader（严禁 bufio.Scanner）运行双向 NDJSON Worker 循环。
// 读循环永不阻塞等待回合或权限决议，确保挂权限卡期间 CancelTurn / Steer 仍可即时响应。
func RunWorkerLoop(ctx context.Context, r io.Reader, w io.Writer, handler WorkerHandler) error {
	if handler == nil {
		handler = DefaultReferenceHandler()
	}

	var writeMu sync.Mutex
	send := func(msg UpMsg) error {
		raw, err := json.Marshal(msg)
		if err != nil {
			return err
		}
		raw = append(raw, '\n')
		writeMu.Lock()
		_, err = w.Write(raw)
		writeMu.Unlock()
		return err
	}

	var stateMu sync.Mutex
	mcpURL := ""
	workDir := ""
	permissionMode := ""
	model := ""
	effort := ""
	activeCancels := make(map[string]context.CancelFunc)
	activeSteers := make(map[string]chan string)
	permWaiters := make(map[string]chan PermissionReply)

	fr := shared.NewFrameReader(r, holderv1.FramingMode_FRAMING_MODE_NDJSON, shared.DefaultMaxFrameBytes)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		raw, err := fr.NextFrame()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		var msg DownMsg
		if err := json.Unmarshal(raw, &msg); err != nil {
			continue
		}

		switch msg.Type {
		case "init":
			stateMu.Lock()
			mcpURL = msg.McpEndpointURL
			workDir = msg.WorkDir
			permissionMode = msg.PermissionMode
			model = msg.Model
			effort = msg.Effort
			stateMu.Unlock()
			sid := msg.ResumeSessionID
			if sid == "" {
				sid = "sdk-sess-" + msg.InstanceID
			}
			_ = send(UpMsg{Type: "ready", SessionID: sid})

		case "submit_turn":
			turnID := msg.TurnID
			turnCtx, cancelTurn := context.WithCancel(ctx)
			steerCh := make(chan string, 8)

			stateMu.Lock()
			curMCP := mcpURL
			curWorkDir := workDir
			curPermMode := permissionMode
			curModel := model
			curEffort := effort
			activeCancels[turnID] = cancelTurn
			activeSteers[turnID] = steerCh
			stateMu.Unlock()

			_ = send(UpMsg{Type: "turn_opened", TurnID: turnID})

			go func(m DownMsg, tctx context.Context, cancel context.CancelFunc, sch chan string, url, wd, pm, mdl, eff string) {
				defer func() {
					cancel()
					stateMu.Lock()
					delete(activeCancels, m.TurnID)
					delete(activeSteers, m.TurnID)
					stateMu.Unlock()
				}()

				tc := &TurnContext{
					Context:        tctx,
					TurnID:         m.TurnID,
					DeliveryID:     m.DeliveryID,
					From:           m.From,
					Payload:        m.Payload,
					McpURL:         url,
					WorkDir:        wd,
					PermissionMode: pm,
					Model:          mdl,
					Effort:         eff,
					SteerCh:        sch,
					emitSurfaceFn: func(kind string, payload []byte) {
						_ = send(UpMsg{
							Type:         "surface_chunk",
							TurnID:       m.TurnID,
							ChunkKind:    kind,
							ChunkPayload: string(payload),
						})
					},
					emitActivityFn: func(kind, title, summary, detail, status string) {
						bounded := shared.BoundSurfacePayload([]byte(detail))
						_ = send(UpMsg{
							Type:            "surface_chunk",
							TurnID:          m.TurnID,
							ChunkKind:       kind,
							ChunkPayload:    string(bounded),
							ActivityTitle:   title,
							ActivitySummary: summary,
							ActivityStatus:  status,
						})
					},
					requestPermFn: func(pctx context.Context, kind, reqID, summary, rawPayload string, opts []WirePermissionOption) (PermissionReply, error) {
						ch := make(chan PermissionReply, 1)
						stateMu.Lock()
						permWaiters[reqID] = ch
						stateMu.Unlock()
						defer func() {
							stateMu.Lock()
							delete(permWaiters, reqID)
							stateMu.Unlock()
						}()

						msgType := "permission_request"
						if kind == "question" {
							msgType = "question_request"
						}
						_ = send(UpMsg{
							Type:            msgType,
							TurnID:          m.TurnID,
							NativeRequestID: reqID,
							RequestKind:     kind,
							Summary:         summary,
							RawPayload:      rawPayload,
							Options:         opts,
						})
						select {
						case reply := <-ch:
							return reply, nil
						case <-pctx.Done():
							return PermissionReply{}, pctx.Err()
						case <-tctx.Done():
							return PermissionReply{}, tctx.Err()
						}
					},
				}

				out, reason := handler.HandleTurn(tc)
				if reason == "" {
					if tctx.Err() != nil {
						reason = "aborted"
					} else {
						reason = "completed"
					}
				}
				if out != "" {
					tc.EmitSurfaceChunk("token_delta", []byte(out))
				}
				_ = send(UpMsg{
					Type:        "turn_closed",
					TurnID:      m.TurnID,
					CloseReason: reason,
					Output:      out,
				})
			}(msg, turnCtx, cancelTurn, steerCh, curMCP, curWorkDir, curPermMode, curModel, curEffort)

		case "steer":
			stateMu.Lock()
			ch, ok := activeSteers[msg.TurnID]
			stateMu.Unlock()
			if ok {
				select {
				case ch <- msg.Payload:
					_ = send(UpMsg{Type: "steer_ack", TurnID: msg.TurnID, Accepted: true})
				default:
					_ = send(UpMsg{Type: "steer_ack", TurnID: msg.TurnID, Accepted: false, Reason: "steer queue full"})
				}
			} else {
				_ = send(UpMsg{Type: "steer_ack", TurnID: msg.TurnID, Accepted: false, Reason: "turn not active"})
			}

		case "cancel_turn":
			stateMu.Lock()
			cancel, ok := activeCancels[msg.TurnID]
			stateMu.Unlock()
			if ok {
				cancel()
			}
			_ = send(UpMsg{Type: "cancel_ack", TurnID: msg.TurnID, Accepted: ok})

		case "permission_reply":
			stateMu.Lock()
			ch, ok := permWaiters[msg.NativeRequestID]
			if ok {
				delete(permWaiters, msg.NativeRequestID)
			}
			stateMu.Unlock()
			if ok {
				ch <- PermissionReply{
					NativeRequestID: msg.NativeRequestID,
					OptionID:        msg.OptionID,
					Scope:           msg.Scope,
					Reason:          msg.Reason,
					AnswerText:      msg.AnswerText,
				}
				_ = send(UpMsg{Type: "permission_ack", NativeRequestID: msg.NativeRequestID, Accepted: true})
			} else {
				_ = send(UpMsg{Type: "permission_ack", NativeRequestID: msg.NativeRequestID, Accepted: false, Reason: "permission request not pending"})
			}

		case "shutdown":
			stateMu.Lock()
			for _, cancel := range activeCancels {
				cancel()
			}
			stateMu.Unlock()
			return nil
		}
	}
}

// DefaultReferenceHandler 提供确定性参考 Worker 逻辑（支持权限触发、后台子进程、转向、取消与可选 MCP HTTP 调用），
// 专用于 Wave 0 skeleton-e2e、合规套件与混沌故障注入测试。
func DefaultReferenceHandler() WorkerHandler {
	return WorkerHandlerFunc(func(tc *TurnContext) (string, string) {
		p := strings.TrimSpace(tc.Payload)
		// 剥离运行时附加的 [nerv.message ...] 结构化上下文头，保持参考 Worker 指令匹配兼容。
		if strings.HasPrefix(p, "[nerv.message ") {
			if _, body, ok := strings.Cut(p, "\n"); ok {
				p = strings.TrimSpace(body)
			}
		}

		// 1. 权限回调或自由文本提问指令："require_permission:<req_id>" / "ask_question:<req_id>"
		if strings.HasPrefix(p, "require_permission") || strings.HasPrefix(p, "ask_question") {
			reqID := "sdk-perm-" + tc.TurnID
			if _, suffix, ok := strings.Cut(p, ":"); ok && suffix != "" {
				reqID = strings.TrimSpace(suffix)
			}
			isQuestion := strings.HasPrefix(p, "ask_question")
			var reply PermissionReply
			var err error
			if isQuestion {
				reply, err = tc.RequestQuestion(
					tc.Context,
					reqID,
					"SDK worker asks a free-text question",
					fmt.Sprintf(`{"question":true,"turn_id":%q,"payload":%q}`, tc.TurnID, p),
					nil,
				)
			} else {
				reply, err = tc.RequestPermission(
					tc.Context,
					reqID,
					"SDK worker requests tool execution approval",
					fmt.Sprintf(`{"tool":"exec","turn_id":%q,"payload":%q}`, tc.TurnID, p),
					[]WirePermissionOption{
						{OptionID: "allow_once", Label: "Allow once", Scope: "once"},
						{OptionID: "allow_always", Label: "Allow always", Scope: "persistent_session"},
						{OptionID: "deny", Label: "Deny", Scope: "deny"},
					},
				)
			}
			if err != nil {
				return "cancelled while awaiting permission", "aborted"
			}
			if reply.AnswerText != "" {
				return "answer:" + reply.AnswerText, "completed"
			}
			return "permission:" + reply.OptionID, "completed"
		}

		// 1b. 显式发射 L2 实时遥测片段指令："emit_surface:<kind>:<payload>"
		if strings.HasPrefix(p, "emit_surface:") {
			rest := strings.TrimPrefix(p, "emit_surface:")
			kind, body, ok := strings.Cut(rest, ":")
			if ok && kind != "" && body != "" {
				tc.EmitSurfaceChunk(kind, []byte(body))
			}
			return "surface:" + kind, "completed"
		}

		// 1c. 显式发射结构化活动指令："emit_activity:<kind>:<title>:<detail>"
		if strings.HasPrefix(p, "emit_activity:") {
			parts := strings.SplitN(strings.TrimPrefix(p, "emit_activity:"), ":", 3)
			if len(parts) == 3 && parts[0] != "" {
				tc.EmitActivity(parts[0], parts[1], parts[1], parts[2], "ok")
			}
			return "activity:" + parts[0], "completed"
		}

		// 2. 等待转向或取消指令："wait_steer"
		if strings.HasPrefix(p, "wait_steer") {
			select {
			case s := <-tc.SteerCh:
				return "steered:" + s, "completed"
			case <-tc.Context.Done():
				return "cancelled", "aborted"
			case <-time.After(10 * time.Second):
				return "timeout", "completed"
			}
		}

		// 3. 派发后台子进程后立刻结束主回合（用于验证 turn_open=false 与 quiescent=false 分离）："spawn_bg_sleep"
		if strings.HasPrefix(p, "spawn_bg_sleep") {
			cmd := exec.Command("sleep", "300")
			_ = cmd.Start()
			go func() { _ = cmd.Wait() }()
			return "bg_started", "completed"
		}

		// 4. 调用 MCP 端点测试指令："mcp_call:<json>"
		if strings.HasPrefix(p, "mcp_call:") && tc.McpURL != "" {
			body := strings.TrimPrefix(p, "mcp_call:")
			req, err := http.NewRequestWithContext(tc.Context, http.MethodPost, tc.McpURL, strings.NewReader(body))
			if err == nil {
				req.Header.Set("Content-Type", "application/json")
				resp, doErr := http.DefaultClient.Do(req)
				if doErr == nil {
					respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
					_ = resp.Body.Close()
					return string(respBody), "completed"
				}
			}
		}

		// 默认快速确定性完成
		return "ok:" + p, "completed"
	})
}
