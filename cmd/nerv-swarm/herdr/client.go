package herdr

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultDialTimeout = 5 * time.Second
	defaultCallTimeout = 10 * time.Second
	readBufSize        = 64 * 1024
)

// RPCError 表示 herdr-core 返回的结构化 JSON-RPC 2.0 错误（包含稳定的 data.kind）。
type RPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Kind    string `json:"kind,omitempty"`
	Hint    string `json:"hint,omitempty"`
}

// Error 返回中文可读的 RPC 错误说明。
func (e *RPCError) Error() string {
	if e == nil {
		return ""
	}
	if e.Kind != "" {
		return fmt.Sprintf("herdr-core RPC 错误 [%s] (code=%d): %s", e.Kind, e.Code, e.Message)
	}
	return fmt.Sprintf("herdr-core RPC 错误 (code=%d): %s", e.Code, e.Message)
}

// IsErrorKind 判断 err 是否为指定 error.data.kind 的 herdr-core RPC 错误。
func IsErrorKind(err error, kind string) bool {
	var rpcErr *RPCError
	if !errors.As(err, &rpcErr) {
		return false
	}
	return rpcErr.Kind == kind
}

// Status 描述终端通过 OSC 7501 上报的结构化运行状态。
type Status struct {
	State    string `json:"state"`
	App      string `json:"app,omitempty"`
	Title    string `json:"title,omitempty"`
	Msg      string `json:"msg,omitempty"`
	Kind     string `json:"kind,omitempty"`
	Progress *uint8 `json:"progress,omitempty"`
}

// Foreground 描述终端当前前台进程信息。
type Foreground struct {
	PID  uint32   `json:"pid"`
	Name string   `json:"name"`
	Argv []string `json:"argv"`
	Cwd  string   `json:"cwd"`
}

// Terminal 描述 herdr-core 维护的单个受管终端实体事实。
type Terminal struct {
	Address       string            `json:"address"`
	Name          string            `json:"name,omitempty"`
	Parent        string            `json:"parent,omitempty"`
	State         string            `json:"state"` // "live" | "finished"
	Argv          []string          `json:"argv"`
	Cwd           string            `json:"cwd"`
	Labels        map[string]string `json:"labels"`
	DieWithParent bool              `json:"die_with_parent"`
	Notify        bool              `json:"notify"`
	Keep          bool              `json:"keep"`
	RemoveOnExit  bool              `json:"rm"`
	Reported      bool              `json:"reported"`
	Status        *Status           `json:"status,omitempty"`
	StatusMs      *uint64           `json:"status_ms,omitempty"`
	Records       map[string]Status `json:"records,omitempty"`
	Turn          uint64            `json:"turn"`
	Title         string            `json:"title,omitempty"`
	Foreground    *Foreground       `json:"foreground,omitempty"`
	PID           *uint32           `json:"pid,omitempty"`
	ExitCode      *int32            `json:"exit_code,omitempty"`
	Signal        *int32            `json:"signal,omitempty"`
	Reason        string            `json:"reason,omitempty"`
	CreatedMs     uint64            `json:"created_ms"`
	FinishedMs    *uint64           `json:"finished_ms,omitempty"`
}

// RunRequest 描述 terminal.run 的 JSON-RPC 请求参数。
// NoNotify、OutliveParent、Wait 与 RemoveOnExit 始终显式序列化，确保与 herdr-core 契约精确一致。
type RunRequest struct {
	Argv          []string          `json:"argv,omitempty"`
	Cwd           string            `json:"cwd,omitempty"`
	Parent        string            `json:"parent,omitempty"`
	Name          string            `json:"name,omitempty"`
	NoNotify      bool              `json:"no_notify"`
	OutliveParent bool              `json:"outlive_parent"`
	Wait          bool              `json:"wait"`
	RemoveOnExit  bool              `json:"rm"`
	Env           map[string]string `json:"env,omitempty"`
	Labels        map[string]string `json:"labels,omitempty"`
}

// SubscribeRequest 描述 events.subscribe 的过滤条件。
type SubscribeRequest struct {
	Terminal   string            `json:"terminal,omitempty"`
	ChildrenOf string            `json:"children_of,omitempty"`
	Labels     map[string]string `json:"labels,omitempty"`
	Docs       []string          `json:"docs,omitempty"`
}

// Event 描述 events.subscribe 推送的单条实时通知（event / heartbeat / missed）。
type Event struct {
	Method   string          // "event" | "heartbeat" | "missed"
	Seq      uint64          // 序列号
	Terminal string          // 终端地址（event 通知）
	Type     string          // 事实类型（created / finished / removed / labels / status / ...）
	Data     json.RawMessage // 原始 data 载荷
	Snapshot []Terminal      // missed 通知附带的补全快照（若存在）
}

// FinishedEventData 描述 type="finished" 事件的结构化 data 字段。
type FinishedEventData struct {
	ExitCode   *int32  `json:"exit_code,omitempty"`
	Signal     *int32  `json:"signal,omitempty"`
	Reason     string  `json:"reason,omitempty"`
	FinishedMs *uint64 `json:"finished_ms,omitempty"`
}

// FinishedData 解析 type="finished" 事件的 data 字段。
func (e Event) FinishedData() (FinishedEventData, bool) {
	if e.Method != "event" || e.Type != "finished" || len(e.Data) == 0 {
		return FinishedEventData{}, false
	}
	var out FinishedEventData
	if err := json.Unmarshal(e.Data, &out); err != nil {
		return FinishedEventData{}, false
	}
	return out, true
}

// CreatedTerminal 解析 type="created" 事件的完整 Terminal 事实。
func (e Event) CreatedTerminal() (Terminal, bool) {
	if e.Method != "event" || e.Type != "created" || len(e.Data) == 0 {
		return Terminal{}, false
	}
	var out Terminal
	if err := json.Unmarshal(e.Data, &out); err != nil {
		return Terminal{}, false
	}
	return out, true
}

// Client 通过 Unix Domain Socket 与 herdr-core 执行行分隔 JSON-RPC 2.0 通信。
type Client struct {
	socketPath  string
	dialTimeout time.Duration
	callTimeout time.Duration
	nextID      atomic.Uint64
}

// NewClient 创建指向指定 Unix Socket 路径的纯标准库 herdr-core RPC 客户端。
func NewClient(socketPath string) *Client {
	return &Client{
		socketPath:  strings.TrimSpace(socketPath),
		dialTimeout: defaultDialTimeout,
		callTimeout: defaultCallTimeout,
	}
}

// SocketPath 返回客户端绑定的 Unix Socket 路径。
func (c *Client) SocketPath() string {
	return c.socketPath
}

type rpcRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      uint64 `json:"id"`
	Method  string `json:"method"`
	Params  any    `json:"params"`
}

type rpcErrorPayload struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

type rpcErrorData struct {
	Kind string `json:"kind,omitempty"`
	Hint string `json:"hint,omitempty"`
}

type rpcResponse struct {
	JSONRPC string           `json:"jsonrpc"`
	ID      json.RawMessage  `json:"id,omitempty"`
	Result  json.RawMessage  `json:"result,omitempty"`
	Error   *rpcErrorPayload `json:"error,omitempty"`
	Method  string           `json:"method,omitempty"`
	Params  json.RawMessage  `json:"params,omitempty"`
}

func (p *rpcErrorPayload) toRPCError() *RPCError {
	if p == nil {
		return nil
	}
	out := &RPCError{
		Code:    p.Code,
		Message: p.Message,
	}
	if len(p.Data) > 0 {
		var d rpcErrorData
		if json.Unmarshal(p.Data, &d) == nil {
			out.Kind = d.Kind
			out.Hint = d.Hint
		}
	}
	return out
}

func (c *Client) dial(ctx context.Context) (net.Conn, error) {
	if c.socketPath == "" {
		return nil, errors.New("herdr-core socket 路径不能为空")
	}
	dialer := &net.Dialer{Timeout: c.dialTimeout}
	conn, err := dialer.DialContext(ctx, "unix", c.socketPath)
	if err != nil {
		return nil, fmt.Errorf("连接 herdr-core socket %s 失败: %w", c.socketPath, err)
	}
	return conn, nil
}

func (c *Client) call(ctx context.Context, method string, params any, result any) error {
	if _, hasDeadline := ctx.Deadline(); !hasDeadline && c.callTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.callTimeout)
		defer cancel()
	}

	conn, err := c.dial(ctx)
	if err != nil {
		return err
	}

	// 监听上下文取消并立即关闭连接，避免读阻塞泄漏 goroutine。
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-done:
		}
	}()
	defer func() {
		close(done)
		_ = conn.Close()
	}()

	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}

	if params == nil {
		params = struct{}{}
	}
	req := rpcRequest{
		JSONRPC: "2.0",
		ID:      c.nextID.Add(1),
		Method:  method,
		Params:  params,
	}
	wire, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("序列化 %s 请求失败: %w", method, err)
	}
	wire = append(wire, '\n')
	if _, err := conn.Write(wire); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("写入 %s 请求失败: %w", method, err)
	}

	reader := bufio.NewReaderSize(conn, readBufSize)
	line, err := readLineBytes(reader)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("读取 %s 响应失败: %w", method, err)
	}

	var resp rpcResponse
	if err := json.Unmarshal(line, &resp); err != nil {
		return fmt.Errorf("解析 %s JSON-RPC 响应失败: %w", method, err)
	}
	if resp.Error != nil {
		return resp.Error.toRPCError()
	}
	if result != nil && len(resp.Result) > 0 {
		if err := json.Unmarshal(resp.Result, result); err != nil {
			return fmt.Errorf("解码 %s 返回结果失败: %w", method, err)
		}
	}
	return nil
}

// TerminalGet 查询单个终端（live 或 finished）的完整事实。
func (c *Client) TerminalGet(ctx context.Context, terminal string) (Terminal, error) {
	var out Terminal
	err := c.call(ctx, "terminal.get", map[string]any{
		"terminal": terminal,
	}, &out)
	return out, err
}

// TerminalRun 在 herdr-core 中创建并启动受管终端。
func (c *Client) TerminalRun(ctx context.Context, req RunRequest) (Terminal, error) {
	var out Terminal
	err := c.call(ctx, "terminal.run", req, &out)
	return out, err
}

type listResult struct {
	Terminals      []Terminal `json:"terminals"`
	HiddenFinished int        `json:"hidden_finished"`
}

// TerminalList 列出满足标签过滤条件的终端（all=true 包含 finished 终端）。
func (c *Client) TerminalList(ctx context.Context, all bool, labels map[string]string) ([]Terminal, error) {
	params := map[string]any{
		"all": all,
	}
	if len(labels) > 0 {
		params["labels"] = labels
	}
	var out listResult
	if err := c.call(ctx, "terminal.list", params, &out); err != nil {
		return nil, err
	}
	return out.Terminals, nil
}

// TerminalLabel 设置或删除终端标签（value 为空字符串表示删除对应 key）。
func (c *Client) TerminalLabel(ctx context.Context, terminal string, labels map[string]string) (Terminal, error) {
	var out Terminal
	err := c.call(ctx, "terminal.label", map[string]any{
		"terminal": terminal,
		"labels":   labels,
	}, &out)
	return out, err
}

// TerminalKill 终止指定受管终端内的程序并返回观测结果。
func (c *Client) TerminalKill(ctx context.Context, terminal string) (Terminal, error) {
	var out Terminal
	err := c.call(ctx, "terminal.kill", map[string]any{
		"terminal": terminal,
	}, &out)
	return out, err
}

type removeResult struct {
	Removed string `json:"removed"`
}

// TerminalRemove 移除已处于 finished 状态的终端记录。
func (c *Client) TerminalRemove(ctx context.Context, terminal string) error {
	var out removeResult
	return c.call(ctx, "terminal.rm", map[string]any{
		"terminal": terminal,
	}, &out)
}

type subscribeResult struct {
	Channel   *uint32    `json:"channel,omitempty"`
	Seq       uint64     `json:"seq"`
	Terminals []Terminal `json:"terminals"`
}

type eventNotificationParams struct {
	Seq      uint64          `json:"seq"`
	Terminal string          `json:"terminal"`
	Type     string          `json:"type"`
	Data     json.RawMessage `json:"data"`
}

type missedNotificationParams struct {
	Seq       uint64     `json:"seq"`
	Terminals []Terminal `json:"terminals,omitempty"`
}

// EventStream 持有单条 plain 模式 events.subscribe 长连接及其事件通道。
type EventStream struct {
	InitialSeq uint64
	Snapshot   []Terminal

	conn      net.Conn
	events    chan Event
	done      chan struct{}
	closeOnce sync.Once

	errMu sync.Mutex
	err   error
}

// Events 返回按序到达的 herdr-core 实时通知通道；连接关闭或出错后通道关闭。
func (s *EventStream) Events() <-chan Event {
	return s.events
}

// Err 返回导致事件流终止的错误（正常关闭或 ctx 取消后返回 nil 或对应错误）。
func (s *EventStream) Err() error {
	s.errMu.Lock()
	defer s.errMu.Unlock()
	return s.err
}

// Close 关闭底层 Unix Socket 连接并等待读取协程退出。
func (s *EventStream) Close() error {
	var cerr error
	s.closeOnce.Do(func() {
		cerr = s.conn.Close()
	})
	<-s.done
	return cerr
}

// SubscribeEvents 建立 plain 行分隔模式 events.subscribe 订阅流，
// 返回包含初始快照（Snapshot / InitialSeq）与后续实时通知通道的 EventStream。
func (c *Client) SubscribeEvents(ctx context.Context, req SubscribeRequest) (*EventStream, error) {
	conn, err := c.dial(ctx)
	if err != nil {
		return nil, err
	}

	// 握手阶段监听 ctx 取消，防止服务端未响应时卡死。
	handshakeDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-handshakeDone:
		}
	}()

	rpcReq := rpcRequest{
		JSONRPC: "2.0",
		ID:      c.nextID.Add(1),
		Method:  "events.subscribe",
		Params:  req,
	}
	wire, err := json.Marshal(rpcReq)
	if err != nil {
		close(handshakeDone)
		_ = conn.Close()
		return nil, fmt.Errorf("序列化 events.subscribe 请求失败: %w", err)
	}
	wire = append(wire, '\n')
	if _, err := conn.Write(wire); err != nil {
		close(handshakeDone)
		_ = conn.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("发送 events.subscribe 请求失败: %w", err)
	}

	reader := bufio.NewReaderSize(conn, readBufSize)
	line, err := readLineBytes(reader)
	close(handshakeDone)
	if err != nil {
		_ = conn.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("读取 events.subscribe 初始响应失败: %w", err)
	}

	var resp rpcResponse
	if err := json.Unmarshal(line, &resp); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("解析 events.subscribe 初始响应失败: %w", err)
	}
	if resp.Error != nil {
		_ = conn.Close()
		return nil, resp.Error.toRPCError()
	}

	var initRes subscribeResult
	if len(resp.Result) > 0 {
		if err := json.Unmarshal(resp.Result, &initRes); err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("解码 events.subscribe 初始快照失败: %w", err)
		}
	}

	stream := &EventStream{
		InitialSeq: initRes.Seq,
		Snapshot:   initRes.Terminals,
		conn:       conn,
		events:     make(chan Event, 64),
		done:       make(chan struct{}),
	}

	go func() {
		select {
		case <-ctx.Done():
			stream.closeOnce.Do(func() {
				_ = conn.Close()
			})
		case <-stream.done:
		}
	}()

	go stream.readLoop(ctx, reader)
	return stream, nil
}

func (s *EventStream) readLoop(ctx context.Context, reader *bufio.Reader) {
	defer close(s.done)
	defer close(s.events)
	defer s.closeOnce.Do(func() {
		_ = s.conn.Close()
	})

	minSeq := s.InitialSeq
	for {
		line, err := readLineBytes(reader)
		if err != nil {
			if ctx.Err() != nil {
				s.setErr(ctx.Err())
			} else if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				s.setErr(err)
			}
			return
		}
		trimmed := strings.TrimSpace(string(line))
		if trimmed == "" {
			continue
		}

		var notif rpcResponse
		if err := json.Unmarshal([]byte(trimmed), &notif); err != nil {
			s.setErr(fmt.Errorf("解析 herdr-core 事件通知失败: %w", err))
			return
		}
		if notif.Method == "" {
			continue
		}

		var ev Event
		ev.Method = notif.Method
		switch notif.Method {
		case "event":
			var p eventNotificationParams
			if err := json.Unmarshal(notif.Params, &p); err != nil {
				s.setErr(fmt.Errorf("解析 event 通知载荷失败: %w", err))
				return
			}
			if p.Seq > 0 && p.Seq <= minSeq {
				continue
			}
			if p.Seq > minSeq {
				minSeq = p.Seq
			}
			ev.Seq = p.Seq
			ev.Terminal = p.Terminal
			ev.Type = p.Type
			ev.Data = p.Data
		case "missed":
			var p missedNotificationParams
			if len(notif.Params) > 0 && json.Unmarshal(notif.Params, &p) == nil {
				ev.Seq = p.Seq
				ev.Snapshot = p.Terminals
				if p.Seq > minSeq {
					minSeq = p.Seq
				}
			}
		case "heartbeat":
			// 保持 Method="heartbeat" 透传或由消费端忽略。
		default:
			ev.Data = notif.Params
		}

		select {
		case s.events <- ev:
		case <-ctx.Done():
			s.setErr(ctx.Err())
			return
		}
	}
}

func (s *EventStream) setErr(err error) {
	s.errMu.Lock()
	if s.err == nil {
		s.err = err
	}
	s.errMu.Unlock()
}

// readLineBytes 使用 bufio.Reader 读取完整的一行（无 bufio.Scanner 64KB 单行上限）。
func readLineBytes(r *bufio.Reader) ([]byte, error) {
	line, err := r.ReadBytes('\n')
	if err != nil {
		if errors.Is(err, io.EOF) && len(line) > 0 {
			return line, nil
		}
		return nil, err
	}
	return line, nil
}
