package herdr

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// mockHerdrServer 在临时 Unix Socket 上模拟真实 herdr-core v0.1.22 的行分隔 JSON-RPC 2.0 协议。
type mockHerdrServer struct {
	t        *testing.T
	sockPath string
	ln       net.Listener

	mu          sync.Mutex
	nextTermNum int
	nextSeq     uint64
	terminals   map[string]*Terminal
	runRequests []RunRequest
	labelCalls  []mockLabelCall
	killCalls   []string
	rmCalls     []string
	subRequests []SubscribeRequest
	subscribers []*mockSubscriber
	beforeRun   func(req RunRequest, s *mockHerdrServer) *RPCError
	closed      bool
	conns       map[net.Conn]struct{}
	wg          sync.WaitGroup
}

type mockLabelCall struct {
	Terminal string
	Labels   map[string]string
}

type mockSubscriber struct {
	req  SubscribeRequest
	conn net.Conn
	mu   sync.Mutex
}

func newMockHerdrServer(t *testing.T) *mockHerdrServer {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "nerv-herdr-test-*")
	if err != nil {
		t.Fatalf("创建临时目录失败: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	sockPath := filepath.Join(dir, "core.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("监听 mock Unix Socket 失败: %v", err)
	}

	s := &mockHerdrServer{
		t:         t,
		sockPath:  sockPath,
		ln:        ln,
		terminals: make(map[string]*Terminal),
		conns:     make(map[net.Conn]struct{}),
	}

	s.wg.Add(1)
	go s.acceptLoop()
	t.Cleanup(s.Close)
	return s
}

func (s *mockHerdrServer) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	_ = s.ln.Close()
	for c := range s.conns {
		_ = c.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
}

func (s *mockHerdrServer) seedTerminal(term Terminal) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := cloneTerminal(term)
	if cp.Labels == nil {
		cp.Labels = make(map[string]string)
	}
	if cp.CreatedMs == 0 {
		cp.CreatedMs = uint64(time.Now().UnixMilli())
	}
	s.terminals[cp.Address] = &cp
}

func (s *mockHerdrServer) getTerminal(addr string) (Terminal, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.terminals[addr]
	if !ok {
		return Terminal{}, false
	}
	return cloneTerminal(*t), true
}

func (s *mockHerdrServer) listAllTerminals() []Terminal {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Terminal, 0, len(s.terminals))
	for _, t := range s.terminals {
		out = append(out, cloneTerminal(*t))
	}
	return out
}

func (s *mockHerdrServer) snapshotRunRequests() []RunRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]RunRequest, len(s.runRequests))
	copy(out, s.runRequests)
	return out
}

func (s *mockHerdrServer) snapshotLabelCalls() []mockLabelCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]mockLabelCall, len(s.labelCalls))
	for i, c := range s.labelCalls {
		m := make(map[string]string, len(c.Labels))
		for k, v := range c.Labels {
			m[k] = v
		}
		out[i] = mockLabelCall{Terminal: c.Terminal, Labels: m}
	}
	return out
}

func (s *mockHerdrServer) snapshotSubRequests() []SubscribeRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]SubscribeRequest, len(s.subRequests))
	copy(out, s.subRequests)
	return out
}

func (s *mockHerdrServer) subscriberCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.subscribers)
}

// simulateExternalKill 模拟用户在 Herdr 桌面端手动 kill 某个受管子终端并广播 finished 事件。
func (s *mockHerdrServer) simulateExternalKill(addr, reason string) {
	s.mu.Lock()
	t, ok := s.terminals[addr]
	if !ok {
		s.mu.Unlock()
		return
	}
	now := uint64(time.Now().UnixMilli())
	sig := int32(15)
	t.State = "finished"
	t.Reason = reason
	t.Signal = &sig
	t.FinishedMs = &now
	cp := cloneTerminal(*t)
	s.nextSeq++
	seq := s.nextSeq
	subs := append([]*mockSubscriber(nil), s.subscribers...)
	s.mu.Unlock()

	data, _ := json.Marshal(FinishedEventData{
		Signal:     &sig,
		Reason:     reason,
		FinishedMs: &now,
	})
	s.broadcastEvent(subs, cp, seq, "finished", data)
}

// pushNotification 直接向所有匹配订阅者推送自定义通知（如 heartbeat 或 missed）。
func (s *mockHerdrServer) pushNotification(method string, params any) {
	s.mu.Lock()
	subs := append([]*mockSubscriber(nil), s.subscribers...)
	s.mu.Unlock()

	rawParams, _ := json.Marshal(params)
	msg, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  json.RawMessage(rawParams),
	})
	msg = append(msg, '\n')
	for _, sub := range subs {
		sub.mu.Lock()
		_, _ = sub.conn.Write(msg)
		sub.mu.Unlock()
	}
}

func (s *mockHerdrServer) acceptLoop() {
	defer s.wg.Done()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			return
		}
		s.conns[conn] = struct{}{}
		s.mu.Unlock()

		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			defer func() {
				s.mu.Lock()
				delete(s.conns, c)
				s.removeSubscriberLocked(c)
				s.mu.Unlock()
				_ = c.Close()
			}()
			s.handleConn(c)
		}(conn)
	}
}

func (s *mockHerdrServer) removeSubscriberLocked(c net.Conn) {
	for i := 0; i < len(s.subscribers); i++ {
		if s.subscribers[i].conn == c {
			s.subscribers = append(s.subscribers[:i], s.subscribers[i+1:]...)
			i--
		}
	}
}

func (s *mockHerdrServer) handleConn(conn net.Conn) {
	reader := bufio.NewReader(conn)
	line, err := readLineBytes(reader)
	if err != nil {
		return
	}
	var req struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Method  string          `json:"method"`
		Params  json.RawMessage `json:"params"`
	}
	if err := json.Unmarshal(line, &req); err != nil {
		return
	}

	writeResp := func(result any, rpcErr *RPCError) {
		payload := map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
		}
		if rpcErr != nil {
			errObj := map[string]any{
				"code":    rpcErr.Code,
				"message": rpcErr.Message,
			}
			if rpcErr.Kind != "" || rpcErr.Hint != "" {
				errObj["data"] = map[string]string{
					"kind": rpcErr.Kind,
					"hint": rpcErr.Hint,
				}
			}
			payload["error"] = errObj
		} else {
			payload["result"] = result
		}
		raw, _ := json.Marshal(payload)
		_, _ = conn.Write(append(raw, '\n'))
	}

	switch req.Method {
	case "terminal.get":
		var p struct {
			Terminal string `json:"terminal"`
		}
		_ = json.Unmarshal(req.Params, &p)
		s.mu.Lock()
		t := s.findTerminalLocked(p.Terminal)
		if t == nil {
			s.mu.Unlock()
			writeResp(nil, &RPCError{Code: -32000, Message: "not found", Kind: "not_found"})
			return
		}
		cp := cloneTerminal(*t)
		s.mu.Unlock()
		writeResp(cp, nil)

	case "terminal.run":
		var p RunRequest
		_ = json.Unmarshal(req.Params, &p)

		s.mu.Lock()
		s.runRequests = append(s.runRequests, p)
		hook := s.beforeRun
		s.mu.Unlock()

		if hook != nil {
			if errResp := hook(p, s); errResp != nil {
				writeResp(nil, errResp)
				return
			}
		}

		s.mu.Lock()
		if p.Name != "" {
			for _, existing := range s.terminals {
				if existing.State == "live" && existing.Name == p.Name {
					s.mu.Unlock()
					writeResp(nil, &RPCError{
						Code:    -32000,
						Message: fmt.Sprintf("a live terminal is already named %q", p.Name),
						Kind:    "name_taken",
					})
					return
				}
			}
		}
		s.nextTermNum++
		addr := fmt.Sprintf("t%d", s.nextTermNum+10)
		labels := make(map[string]string, len(p.Labels))
		for k, v := range p.Labels {
			labels[k] = v
		}
		t := &Terminal{
			Address:       addr,
			Name:          p.Name,
			Parent:        p.Parent,
			State:         "live",
			Argv:          append([]string(nil), p.Argv...),
			Cwd:           p.Cwd,
			Labels:        labels,
			DieWithParent: !p.OutliveParent,
			Notify:        !p.NoNotify,
			RemoveOnExit:  p.RemoveOnExit,
			CreatedMs:     uint64(time.Now().UnixMilli()) + uint64(s.nextTermNum),
		}
		s.terminals[addr] = t
		cp := cloneTerminal(*t)
		s.nextSeq++
		seq := s.nextSeq
		subs := append([]*mockSubscriber(nil), s.subscribers...)
		s.mu.Unlock()

		writeResp(cp, nil)
		data, _ := json.Marshal(cp)
		s.broadcastEvent(subs, cp, seq, "created", data)

	case "terminal.list":
		var p struct {
			All    bool              `json:"all"`
			Labels map[string]string `json:"labels"`
		}
		_ = json.Unmarshal(req.Params, &p)
		s.mu.Lock()
		var list []Terminal
		hidden := 0
		for _, t := range s.terminals {
			if !matchesLabels(t.Labels, p.Labels) {
				continue
			}
			if !p.All && t.State != "live" {
				hidden++
				continue
			}
			list = append(list, cloneTerminal(*t))
		}
		s.mu.Unlock()
		if list == nil {
			list = []Terminal{}
		}
		writeResp(map[string]any{
			"terminals":       list,
			"hidden_finished": hidden,
			"machines":        []any{},
		}, nil)

	case "terminal.label":
		var p struct {
			Terminal string            `json:"terminal"`
			Labels   map[string]string `json:"labels"`
		}
		_ = json.Unmarshal(req.Params, &p)
		s.mu.Lock()
		lblCopy := make(map[string]string, len(p.Labels))
		for k, v := range p.Labels {
			lblCopy[k] = v
		}
		s.labelCalls = append(s.labelCalls, mockLabelCall{Terminal: p.Terminal, Labels: lblCopy})
		t := s.findTerminalLocked(p.Terminal)
		if t == nil {
			s.mu.Unlock()
			writeResp(nil, &RPCError{Code: -32000, Message: "not found", Kind: "not_found"})
			return
		}
		if t.Labels == nil {
			t.Labels = make(map[string]string)
		}
		for k, v := range p.Labels {
			if v == "" {
				delete(t.Labels, k)
			} else {
				t.Labels[k] = v
			}
		}
		cp := cloneTerminal(*t)
		s.mu.Unlock()
		writeResp(cp, nil)

	case "terminal.kill":
		var p struct {
			Terminal string `json:"terminal"`
		}
		_ = json.Unmarshal(req.Params, &p)
		s.mu.Lock()
		s.killCalls = append(s.killCalls, p.Terminal)
		t := s.findTerminalLocked(p.Terminal)
		if t == nil {
			s.mu.Unlock()
			writeResp(nil, &RPCError{Code: -32000, Message: "not found", Kind: "not_found"})
			return
		}
		now := uint64(time.Now().UnixMilli())
		sig := int32(15)
		t.State = "finished"
		t.Reason = "killed"
		t.Signal = &sig
		t.FinishedMs = &now
		cp := cloneTerminal(*t)
		s.nextSeq++
		seq := s.nextSeq
		subs := append([]*mockSubscriber(nil), s.subscribers...)
		s.mu.Unlock()

		writeResp(cp, nil)
		data, _ := json.Marshal(FinishedEventData{Signal: &sig, Reason: "killed", FinishedMs: &now})
		s.broadcastEvent(subs, cp, seq, "finished", data)

	case "terminal.rm":
		var p struct {
			Terminal string `json:"terminal"`
		}
		_ = json.Unmarshal(req.Params, &p)
		s.mu.Lock()
		s.rmCalls = append(s.rmCalls, p.Terminal)
		t := s.findTerminalLocked(p.Terminal)
		if t == nil {
			s.mu.Unlock()
			writeResp(nil, &RPCError{Code: -32000, Message: "not found", Kind: "not_found"})
			return
		}
		if t.State == "live" {
			s.mu.Unlock()
			writeResp(nil, &RPCError{Code: -32000, Message: t.Address + " is still running", Kind: "live"})
			return
		}
		cp := cloneTerminal(*t)
		delete(s.terminals, t.Address)
		s.nextSeq++
		seq := s.nextSeq
		subs := append([]*mockSubscriber(nil), s.subscribers...)
		s.mu.Unlock()

		writeResp(map[string]string{"removed": cp.Address}, nil)
		s.broadcastEvent(subs, cp, seq, "removed", json.RawMessage(`{}`))

	case "events.subscribe":
		var p SubscribeRequest
		_ = json.Unmarshal(req.Params, &p)
		sub := &mockSubscriber{req: p, conn: conn}

		s.mu.Lock()
		s.subRequests = append(s.subRequests, p)
		var snap []Terminal
		for _, t := range s.terminals {
			if matchesSub(t, p) {
				snap = append(snap, cloneTerminal(*t))
			}
		}
		if snap == nil {
			snap = []Terminal{}
		}
		seq := s.nextSeq
		s.subscribers = append(s.subscribers, sub)
		s.mu.Unlock()

		sub.mu.Lock()
		writeResp(map[string]any{
			"channel":   nil,
			"seq":       seq,
			"terminals": snap,
		}, nil)
		sub.mu.Unlock()

		// 保持长连接直到客户端关闭或服务端停机。
		buf := make([]byte, 1)
		for {
			if _, err := reader.Read(buf); err != nil {
				return
			}
		}

	default:
		writeResp(nil, &RPCError{Code: -32601, Message: "method not found", Kind: "method_not_found"})
	}
}

func (s *mockHerdrServer) findTerminalLocked(ref string) *Terminal {
	if t, ok := s.terminals[ref]; ok {
		return t
	}
	for _, t := range s.terminals {
		if t.State == "live" && t.Name == ref {
			return t
		}
	}
	return nil
}

func (s *mockHerdrServer) broadcastEvent(subs []*mockSubscriber, t Terminal, seq uint64, typ string, data json.RawMessage) {
	msg, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  "event",
		"params": map[string]any{
			"seq":      seq,
			"terminal": t.Address,
			"type":     typ,
			"data":     data,
		},
	})
	msg = append(msg, '\n')
	for _, sub := range subs {
		if !matchesSub(&t, sub.req) {
			continue
		}
		sub.mu.Lock()
		_, _ = sub.conn.Write(msg)
		sub.mu.Unlock()
	}
}

func matchesSub(t *Terminal, req SubscribeRequest) bool {
	if req.Terminal != "" && t.Address != req.Terminal {
		return false
	}
	if req.ChildrenOf != "" && t.Parent != req.ChildrenOf {
		return false
	}
	return matchesLabels(t.Labels, req.Labels)
}

func matchesLabels(actual, filter map[string]string) bool {
	for k, v := range filter {
		if actual[k] != v {
			return false
		}
	}
	return true
}

func cloneTerminal(t Terminal) Terminal {
	cp := t
	if t.Argv != nil {
		cp.Argv = append([]string(nil), t.Argv...)
	}
	if t.Labels != nil {
		cp.Labels = make(map[string]string, len(t.Labels))
		for k, v := range t.Labels {
			cp.Labels[k] = v
		}
	}
	return cp
}

func TestDetectEnv(t *testing.T) {
	t.Parallel()

	// 仅设置旧版 herdr TUI 环境变量时应返回 false。
	_, ok := DetectEnvFrom(func(k string) string {
		switch k {
		case "HERDR_ENV":
			return "1"
		case "HERDR_SOCKET_PATH":
			return "/tmp/herdr.sock"
		case "HERDR_PANE_ID":
			return "wA:p1"
		default:
			return ""
		}
	})
	if ok {
		t.Fatal("不应把旧版 herdr TUI 环境变量误判为 herdr-core")
	}

	// 缺少 HC_TERMINAL_ID 或 HC_TERMINAL_SOCKET 均应返回 false。
	if _, ok := DetectEnvFrom(func(k string) string {
		if k == "HC_TERMINAL_SOCKET" {
			return "/run/user/1001/herdr-core/default.sock"
		}
		return ""
	}); ok {
		t.Fatal("缺少 HC_TERMINAL_ID 时应返回 false")
	}

	// 齐全时返回解析后的 Env（含 HC_SCOPE）。
	env, ok := DetectEnvFrom(func(k string) string {
		switch k {
		case "HC_TERMINAL_SOCKET":
			return " /run/user/1001/herdr-core/default.sock "
		case "HC_TERMINAL_ID":
			return " t1h "
		case "HC_SCOPE":
			return " scope-abc "
		default:
			return ""
		}
	})
	if !ok {
		t.Fatal("同时具备 HC_TERMINAL_SOCKET 与 HC_TERMINAL_ID 时应探测成功")
	}
	if env.SocketPath != "/run/user/1001/herdr-core/default.sock" || env.TerminalID != "t1h" || env.Scope != "scope-abc" {
		t.Fatalf("DetectEnv 返回值不符合预期: %+v", env)
	}
}

func TestResolveBoardBin(t *testing.T) {
	t.Parallel()

	if got := ResolveBoardBin("/custom/bin/nerv-board"); got != "/custom/bin/nerv-board" {
		t.Fatalf("显式路径应直接生效，实际=%q", got)
	}

	tmpDir := t.TempDir()
	fakeSwarm := filepath.Join(tmpDir, "nerv-swarm")
	fakeBoard := filepath.Join(tmpDir, "nerv-board")
	if err := os.WriteFile(fakeSwarm, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatalf("写入伪造 nerv-swarm 失败: %v", err)
	}
	if err := os.WriteFile(fakeBoard, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatalf("写入伪造 nerv-board 失败: %v", err)
	}

	got := resolveBoardBinWith("", func() (string, error) {
		return fakeSwarm, nil
	}, func(string) (string, error) {
		return "/usr/local/bin/nerv-board", nil
	})
	if got != fakeBoard {
		t.Fatalf("应优先命中同目录 nerv-board，期望=%q 实际=%q", fakeBoard, got)
	}

	gotPath := resolveBoardBinWith("", func() (string, error) {
		return "", errors.New("no exe")
	}, func(string) (string, error) {
		return "/usr/local/bin/nerv-board", nil
	})
	if gotPath != "/usr/local/bin/nerv-board" {
		t.Fatalf("同目录不存在时应回退 PATH，期望=/usr/local/bin/nerv-board 实际=%q", gotPath)
	}
}

func TestClientRPCAndEventStream(t *testing.T) {
	t.Parallel()

	srv := newMockHerdrServer(t)
	srv.seedTerminal(Terminal{
		Address: "t1",
		State:   "live",
		Name:    "root",
		Labels:  map[string]string{"herdr.space": "sp1"},
	})

	client := NewClient(srv.sockPath)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 1. TerminalGet
	root, err := client.TerminalGet(ctx, "t1")
	if err != nil {
		t.Fatalf("TerminalGet 失败: %v", err)
	}
	if root.Address != "t1" || root.Labels["herdr.space"] != "sp1" {
		t.Fatalf("TerminalGet 结果不符合预期: %+v", root)
	}

	// 2. SubscribeEvents(children_of + labels)
	subCtx, subCancel := context.WithCancel(ctx)
	defer subCancel()
	stream, err := client.SubscribeEvents(subCtx, SubscribeRequest{
		ChildrenOf: "t1",
		Labels:     map[string]string{"nerv.managed": "1", "nerv.swarm": "sw1"},
	})
	if err != nil {
		t.Fatalf("SubscribeEvents 失败: %v", err)
	}
	defer func() { _ = stream.Close() }()

	subs := srv.snapshotSubRequests()
	if len(subs) != 1 || subs[0].ChildrenOf != "t1" || subs[0].Labels["nerv.swarm"] != "sw1" {
		t.Fatalf("events.subscribe 过滤参数未正确传递: %+v", subs)
	}

	// 3. TerminalRun + name_taken 错误码校验
	child, err := client.TerminalRun(ctx, RunRequest{
		Argv:          []string{"nerv-board", "follow", "--swarm", "sw1"},
		Cwd:           "/tmp/work",
		Parent:        "t1",
		Name:          "nerv-w1",
		NoNotify:      true,
		OutliveParent: false,
		Wait:          false,
		Env:           map[string]string{"NERV_SWARM_TOKEN": "tok-xyz"},
		Labels:        map[string]string{"nerv.managed": "1", "nerv.swarm": "sw1", "nerv.agent": "ag1"},
	})
	if err != nil {
		t.Fatalf("TerminalRun 失败: %v", err)
	}
	if child.Parent != "t1" || child.Notify || !child.DieWithParent {
		t.Fatalf("TerminalRun 返回拓扑/通知/生命周期字段不符合预期: %+v", child)
	}

	_, err = client.TerminalRun(ctx, RunRequest{
		Argv:          []string{"nerv-board"},
		Parent:        "t1",
		Name:          "nerv-w1",
		NoNotify:      true,
		OutliveParent: false,
		Wait:          false,
	})
	if !IsErrorKind(err, "name_taken") {
		t.Fatalf("重复活名应返回 name_taken 错误，实际=%v", err)
	}

	// 4. TerminalList(all=true, labels)
	listed, err := client.TerminalList(ctx, true, map[string]string{"nerv.managed": "1", "nerv.swarm": "sw1"})
	if err != nil {
		t.Fatalf("TerminalList 失败: %v", err)
	}
	if len(listed) != 1 || listed[0].Address != child.Address {
		t.Fatalf("TerminalList 应返回 1 条受管终端，实际=%+v", listed)
	}

	// 5. TerminalLabel 设置与删除
	labeled, err := client.TerminalLabel(ctx, "t1", map[string]string{"nerv.swarm": "sw1", "nerv.rev": "1"})
	if err != nil {
		t.Fatalf("TerminalLabel 设置失败: %v", err)
	}
	if labeled.Labels["nerv.swarm"] != "sw1" || labeled.Labels["herdr.space"] != "sp1" {
		t.Fatalf("TerminalLabel 设置后标签不符合预期: %+v", labeled.Labels)
	}
	labeled, err = client.TerminalLabel(ctx, "t1", map[string]string{"nerv.swarm": ""})
	if err != nil {
		t.Fatalf("TerminalLabel 删除失败: %v", err)
	}
	if _, exists := labeled.Labels["nerv.swarm"]; exists {
		t.Fatalf("空值应删除 nerv.swarm 标签，实际仍存在: %+v", labeled.Labels)
	}

	// 6. 对 live 终端调 TerminalRemove 应返回 live 错误，先 Kill 再 Remove 成功
	if err := client.TerminalRemove(ctx, child.Address); !IsErrorKind(err, "live") {
		t.Fatalf("对 live 终端调 TerminalRemove 应返回 live 错误，实际=%v", err)
	}
	killed, err := client.TerminalKill(ctx, child.Address)
	if err != nil {
		t.Fatalf("TerminalKill 失败: %v", err)
	}
	if killed.State != "finished" || killed.Reason != "killed" {
		t.Fatalf("TerminalKill 返回状态不符合预期: %+v", killed)
	}
	if err := client.TerminalRemove(ctx, child.Address); err != nil {
		t.Fatalf("TerminalRemove 失败: %v", err)
	}

	// 7. 校验事件流收到 created -> finished -> removed，以及 heartbeat 与 missed 通知
	var gotTypes []string
	deadline := time.After(2 * time.Second)
	for len(gotTypes) < 3 {
		select {
		case ev, ok := <-stream.Events():
			if !ok {
				t.Fatalf("事件流意外关闭，已收=%v err=%v", gotTypes, stream.Err())
			}
			if ev.Method == "event" {
				gotTypes = append(gotTypes, ev.Type)
			}
		case <-deadline:
			t.Fatalf("等待事件流超时，已收=%v", gotTypes)
		}
	}
	if strings.Join(gotTypes, ",") != "created,finished,removed" {
		t.Fatalf("事件序列不符合预期，期望=created,finished,removed 实际=%v", gotTypes)
	}

	srv.pushNotification("heartbeat", map[string]any{})
	srv.pushNotification("missed", map[string]any{"seq": 100, "terminals": []Terminal{}})
	gotMissed := false
	for !gotMissed {
		select {
		case ev := <-stream.Events():
			if ev.Method == "missed" && ev.Seq == 100 {
				gotMissed = true
			}
		case <-time.After(2 * time.Second):
			t.Fatal("等待 missed 通知超时")
		}
	}

	// 取消订阅上下文应立即收敛不阻塞。
	subCancel()
	if err := stream.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		t.Fatalf("关闭 EventStream 返回异常错误: %v", err)
	}
}
