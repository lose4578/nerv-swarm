package opencode

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared/compliance"
)

// mockOpenCodeServer 忠实模拟 opencode serve 1.1.51 的 HTTP 路由与多客户端 SSE 流。
type mockOpenCodeServer struct {
	srv *httptest.Server

	mu              sync.Mutex
	authPassword    string
	sessions        map[string]sessionInfo
	sessionSeq      int
	pendingPerms    map[string]permissionRequestWire
	replyCallCount  map[string]int
	mcpConnectCalls map[string]int
	mcpFailServers  map[string]bool
	promptMode      string // "normal" | "wait_abort" | "api_error" | "hold"
	abortCalls      int
	forkCalls       int
	sseSubs         map[chan []byte]struct{}
	sseDropChans    map[chan struct{}]struct{}
}

func newMockOpenCodeServer(t *testing.T, password string) *mockOpenCodeServer {
	t.Helper()
	m := &mockOpenCodeServer{
		authPassword:    password,
		sessions:        make(map[string]sessionInfo),
		pendingPerms:    make(map[string]permissionRequestWire),
		replyCallCount:  make(map[string]int),
		mcpConnectCalls: make(map[string]int),
		mcpFailServers:  make(map[string]bool),
		promptMode:      "normal",
		sseSubs:         make(map[chan []byte]struct{}),
		sseDropChans:    make(map[chan struct{}]struct{}),
	}
	m.srv = httptest.NewServer(http.HandlerFunc(m.handleHTTP))
	t.Cleanup(func() {
		m.dropAllSSE()
		m.srv.Close()
	})
	return m
}

func (m *mockOpenCodeServer) URL() string { return m.srv.URL }

func (m *mockOpenCodeServer) addSession(id string) {
	m.mu.Lock()
	m.sessions[id] = sessionInfo{ID: id}
	m.mu.Unlock()
}

func (m *mockOpenCodeServer) setPromptMode(mode string) {
	m.mu.Lock()
	m.promptMode = mode
	m.mu.Unlock()
}

func (m *mockOpenCodeServer) addPendingPermission(p permissionRequestWire, emitSSE bool) {
	m.mu.Lock()
	m.pendingPerms[p.ID] = p
	m.mu.Unlock()
	if emitSSE {
		m.broadcastEvent("permission.asked", p)
	}
}

func (m *mockOpenCodeServer) removePendingPermissionExternally(id string) {
	m.mu.Lock()
	delete(m.pendingPerms, id)
	m.mu.Unlock()
}

func (m *mockOpenCodeServer) broadcastEvent(evType string, props any) {
	rawProps, _ := json.Marshal(props)
	payload, _ := json.Marshal(map[string]any{
		"type":       evType,
		"properties": json.RawMessage(rawProps),
	})
	m.broadcastRawData(payload)
}

func (m *mockOpenCodeServer) broadcastRawData(data []byte) {
	m.mu.Lock()
	subs := make([]chan []byte, 0, len(m.sseSubs))
	for ch := range m.sseSubs {
		subs = append(subs, ch)
	}
	m.mu.Unlock()
	for _, ch := range subs {
		select {
		case ch <- data:
		default:
		}
	}
}

func (m *mockOpenCodeServer) dropAllSSE() {
	m.mu.Lock()
	drops := make([]chan struct{}, 0, len(m.sseDropChans))
	for ch := range m.sseDropChans {
		drops = append(drops, ch)
		delete(m.sseDropChans, ch)
	}
	m.mu.Unlock()
	for _, ch := range drops {
		close(ch)
	}
}

func (m *mockOpenCodeServer) handleHTTP(w http.ResponseWriter, r *http.Request) {
	if m.authPassword != "" {
		want := buildBasicAuthHeader("opencode", m.authPassword)
		if r.Header.Get("Authorization") != want {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte("Unauthorized"))
			return
		}
	}

	path := r.URL.Path
	switch {
	case r.Method == http.MethodGet && path == "/global/health":
		writeJSON(w, http.StatusOK, healthResponse{Healthy: true, Version: "1.1.51"})

	case r.Method == http.MethodGet && path == "/event":
		m.handleSSE(w, r)

	case r.Method == http.MethodPost && path == "/session":
		m.mu.Lock()
		m.sessionSeq++
		id := fmt.Sprintf("ses_mock_%d", m.sessionSeq)
		info := sessionInfo{ID: id}
		m.sessions[id] = info
		m.mu.Unlock()
		writeJSON(w, http.StatusOK, info)

	case r.Method == http.MethodGet && strings.HasPrefix(path, "/session/") && !strings.Contains(strings.TrimPrefix(path, "/session/"), "/"):
		id := strings.TrimPrefix(path, "/session/")
		m.mu.Lock()
		info, ok := m.sessions[id]
		m.mu.Unlock()
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]any{"name": "NotFoundError"})
			return
		}
		writeJSON(w, http.StatusOK, info)

	case r.Method == http.MethodPost && strings.HasPrefix(path, "/session/") && strings.HasSuffix(path, "/fork"):
		srcID := strings.TrimSuffix(strings.TrimPrefix(path, "/session/"), "/fork")
		m.mu.Lock()
		_, ok := m.sessions[srcID]
		if !ok {
			m.mu.Unlock()
			writeJSON(w, http.StatusNotFound, map[string]any{"name": "NotFoundError"})
			return
		}
		m.forkCalls++
		m.sessionSeq++
		forkID := fmt.Sprintf("ses_fork_%d", m.sessionSeq)
		info := sessionInfo{ID: forkID, ParentID: srcID}
		m.sessions[forkID] = info
		m.mu.Unlock()
		writeJSON(w, http.StatusOK, info)

	case r.Method == http.MethodPost && strings.HasPrefix(path, "/session/") && strings.HasSuffix(path, "/prompt_async"):
		sessID := strings.TrimSuffix(strings.TrimPrefix(path, "/session/"), "/prompt_async")
		m.mu.Lock()
		_, ok := m.sessions[sessID]
		mode := m.promptMode
		m.mu.Unlock()
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]any{"name": "NotFoundError"})
			return
		}
		var req promptAsyncRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.WriteHeader(http.StatusNoContent)

		go func() {
			if req.MessageID != "" {
				m.broadcastEvent("message.updated", map[string]any{
					"info": map[string]any{
						"id":        req.MessageID,
						"sessionID": sessID,
						"role":      "user",
					},
				})
			}
			switch mode {
			case "normal":
				m.broadcastEvent("session.status", map[string]any{"sessionID": sessID, "status": "busy"})
				time.Sleep(15 * time.Millisecond)
				m.broadcastEvent("session.idle", map[string]any{"sessionID": sessID})
			case "api_error":
				m.broadcastEvent("session.error", map[string]any{
					"sessionID": sessID,
					"error": map[string]any{
						"name": "APIError",
						"data": map[string]any{
							"message":     "This model is not available in your region.",
							"statusCode":  403,
							"isRetryable": false,
						},
					},
				})
			case "wait_abort", "hold":
				m.broadcastEvent("session.status", map[string]any{"sessionID": sessID, "status": "busy"})
			}
		}()

	case r.Method == http.MethodPost && strings.HasPrefix(path, "/session/") && strings.HasSuffix(path, "/abort"):
		sessID := strings.TrimSuffix(strings.TrimPrefix(path, "/session/"), "/abort")
		m.mu.Lock()
		_, ok := m.sessions[sessID]
		m.abortCalls++
		m.mu.Unlock()
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]any{"name": "NotFoundError"})
			return
		}
		writeJSON(w, http.StatusOK, true)
		go m.broadcastEvent("session.error", map[string]any{
			"sessionID": sessID,
			"error": map[string]any{
				"name": "MessageAbortedError",
				"data": map[string]any{"message": "The operation was aborted."},
			},
		})

	case r.Method == http.MethodGet && path == "/permission":
		m.mu.Lock()
		items := make([]permissionRequestWire, 0, len(m.pendingPerms))
		for _, p := range m.pendingPerms {
			items = append(items, p)
		}
		m.mu.Unlock()
		writeJSON(w, http.StatusOK, items)

	case r.Method == http.MethodPost && strings.HasPrefix(path, "/permission/") && strings.HasSuffix(path, "/reply"):
		permID := strings.TrimSuffix(strings.TrimPrefix(path, "/permission/"), "/reply")
		var body permissionReplyRequest
		_ = json.NewDecoder(r.Body).Decode(&body)
		m.mu.Lock()
		p, existed := m.pendingPerms[permID]
		delete(m.pendingPerms, permID)
		m.replyCallCount[permID]++
		m.mu.Unlock()
		// 忠实复现 #38 实测陷阱：即使重复回送，服务端也静默返回 HTTP 200 true
		writeJSON(w, http.StatusOK, true)
		if existed {
			go m.broadcastEvent("permission.replied", map[string]any{
				"sessionID": p.SessionID,
				"requestID": permID,
				"reply":     body.Reply,
			})
		}

	case r.Method == http.MethodPost && strings.HasPrefix(path, "/mcp/") && strings.HasSuffix(path, "/connect"):
		name := strings.TrimSuffix(strings.TrimPrefix(path, "/mcp/"), "/connect")
		m.mu.Lock()
		m.mcpConnectCalls[name]++
		shouldFail := m.mcpFailServers[name]
		m.mu.Unlock()
		if shouldFail {
			writeJSON(w, http.StatusOK, false)
			return
		}
		writeJSON(w, http.StatusOK, true)

	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (m *mockOpenCodeServer) handleSSE(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(": connected\n\n"))
	flusher.Flush()

	ch := make(chan []byte, 64)
	dropCh := make(chan struct{})
	m.mu.Lock()
	m.sseSubs[ch] = struct{}{}
	m.sseDropChans[dropCh] = struct{}{}
	m.mu.Unlock()

	defer func() {
		m.mu.Lock()
		delete(m.sseSubs, ch)
		delete(m.sseDropChans, dropCh)
		m.mu.Unlock()
	}()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-dropCh:
			return
		case data := <-ch:
			_, _ = w.Write([]byte("data: "))
			_, _ = w.Write(data)
			_, _ = w.Write([]byte("\n\n"))
			flusher.Flush()
		}
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func testOpKey(opID string) *nervv1.OpKey {
	return &nervv1.OpKey{
		Issuer:      "hub-test",
		SubjectId:   "driver-opencode-test",
		TargetScope: "node-1/agent/oc-1",
		OpId:        opID,
	}
}

// ============================================================================
// 1. 合规测试套件（compliance.RunHarnessDriverComplianceSuite）
// ============================================================================

func TestComplianceSuite(t *testing.T) {
	compliance.RunHarnessDriverComplianceSuite(t, func(t *testing.T) (spi.HarnessDriver, compliance.DriverComplianceConfig) {
		mock := newMockOpenCodeServer(t, "secret-pass")
		drv := New(
			WithOwnerNode("owner-alice", "node-1"),
			WithHTTPClient(mock.srv.Client()),
		)
		return drv, compliance.DriverComplianceConfig{
			ProbeSpec: spi.ProbeSpec{
				Binary:          "opencode",
				Mode:            "serve",
				Bridge:          "none",
				SecurityProfile: "open",
			},
			SpawnSpec: spi.SpawnSpec{
				InstanceID: "oc-comp-1",
				RunEpoch:   1,
				ExtraEnv: map[string]string{
					"NERV_OPENCODE_ENDPOINT":   mock.URL(),
					"OPENCODE_SERVER_PASSWORD": "secret-pass",
				},
			},
			SupportsSteer:      false,
			SupportsPermission: true,
		}
	})
}

// ============================================================================
// 2. Basic Auth 鉴权校验（401 -> 200）
// ============================================================================

func TestBasicAuthEnforcement(t *testing.T) {
	mock := newMockOpenCodeServer(t, "top-secret-pw")
	drv := New(WithHTTPClient(mock.srv.Client()))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 无密码必须被 401 拒绝并返回 AUTH_DENIED
	_, res, err := drv.Spawn(ctx, testOpKey("auth-fail-1"), spi.SpawnSpec{
		InstanceID: "oc-auth-fail",
		RunEpoch:   1,
		ExtraEnv: map[string]string{
			"NERV_OPENCODE_ENDPOINT": mock.URL(),
		},
	})
	if err != nil {
		t.Fatalf("Spawn 不应返回系统错误: %v", err)
	}
	if res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED || res.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("无密码时应返回 REJECTED(AUTH_DENIED)，实际: %+v", res)
	}

	// 携带正确 OPENCODE_SERVER_PASSWORD 应成功建立受管会话
	h, res, err := drv.Spawn(ctx, testOpKey("auth-ok-1"), spi.SpawnSpec{
		InstanceID: "oc-auth-ok",
		RunEpoch:   1,
		ExtraEnv: map[string]string{
			"NERV_OPENCODE_ENDPOINT":   mock.URL(),
			"OPENCODE_SERVER_PASSWORD": "top-secret-pw",
		},
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("正确密码 Spawn 应成功: res=%+v err=%v", res, err)
	}
	_, _ = drv.Close(ctx, h, testOpKey("auth-close-1"), spi.CloseDetach)
}

// ============================================================================
// 3. Adopt(Shared) + ForeignInputDetected + 禁 TerminateOwned + Quiesce(UNOBSERVABLE)
// ============================================================================

func TestAdoptSharedForeignInputAndCloseGuard(t *testing.T) {
	mock := newMockOpenCodeServer(t, "pw-adopt")
	mock.addSession("ses_shared_01")

	drv := New(WithHTTPClient(mock.srv.Client()))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	adoptRes, opRes, err := drv.Adopt(ctx, testOpKey("adopt-1"), spi.Endpoint{
		Address:    mock.URL(),
		SessionID:  "ses_shared_01",
		AuthHeader: buildBasicAuthHeader("opencode", "pw-adopt"),
	})
	if err != nil || opRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Adopt 失败: opRes=%+v err=%v", opRes, err)
	}
	if adoptRes.Exclusivity != spi.AdoptShared {
		t.Fatalf("opencode Adopt 必须诚实声明 AdoptShared，实际: %q", adoptRes.Exclusivity)
	}
	if adoptRes.Handle.Ownership != nervv1.OwnershipMode_OWNERSHIP_MODE_ADOPTED {
		t.Fatalf("Adopt Ownership 必须为 ADOPTED，实际: %v", adoptRes.Handle.Ownership)
	}

	// Adopted 外部服务端 Quiesce 必须诚实返回 UNOBSERVABLE
	q, err := drv.Quiesce(ctx, adoptRes.Handle)
	if err != nil || q != nervv1.QuiesceState_QUIESCE_STATE_UNOBSERVABLE {
		t.Fatalf("Adopted Quiesce 必须返回 UNOBSERVABLE，实际: q=%v err=%v", q, err)
	}

	stream, err := drv.StreamEvents(ctx, adoptRes.Handle, 0)
	if err != nil {
		t.Fatalf("StreamEvents 失败: %v", err)
	}
	defer func() { _ = stream.Close() }()

	// 本驱动提交的回合绝不应误报 ForeignInputDetected
	turnRes, err := drv.SubmitTurn(ctx, adoptRes.Handle, testOpKey("adopt-turn-1"), &nervv1.DeliveryFrame{
		DeliveryId: "dlv-own-1",
		Payload:    []byte("own message"),
	})
	if err != nil || turnRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Adopted SubmitTurn 失败: res=%+v err=%v", turnRes, err)
	}

	// 等待本回合结束，期间确认未误报 ForeignInputDetected
	deadline := time.After(3 * time.Second)
	for closed := false; !closed; {
		select {
		case f := <-stream.Events():
			if f.Kind == spi.FactForeignInputDetected {
				t.Fatalf("本驱动提交的消息不应误报 ForeignInputDetected: %+v", f)
			}
			if f.Kind == spi.FactTurnClosed {
				closed = true
			}
		case <-deadline:
			t.Fatal("等待本回合 TurnClosed 超时")
		}
	}

	// 模拟外部 opencode attach TUI 键入未知用户消息（连发两次 message.updated 验证去重）
	foreignEvt := map[string]any{
		"info": map[string]any{
			"id":        "msg_foreign_tui_999",
			"sessionID": "ses_shared_01",
			"role":      "user",
		},
	}
	mock.broadcastEvent("message.updated", foreignEvt)
	mock.broadcastEvent("message.updated", foreignEvt)

	select {
	case f := <-stream.Events():
		if f.Kind != spi.FactForeignInputDetected {
			t.Fatalf("预期收到 FactForeignInputDetected，实际: %+v", f)
		}
		if f.TurnID != "msg_foreign_tui_999" {
			t.Fatalf("外来消息 ID 不匹配: %q", f.TurnID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("等待 FactForeignInputDetected 超时")
	}

	// 确认重复 message.updated 未触发第二条 ForeignInputDetected
	select {
	case extra := <-stream.Events():
		if extra.Kind == spi.FactForeignInputDetected {
			t.Fatalf("同一外来消息不应重复发射 ForeignInputDetected: %+v", extra)
		}
	case <-time.After(100 * time.Millisecond):
	}

	// Adopted 会话严禁执行 CloseTerminateOwned
	termRes, err := drv.Close(ctx, adoptRes.Handle, testOpKey("adopt-term-deny"), spi.CloseTerminateOwned)
	if err != nil {
		t.Fatalf("Close 返回意外 error: %v", err)
	}
	if termRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
		termRes.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("Adopted 传入 CloseTerminateOwned 必须被拒绝(AUTH_DENIED)，实际: %+v", termRes)
	}

	// 改用 CloseDetach 必须成功
	detachRes, err := drv.Close(ctx, adoptRes.Handle, testOpKey("adopt-detach-ok"), spi.CloseDetach)
	if err != nil || detachRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Adopted CloseDetach 应成功: res=%+v err=%v", detachRes, err)
	}
}

// ============================================================================
// 4. SSE 4.2MB 单行无截断 + 超限对齐容错
// ============================================================================

func TestSSELargeLine4MBNoTruncation(t *testing.T) {
	mock := newMockOpenCodeServer(t, "")
	mock.setPromptMode("hold")
	drv := New(WithHTTPClient(mock.srv.Client()), WithEndpoint(mock.URL()))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	h, res, err := drv.Spawn(ctx, testOpKey("big-spawn"), spi.SpawnSpec{
		InstanceID: "oc-big-sse",
		RunEpoch:   1,
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}
	defer func() { _, _ = drv.Close(context.Background(), h, testOpKey("big-close"), spi.CloseDetach) }()

	sess, _ := drv.sessionByInstance(h.InstanceID)
	stream, err := drv.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatalf("StreamEvents 失败: %v", err)
	}
	defer func() { _ = stream.Close() }()

	if _, err := drv.SubmitTurn(ctx, h, testOpKey("big-turn"), &nervv1.DeliveryFrame{
		DeliveryId: "dlv-big-1",
		Payload:    []byte("trigger 4MB output"),
	}); err != nil {
		t.Fatalf("SubmitTurn 失败: %v", err)
	}

	// 广播超过实测 4.19MB（4,200,000 字节）的单行 SSE 事件，随后广播正常 session.idle
	bigText := strings.Repeat("A", 4*1024*1024+100*1024)
	mock.broadcastEvent("message.part.updated", map[string]any{
		"part": map[string]any{
			"sessionID": sess.nativeSessionID,
			"type":      "text",
			"text":      bigText,
		},
	})
	mock.broadcastEvent("session.idle", map[string]any{"sessionID": sess.nativeSessionID})

	deadline := time.After(5 * time.Second)
	sawClosed := false
	for !sawClosed {
		select {
		case f := <-stream.Events():
			if f.Kind == spi.FactGap {
				t.Fatalf("4.2MB 单行在默认 16MB 上限内不应触发 Gap: %+v", f)
			}
			if f.Kind == spi.FactTurnClosed && f.CloseReason == nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED {
				sawClosed = true
			}
		case <-deadline:
			t.Fatal("等待 4.2MB SSE 后的 TurnClosed 超时")
		}
	}

	// 同时验证 sseReader 在人为低上限下超长行返回 FRAME_TOO_LARGE 且不破坏后续帧边界
	small := newSSEReader(strings.NewReader("data: "+strings.Repeat("X", 200)+"\n\ndata: ok\n\n"), 64)
	if _, err := small.Next(); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE {
		t.Fatalf("超限单行应返回 ERROR_CODE_FRAME_TOO_LARGE，实际: %v", err)
	}
	ev, err := small.Next()
	if err != nil || string(ev.Data) != "ok" {
		t.Fatalf("超限单行排空后下一帧应对齐读取到 ok，实际: ev=%q err=%v", string(ev.Data), err)
	}
}

// ============================================================================
// 5. ListPending 断连补查 + 10 元组校验 + 防重复抢答（即使服务端静默返回 200 true）
// ============================================================================

func TestListPendingAfterDisconnectAndPermissionGuards(t *testing.T) {
	mock := newMockOpenCodeServer(t, "")
	drv := New(
		WithOwnerNode("owner-bob", "node-9"),
		WithHTTPClient(mock.srv.Client()),
		WithEndpoint(mock.URL()),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	h, res, err := drv.Spawn(ctx, testOpKey("perm-spawn"), spi.SpawnSpec{
		InstanceID: "oc-perm-1",
		RunEpoch:   2,
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}
	defer func() { _, _ = drv.Close(context.Background(), h, testOpKey("perm-close"), spi.CloseDetach) }()

	sess, _ := drv.sessionByInstance(h.InstanceID)
	stream, err := drv.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatalf("StreamEvents 失败: %v", err)
	}
	defer func() { _ = stream.Close() }()

	// 强制断开当前 SSE 连接，在断连期间服务端挂起一条新权限请求（模拟错过 SSE permission.asked）
	mock.dropAllSSE()
	mock.addPendingPermission(permissionRequestWire{
		ID:         "per_reconnect_01",
		SessionID:  sess.nativeSessionID,
		Permission: "bash",
		Patterns:   []string{"echo hello"},
		Always:     []string{"echo *"},
	}, false)

	// 确认流上收到了断连 FactGap
	select {
	case f := <-stream.Events():
		if f.Kind != spi.FactGap {
			t.Fatalf("SSE 意外断开应先发射 FactGap，实际: %+v", f)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("等待断连 FactGap 超时")
	}

	// 经 ListPending 直接查询 GET /permission 补查未决权限
	pending, err := drv.ListPending(ctx, h)
	if err != nil || len(pending) != 1 {
		t.Fatalf("ListPending 应补查到 1 条未决权限: len=%d err=%v", len(pending), err)
	}
	p := pending[0]
	if p.RequestKey.GetNativeRequestId() != "per_reconnect_01" ||
		p.RequestKey.GetOwnerId() != "owner-bob" ||
		p.RequestKey.GetNodeId() != "node-9" {
		t.Fatalf("RequestKey 元数据不符: %+v", p.RequestKey)
	}

	// 校验 always 选项必须标 PERSISTENT_WORKSPACE 且 RequiresSovereignSignoff=true
	var sawAlways bool
	for _, opt := range p.Options {
		if opt.GetOptionId() == "always" {
			sawAlways = true
			if opt.GetScope() != nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_WORKSPACE || !opt.GetRequiresSovereignSignoff() {
				t.Fatalf("always 选项必须标 PERSISTENT_WORKSPACE 且需主权签字: %+v", opt)
			}
		}
	}
	if !sawAlways {
		t.Fatal("ListPending 缺少 always 结构化选项")
	}

	// 篡改 RequestDigest 必须被拒绝
	badKey := clonePendingRequest(p).RequestKey
	badKey.RequestDigest = bytes.Repeat([]byte{0xff}, 32)
	tamperRes, err := drv.ForwardPermissionReply(ctx, testOpKey("perm-tamper"), badKey, spi.PermissionDecision{
		OptionID: "once",
		Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
	})
	if err != nil || tamperRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
		tamperRes.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
		t.Fatalf("篡改摘要必须返回 REJECTED(IDEMPOTENCY_CONFLICT)，实际: res=%+v err=%v", tamperRes, err)
	}

	// 首次合法回送 once 必须成功
	okRes, err := drv.ForwardPermissionReply(ctx, testOpKey("perm-reply-1"), p.RequestKey, spi.PermissionDecision{
		OptionID: "once",
		Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
	})
	if err != nil || okRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("首次权限回送应成功: res=%+v err=%v", okRes, err)
	}

	// 第二次换新 OpKey 抢答 reject：即便 mock 服务端会对重复 POST 静默返 200 true，驱动必须在本地拦截拒绝！
	dupRes, err := drv.ForwardPermissionReply(ctx, testOpKey("perm-reply-dup"), p.RequestKey, spi.PermissionDecision{
		OptionID: "reject",
		Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_DENY,
	})
	if err != nil || dupRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
		dupRes.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_ALREADY_COMMITTED {
		t.Fatalf("重复抢答必须被拒绝(ALREADY_COMMITTED)，实际: res=%+v err=%v", dupRes, err)
	}

	mock.mu.Lock()
	replyCount := mock.replyCallCount["per_reconnect_01"]
	mock.mu.Unlock()
	if replyCount != 1 {
		t.Fatalf("服务端只应收到 1 次 POST /permission/reply，实际收到 %d 次", replyCount)
	}

	// 模拟多客户端外部先答复掉第二条权限请求：驱动发送前核查 GET /permission 必须拒绝
	mock.addPendingPermission(permissionRequestWire{
		ID:         "per_raced_ext_02",
		SessionID:  sess.nativeSessionID,
		Permission: "bash",
		Patterns:   []string{"uname -s"},
		Always:     []string{"uname *"},
	}, false)
	pending2, err := drv.ListPending(ctx, h)
	if err != nil || len(pending2) != 1 {
		t.Fatalf("ListPending 第二条权限失败: len=%d err=%v", len(pending2), err)
	}
	mock.removePendingPermissionExternally("per_raced_ext_02")

	racedRes, err := drv.ForwardPermissionReply(ctx, testOpKey("perm-raced-ext"), pending2[0].RequestKey, spi.PermissionDecision{
		OptionID: "once",
		Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
	})
	if err != nil || racedRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
		racedRes.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_ALREADY_COMMITTED {
		t.Fatalf("外部已答复的权限请求必须返回 REJECTED(ALREADY_COMMITTED)，实际: res=%+v err=%v", racedRes, err)
	}
}

// ============================================================================
// 6. CancelTurn(MessageAbortedError) 与 APIError 回合终结原因
// ============================================================================

func TestAbortAndAPIErrorCloseReasons(t *testing.T) {
	mock := newMockOpenCodeServer(t, "")
	drv := New(WithHTTPClient(mock.srv.Client()), WithEndpoint(mock.URL()))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	h, _, err := drv.Spawn(ctx, testOpKey("err-spawn"), spi.SpawnSpec{InstanceID: "oc-err-1", RunEpoch: 1})
	if err != nil {
		t.Fatalf("Spawn 失败: %v", err)
	}
	defer func() { _, _ = drv.Close(context.Background(), h, testOpKey("err-close"), spi.CloseDetach) }()

	stream, _ := drv.StreamEvents(ctx, h, 0)
	defer func() { _ = stream.Close() }()

	// 场景 A：CancelTurn 触发 MessageAbortedError -> TURN_CLOSE_REASON_ABORTED
	mock.setPromptMode("wait_abort")
	_, _ = drv.SubmitTurn(ctx, h, testOpKey("err-turn-abort"), &nervv1.DeliveryFrame{Payload: []byte("sleep 999")})
	cancelRes, err := drv.CancelTurn(ctx, h, testOpKey("err-cancel-1"), "turn-abort")
	if err != nil || cancelRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("CancelTurn 应成功: res=%+v err=%v", cancelRes, err)
	}
	waitCloseReason(t, stream, nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED)

	// 场景 B：供应商 403 APIError -> TURN_CLOSE_REASON_CRASHED
	mock.setPromptMode("api_error")
	_, _ = drv.SubmitTurn(ctx, h, testOpKey("err-turn-api"), &nervv1.DeliveryFrame{Payload: []byte("blocked region")})
	waitCloseReason(t, stream, nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED)
}

func waitCloseReason(t *testing.T, stream spi.DriverFactsStream, want nervv1.TurnCloseReason) {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case f := <-stream.Events():
			if f.Kind == "IDLE" {
				t.Fatal("严禁发射 IDLE 事件")
			}
			if f.Kind == spi.FactTurnClosed {
				if f.CloseReason != want {
					t.Fatalf("预期 CloseReason=%v，实际=%v", want, f.CloseReason)
				}
				return
			}
		case <-deadline:
			t.Fatalf("等待 TurnClosed(%v) 超时", want)
		}
	}
}

// ============================================================================
// 7. Resume、ForkFromHandoff、Observe、Bridge、Steer 与 ReconnectMCP
// ============================================================================

func TestResumeForkObserveBridgeSteerAndReconnectMCP(t *testing.T) {
	mock := newMockOpenCodeServer(t, "")
	mock.addSession("ses_existing_100")

	drv := New(WithHTTPClient(mock.srv.Client()), WithEndpoint(mock.URL()))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Resume 404 不存在会话必须拒绝
	_, badResume, err := drv.Resume(ctx, testOpKey("resume-404"), spi.ResumeSpec{
		Spawn:           spi.SpawnSpec{InstanceID: "oc-res-404", RunEpoch: 1},
		NativeSessionID: "ses_nonexistent",
	})
	if err != nil || badResume.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
		badResume.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Fatalf("Resume 不存在会话必须返回 REJECTED(NOT_FOUND)，实际: res=%+v err=%v", badResume, err)
	}

	// Resume 存在会话应成功
	resHandle, okResume, err := drv.Resume(ctx, testOpKey("resume-ok"), spi.ResumeSpec{
		Spawn:           spi.SpawnSpec{InstanceID: "oc-res-ok", RunEpoch: 1},
		NativeSessionID: "ses_existing_100",
	})
	if err != nil || okResume.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Resume 存在会话应成功: res=%+v err=%v", okResume, err)
	}
	defer func() { _, _ = drv.Close(context.Background(), resHandle, testOpKey("res-close"), spi.CloseDetach) }()

	// ForkFromHandoff 带源会话应调用原生 POST /session/{id}/fork
	forkHandle, forkRes, err := drv.ForkFromHandoff(ctx, testOpKey("fork-src"), spi.HandoffSpawnSpec{
		Spawn: spi.SpawnSpec{
			InstanceID: "oc-fork-1",
			RunEpoch:   1,
		},
		Handoff: &nervv1.HandoffSnapshot{
			HandoffId:     "ho-1",
			SourceAgentId: "ses_existing_100",
		},
	})
	if err != nil || forkRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("ForkFromHandoff 失败: res=%+v err=%v", forkRes, err)
	}
	defer func() {
		_, _ = drv.Close(context.Background(), forkHandle, testOpKey("fork-close"), spi.CloseDetach)
	}()

	mock.mu.Lock()
	forks := mock.forkCalls
	mock.mu.Unlock()
	if forks != 1 {
		t.Fatalf("带源会话的 ForkFromHandoff 应调用 /fork 1 次，实际 %d 次", forks)
	}

	// Observe 只读校验
	obs, err := drv.Observe(ctx, spi.SessionLocator{Endpoint: mock.URL(), SessionID: "ses_existing_100"})
	if err != nil || !obs.ReadOnly || obs.DriverName != DriverName {
		t.Fatalf("Observe 应返回只读句柄: obs=%+v err=%v", obs, err)
	}

	// Bridge 与 Steer 必须诚实返回 UNSUPPORTED_FEATURE
	_, bridgeRes, err := drv.Bridge(ctx, testOpKey("bridge-1"), spi.BridgeHandshake{InstanceID: "oc-b"})
	if err != nil || bridgeRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
		bridgeRes.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE {
		t.Fatalf("Bridge 必须返回 REJECTED(UNSUPPORTED_FEATURE): %+v err=%v", bridgeRes, err)
	}
	steerRes, err := drv.Steer(ctx, resHandle, testOpKey("steer-1"), spi.SteerPayload{TurnID: "t1"})
	if err != nil || steerRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
		steerRes.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE {
		t.Fatalf("Steer 必须返回 REJECTED(UNSUPPORTED_FEATURE): %+v err=%v", steerRes, err)
	}

	// ReconnectMCP 成功与失败校验
	if err := drv.ReconnectMCP(ctx, resHandle, "nerv"); err != nil {
		t.Fatalf("ReconnectMCP(nerv) 应成功: %v", err)
	}
	mock.mu.Lock()
	cnt := mock.mcpConnectCalls["nerv"]
	mock.mcpFailServers["broken_mcp"] = true
	mock.mu.Unlock()
	if cnt != 1 {
		t.Fatalf("POST /mcp/nerv/connect 应被调用 1 次，实际 %d", cnt)
	}
	if err := drv.ReconnectMCP(ctx, resHandle, "broken_mcp"); err == nil {
		t.Fatal("服务端返回 false 时 ReconnectMCP 必须报错")
	}
	if err := drv.ReconnectMCP(ctx, resHandle, ""); err == nil {
		t.Fatal("空 MCP 名称必须报错")
	}
}

// ============================================================================
// 8. 环境变量隔离（XDG + socks5 清洗 + OPENCODE_CONFIG_CONTENT）与受管子进程生命周期
// ============================================================================

func TestBuildIsolatedEnvSanitization(t *testing.T) {
	isoRoot := t.TempDir()
	baseEnv := []string{
		"PATH=/usr/bin",
		"HOME=/home/original-user",
		"ALL_PROXY=socks5://127.0.0.1:17846",
		"all_proxy=socks5h://127.0.0.1:17846",
		"HTTP_PROXY=http://127.0.0.1:8080",
	}
	env, err := buildIsolatedEnv(baseEnv, isoRoot, spi.SpawnSpec{
		InstanceID:     "iso-1",
		McpEndpointURL: "http://127.0.0.1:9999/mcp/v1/worker",
		ExtraEnv: map[string]string{
			"NERV_CANARY": "alive",
		},
	}, 210000)
	if err != nil {
		t.Fatalf("buildIsolatedEnv 失败: %v", err)
	}

	envMap := make(map[string]string, len(env))
	for _, kv := range env {
		k, v, _ := strings.Cut(kv, "=")
		envMap[k] = v
	}

	for _, banned := range []string{"ALL_PROXY", "all_proxy"} {
		if v, exists := envMap[banned]; exists {
			t.Fatalf("socks5 代理 %s=%q 必须被清洗", banned, v)
		}
	}
	if envMap["HTTP_PROXY"] != "http://127.0.0.1:8080" {
		t.Fatalf("非 socks5 代理不应被误删: %q", envMap["HTTP_PROXY"])
	}
	for _, xdg := range []string{"XDG_CONFIG_HOME", "OPENCODE_CONFIG_DIR", "XDG_DATA_HOME", "XDG_STATE_HOME", "XDG_CACHE_HOME"} {
		if !strings.HasPrefix(envMap[xdg], isoRoot) {
			t.Fatalf("隔离变量 %s=%q 必须位于 %s 下", xdg, envMap[xdg], isoRoot)
		}
	}
	var cfg struct {
		MCP map[string]struct {
			Type    string `json:"type"`
			URL     string `json:"url"`
			Enabled bool   `json:"enabled"`
			Timeout int    `json:"timeout"`
		} `json:"mcp"`
	}
	if err := json.Unmarshal([]byte(envMap["OPENCODE_CONFIG_CONTENT"]), &cfg); err != nil {
		t.Fatalf("OPENCODE_CONFIG_CONTENT 解析失败: %v", err)
	}
	nervMCP := cfg.MCP["nerv"]
	if nervMCP.URL != "http://127.0.0.1:9999/mcp/v1/worker" || !nervMCP.Enabled || nervMCP.Timeout != 210000 {
		t.Fatalf("OPENCODE_CONFIG_CONTENT MCP 透传不匹配: %+v", nervMCP)
	}
}

// TestSpawnManagedSubprocessLifecycle 通过测试二进制自举真实子进程，完整验证：
// 显式临时端口分配（非 0 / 非 4096）、独立进程组、健康轮询、Quiesce 观测与 CloseTerminateOwned 进程组回收。
func TestSpawnManagedSubprocessLifecycle(t *testing.T) {
	stateRoot := t.TempDir()
	wrapperScript := filepath.Join(t.TempDir(), "fake-opencode")
	// 轻薄 shell 包装器将 opencode serve --port <N> --hostname 127.0.0.1 转发至当前测试二进制的 helper 模式
	script := fmt.Sprintf("#!/bin/sh\nexec env GO_WANT_MOCK_OPENCODE_SERVE=1 %q -test.run=^TestHelperMockOpenCodeServe$ -- \"$@\"\n", os.Args[0])
	if err := os.WriteFile(wrapperScript, []byte(script), 0o755); err != nil {
		t.Fatalf("写入伪 opencode 包装脚本失败: %v", err)
	}

	drv := New(
		WithStateRootDir(stateRoot),
		WithBinary(wrapperScript),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	h, res, err := drv.Spawn(ctx, testOpKey("proc-spawn-1"), spi.SpawnSpec{
		InstanceID:     "oc-proc-1",
		RunEpoch:       1,
		McpEndpointURL: "http://127.0.0.1:18080/mcp/v1/worker",
		ExtraEnv: map[string]string{
			"OPENCODE_SERVER_PASSWORD": "subproc-pw",
		},
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("受管子进程 Spawn 失败: res=%+v err=%v", res, err)
	}

	// 受管子进程无后台子任务时 Quiesce 必须返回 QUIESCENT
	q, err := drv.Quiesce(ctx, h)
	if err != nil || q != nervv1.QuiesceState_QUIESCE_STATE_QUIESCENT {
		t.Fatalf("无后台子进程时 Quiesce 应为 QUIESCENT，实际: q=%v err=%v", q, err)
	}

	// CloseTerminateOwned 必须彻底终止受管进程组并返回 CloseReport
	closeRes, err := drv.Close(ctx, h, testOpKey("proc-close-1"), spi.CloseTerminateOwned)
	if err != nil || closeRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("CloseTerminateOwned 失败: res=%+v err=%v", closeRes, err)
	}
	report := closeRes.GetReceipt().GetEffectEvidence().GetCloseReport()
	if report == nil || len(report.GetRemainingChildPids()) != 0 {
		t.Fatalf("进程组终止后不应残留存活子进程: %+v", report)
	}

	// Lookup 不依赖存活 Handle，关闭后仍可查到 Spawn 与 Close 账本记录
	looked, err := drv.Lookup(ctx, testOpKey("proc-close-1"))
	if err != nil || looked.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("关闭后 Lookup 应仍能查到历史记录: res=%+v err=%v", looked, err)
	}
}

// TestHelperMockOpenCodeServe 供 TestSpawnManagedSubprocessLifecycle 自举的极简受管 HTTP/SSE 进程。
func TestHelperMockOpenCodeServe(t *testing.T) {
	if os.Getenv("GO_WANT_MOCK_OPENCODE_SERVE") != "1" {
		return
	}
	var port int
	var host string
	args := os.Args
	for i := 0; i < len(args); i++ {
		if args[i] == "--port" && i+1 < len(args) {
			port, _ = strconv.Atoi(args[i+1])
		}
		if args[i] == "--hostname" && i+1 < len(args) {
			host = args[i+1]
		}
	}
	if port <= 0 || port == 4096 || host != "127.0.0.1" {
		os.Exit(2)
	}
	// 验证 XDG 隔离目录与 MCP 配置均已生效
	if os.Getenv("XDG_CONFIG_HOME") == "" || os.Getenv("OPENCODE_CONFIG_DIR") == "" || os.Getenv("OPENCODE_CONFIG_CONTENT") == "" {
		os.Exit(3)
	}

	wantAuth := buildBasicAuthHeader("opencode", os.Getenv("OPENCODE_SERVER_PASSWORD"))
	var seq atomic.Int32
	mux := http.NewServeMux()
	authWrap := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if wantAuth != "" && r.Header.Get("Authorization") != wantAuth {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			next(w, r)
		}
	}
	mux.HandleFunc("/global/health", authWrap(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, healthResponse{Healthy: true, Version: "1.1.51"})
	}))
	mux.HandleFunc("/session", authWrap(func(w http.ResponseWriter, _ *http.Request) {
		id := fmt.Sprintf("ses_sub_%d", seq.Add(1))
		writeJSON(w, http.StatusOK, sessionInfo{ID: id})
	}))
	mux.HandleFunc("/event", authWrap(func(w http.ResponseWriter, r *http.Request) {
		flusher, _ := w.(http.Flusher)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(": ok\n\n"))
		if flusher != nil {
			flusher.Flush()
		}
		<-r.Context().Done()
	}))

	addr := fmt.Sprintf("%s:%d", host, port)
	if err := http.ListenAndServe(addr, mux); err != nil {
		os.Exit(4)
	}
}

// ============================================================================
// 9. Probe 能力诚实性与离线 CapabilityMatrix 查表
// ============================================================================

func TestProbeHonestyAndCapabilityMatrix(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 1. 未安装二进制且无能力矩阵时：绝不虚报 VERIFIED 或回退通用轨迹引用；Steer/Bridge 诚实标 UNSUPPORTED
	drv := New(WithBinary("nonexistent-opencode-bin-for-test"))
	ev, err := drv.Probe(ctx, spi.ProbeSpec{
		Mode:            "serve",
		Bridge:          "none",
		SecurityProfile: "open",
	})
	if err != nil {
		t.Fatalf("Probe 失败: %v", err)
	}
	got := make(map[string]nervv1.CapabilityStatus, len(ev.GetEntries()))
	for _, e := range ev.GetEntries() {
		got[e.GetCapability()] = e.GetStatus()
		if e.GetEvidenceTraceRef() != "" {
			t.Fatalf("未命中能力矩阵时严禁回退通用轨迹引用: %+v", e)
		}
	}
	if got["Steer"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED {
		t.Fatalf("Steer 必须诚实标为 UNSUPPORTED，实际: %v", got["Steer"])
	}
	if got["Spawn"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNVERIFIED {
		t.Fatalf("未安装二进制的 Spawn 必须诚实标为 UNVERIFIED，实际: %v", got["Spawn"])
	}

	// 2. 注入严格绑定 (os, binary, version, mode, bridge, security_profile) 的 CapabilityMatrix 精确命中
	matrix := &shared.CapabilityMatrix{
		Rows: []shared.MatrixRow{
			{
				Binary:          "nonexistent-opencode-bin-for-test",
				Version:         "not-installed",
				OS:              runtime.GOOS + "/" + runtime.GOARCH,
				Mode:            "serve",
				Bridge:          "none",
				SecurityProfile: "open",
				TraceFile:       calibratedTraceRef,
				Capabilities: map[string]shared.MatrixCapEvidence{
					"Steer":       {Status: "UNSUPPORTED", Note: "matrix verified"},
					"Adopt":       {Status: "PASS", Note: "Shared"},
					"ListPending": {Status: "VERIFIED"},
				},
			},
		},
	}
	drvMatrix := New(WithCapabilityMatrix(matrix), WithBinary("nonexistent-opencode-bin-for-test"))
	evM, err := drvMatrix.Probe(ctx, spi.ProbeSpec{
		Binary:          "nonexistent-opencode-bin-for-test",
		Mode:            "serve",
		Bridge:          "none",
		SecurityProfile: "open",
	})
	if err != nil {
		t.Fatalf("Matrix Probe 失败: %v", err)
	}
	if len(evM.GetEntries()) != 3 {
		t.Fatalf("应命中 CapabilityMatrix 3 项能力，实际 %d 项", len(evM.GetEntries()))
	}
	gotM := make(map[string]nervv1.CapabilityStatus, len(evM.GetEntries()))
	for _, e := range evM.GetEntries() {
		gotM[e.GetCapability()] = e.GetStatus()
	}
	if gotM["Steer"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_UNSUPPORTED ||
		gotM["Adopt"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED ||
		gotM["ListPending"] != nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED {
		t.Fatalf("能力矩阵命中结论不符: %+v", gotM)
	}
}

func TestProbeSanitizesSocksProxyAndIgnoresStderrNoise(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 1. 单元测试环境清洗逻辑：剔除 socks* 代理，保留 http:// 代理，隔离 XDG/OPENCODE_CONFIG_DIR
	tempDir := t.TempDir()
	sanitized := buildSanitizedOpenCodeProbeEnv([]string{
		"PATH=/usr/bin",
		"ALL_PROXY=socks5://127.0.0.1:17846",
		"all_proxy=socks5h://127.0.0.1:17846",
		"HTTP_PROXY=socks5://127.0.0.1:17846",
		"HTTPS_PROXY=http://127.0.0.1:8080",
		"XDG_CONFIG_HOME=/home/user/.config",
	}, tempDir)
	envMap := make(map[string]string, len(sanitized))
	for _, kv := range sanitized {
		k, v, ok := strings.Cut(kv, "=")
		if ok {
			envMap[k] = v
		}
	}
	if _, bad := envMap["ALL_PROXY"]; bad {
		t.Fatalf("ALL_PROXY(socks5) 必须被清洗: %v", envMap)
	}
	if _, bad := envMap["all_proxy"]; bad {
		t.Fatalf("all_proxy(socks5h) 必须被清洗: %v", envMap)
	}
	if _, bad := envMap["HTTP_PROXY"]; bad {
		t.Fatalf("HTTP_PROXY(socks5) 必须被清洗: %v", envMap)
	}
	if envMap["HTTPS_PROXY"] != "http://127.0.0.1:8080" {
		t.Fatalf("常规 http:// HTTPS_PROXY 应保留，实际: %q", envMap["HTTPS_PROXY"])
	}
	if !strings.HasPrefix(envMap["XDG_CONFIG_HOME"], tempDir) || !strings.HasPrefix(envMap["OPENCODE_CONFIG_DIR"], tempDir) {
		t.Fatalf("XDG_CONFIG_HOME 与 OPENCODE_CONFIG_DIR 应隔离到 %s: %v", tempDir, envMap)
	}

	// 2. 端到端 Probe 验证：即使宿主注入 socks5:// 代理且 mock 二进制向 stderr 吐告警，Probe 仍精确提取纯 stdout 版本号
	t.Setenv("ALL_PROXY", "socks5://127.0.0.1:17846")
	t.Setenv("HTTP_PROXY", "socks5://127.0.0.1:17846")
	t.Setenv("HTTPS_PROXY", "socks5h://127.0.0.1:17846")

	mockBin := filepath.Join(t.TempDir(), "mock-opencode")
	script := `#!/bin/sh
if [ -n "$ALL_PROXY" ] || [ -n "$HTTP_PROXY" ] || [ -n "$HTTPS_PROXY" ]; then
  echo "UnsupportedProxyProtocol: socks5 not supported by Bun" >&2
  exit 1
fi
echo "warn: stderr plugin noise should not pollute version" >&2
echo "1.1.51"
`
	if err := os.WriteFile(mockBin, []byte(script), 0o700); err != nil {
		t.Fatalf("写入 mock-opencode 脚本失败: %v", err)
	}

	drv := New(WithBinary(mockBin))
	ev, err := drv.Probe(ctx, spi.ProbeSpec{Mode: "serve"})
	if err != nil {
		t.Fatalf("Probe 失败: %v", err)
	}
	if ev.GetVersion() != "1.1.51" {
		t.Fatalf("Probe 版本号应精确为 1.1.51（不得被 stderr 告警或代理错误污染），实际: %q", ev.GetVersion())
	}
	foundSpawn := false
	for _, e := range ev.GetEntries() {
		if e.GetCapability() == "Spawn" {
			foundSpawn = true
			if e.GetStatus() != nervv1.CapabilityStatus_CAPABILITY_STATUS_VERIFIED {
				t.Fatalf("清洗代理后 Spawn 应为 VERIFIED，实际: %v", e.GetStatus())
			}
		}
	}
	if !foundSpawn {
		t.Fatal("Probe 结果缺少 Spawn 能力条目")
	}
}

func TestAscendingMessageIDFormatAndOrdering(t *testing.T) {
	// 1. 与实机 opencode Identifier.ascending("message") 逐位核验：1798237082118 + seq=1 -> 2af485206001
	sample := formatAscendingMessageID(1798237082118, 1)
	if !strings.HasPrefix(sample, "msg_2af485206001") {
		t.Fatalf("48 位时间十六进制编码不符，want prefix msg_2af485206001，got %q", sample)
	}
	if len(sample) != 4+12+14 {
		t.Fatalf("消息 ID 长度应为 30，实际 %d (%q)", len(sample), sample)
	}
	for _, r := range sample[16:] {
		if !strings.ContainsRune(base62Alphabet, r) {
			t.Fatalf("随机后缀含非 base62 字符 %q: %q", r, sample)
		}
	}

	// 2. 字典序核验：本驱动用户消息（seq=0）必须严格小于同毫秒及后续毫秒的 opencode 助手消息（seq>=1），且下一回合严格更大
	userT1 := formatAscendingMessageID(1798237082118, 0)
	asstSameMs := formatAscendingMessageID(1798237082118, 1)
	asstNextMs := formatAscendingMessageID(1798237082119, 1)
	userT2 := formatAscendingMessageID(1798237082120, 0)
	if !(userT1 < asstSameMs && asstSameMs < asstNextMs && asstNextMs < userT2) {
		t.Fatalf("字典序未满足 userT1 < asstSameMs < asstNextMs < userT2: %q, %q, %q, %q",
			userT1, asstSameMs, asstNextMs, userT2)
	}

	// 3. 同一会话高频连发单调递增（含时钟回拨保护）
	sess := &ocSession{}
	prev := ""
	baseTS := int64(1798237082500)
	for i := 0; i < 20; i++ {
		ts := baseTS
		if i == 10 {
			ts = baseTS - 5 // 模拟轻微时钟回拨
		}
		if i >= 15 {
			ts = baseTS + int64(i-14)
		}
		sess.turnMu.Lock()
		id := sess.nextAscendingMessageIDLocked(ts)
		sess.turnMu.Unlock()
		if prev != "" && !(prev < id) {
			t.Fatalf("第 %d 条消息 ID 未严格单调递增: prev=%q cur=%q", i, prev, id)
		}
		prev = id
	}
}

// TestOpenCode_LosslessFactStreamNeverDropsProcExitedUnderBackpressure 回归验证第 6 轮 R4-P1-01：
// OpenCode 生产驱动订阅流在消费端受阻、积压超 320 条事实（远超旧 256 缓冲）并伴随进程退出时，
// 必须 100% 无损送达全部回合事实及终态 FactProcExited。
func TestOpenCode_LosslessFactStreamNeverDropsProcExitedUnderBackpressure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	fake := newMockOpenCodeServer(t, "")
	drv := New(WithEndpoint(fake.URL()), WithOwnerNode("owner-oc", "node-oc"))

	h, res, err := drv.Spawn(ctx, testOpKey("oc-bp-spawn"), spi.SpawnSpec{
		InstanceID: "oc-bp-inst-1",
		RunEpoch:   1,
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}
	defer func() {
		_, _ = drv.Close(ctx, h, testOpKey("oc-bp-close"), spi.CloseDetach)
	}()

	// 订阅但暂不读取，模拟生产事实泵短暂阻塞
	slowStream, err := drv.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatalf("StreamEvents 失败: %v", err)
	}
	defer slowStream.Close()

	sess, err := drv.getSession(h)
	if err != nil {
		t.Fatalf("getSession 失败: %v", err)
	}

	const totalTurns = 160
	for i := 1; i <= totalTurns; i++ {
		tid := spi.TurnID(fmt.Sprintf("oc-turn-%d", i))
		sess.emitFact(spi.DriverFact{
			Kind:       spi.FactTurnOpened,
			InstanceID: h.InstanceID,
			RunEpoch:   h.RunEpoch,
			ConnEpoch:  h.ConnEpoch,
			TurnID:     tid,
			ObservedAt: time.Now(),
		})
		sess.emitFact(spi.DriverFact{
			Kind:        spi.FactTurnClosed,
			InstanceID:  h.InstanceID,
			RunEpoch:    h.RunEpoch,
			ConnEpoch:   h.ConnEpoch,
			TurnID:      tid,
			CloseReason: nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED,
			ObservedAt:  time.Now(),
		})
	}
	// 第 321 条为终态进程退出事实
	sess.emitFact(spi.DriverFact{
		Kind:       spi.FactProcExited,
		InstanceID: h.InstanceID,
		RunEpoch:   h.RunEpoch,
		ConnEpoch:  h.ConnEpoch,
		ExitCode:   137,
		SignalName: "SIGKILL",
		ObservedAt: time.Now(),
	})

	var prevOffset spi.EventOffset
	closedCount := 0
	for {
		select {
		case f, ok := <-slowStream.Events():
			if !ok {
				t.Fatalf("slowStream 在收到 FactProcExited 前意外关闭（已收 %d 个 TurnClosed）", closedCount)
			}
			if f.Offset <= prevOffset {
				t.Fatalf("OpenCode 事实偏移未严格单调: prev=%d cur=%d", prevOffset, f.Offset)
			}
			prevOffset = f.Offset
			if f.Kind == spi.FactTurnClosed {
				closedCount++
			}
			if f.Kind == spi.FactProcExited {
				if closedCount != totalTurns {
					t.Fatalf("OpenCode 受阻订阅流存在事实丢失: want %d TurnClosed, got %d", totalTurns, closedCount)
				}
				return
			}
		case <-ctx.Done():
			t.Fatalf("排空 OpenCode slowStream 超时（已收 %d 个 TurnClosed，未收到 FactProcExited）", closedCount)
		}
	}
}
