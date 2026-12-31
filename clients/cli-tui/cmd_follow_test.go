package clitui

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"
)

// syncBuffer 是并发安全的内存缓冲，支持在写入特定子串时触发信号，避免测试中依赖 time.Sleep。
type syncBuffer struct {
	mu       sync.Mutex
	buf      bytes.Buffer
	watchers []struct {
		needle string
		ch     chan struct{}
		fired  bool
	}
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n, err := b.buf.Write(p)
	cur := b.buf.String()
	for i := range b.watchers {
		if !b.watchers[i].fired && strings.Contains(cur, b.watchers[i].needle) {
			b.watchers[i].fired = true
			close(b.watchers[i].ch)
		}
	}
	return n, err
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *syncBuffer) waitFor(t *testing.T, needle string, timeout time.Duration) {
	t.Helper()
	b.mu.Lock()
	if strings.Contains(b.buf.String(), needle) {
		b.mu.Unlock()
		return
	}
	ch := make(chan struct{})
	b.watchers = append(b.watchers, struct {
		needle string
		ch     chan struct{}
		fired  bool
	}{needle: needle, ch: ch})
	b.mu.Unlock()

	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatalf("等待输出出现 %q 超时\n当前输出:\n%s", needle, b.String())
	}
}

// parseOSC7501Frames 从输出流中按顺序提取全部 OSC 7501 帧并解析为键值表（title/msg 校验标准 Base64 并解码还原）。
func parseOSC7501Frames(t *testing.T, raw string) []map[string]string {
	t.Helper()
	const prefix = "\x1b]7501;"
	const suffix = "\x1b\\"

	var frames []map[string]string
	rest := raw
	for {
		start := strings.Index(rest, prefix)
		if start < 0 {
			break
		}
		rest = rest[start+len(prefix):]
		end := strings.Index(rest, suffix)
		if end < 0 {
			t.Fatalf("检测到未闭合的 OSC 7501 帧: %q", rest)
		}
		payload := rest[:end]
		rest = rest[end+len(suffix):]

		if strings.Contains(payload, ";") {
			t.Fatalf("OSC 7501 载荷严禁使用分号作为字段分隔符: %q", payload)
		}

		kv := make(map[string]string)
		for _, part := range strings.Split(payload, ":") {
			k, v, ok := strings.Cut(part, "=")
			if !ok {
				t.Fatalf("OSC 7501 字段格式非法: %q（完整载荷: %q）", part, payload)
			}
			if k == "title" || k == "msg" {
				if strings.ContainsAny(v, "-_") {
					t.Fatalf("OSC 7501 %s 禁止使用 URL Base64 字符: %q", k, v)
				}
				decoded, err := base64.StdEncoding.DecodeString(v)
				if err != nil {
					t.Fatalf("OSC 7501 %s 不是合法标准 Base64 (%q): %v", k, v, err)
				}
				if !utf8.Valid(decoded) {
					t.Fatalf("OSC 7501 %s 解码结果不是合法 UTF-8", k)
				}
				for _, r := range string(decoded) {
					if r < 0x20 || r == 0x7f || unicode.IsControl(r) {
						t.Fatalf("OSC 7501 %s 解码结果包含非法控制字符 %U: %q", k, r, string(decoded))
					}
				}
				kv[k] = string(decoded)
			} else {
				kv[k] = v
			}
		}
		frames = append(frames, kv)
	}
	return frames
}

func TestFormatOSC7501_VerifiedHerdrContract(t *testing.T) {
	prog := 80
	frame := formatOSC7501(osc7501Status{
		State:    "blocked",
		Kind:     "question",
		Progress: &prog,
		App:      "nerv",
		Title:    "reviewer · claude",
		Msg:      "需要人工确认: #42; 继续?\n\t\x1b[31m下一行\x07",
	})
	wantTitleB64 := base64.StdEncoding.EncodeToString([]byte("reviewer · claude"))
	wantMsgB64 := base64.StdEncoding.EncodeToString([]byte("需要人工确认: #42; 继续? [31m下一行"))
	want := fmt.Sprintf("\x1b]7501;state=blocked:kind=question:progress=80:app=nerv:title=%s:msg=%s\x1b\\", wantTitleB64, wantMsgB64)
	if frame != want {
		t.Fatalf("OSC 7501 精确编码不匹配:\ngot:  %q\nwant: %q", frame, want)
	}

	frames := parseOSC7501Frames(t, frame)
	if len(frames) != 1 {
		t.Fatalf("预期解析出 1 帧 OSC，实际 %d", len(frames))
	}
	if frames[0]["state"] != "blocked" || frames[0]["kind"] != "question" || frames[0]["progress"] != "80" || frames[0]["app"] != "nerv" {
		t.Fatalf("明文字段解析异常: %+v", frames[0])
	}
	if frames[0]["title"] != "reviewer · claude" {
		t.Fatalf("title Base64 解码不匹配: %q", frames[0]["title"])
	}
	if frames[0]["msg"] != "需要人工确认: #42; 继续? [31m下一行" {
		t.Fatalf("msg Base64 解码不匹配: %q", frames[0]["msg"])
	}

	// 验证 clear 复位帧严格为 state=clear
	if got := formatOSC7501(osc7501Status{State: "clear", App: "nerv", Title: "ignored"}); got != "\x1b]7501;state=clear\x1b\\" {
		t.Fatalf("clear 复位帧格式异常: %q", got)
	}

	// 验证非 blocked 态不输出 kind，空 title/msg 省略，app 剥离非法空格与冒号
	nonBlocked := formatOSC7501(osc7501Status{
		State: "done",
		Kind:  "question",
		App:   "nerv swarm:1",
	})
	if nonBlocked != "\x1b]7501;state=done:app=nervswarm1\x1b\\" {
		t.Fatalf("非 blocked 帧格式异常: %q", nonBlocked)
	}

	// 验证长中文 title/msg 在 UTF-8 字符边界安全截断且不超过上限字节
	longTitle := strings.Repeat("架构评审长标题", 30) // > 120 字节
	longMsg := strings.Repeat("实时输出消息内容", 80)  // > 512 字节
	truncFrame := formatOSC7501(osc7501Status{
		State: "working",
		App:   "nerv",
		Title: longTitle,
		Msg:   longMsg,
	})
	parsed := parseOSC7501Frames(t, truncFrame)
	if len(parsed[0]["title"]) > followOSCMaxTitleBytes {
		t.Fatalf("title 超过字节上限 %d: got=%d", followOSCMaxTitleBytes, len(parsed[0]["title"]))
	}
	if len(parsed[0]["msg"]) > followOSCMaxMsgBytes {
		t.Fatalf("msg 超过字节上限 %d: got=%d", followOSCMaxMsgBytes, len(parsed[0]["msg"]))
	}
}

func TestFollow_FullLifecycleAndOSCTransitions(t *testing.T) {
	traceCh := make(chan string, 32)
	eventsCh := make(chan string, 32)
	traceReady := make(chan struct{})
	eventsReady := make(chan struct{})

	var (
		mu         sync.Mutex
		gotTail    string
		gotTraceTk string
		gotEventTk string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/swarms/sw-1":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"swarm":{"id":"sw-1","status":"active"},"agents":[],"escalations":[]}`)
			return
		case "/v1/swarms/sw-1/agents/worker-a/trace":
			mu.Lock()
			gotTail = r.URL.Query().Get("tail")
			gotTraceTk = r.Header.Get("Authorization")
			mu.Unlock()

			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			flusher := w.(http.Flusher)
			flusher.Flush()
			close(traceReady)

			for {
				select {
				case <-r.Context().Done():
					return
				case frame, ok := <-traceCh:
					if !ok {
						return
					}
					_, _ = io.WriteString(w, frame)
					flusher.Flush()
				}
			}
		case "/v1/swarms/sw-1/events":
			mu.Lock()
			gotEventTk = r.Header.Get("Authorization")
			mu.Unlock()

			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			flusher := w.(http.Flusher)
			flusher.Flush()
			close(eventsReady)

			for {
				select {
				case <-r.Context().Done():
					return
				case frame, ok := <-eventsCh:
					if !ok {
						return
					}
					_, _ = io.WriteString(w, frame)
					flusher.Flush()
				}
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	var (
		out    syncBuffer
		errBuf bytes.Buffer
	)
	ttyTrue := true
	doneCh := make(chan int, 1)
	go func() {
		doneCh <- Run(context.Background(), []string{
			"follow",
			"--swarm", "sw-1",
			"--agent", "worker-a",
			"--addr", srv.URL,
			"--token", "secret-tok",
			"--tail", "50",
			"--osc-status=auto",
		}, IOStreams{Out: &out, Err: &errBuf, ForceTTY: &ttyTrue})
	}()

	select {
	case <-traceReady:
	case <-time.After(3 * time.Second):
		t.Fatal("等待 trace SSE 建立连接超时")
	}
	select {
	case <-eventsReady:
	case <-time.After(3 * time.Second):
		t.Fatal("等待 events SSE 建立连接超时")
	}

	// 1. 首帧 agent_state(waiting)：初始空闲应保持 idle 而非 done
	traceCh <- "event: agent_state\ndata: {\"id\":\"ag-1\",\"swarm_id\":\"sw-1\",\"name\":\"worker-a\",\"role\":\"worker\",\"state\":\"waiting\",\"harness\":\"claude\",\"model\":\"claude-sonnet-4-5\",\"work_dir\":\"/repo/wt-a\",\"worktree_branch\":\"nerv/sw-1/worker-a\",\"footprint\":{\"age_turns\":2,\"fill_ratio\":0.42,\"badge\":\"FRESH\"}}\n\n"
	out.waitFor(t, "/repo/wt-a (nerv/sw-1/worker-a)", 3*time.Second)
	// 验证初始 waiting 仅保持 idle，未误报 done
	for _, f := range parseOSC7501Frames(t, out.String()) {
		if f["state"] != "idle" {
			t.Fatalf("初始空闲阶段 OSC 不应跳离 idle，实际: %+v", f)
		}
	}

	// 2. 回合开始 → 工具调用 → 流式输出 → 用量 → 回合结束（OSC: working -> done）
	traceCh <- "id: 1\nevent: trace\ndata: {\"seq\":1,\"swarm_id\":\"sw-1\",\"agent_name\":\"worker-a\",\"turn_id\":\"t1\",\"kind\":\"turn_started\",\"ts\":\"2026-12-31T08:00:00Z\"}\n\n"
	traceCh <- "id: 2\nevent: trace\ndata: {\"seq\":2,\"swarm_id\":\"sw-1\",\"agent_name\":\"worker-a\",\"turn_id\":\"t1\",\"kind\":\"tool_call\",\"tool_name\":\"Read\",\"tool_args\":\"{\\\"path\\\":\\\"cmd_follow.go\\\"}\"}\n\n"
	traceCh <- "id: 3\nevent: trace\ndata: {\"seq\":3,\"swarm_id\":\"sw-1\",\"agent_name\":\"worker-a\",\"turn_id\":\"t1\",\"kind\":\"output_delta\",\"text\":\"正在分析\"}\n\n"
	traceCh <- "id: 4\nevent: trace\ndata: {\"seq\":4,\"swarm_id\":\"sw-1\",\"agent_name\":\"worker-a\",\"turn_id\":\"t1\",\"kind\":\"output_delta\",\"text\":\"代码结构。\\n\"}\n\n"
	traceCh <- "id: 5\nevent: trace\ndata: {\"seq\":5,\"swarm_id\":\"sw-1\",\"agent_name\":\"worker-a\",\"turn_id\":\"t1\",\"kind\":\"usage\",\"usage\":{\"billable_input_tokens\":1200,\"billable_output_tokens\":450,\"cost_usd\":0.012}}\n\n"
	traceCh <- "id: 6\nevent: trace\ndata: {\"seq\":6,\"swarm_id\":\"sw-1\",\"agent_name\":\"worker-a\",\"turn_id\":\"t1\",\"kind\":\"turn_done\",\"ts\":\"2026-12-31T08:00:05Z\"}\n\n"
	out.waitFor(t, "✓ 回合完成", 3*time.Second)

	// 3. 蜂群事件流：发送公告板消息、@worker-a 收消息、无关消息过滤、人工升级阻塞与消解
	eventsCh <- "id: 10\nevent: message\ndata: {\"kind\":\"message\",\"swarm_id\":\"sw-1\",\"seq\":10,\"message\":{\"seq\":10,\"sender_name\":\"worker-a\",\"mentions\":[\"coordinator\"],\"text\":\"@coordinator [done] 已完成解析\"}}\n\n"
	eventsCh <- "id: 11\nevent: message\ndata: {\"kind\":\"message\",\"swarm_id\":\"sw-1\",\"seq\":11,\"message\":{\"seq\":11,\"sender_name\":\"coordinator\",\"mentions\":[\"worker-a\"],\"text\":\"@worker-a 请补单测\"}}\n\n"
	eventsCh <- "id: 12\nevent: message\ndata: {\"kind\":\"message\",\"swarm_id\":\"sw-1\",\"seq\":12,\"message\":{\"seq\":12,\"sender_name\":\"worker-b\",\"mentions\":[\"worker-c\"],\"text\":\"无关消息不应出现\"}}\n\n"
	eventsCh <- "event: escalation\ndata: {\"id\":\"esc-1\",\"swarm_id\":\"sw-1\",\"target_agent\":\"worker-a\",\"question\":\"是否允许重构协议?\",\"reason\":\"破坏性变更\",\"resolved\":false}\n\n"
	out.waitFor(t, "是否允许重构协议?", 3*time.Second)
	eventsCh <- "event: escalation\ndata: {\"id\":\"esc-1\",\"swarm_id\":\"sw-1\",\"target_agent\":\"worker-a\",\"question\":\"是否允许重构协议?\",\"resolved\":true}\n\n"
	out.waitFor(t, "人工升级已消解", 3*time.Second)

	// 4. 第二回合失败（OSC: error）
	traceCh <- "id: 7\nevent: trace\ndata: {\"seq\":7,\"swarm_id\":\"sw-1\",\"agent_name\":\"worker-a\",\"turn_id\":\"t2\",\"kind\":\"turn_started\",\"ts\":\"2026-12-31T08:01:00Z\"}\n\n"
	traceCh <- "id: 8\nevent: trace\ndata: {\"seq\":8,\"swarm_id\":\"sw-1\",\"agent_name\":\"worker-a\",\"turn_id\":\"t2\",\"kind\":\"turn_failed\",\"error\":\"编译失败: undefined foo\",\"ts\":\"2026-12-31T08:01:03Z\"}\n\n"
	out.waitFor(t, "编译失败: undefined foo", 3*time.Second)

	// 5. 成员被 stopped，应打印收尾摘要、发射终态 OSC 7501 并优雅退出
	eventsCh <- "event: agent_state\ndata: {\"kind\":\"agent_state\",\"swarm_id\":\"sw-1\",\"agent\":{\"id\":\"ag-1\",\"name\":\"worker-a\",\"state\":\"stopped\"}}\n\n"

	select {
	case code := <-doneCh:
		if code != 0 {
			t.Fatalf("follow 退出码应为 0，实际 %d stderr=%s", code, errBuf.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("等待 follow 在 stopped 事件后优雅退出超时")
	}

	mu.Lock()
	if gotTail != "50" {
		t.Fatalf("trace 请求 tail 参数异常: got=%q want=50", gotTail)
	}
	if gotTraceTk != "Bearer secret-tok" || gotEventTk != "Bearer secret-tok" {
		t.Fatalf("SSE 鉴权头异常: trace=%q events=%q", gotTraceTk, gotEventTk)
	}
	mu.Unlock()

	rawOut := out.String()
	// 校验透明底 ANSI（应含前景色 SGR，严禁含背景色 \x1b[4x）
	if !strings.Contains(rawOut, "\x1b[1;36m") {
		t.Fatalf("TTY 模式下应输出 ANSI 语义前景色")
	}
	if strings.Contains(rawOut, "\x1b[4") {
		t.Fatalf("严禁输出背景色 ANSI 转义码以保证透明底兼容亮暗主题")
	}

	// 校验活动流核心元素
	wantSubstrings := []string{
		"worker-a",
		"[worker]",
		"claude · claude-sonnet-4-5",
		"/repo/wt-a (nerv/sw-1/worker-a)",
		"▶ 回合开始",
		"[tool]",
		"Read",
		"正在分析代码结构。",
		"✓ 回合完成",
		"Tok 1.2k/450 · $0.012 · FRESH (turns=2 fill=42%)",
		"[board ↑]",
		"#10",
		"[board ↓]",
		"#11",
		"[▲ 人工升级待确认]",
		"是否允许重构协议?",
		"[✓ 人工升级已消解]",
		"✕ 回合失败",
		"编译失败: undefined foo",
		"■ 会话结束",
		"成员已停止 (stopped)",
	}
	for _, sub := range wantSubstrings {
		if !strings.Contains(rawOut, sub) {
			t.Fatalf("活动流输出缺少关键内容 %q\n实际输出:\n%s", sub, rawOut)
		}
	}
	if strings.Contains(rawOut, "无关消息不应出现") {
		t.Fatalf("无关成员的公告板消息未被过滤")
	}

	// 校验完整 OSC 7501 状态跃迁序列
	frames := parseOSC7501Frames(t, rawOut)
	if len(frames) < 5 {
		t.Fatalf("OSC 7501 帧数过少 (%d): %+v", len(frames), frames)
	}
	if frames[0]["state"] != "idle" {
		t.Fatalf("首帧 OSC 必须为 idle（避免被判为普通 shell），实际: %+v", frames[0])
	}

	hasState := func(wantState, wantKind string) bool {
		for _, f := range frames {
			if f["state"] == wantState && (wantKind == "" || f["kind"] == wantKind) {
				return true
			}
		}
		return false
	}
	if !hasState("working", "") {
		t.Fatalf("缺少 working 状态 OSC 帧: %+v", frames)
	}
	if !hasState("done", "") {
		t.Fatalf("缺少 done 状态 OSC 帧: %+v", frames)
	}
	if !hasState("blocked", "question") {
		t.Fatalf("缺少 blocked:kind=question 状态 OSC 帧: %+v", frames)
	}
	if !hasState("error", "") {
		t.Fatalf("缺少 error 状态 OSC 帧: %+v", frames)
	}
	last := frames[len(frames)-1]
	if last["state"] != "error" || !strings.Contains(last["msg"], "stopped") {
		t.Fatalf("终态 OSC 帧异常: %+v", last)
	}
}

func TestFollow_ReconnectWithLastEventID(t *testing.T) {
	var (
		traceConns   atomic.Int32
		mu           sync.Mutex
		gotLastEvIDs []string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/swarms/sw-r/agents/w1/trace":
			n := traceConns.Add(1)
			mu.Lock()
			gotLastEvIDs = append(gotLastEvIDs, r.Header.Get("Last-Event-ID"))
			mu.Unlock()

			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			flusher := w.(http.Flusher)
			if n == 1 {
				// 首次连接发送前 2 条后主动断开模拟断链
				_, _ = io.WriteString(w, "event: agent_state\ndata: {\"id\":\"ag-r\",\"name\":\"w1\",\"role\":\"worker\",\"state\":\"working\",\"harness\":\"codex\"}\n\n")
				_, _ = io.WriteString(w, "id: 1\nevent: trace\ndata: {\"seq\":1,\"kind\":\"turn_started\",\"turn_id\":\"t1\"}\n\n")
				_, _ = io.WriteString(w, "id: 2\nevent: trace\ndata: {\"seq\":2,\"kind\":\"output_delta\",\"text\":\"第一段输出\\n\"}\n\n")
				flusher.Flush()
				return
			}
			// 重连后故意重放一次 seq=2 验证去重，随后发 seq=3 与 exited
			_, _ = io.WriteString(w, "event: agent_state\ndata: {\"id\":\"ag-r\",\"name\":\"w1\",\"role\":\"worker\",\"state\":\"working\",\"harness\":\"codex\"}\n\n")
			_, _ = io.WriteString(w, "id: 2\nevent: trace\ndata: {\"seq\":2,\"kind\":\"output_delta\",\"text\":\"第一段输出\\n\"}\n\n")
			_, _ = io.WriteString(w, "id: 3\nevent: trace\ndata: {\"seq\":3,\"kind\":\"turn_done\",\"turn_id\":\"t1\"}\n\n")
			_, _ = io.WriteString(w, "id: 4\nevent: trace\ndata: {\"seq\":4,\"kind\":\"exited\"}\n\n")
			flusher.Flush()
			<-r.Context().Done()
		case "/v1/swarms/sw-r/events":
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	var out, errBuf bytes.Buffer
	err := runFollowSession(context.Background(), followOptions{
		baseURL:          srv.URL,
		swarmID:          "sw-r",
		agentName:        "w1",
		tail:             100,
		oscMode:          oscStatusOn,
		reconnectInitial: 15 * time.Millisecond,
		reconnectMax:     50 * time.Millisecond,
	}, IOStreams{Out: &out, Err: &errBuf})
	if err != nil {
		t.Fatalf("重连跟流应优雅退出，实际报错: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(gotLastEvIDs) < 2 {
		t.Fatalf("预期至少发生 1 次断线重连，实际连接记录: %v", gotLastEvIDs)
	}
	if gotLastEvIDs[0] != "" || gotLastEvIDs[1] != "2" {
		t.Fatalf("重连 Last-Event-ID 游标异常: got=%v want=[\"\" \"2\"]", gotLastEvIDs)
	}

	raw := out.String()
	if strings.Count(raw, "第一段输出") != 1 {
		t.Fatalf("重连去重失败，第一段输出出现 %d 次:\n%s", strings.Count(raw, "第一段输出"), raw)
	}
	if strings.Count(raw, "━━━ w1") != 1 {
		t.Fatalf("重连后不应重复打印成员头信息，实际:\n%s", raw)
	}
	frames := parseOSC7501Frames(t, raw)
	last := frames[len(frames)-1]
	if last["state"] != "done" {
		t.Fatalf("正常完成回合后退出，终态 OSC 应为 done，实际: %+v", last)
	}
}

func TestFollow_SwarmStoppedAndContextCancel(t *testing.T) {
	t.Run("蜂群停止事件触发收尾退出", func(t *testing.T) {
		eventsReady := make(chan struct{})
		eventsCh := make(chan string, 4)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/v1/swarms/sw-stop/agents/w1/trace":
				w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
				flusher := w.(http.Flusher)
				_, _ = io.WriteString(w, "event: agent_state\ndata: {\"id\":\"ag-1\",\"name\":\"w1\",\"role\":\"worker\",\"state\":\"waiting\",\"harness\":\"claude\"}\n\n")
				_, _ = io.WriteString(w, "id: 1\nevent: trace\ndata: {\"seq\":1,\"kind\":\"turn_started\"}\n\n")
				_, _ = io.WriteString(w, "id: 2\nevent: trace\ndata: {\"seq\":2,\"kind\":\"turn_done\"}\n\n")
				flusher.Flush()
				<-r.Context().Done()
			case "/v1/swarms/sw-stop/events":
				w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
				flusher := w.(http.Flusher)
				flusher.Flush()
				close(eventsReady)
				for {
					select {
					case <-r.Context().Done():
						return
					case frame := <-eventsCh:
						_, _ = io.WriteString(w, frame)
						flusher.Flush()
					}
				}
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		var (
			out    syncBuffer
			errBuf bytes.Buffer
		)
		doneCh := make(chan int, 1)
		go func() {
			doneCh <- Run(context.Background(), []string{
				"follow", "--swarm", "sw-stop", "--agent", "w1", "--addr", srv.URL, "--osc-status=on",
			}, IOStreams{Out: &out, Err: &errBuf})
		}()

		<-eventsReady
		out.waitFor(t, "✓ 回合完成", 3*time.Second)
		eventsCh <- "event: swarm\ndata: {\"kind\":\"swarm\",\"swarm_id\":\"sw-stop\",\"swarm\":{\"id\":\"sw-stop\",\"status\":\"stopped\"}}\n\n"

		select {
		case code := <-doneCh:
			if code != 0 {
				t.Fatalf("蜂群停止退出码异常: %d stderr=%s", code, errBuf.String())
			}
		case <-time.After(3 * time.Second):
			t.Fatal("等待蜂群停止退出超时")
		}
		if !strings.Contains(out.String(), "蜂群已停止") {
			t.Fatalf("输出缺少蜂群停止摘要: %s", out.String())
		}
		frames := parseOSC7501Frames(t, out.String())
		if last := frames[len(frames)-1]; last["state"] != "done" {
			t.Fatalf("终态 OSC 应为 done，实际: %+v", last)
		}
	})

	t.Run("上下文取消模拟信号优雅退出", func(t *testing.T) {
		connected := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.(http.Flusher).Flush()
			if strings.HasSuffix(r.URL.Path, "/trace") {
				select {
				case <-connected:
				default:
					close(connected)
				}
			}
			<-r.Context().Done()
		}))
		defer srv.Close()

		ctx, cancel := context.WithCancel(context.Background())
		var out, errBuf bytes.Buffer
		doneCh := make(chan int, 1)
		go func() {
			doneCh <- Run(ctx, []string{
				"follow", "--swarm", "sw-sig", "--agent", "w1", "--addr", srv.URL,
			}, IOStreams{Out: &out, Err: &errBuf})
		}()

		<-connected
		cancel()

		select {
		case code := <-doneCh:
			if code != 0 {
				t.Fatalf("信号取消应返回退出码 0，实际 %d stderr=%s", code, errBuf.String())
			}
		case <-time.After(3 * time.Second):
			t.Fatal("等待上下文取消优雅退出超时")
		}
	})
}

func TestFollow_OSCModeAutoOnOff(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/trace") {
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			_, _ = io.WriteString(w, "event: agent_state\ndata: {\"id\":\"ag-1\",\"name\":\"w1\",\"state\":\"stopped\"}\n\n")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	ttyFalse := false
	ttyTrue := true

	cases := []struct {
		name      string
		mode      string
		tty       *bool
		wantOSC   bool
		wantColor bool
	}{
		{name: "auto_非TTY禁OSC禁色", mode: "auto", tty: &ttyFalse, wantOSC: false, wantColor: false},
		{name: "auto_TTY启OSC启色", mode: "auto", tty: &ttyTrue, wantOSC: true, wantColor: true},
		{name: "on_非TTY仍发OSC", mode: "on", tty: &ttyFalse, wantOSC: true, wantColor: false},
		{name: "off_TTY禁OSC仍启色", mode: "off", tty: &ttyTrue, wantOSC: false, wantColor: true},
	}

	t.Setenv("NO_COLOR", "")
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var out, errBuf bytes.Buffer
			code := Run(context.Background(), []string{
				"follow", "--swarm", "sw-m", "--agent", "w1", "--addr", srv.URL, "--osc-status=" + tc.mode,
			}, IOStreams{Out: &out, Err: &errBuf, ForceTTY: tc.tty})
			if code != 0 {
				t.Fatalf("退出码异常: %d stderr=%s", code, errBuf.String())
			}
			gotOSC := strings.Contains(out.String(), "\x1b]7501;")
			if gotOSC != tc.wantOSC {
				t.Fatalf("OSC 输出不符合预期: got=%v want=%v out=%q", gotOSC, tc.wantOSC, out.String())
			}
			gotColor := strings.Contains(out.String(), "\x1b[1;36m")
			if gotColor != tc.wantColor {
				t.Fatalf("ANSI 配色不符合预期: got=%v want=%v out=%q", gotColor, tc.wantColor, out.String())
			}
		})
	}
}

func TestFollow_ValidationAndFatalHTTPError(t *testing.T) {
	cases := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{name: "缺少swarm", args: []string{"follow", "--agent", "w1"}, wantErr: "缺少必填参数 --swarm"},
		{name: "缺少agent", args: []string{"follow", "--swarm", "sw-1"}, wantErr: "缺少必填参数 --agent"},
		{name: "负数tail", args: []string{"follow", "--swarm", "sw-1", "--agent", "w1", "--tail", "-1"}, wantErr: "非法 --tail"},
		{name: "非法osc-status", args: []string{"follow", "--swarm", "sw-1", "--agent", "w1", "--osc-status", "bogus"}, wantErr: "不支持的 --osc-status"},
		{name: "多余位置参数", args: []string{"follow", "--swarm", "sw-1", "--agent", "w1", "extra"}, wantErr: "不接受额外位置参数"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var out, errBuf bytes.Buffer
			code := Run(context.Background(), tc.args, IOStreams{Out: &out, Err: &errBuf})
			if code == 0 {
				t.Fatalf("用例 %q 预期返回非零退出码", tc.name)
			}
			if !strings.Contains(errBuf.String(), tc.wantErr) {
				t.Fatalf("用例 %q stderr 不匹配: got=%q wantSub=%q", tc.name, errBuf.String(), tc.wantErr)
			}
		})
	}

	// 验证 trace 端点返回 404 时立即报错退出而非死循环空转
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"code":"not_found","error":"成员不存在"}`)
	}))
	defer srv.Close()

	var out, errBuf bytes.Buffer
	code := Run(context.Background(), []string{
		"follow", "--swarm", "sw-404", "--agent", "ghost", "--addr", srv.URL, "--osc-status=off",
	}, IOStreams{Out: &out, Err: &errBuf})
	if code == 0 {
		t.Fatalf("trace 返回 404 时应返回非零退出码")
	}
	if !strings.Contains(errBuf.String(), "成员不存在") {
		t.Fatalf("404 错误未输出到 stderr: %q", errBuf.String())
	}

	for _, helpArgs := range [][]string{{"follow", "--help"}, {"help", "follow"}} {
		var hOut, hErr bytes.Buffer
		if c := Run(context.Background(), helpArgs, IOStreams{Out: &hOut, Err: &hErr}); c != 0 {
			t.Fatalf("帮助参数 %v 失败: code=%d stderr=%s", helpArgs, c, hErr.String())
		}
		if !strings.Contains(hOut.String(), "nerv-board follow") {
			t.Fatalf("帮助参数 %v 输出异常: %q", helpArgs, hOut.String())
		}
	}
}

func TestFollow_HydrationArbiterCompactedAndKilled(t *testing.T) {
	traceCh := make(chan string, 16)
	eventsCh := make(chan string, 16)
	traceReady := make(chan struct{})
	eventsReady := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/swarms/sw-h":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"swarm":{"id":"sw-h","status":"active"},"agents":[],"escalations":[{"id":"esc-init","swarm_id":"sw-h","target_agent":"w2","question":"启动前遗留升级问题?","resolved":false}]}`)
		case "/v1/swarms/sw-h/agents/w2/trace":
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			flusher := w.(http.Flusher)
			flusher.Flush()
			close(traceReady)
			for {
				select {
				case <-r.Context().Done():
					return
				case frame := <-traceCh:
					_, _ = io.WriteString(w, frame)
					flusher.Flush()
				}
			}
		case "/v1/swarms/sw-h/events":
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			flusher := w.(http.Flusher)
			flusher.Flush()
			close(eventsReady)
			for {
				select {
				case <-r.Context().Done():
					return
				case frame := <-eventsCh:
					_, _ = io.WriteString(w, frame)
					flusher.Flush()
				}
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	var (
		out    syncBuffer
		errBuf bytes.Buffer
	)
	doneCh := make(chan int, 1)
	go func() {
		doneCh <- Run(context.Background(), []string{
			"follow", "--swarm", "sw-h", "--agent", "w2", "--addr", srv.URL, "--osc-status=on",
		}, IOStreams{Out: &out, Err: &errBuf})
	}()

	<-traceReady
	<-eventsReady
	out.waitFor(t, "启动前遗留升级问题?", 3*time.Second)

	// 消解初始升级，再由 arbiter escalate_human 再次触发 blocked，随后 compacted/board_post 与 killed 退出
	eventsCh <- "event: escalation\ndata: {\"id\":\"esc-init\",\"swarm_id\":\"sw-h\",\"target_agent\":\"w2\",\"resolved\":true}\n\n"
	out.waitFor(t, "人工升级已消解", 3*time.Second)

	eventsCh <- "event: arbiter\ndata: {\"kind\":\"arbiter\",\"swarm_id\":\"sw-h\",\"arbiter\":{\"record_id\":\"rec-1\",\"target_agent\":\"w2\",\"decision\":\"escalate_human\",\"reason\":\"连续失败 3 次需人工拍板\"}}\n\n"
	out.waitFor(t, "连续失败 3 次需人工拍板", 3*time.Second)

	traceCh <- "id: 1\nevent: trace\ndata: {\"seq\":1,\"kind\":\"compacted\",\"text\":\"已压缩上下文\",\"usage\":{\"compact_count\":1}}\n\n"
	traceCh <- "id: 2\nevent: trace\ndata: {\"seq\":2,\"kind\":\"board_post\",\"text\":\"已提交阶段结论\"}\n\n"
	out.waitFor(t, "已提交阶段结论", 3*time.Second)

	eventsCh <- "event: agent_state\ndata: {\"kind\":\"agent_state\",\"swarm_id\":\"sw-h\",\"agent\":{\"id\":\"ag-2\",\"name\":\"w2\",\"state\":\"killed\"}}\n\n"

	select {
	case code := <-doneCh:
		if code != 0 {
			t.Fatalf("killed 退出码应为 0，实际 %d stderr=%s", code, errBuf.String())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("等待 killed 优雅退出超时")
	}

	raw := out.String()
	for _, want := range []string{"[compact]", "累计 1 次", "[board ↑]", "[arbiter]", "成员已被终止 (killed)"} {
		if !strings.Contains(raw, want) {
			t.Fatalf("输出缺少 %q:\n%s", want, raw)
		}
	}
	frames := parseOSC7501Frames(t, raw)
	blockedMsgs := 0
	for _, f := range frames {
		if f["state"] == "blocked" && f["kind"] == "question" {
			blockedMsgs++
		}
	}
	if blockedMsgs < 2 {
		t.Fatalf("预期至少触发 2 次 blocked:kind=question（预热升级 + arbiter 升级），实际 %d: %+v", blockedMsgs, frames)
	}
}

// TestFollow_ArbiterPlaceholderResolvedByDifferentEscID 验证带非空 record_id 的 arbiter(escalate_human)
// 在收到不同 id 的 escalation(resolved=true) 后能够正确解除 blocked 状态，不会永久锁死 OSC 7501。
func TestFollow_ArbiterPlaceholderResolvedByDifferentEscID(t *testing.T) {
	traceCh := make(chan string, 16)
	eventsCh := make(chan string, 16)
	traceReady := make(chan struct{})
	eventsReady := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/swarms/sw-arb/agents/w3/trace":
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			flusher := w.(http.Flusher)
			flusher.Flush()
			close(traceReady)
			for {
				select {
				case <-r.Context().Done():
					return
				case frame := <-traceCh:
					_, _ = io.WriteString(w, frame)
					flusher.Flush()
				}
			}
		case "/v1/swarms/sw-arb/events":
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			flusher := w.(http.Flusher)
			flusher.Flush()
			close(eventsReady)
			for {
				select {
				case <-r.Context().Done():
					return
				case frame := <-eventsCh:
					_, _ = io.WriteString(w, frame)
					flusher.Flush()
				}
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	var (
		out    syncBuffer
		errBuf bytes.Buffer
	)
	doneCh := make(chan int, 1)
	go func() {
		doneCh <- Run(context.Background(), []string{
			"follow", "--swarm", "sw-arb", "--agent", "w3", "--addr", srv.URL, "--osc-status=on",
		}, IOStreams{Out: &out, Err: &errBuf})
	}()

	<-traceReady
	<-eventsReady

	// 先完成一轮回合进入 done
	traceCh <- "event: agent_state\ndata: {\"id\":\"ag-3\",\"name\":\"w3\",\"state\":\"working\",\"harness\":\"claude\"}\n\n"
	traceCh <- "id: 1\nevent: trace\ndata: {\"seq\":1,\"kind\":\"turn_started\",\"turn_id\":\"t1\"}\n\n"
	traceCh <- "id: 2\nevent: trace\ndata: {\"seq\":2,\"kind\":\"turn_done\",\"turn_id\":\"t1\"}\n\n"
	out.waitFor(t, "✓ 回合完成", 3*time.Second)

	// arbiter 带非空 record_id="ar-999" 触发 escalate_human → 进入 blocked
	eventsCh <- "event: arbiter\ndata: {\"kind\":\"arbiter\",\"swarm_id\":\"sw-arb\",\"arbiter\":{\"record_id\":\"ar-999\",\"target_agent\":\"w3\",\"decision\":\"escalate_human\",\"reason\":\"需要确认发布方案\"}}\n\n"
	out.waitFor(t, "需要确认发布方案", 3*time.Second)

	// 收到不同 ID（esc-888）的 escalation(resolved=true) → 必须清掉占位条目并恢复为 done，随后新回合切到 working
	eventsCh <- "event: escalation\ndata: {\"id\":\"esc-888\",\"swarm_id\":\"sw-arb\",\"target_agent\":\"w3\",\"resolved\":true}\n\n"
	out.waitFor(t, "人工升级已消解", 3*time.Second)

	traceCh <- "id: 3\nevent: trace\ndata: {\"seq\":3,\"kind\":\"turn_started\",\"turn_id\":\"t2\"}\n\n"
	out.waitFor(t, "#t2", 3*time.Second)
	traceCh <- "id: 4\nevent: trace\ndata: {\"seq\":4,\"kind\":\"turn_done\",\"turn_id\":\"t2\"}\n\n"
	out.waitFor(t, "✓ 回合完成 #t2", 3*time.Second)

	eventsCh <- "event: agent_state\ndata: {\"kind\":\"agent_state\",\"swarm_id\":\"sw-arb\",\"agent\":{\"id\":\"ag-3\",\"name\":\"w3\",\"state\":\"stopped\"}}\n\n"

	select {
	case code := <-doneCh:
		if code != 0 {
			t.Fatalf("退出码异常: %d stderr=%s", code, errBuf.String())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("等待退出超时")
	}

	frames := parseOSC7501Frames(t, out.String())
	// 验证状态序列在 blocked 之后确实恢复了非 blocked（done → working → done）
	blockedIdx := -1
	for i, f := range frames {
		if f["state"] == "blocked" && f["kind"] == "question" {
			blockedIdx = i
			break
		}
	}
	if blockedIdx < 0 {
		t.Fatalf("未观察到 blocked:kind=question 状态帧: %+v", frames)
	}
	recoveredDone := false
	recoveredWorking := false
	for _, f := range frames[blockedIdx+1:] {
		if f["state"] == "blocked" {
			t.Fatalf("升级消解后不应再保持或回到 blocked，实际帧序列: %+v", frames)
		}
		if f["state"] == "done" {
			recoveredDone = true
		}
		if f["state"] == "working" {
			recoveredWorking = true
		}
	}
	if !recoveredDone || !recoveredWorking {
		t.Fatalf("升级消解后未正确恢复为 done/working，blocked 后帧序列: %+v", frames[blockedIdx+1:])
	}
}

// TestFollow_DualStreamBoardPostDedup 验证 /trace (board_post) 与 /events (message) 双流并发推送同一发帖时仅打印一次 [board ↑]，
// 且不破坏纯 /trace 历史连续同文发帖与纯 /events 展示。
func TestFollow_DualStreamBoardPostDedup(t *testing.T) {
	traceCh := make(chan string, 16)
	eventsCh := make(chan string, 16)
	traceReady := make(chan struct{})
	eventsReady := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/swarms/sw-dup/agents/w4/trace":
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			flusher := w.(http.Flusher)
			flusher.Flush()
			close(traceReady)
			for {
				select {
				case <-r.Context().Done():
					return
				case frame := <-traceCh:
					_, _ = io.WriteString(w, frame)
					flusher.Flush()
				}
			}
		case "/v1/swarms/sw-dup/events":
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			flusher := w.(http.Flusher)
			flusher.Flush()
			close(eventsReady)
			for {
				select {
				case <-r.Context().Done():
					return
				case frame := <-eventsCh:
					_, _ = io.WriteString(w, frame)
					flusher.Flush()
				}
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	var (
		out    syncBuffer
		errBuf bytes.Buffer
	)
	doneCh := make(chan int, 1)
	go func() {
		doneCh <- Run(context.Background(), []string{
			"follow", "--swarm", "sw-dup", "--agent", "w4", "--addr", srv.URL, "--osc-status=off",
		}, IOStreams{Out: &out, Err: &errBuf})
	}()

	<-traceReady
	<-eventsReady

	traceCh <- "event: agent_state\ndata: {\"id\":\"ag-4\",\"name\":\"w4\",\"state\":\"working\",\"harness\":\"claude\"}\n\n"
	out.waitFor(t, "━━━ w4", 3*time.Second)

	// 场景 1：/trace board_post 先到，/events message 后到 → 仅打印 1 次
	traceCh <- "id: 1\nevent: trace\ndata: {\"seq\":1,\"kind\":\"board_post\",\"text\":\"第一条双流发帖\"}\n\n"
	out.waitFor(t, "第一条双流发帖", 3*time.Second)
	eventsCh <- "id: 20\nevent: message\ndata: {\"kind\":\"message\",\"swarm_id\":\"sw-dup\",\"seq\":20,\"message\":{\"seq\":20,\"sender_name\":\"w4\",\"mentions\":[\"coordinator\"],\"text\":\"第一条双流发帖\"}}\n\n"

	// 场景 2：/events message 先到，/trace board_post 后到 → 仅打印 1 次（含 #21）
	eventsCh <- "id: 21\nevent: message\ndata: {\"kind\":\"message\",\"swarm_id\":\"sw-dup\",\"seq\":21,\"message\":{\"seq\":21,\"sender_name\":\"w4\",\"mentions\":[\"coordinator\"],\"summary\":\"第二条溢出摘要\",\"text\":\"超长原文\",\"spilled_uri\":\"artifact://abc\"}}\n\n"
	out.waitFor(t, "第二条溢出摘要", 3*time.Second)
	traceCh <- "id: 2\nevent: trace\ndata: {\"seq\":2,\"kind\":\"board_post\",\"text\":\"第二条溢出摘要\"}\n\n"

	// 场景 3：纯 /trace 连续两条同文历史发帖（无 /events 配对）→ 必须保留打印 2 次，不得误吞
	traceCh <- "id: 3\nevent: trace\ndata: {\"seq\":3,\"kind\":\"board_post\",\"text\":\"同源重复检查点\"}\n\n"
	traceCh <- "id: 4\nevent: trace\ndata: {\"seq\":4,\"kind\":\"board_post\",\"text\":\"同源重复检查点\"}\n\n"
	traceCh <- "id: 5\nevent: trace\ndata: {\"seq\":5,\"kind\":\"turn_done\",\"turn_id\":\"t1\"}\n\n"
	out.waitFor(t, "✓ 回合完成", 3*time.Second)

	eventsCh <- "event: agent_state\ndata: {\"kind\":\"agent_state\",\"swarm_id\":\"sw-dup\",\"agent\":{\"id\":\"ag-4\",\"name\":\"w4\",\"state\":\"stopped\"}}\n\n"

	select {
	case code := <-doneCh:
		if code != 0 {
			t.Fatalf("退出码异常: %d stderr=%s", code, errBuf.String())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("等待退出超时")
	}

	raw := out.String()
	if got := strings.Count(raw, "第一条双流发帖"); got != 1 {
		t.Fatalf("场景 1 双流发帖应去重为 1 次，实际出现 %d 次:\n%s", got, raw)
	}
	if got := strings.Count(raw, "第二条溢出摘要"); got != 1 {
		t.Fatalf("场景 2 双流发帖应去重为 1 次，实际出现 %d 次:\n%s", got, raw)
	}
	if got := strings.Count(raw, "同源重复检查点"); got != 2 {
		t.Fatalf("场景 3 纯 /trace 同源连续发帖不应误吞，预期 2 次实际 %d 次:\n%s", got, raw)
	}
}
