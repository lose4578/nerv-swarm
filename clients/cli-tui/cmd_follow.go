package clitui

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"
	"unicode/utf8"
)

// 本文件实现 `nerv-board follow` 通用单 Agent 实时活动流跟看子命令：
// 并发消费实时 Trace SSE 与蜂群事件 SSE，向终端输出透明底 ANSI 语义流并按需发射标准 OSC 7501 终端状态序列。
// 严禁导入 vnext/**、internal/**、pkg/**，保持 100% 纯标准库无头客户端边界。

const (
	followDefaultTail         = 100
	followReconnectInitial    = 200 * time.Millisecond
	followReconnectMax        = 5 * time.Second
	followFrameChannelSize    = 128
	followMaxToolArgsRunes    = 240
	followMaxBoardBodyRunes   = 320
	followOSCMaxTitleBytes    = 120
	followOSCMaxMsgBytes      = 512
	followSelfPostDedupWindow = 5 * time.Second
	followSelfPostDedupLimit  = 32
)

// oscStatusMode 描述 OSC 7501 状态序列的输出策略。
type oscStatusMode string

const (
	oscStatusAuto oscStatusMode = "auto"
	oscStatusOn   oscStatusMode = "on"
	oscStatusOff  oscStatusMode = "off"
)

// osc7501Status 描述标准 OSC 7501 终端状态载荷字段。
type osc7501Status struct {
	State    string // idle | working | done | blocked | error | clear
	Kind     string // 仅 blocked 态生效: permission | question | auth
	Progress *int   // 仅 working | blocked 态生效: 0..100
	App      string // 纯 ASCII 标识符（字母数字与 -_.）
	Title    string // 经清洗后按 UTF-8 字节上限截断并采用标准 Base64 编码
	Msg      string // 经清洗后按 UTF-8 字节上限截断并采用标准 Base64 编码
}

// formatOSC7501 按 herdr-core v0.1.22 / libghostty 实测契约序列化 OSC 7501 转义序列：
// ESC ] 7501 ; state=<state>[:kind=<kind>][:progress=<0..100>][:app=<app>][:title=<StdB64>][:msg=<StdB64>] ESC \
// 注意：title 与 msg 必须使用标准 Base64（base64.StdEncoding），且编码前严禁包含任何控制字符。
func formatOSC7501(st osc7501Status) string {
	state := normalizeOSC7501State(st.State)
	if state == "clear" {
		return "\x1b]7501;state=clear\x1b\\"
	}
	var b strings.Builder
	b.Grow(160)
	b.WriteString("\x1b]7501;state=")
	b.WriteString(state)
	if state == "blocked" {
		if kind := normalizeOSC7501Kind(st.Kind); kind != "" {
			b.WriteString(":kind=")
			b.WriteString(kind)
		}
	}
	if (state == "working" || state == "blocked") && st.Progress != nil && *st.Progress >= 0 && *st.Progress <= 100 {
		fmt.Fprintf(&b, ":progress=%d", *st.Progress)
	}
	if app := sanitizeOSC7501App(st.App); app != "" {
		b.WriteString(":app=")
		b.WriteString(app)
	}
	if title := encodeOSC7501Text(st.Title, followOSCMaxTitleBytes); title != "" {
		b.WriteString(":title=")
		b.WriteString(title)
	}
	if msg := encodeOSC7501Text(st.Msg, followOSCMaxMsgBytes); msg != "" {
		b.WriteString(":msg=")
		b.WriteString(msg)
	}
	b.WriteString("\x1b\\")
	return b.String()
}

func normalizeOSC7501State(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "idle", "working", "done", "blocked", "error", "clear":
		return strings.ToLower(strings.TrimSpace(raw))
	default:
		return "idle"
	}
}

func normalizeOSC7501Kind(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "permission", "question", "auth":
		return strings.ToLower(strings.TrimSpace(raw))
	default:
		return ""
	}
}

// sanitizeOSC7501App 仅保留纯 ASCII 标识符字符（字母、数字、-、_、.），剔除空格与分隔符。
func sanitizeOSC7501App(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' {
			b.WriteByte(c)
		}
	}
	return b.String()
}

// encodeOSC7501Text 将 title/msg 原文清洗为无控制字符的合法 UTF-8，按字节上限安全截断后输出标准 Base64。
func encodeOSC7501Text(raw string, maxBytes int) string {
	clean := sanitizeOSC7501PlainText(raw, maxBytes)
	if clean == "" {
		return ""
	}
	return base64.StdEncoding.EncodeToString([]byte(clean))
}

// sanitizeOSC7501PlainText 将换行/制表等空白归一为单空格，彻底剔除所有控制字符（含 0x00..0x1f 与 0x7f），
// 保留可打印 UTF-8（含 : ; = \ 中文 Emoji），并在 UTF-8 字符边界安全截断至不超过 maxBytes 字节。
func sanitizeOSC7501PlainText(raw string, maxBytes int) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	lastSpace := false
	for _, r := range s {
		if r == utf8.RuneError {
			continue
		}
		switch {
		case r == '\r' || r == '\n' || r == '\t' || unicode.IsSpace(r):
			if !lastSpace && b.Len() > 0 {
				b.WriteByte(' ')
				lastSpace = true
			}
		case r < 0x20 || r == 0x7f || unicode.IsControl(r):
			continue
		default:
			b.WriteRune(r)
			lastSpace = false
		}
	}
	out := strings.TrimSpace(b.String())
	return truncateUTF8Bytes(out, maxBytes)
}

func truncateUTF8Bytes(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	const ellipsis = "…"
	if maxBytes <= len(ellipsis) {
		var b strings.Builder
		for _, r := range s {
			rl := utf8.RuneLen(r)
			if b.Len()+rl > maxBytes {
				break
			}
			b.WriteRune(r)
		}
		return b.String()
	}
	limit := maxBytes - len(ellipsis)
	cut := 0
	for i, r := range s {
		rl := utf8.RuneLen(r)
		if i+rl > limit {
			break
		}
		cut = i + rl
	}
	return s[:cut] + ellipsis
}

// ---------- Trace 与 SSE Wire DTO ----------

type followTraceUsage struct {
	UsageScope           string   `json:"usage_scope,omitempty"`
	InputTokens          int64    `json:"input_tokens,omitempty"`
	OutputTokens         int64    `json:"output_tokens,omitempty"`
	BillableInputTokens  int64    `json:"billable_input_tokens,omitempty"`
	BillableOutputTokens int64    `json:"billable_output_tokens,omitempty"`
	CacheReadTokens      int64    `json:"cache_read_tokens,omitempty"`
	CacheWriteTokens     int64    `json:"cache_write_tokens,omitempty"`
	ContextWindow        int64    `json:"context_window,omitempty"`
	FillRatio            *float64 `json:"fill_ratio,omitempty"`
	CompactCount         *int     `json:"compact_count,omitempty"`
	CostUSD              *float64 `json:"cost_usd,omitempty"`
}

func (u *followTraceUsage) effectiveInput() int64 {
	if u == nil {
		return 0
	}
	if u.BillableInputTokens > 0 {
		return u.BillableInputTokens
	}
	return u.InputTokens
}

func (u *followTraceUsage) effectiveOutput() int64 {
	if u == nil {
		return 0
	}
	if u.BillableOutputTokens > 0 {
		return u.BillableOutputTokens
	}
	return u.OutputTokens
}

type followTraceEvent struct {
	Seq       uint64            `json:"seq"`
	SwarmID   string            `json:"swarm_id,omitempty"`
	AgentID   string            `json:"agent_id,omitempty"`
	AgentName string            `json:"agent_name,omitempty"`
	TurnID    string            `json:"turn_id,omitempty"`
	Kind      string            `json:"kind"`
	Text      string            `json:"text,omitempty"`
	ToolName  string            `json:"tool_name,omitempty"`
	ToolArgs  string            `json:"tool_args,omitempty"`
	Error     string            `json:"error,omitempty"`
	Usage     *followTraceUsage `json:"usage,omitempty"`
	TS        *time.Time        `json:"ts,omitempty"`
}

type followArbiterEvent struct {
	RecordID         string `json:"record_id,omitempty"`
	TargetAgent      string `json:"target_agent,omitempty"`
	ArbiterName      string `json:"arbiter_name,omitempty"`
	Decision         string `json:"decision,omitempty"`
	Reason           string `json:"reason,omitempty"`
	ReplaceBase      string `json:"replace_base,omitempty"`
	ReplacementAgent string `json:"replacement_agent,omitempty"`
}

type followSnapshotPayload struct {
	SwarmID string           `json:"swarm_id"`
	Agents  []vnextAgentWire `json:"agents"`
	Head    int64            `json:"head"`
}

type followSSEFrame struct {
	source string // "trace" | "events" | "hydrate"
	event  string
	id     string
	data   []byte
	detail *vnextSwarmDetailResponse
}

// ---------- CLI 入口 ----------

type followOptions struct {
	baseURL          string
	token            string
	swarmID          string
	agentName        string
	tail             int
	oscMode          oscStatusMode
	reconnectInitial time.Duration
	reconnectMax     time.Duration
}

func runFollowCLI(ctx context.Context, args []string, ioStreams IOStreams) error {
	if len(args) > 0 {
		switch args[0] {
		case "-h", "--help", "help":
			printFollowUsage(ioStreams.Out)
			return nil
		}
	}

	fs := flag.NewFlagSet("nerv-board follow", flag.ContinueOnError)
	fs.SetOutput(ioStreams.Err)
	fs.Usage = func() { printFollowUsage(ioStreams.Err) }

	var (
		swarmID   string
		agentName string
		addr      string
		token     string
		tail      int
		oscRaw    string
		showHelp  bool
	)
	fs.StringVar(&swarmID, "swarm", "", "目标蜂群 ID（必填）")
	fs.StringVar(&agentName, "agent", "", "目标成员名称（必填）")
	fs.StringVar(&addr, "addr", "", "nerv-swarm HTTP 服务地址（默认读取 NERV_SWARM_ADDR → serve.addr → http://127.0.0.1:7620）")
	fs.StringVar(&token, "token", strings.TrimSpace(os.Getenv("NERV_SWARM_TOKEN")), "可选 Bearer 访问令牌（默认读取 NERV_SWARM_TOKEN）")
	fs.IntVar(&tail, "tail", followDefaultTail, "首次连接拉取的历史 Trace 条数")
	fs.StringVar(&oscRaw, "osc-status", string(oscStatusAuto), "OSC 7501 终端状态输出模式: auto | on | off")
	fs.BoolVar(&showHelp, "help", false, "显示 follow 子命令帮助")
	fs.BoolVar(&showHelp, "h", false, "显示 follow 子命令帮助")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if showHelp {
		printFollowUsage(ioStreams.Out)
		return nil
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("follow 子命令不接受额外位置参数: %s", strings.Join(fs.Args(), " "))
	}

	swarmID = strings.TrimSpace(swarmID)
	agentName = strings.TrimSpace(agentName)
	if swarmID == "" {
		return errors.New("缺少必填参数 --swarm")
	}
	if agentName == "" {
		return errors.New("缺少必填参数 --agent")
	}
	if tail < 0 {
		return fmt.Errorf("非法 --tail 参数 %d（不能为负数）", tail)
	}

	oscMode, err := parseOSCStatusMode(oscRaw)
	if err != nil {
		return err
	}

	baseURL := ResolveServeAddr(addr, os.Getenv("NERV_SWARM_ADDR"), os.Getenv("NERV_SWARM_DATA_DIR"), "")

	sigCtx, stopSig := signal.NotifyContext(parentOrBg(ctx), os.Interrupt, syscall.SIGTERM)
	defer stopSig()

	return runFollowSession(sigCtx, followOptions{
		baseURL:          baseURL,
		token:            strings.TrimSpace(token),
		swarmID:          swarmID,
		agentName:        agentName,
		tail:             tail,
		oscMode:          oscMode,
		reconnectInitial: followReconnectInitial,
		reconnectMax:     followReconnectMax,
	}, ioStreams)
}

func parseOSCStatusMode(raw string) (oscStatusMode, error) {
	switch oscStatusMode(strings.ToLower(strings.TrimSpace(raw))) {
	case "", oscStatusAuto:
		return oscStatusAuto, nil
	case oscStatusOn:
		return oscStatusOn, nil
	case oscStatusOff:
		return oscStatusOff, nil
	default:
		return "", fmt.Errorf("不支持的 --osc-status 取值 %q（可选: auto | on | off）", raw)
	}
}

// ---------- 会话状态机与并发 SSE 消费 ----------

type recentBoardPost struct {
	source   string
	normBody string
	at       time.Time
}

type followSession struct {
	opts      followOptions
	out       io.Writer
	palette   followPalette
	oscEnable bool

	agent               *vnextAgentWire
	headerPrinted       bool
	midLine             bool
	lastOSCFrame        string
	lastTraceSeq        uint64
	seenBoardMsgSeqs    map[int64]struct{}
	recentSelfPosts     []recentBoardPost
	pendingEscalations  map[string]vnextEscalationWire
	agentState          string
	inTurn              bool
	currentTurnID       string
	turnsObserved       int
	hasTurnDone         bool
	lastTurnFailed      bool
	lastErrMsg          string
	currentActivity     string
	turnUsage           *followTraceUsage
	initialSwarmStopped bool
	done                bool
	exitReason          string
}

func runFollowSession(ctx context.Context, opts followOptions, ioStreams IOStreams) error {
	if opts.reconnectInitial <= 0 {
		opts.reconnectInitial = followReconnectInitial
	}
	if opts.reconnectMax < opts.reconnectInitial {
		opts.reconnectMax = followReconnectMax
	}

	isTTY := ioStreams.IsTTY()
	oscEnabled := opts.oscMode == oscStatusOn || (opts.oscMode == oscStatusAuto && isTTY)
	colorEnabled := isTTY && strings.TrimSpace(os.Getenv("NO_COLOR")) == ""

	s := &followSession{
		opts:               opts,
		out:                ioStreams.Out,
		palette:            newFollowPalette(colorEnabled),
		oscEnable:          oscEnabled,
		seenBoardMsgSeqs:   make(map[int64]struct{}),
		pendingEscalations: make(map[string]vnextEscalationWire),
		currentActivity:    "连接中...",
	}

	// 启动即发初始 OSC 7501，避免终端在首帧 SSE 抵达前被识别为普通 shell。
	s.emitOSC(osc7501Status{
		State: "idle",
		App:   "nerv",
		Title: opts.agentName,
		Msg:   "连接中...",
	})

	loopCtx, cancelLoop := context.WithCancel(parentOrBg(ctx))
	defer cancelLoop()

	sseClient := &http.Client{
		Transport: newVNextLoopbackSafeTransport(),
		Timeout:   0,
	}
	defer sseClient.CloseIdleConnections()

	httpClient := &http.Client{
		Transport: newVNextLoopbackSafeTransport(),
		Timeout:   vnextDefaultRequestTimeout,
	}
	defer httpClient.CloseIdleConnections()

	frameCh := make(chan followSSEFrame, followFrameChannelSize)
	fatalErrCh := make(chan error, 2)

	var wg sync.WaitGroup

	// 1. 实时 Trace SSE 协程（断线自动重连并带 Last-Event-ID）
	wg.Add(1)
	go func() {
		defer wg.Done()
		tracePath := "/v1/swarms/" + url.PathEscape(opts.swarmID) + "/agents/" + url.PathEscape(opts.agentName) + "/trace?tail=" + fmt.Sprintf("%d", opts.tail)
		runFollowSSELoop(loopCtx, sseClient, opts, "trace", tracePath, true, frameCh, fatalErrCh)
	}()

	// 2. 蜂群事件 SSE 协程（状态变更、关联公告板消息、未决升级与蜂群停止事件）
	wg.Add(1)
	go func() {
		defer wg.Done()
		eventsPath := "/v1/swarms/" + url.PathEscape(opts.swarmID) + "/events"
		runFollowSSELoop(loopCtx, sseClient, opts, "events", eventsPath, false, frameCh, fatalErrCh)
	}()

	// 3. 启动轻量异步预热：拉取 GET /v1/swarms/{id} 补全既有未决升级与成员元数据（若端点不可用则静默跳过）。
	wg.Add(1)
	go func() {
		defer wg.Done()
		detail, ok := fetchInitialSwarmDetail(loopCtx, httpClient, opts)
		if !ok {
			return
		}
		select {
		case frameCh <- followSSEFrame{source: "hydrate", detail: detail}:
		case <-loopCtx.Done():
		}
	}()

	var runErr error
loop:
	for {
		select {
		case <-loopCtx.Done():
			break loop
		case err := <-fatalErrCh:
			runErr = err
			cancelLoop()
			break loop
		case frame := <-frameCh:
			s.handleFrame(frame)
			if s.done {
				cancelLoop()
				break loop
			}
		}
	}

	cancelLoop()
	wg.Wait()

	if s.midLine {
		_, _ = io.WriteString(s.out, "\n")
		s.midLine = false
	}
	return runErr
}

func fetchInitialSwarmDetail(ctx context.Context, client *http.Client, opts followOptions) (*vnextSwarmDetailResponse, bool) {
	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	endpoint := opts.baseURL + "/v1/swarms/" + url.PathEscape(opts.swarmID)
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, false
	}
	req.Header.Set("Accept", "application/json")
	applyFollowAuthHeaders(req, opts.token)

	resp, err := client.Do(req)
	if err != nil {
		return nil, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil, false
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, vnextMaxJSONBytes))
	if err != nil {
		return nil, false
	}
	var detail vnextSwarmDetailResponse
	if json.Unmarshal(raw, &detail) != nil {
		return nil, false
	}
	return &detail, true
}

func applyFollowAuthHeaders(req *http.Request, token string) {
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("X-Nerv-Token", token)
	}
}

func runFollowSSELoop(
	ctx context.Context,
	client *http.Client,
	opts followOptions,
	source string,
	pathWithQuery string,
	fatalOnNotFound bool,
	frameCh chan<- followSSEFrame,
	fatalErrCh chan<- error,
) {
	backoff := opts.reconnectInitial
	lastEventID := ""

	sendFatal := func(err error) {
		select {
		case fatalErrCh <- err:
		default:
		}
	}

	for {
		if ctx.Err() != nil {
			return
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, opts.baseURL+pathWithQuery, nil)
		if err != nil {
			sendFatal(fmt.Errorf("构造 %s SSE 请求失败: %w", source, err))
			return
		}
		req.Header.Set("Accept", "text/event-stream")
		req.Header.Set("Cache-Control", "no-cache")
		applyFollowAuthHeaders(req, opts.token)
		if lastEventID != "" {
			req.Header.Set("Last-Event-ID", lastEventID)
		}

		resp, err := client.Do(req)
		if err != nil {
			if ctx.Err() != nil || !sleepCtx(ctx, backoff) {
				return
			}
			backoff = min(backoff*2, opts.reconnectMax)
			continue
		}

		if resp.StatusCode != http.StatusOK {
			rawErr, _ := io.ReadAll(io.LimitReader(resp.Body, apiMaxErrorBodyBytes))
			_ = resp.Body.Close()

			if resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
				sendFatal(formatVNextHTTPError(resp.StatusCode, rawErr))
				return
			}
			if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusMethodNotAllowed || resp.StatusCode == http.StatusNotImplemented {
				if fatalOnNotFound {
					sendFatal(formatVNextHTTPError(resp.StatusCode, rawErr))
				}
				return
			}
			if ctx.Err() != nil || !sleepCtx(ctx, backoff) {
				return
			}
			backoff = min(backoff*2, opts.reconnectMax)
			continue
		}

		backoff = opts.reconnectInitial
		_ = readFollowSSEStream(ctx, resp.Body, source, &lastEventID, frameCh)
		_ = resp.Body.Close()

		if ctx.Err() != nil || !sleepCtx(ctx, backoff) {
			return
		}
		backoff = min(backoff*2, opts.reconnectMax)
	}
}

// readFollowSSEStream 使用 bufio.Reader（无行长限制）按 W3C SSE 规范逐帧读取并推送至主循环。
func readFollowSSEStream(
	ctx context.Context,
	r io.Reader,
	source string,
	lastEventID *string,
	frameCh chan<- followSSEFrame,
) error {
	reader := bufio.NewReaderSize(r, 16*1024)
	var (
		evName    string
		evID      string
		dataLines []string
	)
	dispatch := func() bool {
		if evID != "" {
			*lastEventID = evID
		}
		if len(dataLines) == 0 {
			evName, evID = "", ""
			return true
		}
		payload := []byte(strings.Join(dataLines, "\n"))
		// 若 trace 事件未单独下发 id: 字段，回退提取 TraceEvent.seq 作为重连游标。
		if evID == "" && source == "trace" && strings.EqualFold(strings.TrimSpace(evName), "trace") {
			var seqPeek struct {
				Seq uint64 `json:"seq"`
			}
			if json.Unmarshal(payload, &seqPeek) == nil && seqPeek.Seq > 0 {
				*lastEventID = fmt.Sprintf("%d", seqPeek.Seq)
			}
		}
		frame := followSSEFrame{
			source: source,
			event:  strings.ToLower(strings.TrimSpace(evName)),
			id:     evID,
			data:   payload,
		}
		evName, evID, dataLines = "", "", nil
		select {
		case frameCh <- frame:
			return true
		case <-ctx.Done():
			return false
		}
	}

	for {
		line, err := reader.ReadString('\n')
		if len(line) > 0 {
			line = strings.TrimRight(line, "\r\n")
			switch {
			case line == "":
				if !dispatch() {
					return ctx.Err()
				}
			case strings.HasPrefix(line, ":"):
				// SSE 心跳注释（如 : ping）
			default:
				field, val, hasColon := strings.Cut(line, ":")
				if hasColon && strings.HasPrefix(val, " ") {
					val = val[1:]
				}
				switch field {
				case "event":
					evName = val
				case "id":
					if !strings.ContainsRune(val, 0) {
						evID = val
					}
				case "data":
					dataLines = append(dataLines, val)
				}
			}
		}
		if err != nil {
			return err
		}
	}
}

// ---------- 主事件处理与渲染 ----------

func (s *followSession) handleFrame(frame followSSEFrame) {
	if s.done {
		return
	}
	if frame.source == "hydrate" && frame.detail != nil {
		s.handleSwarmHydration(frame.detail)
		return
	}

	switch frame.source {
	case "trace":
		switch frame.event {
		case "agent_state":
			if ag, ok := decodeFollowAgentEvent(frame.data); ok {
				s.applyAgentState(ag, true)
			}
		case "trace", "":
			var ev followTraceEvent
			if json.Unmarshal(frame.data, &ev) == nil && ev.Kind != "" {
				s.handleTraceEvent(ev)
			}
		}
	case "events":
		switch frame.event {
		case "agent_state":
			if ag, ok := decodeFollowAgentEvent(frame.data); ok && s.matchesAgentName(ag.Name, ag.ID) {
				s.applyAgentState(ag, false)
			}
		case "snapshot":
			var snap followSnapshotPayload
			if json.Unmarshal(frame.data, &snap) == nil {
				for i := range snap.Agents {
					if s.matchesAgentName(snap.Agents[i].Name, snap.Agents[i].ID) {
						s.applyAgentState(&snap.Agents[i], false)
						break
					}
				}
			}
		case "message":
			if msg, ok := decodeFollowMessageEvent(frame.data); ok {
				s.handleBoardMessage(msg)
			}
		case "swarm":
			if sw, ok := decodeFollowSwarmEvent(frame.data); ok {
				s.handleSwarmEvent(sw)
			}
		case "arbiter":
			if arb, ok := decodeFollowArbiterEvent(frame.data); ok && s.matchesAgentName(arb.TargetAgent, "") {
				s.handleArbiterEvent(arb)
			}
		case "escalation":
			if esc, ok := decodeFollowEscalationEvent(frame.data); ok && s.matchesEscalation(esc) {
				s.handleEscalationEvent(esc)
			}
		}
	}
}

func (s *followSession) handleSwarmHydration(detail *vnextSwarmDetailResponse) {
	for i := range detail.Escalations {
		esc := detail.Escalations[i]
		if !s.matchesEscalation(&esc) || esc.Resolved {
			continue
		}
		delete(s.pendingEscalations, s.arbiterPlaceholderKey())
		key := firstNonEmpty(esc.ID, "escalation-"+s.opts.agentName)
		if _, exists := s.pendingEscalations[key]; !exists {
			s.pendingEscalations[key] = esc
			s.printEscalationLine(esc)
		}
	}
	for i := range detail.Agents {
		if s.matchesAgentName(detail.Agents[i].Name, detail.Agents[i].ID) {
			if s.agent == nil {
				cp := detail.Agents[i]
				s.agent = &cp
				if !s.headerPrinted {
					s.printAgentHeader(&cp)
				}
				if s.agentState == "" {
					s.agentState = strings.ToLower(strings.TrimSpace(cp.State))
				}
			}
			break
		}
	}
	if strings.EqualFold(strings.TrimSpace(detail.Swarm.Status), "stopped") {
		s.initialSwarmStopped = true
		if s.headerPrinted {
			s.finishWithSummary("蜂群已停止")
			return
		}
	}
	s.syncOSC()
}

func (s *followSession) applyAgentState(ag *vnextAgentWire, fromTraceInit bool) {
	if ag == nil {
		return
	}
	cp := *ag
	s.agent = &cp
	if !s.headerPrinted {
		s.printAgentHeader(&cp)
	}

	prevState := s.agentState
	nextState := strings.ToLower(strings.TrimSpace(cp.State))
	if nextState == "running" {
		nextState = "working"
	}
	if nextState != "" {
		s.agentState = nextState
	}

	switch nextState {
	case "working":
		s.lastTurnFailed = false
		if s.currentActivity == "" || s.currentActivity == "连接中..." || s.currentActivity == "空闲等待" {
			s.currentActivity = "执行中..."
		}
	case "waiting":
		if prevState == "working" && !s.lastTurnFailed {
			s.inTurn = false
			s.hasTurnDone = true
			if s.currentActivity == "" || s.currentActivity == "执行中..." {
				s.currentActivity = "回合完成"
			}
		} else if !s.hasTurnDone && !s.lastTurnFailed {
			s.currentActivity = "空闲等待"
		}
	case "stopped":
		s.inTurn = false
		s.finishWithSummary("成员已停止 (stopped)")
		return
	case "killed":
		s.inTurn = false
		s.finishWithSummary("成员已被终止 (killed)")
		return
	}

	if fromTraceInit && s.initialSwarmStopped {
		s.finishWithSummary("蜂群已停止")
		return
	}
	s.syncOSC()
}

func (s *followSession) handleTraceEvent(ev followTraceEvent) {
	if ev.Seq > 0 {
		if ev.Seq <= s.lastTraceSeq {
			return
		}
		s.lastTraceSeq = ev.Seq
	}
	if !s.headerPrinted {
		s.printFallbackHeader()
	}

	kind := strings.ToLower(strings.TrimSpace(ev.Kind))
	tsLabel := formatFollowTime(ev.TS)

	switch kind {
	case "turn_started":
		s.turnsObserved++
		s.inTurn = true
		s.currentTurnID = strings.TrimSpace(ev.TurnID)
		s.agentState = "working"
		s.lastTurnFailed = false
		s.lastErrMsg = ""
		s.turnUsage = nil
		s.currentActivity = "思考执行中..."

		turnTag := formatTurnLabel(ev.TurnID, s.turnsObserved)
		s.writeLine(fmt.Sprintf("%s %s %s %s",
			s.palette.dim("──"),
			s.palette.cyanBold("▶ 回合开始"),
			s.palette.bold(turnTag),
			s.palette.dim("("+tsLabel+") ────────────────────"),
		))
		s.syncOSC()

	case "output_delta":
		if ev.Text == "" {
			return
		}
		s.agentState = "working"
		s.inTurn = true
		s.currentActivity = "输出响应中..."
		s.syncOSC()
		s.writeStreamText(ev.Text)

	case "tool_call":
		s.agentState = "working"
		s.inTurn = true
		toolName := firstNonEmpty(ev.ToolName, "tool")
		s.currentActivity = "调用工具 " + toolName
		argsCompact := compactSingleLine(ev.ToolArgs, followMaxToolArgsRunes)
		errCompact := compactSingleLine(ev.Error, 160)
		var line strings.Builder
		line.WriteString(s.palette.yellowBold("[tool]"))
		line.WriteByte(' ')
		line.WriteString(s.palette.cyanBold(toolName))
		if argsCompact != "" {
			line.WriteByte(' ')
			line.WriteString(s.palette.dim(argsCompact))
		}
		if errCompact != "" {
			line.WriteString(" ")
			line.WriteString(s.palette.red("err=" + errCompact))
		}
		s.writeLine(line.String())
		s.syncOSC()

	case "usage":
		if ev.Usage != nil {
			s.mergeTraceUsage(ev.Usage)
			if !s.inTurn {
				if summary := s.formatTurnTelemetrySummary(ev.Usage); summary != "" {
					s.writeLine(fmt.Sprintf("%s %s", s.palette.dim("[usage]"), s.palette.dim(summary)))
				}
			}
		}

	case "compacted":
		msg := firstNonEmpty(compactSingleLine(ev.Text, 160), "上下文已自动压缩")
		if ev.Usage != nil && ev.Usage.CompactCount != nil {
			msg = fmt.Sprintf("%s（累计 %d 次）", msg, *ev.Usage.CompactCount)
		}
		s.writeLine(fmt.Sprintf("%s %s", s.palette.yellowBold("[compact]"), s.palette.dim(msg)))

	case "board_post":
		normBody := compactSingleLine(ev.Text, followMaxBoardBodyRunes)
		if s.dedupSelfBoardPost("trace", normBody, time.Now()) {
			return
		}
		body := firstNonEmpty(normBody, "发布公告板消息")
		s.writeLine(fmt.Sprintf("%s %s", s.palette.magentaBold("[board ↑]"), body))

	case "turn_done":
		s.inTurn = false
		s.hasTurnDone = true
		s.lastTurnFailed = false
		s.lastErrMsg = ""
		if s.agentState == "" || s.agentState == "working" {
			s.agentState = "waiting"
		}
		if ev.Usage != nil {
			s.mergeTraceUsage(ev.Usage)
		}
		s.currentActivity = "回合完成"
		turnTag := formatTurnLabel(firstNonEmpty(ev.TurnID, s.currentTurnID), s.turnsObserved)
		meta := s.formatTurnTelemetrySummary(s.turnUsage)
		line := fmt.Sprintf("%s %s %s %s",
			s.palette.dim("──"),
			s.palette.greenBold("✓ 回合完成"),
			s.palette.bold(turnTag),
			s.palette.dim("("+tsLabel+")"),
		)
		if meta != "" {
			line += "  " + s.palette.dim(meta)
		}
		s.writeLine(line)
		s.turnUsage = nil
		s.syncOSC()

	case "turn_failed":
		s.inTurn = false
		s.lastTurnFailed = true
		s.lastErrMsg = firstNonEmpty(compactSingleLine(ev.Error, 120), compactSingleLine(ev.Text, 120), "回合执行失败")
		if s.agentState == "" || s.agentState == "working" {
			s.agentState = "waiting"
		}
		if ev.Usage != nil {
			s.mergeTraceUsage(ev.Usage)
		}
		s.currentActivity = "失败: " + s.lastErrMsg
		turnTag := formatTurnLabel(firstNonEmpty(ev.TurnID, s.currentTurnID), s.turnsObserved)
		line := fmt.Sprintf("%s %s %s %s: %s",
			s.palette.dim("──"),
			s.palette.redBold("✕ 回合失败"),
			s.palette.bold(turnTag),
			s.palette.dim("("+tsLabel+")"),
			s.palette.red(s.lastErrMsg),
		)
		if meta := s.formatTurnTelemetrySummary(s.turnUsage); meta != "" {
			line += "  " + s.palette.dim(meta)
		}
		s.writeLine(line)
		s.turnUsage = nil
		s.syncOSC()

	case "exited":
		s.inTurn = false
		reason := "成员进程已退出 (exited)"
		if errTxt := compactSingleLine(ev.Error, 120); errTxt != "" {
			s.lastTurnFailed = true
			s.lastErrMsg = errTxt
			reason = "成员异常退出: " + errTxt
		}
		s.finishWithSummary(reason)
	}
}

func (s *followSession) handleBoardMessage(msg *vnextMessageWire) {
	if msg == nil {
		return
	}
	if msg.Seq > 0 {
		if _, seen := s.seenBoardMsgSeqs[msg.Seq]; seen {
			return
		}
	}

	isSender := s.matchesAgentName(msg.SenderName, msg.ActorID)
	isMentioned := false
	for _, m := range msg.Mentions {
		if strings.EqualFold(strings.TrimSpace(m), s.opts.agentName) || strings.EqualFold(strings.TrimSpace(m), "all") {
			isMentioned = true
			break
		}
	}
	if !isMentioned && strings.EqualFold(strings.TrimSpace(msg.Channel), "dm:"+s.opts.agentName) {
		isMentioned = true
	}
	if !isSender && !isMentioned {
		return
	}

	if msg.Seq > 0 {
		s.seenBoardMsgSeqs[msg.Seq] = struct{}{}
	}
	normBody := compactSingleLine(firstNonEmpty(msg.Summary, msg.Text), followMaxBoardBodyRunes)
	if isSender && s.dedupSelfBoardPost("events", normBody, time.Now()) {
		return
	}
	if !s.headerPrinted {
		s.printFallbackHeader()
	}

	body := normBody
	if msg.SpilledURI != "" {
		body = strings.TrimSpace(body + " [" + msg.SpilledURI + "]")
	}

	chPart := ""
	if ch := strings.TrimSpace(msg.Channel); ch != "" && ch != "general" {
		chPart = " (" + ch + ")"
	}
	seqPart := ""
	if msg.Seq > 0 {
		seqPart = fmt.Sprintf("#%d ", msg.Seq)
	}

	if isSender {
		target := ""
		if len(msg.Mentions) > 0 {
			target = "→ @" + strings.Join(msg.Mentions, " @") + " "
		}
		s.writeLine(fmt.Sprintf("%s %s%s%s%s",
			s.palette.magentaBold("[board ↑]"),
			s.palette.dim(seqPart),
			s.palette.blue(target),
			body,
			s.palette.dim(chPart),
		))
	} else {
		from := firstNonEmpty(msg.SenderName, "unknown")
		s.writeLine(fmt.Sprintf("%s %s%s %s%s",
			s.palette.cyanBold("[board ↓]"),
			s.palette.dim(seqPart),
			s.palette.bold(from+":"),
			body,
			s.palette.dim(chPart),
		))
	}
}

func (s *followSession) handleSwarmEvent(sw *vnextSwarmInfoWire) {
	if sw == nil {
		return
	}
	if sw.ID != "" && sw.ID != s.opts.swarmID {
		return
	}
	if strings.EqualFold(strings.TrimSpace(sw.Status), "stopped") {
		s.finishWithSummary("蜂群已停止")
	}
}

func (s *followSession) arbiterPlaceholderKey() string {
	return "arbiter-" + strings.ToLower(strings.TrimSpace(s.opts.agentName))
}

// dedupSelfBoardPost 对 /trace (board_post) 与 /events (message) 双流并发推送的同一条本成员发帖做一次性跨流去重。
// 同源重发或超出时间窗的历史回放不会互相吞掉，保留纯 /trace ?tail 回放与纯 /events 展示完整性。
func (s *followSession) dedupSelfBoardPost(source, normBody string, now time.Time) bool {
	if normBody == "" {
		return false
	}
	kept := s.recentSelfPosts[:0]
	matchedIdx := -1
	for _, item := range s.recentSelfPosts {
		if now.Sub(item.at) > followSelfPostDedupWindow {
			continue
		}
		if matchedIdx < 0 && item.source != source && item.normBody == normBody {
			matchedIdx = len(kept)
		}
		kept = append(kept, item)
	}
	s.recentSelfPosts = kept

	if matchedIdx >= 0 {
		s.recentSelfPosts = append(s.recentSelfPosts[:matchedIdx], s.recentSelfPosts[matchedIdx+1:]...)
		return true
	}

	if len(s.recentSelfPosts) >= followSelfPostDedupLimit {
		s.recentSelfPosts = s.recentSelfPosts[1:]
	}
	s.recentSelfPosts = append(s.recentSelfPosts, recentBoardPost{
		source:   source,
		normBody: normBody,
		at:       now,
	})
	return false
}

func (s *followSession) handleArbiterEvent(arb *followArbiterEvent) {
	if arb == nil {
		return
	}
	if !s.headerPrinted {
		s.printFallbackHeader()
	}
	decision := strings.TrimSpace(arb.Decision)
	reason := compactSingleLine(arb.Reason, 200)
	s.writeLine(fmt.Sprintf("%s %s %s",
		s.palette.yellowBold("[arbiter]"),
		s.palette.bold(firstNonEmpty(decision, "verdict")),
		reason,
	))
	if strings.EqualFold(decision, "escalate_human") {
		placeholderKey := s.arbiterPlaceholderKey()
		s.pendingEscalations[placeholderKey] = vnextEscalationWire{
			ID:          firstNonEmpty(arb.RecordID, placeholderKey),
			SwarmID:     s.opts.swarmID,
			TargetAgent: s.opts.agentName,
			Question:    firstNonEmpty(reason, "Fresh Arbiter 请求人工确认"),
			Reason:      reason,
			Resolved:    false,
		}
		s.syncOSC()
	}
}

func (s *followSession) handleEscalationEvent(esc *vnextEscalationWire) {
	if esc == nil {
		return
	}
	if !s.headerPrinted {
		s.printFallbackHeader()
	}
	key := firstNonEmpty(esc.ID, "escalation-"+s.opts.agentName)
	placeholderKey := s.arbiterPlaceholderKey()
	if esc.Resolved {
		delete(s.pendingEscalations, key)
		// 统一清理 arbiter(escalate_human) 占位键，避免 record_id 与 escalation.id 不同导致 OSC 永久卡死在 blocked。
		delete(s.pendingEscalations, placeholderKey)
		s.writeLine(fmt.Sprintf("%s %s", s.palette.greenBold("[✓ 人工升级已消解]"), firstNonEmpty(esc.ID, esc.Question)))
		s.syncOSC()
		return
	}
	delete(s.pendingEscalations, placeholderKey)
	s.pendingEscalations[key] = *esc
	s.printEscalationLine(*esc)
	s.syncOSC()
}

func (s *followSession) printEscalationLine(esc vnextEscalationWire) {
	q := firstNonEmpty(compactSingleLine(esc.Question, 200), "等待人工确认")
	extra := ""
	if r := compactSingleLine(esc.Reason, 120); r != "" && r != q {
		extra = " " + s.palette.dim("("+r+")")
	}
	s.writeLine(fmt.Sprintf("%s %s%s", s.palette.redBold("[▲ 人工升级待确认]"), s.palette.yellowBold(q), extra))
}

func (s *followSession) finishWithSummary(reason string) {
	if s.done {
		return
	}
	s.done = true
	s.exitReason = reason

	if !s.headerPrinted {
		s.printFallbackHeader()
	}

	var parts []string
	parts = append(parts, reason)
	if s.turnsObserved > 0 {
		parts = append(parts, fmt.Sprintf("观测回合 %d", s.turnsObserved))
	}
	if s.agent != nil && hasUsageData(s.agent.Usage) {
		if inline := formatUsageInline(s.agent.Usage, true, true); inline != "" {
			parts = append(parts, inline)
		}
	}
	if fp := s.formatFootprintSummary(); fp != "" {
		parts = append(parts, fp)
	}

	s.writeLine(fmt.Sprintf("%s %s %s",
		s.palette.dim("━━━"),
		s.palette.bold("■ 会话结束"),
		s.palette.dim(strings.Join(parts, " · ")+" ━━━"),
	))

	// 发射终态 OSC 7501：失败则 error，正常完成过回合则 done，其余为 idle。
	finalState := "idle"
	if s.lastTurnFailed {
		finalState = "error"
	} else if s.hasTurnDone {
		finalState = "done"
	}
	s.emitOSC(osc7501Status{
		State: finalState,
		App:   "nerv",
		Title: s.oscTitle(),
		Msg:   reason,
	})
}

// ---------- 状态到 OSC 7501 映射 ----------

func (s *followSession) syncOSC() {
	if s.done {
		return
	}
	s.emitOSC(s.computeOSCStatus())
}

func (s *followSession) computeOSCStatus() osc7501Status {
	st := osc7501Status{
		App:   "nerv",
		Title: s.oscTitle(),
	}

	if esc, ok := s.firstPendingEscalation(); ok {
		st.State = "blocked"
		st.Kind = "question"
		st.Msg = firstNonEmpty(esc.Question, esc.Reason, "等待人工确认")
		return st
	}
	if s.inTurn || s.agentState == "working" {
		st.State = "working"
		st.Msg = firstNonEmpty(s.currentActivity, "执行中...")
		return st
	}
	if s.lastTurnFailed {
		st.State = "error"
		st.Msg = firstNonEmpty(s.lastErrMsg, "回合执行失败")
		return st
	}
	if s.hasTurnDone {
		st.State = "done"
		st.Msg = firstNonEmpty(s.currentActivity, "回合已完成")
		return st
	}
	st.State = "idle"
	st.Msg = firstNonEmpty(s.currentActivity, "空闲等待")
	return st
}

func (s *followSession) oscTitle() string {
	if s.agent == nil {
		return s.opts.agentName
	}
	name := firstNonEmpty(s.agent.Name, s.opts.agentName)
	var tags []string
	if h := strings.TrimSpace(s.agent.Harness); h != "" {
		tags = append(tags, h)
	}
	if r := strings.TrimSpace(s.agent.Role); r != "" && r != "worker" {
		tags = append(tags, r)
	}
	if len(tags) == 0 {
		return name
	}
	return name + " · " + strings.Join(tags, "/")
}

func (s *followSession) firstPendingEscalation() (vnextEscalationWire, bool) {
	if len(s.pendingEscalations) == 0 {
		return vnextEscalationWire{}, false
	}
	var chosen vnextEscalationWire
	first := true
	for _, esc := range s.pendingEscalations {
		if first || esc.ID < chosen.ID {
			chosen = esc
			first = false
		}
	}
	return chosen, true
}

func (s *followSession) emitOSC(st osc7501Status) {
	if !s.oscEnable {
		return
	}
	seq := formatOSC7501(st)
	if seq == s.lastOSCFrame {
		return
	}
	s.lastOSCFrame = seq
	_, _ = io.WriteString(s.out, seq)
}

// ---------- 成员头信息与遥测摘要渲染 ----------

func (s *followSession) printAgentHeader(ag *vnextAgentWire) {
	s.headerPrinted = true
	name := firstNonEmpty(ag.Name, s.opts.agentName)
	role := firstNonEmpty(ag.Role, "worker")
	var modelParts []string
	if h := strings.TrimSpace(ag.Harness); h != "" {
		modelParts = append(modelParts, h)
	}
	if m := strings.TrimSpace(ag.Model); m != "" {
		modelParts = append(modelParts, m)
	}
	if ef := strings.TrimSpace(ag.Effort); ef != "" {
		modelParts = append(modelParts, "effort="+ef)
	}

	titleLine := fmt.Sprintf("%s %s %s %s",
		s.palette.cyanBold("━━━"),
		s.palette.bold(name),
		s.palette.magentaBold("["+role+"]"),
		s.palette.cyan(strings.Join(modelParts, " · ")),
	)
	s.writeLine(strings.TrimSpace(titleLine) + " " + s.palette.cyanBold("━━━"))

	var meta []string
	meta = append(meta, "swarm="+s.opts.swarmID)
	if wd := strings.TrimSpace(ag.WorkDir); wd != "" {
		wt := wd
		if br := strings.TrimSpace(ag.WorktreeBranch); br != "" {
			wt += " (" + br + ")"
		}
		meta = append(meta, "worktree="+wt)
	}
	if st := strings.TrimSpace(ag.State); st != "" {
		meta = append(meta, "state="+st)
	}
	if fp := s.formatFootprintSummary(); fp != "" {
		meta = append(meta, fp)
	}
	s.writeLine("  " + s.palette.dim(strings.Join(meta, "  ")))
}

func (s *followSession) printFallbackHeader() {
	s.headerPrinted = true
	s.writeLine(fmt.Sprintf("%s %s %s %s",
		s.palette.cyanBold("━━━"),
		s.palette.bold(s.opts.agentName),
		s.palette.dim("swarm="+s.opts.swarmID),
		s.palette.cyanBold("━━━"),
	))
}

func (s *followSession) mergeTraceUsage(u *followTraceUsage) {
	if u == nil {
		return
	}
	if s.turnUsage == nil {
		cp := *u
		s.turnUsage = &cp
	} else {
		if in := u.effectiveInput(); in > 0 {
			s.turnUsage.BillableInputTokens = in
			s.turnUsage.InputTokens = in
		}
		if out := u.effectiveOutput(); out > 0 {
			s.turnUsage.BillableOutputTokens = out
			s.turnUsage.OutputTokens = out
		}
		if u.CacheReadTokens > 0 {
			s.turnUsage.CacheReadTokens = u.CacheReadTokens
		}
		if u.CacheWriteTokens > 0 {
			s.turnUsage.CacheWriteTokens = u.CacheWriteTokens
		}
		if u.ContextWindow > 0 {
			s.turnUsage.ContextWindow = u.ContextWindow
		}
		if u.FillRatio != nil {
			v := *u.FillRatio
			s.turnUsage.FillRatio = &v
		}
		if u.CompactCount != nil {
			v := *u.CompactCount
			s.turnUsage.CompactCount = &v
		}
		if u.CostUSD != nil {
			v := *u.CostUSD
			s.turnUsage.CostUSD = &v
		}
	}
	// 同步驱动上报的上下文填充率/压缩次数到最新成员画像，避免伪造未知值。
	if s.agent != nil && (u.FillRatio != nil || u.CompactCount != nil) {
		if s.agent.Footprint == nil {
			s.agent.Footprint = &vnextFootprintWire{}
		}
		if u.FillRatio != nil {
			v := *u.FillRatio
			s.agent.Footprint.FillRatio = &v
		}
		if u.CompactCount != nil {
			v := *u.CompactCount
			s.agent.Footprint.CompactCount = &v
		}
	}
}

func (s *followSession) formatTurnTelemetrySummary(tu *followTraceUsage) string {
	var parts []string
	if tu != nil {
		inTok, outTok := tu.effectiveInput(), tu.effectiveOutput()
		if inTok > 0 || outTok > 0 {
			tok := fmt.Sprintf("Tok %s/%s", formatCompactTokens(inTok), formatCompactTokens(outTok))
			if cache := tu.CacheReadTokens + tu.CacheWriteTokens; cache > 0 {
				tok += " 缓" + formatCompactTokens(cache)
			}
			parts = append(parts, tok)
		}
		if tu.CostUSD != nil {
			parts = append(parts, formatUSDAmount(*tu.CostUSD))
		}
	} else if s.agent != nil && hasUsageData(s.agent.Usage) {
		if inline := formatUsageInline(s.agent.Usage, false, false); inline != "" {
			parts = append(parts, inline)
		}
	}
	if fp := s.formatFootprintSummary(); fp != "" {
		parts = append(parts, fp)
	}
	return strings.Join(parts, " · ")
}

func (s *followSession) formatFootprintSummary() string {
	if s.agent == nil || s.agent.Footprint == nil {
		return ""
	}
	fp := s.agent.Footprint
	var details []string
	if fp.AgeTurns > 0 {
		details = append(details, fmt.Sprintf("turns=%d", fp.AgeTurns))
	}
	if fp.FillRatio != nil {
		details = append(details, fmt.Sprintf("fill=%.0f%%", *fp.FillRatio*100))
	}
	if fp.CompactCount != nil && *fp.CompactCount > 0 {
		details = append(details, fmt.Sprintf("compact=%d", *fp.CompactCount))
	}
	if fp.ErrorStreak > 0 {
		details = append(details, fmt.Sprintf("err_streak=%d", fp.ErrorStreak))
	}
	badge := strings.TrimSpace(fp.Badge)
	if badge == "" && len(details) == 0 {
		return ""
	}
	if badge == "" {
		return strings.Join(details, " ")
	}
	if len(details) == 0 {
		return badge
	}
	return badge + " (" + strings.Join(details, " ") + ")"
}

// ---------- 输出写入与 ANSI 透明底语义配色 ----------

func (s *followSession) writeLine(line string) {
	if s.midLine {
		_, _ = io.WriteString(s.out, "\n")
		s.midLine = false
	}
	_, _ = io.WriteString(s.out, line+"\n")
}

func (s *followSession) writeStreamText(text string) {
	_, _ = io.WriteString(s.out, text)
	s.midLine = !strings.HasSuffix(text, "\n")
}

type followPalette struct {
	enabled bool
}

func newFollowPalette(enabled bool) followPalette {
	return followPalette{enabled: enabled}
}

func (p followPalette) wrap(code, text string) string {
	if !p.enabled || text == "" {
		return text
	}
	return "\x1b[" + code + "m" + text + "\x1b[0m"
}

func (p followPalette) bold(s string) string        { return p.wrap("1", s) }
func (p followPalette) dim(s string) string         { return p.wrap("2", s) }
func (p followPalette) cyan(s string) string        { return p.wrap("36", s) }
func (p followPalette) cyanBold(s string) string    { return p.wrap("1;36", s) }
func (p followPalette) greenBold(s string) string   { return p.wrap("1;32", s) }
func (p followPalette) yellowBold(s string) string  { return p.wrap("1;33", s) }
func (p followPalette) red(s string) string         { return p.wrap("31", s) }
func (p followPalette) redBold(s string) string     { return p.wrap("1;31", s) }
func (p followPalette) magentaBold(s string) string { return p.wrap("1;35", s) }
func (p followPalette) blue(s string) string        { return p.wrap("34", s) }

// ---------- 辅助解码与过滤 ----------

func (s *followSession) matchesAgentName(name, id string) bool {
	if name != "" && strings.EqualFold(strings.TrimSpace(name), s.opts.agentName) {
		return true
	}
	if s.agent != nil && s.agent.ID != "" && id != "" && s.agent.ID == id {
		return true
	}
	return false
}

func (s *followSession) matchesEscalation(esc *vnextEscalationWire) bool {
	if esc == nil {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(esc.TargetAgent), s.opts.agentName) ||
		strings.EqualFold(strings.TrimSpace(esc.EscalatedTo), s.opts.agentName)
}

func decodeFollowAgentEvent(data []byte) (*vnextAgentWire, bool) {
	var env struct {
		Agent *vnextAgentWire `json:"agent"`
	}
	if json.Unmarshal(data, &env) == nil && env.Agent != nil && (env.Agent.Name != "" || env.Agent.ID != "") {
		return env.Agent, true
	}
	var direct vnextAgentWire
	if json.Unmarshal(data, &direct) == nil && (direct.Name != "" || direct.ID != "") {
		return &direct, true
	}
	return nil, false
}

func decodeFollowMessageEvent(data []byte) (*vnextMessageWire, bool) {
	var env struct {
		Message *vnextMessageWire `json:"message"`
	}
	if json.Unmarshal(data, &env) == nil && env.Message != nil && (env.Message.SenderName != "" || env.Message.Text != "" || env.Message.Seq > 0) {
		return env.Message, true
	}
	var direct vnextMessageWire
	if json.Unmarshal(data, &direct) == nil && (direct.SenderName != "" || direct.Text != "" || direct.Seq > 0) {
		return &direct, true
	}
	return nil, false
}

func decodeFollowSwarmEvent(data []byte) (*vnextSwarmInfoWire, bool) {
	var env struct {
		Swarm *vnextSwarmInfoWire `json:"swarm"`
	}
	if json.Unmarshal(data, &env) == nil && env.Swarm != nil && (env.Swarm.ID != "" || env.Swarm.Status != "") {
		return env.Swarm, true
	}
	var direct vnextSwarmInfoWire
	if json.Unmarshal(data, &direct) == nil && (direct.ID != "" || direct.Status != "") {
		return &direct, true
	}
	return nil, false
}

func decodeFollowArbiterEvent(data []byte) (*followArbiterEvent, bool) {
	var env struct {
		Arbiter *followArbiterEvent `json:"arbiter"`
	}
	if json.Unmarshal(data, &env) == nil && env.Arbiter != nil && (env.Arbiter.TargetAgent != "" || env.Arbiter.Decision != "") {
		return env.Arbiter, true
	}
	var direct followArbiterEvent
	if json.Unmarshal(data, &direct) == nil && (direct.TargetAgent != "" || direct.Decision != "") {
		return &direct, true
	}
	return nil, false
}

func decodeFollowEscalationEvent(data []byte) (*vnextEscalationWire, bool) {
	var env struct {
		Escalation *vnextEscalationWire `json:"escalation"`
	}
	if json.Unmarshal(data, &env) == nil && env.Escalation != nil && (env.Escalation.ID != "" || env.Escalation.Question != "" || env.Escalation.TargetAgent != "") {
		return env.Escalation, true
	}
	var direct vnextEscalationWire
	if json.Unmarshal(data, &direct) == nil && (direct.ID != "" || direct.Question != "" || direct.TargetAgent != "") {
		return &direct, true
	}
	return nil, false
}

func formatFollowTime(ts *time.Time) string {
	if ts != nil && !ts.IsZero() {
		return ts.Local().Format("15:04:05")
	}
	return time.Now().Format("15:04:05")
}

func formatTurnLabel(turnID string, seq int) string {
	if id := strings.TrimSpace(turnID); id != "" {
		return "#" + id
	}
	if seq > 0 {
		return fmt.Sprintf("#%d", seq)
	}
	return ""
}

func compactSingleLine(raw string, maxRunes int) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	lastSpace := false
	for _, r := range s {
		if r == '\r' || r == '\n' || r == '\t' || unicode.IsSpace(r) {
			if !lastSpace && b.Len() > 0 {
				b.WriteByte(' ')
				lastSpace = true
			}
			continue
		}
		if r < 0x20 || r == 0x7f {
			continue
		}
		b.WriteRune(r)
		lastSpace = false
	}
	return truncateRunes(strings.TrimSpace(b.String()), maxRunes)
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return s
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	if maxRunes == 1 {
		return "…"
	}
	return string(runes[:maxRunes-1]) + "…"
}

func printFollowUsage(w io.Writer) {
	fmt.Fprint(w, `nerv-board follow — 单 Agent 实时活动流跟看工具

用法:
  nerv-board follow --swarm <id> --agent <name> [选项]

选项:
  --swarm <id>        目标蜂群 ID（必填）
  --agent <name>      目标成员名称（必填）
  --addr <url>        nerv-swarm HTTP 服务地址（默认 NERV_SWARM_ADDR → serve.addr → http://127.0.0.1:7620）
  --token <token>     可选 Bearer 访问令牌（默认读取 NERV_SWARM_TOKEN）
  --tail <n>          首次连接回放的历史 Trace 条数（默认 100）
  --osc-status <mode> OSC 7501 终端状态输出: auto（默认，仅 TTY 输出）| on | off
  -h, --help          显示本帮助信息
`)
}
