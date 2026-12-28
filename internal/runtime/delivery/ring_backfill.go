package delivery

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	holderv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/holder/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
)

const (
	ringSegPrefix = "ring-"
	ringSegSuffix = ".seg"
)

// BackfillActivitiesFromHolderRing 在 runtime_agent_activities 为空时，从存活/遗留 holder 的 ring/*.seg
// 离线解析历史 JSONL 协议帧并聚合为可读活动条目回填至 local-state.db（让重启升级后的老 Agent 点开立即可见历史）。
func (r *Runner) BackfillActivitiesFromHolderRing(ctx context.Context, rec *AgentRecord, stateDirHint string) (int, error) {
	if rec == nil || rec.Agent == nil || rec.Agent.GetAgentId() == "" {
		return 0, nil
	}
	agentID := rec.Agent.GetAgentId()

	// 若已有持久化活动记录，跳过冷启动回捞避免重复写入。
	var existingCount int
	if err := r.scoped.ReadTx(ctx, func(tx *localstore.ScopedTx) error {
		row, err := tx.QueryRow(ctx, "SELECT COUNT(1) FROM runtime_agent_activities WHERE agent_id = ?", agentID)
		if err != nil {
			return err
		}
		return row.Scan(&existingCount)
	}); err != nil {
		return 0, err
	}
	if existingCount > 0 {
		return 0, nil
	}

	ringDir := r.resolveHolderRingDir(ctx, rec, stateDirHint)
	if ringDir == "" {
		return 0, nil
	}
	items, err := ParseHolderRingActivities(ringDir, agentID, rec.DriverName)
	if err != nil || len(items) == 0 {
		return 0, err
	}
	if len(items) > MaxAgentActivities {
		items = items[len(items)-MaxAgentActivities:]
	}
	nowNs := r.now().UnixNano()
	if err := r.scoped.ControlTx(ctx, func(tx *localstore.ScopedTx) error {
		// 并发兜底：写事务内复核仍为空再批量回填。
		var cur int
		row, err := tx.QueryRow(ctx, "SELECT COUNT(1) FROM runtime_agent_activities WHERE agent_id = ?", agentID)
		if err != nil {
			return err
		}
		if err := row.Scan(&cur); err != nil {
			return err
		}
		if cur > 0 {
			return nil
		}
		return appendActivitiesTx(ctx, tx, agentID, items, nowNs)
	}); err != nil {
		return 0, err
	}
	return len(items), nil
}

func (r *Runner) resolveHolderRingDir(ctx context.Context, rec *AgentRecord, stateDirHint string) string {
	var candidates []string
	if strings.TrimSpace(stateDirHint) != "" {
		candidates = append(candidates, filepath.Join(strings.TrimSpace(stateDirHint), "ring"))
	}
	uds := strings.TrimSpace(rec.HolderUDS)
	if uds == "" {
		uds = strings.TrimSpace(rec.Handle.HolderUDS)
	}
	if uds != "" {
		candidates = append(candidates, filepath.Join(filepath.Dir(uds), "ring"))
	}
	if rec.DriverName != "" {
		if drv, err := r.resolveDriver(rec.DriverName); err == nil {
			if inspector, ok := drv.(spi.HolderInspector); ok {
				if info, iErr := inspector.InspectHolder(ctx, rec.Handle); iErr == nil && strings.TrimSpace(info.StateDir) != "" {
					candidates = append(candidates, filepath.Join(strings.TrimSpace(info.StateDir), "ring"))
				}
			}
		}
	}
	for _, dir := range candidates {
		if hasRingSegments(dir) {
			return dir
		}
	}
	return ""
}

func hasRingSegments(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		if !e.IsDir() && strings.HasPrefix(e.Name(), ringSegPrefix) && strings.HasSuffix(e.Name(), ringSegSuffix) {
			return true
		}
	}
	return false
}

// ParseHolderRingActivities 按段序读取 holder/ring/ring-*.seg 长度前缀帧并聚合出结构化活动条目。
func ParseHolderRingActivities(ringDir, agentID, driverName string) ([]*nervv1alpha1.AgentActivityItem, error) {
	entries, err := os.ReadDir(ringDir)
	if err != nil {
		return nil, err
	}
	var segIDs []uint64
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !strings.HasPrefix(name, ringSegPrefix) || !strings.HasSuffix(name, ringSegSuffix) {
			continue
		}
		numStr := strings.TrimSuffix(strings.TrimPrefix(name, ringSegPrefix), ringSegSuffix)
		if id, convErr := strconv.ParseUint(numStr, 10, 64); convErr == nil {
			segIDs = append(segIDs, id)
		}
	}
	if len(segIDs) == 0 {
		return nil, nil
	}
	sort.Slice(segIDs, func(i, j int) bool { return segIDs[i] < segIDs[j] })

	p := newRingActivityParser(agentID, driverName)
	for _, id := range segIDs {
		path := filepath.Join(ringDir, fmt.Sprintf("%s%06d%s", ringSegPrefix, id, ringSegSuffix))
		if err := readRingSegmentFrames(path, p.consumeFrame); err != nil {
			return nil, err
		}
	}
	p.flushAll()
	return p.items, nil
}

func readRingSegmentFrames(path string, fn func(*holderv1.DownstreamEventFrame)) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	for {
		var hdr [4]byte
		if _, err := io.ReadFull(f, hdr[:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil
			}
			return err
		}
		sz := binary.BigEndian.Uint32(hdr[:])
		if sz == 0 || sz > 32*1024*1024 {
			return nil
		}
		raw := make([]byte, sz)
		if _, err := io.ReadFull(f, raw); err != nil {
			return nil
		}
		var frame holderv1.DownstreamEventFrame
		if proto.Unmarshal(raw, &frame) != nil {
			continue
		}
		fn(&frame)
	}
}

type ringActivityParser struct {
	agentID        string
	driverName     string
	mainThreadID   string
	activeTurnID   string
	turnEmittedTxt bool
	reasoningItems map[string]bool
	userMsgItems   map[string]bool

	reasoningBuf strings.Builder
	reasoningAt  int64
	outputBuf    strings.Builder
	outputAt     int64
	ptyBuf       strings.Builder
	ptyAt        int64

	items []*nervv1alpha1.AgentActivityItem
}

func newRingActivityParser(agentID, driverName string) *ringActivityParser {
	return &ringActivityParser{
		agentID:        agentID,
		driverName:     strings.ToLower(strings.TrimSpace(driverName)),
		reasoningItems: make(map[string]bool),
		userMsgItems:   make(map[string]bool),
	}
}

func (p *ringActivityParser) consumeFrame(frame *holderv1.DownstreamEventFrame) {
	raw := bytes.TrimSpace(frame.GetPayload())
	if len(raw) == 0 || raw[0] != '{' {
		return
	}
	ts := frame.GetRecordedAtUnixNs()

	var env struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
		Params json.RawMessage `json:"params"`
		Result json.RawMessage `json:"result"`
		Type   string          `json:"type"`
	}
	if json.Unmarshal(raw, &env) != nil {
		return
	}

	// 1. 捕获 Codex thread/start|thread/resume 响应中的主线程 ID，确保回捞同样隔离内部子代理线程。
	if env.Method == "" && len(env.Result) > 0 {
		var res struct {
			Thread struct {
				ID string `json:"id"`
			} `json:"thread"`
		}
		if json.Unmarshal(env.Result, &res) == nil && strings.TrimSpace(res.Thread.ID) != "" {
			p.mainThreadID = strings.TrimSpace(res.Thread.ID)
		}
		return
	}

	// 2. JSON-RPC 通知路径（Codex / ACP）
	if env.Method != "" {
		if env.Method == "session/update" {
			p.consumeACPUpdate(env.Params, ts)
			return
		}
		p.consumeCodexNotif(env.Method, env.Params, ts)
		return
	}

	// 3. SDK / Claude stream-json 路径
	if env.Type != "" {
		p.consumeTypedFrame(env.Type, raw, ts)
	}
}

func (p *ringActivityParser) matchesCodexMainThread(params json.RawMessage) bool {
	var th struct {
		ThreadID      string `json:"threadId"`
		ThreadIDSnake string `json:"thread_id"`
	}
	_ = json.Unmarshal(params, &th)
	tid := strings.TrimSpace(th.ThreadID)
	if tid == "" {
		tid = strings.TrimSpace(th.ThreadIDSnake)
	}
	if tid == "" {
		return true
	}
	if p.mainThreadID == "" {
		p.mainThreadID = tid
		return true
	}
	return tid == p.mainThreadID
}

func (p *ringActivityParser) consumeCodexNotif(method string, params json.RawMessage, ts int64) {
	if !p.matchesCodexMainThread(params) {
		return
	}
	switch method {
	case "turn/started":
		var tp struct {
			Turn struct {
				ID string `json:"id"`
			} `json:"turn"`
		}
		if json.Unmarshal(params, &tp) == nil && tp.Turn.ID != "" {
			p.flushAll()
			p.activeTurnID = tp.Turn.ID
			p.turnEmittedTxt = false
			p.appendItem(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TURN_START, "开始回合", "回合 "+tp.Turn.ID+" 已启动", "", "running", ts)
		}

	case "turn/completed":
		var tp struct {
			Turn struct {
				ID     string          `json:"id"`
				Status string          `json:"status"`
				Error  json.RawMessage `json:"error"`
			} `json:"turn"`
		}
		if json.Unmarshal(params, &tp) != nil {
			return
		}
		if tp.Turn.ID != "" {
			p.activeTurnID = tp.Turn.ID
		}
		p.flushAll()
		st := strings.ToLower(strings.TrimSpace(tp.Turn.Status))
		actStatus := "ok"
		if st == "failed" || st == "error" {
			actStatus = "error"
			errTxt := extractRingError(tp.Turn.Error)
			if errTxt != "" {
				p.appendItem(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_ERROR, "回合失败", truncateActivityUTF8(errTxt, 240), errTxt, "error", ts)
			}
		} else if st == "interrupted" || st == "cancelled" || st == "canceled" {
			actStatus = "aborted"
		}
		p.appendItem(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TURN_END, "回合结束", fmt.Sprintf("回合 %s (%s)", p.activeTurnID, actStatus), "", actStatus, ts)
		p.turnEmittedTxt = false

	case "item/agentMessage/delta":
		if delta := extractRingTextDelta(params); delta != "" {
			p.turnEmittedTxt = true
			p.flushReasoning()
			p.flushPty()
			if p.outputAt == 0 {
				p.outputAt = ts
			}
			appendBoundedUTF8(&p.outputBuf, delta, maxActivityDetailBytes)
			if p.outputBuf.Len() >= activityDeltaFlushThreshold {
				p.flushOutput()
			}
		}

	case "item/reasoning/textDelta", "item/reasoning/summaryTextDelta":
		var meta struct {
			ItemID string `json:"itemId"`
		}
		if json.Unmarshal(params, &meta) == nil && meta.ItemID != "" {
			p.reasoningItems[meta.ItemID] = true
		}
		if delta := extractRingTextDelta(params); delta != "" {
			p.flushOutput()
			p.flushPty()
			if p.reasoningAt == 0 {
				p.reasoningAt = ts
			}
			appendBoundedUTF8(&p.reasoningBuf, delta, maxActivityDetailBytes)
			if p.reasoningBuf.Len() >= activityDeltaFlushThreshold {
				p.flushReasoning()
			}
		}

	case "item/commandExecution/outputDelta":
		if delta := extractRingTextDelta(params); delta != "" {
			if p.ptyAt == 0 {
				p.ptyAt = ts
			}
			appendBoundedUTF8(&p.ptyBuf, delta, maxActivityDetailBytes)
		}

	case "item/started":
		p.consumeCodexItem(params, false, ts)

	case "item/completed":
		p.consumeCodexItem(params, true, ts)

	case "error":
		var ep struct {
			Error   json.RawMessage `json:"error"`
			Message string          `json:"message"`
		}
		if json.Unmarshal(params, &ep) == nil {
			msg := extractRingError(ep.Error)
			if msg == "" {
				msg = strings.TrimSpace(ep.Message)
			}
			if msg != "" {
				p.flushAll()
				p.appendItem(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_ERROR, "执行错误", truncateActivityUTF8(msg, 240), msg, "error", ts)
			}
		}
	}
}

type ringCodexItem struct {
	ID               string          `json:"id"`
	Type             string          `json:"type"`
	Status           string          `json:"status"`
	Text             string          `json:"text"`
	Server           string          `json:"server"`
	Tool             string          `json:"tool"`
	Name             string          `json:"name"`
	CallID           string          `json:"call_id"`
	CallIDCamel      string          `json:"callId"`
	Action           string          `json:"action"`
	Query            string          `json:"query"`
	Prompt           string          `json:"prompt"`
	Message          string          `json:"message"`
	Input            json.RawMessage `json:"input"`
	Arguments        json.RawMessage `json:"arguments"`
	Result           json.RawMessage `json:"result"`
	ContentItems     json.RawMessage `json:"contentItems"`
	Success          *bool           `json:"success"`
	Error            json.RawMessage `json:"error"`
	Command          json.RawMessage `json:"command"`
	Cwd              string          `json:"cwd"`
	ExitCode         *int            `json:"exitCode"`
	AggregatedOutput string          `json:"aggregatedOutput"`
	Output           json.RawMessage `json:"output"`
	Stdout           string          `json:"stdout"`
	Stderr           string          `json:"stderr"`
	DurationMs       int64           `json:"durationMs"`
	Summary          json.RawMessage `json:"summary"`
	Content          json.RawMessage `json:"content"`
	Changes          []struct {
		Path string          `json:"path"`
		Kind json.RawMessage `json:"kind"`
		Diff string          `json:"diff"`
	} `json:"changes"`
}

func formatFirstCallSourceRef(ids ...string) string {
	for _, id := range ids {
		if ref := formatCallSourceRef(id); ref != "" {
			return ref
		}
	}
	return ""
}

func mapRingCodexStatus(raw string, failed bool) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "failed", "error":
		return "error"
	case "declined", "cancelled", "canceled", "interrupted", "aborted":
		return "aborted"
	case "inprogress", "in_progress", "running", "pending":
		return "running"
	}
	if failed {
		return "error"
	}
	return "ok"
}

func (p *ringActivityParser) consumeCodexItem(params json.RawMessage, completed bool, ts int64) {
	var wp struct {
		TurnID string        `json:"turnId"`
		Item   ringCodexItem `json:"item"`
	}
	if json.Unmarshal(params, &wp) != nil || wp.Item.Type == "" {
		return
	}
	if wp.TurnID != "" {
		p.activeTurnID = wp.TurnID
	}
	it := wp.Item
	callRef := formatFirstCallSourceRef(it.CallID, it.CallIDCamel, it.ID)
	switch it.Type {
	case "agentMessage":
		if completed && it.Text != "" && !p.turnEmittedTxt {
			p.turnEmittedTxt = true
			p.flushReasoning()
			p.flushPty()
			p.appendItem(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_OUTPUT, "助手输出", truncateActivityUTF8(singleLineActivity(it.Text), 240), it.Text, "ok", ts)
		}

	case "userMessage":
		txt := extractRingTextList(it.Content, it.Text)
		if txt == "" || (it.ID != "" && p.userMsgItems[it.ID]) {
			return
		}
		if it.ID != "" {
			p.userMsgItems[it.ID] = true
		}
		p.flushAll()
		clean := stripNervMessageHeader(txt)
		p.appendItem(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TASK_RECEIVED, "收到任务", truncateActivityUTF8(singleLineActivity(clean), 240), clean, "ok", ts)

	case "reasoning":
		txt := extractRingTextList(it.Summary, "")
		if txt == "" {
			txt = extractRingTextList(it.Content, it.Text)
		}
		if txt == "" || (it.ID != "" && p.reasoningItems[it.ID]) {
			return
		}
		if it.ID != "" {
			p.reasoningItems[it.ID] = true
		}
		p.flushOutput()
		p.flushPty()
		p.appendItem(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_REASONING, "思考推理", truncateActivityUTF8(singleLineActivity(txt), 240), txt, "ok", ts)

	case "mcpToolCall":
		p.flushAll()
		name := strings.TrimSpace(it.Tool)
		if strings.TrimSpace(it.Server) != "" && name != "" {
			name = strings.TrimSpace(it.Server) + "." + name
		}
		if name == "" {
			name = "mcp_tool"
		}
		if !completed {
			args := strings.TrimSpace(string(it.Arguments))
			p.appendItemWithRef(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL, name, "调用 "+name, args, "running", callRef, ts)
			return
		}
		errTxt := extractRingError(it.Error)
		st := mapRingCodexStatus(it.Status, errTxt != "")
		detail := extractRingMCPResult(it.Result)
		if errTxt != "" {
			detail = errTxt
		}
		summary := fmt.Sprintf("工具 %s (%s)", name, st)
		if detail != "" {
			summary = fmt.Sprintf("%s -> %s", name, truncateActivityUTF8(singleLineActivity(detail), 180))
		}
		p.appendItemWithRef(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT, name, summary, detail, st, callRef, ts)

	case "custom_tool_call", "customToolCall", "dynamicToolCall", "dynamic_tool_call", "function_call", "functionCall":
		p.consumeCodexGenericToolItem(it, completed, callRef, "", ts)

	case "subAgentActivity", "sub_agent_activity", "collabAgentToolCall", "collabToolCall":
		p.consumeCodexGenericToolItem(it, completed, callRef, "subagent", ts)

	case "sleep":
		p.consumeCodexSleepItem(it, completed, callRef, ts)

	case "commandExecution":
		cmd := extractRingCommand(it.Command)
		title := truncateActivityUTF8(cmd, 120)
		if title == "" {
			title = "执行命令"
		}
		if !completed {
			p.flushAll()
			p.appendItemWithRef(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND, title, "执行命令: "+truncateActivityUTF8(cmd, 180), cmd, "running", callRef, ts)
			return
		}
		p.flushReasoning()
		p.flushOutput()
		out := strings.TrimSpace(it.AggregatedOutput)
		if out == "" {
			out = extractRingRawText(it.Output)
		}
		if out == "" {
			out = strings.TrimSpace(strings.TrimSpace(it.Stdout) + "\n" + strings.TrimSpace(it.Stderr))
		}
		if out == "" && p.ptyBuf.Len() > 0 {
			out = strings.TrimSpace(p.ptyBuf.String())
		}
		p.ptyBuf.Reset()
		p.ptyAt = 0

		st := "ok"
		exitLabel := "ok"
		if it.ExitCode != nil {
			exitLabel = fmt.Sprintf("exit=%d", *it.ExitCode)
			if *it.ExitCode != 0 {
				st = "error"
			}
		}
		switch strings.ToLower(strings.TrimSpace(it.Status)) {
		case "failed", "error":
			st = "error"
			if it.ExitCode == nil {
				exitLabel = "error"
			}
		case "declined", "cancelled", "canceled", "interrupted", "aborted":
			st = "aborted"
			if it.ExitCode == nil {
				exitLabel = "aborted"
			}
		}
		detail := out
		if cmd != "" && out != "" {
			detail = "$ " + cmd + "\n" + out
		} else if cmd != "" {
			detail = "$ " + cmd
		}
		p.appendItemWithRef(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND, title, fmt.Sprintf("命令结束 (%s): %s", exitLabel, truncateActivityUTF8(cmd, 160)), detail, st, callRef, ts)

	case "fileChange":
		if !completed && len(it.Changes) == 0 {
			return
		}
		p.flushAll()
		var paths, diffs []string
		for _, ch := range it.Changes {
			if ch.Path != "" {
				paths = append(paths, ch.Path)
			}
			if ch.Diff != "" {
				diffs = append(diffs, ch.Diff)
			}
		}
		title := "文件变更"
		if len(paths) > 0 {
			title = truncateActivityUTF8(strings.Join(paths, ", "), 120)
		}
		st := "running"
		if completed {
			st = mapRingCodexStatus(it.Status, extractRingError(it.Error) != "")
		}
		p.appendItemWithRef(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_FILE_CHANGE, title, "修改文件: "+title, strings.Join(diffs, "\n"), st, callRef, ts)
	}
}

func (p *ringActivityParser) consumeCodexGenericToolItem(it ringCodexItem, completed bool, callRef, fallbackTitle string, ts int64) {
	p.flushAll()
	toolName := strings.TrimSpace(it.Name)
	if toolName == "" {
		srv := strings.TrimSpace(it.Server)
		tl := strings.TrimSpace(it.Tool)
		if srv != "" && tl != "" {
			toolName = srv + "." + tl
		} else if tl != "" {
			toolName = tl
		} else if srv != "" {
			toolName = srv
		}
	}
	if toolName == "" {
		toolName = strings.TrimSpace(it.Action)
	}
	if toolName == "" {
		toolName = fallbackTitle
	}
	if toolName == "" {
		toolName = strings.TrimSpace(it.Type)
	}

	if !completed {
		argsText := extractRingToolInput(it)
		summary := "调用工具 " + toolName
		if argsText != "" && argsText != "{}" {
			summary = fmt.Sprintf("调用 %s(%s)", toolName, truncateActivityUTF8(singleLineActivity(argsText), 180))
		}
		p.appendItemWithRef(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL, toolName, summary, argsText, "running", callRef, ts)
		return
	}

	errTxt := extractRingError(it.Error)
	st := mapRingCodexStatus(it.Status, errTxt != "" || (it.Success != nil && !*it.Success))
	resTxt := extractRingGenericToolResult(it)
	detail := resTxt
	summary := fmt.Sprintf("工具 %s 完成", toolName)
	if st == "error" {
		if errTxt != "" {
			detail = errTxt
		}
		if detail != "" {
			summary = fmt.Sprintf("工具 %s 失败: %s", toolName, truncateActivityUTF8(singleLineActivity(detail), 180))
		} else {
			summary = fmt.Sprintf("工具 %s 失败", toolName)
		}
	} else if st == "aborted" {
		summary = fmt.Sprintf("工具 %s 中止", toolName)
	} else if resTxt != "" {
		summary = fmt.Sprintf("%s -> %s", toolName, truncateActivityUTF8(singleLineActivity(resTxt), 180))
	}
	p.appendItemWithRef(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT, toolName, summary, detail, st, callRef, ts)
}

func (p *ringActivityParser) consumeCodexSleepItem(it ringCodexItem, completed bool, callRef string, ts int64) {
	p.flushAll()
	detail := extractRingToolInput(it)
	if it.DurationMs > 0 && detail == "" {
		detail = fmt.Sprintf("%dms", it.DurationMs)
	}
	if !completed {
		summary := "等待休眠"
		if detail != "" {
			summary = "等待休眠: " + truncateActivityUTF8(singleLineActivity(detail), 160)
		}
		p.appendItemWithRef(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL, "sleep", summary, detail, "running", callRef, ts)
		return
	}
	st := mapRingCodexStatus(it.Status, extractRingError(it.Error) != "")
	summary := fmt.Sprintf("等待休眠结束 (%s)", st)
	if it.DurationMs > 0 {
		summary = fmt.Sprintf("等待休眠结束 (%s, %dms)", st, it.DurationMs)
	}
	p.appendItemWithRef(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT, "sleep", summary, detail, st, callRef, ts)
}

func (p *ringActivityParser) consumeACPUpdate(params json.RawMessage, ts int64) {
	var ap struct {
		Update struct {
			SessionUpdate string `json:"sessionUpdate"`
			Title         string `json:"title"`
			ToolCallID    string `json:"toolCallId"`
			Status        string `json:"status"`
			Content       struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"update"`
	}
	if json.Unmarshal(params, &ap) != nil {
		return
	}
	switch ap.Update.SessionUpdate {
	case "agent_message_chunk":
		if ap.Update.Content.Text != "" {
			p.flushReasoning()
			p.flushPty()
			if p.outputAt == 0 {
				p.outputAt = ts
			}
			appendBoundedUTF8(&p.outputBuf, ap.Update.Content.Text, maxActivityDetailBytes)
		}
	case "agent_thought_chunk":
		if ap.Update.Content.Text != "" {
			p.flushOutput()
			if p.reasoningAt == 0 {
				p.reasoningAt = ts
			}
			appendBoundedUTF8(&p.reasoningBuf, ap.Update.Content.Text, maxActivityDetailBytes)
		}
	case "tool_call", "tool_call_update":
		p.flushAll()
		title := strings.TrimSpace(ap.Update.Title)
		if title == "" {
			title = strings.TrimSpace(ap.Update.ToolCallID)
		}
		if title == "" {
			title = "acp_tool"
		}
		kind := nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL
		st := "running"
		if ap.Update.Status == "completed" || ap.Update.Status == "done" {
			kind = nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT
			st = "ok"
		} else if ap.Update.Status == "failed" || ap.Update.Status == "error" {
			kind = nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT
			st = "error"
		}
		p.appendItemWithRef(kind, title, title, string(params), st, formatCallSourceRef(ap.Update.ToolCallID), ts)
	}
}

func (p *ringActivityParser) consumeTypedFrame(typ string, raw []byte, ts int64) {
	switch typ {
	// SDK UpMsg
	case "turn_opened":
		var m struct {
			TurnID string `json:"turn_id"`
		}
		if json.Unmarshal(raw, &m) == nil {
			p.flushAll()
			p.activeTurnID = m.TurnID
			p.appendItem(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TURN_START, "开始回合", "回合 "+m.TurnID+" 已启动", "", "running", ts)
		}
	case "turn_closed":
		var m struct {
			TurnID      string `json:"turn_id"`
			CloseReason string `json:"close_reason"`
			Reason      string `json:"reason"`
		}
		if json.Unmarshal(raw, &m) == nil {
			if m.TurnID != "" {
				p.activeTurnID = m.TurnID
			}
			p.flushAll()
			st := "ok"
			if m.CloseReason != "" && m.CloseReason != "completed" {
				st = "error"
				if m.CloseReason == "aborted" {
					st = "aborted"
				}
			}
			p.appendItem(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TURN_END, "回合结束", "回合 "+p.activeTurnID+" ("+st+")", m.Reason, st, ts)
		}
	case "surface_chunk":
		var m struct {
			TurnID          string `json:"turn_id"`
			ChunkKind       string `json:"chunk_kind"`
			ChunkPayload    string `json:"chunk_payload"`
			ActivityTitle   string `json:"activity_title"`
			ActivitySummary string `json:"activity_summary"`
			ActivityStatus  string `json:"activity_status"`
		}
		if json.Unmarshal(raw, &m) != nil {
			return
		}
		if m.TurnID != "" {
			p.activeTurnID = m.TurnID
		}
		switch m.ChunkKind {
		case "token_delta":
			p.flushReasoning()
			p.flushPty()
			if p.outputAt == 0 {
				p.outputAt = ts
			}
			appendBoundedUTF8(&p.outputBuf, m.ChunkPayload, maxActivityDetailBytes)
		case "reasoning_delta":
			p.flushOutput()
			if p.reasoningAt == 0 {
				p.reasoningAt = ts
			}
			appendBoundedUTF8(&p.reasoningBuf, m.ChunkPayload, maxActivityDetailBytes)
		case "pty_viewport":
			if p.ptyAt == 0 {
				p.ptyAt = ts
			}
			appendBoundedUTF8(&p.ptyBuf, m.ChunkPayload, maxActivityDetailBytes)
		default:
			p.flushAll()
			if it := synthesizeActivityFromChunk(p.agentID, p.activeTurnID, m.ChunkKind, []byte(m.ChunkPayload), time.Unix(0, ts)); it != nil {
				if m.ActivityTitle != "" {
					it.Title = m.ActivityTitle
				}
				if m.ActivitySummary != "" {
					it.Summary = m.ActivitySummary
				}
				if m.ActivityStatus != "" {
					it.Status = m.ActivityStatus
				}
				p.items = append(p.items, it)
			}
		}

	// Claude stream-json
	case "stream_event":
		var ev struct {
			Event struct {
				Delta struct {
					Type     string `json:"type"`
					Text     string `json:"text"`
					Thinking string `json:"thinking"`
				} `json:"delta"`
			} `json:"event"`
		}
		if json.Unmarshal(raw, &ev) == nil {
			switch ev.Event.Delta.Type {
			case "text_delta":
				if ev.Event.Delta.Text != "" {
					p.flushReasoning()
					if p.outputAt == 0 {
						p.outputAt = ts
					}
					appendBoundedUTF8(&p.outputBuf, ev.Event.Delta.Text, maxActivityDetailBytes)
				}
			case "thinking_delta":
				if ev.Event.Delta.Thinking != "" {
					p.flushOutput()
					if p.reasoningAt == 0 {
						p.reasoningAt = ts
					}
					appendBoundedUTF8(&p.reasoningBuf, ev.Event.Delta.Thinking, maxActivityDetailBytes)
				}
			}
		}
	case "assistant":
		var frame struct {
			Message struct {
				Content []struct {
					Type      string          `json:"type"`
					ID        string          `json:"id"`
					ToolUseID string          `json:"tool_use_id"`
					Name      string          `json:"name"`
					Text      string          `json:"text"`
					Thinking  string          `json:"thinking"`
					Input     json.RawMessage `json:"input"`
					Content   json.RawMessage `json:"content"`
					IsError   bool            `json:"is_error"`
				} `json:"content"`
			} `json:"message"`
		}
		if json.Unmarshal(raw, &frame) == nil {
			for _, b := range frame.Message.Content {
				switch b.Type {
				case "tool_use":
					p.flushAll()
					kind := nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL
					switch strings.ToLower(strings.TrimSpace(b.Name)) {
					case "bash", "shell", "command":
						kind = nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND
					case "edit", "write", "multiedit", "notebookedit":
						kind = nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_FILE_CHANGE
					}
					p.appendItemWithRef(kind, b.Name, "调用 "+b.Name, string(b.Input), "running", formatCallSourceRef(b.ID), ts)
				case "tool_result":
					p.flushAll()
					p.appendClaudeToolResult(b.ToolUseID, b.Content, b.IsError, ts)
				case "thinking":
					if b.Thinking != "" && p.reasoningBuf.Len() == 0 {
						p.appendItem(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_REASONING, "思考推理", truncateActivityUTF8(singleLineActivity(b.Thinking), 240), b.Thinking, "ok", ts)
					}
				case "text":
					if b.Text != "" && p.outputBuf.Len() == 0 {
						p.appendItem(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_OUTPUT, "助手输出", truncateActivityUTF8(singleLineActivity(b.Text), 240), b.Text, "ok", ts)
					}
				}
			}
		}
	case "user":
		var frame struct {
			Message struct {
				Content []struct {
					Type      string          `json:"type"`
					ToolUseID string          `json:"tool_use_id"`
					Content   json.RawMessage `json:"content"`
					IsError   bool            `json:"is_error"`
				} `json:"content"`
			} `json:"message"`
		}
		if json.Unmarshal(raw, &frame) == nil {
			for _, b := range frame.Message.Content {
				if b.Type != "tool_result" {
					continue
				}
				p.flushAll()
				p.appendClaudeToolResult(b.ToolUseID, b.Content, b.IsError, ts)
			}
		}
	case "result":
		p.flushAll()
		var rf struct {
			Subtype string   `json:"subtype"`
			IsError bool     `json:"is_error"`
			Errors  []string `json:"errors"`
		}
		if json.Unmarshal(raw, &rf) == nil {
			st := "ok"
			if rf.IsError {
				st = "error"
				if len(rf.Errors) > 0 {
					msg := strings.Join(rf.Errors, "; ")
					p.appendItem(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_ERROR, "执行错误", truncateActivityUTF8(msg, 240), msg, "error", ts)
				}
			}
			p.appendItem(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TURN_END, "回合结束", "结果: "+rf.Subtype, "", st, ts)
		}
	}
}

func (p *ringActivityParser) appendItem(kind nervv1alpha1.AgentActivityKind, title, summary, detail, status string, ts int64) {
	p.appendItemWithRef(kind, title, summary, detail, status, "", ts)
}

func (p *ringActivityParser) appendItemWithRef(kind nervv1alpha1.AgentActivityKind, title, summary, detail, status, sourceRef string, ts int64) {
	p.items = append(p.items, &nervv1alpha1.AgentActivityItem{
		AgentId:         p.agentID,
		TurnId:          p.activeTurnID,
		Kind:            kind,
		Title:           title,
		Summary:         summary,
		Detail:          detail,
		Status:          status,
		SourceRef:       sourceRef,
		CreatedAtUnixNs: ts,
	})
}

func (p *ringActivityParser) flushReasoning() {
	if p.reasoningBuf.Len() == 0 {
		return
	}
	txt := strings.TrimSpace(p.reasoningBuf.String())
	ts := p.reasoningAt
	p.reasoningBuf.Reset()
	p.reasoningAt = 0
	if txt != "" {
		p.appendItem(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_REASONING, "思考推理", truncateActivityUTF8(singleLineActivity(txt), 240), txt, "ok", ts)
	}
}

func (p *ringActivityParser) flushPty() {
	if p.ptyBuf.Len() == 0 {
		return
	}
	txt := strings.TrimSpace(p.ptyBuf.String())
	ts := p.ptyAt
	p.ptyBuf.Reset()
	p.ptyAt = 0
	if txt != "" {
		p.appendItem(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_COMMAND, "终端输出", truncateActivityUTF8(singleLineActivity(txt), 240), txt, "ok", ts)
	}
}

func (p *ringActivityParser) flushOutput() {
	if p.outputBuf.Len() == 0 {
		return
	}
	txt := strings.TrimSpace(p.outputBuf.String())
	ts := p.outputAt
	p.outputBuf.Reset()
	p.outputAt = 0
	if txt != "" {
		p.appendItem(nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_OUTPUT, "助手输出", truncateActivityUTF8(singleLineActivity(txt), 240), txt, "ok", ts)
	}
}

func (p *ringActivityParser) flushAll() {
	p.flushReasoning()
	p.flushPty()
	p.flushOutput()
}

func extractRingTextDelta(raw json.RawMessage) string {
	var obj struct {
		Delta  string `json:"delta"`
		Text   string `json:"text"`
		Output string `json:"output"`
	}
	if json.Unmarshal(raw, &obj) == nil {
		if obj.Delta != "" {
			return obj.Delta
		}
		if obj.Text != "" {
			return obj.Text
		}
		if obj.Output != "" {
			return obj.Output
		}
	}
	return ""
}

func extractRingCommand(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return ""
	}
	var asStr string
	if json.Unmarshal(trimmed, &asStr) == nil {
		return strings.TrimSpace(asStr)
	}
	var asList []string
	if json.Unmarshal(trimmed, &asList) == nil {
		return strings.TrimSpace(strings.Join(asList, " "))
	}
	return strings.TrimSpace(string(trimmed))
}

func extractRingError(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" || string(trimmed) == "{}" {
		return ""
	}
	var asStr string
	if json.Unmarshal(trimmed, &asStr) == nil {
		return strings.TrimSpace(asStr)
	}
	var obj struct {
		Message           string `json:"message"`
		Error             string `json:"error"`
		AdditionalDetails string `json:"additionalDetails"`
	}
	if json.Unmarshal(trimmed, &obj) == nil {
		msg := strings.TrimSpace(obj.Message)
		if msg == "" {
			msg = strings.TrimSpace(obj.Error)
		}
		if extra := strings.TrimSpace(obj.AdditionalDetails); extra != "" && msg != "" {
			return msg + " (" + extra + ")"
		}
		if msg != "" {
			return msg
		}
	}
	return string(trimmed)
}

func (p *ringActivityParser) appendClaudeToolResult(toolUseID string, content json.RawMessage, isError bool, ts int64) {
	outText := extractRingMCPResult(content)
	status := "ok"
	if isError {
		status = "error"
	}
	title := "工具结果"
	if id := strings.TrimSpace(toolUseID); id != "" {
		title = "工具结果 " + id
	}
	summary := truncateActivityUTF8(singleLineActivity(outText), 200)
	if summary == "" {
		if isError {
			summary = "工具调用返回错误"
		} else {
			summary = "工具调用完成"
		}
	}
	p.appendItemWithRef(
		nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT,
		title, summary, outText, status, formatCallSourceRef(toolUseID), ts,
	)
}

func extractRingRawText(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return ""
	}
	var asStr string
	if json.Unmarshal(trimmed, &asStr) == nil {
		return strings.TrimSpace(asStr)
	}
	return string(trimmed)
}

func extractRingToolInput(it ringCodexItem) string {
	for _, raw := range []json.RawMessage{it.Arguments, it.Input} {
		if t := extractRingRawText(raw); t != "" {
			return t
		}
	}
	for _, s := range []string{it.Prompt, it.Message, it.Query, it.Text} {
		if t := strings.TrimSpace(s); t != "" {
			return t
		}
	}
	return ""
}

func extractRingGenericToolResult(it ringCodexItem) string {
	for _, raw := range []json.RawMessage{it.Result, it.ContentItems, it.Output, it.Content} {
		if t := extractRingMCPResult(raw); t != "" {
			return t
		}
	}
	return strings.TrimSpace(it.Text)
}

func extractRingMCPResult(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return ""
	}
	var asStr string
	if json.Unmarshal(trimmed, &asStr) == nil {
		return strings.TrimSpace(asStr)
	}
	if listText := extractRingTextList(trimmed, ""); listText != "" {
		return listText
	}
	var obj struct {
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
		Text string `json:"text"`
	}
	if json.Unmarshal(trimmed, &obj) == nil {
		var parts []string
		for _, c := range obj.Content {
			if t := strings.TrimSpace(c.Text); t != "" {
				parts = append(parts, t)
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, "\n")
		}
		if t := strings.TrimSpace(obj.Text); t != "" {
			return t
		}
	}
	return string(trimmed)
}

func extractRingTextList(raw json.RawMessage, fallback string) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) > 0 && string(trimmed) != "null" {
		var asStr string
		if json.Unmarshal(trimmed, &asStr) == nil && strings.TrimSpace(asStr) != "" {
			return strings.TrimSpace(asStr)
		}
		var arr []json.RawMessage
		if json.Unmarshal(trimmed, &arr) == nil {
			var parts []string
			for _, elem := range arr {
				var s string
				if json.Unmarshal(elem, &s) == nil {
					if t := strings.TrimSpace(s); t != "" {
						parts = append(parts, t)
					}
					continue
				}
				var obj struct {
					Text string `json:"text"`
				}
				if json.Unmarshal(elem, &obj) == nil {
					if t := strings.TrimSpace(obj.Text); t != "" {
						parts = append(parts, t)
					}
				}
			}
			if len(parts) > 0 {
				return strings.Join(parts, "\n")
			}
		}
	}
	return strings.TrimSpace(fallback)
}
