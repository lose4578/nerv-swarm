package launcher

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

type acpConfigOpt struct {
	ID           string `json:"id"`
	CurrentValue string `json:"currentValue"`
}

type acpToolCallState struct {
	name       string
	emitted    bool
	hasArgs    bool
	emittedErr bool
}

// runAntigravityTurn 纯标准库极薄单回合/续聊 ACP 客户端：
// 隔离 --gemini-dir + 只读复制 OAuth 凭据，清理 ANTIGRAVITY_* 与 plugin_cli_shims，零权限代理与沙盒拦截。
func runAntigravityTurn(ctx context.Context, s *managedSession, in turnExecInput) error {
	isoDir := filepath.Join(in.tempDir, "gemini-dir")
	if err := os.MkdirAll(isoDir, 0o700); err != nil {
		return fmt.Errorf("创建隔离 gemini-dir 失败: %w", err)
	}
	seedAntigravityOAuthCreds(isoDir, lookupEnvValue(in.env, "HOME"))

	cmd := exec.Command(in.binary, "acp", "--stdio", "--process-per-session", "--gemini-dir", isoDir, "--dangerously-skip-permissions")
	cmd.Dir, cmd.Env = in.workDir, stripAntigravityEnv(in.env)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return fmt.Errorf("创建 agy stdin 管道失败: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return fmt.Errorf("创建 agy stdout 管道失败: %w", err)
	}
	stderrBuf := limitedBuffer{max: defaultMaxStderrBytes}
	cmd.Stderr = &stderrBuf

	waitFn, pid, doneCh, err := startTrackedCommand(ctx, cmd, s.bindProc)
	if err != nil {
		_ = stdin.Close()
		return fmt.Errorf("启动 agy acp 失败: %w", err)
	}
	defer func() {
		_ = stdin.Close()
		go func() {
			t := time.NewTimer(2 * time.Second)
			defer t.Stop()
			select {
			case <-doneCh:
			case <-t.C:
				terminateProcessGroup(context.Background(), pid, doneCh, 300*time.Millisecond)
			}
		}()
		_ = waitFn()
	}()

	reader := bufio.NewReaderSize(stdout, 64*1024)
	var nextID int64
	sawUsage := false
	toolCalls := make(map[string]*acpToolCallState)
	callRPC := func(method string, params any) (json.RawMessage, error) {
		nextID++
		raw, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": nextID, "method": method, "params": params})
		if err != nil {
			return nil, err
		}
		if _, err := stdin.Write(append(raw, '\n')); err != nil {
			return nil, fmt.Errorf("写入 ACP %s 失败: %w", method, err)
		}
		want := fmt.Sprintf("%d", nextID)
		for {
			line, rErr := readLineBounded(reader, defaultMaxLineBytes)
			if rErr != nil {
				if errors.Is(rErr, io.EOF) {
					return nil, fmt.Errorf("agy acp 连接提前关闭: %s", firstNonEmpty(strings.TrimSpace(stderrBuf.String()), "EOF"))
				}
				return nil, rErr
			}
			var env struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
				Result json.RawMessage `json:"result"`
				Error  *struct {
					Code    int    `json:"code"`
					Message string `json:"message"`
				} `json:"error"`
			}
			if json.Unmarshal(line, &env) != nil {
				continue
			}
			if env.Method == "session/update" {
				if handleACPUpdate(s, in.turnID, env.Params, toolCalls) {
					sawUsage = true
				}
				continue
			}
			if env.Method == "" && strings.Trim(strings.TrimSpace(string(env.ID)), `"`) == want {
				if env.Error != nil {
					return nil, fmt.Errorf("ACP %s 错误(%d): %s", method, env.Error.Code, env.Error.Message)
				}
				return env.Result, nil
			}
		}
	}

	if _, err := callRPC("initialize", map[string]any{
		"protocolVersion": 1, "clientCapabilities": map[string]any{},
		"clientInfo": map[string]any{"name": "nerv-launcher", "version": "1.0.0"},
	}); err != nil {
		return err
	}
	mcpServers := []map[string]any{}
	if in.mcpURL != "" {
		mcpServers = append(mcpServers, map[string]any{"type": "http", "name": "nerv_agent", "url": in.mcpURL})
	}
	cwd := in.workDir
	if cwd == "" {
		cwd, _ = os.Getwd()
	}
	var sessRaw json.RawMessage
	if in.sessionID != "" {
		if res, lErr := callRPC("session/load", map[string]any{"sessionId": in.sessionID, "cwd": cwd, "mcpServers": mcpServers}); lErr == nil {
			sessRaw = res
		}
	}
	if sessRaw == nil {
		var nErr error
		if sessRaw, nErr = callRPC("session/new", map[string]any{"cwd": cwd, "mcpServers": mcpServers}); nErr != nil {
			return nErr
		}
	}
	var initRes struct {
		SessionID     string         `json:"sessionId"`
		ConfigOptions []acpConfigOpt `json:"configOptions"`
	}
	_ = json.Unmarshal(sessRaw, &initRes)
	sid := firstNonEmpty(initRes.SessionID, in.sessionID)
	if sid == "" {
		return errors.New("ACP session/new 未返回 sessionId")
	}
	s.setSessionID(sid)

	opts := initRes.ConfigOptions
	for _, o := range opts {
		if o.ID == "model" && in.model == "" && o.CurrentValue != "" {
			s.setObservedModel(o.CurrentValue)
		}
	}
	if in.model != "" {
		res, err := callRPC("session/set_config_option", map[string]any{"sessionId": sid, "configId": "model", "value": in.model})
		if err != nil {
			return err
		}
		var upd struct {
			ConfigOptions []acpConfigOpt `json:"configOptions"`
		}
		if json.Unmarshal(res, &upd) == nil && len(upd.ConfigOptions) > 0 {
			opts = upd.ConfigOptions
		}
	}
	if in.effort != "" && (len(opts) == 0 || slices.ContainsFunc(opts, func(o acpConfigOpt) bool { return o.ID == "thought_level" })) {
		if _, err := callRPC("session/set_config_option", map[string]any{"sessionId": sid, "configId": "thought_level", "value": in.effort}); err != nil {
			return err
		}
	}

	promptRaw, err := callRPC("session/prompt", map[string]any{
		"sessionId": sid, "prompt": []map[string]any{{"type": "text", "text": in.prompt}},
	})
	if err != nil {
		return err
	}
	var res struct {
		StopReason string `json:"stopReason"`
		Error      string `json:"error"`
		Usage      *struct {
			Used              int64    `json:"used"`
			Size              int64    `json:"size"`
			InputTokens       int64    `json:"inputTokens"`
			OutputTokens      int64    `json:"outputTokens"`
			CachedReadTokens  int64    `json:"cachedReadTokens"`
			CachedWriteTokens int64    `json:"cachedWriteTokens"`
			ContextWindow     int64    `json:"contextWindow"`
			TotalCostUSD      *float64 `json:"totalCostUsd"`
			CostUSD           *float64 `json:"costUsd"`
		} `json:"usage"`
	}
	_ = json.Unmarshal(promptRaw, &res)
	if u := res.Usage; u != nil && u.Used >= 0 && u.Size >= 0 && u.InputTokens >= 0 && u.OutputTokens >= 0 && u.CachedReadTokens >= 0 && u.CachedWriteTokens >= 0 {
		if !sawUsage {
			inTok := u.Used
			if inTok == 0 {
				inTok = u.InputTokens + u.CachedReadTokens + u.CachedWriteTokens
			}
			if ctxWin := max(u.Size, u.ContextWindow); inTok > 0 || u.OutputTokens > 0 {
				emitACPContextSnapshot(s, in.turnID, inTok, u.OutputTokens, ctxWin)
			}
		}
		if cost := firstValidCost(u.TotalCostUSD, u.CostUSD); u.InputTokens+u.OutputTokens+u.CachedReadTokens+u.CachedWriteTokens > 0 || cost != nil {
			s.emitUsage(in.turnID, core.RunnerEvent{
				UsageScope: core.UsageScopeTurnTotal, BillableInputTokens: u.InputTokens,
				BillableOutputTokens: u.OutputTokens, CacheReadTokens: u.CachedReadTokens,
				CacheWriteTokens: u.CachedWriteTokens, CostUSD: cost,
			})
		}
	}
	switch strings.ToLower(strings.TrimSpace(res.StopReason)) {
	case "", "end_turn", "stop_sequence", "completed":
		return nil
	default:
		return fmt.Errorf("ACP 回合未正常完成: %s", firstNonEmpty(res.Error, "stopReason="+res.StopReason))
	}
}

// seedAntigravityOAuthCreds 仅只读复制 ~/.gemini/antigravity-cli/antigravity-oauth-token* 至隔离目录（0600），绝不触碰 ~/.gemini/config/。
func seedAntigravityOAuthCreds(isoDir, homeOverride string) {
	home := strings.TrimSpace(homeOverride)
	if home == "" {
		home, _ = os.UserHomeDir()
	}
	srcDir := filepath.Join(home, ".gemini", "antigravity-cli")
	entries, err := os.ReadDir(srcDir)
	if home == "" || err != nil {
		return
	}
	dstDir := filepath.Join(isoDir, "antigravity-cli")
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasPrefix(entry.Name(), "antigravity-oauth-token") {
			continue
		}
		dst := filepath.Join(dstDir, entry.Name())
		if _, err := os.Stat(dst); err == nil {
			continue
		}
		if data, err := os.ReadFile(filepath.Join(srcDir, entry.Name())); err == nil && os.MkdirAll(dstDir, 0o700) == nil {
			_ = os.WriteFile(dst, data, 0o600)
		}
	}
}

func handleACPUpdate(s *managedSession, turnID string, params json.RawMessage, toolCalls map[string]*acpToolCallState) bool {
	var p struct {
		Update struct {
			SessionUpdate string          `json:"sessionUpdate"`
			ToolCallID    string          `json:"toolCallId"`
			Name          string          `json:"name"`
			Title         string          `json:"title"`
			Kind          string          `json:"kind"`
			Status        string          `json:"status"`
			Used          int64           `json:"used"`
			Size          int64           `json:"size"`
			InputTokens   int64           `json:"inputTokens"`
			OutputTokens  int64           `json:"outputTokens"`
			RawInput      json.RawMessage `json:"rawInput"`
			Args          json.RawMessage `json:"args"`
			RawOutput     json.RawMessage `json:"rawOutput"`
			Content       struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		} `json:"update"`
	}
	if json.Unmarshal(params, &p) != nil {
		return false
	}
	switch p.Update.SessionUpdate {
	case "agent_message_chunk":
		if p.Update.Content.Type == "" || p.Update.Content.Type == "text" {
			s.emitDelta(turnID, p.Update.Content.Text)
		}
	case "tool_call", "tool_call_update":
		u := p.Update
		callID := strings.TrimSpace(u.ToolCallID)
		var st *acpToolCallState
		if callID != "" && toolCalls != nil {
			st = toolCalls[callID]
			if st == nil {
				st = &acpToolCallState{}
				toolCalls[callID] = st
			}
		}
		prevName := ""
		if st != nil {
			prevName = st.name
		}
		name := firstNonEmpty(u.Name, prevName, u.Title, u.Kind)
		if st != nil && firstNonEmpty(u.Name, prevName, u.Title) != "" {
			st.name = firstNonEmpty(u.Name, prevName, u.Title)
		}
		args := firstNonEmpty(compactToolArgs(u.RawInput), compactToolArgs(u.Args))
		hasRealArgs := args != "" && args != "{}"
		status := strings.ToLower(strings.TrimSpace(u.Status))
		var errStr string
		if status == "failed" || status == "error" {
			errStr = firstNonEmpty(compactToolArgs(u.RawOutput), "tool_call "+status)
		}
		if name == "" {
			if !hasRealArgs && errStr == "" {
				return false
			}
			name = firstNonEmpty(callID, "acp_tool")
		}
		if st != nil {
			if errStr != "" {
				if st.emittedErr {
					return false
				}
				st.emitted, st.emittedErr = true, true
				s.emitToolCall(turnID, name, args, errStr)
				return false
			}
			if (status == "cancelled" || status == "canceled" || status == "aborted") && !st.emitted && !hasRealArgs {
				return false
			}
			if st.emitted && (st.hasArgs || !hasRealArgs) {
				return false
			}
			st.emitted = true
			if hasRealArgs {
				st.hasArgs = true
			}
		}
		s.emitToolCall(turnID, name, args, errStr)
	case "usage_update":
		inTok := p.Update.Used
		if inTok == 0 {
			inTok = p.Update.InputTokens
		}
		if inTok >= 0 && p.Update.OutputTokens >= 0 && p.Update.Size >= 0 && (inTok > 0 || p.Update.OutputTokens > 0) {
			emitACPContextSnapshot(s, turnID, inTok, p.Update.OutputTokens, p.Update.Size)
			return true
		}
	}
	return false
}

func emitACPContextSnapshot(s *managedSession, turnID string, inTok, outTok, ctxWin int64) {
	ev := core.RunnerEvent{UsageScope: core.UsageScopeContextSnapshot, InputTokens: inTok, OutputTokens: outTok, ContextWindow: ctxWin}
	if ctxWin > 0 && inTok > 0 {
		r := min(float64(inTok)/float64(ctxWin), 1.0)
		ev.FillRatio = &r
	}
	s.emitUsage(turnID, ev)
}
