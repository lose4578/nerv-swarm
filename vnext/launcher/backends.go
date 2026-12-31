package launcher

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"

	"github.com/lose4578/nerv-swarm/vnext/core"
)

const (
	defaultMaxLineBytes   = 16 * 1024 * 1024
	defaultMaxOutputBytes = 32 * 1024 * 1024
	defaultMaxStderrBytes = 64 * 1024
)

type turnExecInput struct {
	turnID, prompt, sessionID, forkFromSession string
	binary, workDir, mcpURL, model, effort     string
	agentName, swarmID, tempDir                string
	env                                        []string
}

type limitedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
	max int
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if rem := b.max - b.buf.Len(); rem > 0 {
		b.buf.Write(p[:min(len(p), rem)])
	}
	return len(p), nil
}

func (b *limitedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// readLineBounded 使用 bufio.Reader 有界读取单行（严禁使用存在 64KB 截断的 bufio.Scanner）。
func readLineBounded(r *bufio.Reader, maxBytes int) ([]byte, error) {
	var line []byte
	for {
		chunk, err := r.ReadSlice('\n')
		if len(chunk) > 0 {
			if len(line)+len(chunk) > maxBytes {
				for errors.Is(err, bufio.ErrBufferFull) {
					_, err = r.ReadSlice('\n')
				}
				return nil, fmt.Errorf("CLI 输出单行超过上限 %d 字节", maxBytes)
			}
			line = append(line, chunk...)
		}
		if err == nil || (errors.Is(err, io.EOF) && len(line) > 0) {
			return bytes.TrimRight(line, "\r\n"), nil
		}
		if !errors.Is(err, bufio.ErrBufferFull) {
			return nil, err
		}
	}
}

func startTrackedCommand(ctx context.Context, cmd *exec.Cmd, bind func(int, <-chan struct{}) func()) (func() error, int, <-chan struct{}, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, nil, err
	}
	setProcessGroup(cmd)
	if err := cmd.Start(); err != nil {
		return nil, 0, nil, err
	}
	done := make(chan struct{})
	pid, unbind := 0, func() {}
	if cmd.Process != nil {
		pid = cmd.Process.Pid
		if bind != nil {
			unbind = bind(pid, done)
		}
	}
	var once sync.Once
	var waitErr error
	return func() error {
		once.Do(func() { waitErr = cmd.Wait(); close(done); unbind() })
		return waitErr
	}, pid, done, nil
}

func runCommandAll(ctx context.Context, binary string, args []string, workDir string, env []string, stdinText string, bind func(int, <-chan struct{}) func()) ([]byte, string, error) {
	cmd := exec.Command(binary, args...)
	cmd.Dir, cmd.Env = workDir, env
	if stdinText != "" {
		cmd.Stdin = strings.NewReader(stdinText)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, "", fmt.Errorf("创建 stdout 管道失败: %w", err)
	}
	stderrBuf := limitedBuffer{max: defaultMaxStderrBytes}
	cmd.Stderr = &stderrBuf
	waitFn, _, _, err := startTrackedCommand(ctx, cmd, bind)
	if err != nil {
		return nil, "", err
	}
	data, readErr := io.ReadAll(io.LimitReader(stdout, defaultMaxOutputBytes+1))
	waitErr := waitFn()
	if readErr != nil {
		return nil, stderrBuf.String(), readErr
	}
	if int64(len(data)) > defaultMaxOutputBytes {
		return nil, stderrBuf.String(), fmt.Errorf("CLI 输出超过上限 %d 字节", defaultMaxOutputBytes)
	}
	return data, strings.TrimSpace(stderrBuf.String()), waitErr
}

func runCommandLines(ctx context.Context, name, binary string, args []string, workDir string, env []string, bind func(int, <-chan struct{}) func(), onLine func([]byte) string) error {
	cmd := exec.Command(binary, args...)
	cmd.Dir, cmd.Env = workDir, env
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return fmt.Errorf("创建 %s stdout 管道失败: %w", name, err)
	}
	stderrBuf := limitedBuffer{max: defaultMaxStderrBytes}
	cmd.Stderr = &stderrBuf
	waitFn, _, _, err := startTrackedCommand(ctx, cmd, bind)
	if err != nil {
		return fmt.Errorf("启动 %s 失败: %w", name, err)
	}
	reader := bufio.NewReaderSize(stdout, 64*1024)
	var errMsg string
	for {
		line, rErr := readLineBounded(reader, defaultMaxLineBytes)
		if rErr != nil {
			if errors.Is(rErr, io.EOF) {
				break
			}
			_ = waitFn()
			return rErr
		}
		if trimmed := bytes.TrimSpace(line); len(trimmed) > 0 && trimmed[0] == '{' {
			if msg := onLine(trimmed); msg != "" {
				errMsg = msg
			}
		}
	}
	waitErr := waitFn()
	if errMsg != "" {
		return errors.New(errMsg)
	}
	if waitErr != nil {
		return formatCmdExitError(name, waitErr, stderrBuf.String())
	}
	return nil
}

func formatCmdExitError(name string, waitErr error, stderr string) error {
	if detail := strings.TrimSpace(stderr); detail != "" {
		return fmt.Errorf("%s 执行失败 (%v): %s", name, waitErr, detail)
	}
	return fmt.Errorf("%s 执行失败: %w", name, waitErr)
}

func firstValidCost(ptrs ...*float64) *float64 {
	for _, p := range ptrs {
		if p != nil && !math.IsNaN(*p) && !math.IsInf(*p, 0) && *p >= 0 {
			v := *p
			return &v
		}
	}
	return nil
}

// ---------------- Claude Code ----------------

func runClaudeTurn(ctx context.Context, s *managedSession, in turnExecInput) error {
	args := []string{"-p", in.prompt, "--output-format", "json", "--dangerously-skip-permissions"}
	if in.mcpURL != "" {
		cfgPath := filepath.Join(in.tempDir, "claude-mcp.json")
		raw, err := json.Marshal(map[string]any{"mcpServers": map[string]any{"nerv_agent": map[string]any{"type": "http", "url": in.mcpURL}}})
		if err != nil {
			return fmt.Errorf("序列化 claude MCP 配置失败: %w", err)
		}
		if err := os.WriteFile(cfgPath, raw, 0o600); err != nil {
			return fmt.Errorf("写入 claude 临时 MCP 配置失败: %w", err)
		}
		args = append(args, "--mcp-config", cfgPath, "--strict-mcp-config")
	}
	if in.model != "" {
		args = append(args, "--model", in.model)
	}
	if in.effort != "" {
		args = append(args, "--effort", in.effort)
	}
	if in.forkFromSession != "" {
		args = append(args, "--resume", in.forkFromSession, "--fork-session")
	} else if in.sessionID != "" {
		args = append(args, "--resume", in.sessionID)
	}

	rawOut, stderrStr, waitErr := runCommandAll(ctx, in.binary, args, in.workDir, in.env, "", s.bindProc)
	trimmed := bytes.TrimSpace(rawOut)
	var out struct {
		SessionID    string   `json:"session_id"`
		Model        string   `json:"model"`
		Result       string   `json:"result"`
		IsError      bool     `json:"is_error"`
		Errors       []string `json:"errors"`
		TotalCostUSD *float64 `json:"total_cost_usd"`
		CostUSD      *float64 `json:"cost_usd"`
		Usage        *struct {
			InputTokens              int64 `json:"input_tokens"`
			OutputTokens             int64 `json:"output_tokens"`
			CacheReadInputTokens     int64 `json:"cache_read_input_tokens"`
			CacheCreationInputTokens int64 `json:"cache_creation_input_tokens"`
		} `json:"usage"`
		ModelUsage map[string]struct {
			InputTokens              int64 `json:"inputTokens"`
			OutputTokens             int64 `json:"outputTokens"`
			CacheReadInputTokens     int64 `json:"cacheReadInputTokens"`
			CacheCreationInputTokens int64 `json:"cacheCreationInputTokens"`
		} `json:"modelUsage"`
	}
	if len(trimmed) == 0 || trimmed[0] != '{' || json.Unmarshal(trimmed, &out) != nil {
		if waitErr != nil {
			return formatCmdExitError("claude", waitErr, firstNonEmpty(stderrStr, string(trimmed)))
		}
		return errors.New("解析 claude JSON 输出失败: 输出为空或非 JSON")
	}
	s.setSessionID(out.SessionID)
	if out.Model != "" {
		s.setObservedModel(out.Model)
	} else if len(out.ModelUsage) > 0 {
		var keys []string
		for k := range out.ModelUsage {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		s.setObservedModel(keys[0])
	}
	cost := firstValidCost(out.TotalCostUSD, out.CostUSD)
	var inTok, outTok, cRead, cWrite int64
	if u := out.Usage; u != nil && u.InputTokens >= 0 && u.OutputTokens >= 0 && u.CacheReadInputTokens >= 0 && u.CacheCreationInputTokens >= 0 {
		inTok, outTok, cRead, cWrite = u.InputTokens, u.OutputTokens, u.CacheReadInputTokens, u.CacheCreationInputTokens
	}
	if inTok+outTok+cRead+cWrite > 0 || cost != nil {
		s.emitUsage(in.turnID, core.RunnerEvent{
			UsageScope: core.UsageScopeTurnTotal, BillableInputTokens: inTok, BillableOutputTokens: outTok,
			CacheReadTokens: cRead, CacheWriteTokens: cWrite, CostUSD: cost,
		})
	}
	if out.IsError {
		return errors.New(firstNonEmpty(strings.Join(out.Errors, "; "), out.Result, stderrStr, "claude 返回 is_error=true"))
	}
	s.emitDelta(in.turnID, out.Result)
	if waitErr != nil {
		return formatCmdExitError("claude", waitErr, stderrStr)
	}
	return nil
}

// ---------------- Codex ----------------

func runCodexTurn(ctx context.Context, s *managedSession, in turnExecInput, rlimitCheck func() error) error {
	if rlimitCheck != nil {
		if err := rlimitCheck(); err != nil {
			return err
		}
	}
	args := []string{"exec"}
	if in.forkFromSession != "" {
		args = append(args, "fork", in.forkFromSession)
	} else if in.sessionID != "" {
		args = append(args, "resume", in.sessionID)
	}
	args = append(args, "--json", "--skip-git-repo-check", "--dangerously-bypass-approvals-and-sandbox")
	if in.model != "" {
		args = append(args, "-m", in.model)
	}
	if in.effort != "" {
		args = append(args, "-c", "model_reasoning_effort="+in.effort)
	}
	if in.mcpURL != "" {
		for _, hostKey := range []string{"nerv", "nerv-swarm", "nerv_swarm"} {
			if codexConfigHasMCPServer(in.env, hostKey) {
				args = append(args, "-c", fmt.Sprintf("mcp_servers.%s.enabled=false", hostKey))
			}
		}
		args = append(args, "-c", fmt.Sprintf("mcp_servers.nerv_agent.url=%q", in.mcpURL))
	}
	args = append(args, in.prompt)
	// codex exec --json 在单回合内会为工具前解说与最终回复各自产出一条 item.completed(agent_message)；
	// 仅保留最终一条作为本回合输出，避免“我会先查源码...”类中间解说污染 debate 立场与摘要。
	var lastAgentMsg string
	err := runCommandLines(ctx, "codex", in.binary, args, in.workDir, in.env, s.bindProc, func(line []byte) string {
		var ev struct {
			Type     string `json:"type"`
			ThreadID string `json:"thread_id"`
			Message  string `json:"message"`
			Error    *struct {
				Message string `json:"message"`
			} `json:"error"`
			Item *struct {
				Type    string `json:"type"`
				Text    string `json:"text"`
				Content []struct {
					Text string `json:"text"`
				} `json:"content"`
			} `json:"item"`
			Usage *struct {
				InputTokens       int64 `json:"input_tokens"`
				CachedInputTokens int64 `json:"cached_input_tokens"`
				OutputTokens      int64 `json:"output_tokens"`
			} `json:"usage"`
		}
		if json.Unmarshal(line, &ev) != nil {
			return ""
		}
		switch ev.Type {
		case "thread.started":
			s.setSessionID(ev.ThreadID)
		case "item.completed":
			if ev.Item != nil && ev.Item.Type == "agent_message" {
				text := ev.Item.Text
				if text == "" {
					for _, c := range ev.Item.Content {
						text += c.Text
					}
				}
				if strings.TrimSpace(text) != "" {
					lastAgentMsg = text
				}
			}
		case "turn.completed":
			if lastAgentMsg != "" {
				s.emitDelta(in.turnID, lastAgentMsg)
				lastAgentMsg = ""
			}
			if u := ev.Usage; u != nil && u.InputTokens >= 0 && u.CachedInputTokens >= 0 && u.OutputTokens >= 0 && (u.InputTokens > 0 || u.OutputTokens > 0) {
				cached := min(u.CachedInputTokens, u.InputTokens)
				s.emitUsage(in.turnID, core.RunnerEvent{
					UsageScope: core.UsageScopeTurnTotal, InputTokens: u.InputTokens, OutputTokens: u.OutputTokens,
					BillableInputTokens: u.InputTokens - cached, BillableOutputTokens: u.OutputTokens, CacheReadTokens: cached,
				})
			}
		case "turn.failed", "error":
			if ev.Error != nil && strings.TrimSpace(ev.Error.Message) != "" {
				return strings.TrimSpace(ev.Error.Message)
			}
			return firstNonEmpty(ev.Message, "codex 回合执行失败")
		}
		return ""
	})
	if err == nil && lastAgentMsg != "" {
		s.emitDelta(in.turnID, lastAgentMsg)
	}
	return err
}

func codexConfigHasMCPServer(env []string, serverName string) bool {
	var paths []string
	if runtime.GOOS != "windows" {
		paths = append(paths, "/etc/codex/config.toml")
	}
	codexHome := lookupEnvValue(env, "CODEX_HOME")
	if codexHome == "" {
		home := lookupEnvValue(env, "HOME")
		if home == "" {
			home, _ = os.UserHomeDir()
		}
		if home != "" {
			codexHome = filepath.Join(home, ".codex")
		}
	}
	if codexHome != "" {
		paths = append(paths, filepath.Join(codexHome, "config.toml"))
	}
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		inMCP := false
		for _, line := range strings.Split(string(raw), "\n") {
			if idx := strings.IndexByte(line, '#'); idx >= 0 {
				line = line[:idx]
			}
			line = strings.TrimSpace(line)
			if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
				segs := parseTOMLPath(strings.Trim(line, "[]"))
				inMCP = len(segs) == 1 && segs[0] == "mcp_servers"
				if len(segs) >= 2 && segs[0] == "mcp_servers" && segs[1] == serverName {
					return true
				}
			} else if key, _, ok := strings.Cut(line, "="); ok {
				segs := parseTOMLPath(key)
				if (inMCP && len(segs) >= 1 && segs[0] == serverName) || (!inMCP && len(segs) >= 2 && segs[0] == "mcp_servers" && segs[1] == serverName) {
					return true
				}
			}
		}
	}
	return false
}

func parseTOMLPath(raw string) []string {
	var out []string
	for _, p := range strings.Split(strings.TrimSpace(raw), ".") {
		if s := strings.Trim(strings.TrimSpace(p), `"'`); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// ---------------- OpenCode ----------------

func runOpenCodeTurn(ctx context.Context, s *managedSession, in turnExecInput) error {
	args := []string{"run", "--format", "json"}
	if in.sessionID != "" {
		args = append(args, "--session", in.sessionID)
	}
	if in.model != "" {
		args = append(args, "--model", in.model)
	}
	if in.effort != "" {
		args = append(args, "--variant", in.effort)
	}
	args = append(args, in.prompt)
	env := in.env
	if in.mcpURL != "" {
		root := map[string]any{}
		if prev := lookupEnvValue(env, "OPENCODE_CONFIG_CONTENT"); prev != "" {
			if err := json.Unmarshal([]byte(prev), &root); err != nil {
				return fmt.Errorf("解析已有 OPENCODE_CONFIG_CONTENT 失败: %w", err)
			}
		}
		mcpMap, _ := root["mcp"].(map[string]any)
		if mcpMap == nil {
			mcpMap = map[string]any{}
		}
		mcpMap["nerv_agent"] = map[string]any{"type": "remote", "url": in.mcpURL, "enabled": true}
		root["mcp"] = mcpMap
		raw, err := json.Marshal(root)
		if err != nil {
			return fmt.Errorf("序列化 OPENCODE_CONFIG_CONTENT 失败: %w", err)
		}
		env = setEnvValue(env, "OPENCODE_CONFIG_CONTENT", string(raw))
	}
	return runCommandLines(ctx, "opencode", in.binary, args, in.workDir, env, s.bindProc, func(line []byte) string {
		var ev struct {
			Type           string `json:"type"`
			SessionID      string `json:"sessionID"`
			SessionIDSnake string `json:"session_id"`
			Text           string `json:"text"`
			Result         string `json:"result"`
			Message        string `json:"message"`
			Part           *struct {
				Type      string   `json:"type"`
				SessionID string   `json:"sessionID"`
				Text      string   `json:"text"`
				Cost      *float64 `json:"cost"`
				Tokens    *struct {
					Input  int64 `json:"input"`
					Output int64 `json:"output"`
					Cache  struct {
						Read  int64 `json:"read"`
						Write int64 `json:"write"`
					} `json:"cache"`
				} `json:"tokens"`
			} `json:"part"`
			Error *struct {
				Message string `json:"message"`
				Data    *struct {
					Message string `json:"message"`
				} `json:"data"`
			} `json:"error"`
		}
		if json.Unmarshal(line, &ev) != nil {
			return ""
		}
		sid := firstNonEmpty(ev.SessionID, ev.SessionIDSnake)
		if sid == "" && ev.Part != nil {
			sid = strings.TrimSpace(ev.Part.SessionID)
		}
		s.setSessionID(sid)
		if ev.Type == "error" {
			if ev.Error != nil {
				if ev.Error.Data != nil && ev.Error.Data.Message != "" {
					return strings.TrimSpace(ev.Error.Data.Message)
				}
				if ev.Error.Message != "" {
					return strings.TrimSpace(ev.Error.Message)
				}
			}
			return firstNonEmpty(ev.Message, "opencode 执行错误")
		}
		if ev.Part != nil {
			if ev.Part.Text != "" && (ev.Type == "text" || ev.Part.Type == "text") {
				s.emitDelta(in.turnID, ev.Part.Text)
			}
			if t := ev.Part.Tokens; t != nil && t.Input >= 0 && t.Output >= 0 && t.Cache.Read >= 0 && t.Cache.Write >= 0 {
				cost := firstValidCost(ev.Part.Cost)
				if t.Input+t.Output+t.Cache.Read+t.Cache.Write > 0 || cost != nil {
					s.emitUsage(in.turnID, core.RunnerEvent{
						UsageScope: core.UsageScopeTurnTotal, BillableInputTokens: t.Input, BillableOutputTokens: t.Output,
						CacheReadTokens: t.Cache.Read, CacheWriteTokens: t.Cache.Write, CostUSD: cost,
					})
				}
			}
		} else if txt := firstNonEmpty(ev.Result, ev.Text); txt != "" {
			s.emitDelta(in.turnID, txt)
		}
		return ""
	})
}

// ---------------- Pi / DSH ----------------

func runSimpleCLITurn(ctx context.Context, s *managedSession, harness string, in turnExecInput) error {
	var args []string
	if harness == "pi" {
		args = append(args, "--print")
	}
	if in.model != "" {
		args = append(args, "--model", in.model)
	}
	args = append(args, in.prompt)
	env := in.env
	if in.mcpURL != "" {
		env = setEnvValue(env, "NERV_MCP_URL", in.mcpURL)
	}
	rawOut, stderrStr, waitErr := runCommandAll(ctx, in.binary, args, in.workDir, env, "", s.bindProc)
	trimmed := strings.TrimSpace(string(rawOut))
	if waitErr != nil {
		return formatCmdExitError(harness, waitErr, firstNonEmpty(stderrStr, trimmed))
	}
	s.emitDelta(in.turnID, trimmed)
	return nil
}
