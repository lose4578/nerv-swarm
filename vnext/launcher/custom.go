package launcher

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"strings"
)

// CustomSpec 描述可插拔自定义 CLI 启动器（通常从 launchers.json 加载）。
type CustomSpec struct {
	Command    string            `json:"command"`
	Args       []string          `json:"args,omitempty"`
	ResumeArgs []string          `json:"resume_args,omitempty"`
	Env        map[string]string `json:"env,omitempty"`
	ProbeArgs  []string          `json:"probe_args,omitempty"`
}

// LoadCustomLaunchersFile 解析自定义启动器 JSON 配置文件（launchers.json）。
// 路径为空或文件不存在时返回空 map 与 nil；读取失败、JSON 非法或缺少 command 时明确报错。
func LoadCustomLaunchersFile(path string) (map[string]CustomSpec, error) {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return map[string]CustomSpec{}, nil
	}
	raw, err := os.ReadFile(trimmed)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return map[string]CustomSpec{}, nil
		}
		return nil, fmt.Errorf("读取自定义启动器配置文件 %s 失败: %w", trimmed, err)
	}
	var parsed map[string]CustomSpec
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("解析自定义启动器配置文件 %s 失败: %w", trimmed, err)
	}
	out := make(map[string]CustomSpec, len(parsed))
	for rawName, spec := range parsed {
		name := normalizeHarnessName(rawName)
		if name == "" || strings.TrimSpace(spec.Command) == "" {
			return nil, fmt.Errorf("自定义启动器配置 %q 名称或 command 不能为空", rawName)
		}
		out[name] = cloneCustomSpec(spec)
	}
	return out, nil
}

func cloneCustomSpecs(src map[string]CustomSpec) map[string]CustomSpec {
	out := make(map[string]CustomSpec, len(src))
	for rawName, spec := range src {
		if name := normalizeHarnessName(rawName); name != "" && strings.TrimSpace(spec.Command) != "" {
			out[name] = cloneCustomSpec(spec)
		}
	}
	return out
}

func cloneCustomSpec(spec CustomSpec) CustomSpec {
	return CustomSpec{
		Command: strings.TrimSpace(spec.Command), Args: append([]string(nil), spec.Args...),
		ResumeArgs: append([]string(nil), spec.ResumeArgs...), Env: maps.Clone(spec.Env),
		ProbeArgs: append([]string(nil), spec.ProbeArgs...),
	}
}

// runCustomTurn 执行自定义启动器单回合：渲染模板占位符，JSON 自动提取 session_id/result/text，否则按纯文本返回。
func runCustomTurn(ctx context.Context, s *managedSession, spec CustomSpec, in turnExecInput) error {
	tmpl := spec.Args
	if in.sessionID != "" && len(spec.ResumeArgs) > 0 {
		tmpl = spec.ResumeArgs
	}
	rep := strings.NewReplacer(
		"{{prompt}}", in.prompt, "{{session_id}}", in.sessionID,
		"{{mcp_url}}", in.mcpURL, "{{work_dir}}", in.workDir,
		"{{model}}", in.model, "{{effort}}", in.effort,
		"{{agent_name}}", in.agentName, "{{swarm_id}}", in.swarmID,
	)
	args := make([]string, len(tmpl))
	usedPrompt := false
	for i, arg := range tmpl {
		usedPrompt = usedPrompt || strings.Contains(arg, "{{prompt}}")
		args[i] = rep.Replace(arg)
	}
	stdinText := ""
	if !usedPrompt {
		stdinText = in.prompt
	}
	rawOut, stderrStr, waitErr := runCommandAll(ctx, in.binary, args, in.workDir, in.env, stdinText, s.bindProc)
	trimmed := bytes.TrimSpace(rawOut)
	if sid, text, errMsg, ok := parseCustomJSON(trimmed); ok {
		s.setSessionID(sid)
		if errMsg != "" {
			return errors.New(errMsg)
		}
		s.emitDelta(in.turnID, text)
		if waitErr != nil {
			return formatCmdExitError("自定义启动器", waitErr, stderrStr)
		}
		return nil
	}
	if waitErr != nil {
		return formatCmdExitError("自定义启动器", waitErr, firstNonEmpty(stderrStr, string(trimmed)))
	}
	s.emitDelta(in.turnID, string(trimmed))
	return nil
}

func parseCustomJSON(raw []byte) (sessionID, text, errMsg string, ok bool) {
	decode := func(b []byte) (string, string, string, bool) {
		if len(b) == 0 || b[0] != '{' {
			return "", "", "", false
		}
		var o struct {
			SessionID      string `json:"session_id"`
			SessionIDCamel string `json:"sessionID"`
			ThreadID       string `json:"thread_id"`
			Result         string `json:"result"`
			Text           string `json:"text"`
			IsError        bool   `json:"is_error"`
			Error          string `json:"error"`
		}
		if json.Unmarshal(b, &o) != nil {
			return "", "", "", false
		}
		e := strings.TrimSpace(o.Error)
		if e == "" && o.IsError {
			e = firstNonEmpty(o.Result, o.Text, "自定义启动器返回 is_error=true")
		}
		return firstNonEmpty(o.SessionID, o.SessionIDCamel, o.ThreadID), firstNonEmpty(o.Result, o.Text), e, true
	}
	if s, t, e, hit := decode(raw); hit {
		return s, t, e, true
	}
	var parts []string
	for _, line := range bytes.Split(raw, []byte{'\n'}) {
		if s, t, e, hit := decode(bytes.TrimSpace(line)); hit {
			ok = true
			if s != "" {
				sessionID = s
			}
			if t != "" {
				parts = append(parts, t)
			}
			if e != "" {
				errMsg = e
			}
		}
	}
	return sessionID, strings.Join(parts, ""), errMsg, ok
}
