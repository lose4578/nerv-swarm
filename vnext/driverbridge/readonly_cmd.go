package driverbridge

import (
	"encoding/json"
	"path"
	"path/filepath"
	"strings"
)

const maxEnvWrapperDepth = 4

type parsedCommandInput struct {
	shellLine string
	argv      []string
}

var commandToolNames = map[string]struct{}{
	"bash":              {},
	"run_command":       {},
	"execute":           {},
	"shell":             {},
	"terminal":          {},
	"exec_command":      {},
	"run_shell_command": {},
}

// pureReadOnlyCommands 为天然无写副作用的查验/文本读取原语白名单（参数仍须通过 shell 语法与重定向审查）。
var pureReadOnlyCommands = map[string]struct{}{
	"ls":        {},
	"ll":        {},
	"dir":       {},
	"tree":      {},
	"cat":       {},
	"head":      {},
	"tail":      {},
	"nl":        {},
	"tac":       {},
	"rev":       {},
	"wc":        {},
	"uniq":      {},
	"cut":       {},
	"tr":        {},
	"diff":      {},
	"cmp":       {},
	"comm":      {},
	"rg":        {},
	"grep":      {},
	"egrep":     {},
	"fgrep":     {},
	"ag":        {},
	"ack":       {},
	"jq":        {},
	"stat":      {},
	"file":      {},
	"pwd":       {},
	"realpath":  {},
	"readlink":  {},
	"dirname":   {},
	"basename":  {},
	"which":     {},
	"type":      {},
	"id":        {},
	"whoami":    {},
	"uname":     {},
	"printenv":  {},
	"sha256sum": {},
	"md5sum":    {},
	"shasum":    {},
	"cksum":     {},
	"sum":       {},
	"du":        {},
	"df":        {},
	"echo":      {},
	"printf":    {},
	"true":      {},
	"false":     {},
	"test":      {},
	"[":         {},
}

// isCommandExecutionPermission 判断当前权限请求是否为 shell/命令行执行请求（排除文件写工具与外部 MCP）。
func isCommandExecutionPermission(meta parsedPermissionMeta) bool {
	lowerTool := strings.ToLower(strings.TrimSpace(meta.toolName))
	if lowerTool == "call_mcp_tool" || strings.HasPrefix(lowerTool, "mcp__") || strings.TrimSpace(meta.serverName) != "" {
		return false
	}
	if _, ok := commandToolNames[lowerTool]; ok {
		return true
	}
	lowerMethod := strings.ToLower(strings.TrimSpace(meta.method))
	if strings.Contains(lowerMethod, "commandexecution") || strings.Contains(lowerMethod, "execcommand") {
		return true
	}
	if lowerTool == "" && strings.EqualFold(strings.TrimSpace(meta.toolKind), "execute") {
		return true
	}
	return false
}

// isSafeReadOnlyCommandInput 在 ReadOnly=true 会话中执行确定性白名单校验：
// 仅放行明确无破坏性的只读查验与测试命令，严格拒绝写重定向、命令/进程替换、后台执行及任何写/未知原语。
func isSafeReadOnlyCommandInput(cmd parsedCommandInput) bool {
	if len(cmd.argv) > 0 {
		// 兼容 Codex execCommandApproval 的 ["/bin/bash", "-lc", "<cmd>"] 结构化壳包装。
		if inner, unwrapped := unwrapShellArgv(cmd.argv); unwrapped {
			return isSafeReadOnlyCommand(inner)
		}
		return isSafeReadOnlySegment(cmd.argv)
	}
	return isSafeReadOnlyCommand(cmd.shellLine)
}

// isSafeReadOnlyCommand 校验整条 shell 命令行是否仅由安全的只读查验/测试子命令组成。
func isSafeReadOnlyCommand(cmdLine string) bool {
	segments, ok := parseSafeShellSegments(cmdLine)
	if !ok || len(segments) == 0 {
		return false
	}
	for _, seg := range segments {
		if !isSafeReadOnlySegment(seg) {
			return false
		}
	}
	return true
}

func extractCommandFromRawInputs(directCmd json.RawMessage, rawInputs ...json.RawMessage) parsedCommandInput {
	if parsed, ok := parseRawCommandValue(directCmd); ok {
		return parsed
	}
	for _, raw := range rawInputs {
		if len(raw) == 0 {
			continue
		}
		// 兼容直接传入字符串或字符串数组形式的原始入参。
		if parsed, ok := parseRawCommandValue(raw); ok {
			return parsed
		}
		var obj struct {
			CommandLine      json.RawMessage `json:"CommandLine"`
			CommandLineCamel json.RawMessage `json:"commandLine"`
			CommandLineSnake json.RawMessage `json:"command_line"`
			Command          json.RawMessage `json:"command"`
			Cmd              json.RawMessage `json:"cmd"`
			Argv             json.RawMessage `json:"argv"`
		}
		if json.Unmarshal(raw, &obj) != nil {
			continue
		}
		for _, field := range []json.RawMessage{
			obj.CommandLine,
			obj.CommandLineCamel,
			obj.CommandLineSnake,
			obj.Command,
			obj.Cmd,
			obj.Argv,
		} {
			if parsed, ok := parseRawCommandValue(field); ok {
				return parsed
			}
		}
	}
	return parsedCommandInput{}
}

func parseRawCommandValue(raw json.RawMessage) (parsedCommandInput, bool) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return parsedCommandInput{}, false
	}
	if trimmed[0] == '"' {
		var s string
		if json.Unmarshal(raw, &s) == nil && strings.TrimSpace(s) != "" {
			return parsedCommandInput{shellLine: s}, true
		}
		return parsedCommandInput{}, false
	}
	if trimmed[0] == '[' {
		var arr []string
		if json.Unmarshal(raw, &arr) == nil && len(arr) > 0 {
			return parsedCommandInput{argv: arr}, true
		}
	}
	return parsedCommandInput{}, false
}

func unwrapShellArgv(argv []string) (string, bool) {
	if len(argv) != 3 {
		return "", false
	}
	base := filepath.Base(strings.TrimSpace(argv[0]))
	switch base {
	case "sh", "bash", "zsh", "dash":
	default:
		return "", false
	}
	switch strings.TrimSpace(argv[1]) {
	case "-c", "-lc", "-cl":
		return argv[2], true
	default:
		return "", false
	}
}

// parseSafeShellSegments 以轻量 POSIX 词法器拆分复合命令行（支持 && / || / ; / | 与单双引号），
// 并在词法层硬拦截换行、反引号、$(...)、进程替换 <(...)/ >(...)、子壳 (...)、后台 & 以及除独立 2>&1 外的全部重定向。
func parseSafeShellSegments(cmdLine string) ([][]string, bool) {
	s := strings.TrimSpace(cmdLine)
	if s == "" {
		return nil, false
	}

	var segments [][]string
	var curSeg []string
	var curTok strings.Builder
	inToken := false
	inSingle := false
	inDouble := false

	flushToken := func() {
		if inToken {
			curSeg = append(curSeg, curTok.String())
			curTok.Reset()
			inToken = false
		}
	}
	flushSegment := func() bool {
		flushToken()
		if len(curSeg) == 0 {
			return false
		}
		segments = append(segments, curSeg)
		curSeg = nil
		return true
	}

	n := len(s)
	for i := 0; i < n; i++ {
		ch := s[i]
		if ch == '\n' || ch == '\r' || ch == 0 {
			return nil, false
		}

		if inSingle {
			if ch == '\'' {
				inSingle = false
			} else {
				curTok.WriteByte(ch)
			}
			continue
		}

		if inDouble {
			switch ch {
			case '"':
				inDouble = false
			case '\\':
				if i+1 >= n {
					return nil, false
				}
				next := s[i+1]
				if next == '\n' || next == '\r' {
					return nil, false
				}
				if next == '"' || next == '\\' || next == '$' || next == '`' {
					curTok.WriteByte(next)
				} else {
					curTok.WriteByte('\\')
					curTok.WriteByte(next)
				}
				i++
			case '`':
				return nil, false
			case '$':
				if i+1 < n && s[i+1] == '(' {
					return nil, false
				}
				curTok.WriteByte(ch)
			default:
				curTok.WriteByte(ch)
			}
			continue
		}

		// 未加引号上下文
		switch ch {
		case ' ', '\t':
			flushToken()
		case '\'':
			inSingle = true
			inToken = true
		case '"':
			inDouble = true
			inToken = true
		case '\\':
			if i+1 >= n {
				return nil, false
			}
			next := s[i+1]
			if next == '\n' || next == '\r' {
				return nil, false
			}
			curTok.WriteByte(next)
			inToken = true
			i++
		case '`', '(', ')', '<', '>':
			return nil, false
		case '$':
			if i+1 < n && s[i+1] == '(' {
				return nil, false
			}
			curTok.WriteByte(ch)
			inToken = true
		case ';':
			if !flushSegment() {
				return nil, false
			}
		case '|':
			if i+1 < n && s[i+1] == '|' {
				i++
			}
			if !flushSegment() {
				return nil, false
			}
		case '&':
			if i+1 < n && s[i+1] == '&' {
				i++
				if !flushSegment() {
					return nil, false
				}
				continue
			}
			// 禁止后台执行 & 与 &> 重定向
			return nil, false
		case '2':
			// 仅放行独立 token 形式的 "2>&1"（纯文件描述符合流，不打开或写入任何磁盘文件）
			if !inToken && i+4 <= n && s[i:i+4] == "2>&1" && isShellBoundary(s, i+4) {
				i += 3
				continue
			}
			curTok.WriteByte(ch)
			inToken = true
		case '#':
			// 行首或空白后的未引用注释直接截断余下内容（防止注释中藏写符号绕过或误判）
			if !inToken {
				i = n
				continue
			}
			curTok.WriteByte(ch)
			inToken = true
		default:
			curTok.WriteByte(ch)
			inToken = true
		}
	}

	if inSingle || inDouble {
		return nil, false
	}
	if !flushSegment() {
		return nil, false
	}
	return segments, true
}

func isShellBoundary(s string, idx int) bool {
	if idx >= len(s) {
		return true
	}
	switch s[idx] {
	case ' ', '\t', ';', '|', '&':
		return true
	default:
		return false
	}
}

// isSafeReadOnlySegment 校验单个简单命令片段（可含前置安全环境变量赋值与纯运行型环境包装器）是否属于允许的只读查验/测试命令。
func isSafeReadOnlySegment(tokens []string) bool {
	return isSafeReadOnlySegmentDepth(tokens, 0)
}

func isSafeReadOnlySegmentDepth(tokens []string, depth int) bool {
	if depth > maxEnvWrapperDepth || len(tokens) == 0 {
		return false
	}
	// 拒绝大括号分组 token（如 "{ rm -rf x; }"）
	if tokens[0] == "{" || tokens[0] == "}" {
		return false
	}

	idx := 0
	for idx < len(tokens) && isEnvAssignmentToken(tokens[idx]) {
		if !isSafeReadOnlyEnvAssignment(tokens[idx]) {
			return false
		}
		idx++
	}
	if idx >= len(tokens) {
		// 仅环境变量赋值、无实际命令：禁止（防 X=-D; ... 变量注入）
		return false
	}

	cmdToken := strings.TrimSpace(tokens[idx])
	if cmdToken == "" || strings.Contains(cmdToken, "$") {
		return false
	}
	args := tokens[idx+1:]
	base := filepath.Base(cmdToken)

	if _, ok := pureReadOnlyCommands[base]; ok {
		return true
	}

	switch {
	case base == "cd":
		return isSafeCDArgs(args)
	case base == "env":
		return len(args) == 0
	case base == "command":
		return len(args) == 2 && (args[0] == "-v" || args[0] == "-V")
	case base == "mamba" || base == "micromamba" || base == "conda":
		return isSafeCondaFamilyRunArgs(args, depth)
	case base == "uv":
		return isSafeUVRunArgs(args, depth)
	case base == "git":
		return isSafeGitArgs(args)
	case base == "pytest" || base == "py.test":
		return true
	case isPythonBinary(base):
		return isSafePythonArgs(args)
	case base == "go":
		return isSafeGoArgs(args)
	case base == "node":
		return isSafeNodeArgs(args)
	case base == "npm":
		return isSafeNPMArgs(args)
	case base == "pnpm":
		return isSafePNPMArgs(args)
	case base == "find":
		return isSafeFindArgs(args)
	case base == "sort":
		return isSafeSortArgs(args)
	default:
		return false
	}
}

func isSafeWrapperFlagValue(val string) bool {
	trimmed := strings.TrimSpace(val)
	return trimmed != "" && !strings.HasPrefix(trimmed, "-")
}

// isSafeCondaFamilyRunArgs 递归解包 mamba/micromamba/conda 的纯运行型 run 包装器：
// 仅放行只读环境选择与输出参数，严禁放行 install/create/remove/update/env 注入参数，解包后递归审查内部子命令。
func isSafeCondaFamilyRunArgs(args []string, depth int) bool {
	if len(args) == 1 && (args[0] == "-V" || args[0] == "--version") {
		return true
	}
	i := 0
	for i < len(args) && strings.HasPrefix(args[i], "-") {
		switch args[i] {
		case "-q", "--quiet", "--no-banner":
			i++
		default:
			return false
		}
	}
	if i >= len(args) || args[i] != "run" {
		return false
	}
	i++

	for i < len(args) {
		a := args[i]
		if a == "--" {
			i++
			break
		}
		if !strings.HasPrefix(a, "-") {
			break
		}
		switch {
		case a == "--no-capture-output" || a == "--live-stream" || a == "--offline" ||
			a == "-q" || a == "--quiet" || a == "-v" || a == "--verbose" || a == "--no-banner":
			i++
		case a == "-n" || a == "--name" || a == "-p" || a == "--prefix" || a == "--cwd":
			if i+1 >= len(args) || !isSafeWrapperFlagValue(args[i+1]) {
				return false
			}
			i += 2
		case strings.HasPrefix(a, "--name="):
			if !isSafeWrapperFlagValue(strings.TrimPrefix(a, "--name=")) {
				return false
			}
			i++
		case strings.HasPrefix(a, "--prefix="):
			if !isSafeWrapperFlagValue(strings.TrimPrefix(a, "--prefix=")) {
				return false
			}
			i++
		case strings.HasPrefix(a, "--cwd="):
			if !isSafeWrapperFlagValue(strings.TrimPrefix(a, "--cwd=")) {
				return false
			}
			i++
		default:
			return false
		}
	}
	if i >= len(args) {
		return false
	}
	return isSafeReadOnlySegmentDepth(args[i:], depth+1)
}

// isSafeUVRunArgs 递归解包 uv run 纯运行包装器：
// 仅放行只读目录/离线/冻结/禁同步参数，严禁放行 --with/--with-requirements 等写环境或动态下载参数。
func isSafeUVRunArgs(args []string, depth int) bool {
	if len(args) == 1 && (args[0] == "-V" || args[0] == "--version") {
		return true
	}
	i := 0
	for i < len(args) && strings.HasPrefix(args[i], "-") {
		a := args[i]
		switch {
		case a == "--offline" || a == "--no-progress" || a == "--no-color" ||
			a == "-q" || a == "--quiet" || a == "-v" || a == "--verbose":
			i++
		case a == "--directory" || a == "--project":
			if i+1 >= len(args) || !isSafeWrapperFlagValue(args[i+1]) {
				return false
			}
			i += 2
		case strings.HasPrefix(a, "--directory="):
			if !isSafeWrapperFlagValue(strings.TrimPrefix(a, "--directory=")) {
				return false
			}
			i++
		case strings.HasPrefix(a, "--project="):
			if !isSafeWrapperFlagValue(strings.TrimPrefix(a, "--project=")) {
				return false
			}
			i++
		default:
			return false
		}
	}
	if i >= len(args) || args[i] != "run" {
		return false
	}
	i++

	for i < len(args) {
		a := args[i]
		if a == "--" {
			i++
			break
		}
		if !strings.HasPrefix(a, "-") {
			break
		}
		switch {
		case a == "--no-sync" || a == "--offline" || a == "--frozen" || a == "--locked" ||
			a == "--no-project" || a == "--isolated" || a == "--active" ||
			a == "--no-progress" || a == "--no-color" ||
			a == "-q" || a == "--quiet" || a == "-v" || a == "--verbose":
			i++
		case a == "--directory" || a == "--project" || a == "--cwd":
			if i+1 >= len(args) || !isSafeWrapperFlagValue(args[i+1]) {
				return false
			}
			i += 2
		case strings.HasPrefix(a, "--directory="):
			if !isSafeWrapperFlagValue(strings.TrimPrefix(a, "--directory=")) {
				return false
			}
			i++
		case strings.HasPrefix(a, "--project="):
			if !isSafeWrapperFlagValue(strings.TrimPrefix(a, "--project=")) {
				return false
			}
			i++
		case strings.HasPrefix(a, "--cwd="):
			if !isSafeWrapperFlagValue(strings.TrimPrefix(a, "--cwd=")) {
				return false
			}
			i++
		default:
			return false
		}
	}
	if i >= len(args) {
		return false
	}
	return isSafeReadOnlySegmentDepth(args[i:], depth+1)
}

func isEnvAssignmentToken(tok string) bool {
	eq := strings.IndexByte(tok, '=')
	if eq <= 0 {
		return false
	}
	name := tok[:eq]
	for i := 0; i < len(name); i++ {
		c := name[i]
		isAlpha := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isAlpha {
			return false
		}
		if !isAlpha && !isDigit {
			return false
		}
	}
	return true
}

func isSafeReadOnlyEnvAssignment(tok string) bool {
	name, val, _ := strings.Cut(tok, "=")
	upper := strings.ToUpper(name)
	if upper == "GIT_PAGER" && (val == "cat" || val == "") {
		return true
	}
	if upper == "GIT_NO_PAGER" {
		return true
	}
	if strings.HasPrefix(upper, "LD_") || strings.HasPrefix(upper, "DYLD_") || strings.HasPrefix(upper, "GIT_") {
		return false
	}
	switch upper {
	case "PATH", "IFS", "BASH_ENV", "ENV", "SHELL", "PROMPT_COMMAND",
		"PAGER", "EDITOR", "VISUAL", "NODE_OPTIONS", "PYTHONSTARTUP",
		"PYTEST_ADDOPTS", "PERL5OPT", "RUBYOPT", "CC", "CXX", "AR", "GOENV", "GOFLAGS":
		return false
	default:
		return true
	}
}

func isSafeCDArgs(args []string) bool {
	if len(args) == 0 {
		return true
	}
	if len(args) == 1 {
		return args[0] != ""
	}
	return len(args) == 2 && (args[0] == "-L" || args[0] == "-P" || args[0] == "--")
}

func isSafeGitArgs(args []string) bool {
	i := 0
	for i < len(args) {
		a := args[i]
		if !strings.HasPrefix(a, "-") {
			break
		}
		switch {
		case a == "--no-pager" || a == "-P" || a == "--no-optional-locks" ||
			a == "--literal-pathspecs" || a == "--noglob-pathspecs" || a == "--icase-pathspecs":
			i++
		case a == "-C" || a == "--git-dir" || a == "--work-tree":
			if i+1 >= len(args) {
				return false
			}
			i += 2
		case strings.HasPrefix(a, "--git-dir=") || strings.HasPrefix(a, "--work-tree="):
			i++
		default:
			// 显式拒绝 -c / --config-env / --exec-path 等可注入任意外部命令的全局开关
			return false
		}
	}
	if i >= len(args) {
		return false
	}
	sub := args[i]
	subArgs := args[i+1:]

	switch sub {
	case "status", "diff", "log", "show", "rev-parse", "rev-list", "merge-base",
		"ls-files", "ls-tree", "cat-file", "blame", "shortlog", "describe",
		"name-rev", "diff-tree", "diff-index", "diff-files":
		return !hasDangerousGitReadFlags(subArgs)
	case "grep":
		return isSafeGitGrepArgs(subArgs)
	case "branch":
		return isSafeGitBranchArgs(subArgs)
	case "tag":
		return isSafeGitTagArgs(subArgs)
	case "worktree":
		return len(subArgs) >= 1 && subArgs[0] == "list" && !hasDangerousGitReadFlags(subArgs[1:])
	case "remote":
		if len(subArgs) == 0 {
			return true
		}
		switch subArgs[0] {
		case "-v", "--verbose":
			return len(subArgs) == 1
		case "show", "get-url":
			return true
		default:
			return false
		}
	default:
		return false
	}
}

func hasDangerousGitReadFlags(args []string) bool {
	for _, a := range args {
		if a == "--ext-diff" || a == "--output" || strings.HasPrefix(a, "--output=") {
			return true
		}
	}
	return false
}

func isSafeGitGrepArgs(args []string) bool {
	if hasDangerousGitReadFlags(args) {
		return false
	}
	for _, a := range args {
		if a == "--" {
			break
		}
		if a == "-O" || a == "--open-files-in-pager" || strings.HasPrefix(a, "--open-files-in-pager=") {
			return false
		}
		// 拒绝把 -O 拼进短参数簇（如 -nO）触发外部 pager/命令执行。
		if len(a) > 1 && a[0] == '-' && a[1] != '-' && strings.ContainsRune(a[1:], 'O') {
			return false
		}
	}
	return true
}

func isSafeGitBranchArgs(args []string) bool {
	listMode := false
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			return listMode
		}
		if !strings.HasPrefix(a, "-") {
			// 无 --list 时位置参数会创建新分支（git branch <new>），必须拒绝
			if !listMode {
				return false
			}
			continue
		}
		switch {
		case a == "-l" || a == "--list":
			listMode = true
		case a == "-a" || a == "--all" || a == "-r" || a == "--remotes" ||
			a == "-v" || a == "-vv" || a == "--verbose" || a == "--show-current" ||
			a == "--no-abbrev" || a == "--no-color" || a == "--no-column" ||
			a == "-i" || a == "--ignore-case" || a == "-q" || a == "--quiet" ||
			strings.HasPrefix(a, "--sort=") || strings.HasPrefix(a, "--format=") ||
			strings.HasPrefix(a, "--abbrev=") || strings.HasPrefix(a, "--color=") ||
			strings.HasPrefix(a, "--column=") || strings.HasPrefix(a, "--contains=") ||
			strings.HasPrefix(a, "--no-contains=") || strings.HasPrefix(a, "--merged=") ||
			strings.HasPrefix(a, "--no-merged=") || strings.HasPrefix(a, "--points-at="):
		case a == "--contains" || a == "--no-contains" || a == "--merged" ||
			a == "--no-merged" || a == "--points-at" || a == "--sort" || a == "--format":
			if i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				i++
			}
		default:
			// 允许组合只读短参数如 -av / -rv / -vv，拒绝 -d/-D/-m/-M/-c/-C/-f/-u 等写参数
			if len(a) > 1 && a[0] == '-' && a[1] != '-' {
				for _, r := range a[1:] {
					switch r {
					case 'a', 'r', 'v', 'l', 'i', 'q':
						if r == 'l' {
							listMode = true
						}
					default:
						return false
					}
				}
				continue
			}
			return false
		}
	}
	return true
}

func isSafeGitTagArgs(args []string) bool {
	listMode := false
	for i := 0; i < len(args); i++ {
		a := args[i]
		if !strings.HasPrefix(a, "-") {
			if !listMode {
				return false
			}
			continue
		}
		switch {
		case a == "-l" || a == "--list":
			listMode = true
		case a == "-n" || strings.HasPrefix(a, "-n") && isAllDigits(a[2:]) ||
			strings.HasPrefix(a, "--sort=") || strings.HasPrefix(a, "--format=") ||
			strings.HasPrefix(a, "--contains=") || strings.HasPrefix(a, "--merged=") ||
			strings.HasPrefix(a, "--points-at="):
		case a == "--sort" || a == "--format" || a == "--contains" || a == "--merged" || a == "--points-at":
			if i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				i++
			}
		default:
			return false
		}
	}
	return true
}

func isPythonBinary(base string) bool {
	if base == "python" || base == "python3" {
		return true
	}
	return strings.HasPrefix(base, "python3.") && isAllDigits(base[len("python3."):])
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isSafePythonArgs(args []string) bool {
	if len(args) == 1 && (args[0] == "-V" || args[0] == "--version") {
		return true
	}
	i := 0
	for i < len(args) {
		a := args[i]
		switch a {
		case "-u", "-B", "-E", "-s", "-S", "-I", "-O", "-OO", "-v", "-q":
			i++
		case "-m":
			if i+1 >= len(args) {
				return false
			}
			mod := args[i+1]
			return mod == "pytest" || mod == "unittest"
		case "-mpytest", "-munittest":
			return true
		default:
			if strings.HasPrefix(a, "-") {
				return false
			}
			return isSafePythonTestScript(a)
		}
	}
	return false
}

// isSafePythonTestScript 仅放行仓库相对路径下的测试运行脚本（如 scripts/run_tests.py、tests/test_*.py），
// 严格拒绝绝对路径、父目录穿越与非测试用途脚本。
func isSafePythonTestScript(raw string) bool {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.HasPrefix(trimmed, "-") || strings.ContainsAny(trimmed, "$\x00") {
		return false
	}
	if filepath.IsAbs(trimmed) {
		return false
	}
	norm := strings.ReplaceAll(trimmed, "\\", "/")
	if strings.HasPrefix(norm, "/") || strings.HasPrefix(norm, "~") || (len(norm) >= 2 && norm[1] == ':') {
		return false
	}
	for _, seg := range strings.Split(norm, "/") {
		if seg == ".." {
			return false
		}
	}
	base := strings.ToLower(path.Base(norm))
	if !strings.HasSuffix(base, ".py") {
		return false
	}
	stem := strings.TrimSuffix(base, ".py")
	switch stem {
	case "run_tests", "run_test", "run-tests", "run-test", "test_runner", "test-runner":
		return true
	}
	return strings.HasPrefix(stem, "test_") || strings.HasPrefix(stem, "tests_") ||
		strings.HasSuffix(stem, "_test") || strings.HasSuffix(stem, "_tests")
}

func isSafeGoArgs(args []string) bool {
	if len(args) == 0 {
		return false
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "test":
		for _, a := range rest {
			if a == "-c" || a == "-o" || strings.HasPrefix(a, "-o=") ||
				a == "-exec" || strings.HasPrefix(a, "-exec=") ||
				a == "-toolexec" || strings.HasPrefix(a, "-toolexec=") ||
				a == "-cpuprofile" || strings.HasPrefix(a, "-cpuprofile=") ||
				a == "-memprofile" || strings.HasPrefix(a, "-memprofile=") ||
				a == "-blockprofile" || strings.HasPrefix(a, "-blockprofile=") ||
				a == "-mutexprofile" || strings.HasPrefix(a, "-mutexprofile=") ||
				a == "-trace" || strings.HasPrefix(a, "-trace=") ||
				a == "-coverprofile" || strings.HasPrefix(a, "-coverprofile=") {
				return false
			}
		}
		return true
	case "vet":
		for _, a := range rest {
			if a == "-vettool" || strings.HasPrefix(a, "-vettool=") ||
				a == "-toolexec" || strings.HasPrefix(a, "-toolexec=") {
				return false
			}
		}
		return true
	case "list":
		for _, a := range rest {
			if a == "-toolexec" || strings.HasPrefix(a, "-toolexec=") {
				return false
			}
		}
		return true
	case "version", "doc":
		return true
	case "env":
		for _, a := range rest {
			if a == "-w" || a == "-u" {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func isSafeNodeArgs(args []string) bool {
	if len(args) == 1 && (args[0] == "-v" || args[0] == "--version") {
		return true
	}
	hasTestFlag := false
	for _, a := range args {
		if a == "--test" {
			hasTestFlag = true
			continue
		}
		if a == "-e" || a == "--eval" || a == "-p" || a == "--print" ||
			a == "-r" || a == "--require" || strings.HasPrefix(a, "--require=") ||
			a == "--import" || strings.HasPrefix(a, "--import=") ||
			a == "--loader" || strings.HasPrefix(a, "--loader=") ||
			a == "--experimental-loader" || strings.HasPrefix(a, "--experimental-loader=") {
			return false
		}
	}
	return hasTestFlag
}

func isSafeNPMArgs(args []string) bool {
	if len(args) == 1 && (args[0] == "-v" || args[0] == "--version") {
		return true
	}
	i := 0
	for i < len(args) && strings.HasPrefix(args[i], "-") {
		a := args[i]
		switch {
		case a == "-s" || a == "--silent" || a == "--workspaces" || a == "--if-present" || a == "--no-color" ||
			strings.HasPrefix(a, "--prefix=") || strings.HasPrefix(a, "--workspace="):
			i++
		case a == "--prefix" || a == "--workspace" || a == "-w":
			if i+1 >= len(args) {
				return false
			}
			i += 2
		default:
			return false
		}
	}
	if i >= len(args) {
		return false
	}
	switch args[i] {
	case "test", "t":
		return true
	case "run":
		if i+1 >= len(args) {
			return false
		}
		return isSafePackageCheckScript(args[i+1])
	default:
		return false
	}
}

func isSafePNPMArgs(args []string) bool {
	if len(args) == 1 && (args[0] == "-v" || args[0] == "--version") {
		return true
	}
	i := 0
	for i < len(args) && strings.HasPrefix(args[i], "-") {
		a := args[i]
		switch {
		case a == "-r" || a == "--recursive" || a == "-s" || a == "--silent" ||
			a == "--if-present" || a == "-w" || a == "--workspace-root" || a == "--no-color" ||
			strings.HasPrefix(a, "--filter=") || strings.HasPrefix(a, "--dir=") ||
			strings.HasPrefix(a, "--reporter="):
			i++
		case a == "--filter" || a == "-F" || a == "--dir" || a == "-C":
			if i+1 >= len(args) {
				return false
			}
			i += 2
		default:
			return false
		}
	}
	if i >= len(args) {
		return false
	}
	switch args[i] {
	case "test", "t", "typecheck", "lint", "check":
		return true
	case "run":
		if i+1 >= len(args) {
			return false
		}
		return isSafePackageCheckScript(args[i+1])
	default:
		return false
	}
}

func isSafePackageCheckScript(script string) bool {
	switch script {
	case "test", "typecheck", "lint", "check":
		return true
	default:
		return strings.HasPrefix(script, "test:")
	}
}

func isSafeFindArgs(args []string) bool {
	for _, a := range args {
		switch a {
		case "-delete", "-exec", "-execdir", "-ok", "-okdir", "-fls", "-fprint", "-fprint0", "-fprintf":
			return false
		}
	}
	return true
}

func isSafeSortArgs(args []string) bool {
	for _, a := range args {
		if a == "--" {
			return true
		}
		if a == "-o" || a == "--output" || strings.HasPrefix(a, "--output=") {
			return false
		}
		if len(a) > 1 && a[0] == '-' && a[1] != '-' && strings.ContainsRune(a[1:], 'o') {
			return false
		}
	}
	return true
}
