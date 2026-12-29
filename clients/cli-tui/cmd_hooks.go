package clitui

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

type hookFormat int

const (
	hookFormatJSON hookFormat = iota
	hookFormatTOML
)

type hookTargetSpec struct {
	Harness string
	RelPath string
	Format  hookFormat
}

const hookManagedJSONKey = "nerv_managed_hook"

var allHookHarnesses = []string{"claude", "codex", "antigravity", "opencode", "pi", "dsh"}

var supportedHookTargets = map[string]hookTargetSpec{
	"claude":      {Harness: "claude", RelPath: filepath.Join(".claude", "settings.json"), Format: hookFormatJSON},
	"codex":       {Harness: "codex", RelPath: filepath.Join(".codex", "config.toml"), Format: hookFormatTOML},
	"antigravity": {Harness: "antigravity", RelPath: filepath.Join(".antigravity", "hooks.json"), Format: hookFormatJSON},
	"opencode":    {Harness: "opencode", RelPath: filepath.Join(".config", "opencode", "opencode.json"), Format: hookFormatJSON},
	"pi":          {Harness: "pi", RelPath: filepath.Join(".pi", "agent", "settings.json"), Format: hookFormatJSON},
	"dsh":         {Harness: "dsh", RelPath: filepath.Join(".dsh", "config.toml"), Format: hookFormatTOML},
}

// HookConfigPath 返回指定 Harness 在目标主目录下的托管配置文件路径（供 T15 与单测复用）。
func HookConfigPath(homeDir, harness string) (string, error) {
	spec, ok := supportedHookTargets[strings.ToLower(strings.TrimSpace(harness))]
	if !ok {
		return "", NewCLIError(
			ExitInvalidArgument,
			"invalid_argument",
			fmt.Sprintf("不支持的 Harness: %q", harness),
			"支持: claude | codex | antigravity | opencode | pi | dsh",
			"",
		)
	}
	return filepath.Join(homeDir, spec.RelPath), nil
}

// runHooks 派发 `nervctl hooks install|uninstall <harness> [--home DIR]`（高级/可选 Hook 工具，满足 T15 零套壳配置差分门禁）。
func (a *App) runHooks(_ context.Context, g *GlobalConfig, args []string) error {
	if len(args) == 0 {
		return NewCLIError(
			ExitInvalidArgument,
			"invalid_argument",
			"hooks 缺少子命令",
			"高级/可选 Hook 工具（日常配置推荐使用 nervctl setup）；用法: nervctl hooks install|uninstall <harness> [--home DIR]",
			"",
		)
	}
	action := args[0]
	if action == "-h" || action == "--help" || action == "help" {
		fmt.Fprintln(a.IO.Out, `用法: nervctl hooks <install|uninstall> <harness> [--home <dir>]

高级/可选 Hook 工具（满足 T15 零残留可逆契约）:
  日常一键安装配置请直接使用 nervctl setup；仅在需要为指定 Harness 单独挂接自报 Hook 时使用本命令。
  运行 nervctl setup --uninstall 时会自动清理所有已存在的 NERV 托管 Hook。

支持 Harness: claude | codex | antigravity | opencode | pi | dsh`)
		return nil
	}
	if action != "install" && action != "uninstall" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("未知 hooks 子命令: %s", action), "支持: install | uninstall", "")
	}

	fs := newFlagSet("hooks " + action)
	bindGlobalFlags(fs, g, false)
	var homeOverride string
	fs.StringVar(&homeOverride, "home", "", "覆写用户主目录")
	pos, err := parseFlagsInterleaved(fs, args[1:])
	if err != nil {
		return err
	}
	if len(pos) == 0 {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("hooks %s 缺少 <harness>", action), "支持: claude | codex | antigravity | opencode | pi | dsh", "")
	}
	harness := strings.ToLower(strings.TrimSpace(pos[0]))
	spec, ok := supportedHookTargets[harness]
	if !ok {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("不支持的 Harness: %q", harness), "支持: claude | codex | antigravity | opencode | pi | dsh", "")
	}
	homeDir, err := resolveHomeDir(homeOverride)
	if err != nil {
		return err
	}

	targetPath := filepath.Join(homeDir, spec.RelPath)
	var changed bool
	if action == "install" {
		changed, err = installManagedHook(targetPath, spec)
	} else {
		changed, err = uninstallManagedHook(targetPath, spec)
	}
	if err != nil {
		return err
	}

	type hookOutput struct {
		Action  string `json:"action"`
		Harness string `json:"harness"`
		Path    string `json:"path"`
		Changed bool   `json:"changed"`
	}
	out := hookOutput{
		Action:  action,
		Harness: spec.Harness,
		Path:    targetPath,
		Changed: changed,
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, out)
	}
	return WriteKV(a.IO.Out, [][2]string{
		{"动作", out.Action},
		{"Harness", out.Harness},
		{"目标文件", out.Path},
		{"是否变更", strconv.FormatBool(out.Changed)},
	})
}

func installManagedHook(targetPath string, spec hookTargetSpec) (bool, error) {
	cleanupStaleTemps(targetPath)
	orig, exists, perm, err := readExistingFile(targetPath)
	if err != nil {
		return false, err
	}

	var next []byte
	switch spec.Format {
	case hookFormatTOML:
		next, err = applyTOMLManagedBlock(orig, exists, spec.Harness)
	case hookFormatJSON:
		next, err = applyJSONManagedKey(orig, exists, spec.Harness)
	default:
		return false, fmt.Errorf("未知托管格式")
	}
	if err != nil {
		return false, err
	}

	if exists && bytes.Equal(orig, next) {
		return false, nil
	}
	if err := atomicWriteFile(targetPath, next, perm); err != nil {
		return false, err
	}
	return true, nil
}

func uninstallManagedHook(targetPath string, spec hookTargetSpec) (bool, error) {
	cleanupStaleTemps(targetPath)
	orig, exists, perm, err := readExistingFile(targetPath)
	if err != nil {
		return false, err
	}
	if !exists {
		return false, nil
	}

	var restored []byte
	var removeFile, found bool
	switch spec.Format {
	case hookFormatTOML:
		restored, removeFile, found = stripTOMLManagedBlock(orig, spec.Harness)
	case hookFormatJSON:
		restored, removeFile, found, err = stripJSONManagedKey(orig)
		if err != nil {
			return false, err
		}
	}
	if !found {
		return false, nil
	}
	if removeFile {
		if err := os.Remove(targetPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return false, err
		}
		return true, nil
	}
	if err := atomicWriteFile(targetPath, restored, perm); err != nil {
		return false, err
	}
	return true, nil
}

// cleanupManagedHookForSetup 供 nervctl setup --uninstall 清理已存在的 NERV 托管 Hook（支持 dry-run，不触碰无托管标记的文件）。
func cleanupManagedHookForSetup(homeDir, harness string, dryRun bool) (installChange, bool, error) {
	spec, ok := supportedHookTargets[strings.ToLower(strings.TrimSpace(harness))]
	if !ok {
		return installChange{}, false, nil
	}
	targetPath := filepath.Join(homeDir, spec.RelPath)
	orig, exists, perm, err := readExistingFile(targetPath)
	if err != nil {
		return installChange{}, false, err
	}
	if !exists {
		return installChange{}, false, nil
	}

	var restored []byte
	var removeFile, found bool
	switch spec.Format {
	case hookFormatTOML:
		restored, removeFile, found = stripTOMLManagedBlock(orig, spec.Harness)
	case hookFormatJSON:
		restored, removeFile, found, err = stripJSONManagedKey(orig)
		if err != nil {
			return installChange{}, false, err
		}
	}
	if !found {
		return installChange{}, false, nil
	}

	action := "update"
	if removeFile {
		action = "delete"
	}
	if !dryRun {
		cleanupStaleTemps(targetPath)
		if removeFile {
			if err := os.Remove(targetPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				return installChange{}, false, err
			}
		} else if err := atomicWriteFile(targetPath, restored, perm); err != nil {
			return installChange{}, false, err
		}
	}
	return installChange{
		Target: spec.Harness,
		Kind:   "hook",
		Action: action,
		Path:   targetPath,
	}, true, nil
}

func readExistingFile(path string) ([]byte, bool, os.FileMode, error) {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, 0o644, nil
	}
	if err != nil {
		return nil, false, 0, err
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, false, 0, err
	}
	return b, true, info.Mode().Perm(), nil
}

// atomicWriteFile 同目录写入临时文件再原子 Rename，保证中途中断绝不损坏用户原配置。
func atomicWriteFile(targetPath string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(targetPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, filepath.Base(targetPath)+".nerv-hook.tmp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	success := false
	defer func() {
		if !success {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, targetPath); err != nil {
		return err
	}
	success = true
	return nil
}

// cleanupStaleTemps 清理因前次安装/卸载中途异常中断遗留的临时文件。
func cleanupStaleTemps(targetPath string) {
	dir := filepath.Dir(targetPath)
	prefix := filepath.Base(targetPath) + ".nerv-hook.tmp-"
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), prefix) {
			_ = os.Remove(filepath.Join(dir, e.Name()))
		}
	}
}

// ============================================================================
// TOML 托管块（逐字节无损可逆）
// ============================================================================

func tomlBeginPrefix(harness string) string {
	return fmt.Sprintf("# >>> nerv-managed-hook:%s:begin(", harness)
}

func tomlEndLine(harness string) string {
	return fmt.Sprintf("# <<< nerv-managed-hook:%s:end <<<", harness)
}

func applyTOMLManagedBlock(orig []byte, exists bool, harness string) ([]byte, error) {
	// 幂等重跑：若已存在托管块先剥离还原基线并保留 created 标记
	base := orig
	created := !exists
	if exists {
		stripped, wasCreated, found := stripTOMLManagedBlock(orig, harness)
		if found {
			base = stripped
			created = wasCreated
		}
	}

	pad := 0
	var out bytes.Buffer
	out.Write(base)
	if len(base) > 0 && base[len(base)-1] != '\n' {
		out.WriteByte('\n')
		pad = 1
	}
	createdFlag := 0
	if created {
		createdFlag = 1
	}
	fmt.Fprintf(&out, "%screated=%d,pad=%d) >>>\n", tomlBeginPrefix(harness), createdFlag, pad)
	fmt.Fprintf(&out, "[%s]\n", hookManagedJSONKey)
	fmt.Fprintf(&out, "harness = %q\n", harness)
	out.WriteString("notify = [\"nervctl\", \"notify\", \"self\"]\n")
	fmt.Fprintf(&out, "%s\n", tomlEndLine(harness))
	return out.Bytes(), nil
}

func stripTOMLManagedBlock(data []byte, harness string) (restored []byte, removeFile bool, found bool) {
	beginMarker := []byte(tomlBeginPrefix(harness))
	endMarker := []byte(tomlEndLine(harness))

	start := bytes.Index(data, beginMarker)
	if start < 0 {
		return data, false, false
	}
	// 解析 begin 行中的 created/pad 元数据
	lineEndRel := bytes.IndexByte(data[start:], '\n')
	if lineEndRel < 0 {
		return data, false, false
	}
	header := string(data[start : start+lineEndRel])
	created := strings.Contains(header, "created=1")
	pad := strings.Contains(header, "pad=1")

	endPosRel := bytes.Index(data[start:], endMarker)
	if endPosRel < 0 {
		return data, false, false
	}
	blockEnd := start + endPosRel + len(endMarker)
	if blockEnd < len(data) && data[blockEnd] == '\n' {
		blockEnd++
	}

	blockStart := start
	if pad && blockStart > 0 && data[blockStart-1] == '\n' {
		blockStart--
	}

	out := make([]byte, 0, len(data)-(blockEnd-blockStart))
	out = append(out, data[:blockStart]...)
	out = append(out, data[blockEnd:]...)
	if created && len(out) == 0 {
		return nil, true, true
	}
	return out, false, true
}

// ============================================================================
// JSON 托管键（原始字节零重排插入与剥离，100% SHA-256 可逆）
// ============================================================================

func applyJSONManagedKey(orig []byte, exists bool, harness string) ([]byte, error) {
	if !exists {
		created := fmt.Sprintf(`{"%s":{"version":1,"harness":%q,"command":"nervctl notify self","created_file":true}}`+"\n", hookManagedJSONKey, harness)
		return []byte(created), nil
	}

	// 幂等重跑：先剥离已有托管键
	base, wasCreated, found, err := stripJSONManagedKey(orig)
	if err != nil {
		return nil, err
	}
	if found && wasCreated {
		created := fmt.Sprintf(`{"%s":{"version":1,"harness":%q,"command":"nervctl notify self","created_file":true}}`+"\n", hookManagedJSONKey, harness)
		return []byte(created), nil
	}

	// 校验现有文件必须为合法 JSON 对象
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(base, &obj); err != nil || obj == nil {
		return nil, NewCLIError(ExitPreconditionFailed, "precondition_failed", "目标配置文件不是合法 JSON 对象，拒绝覆盖", "请先修复原配置文件语法", "")
	}

	closeIdx := bytes.LastIndexByte(base, '}')
	if closeIdx < 0 {
		return nil, NewCLIError(ExitPreconditionFailed, "precondition_failed", "目标 JSON 文件缺少闭合花括号", "", "")
	}
	prevIdx := closeIdx - 1
	for prevIdx >= 0 && isJSONSpace(base[prevIdx]) {
		prevIdx--
	}
	if prevIdx < 0 {
		return nil, NewCLIError(ExitPreconditionFailed, "precondition_failed", "目标 JSON 结构非法", "", "")
	}

	entry := fmt.Sprintf(`"%s":{"version":1,"harness":%q,"command":"nervctl notify self"}`, hookManagedJSONKey, harness)
	if base[prevIdx] != '{' {
		entry = "," + entry
	}

	out := make([]byte, 0, len(base)+len(entry))
	out = append(out, base[:prevIdx+1]...)
	out = append(out, entry...)
	out = append(out, base[prevIdx+1:]...)
	if !json.Valid(out) {
		return nil, fmt.Errorf("插入托管键后生成了非法 JSON")
	}
	return out, nil
}

// stripJSONManagedKey 在原始 JSON 字节流中精确定位顶层 "nerv_managed_hook" 键值对并无损移除。
func stripJSONManagedKey(data []byte) (restored []byte, removeFile bool, found bool, err error) {
	span, ok, err := findTopLevelJSONKeySpan(data, hookManagedJSONKey)
	if err != nil {
		return nil, false, false, err
	}
	if !ok {
		return data, false, false, nil
	}

	// 判断是否是由 nerv 新建且无任何其他键的托管文件
	var valObj struct {
		CreatedFile bool `json:"created_file"`
	}
	_ = json.Unmarshal(data[span.valStart:span.valEnd], &valObj)
	if valObj.CreatedFile && !span.hasOtherKeys {
		return nil, true, true, nil
	}

	cutStart := span.keyStart
	cutEnd := span.valEnd
	if span.leadingComma >= 0 {
		cutStart = span.leadingComma
	} else if span.trailingComma >= 0 {
		cutEnd = span.trailingComma + 1
	}

	out := make([]byte, 0, len(data)-(cutEnd-cutStart))
	out = append(out, data[:cutStart]...)
	out = append(out, data[cutEnd:]...)
	if !json.Valid(out) {
		return nil, false, false, fmt.Errorf("卸载托管键后 JSON 校验失败")
	}
	return out, false, true, nil
}

type jsonKeySpan struct {
	keyStart      int
	valStart      int
	valEnd        int
	leadingComma  int
	trailingComma int
	hasOtherKeys  bool
}

// findTopLevelJSONKeySpan 扫描顶层 JSON 对象，定位指定键的精确原始字节区间（零重排、保留原格式）。
func findTopLevelJSONKeySpan(data []byte, targetKey string) (jsonKeySpan, bool, error) {
	i := skipJSONSpace(data, 0)
	if i >= len(data) || data[i] != '{' {
		return jsonKeySpan{}, false, NewCLIError(ExitPreconditionFailed, "precondition_failed", "目标配置文件不是合法 JSON 对象", "", "")
	}
	i++

	var foundSpan jsonKeySpan
	found := false
	keyCount := 0
	prevComma := -1

	for {
		i = skipJSONSpace(data, i)
		if i >= len(data) {
			return jsonKeySpan{}, false, NewCLIError(ExitPreconditionFailed, "precondition_failed", "JSON 对象未正常闭合", "", "")
		}
		if data[i] == '}' {
			break
		}
		if data[i] != '"' {
			return jsonKeySpan{}, false, NewCLIError(ExitPreconditionFailed, "precondition_failed", "JSON 对象键名格式非法", "", "")
		}

		keyStart := i
		keyEnd, err := scanJSONStringEnd(data, i)
		if err != nil {
			return jsonKeySpan{}, false, err
		}
		var keyName string
		if err := json.Unmarshal(data[keyStart:keyEnd], &keyName); err != nil {
			return jsonKeySpan{}, false, err
		}

		i = skipJSONSpace(data, keyEnd)
		if i >= len(data) || data[i] != ':' {
			return jsonKeySpan{}, false, NewCLIError(ExitPreconditionFailed, "precondition_failed", "JSON 键值缺少冒号", "", "")
		}
		valStart := skipJSONSpace(data, i+1)
		valEnd, err := scanJSONValueEnd(data, valStart)
		if err != nil {
			return jsonKeySpan{}, false, err
		}

		keyCount++
		nextIdx := skipJSONSpace(data, valEnd)
		trailingComma := -1
		if nextIdx < len(data) && data[nextIdx] == ',' {
			trailingComma = nextIdx
		}

		if keyName == targetKey {
			found = true
			foundSpan = jsonKeySpan{
				keyStart:      keyStart,
				valStart:      valStart,
				valEnd:        valEnd,
				leadingComma:  prevComma,
				trailingComma: trailingComma,
			}
		}

		if trailingComma >= 0 {
			prevComma = trailingComma
			i = trailingComma + 1
			continue
		}
		i = nextIdx
		break
	}

	if found {
		foundSpan.hasOtherKeys = keyCount > 1
	}
	return foundSpan, found, nil
}

func isJSONSpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r'
}

func skipJSONSpace(data []byte, i int) int {
	for i < len(data) && isJSONSpace(data[i]) {
		i++
	}
	return i
}

func scanJSONStringEnd(data []byte, start int) (int, error) {
	if start >= len(data) || data[start] != '"' {
		return 0, fmt.Errorf("期望 JSON 字符串起始引号")
	}
	for i := start + 1; i < len(data); i++ {
		if data[i] == '\\' {
			i++
			continue
		}
		if data[i] == '"' {
			return i + 1, nil
		}
	}
	return 0, fmt.Errorf("JSON 字符串未闭合")
}

func scanJSONValueEnd(data []byte, start int) (int, error) {
	if start >= len(data) {
		return 0, fmt.Errorf("JSON 值意外结束")
	}
	switch data[start] {
	case '"':
		return scanJSONStringEnd(data, start)
	case '{', '[':
		openChar := data[start]
		closeChar := byte('}')
		if openChar == '[' {
			closeChar = ']'
		}
		depth := 0
		for i := start; i < len(data); i++ {
			if data[i] == '"' {
				end, err := scanJSONStringEnd(data, i)
				if err != nil {
					return 0, err
				}
				i = end - 1
				continue
			}
			if data[i] == openChar {
				depth++
			} else if data[i] == closeChar {
				depth--
				if depth == 0 {
					return i + 1, nil
				}
			}
		}
		return 0, fmt.Errorf("JSON 复合值未闭合")
	default:
		i := start
		for i < len(data) && !isJSONSpace(data[i]) && data[i] != ',' && data[i] != '}' && data[i] != ']' {
			i++
		}
		return i, nil
	}
}
