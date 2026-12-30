package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"slices"
	"strings"

	"github.com/lose4578/nerv-swarm/vnext/app"
	"github.com/lose4578/nerv-swarm/vnext/launcher"
)

// DoctorReport 是 `nerv-swarm doctor` 的结构化体检结果（同步用于中文文本渲染与 --json 输出）。
type DoctorReport struct {
	Version    string                 `json:"version"`
	Overall    string                 `json:"overall"` // ok | warn | error
	Binaries   []launcher.BinaryCheck `json:"binaries"`
	RLimitAS   DoctorRLimitReport     `json:"rlimit_as"`
	Proxy      DoctorProxyReport      `json:"proxy"`
	HarnessEnv DoctorHarnessEnvReport `json:"harness_env"`
	Launchers  DoctorLaunchersReport  `json:"launchers"`
}

// DoctorRLimitReport 描述 RLIMIT_AS 软硬限诊断状态。
type DoctorRLimitReport struct {
	Status        string `json:"status"` // ok | warn | error
	Supported     bool   `json:"supported"`
	Soft          string `json:"soft"`
	Hard          string `json:"hard"`
	SoftBytes     uint64 `json:"soft_bytes"`
	HardBytes     uint64 `json:"hard_bytes"`
	SoftUnlimited bool   `json:"soft_unlimited"`
	HardUnlimited bool   `json:"hard_unlimited"`
	MinGiB        uint64 `json:"min_gib"`
	CanAutoRaise  bool   `json:"can_auto_raise"`
	Detail        string `json:"detail"`
	Hint          string `json:"hint,omitempty"`
}

// DoctorProxyReport 描述当前环境变量中的代理配置与潜在冲突。
type DoctorProxyReport struct {
	Status    string            `json:"status"` // ok | warn
	Variables map[string]string `json:"variables,omitempty"`
	Conflicts []string          `json:"conflicts,omitempty"`
	Detail    string            `json:"detail"`
	Hint      string            `json:"hint,omitempty"`
}

// DoctorHarnessEnvReport 描述 harnesses.json 自动探测或显式加载状态。
type DoctorHarnessEnvReport struct {
	Status       string   `json:"status"` // ok | error
	Loaded       bool     `json:"loaded"`
	Source       string   `json:"source"` // explicit | auto | none
	Path         string   `json:"path,omitempty"`
	Harnesses    []string `json:"harnesses,omitempty"`
	CheckedPaths []string `json:"checked_paths,omitempty"`
	Detail       string   `json:"detail"`
	Error        string   `json:"error,omitempty"`
	Hint         string   `json:"hint,omitempty"`
}

// DoctorLaunchersReport 描述 launchers.json 自动探测或显式加载状态。
type DoctorLaunchersReport struct {
	Status       string   `json:"status"` // ok | error
	Loaded       bool     `json:"loaded"`
	Source       string   `json:"source"` // explicit | auto | none
	Path         string   `json:"path,omitempty"`
	Launchers    []string `json:"launchers,omitempty"`
	CheckedPaths []string `json:"checked_paths,omitempty"`
	Detail       string   `json:"detail"`
	Error        string   `json:"error,omitempty"`
}

type doctorDeps struct {
	defaultDataDir func() (string, error)
	probeBinaries  func(context.Context) []launcher.BinaryCheck
	queryRLimit    func() (launcher.AddressSpaceLimitStatus, error)
	lookupEnv      func(string) (string, bool)
}

func defaultDoctorDeps() doctorDeps {
	return doctorDeps{
		defaultDataDir: app.DefaultDataDir,
		probeBinaries:  launcher.ProbeDoctorBinaries,
		queryRLimit:    launcher.QueryAddressSpaceLimitStatus,
		lookupEnv:      os.LookupEnv,
	}
}

func runDoctor(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	return runDoctorWithDeps(ctx, args, stdout, stderr, defaultDoctorDeps())
}

func runDoctorWithDeps(ctx context.Context, args []string, stdout, stderr io.Writer, deps doctorDeps) error {
	defaultData, err := deps.defaultDataDir()
	if err != nil {
		return err
	}
	fs := flag.NewFlagSet("nerv-swarm doctor", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dataDir := fs.String("data-dir", defaultData, "持久化状态与对象柜目录")
	harnessEnvPath := fs.String("harness-env", "", "可选：按 Harness 隔离环境变量的 JSON 配置文件路径（默认自动探测 harnesses.json）")
	launchersPath := fs.String("launchers", "", "可选：自定义 CLI 启动器模板 JSON 配置文件路径（默认自动探测 launchers.json）")
	jsonOut := fs.Bool("json", false, "以 JSON 格式输出体检报告")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}

	resolvedDataDir, err := resolveLocalPath(*dataDir)
	if err != nil {
		return err
	}

	report := collectDoctorReport(ctx, *harnessEnvPath, *launchersPath, resolvedDataDir, defaultData, deps)
	if *jsonOut {
		enc := json.NewEncoder(stdout)
		enc.SetEscapeHTML(false)
		enc.SetIndent("", "  ")
		return enc.Encode(report)
	}
	return renderDoctorText(stdout, report)
}

func collectDoctorReport(ctx context.Context, explicitHarnessEnv, explicitLaunchers, resolvedDataDir, defaultDataDir string, deps doctorDeps) DoctorReport {
	binaries := deps.probeBinaries(ctx)
	rlimitStatus, rlimitErr := deps.queryRLimit()
	rlimitRep := evaluateDoctorRLimit(rlimitStatus, rlimitErr)
	proxyRep := evaluateDoctorProxy(deps.lookupEnv)
	harnessRep := inspectHarnessEnv(explicitHarnessEnv, resolvedDataDir, defaultDataDir, len(proxyRep.Conflicts) > 0)
	launchersRep := inspectCustomLaunchers(explicitLaunchers, resolvedDataDir, defaultDataDir)

	overall := "ok"
	hasAnyBinary := false
	for _, b := range binaries {
		if b.Available {
			hasAnyBinary = true
			break
		}
	}
	statuses := []string{rlimitRep.Status, proxyRep.Status, harnessRep.Status, launchersRep.Status}
	if !hasAnyBinary {
		statuses = append(statuses, "warn")
	}
	for _, st := range statuses {
		if st == "error" {
			overall = "error"
			break
		}
		if st == "warn" {
			overall = "warn"
		}
	}

	return DoctorReport{
		Version:    app.Version,
		Overall:    overall,
		Binaries:   binaries,
		RLimitAS:   rlimitRep,
		Proxy:      proxyRep,
		HarnessEnv: harnessRep,
		Launchers:  launchersRep,
	}
}

func evaluateDoctorRLimit(st launcher.AddressSpaceLimitStatus, queryErr error) DoctorRLimitReport {
	minGiB := st.MinBytes >> 30
	if minGiB == 0 {
		minGiB = 1600
	}
	if queryErr != nil {
		return DoctorRLimitReport{
			Status: "error",
			Soft:   "unknown",
			Hard:   "unknown",
			MinGiB: minGiB,
			Detail: fmt.Sprintf("读取进程 RLIMIT_AS 失败: %v", queryErr),
		}
	}
	if !st.Supported {
		return DoctorRLimitReport{
			Status:    "ok",
			Supported: false,
			Soft:      "unsupported",
			Hard:      "unsupported",
			MinGiB:    minGiB,
			Detail:    "当前平台无 RLIMIT_AS 限制",
		}
	}

	rep := DoctorRLimitReport{
		Supported:     true,
		Soft:          formatRLimitValue(st.SoftUnlimited, st.SoftBytes),
		Hard:          formatRLimitValue(st.HardUnlimited, st.HardBytes),
		SoftBytes:     st.SoftBytes,
		HardBytes:     st.HardBytes,
		SoftUnlimited: st.SoftUnlimited,
		HardUnlimited: st.HardUnlimited,
		MinGiB:        minGiB,
		CanAutoRaise:  st.CanAutoRaise,
	}
	switch {
	case st.Sufficient:
		rep.Status = "ok"
		rep.Detail = fmt.Sprintf("软限满足 codex V8 Sandbox 启动要求（>= %d GiB / unlimited）", minGiB)
	case st.CanAutoRaise:
		rep.Status = "warn"
		rep.Detail = fmt.Sprintf("软限低于 %d GiB 但硬限充足，codex 驱动启动时将自动尝试拉高软限", minGiB)
		rep.Hint = "也可预先执行 `ulimit -v unlimited` 解除当前会话软限"
	default:
		rep.Status = "warn"
		rep.Detail = fmt.Sprintf("软硬限均低于 %d GiB，无法自动拉高，codex 启动将被预检拦截", minGiB)
		rep.Hint = `可通过 systemd-run --user --wait --pipe --collect --setenv=PATH="$PATH" nerv-swarm serve ... 在干净用户单元中启动，或在 /etc/security/limits.conf 中调高 as 限制`
	}
	return rep
}

func formatRLimitValue(unlimited bool, bytes uint64) string {
	if unlimited {
		return "unlimited"
	}
	gib := float64(bytes) / float64(uint64(1)<<30)
	kib := bytes / 1024
	return fmt.Sprintf("%.1f GiB (%d KiB)", gib, kib)
}

var doctorProxyEnvKeys = []string{
	"HTTP_PROXY",
	"http_proxy",
	"HTTPS_PROXY",
	"https_proxy",
	"ALL_PROXY",
	"all_proxy",
	"NO_PROXY",
	"no_proxy",
}

func evaluateDoctorProxy(lookupEnv func(string) (string, bool)) DoctorProxyReport {
	rawVals := make(map[string]string, len(doctorProxyEnvKeys))
	redacted := make(map[string]string, len(doctorProxyEnvKeys))
	for _, key := range doctorProxyEnvKeys {
		val, ok := lookupEnv(key)
		trimmed := strings.TrimSpace(val)
		if !ok || trimmed == "" {
			continue
		}
		rawVals[key] = trimmed
		redacted[key] = redactProxyURL(trimmed)
	}

	if len(rawVals) == 0 {
		return DoctorProxyReport{
			Status: "ok",
			Detail: "未检测到代理环境变量冲突",
		}
	}

	var conflicts []string
	var socksKeys []string
	hasActiveProxy := false
	for _, key := range []string{"HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"} {
		val := rawVals[key]
		if val == "" {
			continue
		}
		hasActiveProxy = true
		if isSocksProxyURL(val) {
			socksKeys = append(socksKeys, key)
		}
	}
	if len(socksKeys) > 0 {
		conflicts = append(conflicts, fmt.Sprintf("%s 使用了 socks5/socks 协议，部分 Harness CLI（如 claude/codex/opencode）可能报 UnsupportedProxyProtocol 或握手失败", strings.Join(socksKeys, "/")))
	}

	for _, pair := range [][2]string{
		{"HTTP_PROXY", "http_proxy"},
		{"HTTPS_PROXY", "https_proxy"},
		{"ALL_PROXY", "all_proxy"},
	} {
		upper, lower := rawVals[pair[0]], rawVals[pair[1]]
		if upper != "" && lower != "" && upper != lower {
			conflicts = append(conflicts, fmt.Sprintf("%s 与 %s 取值不一致，不同语言运行时可能路由到不同代理", pair[0], pair[1]))
		}
	}

	if hasActiveProxy {
		missingLoopback := missingLoopbackInNoProxy(rawVals["NO_PROXY"], rawVals["no_proxy"])
		if len(missingLoopback) > 0 {
			conflicts = append(conflicts, fmt.Sprintf("NO_PROXY/no_proxy 缺少本机回环放行项（%s）；受管子进程会自动补齐，但宿主命令行直连本地端点可能被代理劫持", strings.Join(missingLoopback, ", ")))
		}
	}

	if len(conflicts) == 0 {
		return DoctorProxyReport{
			Status:    "ok",
			Variables: redacted,
			Detail:    "已配置代理环境变量，未发现 socks5、大小写不一致或回环 NO_PROXY 冲突",
		}
	}

	return DoctorProxyReport{
		Status:    "warn",
		Variables: redacted,
		Conflicts: conflicts,
		Detail:    fmt.Sprintf("检测到 %d 项潜在代理环境变量冲突", len(conflicts)),
		Hint:      "在 harnesses.json 中按 Harness 配置 set/unset 隔离代理（例如改用 http:// 代理或 unset ALL_PROXY/all_proxy），并在宿主环境设置 NO_PROXY=127.0.0.1,localhost,::1",
	}
}

func isSocksProxyURL(raw string) bool {
	lower := strings.ToLower(strings.TrimSpace(raw))
	if strings.HasPrefix(lower, "socks") {
		return true
	}
	u, err := url.Parse(raw)
	if err != nil {
		return false
	}
	return strings.HasPrefix(strings.ToLower(u.Scheme), "socks")
}

func redactProxyURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.User == nil {
		return raw
	}
	return u.Redacted()
}

func missingLoopbackInNoProxy(upper, lower string) []string {
	combined := upper
	if lower != "" {
		if combined != "" {
			combined += "," + lower
		} else {
			combined = lower
		}
	}
	seen := make(map[string]struct{})
	for _, item := range strings.Split(combined, ",") {
		trimmed := strings.ToLower(strings.TrimSpace(item))
		if trimmed != "" {
			seen[trimmed] = struct{}{}
		}
	}
	var missing []string
	for _, req := range []string{"127.0.0.1", "localhost"} {
		if _, ok := seen[req]; !ok {
			missing = append(missing, req)
		}
	}
	return missing
}

func inspectHarnessEnv(explicitPath, resolvedDataDir, defaultDataDir string, hasProxyConflict bool) DoctorHarnessEnvReport {
	if explicit := strings.TrimSpace(explicitPath); explicit != "" {
		path, err := resolveLocalPath(explicit)
		if err != nil {
			return DoctorHarnessEnvReport{
				Status: "error",
				Source: "explicit",
				Path:   explicit,
				Detail: "显式指定的 --harness-env 路径解析失败",
				Error:  err.Error(),
			}
		}
		if _, err := os.Stat(path); err != nil {
			return DoctorHarnessEnvReport{
				Status: "error",
				Source: "explicit",
				Path:   path,
				Detail: fmt.Sprintf("显式指定的 --harness-env 文件不可用: %s", path),
				Error:  err.Error(),
			}
		}
		specs, err := launcher.LoadHarnessEnvFile(path)
		if err != nil {
			return DoctorHarnessEnvReport{
				Status: "error",
				Source: "explicit",
				Path:   path,
				Detail: fmt.Sprintf("解析 harnesses.json 失败: %s", path),
				Error:  err.Error(),
			}
		}
		return loadedHarnessEnvReport("explicit", path, specs)
	}

	candidates := configDiscoveryCandidates(resolvedDataDir, defaultDataDir, defaultHarnessesFilename)
	for _, cand := range candidates {
		_, err := os.Stat(cand)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return DoctorHarnessEnvReport{
				Status:       "error",
				Source:       "auto",
				Path:         cand,
				CheckedPaths: candidates,
				Detail:       fmt.Sprintf("检查 harnesses.json 失败: %s", cand),
				Error:        err.Error(),
			}
		}
		specs, err := launcher.LoadHarnessEnvFile(cand)
		if err != nil {
			return DoctorHarnessEnvReport{
				Status:       "error",
				Source:       "auto",
				Path:         cand,
				CheckedPaths: candidates,
				Detail:       fmt.Sprintf("解析 harnesses.json 失败: %s", cand),
				Error:        err.Error(),
			}
		}
		rep := loadedHarnessEnvReport("auto", cand, specs)
		rep.CheckedPaths = candidates
		return rep
	}

	rep := DoctorHarnessEnvReport{
		Status:       "ok",
		Loaded:       false,
		Source:       "none",
		CheckedPaths: candidates,
		Detail:       "未检测到 harnesses.json（默认继承宿主环境变量）",
	}
	if hasProxyConflict && len(candidates) > 0 {
		rep.Hint = fmt.Sprintf("当前存在代理冲突，可在 %s 中按 Harness 隔离代理配置", candidates[0])
	}
	return rep
}

func loadedHarnessEnvReport(source, path string, specs map[string]launcher.HarnessEnvSpec) DoctorHarnessEnvReport {
	names := make([]string, 0, len(specs))
	for name := range specs {
		names = append(names, name)
	}
	slices.Sort(names)

	detail := fmt.Sprintf("已加载 (%s): %s（未配置任何 Harness 覆盖规则）", source, path)
	if len(names) > 0 {
		detail = fmt.Sprintf("已加载 (%s): %s（配置 %d 个 Harness: %s）", source, path, len(names), strings.Join(names, ", "))
	}
	return DoctorHarnessEnvReport{
		Status:    "ok",
		Loaded:    true,
		Source:    source,
		Path:      path,
		Harnesses: names,
		Detail:    detail,
	}
}

func inspectCustomLaunchers(explicitPath, resolvedDataDir, defaultDataDir string) DoctorLaunchersReport {
	if explicit := strings.TrimSpace(explicitPath); explicit != "" {
		path, err := resolveLocalPath(explicit)
		if err != nil {
			return DoctorLaunchersReport{
				Status: "error",
				Source: "explicit",
				Path:   explicit,
				Detail: "显式指定的 --launchers 路径解析失败",
				Error:  err.Error(),
			}
		}
		if _, err := os.Stat(path); err != nil {
			return DoctorLaunchersReport{
				Status: "error",
				Source: "explicit",
				Path:   path,
				Detail: fmt.Sprintf("显式指定的 --launchers 文件不可用: %s", path),
				Error:  err.Error(),
			}
		}
		specs, err := launcher.LoadCustomLaunchersFile(path)
		if err != nil {
			return DoctorLaunchersReport{
				Status: "error",
				Source: "explicit",
				Path:   path,
				Detail: fmt.Sprintf("解析 launchers.json 失败: %s", path),
				Error:  err.Error(),
			}
		}
		return loadedCustomLaunchersReport("explicit", path, specs)
	}

	candidates := configDiscoveryCandidates(resolvedDataDir, defaultDataDir, defaultLaunchersFilename)
	for _, cand := range candidates {
		_, err := os.Stat(cand)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return DoctorLaunchersReport{
				Status:       "error",
				Source:       "auto",
				Path:         cand,
				CheckedPaths: candidates,
				Detail:       fmt.Sprintf("检查 launchers.json 失败: %s", cand),
				Error:        err.Error(),
			}
		}
		specs, err := launcher.LoadCustomLaunchersFile(cand)
		if err != nil {
			return DoctorLaunchersReport{
				Status:       "error",
				Source:       "auto",
				Path:         cand,
				CheckedPaths: candidates,
				Detail:       fmt.Sprintf("解析 launchers.json 失败: %s", cand),
				Error:        err.Error(),
			}
		}
		rep := loadedCustomLaunchersReport("auto", cand, specs)
		rep.CheckedPaths = candidates
		return rep
	}

	return DoctorLaunchersReport{
		Status:       "ok",
		Loaded:       false,
		Source:       "none",
		CheckedPaths: candidates,
		Detail:       "未检测到 launchers.json（仅使用内置 6 套启动器）",
	}
}

func loadedCustomLaunchersReport(source, path string, specs map[string]launcher.CustomSpec) DoctorLaunchersReport {
	names := make([]string, 0, len(specs))
	for name := range specs {
		names = append(names, name)
	}
	slices.Sort(names)

	detail := fmt.Sprintf("已加载 (%s): %s（未配置任何自定义启动器）", source, path)
	if len(names) > 0 {
		detail = fmt.Sprintf("已加载 (%s): %s（配置 %d 个自定义启动器: %s）", source, path, len(names), strings.Join(names, ", "))
	}
	return DoctorLaunchersReport{
		Status:    "ok",
		Loaded:    true,
		Source:    source,
		Path:      path,
		Launchers: names,
		Detail:    detail,
	}
}

func renderDoctorText(w io.Writer, r DoctorReport) error {
	var b strings.Builder
	fmt.Fprintf(&b, "nerv-swarm 环境体检报告 (%s)\n\n", r.Version)

	b.WriteString("[1/5] Harness 二进制可用性\n")
	for _, bin := range r.Binaries {
		if bin.Available {
			ver := strings.TrimSpace(bin.Version)
			if ver != "" {
				fmt.Fprintf(&b, "  [OK]   %-11s -> %s (%s)\n", bin.Harness, bin.Path, ver)
			} else {
				fmt.Fprintf(&b, "  [OK]   %-11s -> %s\n", bin.Harness, bin.Path)
			}
		} else {
			fmt.Fprintf(&b, "  [MISS] %-11s -> 未安装（PATH 中未找到 %s）\n", bin.Harness, bin.Binary)
		}
	}

	b.WriteString("\n[2/5] RLIMIT_AS 软硬限状态\n")
	fmt.Fprintf(&b, "  [%s] 软限=%s, 硬限=%s — %s\n", statusTag(r.RLimitAS.Status), r.RLimitAS.Soft, r.RLimitAS.Hard, r.RLimitAS.Detail)
	if r.RLimitAS.Hint != "" {
		fmt.Fprintf(&b, "         建议: %s\n", r.RLimitAS.Hint)
	}

	b.WriteString("\n[3/5] 代理环境变量冲突检查\n")
	fmt.Fprintf(&b, "  [%s] %s\n", statusTag(r.Proxy.Status), r.Proxy.Detail)
	for _, c := range r.Proxy.Conflicts {
		fmt.Fprintf(&b, "         - %s\n", c)
	}
	if len(r.Proxy.Variables) > 0 {
		parts := make([]string, 0, len(r.Proxy.Variables))
		for _, k := range doctorProxyEnvKeys {
			if v, ok := r.Proxy.Variables[k]; ok {
				parts = append(parts, fmt.Sprintf("%s=%s", k, v))
			}
		}
		fmt.Fprintf(&b, "         当前变量: %s\n", strings.Join(parts, ", "))
	}
	if r.Proxy.Hint != "" {
		fmt.Fprintf(&b, "         建议: %s\n", r.Proxy.Hint)
	}

	b.WriteString("\n[4/5] harnesses.json 加载状态\n")
	fmt.Fprintf(&b, "  [%s] %s\n", statusTag(r.HarnessEnv.Status), r.HarnessEnv.Detail)
	if r.HarnessEnv.Error != "" {
		fmt.Fprintf(&b, "         错误: %s\n", r.HarnessEnv.Error)
	}
	if r.HarnessEnv.Hint != "" {
		fmt.Fprintf(&b, "         建议: %s\n", r.HarnessEnv.Hint)
	}

	b.WriteString("\n[5/5] launchers.json 自定义启动器状态\n")
	fmt.Fprintf(&b, "  [%s] %s\n", statusTag(r.Launchers.Status), r.Launchers.Detail)
	if r.Launchers.Error != "" {
		fmt.Fprintf(&b, "         错误: %s\n", r.Launchers.Error)
	}

	fmt.Fprintf(&b, "\n体检结论: %s\n", strings.ToUpper(r.Overall))
	_, err := io.WriteString(w, b.String())
	return err
}

func statusTag(st string) string {
	switch strings.ToLower(st) {
	case "ok":
		return "OK"
	case "warn":
		return "WARN"
	case "error":
		return "ERR"
	default:
		return strings.ToUpper(st)
	}
}
