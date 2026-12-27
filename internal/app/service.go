package app

import (
	"bytes"
	"context"
	"encoding/xml"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

type serviceScope string

const (
	serviceScopeUser   serviceScope = "user"
	serviceScopeSystem serviceScope = "system"
)

type serviceAction string

const (
	serviceActionInstall   serviceAction = "install"
	serviceActionUninstall serviceAction = "uninstall"
	serviceActionStatus    serviceAction = "status"
)

// serviceSpec 描述一次 nervd 系统服务管理操作的完整规范参数。
type serviceSpec struct {
	Action     serviceAction
	Role       Role
	Scope      serviceScope
	ConfigPath string
	DataDir    string
	BinPath    string
	DryRun     bool
	HomeDir    string
	XDGConfig  string
	UnitDir    string // 仅测试覆盖用，留空则按 Scope 计算标准路径
}

// serviceCmdRunner 抽象外部服务管理器命令执行，便于单测注入而不触碰宿主机服务管理器。
type serviceCmdRunner func(ctx context.Context, name string, args ...string) ([]byte, error)

func defaultServiceCmdRunner(ctx context.Context, name string, args ...string) ([]byte, error) {
	return exec.CommandContext(ctx, name, args...).CombinedOutput()
}

// RunServiceArgs 解析并执行 `nervd service <install|uninstall|status>` 子命令。
func RunServiceArgs(ctx context.Context, args []string) error {
	return runServiceArgs(ctx, args, os.Stdout, defaultServiceCmdRunner)
}

func runServiceArgs(ctx context.Context, args []string, out io.Writer, runner serviceCmdRunner) error {
	spec, err := parseServiceArgs(args)
	if err != nil {
		return err
	}
	return runPlatformService(ctx, spec, out, runner)
}

func parseServiceArgs(args []string) (serviceSpec, error) {
	if len(args) == 0 {
		return serviceSpec{}, fmt.Errorf("请指定操作：nervd service <install|uninstall|status> [--role standalone|hub|node] [--scope user|system] [--config <path>] [--data-dir <dir>] [--bin <path>] [--dry-run]")
	}

	action := serviceAction(strings.TrimSpace(args[0]))
	switch action {
	case serviceActionInstall, serviceActionUninstall, serviceActionStatus:
	default:
		return serviceSpec{}, fmt.Errorf("不支持的 service 操作 %q（可选：install | uninstall | status）", args[0])
	}

	fs := flag.NewFlagSet("nervd-service-"+string(action), flag.ContinueOnError)
	var roleRaw, scopeRaw, configPath, dataDir, binPath string
	var dryRun bool
	fs.StringVar(&roleRaw, "role", string(RoleStandalone), "服务运行角色：standalone | hub | node")
	fs.StringVar(&scopeRaw, "scope", string(serviceScopeUser), "服务安装作用域：user | system")
	fs.StringVar(&configPath, "config", "", "可选 nervd.toml 配置文件路径")
	fs.StringVar(&dataDir, "data-dir", "", "可选持久化数据目录路径")
	fs.StringVar(&binPath, "bin", "", "可选 nervd 可执行文件路径（默认使用当前可执行文件）")
	fs.BoolVar(&dryRun, "dry-run", false, "仅打印生成的服务配置与待执行命令，不写文件也不调用系统服务管理器")

	if err := fs.Parse(args[1:]); err != nil {
		return serviceSpec{}, err
	}
	if fs.NArg() > 0 {
		return serviceSpec{}, fmt.Errorf("未识别的额外参数: %v", fs.Args())
	}

	role := Role(strings.TrimSpace(roleRaw))
	switch role {
	case RoleStandalone, RoleHub, RoleNode:
	default:
		return serviceSpec{}, fmt.Errorf("不支持的服务角色 %q（仅支持 standalone | hub | node）", roleRaw)
	}

	scope := serviceScope(strings.TrimSpace(scopeRaw))
	switch scope {
	case serviceScopeUser, serviceScopeSystem:
	default:
		return serviceSpec{}, fmt.Errorf("不支持的服务作用域 %q（仅支持 user | system）", scopeRaw)
	}

	resolvedBin, err := resolveServiceBinaryPath(binPath)
	if err != nil {
		return serviceSpec{}, err
	}
	resolvedConfig, err := resolveOptionalAbsPath(configPath)
	if err != nil {
		return serviceSpec{}, fmt.Errorf("解析 --config 路径失败: %w", err)
	}
	resolvedDataDir, err := resolveOptionalAbsPath(dataDir)
	if err != nil {
		return serviceSpec{}, fmt.Errorf("解析 --data-dir 路径失败: %w", err)
	}

	homeDir, err := os.UserHomeDir()
	if err != nil && scope == serviceScopeUser {
		return serviceSpec{}, fmt.Errorf("获取当前用户主目录失败: %w", err)
	}

	spec := serviceSpec{
		Action:     action,
		Role:       role,
		Scope:      scope,
		ConfigPath: resolvedConfig,
		DataDir:    resolvedDataDir,
		BinPath:    resolvedBin,
		DryRun:     dryRun,
		HomeDir:    homeDir,
		XDGConfig:  strings.TrimSpace(os.Getenv("XDG_CONFIG_HOME")),
	}
	if err := validateServiceSpecPaths(spec); err != nil {
		return serviceSpec{}, err
	}
	return spec, nil
}

func resolveServiceBinaryPath(explicit string) (string, error) {
	if p := strings.TrimSpace(explicit); p != "" {
		abs, err := filepath.Abs(expandHomePath(p))
		if err != nil {
			return "", fmt.Errorf("解析 --bin 路径失败: %w", err)
		}
		return abs, nil
	}
	exe, err := os.Executable()
	if err != nil {
		return "", fmt.Errorf("解析当前 nervd 可执行文件路径失败（请显式传 --bin）: %w", err)
	}
	if realPath, err := filepath.EvalSymlinks(exe); err == nil {
		exe = realPath
	}
	return filepath.Abs(exe)
}

func resolveOptionalAbsPath(raw string) (string, error) {
	p := strings.TrimSpace(raw)
	if p == "" {
		return "", nil
	}
	return filepath.Abs(expandHomePath(p))
}

func validateServiceSpecPaths(spec serviceSpec) error {
	for name, val := range map[string]string{
		"bin":      spec.BinPath,
		"config":   spec.ConfigPath,
		"data-dir": spec.DataDir,
		"home":     spec.HomeDir,
	} {
		if strings.ContainsAny(val, "\r\n\x00") {
			return fmt.Errorf("参数 %s 路径包含非法控制字符", name)
		}
	}
	return nil
}

func serviceExecArgs(spec serviceSpec) []string {
	args := []string{spec.BinPath, string(spec.Role)}
	if spec.ConfigPath != "" {
		args = append(args, "--config", spec.ConfigPath)
	}
	if spec.DataDir != "" {
		args = append(args, "--data-dir", spec.DataDir)
	}
	return args
}

func serviceWorkingDir(spec serviceSpec) string {
	if spec.DataDir != "" {
		return spec.DataDir
	}
	if spec.Scope == serviceScopeSystem {
		return filepath.Join("/var/lib/nerv", string(spec.Role))
	}
	if spec.HomeDir != "" {
		return spec.HomeDir
	}
	return "/"
}

// systemdUnitName 返回角色对应的 systemd 服务名。
func systemdUnitName(role Role) string {
	return fmt.Sprintf("nervd-%s.service", role)
}

// systemdUnitPath 返回 systemd unit 文件的目标写入路径。
func systemdUnitPath(spec serviceSpec) (string, error) {
	name := systemdUnitName(spec.Role)
	if spec.UnitDir != "" {
		return filepath.Join(spec.UnitDir, name), nil
	}
	if spec.Scope == serviceScopeSystem {
		return filepath.Join("/etc/systemd/system", name), nil
	}
	if spec.XDGConfig != "" {
		return filepath.Join(spec.XDGConfig, "systemd", "user", name), nil
	}
	if spec.HomeDir == "" {
		return "", fmt.Errorf("无法确定 user 作用域 systemd unit 目录：HOME 为空")
	}
	return filepath.Join(spec.HomeDir, ".config", "systemd", "user", name), nil
}

// escapeSystemdArg 按 systemd.syntax(7) 转义 ExecStart 参数（处理空格、引号、反斜杠、% 与 $）。
func escapeSystemdArg(arg string) string {
	escaped := strings.ReplaceAll(arg, "%", "%%")
	escaped = strings.ReplaceAll(escaped, "$", "$$")
	needsQuote := escaped == "" || strings.ContainsAny(escaped, " \t\"'\\;#")
	if !needsQuote {
		return escaped
	}
	escaped = strings.ReplaceAll(escaped, `\`, `\\`)
	escaped = strings.ReplaceAll(escaped, `"`, `\"`)
	return `"` + escaped + `"`
}

// escapeSystemdValue 转义单值配置项（如 WorkingDirectory）中的 % 占位符。
func escapeSystemdValue(val string) string {
	return strings.ReplaceAll(val, "%", "%%")
}

// renderSystemdUnit 生成 Linux systemd unit 文件内容。
// 遵循 SPEC.md：强制设置 KillMode=process，防止重启 nervd 误杀受管 Agent 进程树。
func renderSystemdUnit(spec serviceSpec) string {
	rawArgs := serviceExecArgs(spec)
	quotedArgs := make([]string, len(rawArgs))
	for i, a := range rawArgs {
		quotedArgs[i] = escapeSystemdArg(a)
	}

	var b strings.Builder
	fmt.Fprintf(&b, "# 由 nervd service 自动生成（role=%s, scope=%s）\n", spec.Role, spec.Scope)
	b.WriteString("[Unit]\n")
	fmt.Fprintf(&b, "Description=nerv daemon (%s)\n", spec.Role)
	if spec.Scope == serviceScopeSystem {
		b.WriteString("After=network-online.target\n")
		b.WriteString("Wants=network-online.target\n")
	} else {
		b.WriteString("After=network.target\n")
	}

	b.WriteString("\n[Service]\n")
	b.WriteString("Type=simple\n")
	fmt.Fprintf(&b, "ExecStart=%s\n", strings.Join(quotedArgs, " "))
	fmt.Fprintf(&b, "WorkingDirectory=%s\n", escapeSystemdValue(serviceWorkingDir(spec)))
	if spec.Scope == serviceScopeSystem && spec.DataDir == "" {
		fmt.Fprintf(&b, "StateDirectory=nerv/%s\n", spec.Role)
	}
	b.WriteString("# 遵循 SPEC.md：仅向 nervd 主进程发终止信号，防重启误杀独立托管的 Agent 进程树\n")
	b.WriteString("KillMode=process\n")
	b.WriteString("Restart=on-failure\n")
	b.WriteString("RestartSec=5s\n")
	b.WriteString("TimeoutStopSec=15s\n")
	b.WriteString("LimitNOFILE=65536\n")
	b.WriteString("StandardOutput=journal\n")
	b.WriteString("StandardError=journal\n")
	fmt.Fprintf(&b, "SyslogIdentifier=nervd-%s\n", spec.Role)

	b.WriteString("\n[Install]\n")
	if spec.Scope == serviceScopeSystem {
		b.WriteString("WantedBy=multi-user.target\n")
	} else {
		b.WriteString("WantedBy=default.target\n")
	}
	return b.String()
}

// launchdLabel 返回角色对应的 macOS launchd Label。
func launchdLabel(role Role) string {
	return fmt.Sprintf("dev.nerv.%s", role)
}

// launchdPlistPath 返回 macOS launchd plist 文件的目标写入路径。
func launchdPlistPath(spec serviceSpec) (string, error) {
	name := launchdLabel(spec.Role) + ".plist"
	if spec.UnitDir != "" {
		return filepath.Join(spec.UnitDir, name), nil
	}
	if spec.Scope == serviceScopeSystem {
		return filepath.Join("/Library/LaunchDaemons", name), nil
	}
	if spec.HomeDir == "" {
		return "", fmt.Errorf("无法确定 user 作用域 LaunchAgents 目录：HOME 为空")
	}
	return filepath.Join(spec.HomeDir, "Library", "LaunchAgents", name), nil
}

func launchdLogDir(spec serviceSpec) string {
	if spec.Scope == serviceScopeSystem {
		return "/var/log/nerv"
	}
	if spec.HomeDir != "" {
		return filepath.Join(spec.HomeDir, "Library", "Logs", "nerv")
	}
	return "/tmp/nerv-logs"
}

func xmlEscapeString(s string) string {
	var buf bytes.Buffer
	_ = xml.EscapeText(&buf, []byte(s))
	return buf.String()
}

// renderLaunchdPlist 生成合法的 macOS launchd XML plist 内容。
// 设置 AbandonProcessGroup=true 对应 Linux KillMode=process，防重启 nervd 误杀受管 Agent 进程树。
func renderLaunchdPlist(spec serviceSpec) string {
	label := launchdLabel(spec.Role)
	execArgs := serviceExecArgs(spec)
	logDir := launchdLogDir(spec)
	outLog := filepath.Join(logDir, fmt.Sprintf("nervd-%s.out.log", spec.Role))
	errLog := filepath.Join(logDir, fmt.Sprintf("nervd-%s.err.log", spec.Role))

	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?>` + "\n")
	b.WriteString(`<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">` + "\n")
	b.WriteString(`<plist version="1.0">` + "\n")
	b.WriteString("<dict>\n")
	b.WriteString("  <key>Label</key>\n")
	fmt.Fprintf(&b, "  <string>%s</string>\n", xmlEscapeString(label))
	b.WriteString("  <key>ProgramArguments</key>\n")
	b.WriteString("  <array>\n")
	for _, a := range execArgs {
		fmt.Fprintf(&b, "    <string>%s</string>\n", xmlEscapeString(a))
	}
	b.WriteString("  </array>\n")
	b.WriteString("  <key>WorkingDirectory</key>\n")
	fmt.Fprintf(&b, "  <string>%s</string>\n", xmlEscapeString(serviceWorkingDir(spec)))
	b.WriteString("  <key>RunAtLoad</key>\n")
	b.WriteString("  <true/>\n")
	b.WriteString("  <key>KeepAlive</key>\n")
	b.WriteString("  <dict>\n")
	b.WriteString("    <key>SuccessfulExit</key>\n")
	b.WriteString("    <false/>\n")
	b.WriteString("  </dict>\n")
	b.WriteString("  <key>AbandonProcessGroup</key>\n")
	b.WriteString("  <true/>\n")
	b.WriteString("  <key>StandardOutPath</key>\n")
	fmt.Fprintf(&b, "  <string>%s</string>\n", xmlEscapeString(outLog))
	b.WriteString("  <key>StandardErrorPath</key>\n")
	fmt.Fprintf(&b, "  <string>%s</string>\n", xmlEscapeString(errLog))
	b.WriteString("</dict>\n")
	b.WriteString("</plist>\n")
	return b.String()
}
