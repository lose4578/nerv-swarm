package app

import (
	"bytes"
	"context"
	"encoding/xml"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestServiceRenderSystemdUnitUserVsSystem(t *testing.T) {
	userSpec := serviceSpec{
		Action:     serviceActionInstall,
		Role:       RoleStandalone,
		Scope:      serviceScopeUser,
		BinPath:    "/usr/local/bin/nervd",
		ConfigPath: "/home/alice/.config/nerv/standalone.toml",
		HomeDir:    "/home/alice",
	}
	userUnit := renderSystemdUnit(userSpec)

	for _, want := range []string{
		"Description=nerv daemon (standalone)",
		"After=network.target",
		"ExecStart=/usr/local/bin/nervd standalone --config /home/alice/.config/nerv/standalone.toml",
		"WorkingDirectory=/home/alice",
		"KillMode=process",
		"Restart=on-failure",
		"SyslogIdentifier=nervd-standalone",
		"WantedBy=default.target",
	} {
		if !strings.Contains(userUnit, want) {
			t.Fatalf("user systemd unit 缺少预期字段 %q:\n%s", want, userUnit)
		}
	}
	if strings.Contains(userUnit, "WantedBy=multi-user.target") || strings.Contains(userUnit, "StateDirectory=") {
		t.Fatalf("user systemd unit 不应包含 system 作用域字段:\n%s", userUnit)
	}

	userPath, err := systemdUnitPath(userSpec)
	if err != nil {
		t.Fatalf("计算 user unit 路径失败: %v", err)
	}
	if userPath != "/home/alice/.config/systemd/user/nervd-standalone.service" {
		t.Fatalf("user unit 路径不符预期: %s", userPath)
	}

	// 验证 system 作用域差异（路径、WantedBy、After/Wants、StateDirectory）
	sysSpec := serviceSpec{
		Action:  serviceActionInstall,
		Role:    RoleHub,
		Scope:   serviceScopeSystem,
		BinPath: "/usr/local/bin/nervd",
	}
	sysUnit := renderSystemdUnit(sysSpec)

	for _, want := range []string{
		"Description=nerv daemon (hub)",
		"After=network-online.target",
		"Wants=network-online.target",
		"ExecStart=/usr/local/bin/nervd hub",
		"WorkingDirectory=/var/lib/nerv/hub",
		"StateDirectory=nerv/hub",
		"KillMode=process",
		"Restart=on-failure",
		"WantedBy=multi-user.target",
	} {
		if !strings.Contains(sysUnit, want) {
			t.Fatalf("system systemd unit 缺少预期字段 %q:\n%s", want, sysUnit)
		}
	}
	sysPath, err := systemdUnitPath(sysSpec)
	if err != nil {
		t.Fatalf("计算 system unit 路径失败: %v", err)
	}
	if sysPath != "/etc/systemd/system/nervd-hub.service" {
		t.Fatalf("system unit 路径不符预期: %s", sysPath)
	}
}

func TestServiceSystemdPathEscaping(t *testing.T) {
	spec := serviceSpec{
		Action:     serviceActionInstall,
		Role:       RoleNode,
		Scope:      serviceScopeUser,
		BinPath:    `/opt/nerv 100%/bin/nervd`,
		ConfigPath: `/home/alice/my "cfg"/nerv$1.toml`,
		DataDir:    `/var/data/nerv 50%/node`,
		HomeDir:    `/home/alice`,
	}
	unit := renderSystemdUnit(spec)

	wantExec := `ExecStart="/opt/nerv 100%%/bin/nervd" node --config "/home/alice/my \"cfg\"/nerv$$1.toml" --data-dir "/var/data/nerv 50%%/node"`
	if !strings.Contains(unit, wantExec) {
		t.Fatalf("ExecStart 路径转义不符预期:\n期望包含: %s\n实际输出:\n%s", wantExec, unit)
	}
	wantWorkDir := `WorkingDirectory=/var/data/nerv 50%%/node`
	if !strings.Contains(unit, wantWorkDir) {
		t.Fatalf("WorkingDirectory 转义不符预期:\n期望包含: %s\n实际输出:\n%s", wantWorkDir, unit)
	}
	if !strings.Contains(unit, "KillMode=process") {
		t.Fatalf("必须始终保留 KillMode=process:\n%s", unit)
	}
}

func TestServiceRenderLaunchdPlistXMLValidity(t *testing.T) {
	userSpec := serviceSpec{
		Action:     serviceActionInstall,
		Role:       RoleNode,
		Scope:      serviceScopeUser,
		BinPath:    `/Applications/Nerv & Co/nervd`,
		ConfigPath: `/Users/alice/Config <prod>/node.toml`,
		DataDir:    `/Users/alice/Data "nerv"/node`,
		HomeDir:    `/Users/alice`,
	}
	plist := renderLaunchdPlist(userSpec)

	// 严格使用 encoding/xml 流式校验整篇文档（含 DOCTYPE 与全部转义文本节点）合法无语法错误
	dec := xml.NewDecoder(strings.NewReader(plist))
	var parsedStrings []string
	var inString bool
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("launchd plist XML 非法: %v\n%s", err, plist)
		}
		switch el := tok.(type) {
		case xml.StartElement:
			if el.Name.Local == "string" {
				inString = true
			}
		case xml.EndElement:
			if el.Name.Local == "string" {
				inString = false
			}
		case xml.CharData:
			if inString {
				parsedStrings = append(parsedStrings, string(el))
			}
		}
	}

	// 验证 XML 解码后路径原样还原且关键开关存在
	joined := strings.Join(parsedStrings, "\n")
	for _, want := range []string{
		"dev.nerv.node",
		`/Applications/Nerv & Co/nervd`,
		`/Users/alice/Config <prod>/node.toml`,
		`/Users/alice/Data "nerv"/node`,
		`/Users/alice/Library/Logs/nerv/nervd-node.out.log`,
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("plist 解码后缺少预期值 %q:\n%s", want, joined)
		}
	}
	for _, key := range []string{
		"<key>AbandonProcessGroup</key>",
		"<key>SuccessfulExit</key>",
		"<key>RunAtLoad</key>",
	} {
		if !strings.Contains(plist, key) {
			t.Fatalf("plist 缺少关键配置 %s:\n%s", key, plist)
		}
	}

	userPath, err := launchdPlistPath(userSpec)
	if err != nil {
		t.Fatalf("计算 user plist 路径失败: %v", err)
	}
	if userPath != "/Users/alice/Library/LaunchAgents/dev.nerv.node.plist" {
		t.Fatalf("user plist 路径不符预期: %s", userPath)
	}

	sysPath, err := launchdPlistPath(serviceSpec{Role: RoleHub, Scope: serviceScopeSystem})
	if err != nil {
		t.Fatalf("计算 system plist 路径失败: %v", err)
	}
	if sysPath != "/Library/LaunchDaemons/dev.nerv.hub.plist" {
		t.Fatalf("system plist 路径不符预期: %s", sysPath)
	}
}

func TestServiceDryRunAndMockExecutionZeroHostPollution(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("仅在 linux/darwin 上验证平台服务命令编排")
	}

	tmp := t.TempDir()
	t.Setenv("HOME", tmp)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(tmp, ".config"))

	// 1. --dry-run 绝不写盘、绝不调用外部服务管理器
	var called int
	fakeRunner := func(_ context.Context, name string, args ...string) ([]byte, error) {
		called++
		return []byte("mock-ok\n"), nil
	}
	var out bytes.Buffer
	err := runServiceArgs(context.Background(), []string{
		"install",
		"--role", "hub",
		"--scope", "user",
		"--bin", "/usr/local/bin/nervd",
		"--dry-run",
	}, &out, fakeRunner)
	if err != nil {
		t.Fatalf("dry-run install 失败: %v", err)
	}
	if called != 0 {
		t.Fatalf("dry-run 不得调用任何外部命令，实际调用 %d 次", called)
	}
	if runtime.GOOS == "linux" && !strings.Contains(out.String(), "KillMode=process") {
		t.Fatalf("dry-run 输出应包含 KillMode=process:\n%s", out.String())
	}

	// 2. 使用隔离目录与 mock runner 验证 install -> status -> uninstall 全生命周期，零污染宿主机
	var cmds []string
	recordingRunner := func(_ context.Context, name string, args ...string) ([]byte, error) {
		cmds = append(cmds, name+" "+strings.Join(args, " "))
		return []byte("active (running)\n"), nil
	}
	dataDir := filepath.Join(tmp, "data")
	baseSpec := serviceSpec{
		Role:    RoleStandalone,
		Scope:   serviceScopeUser,
		BinPath: "/usr/local/bin/nervd",
		DataDir: dataDir,
		HomeDir: tmp,
		UnitDir: filepath.Join(tmp, "units"),
	}

	out.Reset()
	installSpec := baseSpec
	installSpec.Action = serviceActionInstall
	if err := runPlatformService(context.Background(), installSpec, &out, recordingRunner); err != nil {
		t.Fatalf("mock install 失败: %v", err)
	}

	var expectedFile string
	if runtime.GOOS == "linux" {
		expectedFile = filepath.Join(baseSpec.UnitDir, "nervd-standalone.service")
	} else {
		expectedFile = filepath.Join(baseSpec.UnitDir, "dev.nerv.standalone.plist")
	}
	raw, err := os.ReadFile(expectedFile)
	if err != nil {
		t.Fatalf("install 未生成服务文件 %s: %v", expectedFile, err)
	}
	if runtime.GOOS == "linux" && !strings.Contains(string(raw), "KillMode=process") {
		t.Fatalf("写入的 unit 文件缺少 KillMode=process:\n%s", string(raw))
	}

	statusSpec := baseSpec
	statusSpec.Action = serviceActionStatus
	if err := runPlatformService(context.Background(), statusSpec, &out, recordingRunner); err != nil {
		t.Fatalf("mock status 失败: %v", err)
	}

	uninstallSpec := baseSpec
	uninstallSpec.Action = serviceActionUninstall
	if err := runPlatformService(context.Background(), uninstallSpec, &out, recordingRunner); err != nil {
		t.Fatalf("mock uninstall 失败: %v", err)
	}
	if _, err := os.Stat(expectedFile); !os.IsNotExist(err) {
		t.Fatalf("uninstall 后服务文件应已删除: %s", expectedFile)
	}

	if runtime.GOOS == "linux" {
		wantCmds := []string{
			"systemctl --user daemon-reload",
			"systemctl --user enable --now nervd-standalone.service",
			"systemctl --user status nervd-standalone.service --no-pager",
			"systemctl --user disable --now nervd-standalone.service",
			"systemctl --user daemon-reload",
		}
		if strings.Join(cmds, "|") != strings.Join(wantCmds, "|") {
			t.Fatalf("systemctl 调用序列不符预期:\n期望: %v\n实际: %v", wantCmds, cmds)
		}
	}
}

func TestServiceArgValidation(t *testing.T) {
	badCases := [][]string{
		nil,
		{"restart"},
		{"install", "--role", "holder"},
		{"install", "--scope", "global"},
		{"install", "--bin", "/tmp/bad\npath"},
		{"install", "extra-positional"},
	}
	for _, args := range badCases {
		if _, err := parseServiceArgs(args); err == nil {
			t.Fatalf("非法参数 %v 应返回错误", args)
		}
	}
}
