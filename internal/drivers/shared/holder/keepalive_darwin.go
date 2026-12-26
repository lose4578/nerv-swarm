//go:build darwin

package holder

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	holderv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/holder/v1"
	"google.golang.org/protobuf/proto"
)

// HolderVersion 当前同二进制 nerv-holder 版本标识（支撑滚动 Drain）。
const HolderVersion = "nerv-holder/v3.2.1"

// LaunchOptions 描述派生独立 OS 保活 nerv-holder 进程的参数。
type LaunchOptions struct {
	HolderBinary   string
	UDSPath        string
	StateDir       string
	Spec           *holderv1.HolderSpawnSpec
	DisableSystemd bool // 跳过 launchd 瞬态服务域，直接回退 setsid 方案（与 Linux DisableSystemd 字段对齐）
	ReadyTimeout   time.Duration
}

// LaunchResult 记录派生后的 holder 进程与连接路径。
type LaunchResult struct {
	UDSPath        string
	StateDir       string
	UsedSystemdRun bool
	UsedLaunchd    bool
	UnitName       string
}

// DetectSystemdUser 在 macOS 上固定返回 false（macOS 使用 launchd 而非 systemd）。
func DetectSystemdUser(_ context.Context) bool {
	return false
}

// DetectLaunchdDomain 探测当前 macOS 登录会话的 launchd GUI 域（gui/<uid>）是否可用。
func DetectLaunchdDomain(ctx context.Context) (string, bool) {
	if _, err := os.Stat("/bin/launchctl"); err != nil {
		return "", false
	}
	domain := fmt.Sprintf("gui/%d", os.Getuid())
	c, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := exec.CommandContext(c, "/bin/launchctl", "print", domain).Run(); err != nil {
		return "", false
	}
	return domain, true
}

// LaunchDetachedHolder 在 macOS 上拉起脱离父 launchd 作业/进程树的独立 nerv-holder 进程：
// - 若当前存在可用 gui/<uid> launchd 域且未禁用：通过 launchctl bootstrap 挂载独立瞬态 LaunchAgent
//   （RunAtLoad=true, KeepAlive=false, AbandonProcessGroup=true），在父 nervd 遭遇 launchctl kickstart -k 重启时
//   保持 holder 与受管子进程 PID 100% 不变；
// - 无可用 GUI 域或禁用时：回退 setsid + stdio 重定向 + 忽略 SIGPIPE/SIGHUP。
func LaunchDetachedHolder(ctx context.Context, opts LaunchOptions) (*LaunchResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("拉起独立 nerv-holder 前上下文已取消: %w", err)
	}
	if opts.Spec == nil {
		return nil, fmt.Errorf("HolderSpawnSpec 不能为空")
	}
	if opts.HolderBinary == "" {
		exe, err := os.Executable()
		if err != nil {
			return nil, fmt.Errorf("定位当前二进制失败: %w", err)
		}
		opts.HolderBinary = exe
	}
	if opts.StateDir == "" {
		return nil, fmt.Errorf("holder state_dir 不能为空")
	}
	if err := os.MkdirAll(opts.StateDir, 0o700); err != nil {
		return nil, fmt.Errorf("创建 holder state_dir 失败: %w", err)
	}
	if opts.UDSPath == "" {
		opts.UDSPath = filepath.Join(opts.StateDir, "holder.sock")
	}
	opts.UDSPath = NormalizeUDSPath(opts.UDSPath)
	// 先清除可能存在的旧残留 socket，避免 waitUDSReady 误将旧文件视作新 holder 就绪
	_ = os.Remove(opts.UDSPath)
	if opts.ReadyTimeout <= 0 {
		opts.ReadyTimeout = 10 * time.Second
	}

	specPath := filepath.Join(opts.StateDir, "spawn-spec.pb")
	rawSpec, err := proto.Marshal(opts.Spec)
	if err != nil {
		return nil, fmt.Errorf("序列化 HolderSpawnSpec 失败: %w", err)
	}
	if err := os.WriteFile(specPath, rawSpec, 0o600); err != nil {
		return nil, fmt.Errorf("落盘 spawn-spec.pb 失败: %w", err)
	}

	holderArgs := []string{
		"holder",
		"--uds", opts.UDSPath,
		"--state-dir", opts.StateDir,
		"--spec", specPath,
		"--redirect-stdio",
	}
	bootstrapLog := filepath.Join(opts.StateDir, "holder-bootstrap.log")
	label := sanitizeUnitName(fmt.Sprintf("dev.nerv.holder.%s.%d", opts.Spec.GetInstanceId(), time.Now().UnixNano()))

	// 优先使用独立 launchd 瞬态作业域，彻底逃逸父 nervd 服务的 launchctl kickstart -k 进程域
	if !opts.DisableSystemd {
		domain, ok := DetectLaunchdDomain(ctx)
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("探测 launchd 域后上下文已取消，拒绝启动独立 nerv-holder: %w", err)
		}
		if ok {
			target := domain + "/" + label
			plistPath := filepath.Join(opts.StateDir, label+".plist")
			plistBytes := renderLaunchdPlist(label, opts.HolderBinary, holderArgs, bootstrapLog, target, plistPath)
			if err := os.WriteFile(plistPath, plistBytes, 0o600); err == nil {
				if err := ctx.Err(); err != nil {
					_ = os.Remove(plistPath)
					return nil, fmt.Errorf("启动 launchd holder 前一刻上下文已取消: %w", err)
				}
				bootErr := exec.CommandContext(ctx, "/bin/launchctl", "bootstrap", domain, plistPath).Run()
				if bootErr == nil {
					if err := waitUDSReady(ctx, opts.UDSPath, opts.ReadyTimeout, nil); err != nil {
						terminateDetachedLaunchDarwin(0, target, plistPath, opts.UDSPath, nil)
						return nil, fmt.Errorf("等待 macOS launchd nerv-holder UDS 就绪失败 (%s): %w", opts.UDSPath, err)
					}
					if err := ctx.Err(); err != nil {
						terminateDetachedLaunchDarwin(0, target, plistPath, opts.UDSPath, nil)
						return nil, fmt.Errorf("macOS launchd nerv-holder UDS 就绪时上下文已取消，已回收进程树: %w", err)
					}
					return &LaunchResult{
						UDSPath:     opts.UDSPath,
						StateDir:    opts.StateDir,
						UsedLaunchd: true,
						UnitName:    target,
					}, nil
				}
				if err := ctx.Err(); err != nil {
					// bootstrap 调用期间上下文被取消时，launchd 仍可能已受理作业，必须执行完整 bootout 清理
					terminateDetachedLaunchDarwin(0, target, plistPath, opts.UDSPath, nil)
					return nil, fmt.Errorf("launchctl bootstrap 期间上下文已取消: %w", err)
				}
				_ = os.Remove(plistPath)
			}
		}
	}

	// 回退模式：setsid + stdio 重定向 + 忽略 SIGPIPE/SIGHUP
	devNull, err := os.OpenFile(os.DevNull, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	defer devNull.Close()

	logFile, err := os.OpenFile(bootstrapLog, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	defer logFile.Close()

	cmd := exec.Command(opts.HolderBinary, holderArgs...)
	cmd.Stdin = devNull
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}

	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("启动独立 nerv-holder 前一刻上下文已取消: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("拉起独立 nerv-holder 失败: %w", err)
	}
	holderPID := cmd.Process.Pid
	waitDone := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(waitDone)
	}()

	if err := waitUDSReady(ctx, opts.UDSPath, opts.ReadyTimeout, waitDone); err != nil {
		terminateDetachedLaunchDarwin(holderPID, "", "", opts.UDSPath, waitDone)
		return nil, fmt.Errorf("等待 nerv-holder UDS 就绪失败 (%s): %w", opts.UDSPath, err)
	}
	if err := ctx.Err(); err != nil {
		terminateDetachedLaunchDarwin(holderPID, "", "", opts.UDSPath, waitDone)
		return nil, fmt.Errorf("nerv-holder UDS 就绪时上下文已取消，已回收进程树: %w", err)
	}

	return &LaunchResult{
		UDSPath:  opts.UDSPath,
		StateDir: opts.StateDir,
		UnitName: label,
	}, nil
}

// ApplySelfKeepalive 在 macOS nerv-holder 进程启动最早期执行保活隔离与自检（职责 4）。
func ApplySelfKeepalive(logPath string, redirectStdio bool) (*holderv1.StartupSelfCheckReport, error) {
	// 1. 显式忽略 SIGPIPE 与 SIGHUP（防止父进程退出关闭管道导致误杀）
	signal.Ignore(syscall.SIGPIPE, syscall.SIGHUP)

	// 2. 确保独立会话 setsid（macOS 禁止 RawSyscall，若已由 SysProcAttr{Setsid:true} 或 launchd 成为进程组首领则校验 Getpgrp()==Getpid()）
	setsidOK := false
	if _, err := syscall.Setsid(); err == nil {
		setsidOK = true
	} else if syscall.Getpgrp() == os.Getpid() {
		setsidOK = true
	}

	// 3. 标准 I/O 重定向
	stdioRedirected := false
	if redirectStdio {
		if err := redirectProcessStdio(logPath); err != nil {
			return nil, fmt.Errorf("重定向 holder stdio 失败: %w", err)
		}
		stdioRedirected = true
	}

	// 4. 检测是否已逃逸至独立 launchd 作业域（由 PID 1 托管或带有瞬态 launchd 目标标识）
	domainEscaped := os.Getenv("NERV_HOLDER_LAUNCHD_TARGET") != "" || os.Getppid() == 1

	return &holderv1.StartupSelfCheckReport{
		SetsidOk:        setsidOK,
		StdioRedirected: stdioRedirected,
		SigpipeIgnored:  true,
		SighupIgnored:   true,
		CgroupEscaped:   domainEscaped,
		HolderPid:       int32(os.Getpid()),
		HolderVersion:   HolderVersion,
		Current:         true,
	}, nil
}

// cleanupSelfKeepalive 在 macOS holder 正常退出前异步卸载自身瞬态 launchd 服务定义并删除临时 plist，确保零残留。
func cleanupSelfKeepalive() {
	if plist := os.Getenv("NERV_HOLDER_LAUNCHD_PLIST"); plist != "" {
		_ = os.Remove(plist)
	}
	if target := os.Getenv("NERV_HOLDER_LAUNCHD_TARGET"); target != "" {
		cmd := exec.Command("/bin/launchctl", "bootout", target)
		_ = cmd.Start()
	}
}

func redirectProcessStdio(logPath string) error {
	devNull, err := os.OpenFile(os.DevNull, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer devNull.Close()

	var outFile *os.File
	if logPath != "" {
		if err := os.MkdirAll(filepath.Dir(logPath), 0o700); err != nil {
			return err
		}
		outFile, err = os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			return err
		}
		defer outFile.Close()
	} else {
		outFile = devNull
	}

	if err := syscall.Dup2(int(devNull.Fd()), 0); err != nil {
		return err
	}
	if err := syscall.Dup2(int(outFile.Fd()), 1); err != nil {
		return err
	}
	if err := syscall.Dup2(int(outFile.Fd()), 2); err != nil {
		return err
	}
	return nil
}

func renderLaunchdPlist(label, binary string, args []string, logPath, launchdTarget, plistPath string) []byte {
	var b bytes.Buffer
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?>` + "\n")
	b.WriteString(`<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">` + "\n")
	b.WriteString(`<plist version="1.0">` + "\n<dict>\n")
	writePlistKeyVal(&b, "Label", label)
	b.WriteString("  <key>ProgramArguments</key>\n  <array>\n")
	writePlistString(&b, "    ", binary)
	for _, a := range args {
		writePlistString(&b, "    ", a)
	}
	b.WriteString("  </array>\n")

	// 透传当前环境变量并注入瞬态 launchd 自清理标识
	b.WriteString("  <key>EnvironmentVariables</key>\n  <dict>\n")
	seen := make(map[string]bool)
	for _, kv := range os.Environ() {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || k == "" || k == "NERV_HOLDER_LAUNCHD_TARGET" || k == "NERV_HOLDER_LAUNCHD_PLIST" {
			continue
		}
		if seen[k] {
			continue
		}
		seen[k] = true
		writePlistKeyVal(&b, k, v)
	}
	writePlistKeyVal(&b, "NERV_HOLDER_LAUNCHD_TARGET", launchdTarget)
	writePlistKeyVal(&b, "NERV_HOLDER_LAUNCHD_PLIST", plistPath)
	b.WriteString("  </dict>\n")

	b.WriteString("  <key>RunAtLoad</key><true/>\n")
	b.WriteString("  <key>KeepAlive</key><false/>\n")
	b.WriteString("  <key>AbandonProcessGroup</key><true/>\n")
	writePlistKeyVal(&b, "StandardInPath", "/dev/null")
	writePlistKeyVal(&b, "StandardOutPath", logPath)
	writePlistKeyVal(&b, "StandardErrorPath", logPath)
	b.WriteString("</dict>\n</plist>\n")
	return b.Bytes()
}

func writePlistKeyVal(b *bytes.Buffer, key, val string) {
	b.WriteString("  <key>")
	_ = xml.EscapeText(b, []byte(key))
	b.WriteString("</key><string>")
	_ = xml.EscapeText(b, []byte(val))
	b.WriteString("</string>\n")
}

func writePlistString(b *bytes.Buffer, indent, val string) {
	b.WriteString(indent)
	b.WriteString("<string>")
	_ = xml.EscapeText(b, []byte(val))
	b.WriteString("</string>\n")
}

func sanitizeUnitName(raw string) string {
	var b strings.Builder
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' {
			b.WriteByte(c)
		} else {
			b.WriteByte('-')
		}
	}
	res := b.String()
	if len(res) > 96 {
		res = res[:96]
	}
	return res
}

// NormalizeUDSPath 规避 macOS sockaddr_un.sun_path 104 字节上限：
// 路径长度 >= 96 字节时确定性映射至 /tmp 下的 29 字节短路径，保证服务端与客户端一致定位。
func NormalizeUDSPath(udsPath string) string {
	if len(udsPath) < 96 {
		return udsPath
	}
	sum := sha256.Sum256([]byte(udsPath))
	return filepath.Join("/tmp", "nh-"+hex.EncodeToString(sum[:8])+".sock")
}

func waitUDSReady(ctx context.Context, udsPath string, timeout time.Duration, exitedCh <-chan struct{}) error {
	deadline := time.Now().Add(timeout)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := os.Stat(udsPath); err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("socket %s 未在 %s 内出现", udsPath, timeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-exitedCh:
			if _, err := os.Stat(udsPath); err == nil {
				return nil
			}
			return fmt.Errorf("独立 nerv-holder 进程在 UDS %s 就绪前提前退出", udsPath)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func terminateDetachedLaunchDarwin(holderPID int, launchdTarget, plistPath, udsPath string, waitDone <-chan struct{}) {
	if _, err := os.Stat(udsPath); err == nil {
		TerminateDetachedUDS(udsPath)
	}
	if holderPID > 0 && holderPID != os.Getpid() {
		_, _, _ = SignalTree(holderPID, holderPID, holderv1.SignalKind_SIGNAL_KIND_SIGKILL, 2*time.Second)
	}
	if launchdTarget != "" {
		stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = exec.CommandContext(stopCtx, "/bin/launchctl", "bootout", launchdTarget).Run()
		cancel()
	}
	if plistPath != "" {
		_ = os.Remove(plistPath)
	}
	if waitDone != nil {
		select {
		case <-waitDone:
		case <-time.After(2 * time.Second):
		}
	}
	_ = os.Remove(NormalizeUDSPath(udsPath))
}

// TerminateDetachedClient 供各驱动在 Spawn 握手失败或取消时补偿终止独立 OS holder 及其受管子进程树。
func TerminateDetachedClient(cli *Client) {
	if cli == nil {
		return
	}
	self := cli.SelfCheck()
	holderPID := int(self.GetHolderPid())
	childPID := int(self.GetChildPid())
	childPGID := int(self.GetChildPgid())

	killCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, _ = cli.SignalProcessGroup(killCtx, holderv1.SignalKind_SIGNAL_KIND_SIGKILL, 1000)
	cancel()
	_ = cli.Close()

	if childPID > 0 && childPID != os.Getpid() {
		_, _, _ = SignalTree(childPID, childPGID, holderv1.SignalKind_SIGNAL_KIND_SIGKILL, time.Second)
	}
	if holderPID > 0 && holderPID != os.Getpid() {
		deadline := time.Now().Add(400 * time.Millisecond)
		for time.Now().Before(deadline) {
			if err := syscall.Kill(holderPID, 0); err == syscall.ESRCH {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		_, _, _ = SignalTree(holderPID, holderPID, holderv1.SignalKind_SIGNAL_KIND_SIGKILL, time.Second)
	}
}

// TerminateDetachedUDS 在尚未拿到 Client（如 DialAndAttach 被取消）时经 UDS 附着并强杀独立 holder 与子进程树。
func TerminateDetachedUDS(udsPath string) {
	if udsPath == "" {
		return
	}
	norm := NormalizeUDSPath(udsPath)
	dialCtx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	cli, _, err := DialAndAttach(dialCtx, norm, &holderv1.AttachRequest{
		ExpectedControlRev: 0,
		CallerId:           "nerv-abort-cleanup",
	})
	cancel()
	if err == nil && cli != nil {
		TerminateDetachedClient(cli)
	}
	_ = os.Remove(norm)
}
