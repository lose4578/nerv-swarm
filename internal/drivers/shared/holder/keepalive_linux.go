//go:build linux

package holder

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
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
	HolderBinary    string
	UDSPath         string
	StateDir        string
	Spec            *holderv1.HolderSpawnSpec
	DisableSystemd  bool // 容器或受限单测可显式跳过 systemd-run，回退 setsid 方案
	ReadyTimeout    time.Duration
}

// LaunchResult 记录派生后的 holder 进程与连接路径。
type LaunchResult struct {
	UDSPath        string
	StateDir       string
	UsedSystemdRun bool
	UsedLaunchd    bool
	UnitName       string
}

// DetectSystemdUser 探测本机是否存在可用的 systemd --user 环境（对齐 #15 实测方案）。
func DetectSystemdUser(ctx context.Context) bool {
	if _, err := exec.LookPath("systemd-run"); err != nil {
		return false
	}
	if os.Getenv("DBUS_SESSION_BUS_ADDRESS") == "" {
		busPath := fmt.Sprintf("/run/user/%d/bus", os.Getuid())
		if _, err := os.Stat(busPath); err != nil {
			return false
		}
	}
	c, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	cmd := exec.CommandContext(c, "systemctl", "--user", "is-system-running")
	out, _ := cmd.CombinedOutput()
	state := strings.TrimSpace(string(out))
	return state == "running" || state == "degraded"
}

// LaunchDetachedHolder 按 #15 实测方案拉起脱离父 cgroup / 进程树的独立 nerv-holder 进程：
// - Linux 具备 systemd --user：systemd-run --user --scope --unit=nerv-holder-<id> --collect + setsid + stdio 重定向 + 忽略 SIGPIPE/SIGHUP；
// - 无 systemd 容器环境：回退 setsid + stdio 重定向 + 忽略 SIGPIPE/SIGHUP。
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

	useSystemd := !opts.DisableSystemd && DetectSystemdUser(ctx)
	// 探测 systemd --user 期间上下文可能已被 STOP 取消，必须在创建子进程前严格复检
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("探测保活环境后上下文已取消，拒绝启动独立 nerv-holder: %w", err)
	}
	unitName := sanitizeUnitName("nerv-holder-" + opts.Spec.GetInstanceId())

	var cmd *exec.Cmd
	if useSystemd {
		args := append([]string{
			"--user", "--scope",
			"--unit=" + unitName,
			"--collect",
			"--",
			opts.HolderBinary,
		}, holderArgs...)
		cmd = exec.Command("systemd-run", args...)
	} else {
		cmd = exec.Command(opts.HolderBinary, holderArgs...)
	}

	devNull, err := os.OpenFile(os.DevNull, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	defer devNull.Close()

	logFile, err := os.OpenFile(filepath.Join(opts.StateDir, "holder-bootstrap.log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	defer logFile.Close()

	cmd.Stdin = devNull
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}

	// 启动前最后一刻再次复检上下文，最大限度收敛与 STOP 的竞态窗口
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("启动独立 nerv-holder 前一刻上下文已取消: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("拉起独立 nerv-holder 失败: %w", err)
	}
	holderPID := cmd.Process.Pid
	waitDone := make(chan struct{})
	// 释放子进程句柄等待由 OS 接管，避免僵尸占用，并供失败补偿清理等待退出
	go func() {
		_ = cmd.Wait()
		close(waitDone)
	}()

	if err := waitUDSReady(ctx, opts.UDSPath, opts.ReadyTimeout, waitDone); err != nil {
		terminateDetachedLaunch(holderPID, useSystemd, unitName, opts.UDSPath, waitDone)
		return nil, fmt.Errorf("等待 nerv-holder UDS 就绪失败 (%s): %w", opts.UDSPath, err)
	}
	if err := ctx.Err(); err != nil {
		terminateDetachedLaunch(holderPID, useSystemd, unitName, opts.UDSPath, waitDone)
		return nil, fmt.Errorf("nerv-holder UDS 就绪时上下文已取消，已回收进程树: %w", err)
	}

	return &LaunchResult{
		UDSPath:        opts.UDSPath,
		StateDir:       opts.StateDir,
		UsedSystemdRun: useSystemd,
		UnitName:       unitName,
	}, nil
}

// ApplySelfKeepalive 在 nerv-holder 进程启动最早期执行保活隔离与自检（职责 4）。
// redirectStdio 为 true 时将进程自身标准输入/输出重定向至 /dev/null 与独立日志文件，防止父进程退出关闭管道引发 EPIPE/SIGPIPE。
func ApplySelfKeepalive(logPath string, redirectStdio bool) (*holderv1.StartupSelfCheckReport, error) {
	// 1. 显式忽略 SIGPIPE 与 SIGHUP（防止旧 nervd 退出关闭管道导致误杀）
	signal.Ignore(syscall.SIGPIPE, syscall.SIGHUP)

	// 2. 确保独立会话 setsid
	setsidOK := false
	if _, err := syscall.Setsid(); err == nil {
		setsidOK = true
	} else {
		// 若父进程已通过 SysProcAttr{Setsid:true} 或 systemd-run --scope 建立独立会话，Setsid 返回 EPERM
		sid, sidErr := getsid(0)
		if sidErr == nil && sid == os.Getpid() {
			setsidOK = true
		}
	}

	// 3. 标准 I/O 重定向
	stdioRedirected := false
	if redirectStdio {
		if err := redirectProcessStdio(logPath); err != nil {
			return nil, fmt.Errorf("重定向 holder stdio 失败: %w", err)
		}
		stdioRedirected = true
	}

	// 4. 检测是否已逃逸至独立 transient scope cgroup
	cgroupEscaped := detectCgroupEscaped()

	return &holderv1.StartupSelfCheckReport{
		SetsidOk:        setsidOK,
		StdioRedirected: stdioRedirected,
		SigpipeIgnored:  true,
		SighupIgnored:   true,
		CgroupEscaped:   cgroupEscaped,
		HolderPid:       int32(os.Getpid()),
		HolderVersion:   HolderVersion,
		Current:         true,
	}, nil
}

// cleanupSelfKeepalive Linux systemd --collect 自动回收 transient scope，无需额外清理。
func cleanupSelfKeepalive() {}

func getsid(pid int) (int, error) {
	r1, _, errno := syscall.RawSyscall(syscall.SYS_GETSID, uintptr(pid), 0, 0)
	if errno != 0 {
		return 0, errno
	}
	return int(r1), nil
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

func detectCgroupEscaped() bool {
	data, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return false
	}
	content := string(data)
	return strings.Contains(content, "nerv-holder-") && strings.Contains(content, ".scope")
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

// NormalizeUDSPath 规避 Linux sockaddr_un.sun_path 108 字节上限：
// 路径长度 >= 100 字节时确定性映射至 os.TempDir() 下的短路径，保证服务端与客户端一致定位。
func NormalizeUDSPath(udsPath string) string {
	if len(udsPath) < 100 {
		return udsPath
	}
	sum := sha256.Sum256([]byte(udsPath))
	return filepath.Join(os.TempDir(), "nh-"+hex.EncodeToString(sum[:8])+".sock")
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

// terminateDetachedLaunch 强杀刚启动但因上下文取消/超时被中止的独立 holder 及其全部后代进程树并等待退出。
func terminateDetachedLaunch(holderPID int, useSystemd bool, unitName, udsPath string, waitDone <-chan struct{}) {
	if _, err := os.Stat(udsPath); err == nil {
		TerminateDetachedUDS(udsPath)
	}
	if holderPID > 0 && holderPID != os.Getpid() {
		_, _, _ = SignalTree(holderPID, holderPID, holderv1.SignalKind_SIGNAL_KIND_SIGKILL, 2*time.Second)
	}
	if useSystemd && unitName != "" {
		stopCtx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		_ = exec.CommandContext(stopCtx, "systemctl", "--user", "stop", unitName+".scope").Run()
		cancel()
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
		// 先短等 holder 自然收敛退出；超时仍存活则强杀确保零残留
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
