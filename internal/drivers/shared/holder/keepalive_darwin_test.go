//go:build darwin

package holder_test

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared/holder"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
)

type darwinKickstartInfo struct {
	DaemonPID   int    `json:"daemon_pid"`
	HolderPID   int    `json:"holder_pid"`
	ChildPID    int    `json:"child_pid"`
	UDSPath     string `json:"uds_path"`
	UsedLaunchd bool   `json:"used_launchd"`
	UnitName    string `json:"unit_name"`
}

func TestMain(m *testing.M) {
	if len(os.Args) >= 2 && os.Args[1] == "holder" {
		if err := holder.RunCLI(context.Background(), os.Args[2:]); err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}
	if os.Getenv("NERV_DARWIN_DAEMON_HELPER") == "1" {
		runDarwinDaemonHelper()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func runDarwinDaemonHelper() {
	workDir := os.Getenv("NERV_DARWIN_HELPER_DIR")
	if workDir == "" {
		os.Exit(2)
	}
	// 记录本次（重启前或重启后）daemon PID
	_ = os.WriteFile(filepath.Join(workDir, "daemon.pid"), []byte(strconv.Itoa(os.Getpid())), 0o600)

	infoPath := filepath.Join(workDir, "holder_info.json")
	if _, err := os.Stat(infoPath); os.IsNotExist(err) {
		exe, err := os.Executable()
		if err != nil {
			os.Exit(3)
		}
		stateDir := filepath.Join(workDir, "holder-state")
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		res, err := holder.LaunchDetachedHolder(ctx, holder.LaunchOptions{
			HolderBinary: exe,
			StateDir:     stateDir,
			Spec: &holderv1.HolderSpawnSpec{
				InstanceId:        "darwin-kickstart-1",
				RunEpoch:          1,
				ConnEpoch:         1,
				FramingMode:       holderv1.FramingMode_FRAMING_MODE_NDJSON,
				OrphanGracePolicy: holderv1.OrphanGracePolicy_ORPHAN_GRACE_POLICY_KEEP,
				Command:           "/bin/sleep",
				Args:              []string{"300"},
			},
		})
		cancel()
		if err != nil {
			_ = os.WriteFile(filepath.Join(workDir, "helper.err"), []byte(err.Error()), 0o600)
			os.Exit(4)
		}

		// 首次附着获取 holder_pid / child_pid 并断开（控制代推进至 1）
		dCtx, dCancel := context.WithTimeout(context.Background(), 5*time.Second)
		cli, _, err := holder.DialAndAttach(dCtx, res.UDSPath, &holderv1.AttachRequest{
			InstanceId:         "darwin-kickstart-1",
			ExpectedControlRev: 0,
			CallerId:           "darwin-daemon-before-kickstart",
		})
		dCancel()
		if err != nil {
			_ = os.WriteFile(filepath.Join(workDir, "helper.err"), []byte(err.Error()), 0o600)
			os.Exit(5)
		}
		sc := cli.SelfCheck()
		info := darwinKickstartInfo{
			DaemonPID:   os.Getpid(),
			HolderPID:   int(sc.GetHolderPid()),
			ChildPID:    int(sc.GetChildPid()),
			UDSPath:     res.UDSPath,
			UsedLaunchd: res.UsedLaunchd,
			UnitName:    res.UnitName,
		}
		_ = cli.Close()
		raw, _ := json.Marshal(info)
		_ = os.WriteFile(infoPath, raw, 0o600)
	}

	// 模拟常驻 nervd 等待被 launchctl kickstart -k 杀掉重启
	time.Sleep(120 * time.Second)
}

// TestDarwin_LaunchctlKickstartSurvival 在真实 macOS launchd 下验证：
// 即使父 nervd LaunchAgent 未开启 AbandonProcessGroup（默认 false），执行真实 `launchctl kickstart -k`
// 重启父服务后，独立 nerv-holder 与受管 sleep 300 子进程 PID 仍 100% 存活不变，重附着递增 control_rev
// 且保持 conn_epoch 不变，终态清零后无残留进程与 launchd 服务。
func TestDarwin_LaunchctlKickstartSurvival(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	domain, ok := holder.DetectLaunchdDomain(ctx)
	if !ok {
		t.Skip("当前环境无可用 macOS gui/<uid> launchd 域，跳过 kickstart 实测")
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("获取测试可执行文件路径失败: %v", err)
	}

	workDir := t.TempDir()
	daemonLabel := fmt.Sprintf("dev.nerv.probe.daemon.%d.%d", os.Getpid(), time.Now().UnixNano())
	daemonTarget := domain + "/" + daemonLabel
	plistPath := filepath.Join(workDir, daemonLabel+".plist")
	daemonLog := filepath.Join(workDir, "daemon.log")

	var buf bytes.Buffer
	buf.WriteString(`<?xml version="1.0" encoding="UTF-8"?>` + "\n")
	buf.WriteString(`<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">` + "\n")
	buf.WriteString(`<plist version="1.0"><dict>` + "\n")
	writeKV := func(k, v string) {
		buf.WriteString("  <key>")
		_ = xml.EscapeText(&buf, []byte(k))
		buf.WriteString("</key><string>")
		_ = xml.EscapeText(&buf, []byte(v))
		buf.WriteString("</string>\n")
	}
	writeKV("Label", daemonLabel)
	buf.WriteString("  <key>ProgramArguments</key><array><string>")
	_ = xml.EscapeText(&buf, []byte(exe))
	buf.WriteString("</string></array>\n")
	buf.WriteString("  <key>EnvironmentVariables</key><dict>\n")
	writeKV("NERV_DARWIN_DAEMON_HELPER", "1")
	writeKV("NERV_DARWIN_HELPER_DIR", workDir)
	buf.WriteString("  </dict>\n")
	buf.WriteString("  <key>RunAtLoad</key><true/>\n")
	buf.WriteString("  <key>KeepAlive</key><true/>\n")
	// 故意置 AbandonProcessGroup=false，验证即使父服务最严苛配置，独立 launchd holder 仍 100% 逃逸保活！
	buf.WriteString("  <key>AbandonProcessGroup</key><false/>\n")
	writeKV("StandardOutPath", daemonLog)
	writeKV("StandardErrorPath", daemonLog)
	buf.WriteString("</dict></plist>\n")

	if err := os.WriteFile(plistPath, buf.Bytes(), 0o600); err != nil {
		t.Fatalf("写入临时 daemon plist 失败: %v", err)
	}

	if out, err := exec.CommandContext(ctx, "/bin/launchctl", "bootstrap", domain, plistPath).CombinedOutput(); err != nil {
		t.Fatalf("launchctl bootstrap 临时 daemon 失败: %v (%s)", err, string(out))
	}
	defer func() {
		_ = exec.Command("/bin/launchctl", "bootout", daemonTarget).Run()
		_ = os.Remove(plistPath)
	}()

	// 等待临时 daemon 启动并派发出独立 nerv-holder
	infoPath := filepath.Join(workDir, "holder_info.json")
	var info darwinKickstartInfo
	deadline := time.Now().Add(15 * time.Second)
	for {
		if raw, err := os.ReadFile(infoPath); err == nil && len(raw) > 0 {
			if jErr := json.Unmarshal(raw, &info); jErr == nil && info.HolderPID > 0 && info.ChildPID > 0 {
				break
			}
		}
		if errBytes, rErr := os.ReadFile(filepath.Join(workDir, "helper.err")); rErr == nil && len(errBytes) > 0 {
			t.Fatalf("daemon helper 启动 holder 失败: %s", string(errBytes))
		}
		if time.Now().After(deadline) {
			logRaw, _ := os.ReadFile(daemonLog)
			t.Fatalf("等待 daemon 启动 holder 超时，daemon.log=%s", string(logRaw))
		}
		time.Sleep(50 * time.Millisecond)
	}

	if !info.UsedLaunchd {
		t.Fatalf("gui/<uid> 可用时应通过独立 launchd 作业启动 holder，实际 UsedLaunchd=false")
	}

	// 执行真实 `launchctl kickstart -k` 强制重启父 daemon
	if out, err := exec.CommandContext(ctx, "/bin/launchctl", "kickstart", "-k", daemonTarget).CombinedOutput(); err != nil {
		t.Fatalf("launchctl kickstart -k %s 失败: %v (%s)", daemonTarget, err, string(out))
	}

	// 确认父 daemon 已真正换代重启（PID 变更）
	newDaemonPID := info.DaemonPID
	pidDeadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(pidDeadline) {
		if raw, err := os.ReadFile(filepath.Join(workDir, "daemon.pid")); err == nil {
			if p, pErr := strconv.Atoi(strings.TrimSpace(string(raw))); pErr == nil && p > 0 && p != info.DaemonPID {
				newDaemonPID = p
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if newDaemonPID == info.DaemonPID {
		t.Fatalf("launchctl kickstart -k 后父 daemon PID 应发生变更，仍为 %d", info.DaemonPID)
	}

	// 验证独立 nerv-holder 与受管子进程 PID 100% 存活不变
	if err := syscall.Kill(info.HolderPID, 0); err != nil {
		t.Fatalf("kickstart -k 后 nerv-holder (pid=%d) 意外死亡: %v", info.HolderPID, err)
	}
	if err := syscall.Kill(info.ChildPID, 0); err != nil {
		t.Fatalf("kickstart -k 后受管子进程 (pid=%d) 意外死亡: %v", info.ChildPID, err)
	}

	// 重附着验证 control_rev 1 -> 2 且 conn_epoch 不变，自检全部通过
	reCli, attResp, err := holder.DialAndAttach(ctx, info.UDSPath, &holderv1.AttachRequest{
		InstanceId:         "darwin-kickstart-1",
		ExpectedControlRev: 1,
		CallerId:           "darwin-daemon-after-kickstart",
	})
	if err != nil {
		t.Fatalf("kickstart -k 后重附着 holder 失败: %v", err)
	}
	if attResp.GetGrantedControlRev() != 2 {
		t.Fatalf("重附着 control_rev 应为 2，实际: %d", attResp.GetGrantedControlRev())
	}
	if attResp.GetConnEpoch() != 1 {
		t.Fatalf("重附着绝不能递增 conn_epoch，实际: %d", attResp.GetConnEpoch())
	}
	sc := reCli.SelfCheck()
	if !sc.GetSetsidOk() || !sc.GetStdioRedirected() || !sc.GetSigpipeIgnored() || !sc.GetSighupIgnored() || !sc.GetCgroupEscaped() {
		t.Fatalf("macOS StartupSelfCheckReport 未全部就绪: %+v", sc)
	}
	qResp, err := reCli.QueryProcessGroup(ctx)
	if err != nil || !qResp.GetObservable() || len(qResp.GetLiveChildPids()) == 0 {
		t.Fatalf("kickstart -k 后 QueryProcessGroup 应观测到存活子进程: resp=%+v err=%v", qResp, err)
	}

	t.Logf("[tr-mac kickstart -k PASS] daemon_pid=%d->%d holder_pid=%d child_pid=%d unit=%s rev=1->%d conn_epoch=%d",
		info.DaemonPID, newDaemonPID, info.HolderPID, info.ChildPID, info.UnitName, attResp.GetGrantedControlRev(), attResp.GetConnEpoch())

	// 终止受管子进程并断开连接，验证 holder 自动退出零残留
	sigResp, err := reCli.SignalProcessGroup(ctx, holderv1.SignalKind_SIGNAL_KIND_SIGTERM, 2000)
	if err != nil || !sigResp.GetAllExited() || len(sigResp.GetRemainingChildPids()) != 0 {
		t.Fatalf("SignalProcessGroup(SIGTERM) 未清零子进程: resp=%+v err=%v", sigResp, err)
	}
	_ = reCli.Close()

	exitDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(exitDeadline) {
		if err := syscall.Kill(info.HolderPID, 0); err == syscall.ESRCH {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("子进程退出后独立 holder (pid=%d) 未在超时内自动退出", info.HolderPID)
}
