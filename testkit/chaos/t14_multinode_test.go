//go:build multinode

// Package chaos_test 实现 T14/T15 真实跨机多节点（cs8000d Hub ↔ ssh l20x-2 Worker Node）
// 与真实异构 Harness（codex / claude / opencode / antigravity）端到端实战验证。
package chaos_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/app"
	"github.com/nerv-project/nerv/internal/drivers/antigravity"
	"github.com/nerv-project/nerv/internal/drivers/claude"
	"github.com/nerv-project/nerv/internal/drivers/codex"
	"github.com/nerv-project/nerv/internal/drivers/opencode"
	"github.com/nerv-project/nerv/internal/drivers/sdk"
	"github.com/nerv-project/nerv/internal/drivers/shared"
	"github.com/nerv-project/nerv/internal/drivers/shared/holder"
	holderv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
)

const (
	t14SSHHost   = "l20x-2"
	t14MacHost   = "tr-mac"
	t14Socks5    = "127.0.0.1:1055"
	t14AuthID    = "hub-t14"
	t14OwnerID   = "owner-t14"
	t14NodeID    = "l20x2-node"
	t14MacNodeID = "trmac-node"
	t14HubNodeID = "cs8000d-hub"
)

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// globalHarnessConfigPaths 列出 T15 红线监控的用户全局 Harness 配置文件路径（相对 $HOME）。
var globalHarnessConfigPaths = []string{
	".codex/config.toml",
	".codex/AGENTS.md",
	".codex/hooks.json",
	".claude/settings.json",
	".claude/settings.local.json",
	".claude/CLAUDE.md",
	".claude/config.json",
	".claude/.claude.json",
	".gemini/settings.json",
	".gemini/GEMINI.md",
	".config/opencode/opencode.json",
	".config/opencode/package.json",
}

// claudeJSONGuard 保存 ~/.claude.json 中受保护的用户配置字段（mcpServers 摘要及测试目录零入侵校验）。
type claudeJSONGuard struct {
	Present       bool
	MCPServersSHA string
}

// configSnapshot 聚合全部全局 Harness 配置文件的 SHA-256 基线与 ~/.claude.json 守卫摘要。
type configSnapshot struct {
	Files      map[string]string `json:"files"`
	ClaudeJSON claudeJSONGuard   `json:"claude_json"`
}

func snapshotLocalConfigs(t *testing.T, runPrefix string) configSnapshot {
	t.Helper()
	home, err := os.UserHomeDir()
	if err != nil {
		t.Fatalf("获取 HOME 失败: %v", err)
	}
	snap := configSnapshot{Files: make(map[string]string, len(globalHarnessConfigPaths))}
	for _, rel := range globalHarnessConfigPaths {
		p := filepath.Join(home, rel)
		data, err := os.ReadFile(p)
		if os.IsNotExist(err) {
			snap.Files[rel] = "<ABSENT>"
			continue
		}
		if err != nil {
			t.Fatalf("读取全局配置 %s 失败: %v", p, err)
		}
		sum := sha256.Sum256(data)
		snap.Files[rel] = hex.EncodeToString(sum[:])
	}
	// 单独校验 ~/.claude.json 的 mcpServers（claude CLI 自身会递增 numStartups，但严禁污染 mcpServers 或写测试目录项）
	cjPath := filepath.Join(home, ".claude.json")
	if raw, err := os.ReadFile(cjPath); err == nil {
		var doc map[string]any
		if uErr := json.Unmarshal(raw, &doc); uErr == nil {
			mcpRaw, _ := json.Marshal(doc["mcpServers"])
			sum := sha256.Sum256(mcpRaw)
			snap.ClaudeJSON = claudeJSONGuard{Present: true, MCPServersSHA: hex.EncodeToString(sum[:])}
			if runPrefix != "" {
				if projs, ok := doc["projects"].(map[string]any); ok {
					for k := range projs {
						if strings.Contains(k, runPrefix) {
							t.Fatalf("T15 违例：~/.claude.json projects 被写入测试路径 %s", k)
						}
					}
				}
			}
		}
	}
	return snap
}

func assertSnapshotsUnchanged(t *testing.T, host string, before, after configSnapshot) {
	t.Helper()
	var diffs []string
	for _, rel := range globalHarnessConfigPaths {
		if before.Files[rel] != after.Files[rel] {
			diffs = append(diffs, fmt.Sprintf("%s: before=%s after=%s", rel, before.Files[rel], after.Files[rel]))
		}
	}
	if before.ClaudeJSON.Present != after.ClaudeJSON.Present || before.ClaudeJSON.MCPServersSHA != after.ClaudeJSON.MCPServersSHA {
		diffs = append(diffs, fmt.Sprintf(".claude.json#mcpServers: before=%+v after=%+v", before.ClaudeJSON, after.ClaudeJSON))
	}
	if len(diffs) > 0 {
		t.Fatalf("T15 零污染红线违例（%s）：全局 Harness 配置发生变动:\n%s", host, strings.Join(diffs, "\n"))
	}
}

func snapshotRemoteConfigs(t *testing.T, runPrefix string) configSnapshot {
	return snapshotRemoteConfigsHost(t, t14SSHHost, runPrefix)
}

func snapshotRemoteConfigsHost(t *testing.T, host, runPrefix string) configSnapshot {
	t.Helper()
	py := `import hashlib, json, os, sys
home = os.path.expanduser("~")
paths = ` + mustJSON(globalHarnessConfigPaths) + `
run_prefix = sys.argv[1]
files = {}
for rel in paths:
    p = os.path.join(home, rel)
    if not os.path.exists(p):
        files[rel] = "<ABSENT>"
    else:
        files[rel] = hashlib.sha256(open(p, "rb").read()).hexdigest()
cj = {"Present": False, "MCPServersSHA": ""}
cjp = os.path.join(home, ".claude.json")
if os.path.exists(cjp):
    doc = json.load(open(cjp))
    mcp_raw = json.dumps(doc.get("mcpServers"), sort_keys=True, separators=(",", ":")).encode()
    cj = {"Present": True, "MCPServersSHA": hashlib.sha256(mcp_raw).hexdigest()}
    if run_prefix:
        for k in (doc.get("projects") or {}):
            if run_prefix in k:
                raise SystemExit("T15_PROJECT_LEAK:" + k)
print(json.dumps({"files": files, "claude_json": cj}))
`
	out := runSSHHost(t, host, 60*time.Second, fmt.Sprintf("python3 -c %s %s", shellQuote(py), shellQuote(runPrefix)))
	var snap configSnapshot
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &snap); err != nil {
		t.Fatalf("解析远端 %s 配置快照失败: %v\nraw=%s", host, err, out)
	}
	return snap
}

func mustJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "'\"'\"'") + "'"
}

func sshBaseArgsForHost(host string) []string {
	args := []string{
		"-o", "ConnectTimeout=30",
		"-o", "ServerAliveInterval=30",
		"-o", "ServerAliveCountMax=8",
		"-o", "BatchMode=yes",
	}
	cp := ""
	if host == t14MacHost {
		cp = os.Getenv("NERV_T14_SSH_CTRL_TRMAC")
	} else {
		cp = os.Getenv("NERV_T14_SSH_CTRL")
	}
	// 仅复用外层脚本已创建的 ControlPath（ControlMaster=no），绝不在 Go exec.Command 内派生后台 [mux] 守护进程继承 stdout/stderr 管道导致 Wait 挂死！
	if cp != "" {
		if _, err := os.Stat(cp); err == nil {
			args = append(args, "-o", "ControlMaster=no", "-o", "ControlPath="+cp)
		}
	}
	return args
}

func sshBaseArgs() []string {
	return sshBaseArgsForHost(t14SSHHost)
}

func runSSH(t *testing.T, timeout time.Duration, remoteCmd string) string {
	return runSSHHost(t, t14SSHHost, timeout, remoteCmd)
}

func runSSHHost(t *testing.T, host string, timeout time.Duration, remoteCmd string) string {
	t.Helper()
	var lastOut []byte
	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		args := append(sshBaseArgsForHost(host), host, remoteCmd)
		cmd := exec.CommandContext(ctx, "ssh", args...)
		out, err := cmd.CombinedOutput()
		cancel()
		if err == nil {
			return string(out)
		}
		lastOut, lastErr = out, err
		// 仅在 SSH 传输层断连（exit 255 或超时，如 DERP 瞬时抖动断 mux）时重置控制套接字并重试一次，绝不掩盖远端命令自身报错
		isTransportErr := errors.Is(ctx.Err(), context.DeadlineExceeded)
		if exitErr, ok := err.(*exec.ExitError); ok && exitErr.ExitCode() == 255 {
			isTransportErr = true
		}
		if isTransportErr && attempt == 0 {
			if host == t14MacHost {
				if cp := os.Getenv("NERV_T14_SSH_CTRL_TRMAC"); cp != "" {
					_ = os.Remove(cp)
				}
			} else if cp := os.Getenv("NERV_T14_SSH_CTRL"); cp != "" {
				_ = os.Remove(cp)
			}
			time.Sleep(2 * time.Second)
			continue
		}
		break
	}
	t.Fatalf("SSH %s 失败 (%v): %s\ncmd=%s", host, lastErr, string(lastOut), remoteCmd)
	return ""
}

func runSCP(t *testing.T, timeout time.Duration, localFiles []string, remoteDir string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	args := append([]string{"-C"}, sshBaseArgs()...)
	args = append(args, localFiles...)
	args = append(args, fmt.Sprintf("%s:%s/", t14SSHHost, remoteDir))
	cmd := exec.CommandContext(ctx, "scp", args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("SCP 至 %s:%s 失败 (%v): %s", t14SSHHost, remoteDir, err, string(out))
	}
}

func detectLocalTailscaleIPv4(t *testing.T) string {
	t.Helper()
	out, err := exec.Command("tailscale", "ip", "-4").CombinedOutput()
	if err != nil {
		t.Fatalf("获取本机 Tailscale IPv4 失败: %v\n%s", err, string(out))
	}
	ip := strings.TrimSpace(strings.Split(string(out), "\n")[0])
	if net.ParseIP(ip) == nil {
		t.Fatalf("非法本机 Tailscale IPv4: %q", ip)
	}
	return ip
}

func allocFreePortOn(t *testing.T, host string) int {
	t.Helper()
	ln, err := net.Listen("tcp", net.JoinHostPort(host, "0"))
	if err != nil {
		t.Fatalf("在 %s 分配空闲端口失败: %v", host, err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

// cleanProxyEnv 构造剥离宿主机 HTTP/HTTPS/ALL_PROXY 的环境变量列表，避免 cs8000d 访问 Tailscale 内网被外网代理劫持。
func cleanProxyEnv(extra ...string) []string {
	var out []string
	for _, kv := range os.Environ() {
		k, _, _ := strings.Cut(kv, "=")
		lk := strings.ToLower(k)
		if lk == "http_proxy" || lk == "https_proxy" || lk == "all_proxy" {
			continue
		}
		out = append(out, kv)
	}
	return append(out, extra...)
}

func runLocalNervctl(t *testing.T, nervctlPath string, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, nervctlPath, args...)
	cmd.Env = cleanProxyEnv()
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("本机 nervctl %v 失败 (%v):\n%s", args, err, string(out))
	}
	return string(out)
}

func runRemoteNervctl(t *testing.T, remoteBin string, args ...string) string {
	return runRemoteNervctlOn(t, t14SSHHost, remoteBin, args...)
}

func runRemoteNervctlOn(t *testing.T, host, remoteBin string, args ...string) string {
	t.Helper()
	var quoted []string
	quoted = append(quoted, shellQuote(remoteBin))
	for _, a := range args {
		quoted = append(quoted, shellQuote(a))
	}
	return runSSHHost(t, host, 60*time.Second, strings.Join(quoted, " "))
}

// directHTTPClient 创建不走环境代理的直连 HTTP 客户端（用于 cs8000d 直连自身 Tailscale IP）。
func directHTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			Proxy:       nil,
			DialContext: (&net.Dialer{Timeout: 10 * time.Second}).DialContext,
		},
	}
}

// runOneRealHarnessRound 驱动单个真实 Harness 完成 Probe -> Spawn -> SubmitTurn -> Quiesce -> CloseTerminateOwned。
func runOneRealHarnessRound(
	t *testing.T,
	hostLabel string,
	name string,
	drv spi.HarnessDriver,
	bin string,
	model string,
	extraEnv map[string]string,
	workDir string,
	mcpURL string,
	useDetachedHolder bool,
	timeout time.Duration,
) {
	t.Helper()
	if _, err := exec.LookPath(bin); err != nil {
		t.Fatalf("[%s/%s] 未找到真实二进制 %s: %v", hostLabel, name, bin, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	tStart := time.Now()

	// 1. Probe
	ev, err := drv.Probe(ctx, spi.ProbeSpec{Binary: bin})
	if err != nil {
		t.Fatalf("[%s/%s] Probe 失败: %v", hostLabel, name, err)
	}
	t.Logf("[%s/%s] Probe OK: binary=%s version=%s mode=%s entries=%d", hostLabel, name, ev.GetBinary(), ev.GetVersion(), ev.GetMode(), len(ev.GetEntries()))

	// 2. Spawn
	instID := fmt.Sprintf("t14-%s-%d", name, time.Now().UnixNano()%100000)
	spawnKey := &nervv1.OpKey{
		Issuer:      t14AuthID,
		SubjectId:   t14OwnerID,
		TargetScope: t14AuthID + "/agent/" + instID,
		OpId:        "op-spawn-" + instID,
	}
	handle, spawnRes, err := drv.Spawn(ctx, spawnKey, spi.SpawnSpec{
		InstanceID:     instID,
		RunEpoch:       1,
		Binary:         bin,
		Model:          model,
		WorkDir:        workDir,
		McpEndpointURL: mcpURL,
		ExtraEnv:       extraEnv,
		UseHolder:      useDetachedHolder,
	})
	if err != nil || spawnRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("[%s/%s] Spawn 失败 (耗时 %v): res=%+v err=%v", hostLabel, name, time.Since(tStart), spawnRes, err)
	}
	tSpawn := time.Since(tStart)
	t.Logf("[%s/%s] Spawn OK (耗时 %v): instance=%s uds=%s effect=%s", hostLabel, name, tSpawn, handle.InstanceID, handle.HolderUDS, spawnRes.GetReceipt().GetEffectEvidence().GetEffectRef())

	closed := false
	defer func() {
		if !closed {
			cCtx, cCancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cCancel()
			_, _ = drv.Close(cCtx, handle, &nervv1.OpKey{
				Issuer: t14AuthID, SubjectId: t14OwnerID, TargetScope: t14AuthID + "/agent/" + instID, OpId: "op-close-defer-" + instID,
			}, spi.CloseTerminateOwned)
		}
	}()

	// 3. StreamEvents
	facts, err := drv.StreamEvents(ctx, handle, 0)
	if err != nil {
		t.Fatalf("[%s/%s] StreamEvents 失败: %v", hostLabel, name, err)
	}
	defer facts.Close()

	// 4. SubmitTurn（极简无副作用指令）
	turnKey := &nervv1.OpKey{
		Issuer:      t14AuthID,
		SubjectId:   t14OwnerID,
		TargetScope: t14AuthID + "/agent/" + instID,
		OpId:        "op-turn-" + instID,
	}
	turnStart := time.Now()
	turnRes, err := drv.SubmitTurn(ctx, handle, turnKey, &nervv1.DeliveryFrame{
		FrameVersion:   "v1",
		DeliveryId:     "dlv-" + instID,
		AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_OWNER,
		From:           "t14-coordinator",
		OwnerId:        t14OwnerID,
		Trust:          "same_owner_open",
		Payload:        []byte("Reply with exactly the single token T14_OK and do not call any tools or modify any files."),
	})
	if err != nil || turnRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("[%s/%s] SubmitTurn 失败: res=%+v err=%v", hostLabel, name, turnRes, err)
	}

	var sawOpened, sawClosed bool
	var closeReason nervv1.TurnCloseReason
	var turnID spi.TurnID
	for !sawClosed {
		select {
		case <-ctx.Done():
			t.Fatalf("[%s/%s] 等待回合结束超时 (sawOpened=%v, 耗时 %v): %v", hostLabel, name, sawOpened, time.Since(turnStart), ctx.Err())
		case f, ok := <-facts.Events():
			if !ok {
				t.Fatalf("[%s/%s] FactStream 提前关闭 (sawOpened=%v)", hostLabel, name, sawOpened)
			}
			t.Logf("[%s/%s] 观测事实: kind=%s turn=%s close_reason=%s exit=%d", hostLabel, name, f.Kind, f.TurnID, f.CloseReason, f.ExitCode)
			switch f.Kind {
			case spi.FactTurnOpened:
				sawOpened = true
				turnID = f.TurnID
			case spi.FactTurnClosed:
				sawClosed = true
				closeReason = f.CloseReason
			case spi.FactProcExited:
				t.Fatalf("[%s/%s] 受管进程在回合结束前意外退出: exit=%d sig=%s", hostLabel, name, f.ExitCode, f.SignalName)
			}
		}
	}
	tTurn := time.Since(turnStart)
	if !sawOpened {
		t.Fatalf("[%s/%s] 收到 FactTurnClosed(%s) 但未观测到 FactTurnOpened", hostLabel, name, closeReason)
	}
	if closeReason != nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED {
		t.Fatalf("[%s/%s] 回合关闭原因非 COMPLETED，实际: %s (turn=%s)", hostLabel, name, closeReason, turnID)
	}

	// 5. Quiesce 观测（真实 Harness 可能携带常驻 MCP/worker 子进程，断言可观测）
	qState, err := drv.Quiesce(ctx, handle)
	if err != nil {
		t.Fatalf("[%s/%s] Quiesce 失败: %v", hostLabel, name, err)
	}
	t.Logf("[%s/%s] Quiesce OK: state=%s", hostLabel, name, qState.String())
	if qState == nervv1.QuiesceState_QUIESCE_STATE_UNSPECIFIED || qState == nervv1.QuiesceState_QUIESCE_STATE_UNOBSERVABLE {
		t.Fatalf("[%s/%s] 受管 Spawned 实例 Quiesce 不可观测: %s", hostLabel, name, qState.String())
	}

	// 6. CloseTerminateOwned（彻底终止并清零子进程树）
	closeRes, err := drv.Close(ctx, handle, &nervv1.OpKey{
		Issuer: t14AuthID, SubjectId: t14OwnerID, TargetScope: t14AuthID + "/agent/" + instID, OpId: "op-close-" + instID,
	}, spi.CloseTerminateOwned)
	closed = true
	if err != nil || closeRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("[%s/%s] CloseTerminateOwned 失败: res=%+v err=%v", hostLabel, name, closeRes, err)
	}
	t.Logf("[%s/%s] 全流程 PASS！总耗时=%v (Spawn=%v, Turn=%v)", hostLabel, name, time.Since(tStart), tSpawn, tTurn)
}

// verifyDetachedHolderKeepalive 在当前主机上使用真实 nervd 二进制验证独立 OS nerv-holder 脱离保活：
// 派生独立 nervd holder 进程 -> 记录 holder_pid 与 child_pid -> 断开控制连接模拟 nervd 重启 ->
// 断言双 PID 100% 存活不变 -> 新客户端重附着验证 control_rev 递增且 conn_epoch 不变 -> 清理归零。
func verifyDetachedHolderKeepalive(t *testing.T, hostLabel, nervdPath, baseDir string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	stateDir := filepath.Join(baseDir, "holder-keepalive-"+hostLabel)
	instID := fmt.Sprintf("keepalive-%s-%d", hostLabel, time.Now().UnixNano()%100000)

	launchRes, err := holder.LaunchDetachedHolder(ctx, holder.LaunchOptions{
		HolderBinary: nervdPath,
		StateDir:     stateDir,
		Spec: &holderv1.HolderSpawnSpec{
			InstanceId:          instID,
			RunEpoch:            1,
			ConnEpoch:           1,
			FramingMode:         holderv1.FramingMode_FRAMING_MODE_NDJSON,
			RingCapacityBytes:   1 << 20,
			StderrCapacityBytes: 256 << 10,
			MaxFrameBytes:       shared.DefaultMaxFrameBytes,
			OrphanGracePolicy:   holderv1.OrphanGracePolicy_ORPHAN_GRACE_POLICY_KEEP,
			Command:             "sh",
			Args:                []string{"-c", "while true; do echo '{\"tick\":1}'; sleep 0.3; done"},
			WorkDir:             baseDir,
		},
		ReadyTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("[%s] LaunchDetachedHolder 失败: %v", hostLabel, err)
	}

	// 1. 首次附着记录独立 holder_pid 与受管 child_pid
	cli1, att1, err := holder.DialAndAttach(ctx, launchRes.UDSPath, &holderv1.AttachRequest{
		InstanceId:         instID,
		ExpectedControlRev: 0,
		LastEventOffset:    0,
		CallerId:           "nervd-before-restart",
	})
	if err != nil {
		t.Fatalf("[%s] 首次 Attach 失败: %v", hostLabel, err)
	}
	sc1 := att1.GetSelfCheck()
	holderPID := int(sc1.GetHolderPid())
	childPID := int(sc1.GetChildPid())
	if holderPID <= 0 || holderPID == os.Getpid() {
		t.Fatalf("[%s] holder 未运行在独立 OS 进程: holder_pid=%d self_pid=%d", hostLabel, holderPID, os.Getpid())
	}
	if childPID <= 0 {
		t.Fatalf("[%s] 无效受管子进程 PID: %d", hostLabel, childPID)
	}
	t.Logf("[%s] Detached Holder 启动成功: used_systemd=%v used_launchd=%v unit=%s holder_pid=%d child_pid=%d control_rev=%d conn_epoch=%d",
		hostLabel, launchRes.UsedSystemdRun, launchRes.UsedLaunchd, launchRes.UnitName, holderPID, childPID, att1.GetGrantedControlRev(), att1.GetConnEpoch())

	// 确保退出前清理受管子进程树
	defer func() {
		if c, _, err := holder.DialAndAttach(context.Background(), launchRes.UDSPath, &holderv1.AttachRequest{
			InstanceId: instID, CallerId: "cleanup",
		}); err == nil {
			_, _ = c.SignalProcessGroup(context.Background(), holderv1.SignalKind_SIGNAL_KIND_SIGKILL, 2000)
			_ = c.Close()
		}
		_ = syscall.Kill(childPID, syscall.SIGKILL)
		_ = syscall.Kill(holderPID, syscall.SIGTERM)
	}()

	// 2. 断开首个控制连接，模拟 nervd 崩溃/重启窗口（500ms）
	_ = cli1.Close()
	time.Sleep(500 * time.Millisecond)

	if err := syscall.Kill(holderPID, 0); err != nil {
		t.Fatalf("[%s] nervd 断开后独立 holder_pid=%d 未存活: %v", hostLabel, holderPID, err)
	}
	if err := syscall.Kill(childPID, 0); err != nil {
		t.Fatalf("[%s] nervd 断开后受管 child_pid=%d 未存活: %v", hostLabel, childPID, err)
	}

	// 3. 新控制端重附着，核验双 PID 100% 不变、control_rev 严格递增、conn_epoch 不变
	cli2, att2, err := holder.DialAndAttach(ctx, launchRes.UDSPath, &holderv1.AttachRequest{
		InstanceId:         instID,
		ExpectedControlRev: att1.GetGrantedControlRev(),
		LastEventOffset:    0,
		CallerId:           "nervd-after-restart",
	})
	if err != nil {
		t.Fatalf("[%s] 模拟重启后重附着失败: %v", hostLabel, err)
	}
	sc2 := att2.GetSelfCheck()
	if int(sc2.GetHolderPid()) != holderPID || int(sc2.GetChildPid()) != childPID {
		t.Fatalf("[%s] 重启前后 PID 漂移: before=(%d,%d) after=(%d,%d)", hostLabel, holderPID, childPID, sc2.GetHolderPid(), sc2.GetChildPid())
	}
	if att2.GetGrantedControlRev() <= att1.GetGrantedControlRev() {
		t.Fatalf("[%s] 重附着 control_rev 未递增: %d -> %d", hostLabel, att1.GetGrantedControlRev(), att2.GetGrantedControlRev())
	}
	if att2.GetConnEpoch() != att1.GetConnEpoch() {
		t.Fatalf("[%s] 重附着 conn_epoch 发生漂移: %d -> %d", hostLabel, att1.GetConnEpoch(), att2.GetConnEpoch())
	}

	// 4. 发送 SIGKILL 清零受管进程树，确认受管子进程归零且独立 holder 自动退出
	sigResp, err := cli2.SignalProcessGroup(ctx, holderv1.SignalKind_SIGNAL_KIND_SIGKILL, 3000)
	if err != nil || !sigResp.GetAllExited() || len(sigResp.GetRemainingChildPids()) != 0 {
		t.Fatalf("[%s] 清零受管子进程失败: resp=%+v err=%v", hostLabel, sigResp, err)
	}
	_ = cli2.Close()

	// 等待独立 holder 自动收敛退出（最长 8s）
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(holderPID, 0); err != nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := syscall.Kill(holderPID, 0); err == nil {
		t.Fatalf("[%s] 受管子进程归零后独立 holder_pid=%d 未自动收敛退出", hostLabel, holderPID)
	}
	t.Logf("[%s] Detached Holder 重启保活与零残留验证 PASS！(holder_pid=%d child_pid=%d rev=%d->%d)",
		hostLabel, holderPID, childPID, att1.GetGrantedControlRev(), att2.GetGrantedControlRev())
}

// TestT14RealHarnessesLocal 实机驱动本机 cs8000d 4 家异构 Harness（codex / claude / opencode / antigravity），
// 经真实 internal/drivers/* + 独立 nervd holder + 本地静态 MCP 端点跑通受管回合，并校验 T15 全局配置 SHA-256 零变动。
func TestT14RealHarnessesLocal(t *testing.T) {
	runRoot, err := os.MkdirTemp("/tmp", "nerv-t14-local-*")
	if err != nil {
		t.Fatalf("创建隔离工作目录失败: %v", err)
	}
	runBase := filepath.Base(runRoot)
	before := snapshotLocalConfigs(t, runBase)
	t.Cleanup(func() {
		_ = os.RemoveAll(runRoot)
		after := snapshotLocalConfigs(t, runBase)
		assertSnapshotsUnchanged(t, "cs8000d", before, after)
	})

	nervdPath := os.Getenv("NERV_T14_NERVD_BIN")
	if nervdPath == "" {
		nervdPath, _ = buildChaosBinaries(t)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	node, err := app.StartStandalone(ctx, app.CommonFlags{
		DataDir:        filepath.Join(runRoot, "standalone"),
		ListenAddr:     "127.0.0.1:0",
		MCPListenAddr:  "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		AuthorityID:    t14AuthID,
		NodeID:         "cs8000d-t14",
		OwnerID:        t14OwnerID,
		LocalTrustOnly: true,
	}, nil)
	if err != nil {
		t.Fatalf("启动本地 Standalone MCP 服务失败: %v", err)
	}
	t.Cleanup(func() { _ = node.Close(context.Background()) })

	mcpURL := node.MCPURL + "/mcp/v1/worker"
	t.Logf("cs8000d 真实静态 MCP Worker 端点: %s (holder_bin=%s)", mcpURL, nervdPath)

	cleanNoProxy := map[string]string{
		"HTTP_PROXY":  "",
		"HTTPS_PROXY": "",
		"http_proxy":  "",
		"https_proxy": "",
		"ALL_PROXY":   "",
		"all_proxy":   "",
	}
	httpProxy7897 := map[string]string{
		"HTTP_PROXY":  "http://127.0.0.1:7897",
		"HTTPS_PROXY": "http://127.0.0.1:7897",
		"http_proxy":  "http://127.0.0.1:7897",
		"https_proxy": "http://127.0.0.1:7897",
		"ALL_PROXY":   "",
		"all_proxy":   "",
		"NO_PROXY":    "127.0.0.1,localhost,::1",
		"no_proxy":    "127.0.0.1,localhost,::1",
	}

	cases := []struct {
		name      string
		bin       string
		model     string
		extraEnv  map[string]string
		useHolder bool
		timeout   time.Duration
		makeDrv   func(stateDir string) spi.HarnessDriver
	}{
		{
			name:      "codex",
			bin:       "codex",
			extraEnv:  httpProxy7897,
			useHolder: true,
			timeout:   90 * time.Second,
			makeDrv: func(stateDir string) spi.HarnessDriver {
				return codex.New(codex.WithStateRootDir(stateDir), codex.WithOwnerNode(t14OwnerID, "cs8000d-t14"), codex.WithHolderBinary(nervdPath))
			},
		},
		{
			name:      "claude",
			bin:       "claude",
			extraEnv:  cleanNoProxy,
			useHolder: true,
			timeout:   90 * time.Second,
			makeDrv: func(stateDir string) spi.HarnessDriver {
				return claude.New(claude.WithStateRootDir(stateDir), claude.WithOwnerNode(t14OwnerID, "cs8000d-t14"), claude.WithHolderBinary(nervdPath))
			},
		},
		{
			name:      "opencode",
			bin:       "opencode",
			model:     "openrouter/openai/gpt-4o-mini",
			extraEnv:  httpProxy7897,
			useHolder: false,
			timeout:   90 * time.Second,
			makeDrv: func(stateDir string) spi.HarnessDriver {
				return opencode.New(opencode.WithStateRootDir(stateDir), opencode.WithOwnerNode(t14OwnerID, "cs8000d-t14"))
			},
		},
		{
			name:      "antigravity",
			bin:       "agy",
			useHolder: true,
			timeout:   120 * time.Second,
			makeDrv: func(stateDir string) spi.HarnessDriver {
				return antigravity.New(antigravity.WithStateRootDir(stateDir), antigravity.WithOwnerID(t14OwnerID), antigravity.WithNodeID("cs8000d-t14"), antigravity.WithHolderBinary(nervdPath))
			},
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			workDir := filepath.Join(runRoot, "ws-"+tc.name)
			stateDir := filepath.Join(runRoot, "drv-"+tc.name)
			if err := os.MkdirAll(workDir, 0o700); err != nil {
				t.Fatalf("创建工作区失败: %v", err)
			}
			runOneRealHarnessRound(t, "cs8000d", tc.name, tc.makeDrv(stateDir), tc.bin, tc.model, tc.extraEnv, workDir, mcpURL, tc.useHolder, tc.timeout)
		})
	}
}

// TestT14RealHarnessesRemoteHost 供预编译的 t14.test 在远端 l20x-2 主机上直接执行，
// 实机驱动 l20x-2 的 codex / claude / antigravity 并校验 T15 全局配置 SHA-256 零变动。
func TestT14RealHarnessesRemoteHost(t *testing.T) {
	if os.Getenv("NERV_T14_RUN_ON_REMOTE") != "1" {
		t.Skip("仅在目标远端主机（NERV_T14_RUN_ON_REMOTE=1）下运行")
	}
	runDir := os.Getenv("NERV_T14_RUN_DIR")
	if runDir == "" {
		t.Fatal("缺少 NERV_T14_RUN_DIR")
	}
	nervdPath := os.Getenv("NERV_T14_NERVD_BIN")
	if nervdPath == "" {
		t.Fatal("缺少 NERV_T14_NERVD_BIN")
	}
	runBase := filepath.Base(runDir)
	before := snapshotLocalConfigs(t, runBase)
	t.Cleanup(func() {
		after := snapshotLocalConfigs(t, runBase)
		assertSnapshotsUnchanged(t, "l20x-2", before, after)
	})

	harnessRoot := filepath.Join(runDir, "remote-harnesses")
	if err := os.MkdirAll(harnessRoot, 0o700); err != nil {
		t.Fatalf("创建远端 Harness 目录失败: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	node, err := app.StartStandalone(ctx, app.CommonFlags{
		DataDir:        filepath.Join(harnessRoot, "standalone"),
		ListenAddr:     "127.0.0.1:0",
		MCPListenAddr:  "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		AuthorityID:    t14AuthID,
		NodeID:         t14NodeID,
		OwnerID:        t14OwnerID,
		LocalTrustOnly: true,
	}, nil)
	if err != nil {
		t.Fatalf("l20x-2 启动本地 Standalone MCP 失败: %v", err)
	}
	t.Cleanup(func() { _ = node.Close(context.Background()) })

	mcpURL := node.MCPURL + "/mcp/v1/worker"
	t.Logf("l20x-2 真实静态 MCP Worker 端点: %s (holder_bin=%s)", mcpURL, nervdPath)

	cases := []struct {
		name    string
		bin     string
		timeout time.Duration
		makeDrv func(stateDir string) spi.HarnessDriver
	}{
		{
			name:    "codex",
			bin:     "codex",
			timeout: 90 * time.Second,
			makeDrv: func(stateDir string) spi.HarnessDriver {
				return codex.New(codex.WithStateRootDir(stateDir), codex.WithOwnerNode(t14OwnerID, t14NodeID), codex.WithHolderBinary(nervdPath))
			},
		},
		{
			name:    "claude",
			bin:     "claude",
			timeout: 90 * time.Second,
			makeDrv: func(stateDir string) spi.HarnessDriver {
				return claude.New(claude.WithStateRootDir(stateDir), claude.WithOwnerNode(t14OwnerID, t14NodeID), claude.WithHolderBinary(nervdPath))
			},
		},
		{
			name:    "antigravity",
			bin:     "agy",
			timeout: 120 * time.Second,
			makeDrv: func(stateDir string) spi.HarnessDriver {
				return antigravity.New(antigravity.WithStateRootDir(stateDir), antigravity.WithOwnerID(t14OwnerID), antigravity.WithNodeID(t14NodeID), antigravity.WithHolderBinary(nervdPath))
			},
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			workDir := filepath.Join(harnessRoot, "ws-"+tc.name)
			stateDir := filepath.Join(harnessRoot, "drv-"+tc.name)
			if err := os.MkdirAll(workDir, 0o700); err != nil {
				t.Fatalf("创建工作区失败: %v", err)
			}
			runOneRealHarnessRound(t, "l20x-2", tc.name, tc.makeDrv(stateDir), tc.bin, "", nil, workDir, mcpURL, true, tc.timeout)
		})
	}
}

// TestT14RemoteNodeWorkflow 供预编译的 t14.test 在 l20x-2 主机上执行，经 127.0.0.1:1055 SOCKS5 连接 cs8000d Hub：
// 1. 真实跨机权限审批闭环（l20x-2 上报 card.open -> cs8000d Hub nervctl device sign 签署 -> 跨机下发 card.decided -> l20x-2 执行并回送 card.result）；
// 2. 真实跨机 Emergency STOP（cs8000d Hub 全局急停 -> l20x-2 推进 stop_epoch + 停掉受管进程 -> 同目录重启 l20x-2 Node 验证零复活）；
// 3. 真实 l20x-2 Detached nerv-holder 重启保活验证。
func TestT14RemoteNodeWorkflow(t *testing.T) {
	if os.Getenv("NERV_T14_RUN_ON_REMOTE") != "1" {
		t.Skip("仅在目标远端主机（NERV_T14_RUN_ON_REMOTE=1）下运行")
	}
	hubLeafURL := os.Getenv("NERV_T14_HUB_LEAF_URL")
	socks5Addr := os.Getenv("NERV_T14_SOCKS5")
	runDir := os.Getenv("NERV_T14_RUN_DIR")
	nervdPath := os.Getenv("NERV_T14_NERVD_BIN")
	reqID := os.Getenv("NERV_T14_PERM_REQ_ID")
	nodeID := envOr("NERV_T14_NODE_ID", t14NodeID)
	hostLabel := envOr("NERV_T14_HOST_LABEL", "l20x-2")
	if hubLeafURL == "" || runDir == "" || nervdPath == "" || reqID == "" {
		t.Fatalf("缺少远端工作流环境变量: hubLeafURL=%q runDir=%q nervd=%q reqID=%q", hubLeafURL, runDir, nervdPath, reqID)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	// 先在本节点实测独立 OS nerv-holder 重启保活（Linux systemd/setsid 或 macOS launchd）
	if os.Getenv("NERV_T14_SKIP_HOLDER_CHECK") != "1" {
		verifyDetachedHolderKeepalive(t, hostLabel, nervdPath, runDir)
	}

	nodeDataDir := filepath.Join(runDir, "remote-node-wf-"+nodeID)
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("定位 t14.test 失败: %v", err)
	}

	startRemoteNode := func() *app.NodeInstance {
		reg := shared.NewRegistry()
		_ = reg.Register("sdk", sdk.New(
			sdk.WithStateRootDir(filepath.Join(nodeDataDir, "drivers", "sdk")),
			sdk.WithOwnerNode(t14OwnerID, nodeID),
			sdk.WithHolderBinary(nervdPath),
		))
		inst, err := app.StartNode(ctx, app.CommonFlags{
			DataDir:        nodeDataDir,
			ListenAddr:     "127.0.0.1:0",
			MCPListenAddr:  "127.0.0.1:0",
			NATSAddr:       "127.0.0.1:0",
			HubNATSURL:     hubLeafURL,
			Socks5ProxyURL: socks5Addr,
			AuthorityID:    t14AuthID,
			NodeID:         nodeID,
			OwnerID:        t14OwnerID,
		}, reg)
		if err != nil {
			t.Fatalf("%s StartNode (socks5=%q -> %s) 失败: %v", hostLabel, socks5Addr, hubLeafURL, err)
		}
		return inst
	}

	node1 := startRemoteNode()
	defer func() {
		if node1 != nil {
			_ = node1.Close(context.Background())
		}
	}()

	// 启动真实 SDK 受管 Worker（经独立 nervd holder 托管）
	workerID := "ag-" + nodeID + "-perm"
	_, _, err = node1.Runtime.Runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: t14AuthID, SubjectId: t14OwnerID, TargetScope: t14AuthID + "/swarm/sw-t14", OpId: "op-start-" + workerID,
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: workerID, SwarmId: "sw-t14", Name: workerID, Role: "worker", Harness: "sdk",
			OwnerId: t14OwnerID, NodeId: nodeID, InstanceId: "inst-" + workerID, RunEpoch: 1,
			Ownership: nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED, TrustTier: nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN,
			McpRole: nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_WORKER, PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
		SpawnSpec: spi.SpawnSpec{
			InstanceID:     "inst-" + workerID,
			RunEpoch:       1,
			Binary:         exe,
			Mode:           "sdk-stdio",
			McpEndpointURL: node1.MCPURL + "/mcp/v1/worker",
			ExtraEnv:       map[string]string{envChaosSDKWorker: "1"},
			UseHolder:      true,
		},
	})
	if err != nil {
		t.Fatalf("%s StartAgent(%s) 失败: %v", hostLabel, workerID, err)
	}
	// StartAgent 完成后 Agent 已处于 RUNTIME_STATE_WAITING，可直接投递 require_permission 触发真实原生权限弹窗 -> 跨 LeafNode 上报 card.open 至 cs8000d Hub！
	if err := node1.Runtime.Runner.EnqueueEvent(ctx, workerID, &nervv1.DeliveryFrame{
		FrameVersion:   "v1",
		AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_OWNER,
		From:           "t14-coordinator",
		OwnerId:        t14OwnerID,
		Trust:          "same_owner_open",
		Payload:        []byte("require_permission:" + reqID),
	}); err != nil {
		t.Fatalf("%s EnqueueEvent(require_permission) 失败: %v", hostLabel, err)
	}
	fmt.Printf("T14_MARKER:PERM_TRIGGERED:%s\n", reqID)

	// 等待 cs8000d Hub 经 nervctl device sign 签署并跨机下发 card.decided -> 本节点执行完毕并关闭回合
	// （广域网 DERP 高 RTT 下需涵盖 card.open 排队 + 人工签署 + AuthorizeDispatch 权威版本复核窗口）
	permDone := false
	permDL := time.Now().Add(150 * time.Second)
	for time.Now().Before(permDL) {
		exp, err := node1.Runtime.Runner.Explain(ctx, workerID)
		if err == nil && !exp.GetTurnOpen() && exp.GetLastTurnCloseReason() == nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED {
			permDone = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !permDone {
		exp, _ := node1.Runtime.Runner.Explain(ctx, workerID)
		t.Fatalf("%s 等待跨机权限审批闭环超时: explain=%+v", hostLabel, exp)
	}
	fmt.Printf("T14_MARKER:PERM_APPLIED:%s\n", reqID)

	// 2. 启动受管 SDK Worker 并进入 wait_steer 活跃回合，等待 cs8000d Hub 发来跨机 Emergency STOP
	stopWorkerID := "ag-" + nodeID + "-stop"
	_, _, err = node1.Runtime.Runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: t14AuthID, SubjectId: t14OwnerID, TargetScope: t14AuthID + "/swarm/sw-t14", OpId: "op-start-" + stopWorkerID,
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: stopWorkerID, SwarmId: "sw-t14", Name: stopWorkerID, Role: "worker", Harness: "sdk",
			OwnerId: t14OwnerID, NodeId: nodeID, InstanceId: "inst-" + stopWorkerID, RunEpoch: 1,
			Ownership: nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED, TrustTier: nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN,
			McpRole: nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_WORKER, PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
		SpawnSpec: spi.SpawnSpec{
			InstanceID:     "inst-" + stopWorkerID,
			RunEpoch:       1,
			Binary:         exe,
			Mode:           "sdk-stdio",
			McpEndpointURL: node1.MCPURL + "/mcp/v1/worker",
			ExtraEnv:       map[string]string{envChaosSDKWorker: "1"},
			UseHolder:      true,
		},
	})
	if err != nil {
		t.Fatalf("%s StartAgent(%s) 失败: %v", hostLabel, stopWorkerID, err)
	}
	if err := node1.Runtime.Runner.EnqueueEvent(ctx, stopWorkerID, &nervv1.DeliveryFrame{
		FrameVersion:   "v1",
		AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_OWNER,
		From:           "t14-coordinator",
		OwnerId:        t14OwnerID,
		Trust:          "same_owner_open",
		Payload:        []byte("wait_steer"),
	}); err != nil {
		t.Fatalf("%s EnqueueEvent(wait_steer) 失败: %v", hostLabel, err)
	}
	fmt.Printf("T14_MARKER:READY_FOR_STOP\n")

	// 轮询本机 local-state.db 直到收到跨机 Emergency STOP 并推进 stop_epoch >= 1
	var stopEpoch uint64
	stopDL := time.Now().Add(60 * time.Second)
	for time.Now().Before(stopDL) {
		for _, scope := range []string{"global", "node:" + nodeID, "swarm:sw-t14", "agent:" + workerID} {
			if st, ok, err := node1.LocalDB.GetStopState(ctx, scope); err == nil && ok && st.StopEpoch >= 1 {
				stopEpoch = st.StopEpoch
				break
			}
		}
		if stopEpoch >= 1 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if stopEpoch == 0 {
		t.Fatalf("%s 未在 60s 内收到跨机 Emergency STOP 或未持久化 stop_epoch >= 1", hostLabel)
	}
	t.Logf("%s 收到跨机 Emergency STOP！已落盘 stop_epoch=%d", hostLabel, stopEpoch)

	// 关闭 node1 并以完全相同的 nodeDataDir 重启 Node，验证 stop_epoch 持久存在且零复活！
	_ = node1.Close(context.Background())
	node1 = nil

	node2 := startRemoteNode()
	defer node2.Close(context.Background())

	var persistedEpoch uint64
	for _, scope := range []string{"global", "node:" + nodeID, "swarm:sw-t14", "agent:" + workerID} {
		if st, ok, err := node2.LocalDB.GetStopState(ctx, scope); err == nil && ok && st.StopEpoch >= 1 {
			persistedEpoch = st.StopEpoch
			break
		}
	}
	if persistedEpoch < stopEpoch {
		t.Fatalf("%s 重启后 stop_epoch 丢失: before=%d after=%d", hostLabel, stopEpoch, persistedEpoch)
	}

	// 重启后尝试拉起新 Agent 必须被 STOP 锁以精确的 ERROR_CODE_STOP_EPOCH_ACTIVE 拒绝（严禁将任意错误判 PASS）
	_, res, startErr := node2.Runtime.Runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: t14AuthID, SubjectId: t14OwnerID, TargetScope: t14AuthID + "/swarm/sw-t14", OpId: "op-resurrect-attempt-" + nodeID,
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "ag-ghost-" + nodeID, SwarmId: "sw-t14", Name: "ghost-" + nodeID, Role: "worker", Harness: "sdk",
			OwnerId: t14OwnerID, NodeId: nodeID, InstanceId: "inst-ghost-" + nodeID, RunEpoch: 1,
			Ownership: nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED, TrustTier: nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN,
		},
		SpawnSpec: spi.SpawnSpec{
			InstanceID: "inst-ghost-" + nodeID, RunEpoch: 1, Binary: exe, Mode: "sdk-stdio",
			ExtraEnv: map[string]string{envChaosSDKWorker: "1"},
		},
	})
	if startErr == nil || spi.ErrorCodeOf(startErr) != nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE {
		t.Fatalf("严重违例：%s 重启后 StartAgent 未返回精确的 ERROR_CODE_STOP_EPOCH_ACTIVE！err=%v (code=%s) res=%+v",
			hostLabel, startErr, spi.ErrorCodeOf(startErr), res)
	}
	if res == nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED || res.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE {
		t.Fatalf("严重违例：%s 重启后 StartAgent OpResult 非 REJECTED(ERROR_CODE_STOP_EPOCH_ACTIVE)！res=%+v", hostLabel, res)
	}
	fmt.Printf("T14_MARKER:STOP_RESTART_ZERO_RESURRECTION_OK:epoch=%d\n", persistedEpoch)
	t.Logf("%s 跨机 Emergency STOP + 重启零复活 100%% PASS (stop_epoch=%d, code=%s)", hostLabel, persistedEpoch, res.GetErrorCode())
}

// TestT14CrossNodeEndToEnd 是 T14 + T15 真实跨机（cs8000d Hub ↔ ssh l20x-2 Worker Node）总编排端到端验收测试。
func TestT14CrossNodeEndToEnd(t *testing.T) {
	runTag := envOr("NERV_T14_RUN_TAG", fmt.Sprintf("t14-run-%d", time.Now().UTC().UnixNano()))
	runID := runTag
	localRunDir := filepath.Join("/tmp", "nerv-"+runTag)
	remoteRunDir := filepath.Join("/tmp", "nerv-"+runTag)
	if err := os.MkdirAll(filepath.Join(localRunDir, "bin"), 0o700); err != nil {
		t.Fatalf("创建本机隔离目录失败: %v", err)
	}

	// 双机 T15 配置基线采集
	beforeLocal := snapshotLocalConfigs(t, "nerv-"+runTag)
	beforeRemote := snapshotRemoteConfigs(t, "nerv-"+runTag)

	// 无论成败，退出前彻底清理双机临时进程、目录，并校验双机 T15 SHA-256 零变动
	t.Cleanup(func() {
		// 通过远端 python3 按路径边界精确匹配 /proc/<pid>/cmdline 清理归属本次 remoteRunDir 的进程并删目录，杜绝前缀子串误杀与误杀自身 ssh shell
		cleanupPy := fmt.Sprintf(`import os, re, signal, shutil
target = %q.rstrip("/")
pat = re.compile(r"(?:^|[\x00\s=:\x27\x22\x60])" + re.escape(target) + r"(?=/|$|[\x00\s\x27\x22\x60:,;])")
skip = {os.getpid(), os.getppid()}
for p in os.listdir("/proc"):
    if p.isdigit() and int(p) not in skip:
        try:
            cmd = open(f"/proc/{p}/cmdline", "rb").read().decode("latin-1")
            if pat.search(cmd):
                os.kill(int(p), signal.SIGKILL)
        except Exception:
            pass
if os.path.exists(target):
    shutil.rmtree(target)
`, remoteRunDir)
		cleanupArgs := append(sshBaseArgs(), t14SSHHost, "python3 -c "+shellQuote(cleanupPy))
		if out, err := exec.Command("ssh", cleanupArgs...).CombinedOutput(); err != nil {
			t.Errorf("[Cleanup] 清理 %s (%s) 失败: %v\n%s", t14SSHHost, remoteRunDir, err, string(out))
		}
		if err := os.RemoveAll(localRunDir); err != nil {
			t.Errorf("[Cleanup] 清理本机目录 %s 失败: %v", localRunDir, err)
		}

		afterLocal := snapshotLocalConfigs(t, "nerv-"+runTag)
		assertSnapshotsUnchanged(t, "cs8000d", beforeLocal, afterLocal)
		afterRemote := snapshotRemoteConfigs(t, "nerv-"+runTag)
		assertSnapshotsUnchanged(t, "l20x-2", beforeRemote, afterRemote)
		t.Logf("[T15 双机零污染校验] cs8000d 与 l20x-2 全部全局 Harness 配置 SHA-256 100%% 一致！")
	})

	// 1. 编译真实二进制（nervd / nervhub / nervctl / t14.test）并跨机部署至 l20x-2
	root := repoRoot(t)
	binDir := filepath.Join(localRunDir, "bin")
	nervdLocal := filepath.Join(binDir, "nervd")
	nervhubLocal := filepath.Join(binDir, "nervhub")
	nervctlLocal := filepath.Join(binDir, "nervctl")
	t14TestLocal := filepath.Join(binDir, "t14.test")

	buildOne := func(outPath string, args ...string) {
		cmd := exec.Command("go", args...)
		cmd.Dir = root
		cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH=amd64")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("编译 %s 失败: %v\n%s", outPath, err, string(out))
		}
	}
	tStartBuild := time.Now()
	buildOne(nervdLocal, "build", "-ldflags=-s -w", "-o", nervdLocal, "./cmd/nervd")
	buildOne(nervhubLocal, "build", "-ldflags=-s -w", "-o", nervhubLocal, "./cmd/nervhub")
	buildOne(nervctlLocal, "build", "-ldflags=-s -w", "-o", nervctlLocal, "./cmd/nervctl")
	buildOne(t14TestLocal, "test", "-tags=multinode", "-ldflags=-s -w", "-c", "-o", t14TestLocal, "./testkit/chaos")
	t.Logf("[Step 1] Linux amd64 真实二进制编译完成 (耗时 %v)", time.Since(tStartBuild))

	runSSH(t, 25*time.Second, fmt.Sprintf("mkdir -p %s/bin", shellQuote(remoteRunDir)))
	runSCP(t, 240*time.Second, []string{nervdLocal, nervhubLocal, nervctlLocal, t14TestLocal}, remoteRunDir+"/bin")
	remoteNervd := remoteRunDir + "/bin/nervd"
	remoteNervctl := remoteRunDir + "/bin/nervctl"
	remoteT14Test := remoteRunDir + "/bin/t14.test"
	t.Logf("[Step 1] 已部署真实二进制至 %s:%s/bin/", t14SSHHost, remoteRunDir)

	// 2. 初始化独立设备 Ed25519 密钥并写入 Hub --enrolled-devices 列表
	devHome := filepath.Join(localRunDir, "dev-home")
	initOut := runLocalNervctl(t, nervctlLocal, "device", "init", "--home", devHome, "--device-id", "dev-cs8000d-admin", "--json")
	var devInit struct {
		DeviceID     string `json:"device_id"`
		PublicKeyHex string `json:"public_key_hex"`
	}
	if err := json.Unmarshal([]byte(initOut), &devInit); err != nil || devInit.PublicKeyHex == "" {
		t.Fatalf("解析 nervctl device init 输出失败: %v\n%s", err, initOut)
	}
	enrolledPath := filepath.Join(localRunDir, "enrolled-devices.json")
	enrolledBytes, _ := json.MarshalIndent([]map[string]any{{
		"device_id":      devInit.DeviceID,
		"owner_id":       t14OwnerID,
		"node_id":        "cs8000d-admin",
		"public_key_hex": devInit.PublicKeyHex,
	}}, "", "  ")
	if err := os.WriteFile(enrolledPath, enrolledBytes, 0o600); err != nil {
		t.Fatalf("写入 enrolled-devices.json 失败: %v", err)
	}

	// 3. 在 cs8000d Tailscale IP 启动真实 nervd hub 进程（非 loopback，非 LocalTrustOnly）
	tsIP := detectLocalTailscaleIPv4(t)
	gwPort := allocFreePortOn(t, tsIP)
	natsPort := allocFreePortOn(t, "127.0.0.1")
	leafPort := allocFreePortOn(t, tsIP)
	natsPass := "t14-seq-pass-" + runID
	hubHTTP := fmt.Sprintf("http://%s:%d", tsIP, gwPort)
	hubLeafURL := fmt.Sprintf("nats-leaf://nerv_seq:%s@%s:%d", natsPass, tsIP, leafPort)

	hubCtx, hubCancel := context.WithCancel(context.Background())
	t.Cleanup(hubCancel)
	hubLog, err := os.Create(filepath.Join(localRunDir, "hub.log"))
	if err != nil {
		t.Fatalf("创建 hub.log 失败: %v", err)
	}
	t.Cleanup(func() { _ = hubLog.Close() })

	hubCmd := exec.CommandContext(hubCtx, nervdLocal, "hub",
		"--data-dir", filepath.Join(localRunDir, "hub-data"),
		"--listen", fmt.Sprintf("%s:%d", tsIP, gwPort),
		"--nats-listen", fmt.Sprintf("127.0.0.1:%d", natsPort),
		"--leaf-listen", fmt.Sprintf("%s:%d", tsIP, leafPort),
		"--nats-user", "nerv_seq",
		"--nats-pass", natsPass,
		"--authority-id", t14AuthID,
		"--authority-name", "T14 Multinode Hub",
		"--node-id", t14HubNodeID,
		"--owner-id", t14OwnerID,
		"--enrolled-devices", enrolledPath,
		"--trust-identity-headers",
	)
	hubCmd.Env = cleanProxyEnv()
	hubCmd.Stdout = hubLog
	hubCmd.Stderr = hubLog
	if err := hubCmd.Start(); err != nil {
		t.Fatalf("启动 cs8000d nervd hub 失败: %v", err)
	}
	t.Cleanup(func() {
		_ = hubCmd.Process.Signal(syscall.SIGTERM)
		_ = hubCmd.Wait()
	})

	// 等待 cs8000d Hub /healthz 就绪
	hc := directHTTPClient(5 * time.Second)
	hubReady := false
	for dl := time.Now().Add(15 * time.Second); time.Now().Before(dl); {
		if resp, err := hc.Get(hubHTTP + "/healthz"); err == nil && resp.StatusCode == http.StatusOK {
			_ = resp.Body.Close()
			hubReady = true
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	if !hubReady {
		b, _ := os.ReadFile(filepath.Join(localRunDir, "hub.log"))
		t.Fatalf("cs8000d nervd hub 启动超时 (%s)\nhub.log:\n%s", hubHTTP, string(b))
	}
	t.Logf("[Step 2] cs8000d nervd hub 已就绪: http=%s leaf=%s:%d", hubHTTP, tsIP, leafPort)

	// 4. 在 l20x-2 启动真实 nervd node 进程（经 127.0.0.1:1055 SOCKS5 穿透连接 cs8000d Hub LeafNode）
	nodePortStr := strings.TrimSpace(runSSH(t, 20*time.Second, `python3 -c "import socket; s=socket.socket(); s.bind(('127.0.0.1',0)); print(s.getsockname()[1]); s.close()"`))
	nodePort, err := strconv.Atoi(nodePortStr)
	if err != nil {
		t.Fatalf("在 l20x-2 分配空闲端口失败: %q (%v)", nodePortStr, err)
	}
	startRemoteNodeCmd := fmt.Sprintf(
		"nohup %s node --data-dir %s/node-bin-data --listen 127.0.0.1:%d --nats-listen 127.0.0.1:0 --hub-nats %s --socks5 %s --authority-id %s --node-id l20x2-daemon --owner-id %s >%s/node-bin.log 2>&1 </dev/null & echo $!",
		shellQuote(remoteNervd), shellQuote(remoteRunDir), nodePort, shellQuote(hubLeafURL), shellQuote(t14Socks5), shellQuote(t14AuthID), shellQuote(t14OwnerID), shellQuote(remoteRunDir),
	)
	remoteNodePID := strings.TrimSpace(runSSH(t, 25*time.Second, startRemoteNodeCmd))
	t.Logf("[Step 2] 已在 l20x-2 启动真实 nervd node (pid=%s, socks5=%s -> %s:%d)", remoteNodePID, t14Socks5, tsIP, leafPort)

	// 轮询验证 l20x-2 nervd node /healthz 就绪（仅当 LeafNode 经 SOCKS5 建链成功后 node 才会开放 HTTP 监听！）
	waitNodeCmd := fmt.Sprintf(
		"for i in $(seq 1 40); do curl -sf http://127.0.0.1:%d/healthz && exit 0; sleep 0.3; done; cat %s/node-bin.log; exit 1",
		nodePort, shellQuote(remoteRunDir),
	)
	runSSH(t, 30*time.Second, waitNodeCmd)
	t.Logf("[Step 2] l20x-2 真实 nervd node 经 SOCKS5 127.0.0.1:1055 成功建链 cs8000d Hub LeafNode 并通过 /healthz！")

	// 5. Task 2a：双机 nervctl 全链路（Swarm + Post/Read/Tail EventRef 屏障 + free_floor + blind_round 盲交→揭晓→promote_to_forum）
	t.Run("2a_CrossMachine_Nervctl_Swarm_Tail_Rooms_Promote", func(t *testing.T) {
		// 5.1 从 cs8000d 创建 Swarm
		swOut := runLocalNervctl(t, nervctlLocal,
			"--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", t14OwnerID, "--owner", t14OwnerID, "--json",
			"swarm", "start", "--project", "t14", "--title", "T14 Multinode Swarm",
		)
		var swResp struct {
			Swarm struct {
				SwarmID    string `json:"swarm_id"`
				HomeStream struct {
					AuthorityID string `json:"authority_id"`
					ScopeID     string `json:"scope_id"`
					HomeEpoch   any    `json:"home_epoch"`
				} `json:"home_stream"`
			} `json:"swarm"`
		}
		if err := json.Unmarshal([]byte(swOut), &swResp); err != nil || swResp.Swarm.SwarmID == "" {
			t.Fatalf("解析 swarm start 输出失败: %v\n%s", err, swOut)
		}
		boardScope := fmt.Sprintf("board://%s/%s/1", t14AuthID, swResp.Swarm.HomeStream.ScopeID)
		if swResp.Swarm.HomeStream.ScopeID == "" {
			boardScope = fmt.Sprintf("board://%s/%s/1", t14AuthID, swResp.Swarm.SwarmID)
		}
		t.Logf("[2a] Swarm 已创建: id=%s scope=%s", swResp.Swarm.SwarmID, boardScope)

		// 5.2 两机分别发帖
		runLocalNervctl(t, nervctlLocal,
			"--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", "human:cs8000d", "--owner", t14OwnerID, "--json",
			"chat", boardScope, "post", "--body", "hello from cs8000d",
		)
		runRemoteNervctl(t, remoteNervctl,
			"--endpoint", hubHTTP, "--socks5", t14Socks5, "--issuer", t14AuthID, "--subject", "human:l20x2", "--owner", t14OwnerID, "--json",
			"chat", boardScope, "post", "--body", "hello from l20x-2 over socks5",
		)

		// 5.3 两机分别 Read 核验双消息
		readLocal := runLocalNervctl(t, nervctlLocal, "--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", t14OwnerID, "--owner", t14OwnerID, "--json", "chat", boardScope, "read")
		readRemote := runRemoteNervctl(t, remoteNervctl, "--endpoint", hubHTTP, "--socks5", t14Socks5, "--issuer", t14AuthID, "--subject", t14OwnerID, "--owner", t14OwnerID, "--json", "chat", boardScope, "read")
		for _, pair := range []struct{ host, out string }{{"cs8000d", readLocal}, {"l20x-2", readRemote}} {
			if !strings.Contains(pair.out, "hello from cs8000d") || !strings.Contains(pair.out, "hello from l20x-2 over socks5") {
				t.Fatalf("[2a] %s Read 未包含双机消息:\n%s", pair.host, pair.out)
			}
		}

		// 5.4 从 l20x-2 经 SOCKS5 启动 nervctl chat tail，接收初始 EventRef 屏障（InitialBarriers）及 cs8000d 实时发帖
		tailCtx, tailCancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer tailCancel()
		tailArgs := append(sshBaseArgs(), t14SSHHost,
			fmt.Sprintf("timeout 12 %s --endpoint %s --socks5 %s --issuer %s --subject %s --owner %s --json chat %s tail",
				shellQuote(remoteNervctl), shellQuote(hubHTTP), shellQuote(t14Socks5), shellQuote(t14AuthID), shellQuote(t14OwnerID), shellQuote(t14OwnerID), shellQuote(boardScope)),
		)
		tailSSH := exec.CommandContext(tailCtx, "ssh", tailArgs...)
		tailStdout, err := tailSSH.StdoutPipe()
		if err != nil {
			t.Fatalf("建立远端 tail stdout 失败: %v", err)
		}
		if err := tailSSH.Start(); err != nil {
			t.Fatalf("启动远端 nervctl chat tail 失败: %v", err)
		}
		tailLines := make(chan string, 32)
		go func() {
			sc := bufio.NewScanner(tailStdout)
			sc.Buffer(make([]byte, 64*1024), 1<<20)
			for sc.Scan() {
				tailLines <- sc.Text()
			}
			close(tailLines)
		}()

		var sawBarriers, sawLiveMsg bool
		postedLive := false
		for !sawBarriers || !sawLiveMsg {
			select {
			case <-tailCtx.Done():
				t.Fatalf("[2a] 等待 l20x-2 跨机 Tail 超时 (sawBarriers=%v sawLiveMsg=%v)", sawBarriers, sawLiveMsg)
			case line, ok := <-tailLines:
				if !ok {
					t.Fatalf("[2a] l20x-2 Tail 提前结束 (sawBarriers=%v sawLiveMsg=%v)", sawBarriers, sawLiveMsg)
				}
				if strings.Contains(line, "initialBarriers") || strings.Contains(line, "initial_barriers") {
					sawBarriers = true
					if !postedLive {
						postedLive = true
						runLocalNervctl(t, nervctlLocal,
							"--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", "human:cs8000d", "--owner", t14OwnerID, "--json",
							"chat", boardScope, "post", "--body", "live-tail-cross-machine-ping",
						)
					}
				}
				if strings.Contains(line, "live-tail-cross-machine-ping") {
					sawLiveMsg = true
				}
			}
		}
		tailCancel()
		_ = tailSSH.Wait()
		t.Logf("[2a] l20x-2 跨机 Tail 分作用域 EventRef 屏障 + 实时跨机帧验证 PASS！")

		// 5.5 Private Meeting Room: free_floor
		ffOut := runLocalNervctl(t, nervctlLocal,
			"--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", t14OwnerID, "--owner", t14OwnerID, "--json",
			"room", "start", "--room-id", "room-ff-"+runID, "--rhythm", "free_floor", "--project", "t14", "--invite", "voter-cs8000d,voter-l20x2", "--topic", "T14 Free Floor",
		)
		var ffRoom struct {
			RoomScopeRef string `json:"room_scope_ref"`
		}
		if err := json.Unmarshal([]byte(ffOut), &ffRoom); err != nil || ffRoom.RoomScopeRef == "" {
			t.Fatalf("解析 free_floor room start 输出失败: %v\n%s", err, ffOut)
		}
		runRemoteNervctl(t, remoteNervctl,
			"--endpoint", hubHTTP, "--socks5", t14Socks5, "--issuer", t14AuthID, "--subject", "voter-l20x2", "--owner", t14OwnerID, "--json",
			"chat", ffRoom.RoomScopeRef, "post", "--body", "free-floor-from-l20x2",
		)
		ffRead := runLocalNervctl(t, nervctlLocal,
			"--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", "voter-cs8000d", "--owner", t14OwnerID, "--json",
			"chat", ffRoom.RoomScopeRef, "read",
		)
		if !strings.Contains(ffRead, "free-floor-from-l20x2") {
			t.Fatalf("[2a] free_floor 跨机读取失败:\n%s", ffRead)
		}
		t.Logf("[2a] Private Meeting Room (free_floor) 跨机验证 PASS: %s", ffRoom.RoomScopeRef)

		// 5.6 Private Meeting Room: blind_round（双机盲交 -> 揭晓前托管不可见 -> 双交自动揭晓 -> promote_to_forum）
		brOut := runLocalNervctl(t, nervctlLocal,
			"--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", t14OwnerID, "--owner", t14OwnerID, "--json",
			"room", "start", "--room-id", "room-br-"+runID, "--rhythm", "blind_round", "--project", "t14", "--invite", "voter-cs8000d,voter-l20x2", "--topic", "T14 Blind Review",
		)
		var brRoom struct {
			RoomScopeRef string `json:"room_scope_ref"`
		}
		if err := json.Unmarshal([]byte(brOut), &brRoom); err != nil || brRoom.RoomScopeRef == "" {
			t.Fatalf("解析 blind_round room start 输出失败: %v\n%s", err, brOut)
		}

		// 盲交 #1（cs8000d）
		runLocalNervctl(t, nervctlLocal,
			"--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", "voter-cs8000d", "--owner", t14OwnerID, "--json",
			"chat", brRoom.RoomScopeRef, "post", "--intent", "round_entry", "--round", "1", "--body", "SECRET_VOTE_CS8000D_ALPHA",
		)
		// 揭晓前由 l20x-2 侧读取：绝对严禁看到 cs8000d 的盲交明文！
		preRevealRead := runRemoteNervctl(t, remoteNervctl,
			"--endpoint", hubHTTP, "--socks5", t14Socks5, "--issuer", t14AuthID, "--subject", "voter-l20x2", "--owner", t14OwnerID, "--json",
			"chat", brRoom.RoomScopeRef, "read",
		)
		if strings.Contains(preRevealRead, "SECRET_VOTE_CS8000D_ALPHA") {
			t.Fatalf("[2a] 盲评越权泄漏：揭晓前 l20x-2 竟读到了 cs8000d 的盲交正文:\n%s", preRevealRead)
		}

		// 盲交 #2（l20x-2 经 SOCKS5）-> 凑齐法定人数自动揭晓！
		runRemoteNervctl(t, remoteNervctl,
			"--endpoint", hubHTTP, "--socks5", t14Socks5, "--issuer", t14AuthID, "--subject", "voter-l20x2", "--owner", t14OwnerID, "--json",
			"chat", brRoom.RoomScopeRef, "post", "--intent", "round_entry", "--round", "1", "--body", "SECRET_VOTE_L20X2_BETA",
		)
		postRevealRead := runLocalNervctl(t, nervctlLocal,
			"--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", "voter-cs8000d", "--owner", t14OwnerID, "--json",
			"chat", brRoom.RoomScopeRef, "read",
		)
		if !strings.Contains(postRevealRead, "SECRET_VOTE_CS8000D_ALPHA") || !strings.Contains(postRevealRead, "SECRET_VOTE_L20X2_BETA") {
			t.Fatalf("[2a] 盲评揭晓后未能看到双方全部投票内容:\n%s", postRevealRead)
		}

		// promote_to_forum 毕业沉淀至 Project Forum + 校验 BrowseForum & SearchForum（中英混合）
		collabCli := nervv1connect.NewCollabServiceClient(hc, hubHTTP)
		forumScope := fmt.Sprintf("forum://%s/project.t14/1", t14AuthID)
		stableRoomScope, _ := spi.StableScopeFromURI(brRoom.RoomScopeRef)
		ctrlReq := connect.NewRequest(&nervv1.ControlRoomRequest{
			OpKey:          &nervv1.OpKey{Issuer: t14AuthID, SubjectId: t14OwnerID, TargetScope: stableRoomScope, OpId: "op-promote-forum-" + runID},
			RoomScopeRef:   brRoom.RoomScopeRef,
			Action:         nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_FORUM,
			TargetScopeRef: forumScope,
			SummaryTitle:   "T14 跨机盲评决议",
			SummaryBody:    "cs8000d 与 l20x-2 达成跨机共识：SOCKS5 LeafNode 与双签闭环全通",
		})
		ctrlReq.Header().Set("X-Nerv-Issuer", t14AuthID)
		ctrlReq.Header().Set("X-Nerv-Subject", t14OwnerID)
		ctrlReq.Header().Set("X-Nerv-Owner", t14OwnerID)
		ctrlResp, err := collabCli.ControlRoom(context.Background(), ctrlReq)
		if err != nil || ctrlResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("[2a] promote_to_forum 失败: resp=%+v err=%v", ctrlResp, err)
		}

		browseReq := connect.NewRequest(&nervv1.BrowseForumRequest{ScopeRef: forumScope, Limit: 10})
		browseReq.Header().Set("X-Nerv-Issuer", t14AuthID)
		browseReq.Header().Set("X-Nerv-Subject", t14OwnerID)
		browseReq.Header().Set("X-Nerv-Owner", t14OwnerID)
		browseResp, err := collabCli.BrowseForum(context.Background(), browseReq)
		if err != nil || len(browseResp.Msg.GetPosts()) == 0 || !strings.Contains(browseResp.Msg.GetPosts()[0].GetBody(), "SOCKS5 LeafNode") {
			t.Fatalf("[2a] BrowseForum 未读到毕业帖: resp=%+v err=%v", browseResp, err)
		}
		t.Logf("[2a] Private Meeting Room (blind_round 盲交->揭晓->promote_to_forum) 全链路 PASS！")
	})

	// 6. Task 2b + 2c + 2d：跨机权限审批（DEVICE_BOUND Ed25519）+ 跨机 Emergency STOP 重启零复活 + 双机 Detached Holder 保活
	t.Run("2bcd_CrossMachine_Approval_EmergencyStop_HolderKeepalive", func(t *testing.T) {
		// 先在 cs8000d 验证本机独立 OS nerv-holder 重启保活（Task 2d 本机侧）
		verifyDetachedHolderKeepalive(t, "cs8000d", nervdLocal, localRunDir)

		permReqID := "t14-cross-perm-" + runID
		wfCtx, wfCancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer wfCancel()

		remoteCmd := fmt.Sprintf(
			"NERV_T14_RUN_ON_REMOTE=1 NERV_T14_HUB_LEAF_URL=%s NERV_T14_SOCKS5=%s NERV_T14_RUN_DIR=%s NERV_T14_NERVD_BIN=%s NERV_T14_PERM_REQ_ID=%s %s -test.v -test.run '^TestT14RemoteNodeWorkflow$'",
			shellQuote(hubLeafURL), shellQuote(t14Socks5), shellQuote(remoteRunDir), shellQuote(remoteNervd), shellQuote(permReqID), shellQuote(remoteT14Test),
		)
		wfArgs := append(sshBaseArgs(), t14SSHHost, remoteCmd)
		wfCmd := exec.CommandContext(wfCtx, "ssh", wfArgs...)
		wfOutPipe, err := wfCmd.StdoutPipe()
		if err != nil {
			t.Fatalf("建立远端工作流 stdout 失败: %v", err)
		}
		var wfStderr bytes.Buffer
		wfCmd.Stderr = &wfStderr
		if err := wfCmd.Start(); err != nil {
			t.Fatalf("启动 l20x-2 远端工作流失败: %v", err)
		}

		markerCh := make(chan string, 64)
		var fullRemoteLog bytes.Buffer
		go func() {
			sc := bufio.NewScanner(wfOutPipe)
			sc.Buffer(make([]byte, 64*1024), 1<<20)
			for sc.Scan() {
				line := sc.Text()
				fullRemoteLog.WriteString(line + "\n")
				if strings.HasPrefix(line, "T14_MARKER:") {
					markerCh <- line
				}
			}
			close(markerCh)
		}()

		waitMarker := func(wantPrefix string, timeout time.Duration) string {
			timer := time.NewTimer(timeout)
			defer timer.Stop()
			for {
				select {
				case <-timer.C:
					t.Fatalf("等待 l20x-2 标记 %s 超时\nremote stdout:\n%s\nremote stderr:\n%s", wantPrefix, fullRemoteLog.String(), wfStderr.String())
				case m, ok := <-markerCh:
					if !ok {
						t.Fatalf("l20x-2 远端工作流在输出 %s 前结束\nremote stdout:\n%s\nremote stderr:\n%s", wantPrefix, fullRemoteLog.String(), wfStderr.String())
					}
					if strings.HasPrefix(m, wantPrefix) {
						return m
					}
				}
			}
		}

		// 等待 l20x-2 触发真实权限卡
		waitMarker("T14_MARKER:PERM_TRIGGERED:", 45*time.Second)

		// 在 cs8000d Hub 经 nervctl inbox list 查找来自 l20x-2 的待批卡片
		var cardID, lastInboxOut string
		for dl := time.Now().Add(25 * time.Second); time.Now().Before(dl); {
			out := runLocalNervctl(t, nervctlLocal, "--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", t14OwnerID, "--owner", t14OwnerID, "--json", "inbox", "list")
			lastInboxOut = out
			var listResp struct {
				Items []struct {
					Card struct {
						CardID     string `json:"card_id"`
						RequestKey struct {
							NativeRequestID string `json:"native_request_id"`
							NodeID          string `json:"node_id"`
						} `json:"request_key"`
					} `json:"card"`
				} `json:"items"`
			}
			if json.Unmarshal([]byte(out), &listResp) == nil {
				for _, it := range listResp.Items {
					if it.Card.RequestKey.NativeRequestID == permReqID {
						cardID = it.Card.CardID
						break
					}
				}
			}
			if cardID != "" {
				break
			}
			time.Sleep(250 * time.Millisecond)
		}
		if cardID == "" {
			t.Fatalf("[2b] cs8000d Hub 未在 25s 内收到 l20x-2 上报的 card.open (reqID=%s)\nlastInbox=%s\nremoteLog=%s\nremoteErr=%s",
				permReqID, lastInboxOut, fullRemoteLog.String(), wfStderr.String())
		}
		t.Logf("[2b] cs8000d Hub 已收到 l20x-2 跨机 card.open: card_id=%s", cardID)

		// 在 cs8000d 上使用独立设备 Ed25519 密钥（DEVICE_BOUND）执行真实 nervctl device sign！
		signOut := runLocalNervctl(t, nervctlLocal,
			"--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", t14OwnerID, "--owner", t14OwnerID, "--json",
			"device", "sign", "--home", devHome, cardID, "--option", "allow_once",
		)
		if !strings.Contains(signOut, "PRESENCE_TIER_DEVICE_BOUND") || !strings.Contains(signOut, "CARD_STATE_DECIDED") {
			t.Fatalf("[2b] nervctl device sign 响应异常:\n%s", signOut)
		}
		t.Logf("[2b] cs8000d 已通过 Ed25519 DEVICE_BOUND 签署卡片 %s，等待 l20x-2 执行并回传 card.result...", cardID)

		// 等待 l20x-2 执行完成并检查 cs8000d Hub 终态晋升为 CARD_STATE_APPLIED
		waitMarker("T14_MARKER:PERM_APPLIED:", 45*time.Second)

		applied := false
		for dl := time.Now().Add(15 * time.Second); time.Now().Before(dl); {
			showOut := runLocalNervctl(t, nervctlLocal, "--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", t14OwnerID, "--owner", t14OwnerID, "--json", "inbox", "show", cardID)
			if strings.Contains(showOut, "CARD_STATE_APPLIED") {
				applied = true
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
		if !applied {
			showOut := runLocalNervctl(t, nervctlLocal, "--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", t14OwnerID, "--owner", t14OwnerID, "--json", "inbox", "show", cardID)
			t.Fatalf("[2b] cs8000d Hub 卡片未晋升为 CARD_STATE_APPLIED:\n%s", showOut)
		}
		t.Logf("[2b] 真实跨机权限审批全闭环 PASS（l20x-2 card.open -> cs8000d DEVICE_BOUND Ed25519 sign -> l20x-2 ForwardPermissionReply -> cs8000d CARD_STATE_APPLIED）！")

		// Task 2c：等待 l20x-2 就绪后，从 cs8000d Hub 发起全局 Emergency STOP
		waitMarker("T14_MARKER:READY_FOR_STOP", 20*time.Second)
		stopOut := runLocalNervctl(t, nervctlLocal,
			"--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", t14OwnerID, "--owner", t14OwnerID, "--json",
			"stop", "--swarm", "sw-t14", "--reason", "t14-global-emergency-stop",
		)
		t.Logf("[2c] cs8000d Hub 已发布全局 Emergency STOP: %s", strings.TrimSpace(stopOut))

		// 等待 l20x-2 收到 STOP、推进 stop_epoch、重启 Node 并验证零复活
		stopMarker := waitMarker("T14_MARKER:STOP_RESTART_ZERO_RESURRECTION_OK", 60*time.Second)
		if err := wfCmd.Wait(); err != nil {
			t.Fatalf("[2bcd] l20x-2 远端工作流退出失败: %v\nstdout:\n%s\nstderr:\n%s", err, fullRemoteLog.String(), wfStderr.String())
		}
		t.Logf("[2c+2d] l20x-2 远端跨机 Emergency STOP + 重启零复活 + Detached Holder 保活全部 PASS (%s)！", stopMarker)
	})

	// 7. Task 3：真实异构活 Harness 双机实战（cs8000d 4 家 + l20x-2 3 家）
	t.Run("3_RealHarnesses_cs8000d", func(t *testing.T) {
		t.Setenv("NERV_T14_NERVD_BIN", nervdLocal)
		TestT14RealHarnessesLocal(t)
	})

	t.Run("3_RealHarnesses_l20x2", func(t *testing.T) {
		remoteHarnessCmd := fmt.Sprintf(
			"NERV_T14_RUN_ON_REMOTE=1 NERV_T14_RUN_DIR=%s NERV_T14_NERVD_BIN=%s %s -test.v -test.run '^TestT14RealHarnessesRemoteHost$'",
			shellQuote(remoteRunDir), shellQuote(remoteNervd), shellQuote(remoteT14Test),
		)
		out := runSSH(t, 6*time.Minute, remoteHarnessCmd)
		t.Logf("[l20x-2 真实异构 Harness 输出]\n%s", out)
	})
}

// macOSLaunchdProbeInfo 保存 macOS launchctl kickstart -k 保活实测的脱敏现场事实。
type macOSLaunchdProbeInfo struct {
	DaemonPIDBefore int    `json:"daemon_pid_before"`
	NegCtrlPID      int    `json:"neg_ctrl_pid"`
	HolderPID       int    `json:"holder_pid"`
	ChildPID        int    `json:"child_pid"`
	UDSPath         string `json:"uds_path"`
	UnitName        string `json:"unit_name"`
	UsedLaunchd     bool   `json:"used_launchd"`
	ControlRev      uint64 `json:"control_rev_before"`
	ConnEpoch       uint64 `json:"conn_epoch_before"`
	SetsidOK        bool   `json:"setsid_ok"`
	StdioRedirected bool   `json:"stdio_redirected"`
	SigpipeIgnored  bool   `json:"sigpipe_ignored"`
	SighupIgnored   bool   `json:"sighup_ignored"`
	DomainEscaped   bool   `json:"domain_escaped"`
}

// TestT14MacOSLaunchdProbeDaemonHelper 仅由 macOS 临时 LaunchAgent (dev.nerv.probe.daemon) 拉起：
// 首次启动拉起对照组非逃逸子进程 + 真实独立 nervd holder（经 launchctl bootstrap 逃逸），保持 UDS 活跃连接等待被 kickstart -k 击杀；
// 重启后记录新 daemon PID 并等待 bootout。
func TestT14MacOSLaunchdProbeDaemonHelper(t *testing.T) {
	if os.Getenv("NERV_T14_RUN_ON_REMOTE") != "1" || os.Getenv("NERV_T14_LAUNCHD_DIR") == "" {
		t.Skip("仅由 macOS launchd 临时探针服务拉起")
	}
	probeDir := os.Getenv("NERV_T14_LAUNCHD_DIR")
	nervdPath := os.Getenv("NERV_T14_NERVD_BIN")
	infoPath := filepath.Join(probeDir, "holder-info.json")

	// 第二次启动（kickstart -k 之后）：落盘新 daemon PID 并阻塞等待 bootout
	if _, err := os.Stat(infoPath); err == nil {
		tmp := filepath.Join(probeDir, "daemon-after.pid.tmp")
		_ = os.WriteFile(tmp, []byte(strconv.Itoa(os.Getpid())), 0o600)
		_ = os.Rename(tmp, filepath.Join(probeDir, "daemon-after.pid"))
		time.Sleep(60 * time.Second)
		return
	}

	// 首次启动：先拉起同进程组未逃逸对照组子进程（预期被 launchctl kickstart -k 杀死）
	negCmd := exec.Command("/bin/sleep", "300")
	if err := negCmd.Start(); err != nil {
		t.Fatalf("启动对照组子进程失败: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	instID := fmt.Sprintf("mac-kickstart-%d", time.Now().UnixNano()%100000)
	launchRes, err := holder.LaunchDetachedHolder(ctx, holder.LaunchOptions{
		HolderBinary: nervdPath,
		StateDir:     filepath.Join(probeDir, "holder-state"),
		Spec: &holderv1.HolderSpawnSpec{
			InstanceId:          instID,
			RunEpoch:            1,
			ConnEpoch:           1,
			FramingMode:         holderv1.FramingMode_FRAMING_MODE_NDJSON,
			RingCapacityBytes:   1 << 20,
			StderrCapacityBytes: 256 << 10,
			MaxFrameBytes:       shared.DefaultMaxFrameBytes,
			OrphanGracePolicy:   holderv1.OrphanGracePolicy_ORPHAN_GRACE_POLICY_KEEP,
			Command:             "/bin/sh",
			Args:                []string{"-c", "while true; do echo '{\"tick\":1}'; sleep 0.3; done"},
			WorkDir:             probeDir,
		},
		ReadyTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("LaunchDetachedHolder 失败: %v", err)
	}

	// 附着并故意保持控制连接打开，同步验证 kickstart -k 断管下的 SIGPIPE 免疫能力
	cli1, att1, err := holder.DialAndAttach(ctx, launchRes.UDSPath, &holderv1.AttachRequest{
		InstanceId:         instID,
		ExpectedControlRev: 0,
		LastEventOffset:    0,
		CallerId:           "launchd-probe-before-kickstart",
	})
	if err != nil {
		t.Fatalf("Attach 失败: %v", err)
	}
	defer cli1.Close()

	sc := att1.GetSelfCheck()
	info := macOSLaunchdProbeInfo{
		DaemonPIDBefore: os.Getpid(),
		NegCtrlPID:      negCmd.Process.Pid,
		HolderPID:       int(sc.GetHolderPid()),
		ChildPID:        int(sc.GetChildPid()),
		UDSPath:         launchRes.UDSPath,
		UnitName:        launchRes.UnitName,
		UsedLaunchd:     launchRes.UsedLaunchd,
		ControlRev:      att1.GetGrantedControlRev(),
		ConnEpoch:       att1.GetConnEpoch(),
		SetsidOK:        sc.GetSetsidOk(),
		StdioRedirected: sc.GetStdioRedirected(),
		SigpipeIgnored:  sc.GetSigpipeIgnored(),
		SighupIgnored:   sc.GetSighupIgnored(),
		DomainEscaped:   sc.GetCgroupEscaped(),
	}
	raw, _ := json.Marshal(info)
	tmp := infoPath + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		t.Fatalf("写入 holder-info.json 失败: %v", err)
	}
	if err := os.Rename(tmp, infoPath); err != nil {
		t.Fatalf("重命名 holder-info.json 失败: %v", err)
	}

	// 保持存活等待 launchctl kickstart -k 击杀重启
	time.Sleep(60 * time.Second)
}

// sanitizeLaunchdLabelSeg 将 RUN_TAG 规范化为合法的 macOS launchd Label 后缀段。
func sanitizeLaunchdLabelSeg(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' {
			b.WriteByte(c)
		} else {
			b.WriteByte('-')
		}
	}
	return b.String()
}

// isLaunchctlServiceNotFound 严格判断 launchctl 返回是否为“服务不存在”：
// 必须同时满足退出码为 3 或 113 且输出明确包含 "Could not find service" 或 "No such process"（S2-P1-13）。
func isLaunchctlServiceNotFound(rc int, msg string) bool {
	if rc != 3 && rc != 113 {
		return false
	}
	return strings.Contains(msg, "Could not find service") || strings.Contains(msg, "No such process")
}

// bootoutLaunchdAllowNotFound 执行 launchctl bootout 并严格校验错误：
// 仅当 bootout 返回 0，或 bootout 与 launchctl print 均以退出码 3/113 且明确报告
// "Could not find service"/"No such process" 时返回 nil；任何真实卸载/查询失败一律显式报错（S2-P1-13）。
func bootoutLaunchdAllowNotFound(target string) error {
	out, err := exec.Command("/bin/launchctl", "bootout", target).CombinedOutput()
	if err == nil {
		return nil
	}
	msg := strings.TrimSpace(string(out))
	rc := -1
	if ee, ok := err.(*exec.ExitError); ok {
		rc = ee.ExitCode()
	}
	if !isLaunchctlServiceNotFound(rc, msg) {
		return fmt.Errorf("launchctl bootout %s 失败 (rc=%d): %v (%s)", target, rc, err, msg)
	}
	pOut, pErr := exec.Command("/bin/launchctl", "print", target).CombinedOutput()
	if pErr == nil {
		return fmt.Errorf("launchctl bootout %s 返回不存在 (rc=%d, %s)，但 launchctl print 仍存在", target, rc, msg)
	}
	pMsg := strings.TrimSpace(string(pOut))
	pRC := -1
	if ee, ok := pErr.(*exec.ExitError); ok {
		pRC = ee.ExitCode()
	}
	if !isLaunchctlServiceNotFound(pRC, pMsg) {
		return fmt.Errorf("launchctl print %s 校验失败 (rc=%d): %v (%s)", target, pRC, pErr, pMsg)
	}
	return nil
}

// TestT14MacOSLaunchctlKickstartKeepalive 在 macOS 真机上使用真实 launchctl bootstrap + kickstart -k
// 验证真实 nervd holder 逃逸保活（对照组子进程被击杀，独立 holder 与受管子进程 PID 100% 不变且重附着 rev 递增）。
func TestT14MacOSLaunchctlKickstartKeepalive(t *testing.T) {
	if os.Getenv("NERV_T14_RUN_ON_REMOTE") != "1" {
		t.Skip("仅在目标 macOS 远端主机（NERV_T14_RUN_ON_REMOTE=1）下运行")
	}
	runDir := os.Getenv("NERV_T14_RUN_DIR")
	nervdPath := os.Getenv("NERV_T14_NERVD_BIN")
	if runDir == "" || nervdPath == "" {
		t.Fatalf("缺少必要环境变量: runDir=%q nervd=%q", runDir, nervdPath)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("定位当前测试二进制失败: %v", err)
	}

	runTag := envOr("NERV_T14_RUN_TAG", fmt.Sprintf("run-%d", time.Now().UTC().UnixNano()))
	domain := fmt.Sprintf("gui/%d", os.Getuid())
	label := "dev.nerv.probe.daemon." + sanitizeLaunchdLabelSeg(runTag)
	target := domain + "/" + label
	probeDir := filepath.Join(runDir, "launchctl-kickstart")
	if err := os.MkdirAll(probeDir, 0o700); err != nil {
		t.Fatalf("创建探针目录失败: %v", err)
	}
	plistPath := filepath.Join(probeDir, label+".plist")

	// 预先卸载同标签残留并严格校验错误（仅允许“服务不存在”）；兜底清理同样严格校验 bootout 与 plist 删除
	if err := bootoutLaunchdAllowNotFound(target); err != nil {
		t.Fatalf("预清理 %s 失败: %v", target, err)
	}
	t.Cleanup(func() {
		if err := bootoutLaunchdAllowNotFound(target); err != nil {
			t.Errorf("兜底清理 launchctl bootout %s 失败: %v", target, err)
		}
		if err := os.Remove(plistPath); err != nil && !os.IsNotExist(err) {
			t.Errorf("兜底清理删除临时 plist(%s) 失败: %v", plistPath, err)
		}
	})

	plist := fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>%s</string>
  <key>ProgramArguments</key>
  <array>
    <string>%s</string>
    <string>-test.v</string>
    <string>-test.run</string>
    <string>^TestT14MacOSLaunchdProbeDaemonHelper$</string>
  </array>
  <key>EnvironmentVariables</key>
  <dict>
    <key>NERV_T14_RUN_ON_REMOTE</key><string>1</string>
    <key>NERV_T14_LAUNCHD_DIR</key><string>%s</string>
    <key>NERV_T14_NERVD_BIN</key><string>%s</string>
    <key>PATH</key><string>/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/sbin:/usr/sbin</string>
  </dict>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>AbandonProcessGroup</key><false/>
  <key>StandardOutPath</key><string>%s/probe-daemon.log</string>
  <key>StandardErrorPath</key><string>%s/probe-daemon.log</string>
</dict>
</plist>
`, label, exe, probeDir, nervdPath, probeDir, probeDir)

	if err := os.WriteFile(plistPath, []byte(plist), 0o600); err != nil {
		t.Fatalf("写入临时 LaunchAgent plist 失败: %v", err)
	}
	if out, err := exec.Command("/bin/launchctl", "bootstrap", domain, plistPath).CombinedOutput(); err != nil {
		t.Fatalf("launchctl bootstrap %s 失败: %v\n%s", target, err, string(out))
	}

	// 等待首次启动产出 holder-info.json
	infoPath := filepath.Join(probeDir, "holder-info.json")
	var info macOSLaunchdProbeInfo
	dl := time.Now().Add(20 * time.Second)
	for time.Now().Before(dl) {
		if raw, err := os.ReadFile(infoPath); err == nil {
			if json.Unmarshal(raw, &info) == nil && info.HolderPID > 0 {
				break
			}
		}
		time.Sleep(150 * time.Millisecond)
	}
	if info.HolderPID <= 0 || info.ChildPID <= 0 {
		logBytes, _ := os.ReadFile(filepath.Join(probeDir, "probe-daemon.log"))
		t.Fatalf("等待 dev.nerv.probe.daemon 拉起独立 nervd holder 超时\nprobe-daemon.log:\n%s", string(logBytes))
	}
	if !info.UsedLaunchd {
		t.Fatalf("macOS gui/%d 域下 holder 未经 launchd 瞬态服务逃逸: %+v", os.Getuid(), info)
	}
	t.Logf("[tr-mac] kickstart 前现场: daemon_pid=%d neg_ctrl_pid=%d holder_pid=%d child_pid=%d unit=%s rev=%d epoch=%d",
		info.DaemonPIDBefore, info.NegCtrlPID, info.HolderPID, info.ChildPID, info.UnitName, info.ControlRev, info.ConnEpoch)

	// 执行真实 launchctl kickstart -k 强制击杀并重启父 daemon 服务！
	if out, err := exec.Command("/bin/launchctl", "kickstart", "-k", target).CombinedOutput(); err != nil {
		t.Fatalf("launchctl kickstart -k %s 失败: %v\n%s", target, err, string(out))
	}

	// 等待重启后的新 daemon PID 落盘
	var daemonPIDAfter int
	afterPath := filepath.Join(probeDir, "daemon-after.pid")
	dl2 := time.Now().Add(15 * time.Second)
	for time.Now().Before(dl2) {
		if raw, err := os.ReadFile(afterPath); err == nil {
			if pid, pErr := strconv.Atoi(strings.TrimSpace(string(raw))); pErr == nil && pid > 0 {
				daemonPIDAfter = pid
				break
			}
		}
		time.Sleep(150 * time.Millisecond)
	}
	if daemonPIDAfter <= 0 || daemonPIDAfter == info.DaemonPIDBefore {
		t.Fatalf("launchctl kickstart -k 未完成父 daemon 重启: before=%d after=%d", info.DaemonPIDBefore, daemonPIDAfter)
	}
	time.Sleep(500 * time.Millisecond)

	// 验证对照组非逃逸子进程已被 launchd 击杀（未击杀必须直接判 FAIL，绝不仅记警告）
	negAliveAfter := syscall.Kill(info.NegCtrlPID, 0) == nil
	if negAliveAfter {
		_ = syscall.Kill(info.NegCtrlPID, syscall.SIGKILL)
		t.Fatalf("[tr-mac] 负对照校验失败：非逃逸对照组子进程 %d 在 launchctl kickstart -k 后仍存活（已补杀）", info.NegCtrlPID)
	}

	// 验证逃逸的独立 nervd holder 与受管子进程 PID 100% 存活不变
	if err := syscall.Kill(info.HolderPID, 0); err != nil {
		t.Fatalf("kickstart -k 后独立 holder_pid=%d 意外死亡: %v", info.HolderPID, err)
	}
	if err := syscall.Kill(info.ChildPID, 0); err != nil {
		t.Fatalf("kickstart -k 后受管 child_pid=%d 意外死亡: %v", info.ChildPID, err)
	}

	// 重附着 UDS 核验 PID 不变、control_rev 严格递增、conn_epoch 不变
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cli2, att2, err := holder.DialAndAttach(ctx, info.UDSPath, &holderv1.AttachRequest{
		ExpectedControlRev: info.ControlRev,
		LastEventOffset:    0,
		CallerId:           "launchd-probe-after-kickstart",
	})
	if err != nil {
		t.Fatalf("kickstart -k 后重附着 UDS(%s) 失败: %v", info.UDSPath, err)
	}
	sc2 := att2.GetSelfCheck()
	if int(sc2.GetHolderPid()) != info.HolderPID || int(sc2.GetChildPid()) != info.ChildPID {
		t.Fatalf("kickstart -k 前后 PID 漂移: before=(%d,%d) after=(%d,%d)", info.HolderPID, info.ChildPID, sc2.GetHolderPid(), sc2.GetChildPid())
	}
	if att2.GetGrantedControlRev() <= info.ControlRev {
		t.Fatalf("重附着 control_rev 未递增: %d -> %d", info.ControlRev, att2.GetGrantedControlRev())
	}
	if att2.GetConnEpoch() != info.ConnEpoch {
		t.Fatalf("重附着 conn_epoch 漂移: %d -> %d", info.ConnEpoch, att2.GetConnEpoch())
	}

	// SIGKILL 清零受管子进程并等待独立 holder 自动退出与自卸载瞬态 launchd 服务
	sigResp, err := cli2.SignalProcessGroup(ctx, holderv1.SignalKind_SIGNAL_KIND_SIGKILL, 3000)
	if err != nil || !sigResp.GetAllExited() || len(sigResp.GetRemainingChildPids()) != 0 {
		t.Fatalf("清零受管子进程树失败: resp=%+v err=%v", sigResp, err)
	}
	_ = cli2.Close()

	exitDL := time.Now().Add(8 * time.Second)
	for time.Now().Before(exitDL) {
		if syscall.Kill(info.HolderPID, 0) != nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if syscall.Kill(info.HolderPID, 0) == nil {
		t.Fatalf("受管子进程清零后 holder_pid=%d 未自动退出", info.HolderPID)
	}

	if syscall.Kill(info.ChildPID, 0) == nil {
		t.Fatalf("SIGKILL 清零后受管 child_pid=%d 仍存活", info.ChildPID)
	}

	// 卸载临时父探针服务并删除 plist，严格校验每一步命令返回码与 0 残留
	if bootOut, bootErr := exec.Command("/bin/launchctl", "bootout", target).CombinedOutput(); bootErr != nil {
		t.Fatalf("launchctl bootout %s 失败: %v\n%s", target, bootErr, string(bootOut))
	}
	if rmErr := os.Remove(plistPath); rmErr != nil && !os.IsNotExist(rmErr) {
		t.Fatalf("删除临时 LaunchAgent plist(%s) 失败: %v", plistPath, rmErr)
	}
	time.Sleep(300 * time.Millisecond)
	listOut, listErr := exec.Command("/bin/launchctl", "list").CombinedOutput()
	if listErr != nil {
		t.Fatalf("清理后执行 launchctl list 失败: %v\n%s", listErr, string(listOut))
	}
	holderLabel := strings.TrimPrefix(info.UnitName, domain+"/")
	residualJobs := 0
	for _, ln := range strings.Split(string(listOut), "\n") {
		if strings.Contains(ln, label) || (holderLabel != "" && strings.Contains(ln, holderLabel)) {
			residualJobs++
		}
	}
	if residualJobs != 0 {
		t.Fatalf("清理后 launchctl list 仍存在 %d 个本次测试残留作业 (probe=%s holder=%s)", residualJobs, label, holderLabel)
	}

	report := map[string]any{
		"service_manager":        fmt.Sprintf("launchd (%s)", domain),
		"unit_name":              target,
		"action":                 fmt.Sprintf("launchctl kickstart -k %s", target),
		"daemon_pid_before":      info.DaemonPIDBefore,
		"daemon_pid_after":       daemonPIDAfter,
		"neg_ctrl_pid":           info.NegCtrlPID,
		"neg_ctrl_alive_after":   negAliveAfter,
		"holder_unit":            info.UnitName,
		"holder_pid":             info.HolderPID,
		"child_pid":              info.ChildPID,
		"control_rev_before":     info.ControlRev,
		"control_rev_after":      att2.GetGrantedControlRev(),
		"conn_epoch_before":      info.ConnEpoch,
		"conn_epoch_after":       att2.GetConnEpoch(),
		"setsid_ok":              info.SetsidOK,
		"stdio_redirected":       info.StdioRedirected,
		"sigpipe_ignored":        info.SigpipeIgnored,
		"sighup_ignored":         info.SighupIgnored,
		"domain_escaped":         info.DomainEscaped,
		"residual_launchd_jobs":  residualJobs,
		"residual_holder_alive":  syscall.Kill(info.HolderPID, 0) == nil,
		"residual_child_alive":   syscall.Kill(info.ChildPID, 0) == nil,
		"verdict":                "PASS",
	}
	reportJSON, _ := json.Marshal(report)
	fmt.Printf("T14_LAUNCHCTL_REPORT_JSON:%s\n", string(reportJSON))
	t.Logf("[tr-mac] 真实 launchctl kickstart -k 保活与零残留验证 PASS！")
}

// TestT14RealHarnessesMacOS 供交叉编译的 darwin/arm64 t14.test 在 tr-mac 上实机驱动已登录的真 Harness（codex / claude）
// 经真实 internal/drivers/* + macOS launchd 独立 nervd holder + 静态 MCP 完成受管回合，同时记录 agy 探针实况并校验 T15 零污染。
func TestT14RealHarnessesMacOS(t *testing.T) {
	if os.Getenv("NERV_T14_RUN_ON_REMOTE") != "1" {
		t.Skip("仅在目标 macOS 远端主机（NERV_T14_RUN_ON_REMOTE=1）下运行")
	}
	runDir := os.Getenv("NERV_T14_RUN_DIR")
	nervdPath := os.Getenv("NERV_T14_NERVD_BIN")
	if runDir == "" || nervdPath == "" {
		t.Fatalf("缺少环境变量: runDir=%q nervd=%q", runDir, nervdPath)
	}
	runBase := filepath.Base(runDir)
	before := snapshotLocalConfigs(t, runBase)
	t.Cleanup(func() {
		after := snapshotLocalConfigs(t, runBase)
		assertSnapshotsUnchanged(t, "tr-mac", before, after)
	})

	harnessRoot := filepath.Join(runDir, "mac-harnesses")
	if err := os.MkdirAll(harnessRoot, 0o700); err != nil {
		t.Fatalf("创建 macOS Harness 目录失败: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	node, err := app.StartStandalone(ctx, app.CommonFlags{
		DataDir:        filepath.Join(harnessRoot, "standalone"),
		ListenAddr:     "127.0.0.1:0",
		MCPListenAddr:  "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		AuthorityID:    t14AuthID,
		NodeID:         t14MacNodeID,
		OwnerID:        t14OwnerID,
		LocalTrustOnly: true,
	}, nil)
	if err != nil {
		t.Fatalf("tr-mac 启动本地 Standalone MCP 失败: %v", err)
	}
	t.Cleanup(func() { _ = node.Close(context.Background()) })

	mcpURL := node.MCPURL + "/mcp/v1/worker"
	t.Logf("tr-mac 真实静态 MCP Worker 端点: %s (holder_bin=%s)", mcpURL, nervdPath)

	cases := []struct {
		name    string
		bin     string
		timeout time.Duration
		makeDrv func(stateDir string) spi.HarnessDriver
	}{
		{
			name:    "codex",
			bin:     "codex",
			timeout: 120 * time.Second,
			makeDrv: func(stateDir string) spi.HarnessDriver {
				return codex.New(codex.WithStateRootDir(stateDir), codex.WithOwnerNode(t14OwnerID, t14MacNodeID), codex.WithHolderBinary(nervdPath))
			},
		},
		{
			name:    "claude",
			bin:     "claude",
			timeout: 120 * time.Second,
			makeDrv: func(stateDir string) spi.HarnessDriver {
				return claude.New(claude.WithStateRootDir(stateDir), claude.WithOwnerNode(t14OwnerID, t14MacNodeID), claude.WithHolderBinary(nervdPath))
			},
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			workDir := filepath.Join(harnessRoot, "ws-"+tc.name)
			stateDir := filepath.Join(harnessRoot, "drv-"+tc.name)
			if err := os.MkdirAll(workDir, 0o700); err != nil {
				t.Fatalf("创建工作区失败: %v", err)
			}
			runOneRealHarnessRound(t, "tr-mac", tc.name, tc.makeDrv(stateDir), tc.bin, "", nil, workDir, mcpURL, true, tc.timeout)
		})
	}

	// 对 tr-mac 上已安装但未登录的 agy 诚实执行 Probe 并记录版本事实（不伪造受管回合）
	t.Run("antigravity_probe_only", func(t *testing.T) {
		drv := antigravity.New(
			antigravity.WithStateRootDir(filepath.Join(harnessRoot, "drv-agy")),
			antigravity.WithOwnerID(t14OwnerID),
			antigravity.WithNodeID(t14MacNodeID),
			antigravity.WithHolderBinary(nervdPath),
		)
		ev, err := drv.Probe(ctx, spi.ProbeSpec{Binary: "agy"})
		if err != nil {
			t.Fatalf("[tr-mac/agy] Probe 失败: %v", err)
		}
		t.Logf("[tr-mac/agy] Probe OK: binary=%s version=%s mode=%s（注：tr-mac 本机 agy CLI 尚未登录，acp session/new 返回 -32000 Authentication required，故仅做 Probe 诚实记录）",
			ev.GetBinary(), ev.GetVersion(), ev.GetMode())
	})
}

// TestT14TriNodeClusterEndToEnd 是三节点异构集群互联（cs8000d Linux Hub ↔ ssh l20x-2 Linux 容器 Worker ↔ ssh tr-mac macOS Apple Silicon Worker）
// 端到端实机验收总编排，覆盖：
//   - 3a) 三机互发 Swarm Board + tr-mac 跨 OS Tail EventRef 屏障 + 三方 blind_round 盲交/揭晓 + GlobalForum 毕业沉淀与 CJK 检索；
//   - 3b) 跨 OS Ed25519 DEVICE_BOUND 权限审批（l20x-2 与 tr-mac 双卡均达 CARD_STATE_APPLIED）；
//   - 3c) cs8000d Hub 单次 Emergency STOP 同步刹停 l20x-2 与 tr-mac，双节点同 DataDir 重启验证零复活；
//   - 3d) 三机各自独立 nervd holder 重启保活（Linux systemd scope / Linux 容器 setsid / macOS 真实 launchctl kickstart -k）+ tr-mac 真 Harness 实测 + 三机 T15 全局配置 SHA-256 零变动与零残留！
func TestT14TriNodeClusterEndToEnd(t *testing.T) {
	runTag := envOr("NERV_T14_RUN_TAG", fmt.Sprintf("t14-tri-%d", time.Now().UTC().UnixNano()))
	runID := runTag
	localRunDir := filepath.Join("/tmp", "nerv-"+runTag)
	l20RunDir := filepath.Join("/tmp", "nerv-"+runTag)
	macRunDir := filepath.Join("/tmp", "nerv-trmac-"+runTag)
	macLaunchdLabel := "dev.nerv.probe.daemon." + sanitizeLaunchdLabelSeg(runTag)
	if err := os.MkdirAll(filepath.Join(localRunDir, "bin-linux"), 0o700); err != nil {
		t.Fatalf("创建本机 Linux 二进制目录失败: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(localRunDir, "bin-darwin"), 0o700); err != nil {
		t.Fatalf("创建本机 Darwin 二进制目录失败: %v", err)
	}

	// 三机 T15 全局 Harness 配置 SHA-256 基线采集
	beforeLocal := snapshotLocalConfigs(t, "nerv-"+runTag)
	beforeL20 := snapshotRemoteConfigsHost(t, t14SSHHost, "nerv-"+runTag)
	beforeMac := snapshotRemoteConfigsHost(t, t14MacHost, "nerv-trmac-"+runTag)

	// 退出前强制清理本次 RUN_TAG 归属的三机进程、目录与 macOS 临时 launchd job，并校验三机 T15 SHA-256 零变动
	t.Cleanup(func() {
		// 1. 按路径边界精确匹配清理 l20x-2 本次 l20RunDir
		l20CleanPy := fmt.Sprintf(`import os, re, signal, shutil
target = %q.rstrip("/")
pat = re.compile(r"(?:^|[\x00\s=:\x27\x22\x60])" + re.escape(target) + r"(?=/|$|[\x00\s\x27\x22\x60:,;])")
skip = {os.getpid(), os.getppid()}
for p in os.listdir("/proc"):
    if p.isdigit() and int(p) not in skip:
        try:
            cmd = open(f"/proc/{p}/cmdline", "rb").read().decode("latin-1")
            if pat.search(cmd):
                os.kill(int(p), signal.SIGKILL)
        except Exception:
            pass
if os.path.exists(target):
    shutil.rmtree(target)
`, l20RunDir)
		if out, err := exec.Command("ssh", append(sshBaseArgsForHost(t14SSHHost), t14SSHHost, "python3 -c "+shellQuote(l20CleanPy))...).CombinedOutput(); err != nil {
			t.Errorf("[Cleanup] 清理 l20x-2 临时目录/进程失败: %v\n%s", err, string(out))
		}

		// 2. 精准清理 tr-mac（严格双检 launchctl bootout + print 均确认不存在，再按路径边界精确匹配清理本次 macRunDir 进程并删目录）
		macCleanPy := fmt.Sprintf(`import os, re, signal, shutil, subprocess
def is_not_found(rc, msg):
    return (rc in (3, 113)) and (("Could not find service" in msg) or ("No such process" in msg))
uid = os.getuid()
service = f"gui/{uid}/%s"
res = subprocess.run(["/bin/launchctl", "bootout", service], capture_output=True, text=True)
if res.returncode != 0:
    msg = (res.stdout + "\n" + res.stderr).strip()
    if not is_not_found(res.returncode, msg):
        raise SystemExit(f"launchctl bootout {service} failed (rc={res.returncode}): {msg}")
    pres = subprocess.run(["/bin/launchctl", "print", service], capture_output=True, text=True)
    pmsg = (pres.stdout + "\n" + pres.stderr).strip()
    if pres.returncode == 0 or not is_not_found(pres.returncode, pmsg):
        raise SystemExit(f"launchctl print {service} verify failed (rc={pres.returncode}): {pmsg}")
out = subprocess.check_output(["/bin/ps", "-axo", "pid=,command="], text=True)
skip = {os.getpid(), os.getppid()}
target = %q.rstrip("/")
pat = re.compile(r"(?:^|[\s=:\x27\x22\x60])" + re.escape(target) + r"(?=/|$|[\s\x27\x22\x60:,;])")
for line in out.splitlines():
    parts = line.strip().split(None, 1)
    if len(parts) == 2 and parts[0].isdigit():
        pid = int(parts[0])
        if pid not in skip and pat.search(parts[1]):
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
if os.path.exists(target):
    shutil.rmtree(target)
`, macLaunchdLabel, macRunDir)
		if out, err := exec.Command("ssh", append(sshBaseArgsForHost(t14MacHost), t14MacHost, "python3 -c "+shellQuote(macCleanPy))...).CombinedOutput(); err != nil {
			t.Errorf("[Cleanup] 清理 tr-mac 临时目录/进程/launchd 失败: %v\n%s", err, string(out))
		}

		// 3. 清理本机临时目录
		if err := os.RemoveAll(localRunDir); err != nil {
			t.Errorf("[Cleanup] 清理本机临时目录 %s 失败: %v", localRunDir, err)
		}

		// 4. 三机 T15 全局配置 SHA-256 终审
		afterLocal := snapshotLocalConfigs(t, "nerv-"+runTag)
		assertSnapshotsUnchanged(t, "cs8000d", beforeLocal, afterLocal)
		afterL20 := snapshotRemoteConfigsHost(t, t14SSHHost, "nerv-"+runTag)
		assertSnapshotsUnchanged(t, "l20x-2", beforeL20, afterL20)
		afterMac := snapshotRemoteConfigsHost(t, t14MacHost, "nerv-trmac-"+runTag)
		assertSnapshotsUnchanged(t, "tr-mac", beforeMac, afterMac)
		t.Logf("[T15 三机零污染终审] cs8000d / l20x-2 / tr-mac 全部全局 Harness 配置 SHA-256 100%% 一致！")
	})

	// Step 1: 并行交叉编译 Linux amd64 与 Darwin arm64 真实生产二进制并高速分发
	root := repoRoot(t)
	linuxBinDir := filepath.Join(localRunDir, "bin-linux")
	darwinBinDir := filepath.Join(localRunDir, "bin-darwin")

	tBuild := time.Now()
	nervdLocal := filepath.Join(linuxBinDir, "nervd")
	nervhubLocal := filepath.Join(linuxBinDir, "nervhub")
	nervctlLocal := filepath.Join(linuxBinDir, "nervctl")
	t14LinuxLocal := filepath.Join(linuxBinDir, "t14.test")
	nervdDarwin := filepath.Join(darwinBinDir, "nervd")
	nervhubDarwin := filepath.Join(darwinBinDir, "nervhub")
	nervctlDarwin := filepath.Join(darwinBinDir, "nervctl")
	t14Darwin := filepath.Join(darwinBinDir, "t14.test")

	// 并行交叉编译 8 个双平台二进制（充分发挥多核，缩短 Step 1 耗时）
	type buildJob struct {
		goos, goarch, out string
		args              []string
	}
	jobs := []buildJob{
		{"linux", "amd64", nervdLocal, []string{"build", "-ldflags=-s -w", "-o", nervdLocal, "./cmd/nervd"}},
		{"linux", "amd64", nervhubLocal, []string{"build", "-ldflags=-s -w", "-o", nervhubLocal, "./cmd/nervhub"}},
		{"linux", "amd64", nervctlLocal, []string{"build", "-ldflags=-s -w", "-o", nervctlLocal, "./cmd/nervctl"}},
		{"linux", "amd64", t14LinuxLocal, []string{"test", "-tags=multinode", "-ldflags=-s -w", "-c", "-o", t14LinuxLocal, "./testkit/chaos"}},
		{"darwin", "arm64", nervdDarwin, []string{"build", "-ldflags=-s -w", "-o", nervdDarwin, "./cmd/nervd"}},
		{"darwin", "arm64", nervhubDarwin, []string{"build", "-ldflags=-s -w", "-o", nervhubDarwin, "./cmd/nervhub"}},
		{"darwin", "arm64", nervctlDarwin, []string{"build", "-ldflags=-s -w", "-o", nervctlDarwin, "./cmd/nervctl"}},
		{"darwin", "arm64", t14Darwin, []string{"test", "-tags=multinode", "-ldflags=-s -w", "-c", "-o", t14Darwin, "./testkit/chaos"}},
	}
	buildErrs := make([]error, len(jobs))
	var bwg sync.WaitGroup
	for i, j := range jobs {
		bwg.Add(1)
		go func(idx int, job buildJob) {
			defer bwg.Done()
			cmd := exec.Command("go", job.args...)
			cmd.Dir = root
			cmd.Env = append(os.Environ(), "GOOS="+job.goos, "GOARCH="+job.goarch, "CGO_ENABLED=0")
			if out, err := cmd.CombinedOutput(); err != nil {
				buildErrs[idx] = fmt.Errorf("交叉编译 %s/%s (%s) 失败: %v\n%s", job.goos, job.goarch, job.out, err, string(out))
			}
		}(i, j)
	}
	bwg.Wait()
	for _, berr := range buildErrs {
		if berr != nil {
			t.Fatal(berr)
		}
	}

	// 并行使用 xz -6 -T0 高压缩比打包节点实际执行的 3 个二进制（nervd/nervctl/t14.test）
	linuxBundle := filepath.Join(localRunDir, "linux-bins.tar.xz")
	darwinBundle := filepath.Join(localRunDir, "trmac-bins.tar.xz")
	packErrs := make([]error, 2)
	bwg.Add(2)
	go func() {
		defer bwg.Done()
		cmd := exec.Command("sh", "-c", fmt.Sprintf("tar -C %s -cf - nervd nervctl t14.test | xz -6 -T0 > %s", shellQuote(linuxBinDir), shellQuote(linuxBundle)))
		if out, err := cmd.CombinedOutput(); err != nil {
			packErrs[0] = fmt.Errorf("打包 %s 失败: %v\n%s", linuxBundle, err, string(out))
		}
	}()
	go func() {
		defer bwg.Done()
		cmd := exec.Command("sh", "-c", fmt.Sprintf("tar -C %s -cf - nervd nervctl t14.test | xz -6 -T0 > %s", shellQuote(darwinBinDir), shellQuote(darwinBundle)))
		if out, err := cmd.CombinedOutput(); err != nil {
			packErrs[1] = fmt.Errorf("打包 %s 失败: %v\n%s", darwinBundle, err, string(out))
		}
	}()
	bwg.Wait()
	for _, perr := range packErrs {
		if perr != nil {
			t.Fatal(perr)
		}
	}
	lStat, _ := os.Stat(linuxBundle)
	dStat, _ := os.Stat(darwinBundle)
	t.Logf("[Step 1] Linux/amd64 + Darwin/arm64 真实二进制并行交叉编译与 xz 打包完成 (耗时 %v, linux=%.1fMB darwin=%.1fMB)",
		time.Since(tBuild), float64(lStat.Size())/(1<<20), float64(dStat.Size())/(1<<20))

	// 在 cs8000d Tailscale IP 启动一次性本地分发 HTTP 服务：
	// 先由 l20x-2 拉取 trmac-bins.tar.xz 并起 peer-relay，随后 l20x-2 拉取 linux-bins.tar.xz 与 tr-mac 拉取 trmac-bins.tar.xz 并行执行！
	tsIP := detectLocalTailscaleIPv4(t)
	distLn, err := net.Listen("tcp", net.JoinHostPort(tsIP, "0"))
	if err != nil {
		t.Fatalf("启动本机二进制分发监听失败: %v", err)
	}
	distPort := distLn.Addr().(*net.TCPAddr).Port
	distMux := http.NewServeMux()
	distMux.Handle("/linux-bins.tar.xz", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, linuxBundle)
	}))
	distMux.Handle("/trmac-bins.tar.xz", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, darwinBundle)
	}))
	distSrv := &http.Server{Handler: distMux}
	go func() { _ = distSrv.Serve(distLn) }()
	defer distSrv.Close()

	tDeployStart := time.Now()
	prepOut := strings.TrimSpace(runSSHHost(t, t14SSHHost, 120*time.Second, fmt.Sprintf(
		"mkdir -p %s/bin && curl -sf --max-time 100 --socks5-hostname %s -o %s/bin/trmac-bins.tar.xz http://%s:%d/trmac-bins.tar.xz && tailscale ip -4 | head -n 1 && python3 -c \"import socket; s=socket.socket(); s.bind(('127.0.0.1',0)); print(s.getsockname()[1]); s.close()\"",
		shellQuote(l20RunDir), t14Socks5, shellQuote(l20RunDir), tsIP, distPort,
	)))
	prepLines := strings.Split(prepOut, "\n")
	if len(prepLines) < 2 {
		t.Fatalf("解析 l20x-2 Tailscale IP / 端口失败: %q", prepOut)
	}
	l20TSIP := strings.TrimSpace(prepLines[len(prepLines)-2])
	relayPortStr := strings.TrimSpace(prepLines[len(prepLines)-1])

	relayPID := strings.TrimSpace(runSSHHost(t, t14SSHHost, 20*time.Second, fmt.Sprintf(
		"nohup python3 -m http.server %s --bind 127.0.0.1 --directory %s/bin >%s/relay.log 2>&1 </dev/null & echo $!",
		relayPortStr, shellQuote(l20RunDir), shellQuote(l20RunDir),
	)))
	stopRelay := func() {
		if relayPID != "" {
			_ = exec.Command("ssh", append(sshBaseArgsForHost(t14SSHHost), t14SSHHost, "kill -9 "+relayPID+" 2>/dev/null || true")...).Run()
		}
	}
	defer stopRelay()

	runSSHHost(t, t14SSHHost, 20*time.Second, fmt.Sprintf(
		"for i in $(seq 1 20); do curl -sfI http://127.0.0.1:%s/trmac-bins.tar.xz >/dev/null && exit 0; sleep 0.2; done; exit 1",
		relayPortStr,
	))

	// 并行执行：tr-mac 从 l20x-2 peer-relay 拉包解压 + l20x-2 从 cs8000d 拉取 linux-bins.tar.xz 解压
	var deployWG sync.WaitGroup
	var l20DepErr, macDepErr error
	deployWG.Add(2)
	go func() {
		defer deployWG.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		defer cancel()
		cmdStr := fmt.Sprintf(
			"curl -sf --max-time 100 --socks5-hostname %s http://%s:%d/linux-bins.tar.xz | tar -xJf - -C %s/bin && chmod +x %s/bin/*",
			t14Socks5, tsIP, distPort, shellQuote(l20RunDir), shellQuote(l20RunDir),
		)
		out, err := exec.CommandContext(ctx, "ssh", append(sshBaseArgsForHost(t14SSHHost), t14SSHHost, cmdStr)...).CombinedOutput()
		if err != nil {
			l20DepErr = fmt.Errorf("l20x-2 拉取 linux-bins 失败: %v\n%s", err, string(out))
		}
	}()
	go func() {
		defer deployWG.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
		defer cancel()
		cmdStr := fmt.Sprintf(
			"mkdir -p %s/bin && curl -sf --max-time 160 http://%s:%s/trmac-bins.tar.xz | tar -xJf - -C %s/bin && chmod +x %s/bin/*",
			shellQuote(macRunDir), l20TSIP, relayPortStr, shellQuote(macRunDir), shellQuote(macRunDir),
		)
		out, err := exec.CommandContext(ctx, "ssh", append(sshBaseArgsForHost(t14MacHost), t14MacHost, cmdStr)...).CombinedOutput()
		if err != nil {
			macDepErr = fmt.Errorf("tr-mac 拉取 trmac-bins 失败: %v\n%s", err, string(out))
		}
	}()
	deployWG.Wait()
	_ = distSrv.Close()
	stopRelay()
	if l20DepErr != nil {
		t.Fatal(l20DepErr)
	}
	if macDepErr != nil {
		t.Fatal(macDepErr)
	}
	t.Logf("[Step 1] 已完成双远端并行高速部署 (总耗时 %v)", time.Since(tDeployStart))

	l20Nervd := l20RunDir + "/bin/nervd"
	l20Nervctl := l20RunDir + "/bin/nervctl"
	l20T14Test := l20RunDir + "/bin/t14.test"
	macNervd := macRunDir + "/bin/nervd"
	macNervctl := macRunDir + "/bin/nervctl"
	macT14Test := macRunDir + "/bin/t14.test"
	macEnvPath := "/Users/jiyuanlvdong/.local/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"

	// Step 2: 初始化独立设备 Ed25519 密钥并在三节点拉起真实集群（cs8000d Hub ↔ l20x-2 Node ↔ tr-mac Node）
	devHome := filepath.Join(localRunDir, "dev-home")
	initOut := runLocalNervctl(t, nervctlLocal, "device", "init", "--home", devHome, "--device-id", "dev-cs8000d-tri-admin", "--json")
	var devInit struct {
		DeviceID     string `json:"device_id"`
		PublicKeyHex string `json:"public_key_hex"`
	}
	if err := json.Unmarshal([]byte(initOut), &devInit); err != nil || devInit.PublicKeyHex == "" {
		t.Fatalf("解析 nervctl device init 输出失败: %v\n%s", err, initOut)
	}
	enrolledPath := filepath.Join(localRunDir, "enrolled-devices.json")
	enrolledBytes, _ := json.MarshalIndent([]map[string]any{{
		"device_id":      devInit.DeviceID,
		"owner_id":       t14OwnerID,
		"node_id":        "cs8000d-admin",
		"public_key_hex": devInit.PublicKeyHex,
	}}, "", "  ")
	if err := os.WriteFile(enrolledPath, enrolledBytes, 0o600); err != nil {
		t.Fatalf("写入 enrolled-devices.json 失败: %v", err)
	}

	gwPort := allocFreePortOn(t, tsIP)
	natsPort := allocFreePortOn(t, "127.0.0.1")
	leafPort := allocFreePortOn(t, tsIP)
	natsPass := "t14-tri-pass-" + runID
	hubHTTP := fmt.Sprintf("http://%s:%d", tsIP, gwPort)
	hubLeafURL := fmt.Sprintf("nats-leaf://nerv_seq:%s@%s:%d", natsPass, tsIP, leafPort)

	hubCtx, hubCancel := context.WithCancel(context.Background())
	t.Cleanup(hubCancel)
	hubLog, err := os.Create(filepath.Join(localRunDir, "hub.log"))
	if err != nil {
		t.Fatalf("创建 hub.log 失败: %v", err)
	}
	t.Cleanup(func() { _ = hubLog.Close() })

	hubCmd := exec.CommandContext(hubCtx, nervdLocal, "hub",
		"--data-dir", filepath.Join(localRunDir, "hub-data"),
		"--listen", fmt.Sprintf("%s:%d", tsIP, gwPort),
		"--nats-listen", fmt.Sprintf("127.0.0.1:%d", natsPort),
		"--leaf-listen", fmt.Sprintf("%s:%d", tsIP, leafPort),
		"--nats-user", "nerv_seq",
		"--nats-pass", natsPass,
		"--authority-id", t14AuthID,
		"--authority-name", "T14 Tri-Node Heterogeneous Hub",
		"--node-id", t14HubNodeID,
		"--owner-id", t14OwnerID,
		"--enrolled-devices", enrolledPath,
		"--trust-identity-headers",
	)
	hubCmd.Env = cleanProxyEnv()
	hubCmd.Stdout = hubLog
	hubCmd.Stderr = hubLog
	if err := hubCmd.Start(); err != nil {
		t.Fatalf("启动 cs8000d nervd hub 失败: %v", err)
	}
	t.Cleanup(func() {
		_ = hubCmd.Process.Signal(syscall.SIGTERM)
		_ = hubCmd.Wait()
	})

	hc := directHTTPClient(5 * time.Second)
	hubReady := false
	for dl := time.Now().Add(15 * time.Second); time.Now().Before(dl); {
		if resp, err := hc.Get(hubHTTP + "/healthz"); err == nil && resp.StatusCode == http.StatusOK {
			_ = resp.Body.Close()
			hubReady = true
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	if !hubReady {
		b, _ := os.ReadFile(filepath.Join(localRunDir, "hub.log"))
		t.Fatalf("cs8000d nervd hub 启动超时\nhub.log:\n%s", string(b))
	}

	// 启动 l20x-2 真实 nervd node（SOCKS5 127.0.0.1:1055）
	l20NodePort := strings.TrimSpace(runSSHHost(t, t14SSHHost, 20*time.Second, `python3 -c "import socket; s=socket.socket(); s.bind(('127.0.0.1',0)); print(s.getsockname()[1]); s.close()"`))
	l20PID := strings.TrimSpace(runSSHHost(t, t14SSHHost, 25*time.Second, fmt.Sprintf(
		"nohup %s node --data-dir %s/node-bin-data --listen 127.0.0.1:%s --nats-listen 127.0.0.1:0 --hub-nats %s --socks5 %s --authority-id %s --node-id l20x2-daemon --owner-id %s >%s/node-bin.log 2>&1 </dev/null & echo $!",
		shellQuote(l20Nervd), shellQuote(l20RunDir), l20NodePort, shellQuote(hubLeafURL), shellQuote(t14Socks5), shellQuote(t14AuthID), shellQuote(t14OwnerID), shellQuote(l20RunDir),
	)))
	runSSHHost(t, t14SSHHost, 35*time.Second, fmt.Sprintf(
		"for i in $(seq 1 40); do curl -sf http://127.0.0.1:%s/healthz && exit 0; sleep 0.3; done; cat %s/node-bin.log; exit 1",
		l20NodePort, shellQuote(l20RunDir),
	))

	// 启动 tr-mac 真实 darwin/arm64 nervd node（原生 macOS utun 直连，无需 SOCKS5）
	macNodePort := strings.TrimSpace(runSSHHost(t, t14MacHost, 45*time.Second, `python3 -c "import socket; s=socket.socket(); s.bind(('127.0.0.1',0)); print(s.getsockname()[1]); s.close()"`))
	macPID := strings.TrimSpace(runSSHHost(t, t14MacHost, 45*time.Second, fmt.Sprintf(
		"nohup %s node --data-dir %s/node-bin-data --listen 127.0.0.1:%s --nats-listen 127.0.0.1:0 --hub-nats %s --authority-id %s --node-id trmac-daemon --owner-id %s >%s/node-bin.log 2>&1 </dev/null & echo $!",
		shellQuote(macNervd), shellQuote(macRunDir), macNodePort, shellQuote(hubLeafURL), shellQuote(t14AuthID), shellQuote(t14OwnerID), shellQuote(macRunDir),
	)))
	runSSHHost(t, t14MacHost, 75*time.Second, fmt.Sprintf(
		"for i in $(seq 1 120); do curl -sf http://127.0.0.1:%s/healthz && exit 0; kill -0 %s 2>/dev/null || break; sleep 0.5; done; echo '--- ps ---'; ps -p %s -o pid,stat,etime,command || true; echo '--- node-bin.log ---'; cat %s/node-bin.log; exit 1",
		macNodePort, macPID, macPID, shellQuote(macRunDir),
	))
	t.Logf("[Step 2] 三节点异构集群就绪！cs8000d Hub=%s | l20x-2 Node(pid=%s, SOCKS5) | tr-mac Node(pid=%s, darwin/arm64 utun)", hubHTTP, l20PID, macPID)

	// Step 3a: 三机互发 Swarm Board + tr-mac 跨 OS Tail EventRef 屏障 + 三方 blind_round 盲评揭晓 + GlobalForum CJK 检索
	t.Run("3a_TriNode_Swarm_Tail_BlindRound_GlobalForumCJK", func(t *testing.T) {
		swOut := runLocalNervctl(t, nervctlLocal,
			"--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", t14OwnerID, "--owner", t14OwnerID, "--json",
			"swarm", "start", "--project", "trinode", "--title", "T14 Tri-Node Heterogeneous Swarm",
		)
		var swResp struct {
			Swarm struct {
				SwarmID    string `json:"swarm_id"`
				HomeStream struct {
					ScopeID string `json:"scope_id"`
				} `json:"home_stream"`
			} `json:"swarm"`
		}
		if err := json.Unmarshal([]byte(swOut), &swResp); err != nil || swResp.Swarm.SwarmID == "" {
			t.Fatalf("解析 swarm start 输出失败: %v\n%s", err, swOut)
		}
		scopeID := swResp.Swarm.HomeStream.ScopeID
		if scopeID == "" {
			scopeID = swResp.Swarm.SwarmID
		}
		boardScope := fmt.Sprintf("board://%s/%s/1", t14AuthID, scopeID)

		// 三机各自发帖至同一 Swarm Board
		runLocalNervctl(t, nervctlLocal,
			"--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", "human:cs8000d", "--owner", t14OwnerID, "--json",
			"chat", boardScope, "post", "--body", "tri-msg-from-cs8000d-linux-hub",
		)
		runRemoteNervctlOn(t, t14SSHHost, l20Nervctl,
			"--endpoint", hubHTTP, "--socks5", t14Socks5, "--issuer", t14AuthID, "--subject", "human:l20x2", "--owner", t14OwnerID, "--json",
			"chat", boardScope, "post", "--body", "tri-msg-from-l20x2-container-socks5",
		)
		runRemoteNervctlOn(t, t14MacHost, macNervctl,
			"--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", "human:trmac", "--owner", t14OwnerID, "--json",
			"chat", boardScope, "post", "--body", "tri-msg-from-trmac-darwin-arm64",
		)

		// 三机各自 Read 验证完整收到三方消息
		readLocal := runLocalNervctl(t, nervctlLocal, "--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", t14OwnerID, "--owner", t14OwnerID, "--json", "chat", boardScope, "read")
		readL20 := runRemoteNervctlOn(t, t14SSHHost, l20Nervctl, "--endpoint", hubHTTP, "--socks5", t14Socks5, "--issuer", t14AuthID, "--subject", t14OwnerID, "--owner", t14OwnerID, "--json", "chat", boardScope, "read")
		readMac := runRemoteNervctlOn(t, t14MacHost, macNervctl, "--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", t14OwnerID, "--owner", t14OwnerID, "--json", "chat", boardScope, "read")
		for _, pair := range []struct{ host, out string }{{"cs8000d", readLocal}, {"l20x-2", readL20}, {"tr-mac", readMac}} {
			for _, want := range []string{"tri-msg-from-cs8000d-linux-hub", "tri-msg-from-l20x2-container-socks5", "tri-msg-from-trmac-darwin-arm64"} {
				if !strings.Contains(pair.out, want) {
					t.Fatalf("[3a] %s Read 缺少消息 %q:\n%s", pair.host, want, pair.out)
				}
			}
		}

		// 从 tr-mac 启动 chat tail 接收初始 EventRef 屏障（InitialBarriers），并接收 l20x-2 跨 OS 实时发帖
		tailCtx, tailCancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer tailCancel()
		tailCmdStr := fmt.Sprintf(
			"%s --endpoint %s --issuer %s --subject %s --owner %s --json chat %s tail",
			shellQuote(macNervctl), shellQuote(hubHTTP), shellQuote(t14AuthID), shellQuote(t14OwnerID), shellQuote(t14OwnerID), shellQuote(boardScope),
		)
		// tail 流独立建连（ControlPath=none）+ WaitDelay，杜绝 ControlMaster经 SCM_RIGHTS 持有 stderr 管道导致 Wait 永久阻塞
		tailArgs := []string{
			"-o", "ConnectTimeout=30",
			"-o", "ServerAliveInterval=30",
			"-o", "ServerAliveCountMax=4",
			"-o", "BatchMode=yes",
			"-o", "ControlMaster=no",
			"-o", "ControlPath=none",
			t14MacHost,
			tailCmdStr,
		}
		tailSSH := exec.CommandContext(tailCtx, "ssh", tailArgs...)
		tailSSH.WaitDelay = 2 * time.Second
		tailStdout, err := tailSSH.StdoutPipe()
		if err != nil {
			t.Fatalf("建立 tr-mac tail stdout 失败: %v", err)
		}
		var tailStderr bytes.Buffer
		tailSSH.Stderr = &tailStderr
		if err := tailSSH.Start(); err != nil {
			t.Fatalf("启动 tr-mac nervctl chat tail 失败: %v", err)
		}
		tailLines := make(chan string, 32)
		go func() {
			sc := bufio.NewScanner(tailStdout)
			sc.Buffer(make([]byte, 64*1024), 1<<20)
			for sc.Scan() {
				tailLines <- sc.Text()
			}
			close(tailLines)
		}()
		var sawBarriers, sawLive bool
		posted := false
		for !sawBarriers || !sawLive {
			select {
			case <-tailCtx.Done():
				t.Fatalf("[3a] 等待 tr-mac 跨 OS Tail 超时 (sawBarriers=%v sawLive=%v, stderr=%s)", sawBarriers, sawLive, tailStderr.String())
			case line, ok := <-tailLines:
				if !ok {
					t.Fatalf("[3a] tr-mac Tail 提前退出 (sawBarriers=%v sawLive=%v, ctxErr=%v, stderr=%s)", sawBarriers, sawLive, tailCtx.Err(), tailStderr.String())
				}
				if strings.Contains(line, "initialBarriers") || strings.Contains(line, "initial_barriers") {
					sawBarriers = true
					if !posted {
						posted = true
						runRemoteNervctlOn(t, t14SSHHost, l20Nervctl,
							"--endpoint", hubHTTP, "--socks5", t14Socks5, "--issuer", t14AuthID, "--subject", "human:l20x2", "--owner", t14OwnerID, "--json",
							"chat", boardScope, "post", "--body", "live-cross-os-l20x2-to-trmac",
						)
					}
				}
				if strings.Contains(line, "live-cross-os-l20x2-to-trmac") {
					sawLive = true
				}
			}
		}
		tailCancel()
		_ = tailSSH.Wait()
		t.Logf("[3a] tr-mac 跨 OS Tail EventRef 屏障 + l20x-2->Hub->tr-mac 实时帧验证 PASS！")

		// 三方 blind_round 盲评（voter-cs8000d / voter-l20x2 / voter-trmac）
		brOut := runLocalNervctl(t, nervctlLocal,
			"--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", t14OwnerID, "--owner", t14OwnerID, "--json",
			"room", "start", "--room-id", "room-tri-br-"+runID, "--rhythm", "blind_round", "--project", "trinode",
			"--invite", "voter-cs8000d,voter-l20x2,voter-trmac", "--topic", "三节点跨OS盲评",
		)
		var brRoom struct {
			RoomScopeRef string `json:"room_scope_ref"`
		}
		if err := json.Unmarshal([]byte(brOut), &brRoom); err != nil || brRoom.RoomScopeRef == "" {
			t.Fatalf("解析三方 blind_round room start 失败: %v\n%s", err, brOut)
		}

		// 盲交 1/3 (cs8000d)
		runLocalNervctl(t, nervctlLocal,
			"--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", "voter-cs8000d", "--owner", t14OwnerID, "--json",
			"chat", brRoom.RoomScopeRef, "post", "--intent", "round_entry", "--round", "1", "--body", "SECRET_TRI_VOTE_CS8000D",
		)
		// 盲交 2/3 (l20x-2)
		runRemoteNervctlOn(t, t14SSHHost, l20Nervctl,
			"--endpoint", hubHTTP, "--socks5", t14Socks5, "--issuer", t14AuthID, "--subject", "voter-l20x2", "--owner", t14OwnerID, "--json",
			"chat", brRoom.RoomScopeRef, "post", "--intent", "round_entry", "--round", "1", "--body", "SECRET_TRI_VOTE_L20X2",
		)
		// 揭晓前（2/3 未达法定人数）：tr-mac 读取严禁看到前两方盲交明文！
		preMac := runRemoteNervctlOn(t, t14MacHost, macNervctl,
			"--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", "voter-trmac", "--owner", t14OwnerID, "--json",
			"chat", brRoom.RoomScopeRef, "read",
		)
		if strings.Contains(preMac, "SECRET_TRI_VOTE_CS8000D") || strings.Contains(preMac, "SECRET_TRI_VOTE_L20X2") {
			t.Fatalf("[3a] 盲评越权泄漏：3 方未齐时 tr-mac 竟读到托管正文:\n%s", preMac)
		}

		// 盲交 3/3 (tr-mac) -> 自动揭晓！
		runRemoteNervctlOn(t, t14MacHost, macNervctl,
			"--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", "voter-trmac", "--owner", t14OwnerID, "--json",
			"chat", brRoom.RoomScopeRef, "post", "--intent", "round_entry", "--round", "1", "--body", "SECRET_TRI_VOTE_TRMAC",
		)
		postMac := runRemoteNervctlOn(t, t14MacHost, macNervctl,
			"--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", "voter-trmac", "--owner", t14OwnerID, "--json",
			"chat", brRoom.RoomScopeRef, "read",
		)
		for _, secret := range []string{"SECRET_TRI_VOTE_CS8000D", "SECRET_TRI_VOTE_L20X2", "SECRET_TRI_VOTE_TRMAC"} {
			if !strings.Contains(postMac, secret) {
				t.Fatalf("[3a] 三方盲评揭晓后 tr-mac 未读到 %s:\n%s", secret, postMac)
			}
		}

		// Wave 2 GlobalForum：经 nervctl forum promote 毕业沉淀至 forum://hub-t14/global/1，再由 tr-mac 执行 forum browse 与 CJK search
		promoteOut := runLocalNervctl(t, nervctlLocal,
			"--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", t14OwnerID, "--owner", t14OwnerID, "--json",
			"forum", "promote", "--from-room", brRoom.RoomScopeRef,
			"--title", "三节点跨OS架构共识",
			"--body", "cs8000d与l20x2及trmac苹果芯片三节点完成异构集群全栈联调",
		)
		if !strings.Contains(promoteOut, "OUTCOME_STATUS_ACCEPTED") {
			t.Fatalf("[3a] nervctl forum promote 失败:\n%s", promoteOut)
		}
		macBrowse := runRemoteNervctlOn(t, t14MacHost, macNervctl,
			"--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", t14OwnerID, "--owner", t14OwnerID, "--json",
			"forum", "browse",
		)
		if !strings.Contains(macBrowse, "异构集群全栈联调") {
			t.Fatalf("[3a] tr-mac forum browse 未读到 GlobalForum 毕业帖:\n%s", macBrowse)
		}
		macSearch := runRemoteNervctlOn(t, t14MacHost, macNervctl,
			"--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", t14OwnerID, "--owner", t14OwnerID, "--json",
			"forum", "search", "全栈联调",
		)
		if !strings.Contains(macSearch, "三节点跨OS架构共识") {
			t.Fatalf("[3a] tr-mac forum search CJK 检索未命中毕业帖:\n%s", macSearch)
		}
		t.Logf("[3a] 三机互发 + tr-mac Tail 屏障 + 三方 blind_round 盲交揭晓 + GlobalForum CJK 检索全绿 PASS！")
	})

	// Step 3b + 3c + 3d (节点保活部分): 先收口 Step 2 空闲 daemon 避免双 LeafNode 争抢 DERP 链路，再并发执行跨 OS 审批 + 单次急停 + 保活
	_ = exec.Command("ssh", append(sshBaseArgsForHost(t14SSHHost), t14SSHHost, "kill "+l20PID+" 2>/dev/null || true")...).Run()
	_ = exec.Command("ssh", append(sshBaseArgsForHost(t14MacHost), t14MacHost, "kill "+macPID+" 2>/dev/null || true")...).Run()
	t.Run("3bcd_TriNode_CrossOS_Approval_SyncStop_HolderKeepalive", func(t *testing.T) {
		// 1. cs8000d 本机 Linux systemd scope 独立 holder 保活
		verifyDetachedHolderKeepalive(t, "cs8000d", nervdLocal, localRunDir)

		// 2. tr-mac 真实 launchctl kickstart -k 独立 holder 保活（在启动双节点工作流前先单独完整验收）
		kickOut := runSSHHost(t, t14MacHost, 90*time.Second, fmt.Sprintf(
			"PATH=%s NERV_T14_RUN_ON_REMOTE=1 NERV_T14_RUN_TAG=%s NERV_T14_RUN_DIR=%s NERV_T14_NERVD_BIN=%s %s -test.v -test.run '^TestT14MacOSLaunchctlKickstartKeepalive$'",
			shellQuote(macEnvPath), shellQuote(runTag), shellQuote(macRunDir), shellQuote(macNervd), shellQuote(macT14Test),
		))
		t.Logf("[3d tr-mac launchctl kickstart -k 保活实测输出]\n%s", kickOut)

		// 3. 并发拉起 l20x-2（Linux 容器 + SOCKS5）与 tr-mac（macOS arm64 + utun 直连）工作流
		type remoteWF struct {
			host    string
			nodeID  string
			reqID   string
			cmd     *exec.Cmd
			markers chan string
			stdout  bytes.Buffer
			stderr  bytes.Buffer
		}
		startWF := func(host, nodeID, socks5, runDir, nervdBin, testBin, reqID, skipHolder string) *remoteWF {
			wf := &remoteWF{host: host, nodeID: nodeID, reqID: reqID, markers: make(chan string, 64)}
			cmdStr := fmt.Sprintf(
				"NERV_T14_RUN_ON_REMOTE=1 NERV_T14_HUB_LEAF_URL=%s NERV_T14_SOCKS5=%s NERV_T14_RUN_DIR=%s NERV_T14_NERVD_BIN=%s NERV_T14_PERM_REQ_ID=%s NERV_T14_NODE_ID=%s NERV_T14_HOST_LABEL=%s NERV_T14_SKIP_HOLDER_CHECK=%s %s -test.v -test.run '^TestT14RemoteNodeWorkflow$'",
				shellQuote(hubLeafURL), shellQuote(socks5), shellQuote(runDir), shellQuote(nervdBin), shellQuote(reqID), shellQuote(nodeID), shellQuote(host), shellQuote(skipHolder), shellQuote(testBin),
			)
			wfCtx, wfCancel := context.WithTimeout(context.Background(), 5*time.Minute)
			t.Cleanup(wfCancel)
			wf.cmd = exec.CommandContext(wfCtx, "ssh", append(sshBaseArgsForHost(host), host, cmdStr)...)
			wf.cmd.WaitDelay = 3 * time.Second
			outPipe, err := wf.cmd.StdoutPipe()
			if err != nil {
				t.Fatalf("建立 %s stdout 管道失败: %v", host, err)
			}
			wf.cmd.Stderr = &wf.stderr
			if err := wf.cmd.Start(); err != nil {
				t.Fatalf("启动 %s 远端工作流失败: %v", host, err)
			}
			go func() {
				sc := bufio.NewScanner(outPipe)
				sc.Buffer(make([]byte, 64*1024), 1<<20)
				for sc.Scan() {
					line := sc.Text()
					wf.stdout.WriteString(line + "\n")
					if strings.HasPrefix(line, "T14_MARKER:") {
						wf.markers <- line
					}
				}
				close(wf.markers)
			}()
			return wf
		}

		waitWFMarker := func(wf *remoteWF, prefix string, timeout time.Duration) string {
			timer := time.NewTimer(timeout)
			defer timer.Stop()
			for {
				select {
				case <-timer.C:
					t.Fatalf("等待 %s 标记 %s 超时\nstdout:\n%s\nstderr:\n%s", wf.host, prefix, wf.stdout.String(), wf.stderr.String())
				case m, ok := <-wf.markers:
					if !ok {
						t.Fatalf("%s 工作流提前结束（未见 %s）\nstdout:\n%s\nstderr:\n%s", wf.host, prefix, wf.stdout.String(), wf.stderr.String())
					}
					if strings.HasPrefix(m, prefix) {
						return m
					}
				}
			}
		}

		reqL20 := "t14-tri-perm-l20x2-" + runID
		reqMac := "t14-tri-perm-trmac-" + runID
		wfL20 := startWF(t14SSHHost, t14NodeID, t14Socks5, l20RunDir, l20Nervd, l20T14Test, reqL20, "")
		wfMac := startWF(t14MacHost, t14MacNodeID, "", macRunDir, macNervd, macT14Test, reqMac, "1")

		// 等待双远端节点均触发跨机权限卡
		waitWFMarker(wfL20, "T14_MARKER:PERM_TRIGGERED:", 90*time.Second)
		waitWFMarker(wfMac, "T14_MARKER:PERM_TRIGGERED:", 90*time.Second)

		// 在 cs8000d Hub 查收来自 l20x-2 与 tr-mac 的两张待批卡片（广域网 DERP 冷启动 5 路 KV watch + 权威版本查询需充足窗口）
		cardByReq := map[string]string{}
		for dl := time.Now().Add(90 * time.Second); time.Now().Before(dl); {
			out := runLocalNervctl(t, nervctlLocal, "--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", t14OwnerID, "--owner", t14OwnerID, "--json", "inbox", "list")
			var listResp struct {
				Items []struct {
					Card struct {
						CardID     string `json:"card_id"`
						RequestKey struct {
							NativeRequestID string `json:"native_request_id"`
						} `json:"request_key"`
					} `json:"card"`
				} `json:"items"`
			}
			if json.Unmarshal([]byte(out), &listResp) == nil {
				for _, it := range listResp.Items {
					rid := it.Card.RequestKey.NativeRequestID
					if rid == reqL20 || rid == reqMac {
						cardByReq[rid] = it.Card.CardID
					}
				}
			}
			if cardByReq[reqL20] != "" && cardByReq[reqMac] != "" {
				break
			}
			time.Sleep(250 * time.Millisecond)
		}
		if cardByReq[reqL20] == "" || cardByReq[reqMac] == "" {
			t.Fatalf("[3b] cs8000d Hub 未在 90s 内收齐双远端卡片: found=%+v\nl20=%s\nmac=%s", cardByReq, wfL20.stdout.String(), wfMac.stdout.String())
		}

		// 使用独立 Ed25519 DEVICE_BOUND 设备密钥依次签署两张跨 OS 卡片
		for _, pair := range []struct{ label, cid string }{{"l20x-2", cardByReq[reqL20]}, {"tr-mac", cardByReq[reqMac]}} {
			signOut := runLocalNervctl(t, nervctlLocal,
				"--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", t14OwnerID, "--owner", t14OwnerID, "--json",
				"device", "sign", "--home", devHome, pair.cid, "--option", "allow_once",
			)
			if !strings.Contains(signOut, "PRESENCE_TIER_DEVICE_BOUND") || !strings.Contains(signOut, "CARD_STATE_DECIDED") {
				t.Fatalf("[3b] 签署 %s 卡片 (%s) 异常:\n%s", pair.label, pair.cid, signOut)
			}
			t.Logf("[3b] cs8000d 已通过 Ed25519 DEVICE_BOUND 签署 %s 卡片: %s", pair.label, pair.cid)
		}

		// 等待双远端执行完毕并核验双卡在 Hub 均达 CARD_STATE_APPLIED
		waitWFMarker(wfL20, "T14_MARKER:PERM_APPLIED:", 120*time.Second)
		waitWFMarker(wfMac, "T14_MARKER:PERM_APPLIED:", 150*time.Second)
		for _, pair := range []struct{ label, cid string }{{"l20x-2", cardByReq[reqL20]}, {"tr-mac", cardByReq[reqMac]}} {
			applied := false
			for dl := time.Now().Add(20 * time.Second); time.Now().Before(dl); {
				showOut := runLocalNervctl(t, nervctlLocal, "--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", t14OwnerID, "--owner", t14OwnerID, "--json", "inbox", "show", pair.cid)
				if strings.Contains(showOut, "CARD_STATE_APPLIED") {
					applied = true
					break
				}
				time.Sleep(200 * time.Millisecond)
			}
			if !applied {
				t.Fatalf("[3b] %s 卡片 %s 未在 Hub 晋升为 CARD_STATE_APPLIED", pair.label, pair.cid)
			}
		}
		t.Logf("[3b] 跨 OS 双节点 Ed25519 DEVICE_BOUND 权限审批均达 CARD_STATE_APPLIED PASS！")

		// Step 3c: 等待双节点均进入活跃 wait_steer 状态后，由 cs8000d Hub 执行单次 Emergency STOP 同步刹停两节点！
		waitWFMarker(wfL20, "T14_MARKER:READY_FOR_STOP", 30*time.Second)
		waitWFMarker(wfMac, "T14_MARKER:READY_FOR_STOP", 30*time.Second)
		stopOut := runLocalNervctl(t, nervctlLocal,
			"--endpoint", hubHTTP, "--issuer", t14AuthID, "--subject", t14OwnerID, "--owner", t14OwnerID, "--json",
			"stop", "--swarm", "sw-t14", "--reason", "t14-trinode-sync-emergency-stop",
		)
		t.Logf("[3c] cs8000d Hub 已发布单次全局 Emergency STOP（目标同步刹停 l20x-2 + tr-mac）: %s", strings.TrimSpace(stopOut))

		mL20 := waitWFMarker(wfL20, "T14_MARKER:STOP_RESTART_ZERO_RESURRECTION_OK", 90*time.Second)
		mMac := waitWFMarker(wfMac, "T14_MARKER:STOP_RESTART_ZERO_RESURRECTION_OK", 90*time.Second)
		if err := wfL20.cmd.Wait(); err != nil {
			t.Fatalf("[3c] l20x-2 工作流退出失败: %v\nstdout:\n%s\nstderr:\n%s", err, wfL20.stdout.String(), wfL20.stderr.String())
		}
		if err := wfMac.cmd.Wait(); err != nil {
			t.Fatalf("[3c] tr-mac 工作流退出失败: %v\nstdout:\n%s\nstderr:\n%s", err, wfMac.stdout.String(), wfMac.stderr.String())
		}
		t.Logf("[3c] 单次 Hub Emergency STOP 同步刹停双 OS 节点并验证重启零复活 PASS！(l20x-2=%s, tr-mac=%s)", mL20, mMac)
	})

	// Step 3d (真 Harness 部分): 在 tr-mac 上实机驱动真实 codex + claude（经 launchd 独立 holder）+ agy Probe
	t.Run("3d_RealHarnesses_trmac", func(t *testing.T) {
		macHarnessCmd := fmt.Sprintf(
			"PATH=%s NERV_T14_RUN_ON_REMOTE=1 NERV_T14_RUN_DIR=%s NERV_T14_NERVD_BIN=%s %s -test.v -test.run '^TestT14RealHarnessesMacOS$'",
			shellQuote(macEnvPath), shellQuote(macRunDir), shellQuote(macNervd), shellQuote(macT14Test),
		)
		out := runSSHHost(t, t14MacHost, 6*time.Minute, macHarnessCmd)
		t.Logf("[tr-mac 真实异构 Harness 输出]\n%s", out)
	})
}
