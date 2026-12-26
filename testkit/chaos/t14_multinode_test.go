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
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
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
	t14Socks5    = "127.0.0.1:1055"
	t14AuthID    = "hub-t14"
	t14OwnerID   = "owner-t14"
	t14NodeID    = "l20x2-node"
	t14HubNodeID = "cs8000d-hub"
)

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
	out := runSSH(t, 25*time.Second, fmt.Sprintf("python3 -c %s %s", shellQuote(py), shellQuote(runPrefix)))
	var snap configSnapshot
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &snap); err != nil {
		t.Fatalf("解析远端 %s 配置快照失败: %v\nraw=%s", t14SSHHost, err, out)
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

func sshBaseArgs() []string {
	args := []string{
		"-o", "ConnectTimeout=30",
		"-o", "ServerAliveInterval=15",
		"-o", "ServerAliveCountMax=4",
		"-o", "BatchMode=yes",
	}
	if cp := os.Getenv("NERV_T14_SSH_CTRL"); cp != "" {
		args = append(args, "-o", "ControlMaster=auto", "-o", "ControlPersist=300", "-o", "ControlPath="+cp)
	}
	return args
}

func runSSH(t *testing.T, timeout time.Duration, remoteCmd string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	args := append(sshBaseArgs(), t14SSHHost, remoteCmd)
	cmd := exec.CommandContext(ctx, "ssh", args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("SSH %s 失败 (%v): %s\ncmd=%s", t14SSHHost, err, string(out), remoteCmd)
	}
	return string(out)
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
	t.Helper()
	var quoted []string
	quoted = append(quoted, shellQuote(remoteBin))
	for _, a := range args {
		quoted = append(quoted, shellQuote(a))
	}
	return runSSH(t, 45*time.Second, strings.Join(quoted, " "))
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
	t.Logf("[%s] Detached Holder 启动成功: used_systemd=%v holder_pid=%d child_pid=%d control_rev=%d conn_epoch=%d",
		hostLabel, launchRes.UsedSystemdRun, holderPID, childPID, att1.GetGrantedControlRev(), att1.GetConnEpoch())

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
	if hubLeafURL == "" || runDir == "" || nervdPath == "" || reqID == "" {
		t.Fatalf("缺少远端工作流环境变量: hubLeafURL=%q runDir=%q nervd=%q reqID=%q", hubLeafURL, runDir, nervdPath, reqID)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	// 先在 l20x-2 上实测独立 OS nerv-holder 重启保活（Task 2d 远端侧）
	verifyDetachedHolderKeepalive(t, "l20x-2", nervdPath, runDir)

	nodeDataDir := filepath.Join(runDir, "remote-node-wf")
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("定位 t14.test 失败: %v", err)
	}

	startL20Node := func() *app.NodeInstance {
		reg := shared.NewRegistry()
		_ = reg.Register("sdk", sdk.New(
			sdk.WithStateRootDir(filepath.Join(nodeDataDir, "drivers", "sdk")),
			sdk.WithOwnerNode(t14OwnerID, t14NodeID),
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
			NodeID:         t14NodeID,
			OwnerID:        t14OwnerID,
		}, reg)
		if err != nil {
			t.Fatalf("l20x-2 StartNode (via socks5 %s -> %s) 失败: %v", socks5Addr, hubLeafURL, err)
		}
		return inst
	}

	node1 := startL20Node()
	defer func() {
		if node1 != nil {
			_ = node1.Close(context.Background())
		}
	}()

	// 启动真实 SDK 受管 Worker（经独立 nervd holder 托管）
	workerID := "ag-l20x2-perm"
	_, _, err = node1.Runtime.Runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: t14AuthID, SubjectId: t14OwnerID, TargetScope: t14AuthID + "/swarm/sw-t14", OpId: "op-start-" + workerID,
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: workerID, SwarmId: "sw-t14", Name: workerID, Role: "worker", Harness: "sdk",
			OwnerId: t14OwnerID, NodeId: t14NodeID, InstanceId: "inst-" + workerID, RunEpoch: 1,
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
		t.Fatalf("l20x-2 StartAgent 失败: %v", err)
	}
	// StartAgent 完成后 Agent 已处于 RUNTIME_STATE_WAITING，可直接投递 require_permission 触发真实原生权限弹窗 -> 跨 SOCKS5 LeafNode 上报 card.open 至 cs8000d Hub！
	if err := node1.Runtime.Runner.EnqueueEvent(ctx, workerID, &nervv1.DeliveryFrame{
		FrameVersion:   "v1",
		AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_OWNER,
		From:           "t14-coordinator",
		OwnerId:        t14OwnerID,
		Trust:          "same_owner_open",
		Payload:        []byte("require_permission:" + reqID),
	}); err != nil {
		t.Fatalf("l20x-2 EnqueueEvent(require_permission) 失败: %v", err)
	}
	fmt.Printf("T14_MARKER:PERM_TRIGGERED:%s\n", reqID)

	// 等待 cs8000d Hub 经 nervctl device sign 签署并跨机下发 card.decided -> l20x-2 执行完毕并关闭回合
	permDone := false
	permDL := time.Now().Add(45 * time.Second)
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
		t.Fatalf("l20x-2 等待跨机权限审批闭环超时: explain=%+v", exp)
	}
	fmt.Printf("T14_MARKER:PERM_APPLIED:%s\n", reqID)

	// 2. 启动受管 SDK Worker 并进入 wait_steer 活跃回合，等待 cs8000d Hub 发来跨机 Emergency STOP
	stopWorkerID := "ag-l20x2-stop"
	_, _, err = node1.Runtime.Runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: t14AuthID, SubjectId: t14OwnerID, TargetScope: t14AuthID + "/swarm/sw-t14", OpId: "op-start-" + stopWorkerID,
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: stopWorkerID, SwarmId: "sw-t14", Name: stopWorkerID, Role: "worker", Harness: "sdk",
			OwnerId: t14OwnerID, NodeId: t14NodeID, InstanceId: "inst-" + stopWorkerID, RunEpoch: 1,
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
		t.Fatalf("l20x-2 StartAgent(%s) 失败: %v", stopWorkerID, err)
	}
	if err := node1.Runtime.Runner.EnqueueEvent(ctx, stopWorkerID, &nervv1.DeliveryFrame{
		FrameVersion:   "v1",
		AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_OWNER,
		From:           "t14-coordinator",
		OwnerId:        t14OwnerID,
		Trust:          "same_owner_open",
		Payload:        []byte("wait_steer"),
	}); err != nil {
		t.Fatalf("l20x-2 EnqueueEvent(wait_steer) 失败: %v", err)
	}
	fmt.Printf("T14_MARKER:READY_FOR_STOP\n")

	// 轮询 l20x-2 本机 local-state.db 直到收到跨机 Emergency STOP 并推进 stop_epoch >= 1
	var stopEpoch uint64
	stopDL := time.Now().Add(45 * time.Second)
	for time.Now().Before(stopDL) {
		for _, scope := range []string{"global", "node:" + t14NodeID, "swarm:sw-t14", "agent:" + workerID} {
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
		t.Fatal("l20x-2 未在 45s 内收到跨机 Emergency STOP 或未持久化 stop_epoch >= 1")
	}
	t.Logf("l20x-2 收到跨机 Emergency STOP！已落盘 stop_epoch=%d", stopEpoch)

	// 关闭 node1 并以完全相同的 nodeDataDir 重启 l20x-2 Node，验证 stop_epoch 持久存在且零复活！
	_ = node1.Close(context.Background())
	node1 = nil

	node2 := startL20Node()
	defer node2.Close(context.Background())

	var persistedEpoch uint64
	for _, scope := range []string{"global", "node:" + t14NodeID, "swarm:sw-t14", "agent:" + workerID} {
		if st, ok, err := node2.LocalDB.GetStopState(ctx, scope); err == nil && ok && st.StopEpoch >= 1 {
			persistedEpoch = st.StopEpoch
			break
		}
	}
	if persistedEpoch < stopEpoch {
		t.Fatalf("l20x-2 重启后 stop_epoch 丢失: before=%d after=%d", stopEpoch, persistedEpoch)
	}

	// 重启后尝试拉起新 Agent 必须被 STOP 锁 100% 拒绝（零复活）
	_, res, startErr := node2.Runtime.Runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: t14AuthID, SubjectId: t14OwnerID, TargetScope: t14AuthID + "/swarm/sw-t14", OpId: "op-resurrect-attempt",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "ag-ghost-after-stop", SwarmId: "sw-t14", Name: "ghost", Role: "worker", Harness: "sdk",
			OwnerId: t14OwnerID, NodeId: t14NodeID, InstanceId: "inst-ghost", RunEpoch: 1,
			Ownership: nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED, TrustTier: nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN,
		},
		SpawnSpec: spi.SpawnSpec{
			InstanceID: "inst-ghost", RunEpoch: 1, Binary: exe, Mode: "sdk-stdio",
			ExtraEnv: map[string]string{envChaosSDKWorker: "1"},
		},
	})
	if startErr == nil && (res == nil || res.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED) {
		t.Fatalf("严重违例：l20x-2 重启后被 STOP 的节点竟允许复活新 Agent！res=%+v", res)
	}
	fmt.Printf("T14_MARKER:STOP_RESTART_ZERO_RESURRECTION_OK:epoch=%d\n", persistedEpoch)
	t.Logf("l20x-2 跨机 Emergency STOP + 重启零复活 100%% PASS (stop_epoch=%d, start_err=%v)", persistedEpoch, startErr)
}

// TestT14CrossNodeEndToEnd 是 T14 + T15 真实跨机（cs8000d Hub ↔ ssh l20x-2 Worker Node）总编排端到端验收测试。
func TestT14CrossNodeEndToEnd(t *testing.T) {
	runID := fmt.Sprintf("run-%d", time.Now().UTC().Unix())
	localRunDir := filepath.Join("/tmp", "nerv-t14-"+runID)
	remoteRunDir := filepath.Join("/tmp", "nerv-t14-"+runID)
	if err := os.MkdirAll(filepath.Join(localRunDir, "bin"), 0o700); err != nil {
		t.Fatalf("创建本机隔离目录失败: %v", err)
	}

	// 双机 T15 配置基线采集
	beforeLocal := snapshotLocalConfigs(t, "nerv-t14-"+runID)
	beforeRemote := snapshotRemoteConfigs(t, "nerv-t14-"+runID)

	// 无论成败，退出前彻底清理双机临时进程、目录，并校验双机 T15 SHA-256 零变动
	t.Cleanup(func() {
		// 通过远端 python3 精准扫 /proc 清理归属本次 remoteRunDir 的进程并删目录，杜绝 pkill 误杀自身 ssh shell
		cleanupPy := fmt.Sprintf(`import os, signal, shutil
target = %q.encode()
for p in os.listdir("/proc"):
    if p.isdigit() and int(p) != os.getpid():
        try:
            if target in open(f"/proc/{p}/cmdline", "rb").read():
                os.kill(int(p), signal.SIGKILL)
        except Exception:
            pass
shutil.rmtree(%q, ignore_errors=True)
`, remoteRunDir, remoteRunDir)
		cleanupArgs := append(sshBaseArgs(), t14SSHHost, "python3 -c "+shellQuote(cleanupPy))
		_ = exec.Command("ssh", cleanupArgs...).Run()
		// 清理本机临时目录（本机测试进程均已由 hubCmd/Cleanup 回收）
		_ = os.RemoveAll(localRunDir)

		afterLocal := snapshotLocalConfigs(t, "nerv-t14-"+runID)
		assertSnapshotsUnchanged(t, "cs8000d", beforeLocal, afterLocal)
		afterRemote := snapshotRemoteConfigs(t, "nerv-t14-"+runID)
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
