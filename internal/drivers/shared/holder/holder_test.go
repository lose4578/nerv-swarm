package holder_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared/holder"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
)

func opKey(id string) *nervv1.OpKey {
	return &nervv1.OpKey{
		Issuer:      "hub-local",
		SubjectId:   "agent-1",
		TargetScope: "swarm-1",
		OpId:        id,
	}
}

// TestHolder_ProcessGroupCleanup_Sleep300 验证受管进程组与子进程树（sleep 300）观测及清理清零。
func TestHolder_ProcessGroupCleanup_Sleep300(t *testing.T) {
	dir := t.TempDir()
	srv, err := holder.StartServer(holder.ServerConfig{
		UDSPath:  filepath.Join(dir, "holder.sock"),
		StateDir: dir,
		Spec: &holderv1.HolderSpawnSpec{
			InstanceId:  "inst-pg",
			RunEpoch:    1,
			ConnEpoch:   7,
			FramingMode: holderv1.FramingMode_FRAMING_MODE_NDJSON,
			Command:     "sh",
			Args:        []string{"-c", "sleep 300 & sleep 300 & echo '{\"ready\":true}'; wait"},
		},
	})
	if err != nil {
		t.Fatalf("启动 holder 失败: %v", err)
	}
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cli, resp, err := holder.DialAndAttach(ctx, srv.UDSPath(), &holderv1.AttachRequest{
		InstanceId:         "inst-pg",
		ExpectedControlRev: 0,
	})
	if err != nil {
		t.Fatalf("Attach 失败: %v", err)
	}
	defer cli.Close()
	if resp.GetGrantedControlRev() != 1 || resp.GetConnEpoch() != 7 {
		t.Fatalf("控制代或连接代不符: control_rev=%d conn_epoch=%d", resp.GetGrantedControlRev(), resp.GetConnEpoch())
	}

	// 等待子进程打印 ready 确保两个 sleep 300 均已派生
	select {
	case item := <-cli.Events():
		if item.Event == nil || !strings.Contains(string(item.Event.GetPayload()), "ready") {
			t.Fatalf("未收到 ready 帧: %+v", item)
		}
	case <-ctx.Done():
		t.Fatal("等待 ready 帧超时")
	}

	qResp, err := cli.QueryProcessGroup(ctx)
	if err != nil || !qResp.GetObservable() {
		t.Fatalf("QueryProcessGroup 失败: resp=%+v err=%v", qResp, err)
	}
	if len(qResp.GetLiveChildPids()) < 2 {
		t.Fatalf("期望观测到 sh + sleep 300 进程树（>=2），实际: %v", qResp.GetLiveChildPids())
	}

	// 发送进程组级 SIGTERM + SIGKILL 清理，验证存活子进程严格归零
	sigResp, err := cli.SignalProcessGroup(ctx, holderv1.SignalKind_SIGNAL_KIND_SIGTERM, 1000)
	if err != nil || !sigResp.GetAccepted() {
		t.Fatalf("SignalProcessGroup(SIGTERM) 失败: resp=%+v err=%v", sigResp, err)
	}
	if !sigResp.GetAllExited() {
		sigResp, err = cli.SignalProcessGroup(ctx, holderv1.SignalKind_SIGNAL_KIND_SIGKILL, 1000)
		if err != nil || !sigResp.GetAllExited() {
			t.Fatalf("SIGKILL 后仍有残留子进程: %v err=%v", sigResp.GetRemainingChildPids(), err)
		}
	}
	if len(sigResp.GetRemainingChildPids()) != 0 {
		t.Fatalf("进程组清理后残留子进程未归零: %v", sigResp.GetRemainingChildPids())
	}
}

// TestHolder_Large2MBFrameAnd4MBStderrDrain 验证 2MB 单帧无截断读取与 4MB+ stderr 独立排空不死锁。
func TestHolder_Large2MBFrameAnd4MBStderrDrain(t *testing.T) {
	dir := t.TempDir()
	script := `python3 -c '
import sys
sys.stderr.write("E" * (4 * 1024 * 1024 + 65536))
sys.stderr.flush()
sys.stdout.write("{\"blob\":\"" + ("X" * (2 * 1024 * 1024)) + "\"}\n")
sys.stdout.flush()
'`
	srv, err := holder.StartServer(holder.ServerConfig{
		UDSPath:  filepath.Join(dir, "holder.sock"),
		StateDir: dir,
		Spec: &holderv1.HolderSpawnSpec{
			InstanceId:          "inst-big",
			RunEpoch:            1,
			ConnEpoch:           1,
			FramingMode:         holderv1.FramingMode_FRAMING_MODE_NDJSON,
			RingCapacityBytes:   8 * 1024 * 1024,
			StderrCapacityBytes: 512 * 1024,
			MaxFrameBytes:       4 * 1024 * 1024,
			Command:             "sh",
			Args:                []string{"-c", script},
		},
	})
	if err != nil {
		t.Fatalf("启动 holder 失败: %v", err)
	}
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	cli, _, err := holder.DialAndAttach(ctx, srv.UDSPath(), &holderv1.AttachRequest{
		InstanceId:         "inst-big",
		ExpectedControlRev: 0,
	})
	if err != nil {
		t.Fatalf("Attach 失败: %v", err)
	}
	defer cli.Close()

	var gotPayload []byte
	for gotPayload == nil {
		select {
		case item, ok := <-cli.Events():
			if !ok {
				t.Fatal("事件流意外关闭")
			}
			if item.Event != nil {
				gotPayload = item.Event.GetPayload()
			}
		case <-ctx.Done():
			t.Fatal("等待 2MB 帧超时（疑似 4MB stderr 反压死锁）")
		}
	}
	if len(gotPayload) < 2*1024*1024 {
		t.Fatalf("2MB 帧被截断: len=%d", len(gotPayload))
	}

	// 等待子进程退出后核对 4MB+ stderr 已完整排空
	deadline := time.Now().Add(3 * time.Second)
	for srv.StderrDrainedBytes() < 4*1024*1024 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if srv.StderrDrainedBytes() < 4*1024*1024 {
		t.Fatalf("stderr 未完成 4MB+ 排空: drained=%d", srv.StderrDrainedBytes())
	}
}

// TestHolder_ReattachPreemptsControlRevWithoutBumpingConnEpoch 验证单附着抢占递增 control_rev 且绝不递增 conn_epoch，以及上行写日志幂等与 Lookup。
func TestHolder_ReattachPreemptsControlRevWithoutBumpingConnEpoch(t *testing.T) {
	dir := t.TempDir()
	srv, err := holder.StartServer(holder.ServerConfig{
		UDSPath:  filepath.Join(dir, "holder.sock"),
		StateDir: dir,
		Spec: &holderv1.HolderSpawnSpec{
			InstanceId:  "inst-reattach",
			RunEpoch:    3,
			ConnEpoch:   11,
			FramingMode: holderv1.FramingMode_FRAMING_MODE_NDJSON,
			Command:     "cat",
		},
	})
	if err != nil {
		t.Fatalf("启动 holder 失败: %v", err)
	}
	defer func() {
		_, _, _ = holder.SignalTree(srv.ChildPID(), srv.ChildPGID(), holderv1.SignalKind_SIGNAL_KIND_SIGKILL, time.Second)
		_ = srv.Close()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 首次附着：control_rev 0 -> 1，conn_epoch=11
	cli1, resp1, err := holder.DialAndAttach(ctx, srv.UDSPath(), &holderv1.AttachRequest{
		InstanceId:         "inst-reattach",
		ExpectedControlRev: 0,
		CallerId:           "nervd-1",
	})
	if err != nil {
		t.Fatalf("首次 Attach 失败: %v", err)
	}
	if resp1.GetGrantedControlRev() != 1 || resp1.GetConnEpoch() != 11 {
		t.Fatalf("首次附着代次错误: rev=%d conn=%d", resp1.GetGrantedControlRev(), resp1.GetConnEpoch())
	}

	// 写入第一帧并校验 WRITTEN@up_offset、结构化 OpResult(L3 DELIVERED) 及同键同帧幂等重放不双写
	k1 := opKey("up-1")
	p1 := []byte("{\"seq\":1}\n")
	w1, err := cli1.WriteUpstream(ctx, k1, p1)
	if err != nil || w1.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN || w1.GetUpOffset() != 1 {
		t.Fatalf("首次上行写失败: resp=%+v err=%v", w1, err)
	}
	if w1.GetOpResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED ||
		w1.GetOpResult().GetReceipt().GetEvidenceLevel() != nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED ||
		w1.GetOpResult().GetReceipt().GetEffectEvidence().GetHolderUpOffset() != 1 {
		t.Fatalf("WRITTEN 必须返回 L3 DELIVERED OpResult 与 holder_up_offset=1: %+v", w1.GetOpResult())
	}
	w1Dup, err := cli1.WriteUpstream(ctx, k1, p1)
	if err != nil || w1Dup.GetUpOffset() != 1 || w1Dup.GetOpResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("幂等重放应复用原 up_offset=1: resp=%+v err=%v", w1Dup, err)
	}
	// 同 OpKey 不同帧载荷必须明确返回 IDEMPOTENCY_CONFLICT 与 REJECTED，绝不与 UNKNOWN 混淆
	w1Conflict, err := cli1.WriteUpstream(ctx, k1, []byte("{\"seq\":999}\n"))
	if err != nil || w1Conflict.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT ||
		w1Conflict.GetOpResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
		w1Conflict.GetOpResult().GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
		t.Fatalf("同键异帧必须返回 REJECTED(IDEMPOTENCY_CONFLICT)，实际: %+v err=%v", w1Conflict, err)
	}

	// 读取 cat 回显，并 Ack offset=1
	item1 := <-cli1.Events()
	if item1.Event == nil || item1.Event.GetOffset() != 1 {
		t.Fatalf("未收到第 1 条回显帧: %+v", item1)
	}
	ackResp, err := cli1.AckDownstream(ctx, 1)
	if err != nil || !ackResp.GetAccepted() || ackResp.GetEffectiveAckedOffset() != 1 {
		t.Fatalf("AckDownstream 失败: resp=%+v err=%v", ackResp, err)
	}

	// 错代预期附着必须被拒绝，严禁客户端自报强抢
	if _, _, err := holder.DialAndAttach(ctx, srv.UDSPath(), &holderv1.AttachRequest{
		InstanceId:         "inst-reattach",
		ExpectedControlRev: 99,
	}); err == nil {
		t.Fatal("错代 expected_control_rev 应被拒绝")
	}

	// 新 nervd 以正确 expected_control_rev=1 抢占附着 -> control_rev=2，conn_epoch 严格保持 11！
	cli2, resp2, err := holder.DialAndAttach(ctx, srv.UDSPath(), &holderv1.AttachRequest{
		InstanceId:         "inst-reattach",
		ExpectedControlRev: 1,
		LastEventOffset:    1,
		CallerId:           "nervd-2",
	})
	if err != nil {
		t.Fatalf("第二次 Attach 抢占失败: %v", err)
	}
	defer cli2.Close()
	if resp2.GetGrantedControlRev() != 2 || resp2.GetConnEpoch() != 11 {
		t.Fatalf("抢占后代次错误: want rev=2 conn=11, got rev=%d conn=%d", resp2.GetGrantedControlRev(), resp2.GetConnEpoch())
	}

	// 旧连接 cli1 写端必须已失效
	if _, err := cli1.WriteUpstream(ctx, opKey("stale-write"), []byte("{\"stale\":true}\n")); err == nil {
		t.Fatal("旧控制端 cli1 被抢占后写入必须失败")
	}
	_ = cli1.Close()

	// 独立无附着短连接 LookupUpstreamOnce 核查：已写 k1 为 WRITTEN(+L3 OpResult)，未写且旧 control_rev 已失效的 kNever 为 NEVER_SEEN(+REJECTED NOT_FOUND)
	look1, err := holder.LookupUpstreamOnce(ctx, srv.UDSPath(), k1)
	if err != nil || look1.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN || look1.GetUpOffset() != 1 ||
		look1.GetOpResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED ||
		look1.GetOpResult().GetReceipt().GetEvidenceLevel() != nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED {
		t.Fatalf("LookupUpstreamOnce(k1) 失败: resp=%+v err=%v", look1, err)
	}
	sum := sha256.Sum256(p1)
	if string(look1.GetFrameDigest()) != string(sum[:]) {
		t.Fatalf("LookupUpstreamOnce frame_digest 不匹配")
	}

	lookNever, err := holder.LookupUpstreamOnce(ctx, srv.UDSPath(), opKey("never-written"))
	if err != nil || lookNever.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_NEVER_SEEN || !lookNever.GetOldControlRevInvalidated() ||
		lookNever.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND ||
		lookNever.GetOpResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED {
		t.Fatalf("旧控制端失效后未写 op_key 应返回 NEVER_SEEN+REJECTED(NOT_FOUND): resp=%+v err=%v", lookNever, err)
	}
}

// TestHolder_RingEvictionGapNotice 验证环形日志按帧边界淘汰未确认帧时，重连必须显式上报 GapNotice。
func TestHolder_RingEvictionGapNotice(t *testing.T) {
	dir := t.TempDir()
	// 连续输出 40 条每条 ~200B 的完整 JSON 帧，超过 1024B 环容量触发帧边界淘汰
	script := `sh -c 'i=1; while [ $i -le 40 ]; do printf "{\"seq\":%d,\"pad\":\"%0180d\"}\n" "$i" 0; i=$((i+1)); done; sleep 10'`
	srv, err := holder.StartServer(holder.ServerConfig{
		UDSPath:  filepath.Join(dir, "holder.sock"),
		StateDir: dir,
		Spec: &holderv1.HolderSpawnSpec{
			InstanceId:        "inst-gap",
			RunEpoch:          1,
			ConnEpoch:         1,
			FramingMode:       holderv1.FramingMode_FRAMING_MODE_NDJSON,
			RingCapacityBytes: 1024,
			Command:           "sh",
			Args:              []string{"-c", script},
		},
	})
	if err != nil {
		t.Fatalf("启动 holder 失败: %v", err)
	}
	defer func() {
		_, _, _ = holder.SignalTree(srv.ChildPID(), srv.ChildPGID(), holderv1.SignalKind_SIGNAL_KIND_SIGKILL, time.Second)
		_ = srv.Close()
	}()

	// 等待环形日志写满并发生淘汰
	time.Sleep(300 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 从 offset=0 附着：最旧帧早已被淘汰，必须显式收到 GapNotice
	cli, resp, err := holder.DialAndAttach(ctx, srv.UDSPath(), &holderv1.AttachRequest{
		InstanceId:         "inst-gap",
		ExpectedControlRev: 0,
		LastEventOffset:    0,
	})
	if err != nil {
		t.Fatalf("Attach 失败: %v", err)
	}
	defer cli.Close()

	if resp.GetGap() == nil {
		t.Fatalf("期望 AttachResponse 携带 GapNotice，实际为 nil")
	}
	if resp.GetGap().GetFirstAvailableOffset() <= 1 {
		t.Fatalf("GapNotice.FirstAvailableOffset 应 > 1，实际: %+v", resp.GetGap())
	}

	// 同时核查事件流中也推送了 GapNotice
	select {
	case item := <-cli.Events():
		if item.Gap == nil || item.Gap.GetFirstAvailableOffset() != resp.GetGap().GetFirstAvailableOffset() {
			t.Fatalf("事件流首项应为对应 GapNotice，实际: %+v", item)
		}
	case <-ctx.Done():
		t.Fatal("等待 GapNotice 事件超时")
	}
}

type partialFailWriter struct {
	failAfter int
}

func (p *partialFailWriter) Write(b []byte) (int, error) {
	if len(b) > p.failAfter {
		return p.failAfter, errors.New("simulated EPIPE mid-frame")
	}
	return len(b), nil
}

func (p *partialFailWriter) Close() error { return nil }

// TestHolder_PartialWriteIsolation 验证向 stdin 发生部分写导致字节流失步时，立即返回 PARTIAL_STREAM_ISOLATED 并永久阻断后续拼接。
func TestHolder_PartialWriteIsolation(t *testing.T) {
	dir := t.TempDir()
	srv, err := holder.StartServer(holder.ServerConfig{
		UDSPath:             filepath.Join(dir, "holder.sock"),
		StateDir:            dir,
		StdinWriterOverride: &partialFailWriter{failAfter: 5},
		Spec: &holderv1.HolderSpawnSpec{
			InstanceId:  "inst-partial",
			RunEpoch:    1,
			ConnEpoch:   1,
			FramingMode: holderv1.FramingMode_FRAMING_MODE_NDJSON,
			Command:     "sleep",
			Args:        []string{"30"},
		},
	})
	if err != nil {
		t.Fatalf("启动 holder 失败: %v", err)
	}
	defer func() {
		_, _, _ = holder.SignalTree(srv.ChildPID(), srv.ChildPGID(), holderv1.SignalKind_SIGNAL_KIND_SIGKILL, time.Second)
		_ = srv.Close()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cli, _, err := holder.DialAndAttach(ctx, srv.UDSPath(), &holderv1.AttachRequest{
		InstanceId:         "inst-partial",
		ExpectedControlRev: 0,
	})
	if err != nil {
		t.Fatalf("Attach 失败: %v", err)
	}
	defer cli.Close()

	kPartial := opKey("partial-1")
	wResp, err := cli.WriteUpstream(ctx, kPartial, []byte("{\"large_frame\":\"0123456789\"}\n"))
	if err != nil {
		t.Fatalf("WriteUpstream IPC 失败: %v", err)
	}
	if wResp.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_PARTIAL_STREAM_ISOLATED || !wResp.GetStreamIsolated() {
		t.Fatalf("部分写必须触发 PARTIAL_STREAM_ISOLATED: %+v", wResp)
	}

	// 后续任意新帧严禁继续拼接写入
	wNext, err := cli.WriteUpstream(ctx, opKey("after-partial"), []byte("{}\n"))
	if err != nil {
		t.Fatalf("后续写入 IPC 失败: %v", err)
	}
	if wNext.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_PARTIAL_STREAM_ISOLATED || !wNext.GetStreamIsolated() {
		t.Fatalf("隔离后的流必须永久拒绝后续帧拼接: %+v", wNext)
	}

	// LookupUpstream 应持久化记住 PARTIAL_STREAM_ISOLATED
	look, err := holder.LookupUpstreamOnce(ctx, srv.UDSPath(), kPartial)
	if err != nil || look.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_PARTIAL_STREAM_ISOLATED {
		t.Fatalf("LookupUpstream 应返回 PARTIAL_STREAM_ISOLATED: resp=%+v err=%v", look, err)
	}

	// 验证磁盘上确已落盘 upstream.log
	if _, err := os.Stat(filepath.Join(dir, "upstream.log")); err != nil {
		t.Fatalf("upstream.log 未落盘: %v", err)
	}
	_ = fmt.Sprintf("verified %d", look.GetUpOffset())
}

// TestHolder_SetsidEscapedChildAndOrphanGraceSIGTERM 验证 setsid 逃逸子进程可被后代树观测清理，且失联触发 orphan_grace SIGTERM。
func TestHolder_SetsidEscapedChildAndOrphanGraceSIGTERM(t *testing.T) {
	dir := t.TempDir()
	srv, err := holder.StartServer(holder.ServerConfig{
		UDSPath:  filepath.Join(dir, "holder.sock"),
		StateDir: dir,
		Spec: &holderv1.HolderSpawnSpec{
			InstanceId:        "inst-orphan",
			RunEpoch:          1,
			ConnEpoch:         1,
			FramingMode:       holderv1.FramingMode_FRAMING_MODE_NDJSON,
			OrphanGracePolicy: holderv1.OrphanGracePolicy_ORPHAN_GRACE_POLICY_SIGTERM,
			OrphanGraceMs:     150,
			Command:           "python3",
			Args:              []string{"-c", "import subprocess, sys, time; subprocess.Popen(['sleep', '300'], start_new_session=True); print('{\"escaped\":true}', flush=True); time.sleep(300)"},
		},
	})
	if err != nil {
		t.Fatalf("启动 holder 失败: %v", err)
	}
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cli, _, err := holder.DialAndAttach(ctx, srv.UDSPath(), &holderv1.AttachRequest{
		InstanceId:         "inst-orphan",
		ExpectedControlRev: 0,
	})
	if err != nil {
		t.Fatalf("Attach 失败: %v", err)
	}

	select {
	case item := <-cli.Events():
		if item.Event == nil || !strings.Contains(string(item.Event.GetPayload()), "escaped") {
			t.Fatalf("未收到 escaped 帧: %+v", item)
		}
	case <-ctx.Done():
		t.Fatal("等待 escaped 帧超时")
	}

	// 验证 QueryProcessGroup 同时捕获了主进程与经 setsid() 脱离 PGID 的 sleep 300 后代进程
	qResp, err := cli.QueryProcessGroup(ctx)
	if err != nil || !qResp.GetObservable() || len(qResp.GetLiveChildPids()) < 2 {
		t.Fatalf("应通过后代进程树捕获 setsid 逃逸子进程（>=2），实际: %+v err=%v", qResp, err)
	}

	// 主动断连模拟 nervd 崩溃失联，等待 orphan_grace (150ms) 触发 SIGTERM 清树
	_ = cli.Close()
	deadline := time.Now().Add(4 * time.Second)
	for {
		rem, _, _ := holder.InspectProcessTree(srv.ChildPID(), srv.ChildPGID())
		if len(rem) == 0 {
			break
		}
		if time.Now().After(deadline) {
			_, _, _ = holder.SignalTree(srv.ChildPID(), srv.ChildPGID(), holderv1.SignalKind_SIGNAL_KIND_SIGKILL, time.Second)
			t.Fatalf("orphan_grace SIGTERM 超时后仍有残留进程: %v", rem)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestLaunchDetachedHolder_RespectsContextCancelDuringSystemdProbeAndUDSWait 回归验证第 4 轮 P0-05：
// 1. systemd 探测期间若 ctx 被 STOP 取消，LaunchDetachedHolder 绝不得再调用 cmd.Start()；
// 2. cmd.Start() 后等待 UDS 期间若 ctx 被取消，必须强杀已拉起的 holder 进程树并确认零残留。
func TestLaunchDetachedHolder_RespectsContextCancelDuringSystemdProbeAndUDSWait(t *testing.T) {
	// 场景 A：构造慢速且失败的 systemctl 与 systemd-run 模拟 #120 P0-05 精确复现
	fakeBinDir := t.TempDir()
	slowSystemctl := filepath.Join(fakeBinDir, "systemctl")
	fakeSystemdRun := filepath.Join(fakeBinDir, "systemd-run")
	if err := os.WriteFile(slowSystemctl, []byte("#!/bin/sh\nsleep 2\nexit 1\n"), 0o700); err != nil {
		t.Fatalf("写入伪 systemctl 失败: %v", err)
	}
	if err := os.WriteFile(fakeSystemdRun, []byte("#!/bin/sh\nexit 1\n"), 0o700); err != nil {
		t.Fatalf("写入伪 systemd-run 失败: %v", err)
	}
	t.Setenv("PATH", fakeBinDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("DBUS_SESSION_BUS_ADDRESS", "unix:path=/tmp/fake-dbus-for-test")

	markerFile := filepath.Join(t.TempDir(), "should-never-exist.marker")
	fakeHolderA := filepath.Join(t.TempDir(), "fake-holder-a")
	scriptA := fmt.Sprintf("#!/bin/sh\necho started > %q\nsleep 30\n", markerFile)
	if err := os.WriteFile(fakeHolderA, []byte(scriptA), 0o700); err != nil {
		t.Fatalf("写入 fake-holder-a 失败: %v", err)
	}

	stateDirA := t.TempDir()
	ctxA, cancelA := context.WithCancel(context.Background())
	if runtime.GOOS == "linux" {
		go func() {
			time.Sleep(80 * time.Millisecond)
			cancelA()
		}()
	} else {
		// 非 Linux 平台无 systemd-run 慢探测，直接验证已取消上下文绝不调用 cmd.Start()
		cancelA()
	}

	_, err := holder.LaunchDetachedHolder(ctxA, holder.LaunchOptions{
		HolderBinary: fakeHolderA,
		StateDir:     stateDirA,
		Spec: &holderv1.HolderSpawnSpec{
			InstanceId: "p0-05-probe-cancel",
			Command:    "/bin/true",
		},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("探测期间取消 ctx 应返回 context.Canceled，实际: %v", err)
	}
	time.Sleep(150 * time.Millisecond)
	if _, statErr := os.Stat(markerFile); !os.IsNotExist(statErr) {
		t.Fatalf("ctx 取消后绝不允许拉起 holder 进程，但检测到标记文件: %s", markerFile)
	}
	if _, statErr := os.Stat(filepath.Join(stateDirA, "holder-bootstrap.log")); !os.IsNotExist(statErr) {
		t.Fatalf("ctx 取消后不应创建 holder-bootstrap.log")
	}

	// 场景 B：cmd.Start() 已执行但等待 UDS 期间 ctx 被取消，必须立即强杀刚拉起的 holder 进程与子进程树
	pidFile := filepath.Join(t.TempDir(), "holder-b.pid")
	childPidFile := filepath.Join(t.TempDir(), "child-b.pid")
	fakeHolderB := filepath.Join(t.TempDir(), "fake-holder-b")
	scriptB := fmt.Sprintf("#!/bin/sh\necho $$ > %q\nsleep 300 &\necho $! > %q\nwait\n", pidFile, childPidFile)
	if err := os.WriteFile(fakeHolderB, []byte(scriptB), 0o700); err != nil {
		t.Fatalf("写入 fake-holder-b 失败: %v", err)
	}

	stateDirB := t.TempDir()
	ctxB, cancelB := context.WithCancel(context.Background())
	go func() {
		// 等待脚本落盘 PID 后再取消，确保覆盖 cmd.Start() 之后、UDS 就绪之前的取消窗口
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if b, rErr := os.ReadFile(childPidFile); rErr == nil && strings.TrimSpace(string(b)) != "" {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		cancelB()
	}()

	_, err = holder.LaunchDetachedHolder(ctxB, holder.LaunchOptions{
		HolderBinary:   fakeHolderB,
		StateDir:       stateDirB,
		DisableSystemd: true,
		ReadyTimeout:   5 * time.Second,
		Spec: &holderv1.HolderSpawnSpec{
			InstanceId: "p0-05-uds-cancel",
			Command:    "/bin/true",
		},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("等待 UDS 期间取消 ctx 应返回 context.Canceled，实际: %v", err)
	}

	for label, f := range map[string]string{"holder": pidFile, "child": childPidFile} {
		raw, rErr := os.ReadFile(f)
		if rErr != nil {
			t.Fatalf("读取 %s PID 文件失败: %v", label, rErr)
		}
		pid, pErr := strconv.Atoi(strings.TrimSpace(string(raw)))
		if pErr != nil || pid <= 0 {
			t.Fatalf("解析 %s PID 失败: %q (%v)", label, string(raw), pErr)
		}
		if kErr := syscall.Kill(pid, 0); kErr != syscall.ESRCH {
			_ = syscall.Kill(pid, syscall.SIGKILL)
			t.Fatalf("取消后 %s 进程 (pid=%d) 仍存活，未完成补偿清理: err=%v", label, pid, kErr)
		}
	}
}
