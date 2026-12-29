package shared_test

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

func TestFrameReader_NDJSON_2MBAndTooLargeAlignment(t *testing.T) {
	bigPayload := `{"msg":"` + strings.Repeat("A", 2*1024*1024) + `"}`
	normalPayload := `{"msg":"after_oversize_ok"}`

	// 1. 2MB 大帧正常读取（无 64KB 截断）
	r := shared.NewFrameReader(strings.NewReader(bigPayload+"\n"+normalPayload+"\n"), holderv1.FramingMode_FRAMING_MODE_NDJSON, 4*1024*1024)
	f1, err := r.NextFrame()
	if err != nil {
		t.Fatalf("读取 2MB NDJSON 帧失败: %v", err)
	}
	if len(f1) != len(bigPayload) {
		t.Fatalf("2MB 帧长度不符: got=%d want=%d", len(f1), len(bigPayload))
	}
	f2, err := r.NextFrame()
	if err != nil || string(f2) != normalPayload {
		t.Fatalf("读取后续帧失败: got=%q err=%v", string(f2), err)
	}

	// 2. 超限帧返回 FRAME_TOO_LARGE 且不断帧错位（下一合法帧可完整读出）
	oversized := `{"huge":"` + strings.Repeat("B", 2048) + `"}`
	rSmall := shared.NewFrameReader(strings.NewReader(oversized+"\n"+normalPayload+"\n"), holderv1.FramingMode_FRAMING_MODE_NDJSON, 512)
	_, err = rSmall.NextFrame()
	if spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE {
		t.Fatalf("期望 FRAME_TOO_LARGE，实际: %v", err)
	}
	next, err := rSmall.NextFrame()
	if err != nil || string(next) != normalPayload {
		t.Fatalf("超限排空后下一帧错位: got=%q err=%v", string(next), err)
	}
}

func TestFrameReader_ContentLength_AndTooLargeAlignment(t *testing.T) {
	p1 := `{"jsonrpc":"2.0","id":1}`
	pOversize := strings.Repeat("X", 1024)
	p2 := `{"jsonrpc":"2.0","id":2}`

	stream := fmt.Sprintf("Content-Length: %d\r\n\r\n%sContent-Length: %d\r\n\r\n%sContent-Length: %d\r\n\r\n%s",
		len(p1), p1, len(pOversize), pOversize, len(p2), p2)

	r := shared.NewFrameReader(strings.NewReader(stream), holderv1.FramingMode_FRAMING_MODE_CONTENT_LENGTH, 256)
	got1, err := r.NextFrame()
	if err != nil || string(got1) != p1 {
		t.Fatalf("第一帧失败: got=%q err=%v", string(got1), err)
	}
	_, err = r.NextFrame()
	if spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE {
		t.Fatalf("超限帧应返回 FRAME_TOO_LARGE，实际: %v", err)
	}
	got2, err := r.NextFrame()
	if err != nil || string(got2) != p2 {
		t.Fatalf("超限排空后第三帧错位: got=%q err=%v", string(got2), err)
	}
	if _, err := r.NextFrame(); err != io.EOF {
		t.Fatalf("期望 EOF，实际: %v", err)
	}
}

func TestHolderFrameWireRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	in := &holderv1.HolderFrame{
		FrameSeq:   42,
		ControlRev: 3,
		Body: &holderv1.HolderFrame_AttachRequest{
			AttachRequest: &holderv1.AttachRequest{
				InstanceId:         "inst-1",
				ExpectedControlRev: 2,
				LastEventOffset:    99,
			},
		},
	}
	if err := shared.WriteHolderFrame(&buf, in); err != nil {
		t.Fatalf("写入 HolderFrame 失败: %v", err)
	}
	out, err := shared.ReadHolderFrame(&buf, 1024*1024)
	if err != nil {
		t.Fatalf("读取 HolderFrame 失败: %v", err)
	}
	if out.GetFrameSeq() != 42 || out.GetAttachRequest().GetInstanceId() != "inst-1" {
		t.Fatalf("HolderFrame 往返不一致: %+v", out)
	}
}

func TestOpTrackerAndRequestKeyVerification(t *testing.T) {
	tracker := shared.NewOpTracker()
	key := &nervv1.OpKey{Issuer: "hub", SubjectId: "ag-1", TargetScope: "sw-1", OpId: "op-1"}
	d1 := shared.SemanticDigest("submit", []byte("hello"))
	d2 := shared.SemanticDigest("submit", []byte("different"))

	res := shared.NewAcceptedResult(key, nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED, &nervv1.EffectEvidence{EffectRef: "t1"})
	tracker.Record(key, d1, res)

	got, found, err := tracker.CheckOrGet(key, d1)
	if err != nil || !found || got.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("幂等重放失败: found=%v got=%+v err=%v", found, got, err)
	}
	conflict, found, err := tracker.CheckOrGet(key, d2)
	if err != nil || !found || conflict.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
		t.Fatalf("同键异参应触发 IDEMPOTENCY_CONFLICT: got=%+v err=%v", conflict, err)
	}

	opts := []*nervv1.PermissionOption{
		{OptionId: "allow", Label: "Allow", Scope: nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE},
	}
	reqDig, optDig := shared.ComputeRequestKeyDigests([]byte(`{"cmd":"ls"}`), opts)
	if len(reqDig) != sha256.Size || len(optDig) != sha256.Size {
		t.Fatalf("摘要长度非 32 字节")
	}
	rk := &nervv1.RequestKey{
		OwnerId: "o1", NodeId: "n1", InstanceId: "i1", RunEpoch: 1, ConnEpoch: 1,
		NativeRequestId: "r1", RequestGeneration: 1, RequestDigest: reqDig, OptionsDigest: optDig, CardRev: 1,
	}
	if err := shared.VerifyRequestKeyMatch(rk, rk); err != nil {
		t.Fatalf("完全匹配的 RequestKey 应通过校验: %v", err)
	}
	badConn := &nervv1.RequestKey{
		OwnerId: "o1", NodeId: "n1", InstanceId: "i1", RunEpoch: 1, ConnEpoch: 2,
		NativeRequestId: "r1", RequestGeneration: 1, RequestDigest: reqDig, OptionsDigest: optDig, CardRev: 1,
	}
	if err := shared.VerifyRequestKeyMatch(rk, badConn); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
		t.Fatalf("错代 conn_epoch 应被拒绝: %v", err)
	}
}

func TestCapabilityMatrixLoader(t *testing.T) {
	raw := []byte(`{
		"rows": [{
			"binary": "codex",
			"version": "0.180.0",
			"os": "linux/amd64",
			"mode": "app-server",
			"bridge": "none",
			"security_profile": "open",
			"trace_file": "testdata/traces/harnesses/codex/linux-amd64/0.180.0/app-server/test.jsonl",
			"capabilities": {
				"Spawn": {"outcome": "SUPPORTED", "notes": "ok"},
				"Adopt": {"outcome": "UNSUPPORTED", "notes": "no adopt"},
				"FutureCap": {"outcome": "UNVERIFIED", "notes": "not tested"}
			}
		}]
	}`)
	m, err := shared.ParseCapabilityMatrix(raw)
	if err != nil {
		t.Fatalf("解析能力矩阵失败: %v", err)
	}
	ev := m.LookupEvidenceForOS("linux/amd64", "codex", "0.180.0", "app-server", "none", "open")
	if ev == nil || len(ev.GetEntries()) != 3 {
		t.Fatalf("六元组匹配失败: %+v", ev)
	}
	// NEW-P1-03：禁止对 UNVERIFIED 项回退通用轨迹引用
	for _, entry := range ev.GetEntries() {
		if entry.GetCapability() == "FutureCap" && entry.GetEvidenceTraceRef() != "" {
			t.Fatalf("UNVERIFIED 项严禁回退通用轨迹引用: %+v", entry)
		}
	}
	// NEW-P1-03：严格绑定 OS，严禁跨平台匹配
	if miss := m.LookupEvidenceForOS("darwin/arm64", "codex", "0.180.0", "app-server", "none", "open"); miss != nil {
		t.Fatalf("跨 OS 不得匹配: %+v", miss)
	}
	// NEW-P1-03：禁用宽松子串版本匹配（10.180.0 / 0.180.0-beta 不得匹配 0.180.0）
	if miss := m.LookupEvidenceForOS("linux/amd64", "codex", "10.180.0", "app-server", "none", "open"); miss != nil {
		t.Fatalf("宽松子串版本 10.180.0 不得匹配 0.180.0: %+v", miss)
	}
	if miss := m.LookupEvidenceForOS("linux/amd64", "codex", "0.180.0-beta", "app-server", "none", "open"); miss != nil {
		t.Fatalf("预发布版本 0.180.0-beta 不得匹配 0.180.0: %+v", miss)
	}
	if miss := m.LookupEvidenceForOS("linux/amd64", "codex", "0.180.0", "tui", "none", "open"); miss != nil {
		t.Fatalf("严禁跨模式拼装假表，不同 mode 必须返回 nil")
	}

	// 验证真实落盘的 testdata/traces/harnesses/capability-matrix.json 可被直接加载并精确匹配六元组
	realMatrix, err := shared.LoadCapabilityMatrix("../../../testdata/traces/harnesses/capability-matrix.json")
	if err != nil {
		t.Fatalf("加载真实 capability-matrix.json 失败: %v", err)
	}
	codexEv := realMatrix.LookupEvidence("codex", "codex-cli 0.180.0", "app-server", "none", "open")
	if codexEv == nil || len(codexEv.GetEntries()) < 10 {
		t.Fatalf("真实能力矩阵未能匹配 codex/app-server@0.180.0: %+v", codexEv)
	}
	ocEv := realMatrix.LookupEvidence("opencode", "1.1.51", "serve", "none", "open")
	if ocEv == nil || len(ocEv.GetEntries()) < 10 {
		t.Fatalf("真实能力矩阵未能匹配 opencode/serve@1.1.51: %+v", ocEv)
	}
	agyEv := realMatrix.LookupEvidence("antigravity", "1.6.4", "acp", "none", "open")
	if agyEv == nil || len(agyEv.GetEntries()) < 10 {
		t.Fatalf("真实能力矩阵未能匹配 antigravity/acp@1.6.4: %+v", agyEv)
	}
	// not-installed 行不得被已安装版本误匹配
	if miss := realMatrix.LookupEvidence("pi", "1.0.0", "rpc", "none", "open"); miss != nil {
		t.Fatalf("已安装版本 1.0.0 不得匹配 not-installed 行: %+v", miss)
	}
}

func TestFactBroadcaster_BoundedTruncationEmitsGapAndGuaranteesProcExited(t *testing.T) {
	// 1. 积压 320 条事实后发射 FactProcExited，受阻未读订阅流在窗口内 100% 无损送达
	b := shared.NewBoundedFactBroadcaster(1024)
	slow := b.Subscribe(0)
	defer slow.Close()

	for i := 0; i < 320; i++ {
		b.Emit(spi.DriverFact{Kind: spi.FactTurnClosed, TurnID: spi.TurnID("t")})
	}
	b.Emit(spi.DriverFact{Kind: spi.FactProcExited, ExitCode: 137, SignalName: "SIGKILL"})

	var prev spi.EventOffset
	closedCnt := 0
	for {
		f := <-slow.Events()
		if f.Offset <= prev {
			t.Fatalf("偏移未严格单调: prev=%d cur=%d", prev, f.Offset)
		}
		prev = f.Offset
		if f.Kind == spi.FactTurnClosed {
			closedCnt++
		}
		if f.Kind == spi.FactProcExited {
			if closedCnt != 320 || f.Offset != 321 {
				t.Fatalf("窗口内不应丢失事实: closed=%d exitOffset=%d", closedCnt, f.Offset)
			}
			break
		}
	}

	// 2. 极端场景：有限窗口 maxHistory=8 发生截断时，必须先发 FactGap 且绝不丢失 FactProcExited
	small := shared.NewBoundedFactBroadcaster(8)
	// 先产生 1 条并确认已消费（使订阅者进入已初始化状态），随后阻塞不读触发窗口截断
	s2 := small.Subscribe(0)
	defer s2.Close()
	small.Emit(spi.DriverFact{Kind: spi.FactTurnOpened, TurnID: "t0"})
	first := <-s2.Events()
	if first.Offset != 1 {
		t.Fatalf("首条偏移应为 1，实际: %d", first.Offset)
	}
	// 连续灌入 120 条事件迫使 8 容量窗口截断，最后发射 FactProcExited
	for i := 0; i < 120; i++ {
		small.Emit(spi.DriverFact{Kind: spi.FactTurnClosed, TurnID: "t"})
	}
	small.Emit(spi.DriverFact{Kind: spi.FactProcExited, ExitCode: 9})

	sawGap := false
	sawExit := false
	deadline := time.After(3 * time.Second)
	for !sawExit {
		select {
		case f := <-s2.Events():
			if f.Kind == spi.FactGap {
				sawGap = true
			}
			if f.Kind == spi.FactProcExited {
				sawExit = true
			}
		case <-deadline:
			t.Fatalf("窗口截断后等待 FactGap/FactProcExited 超时: sawGap=%v sawExit=%v", sawGap, sawExit)
		}
	}
	if !sawGap {
		t.Fatal("慢订阅者落出有限历史窗口时必须显式发射 FactGap")
	}
}
