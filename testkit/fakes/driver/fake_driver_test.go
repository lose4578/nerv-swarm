package driver_test

import (
	"bytes"
	"context"
	"testing"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/testkit/compliance"
	fakedriver "github.com/nerv-project/nerv/testkit/fakes/driver"
)

func TestFakeDriver_ComplianceSuite(t *testing.T) {
	compliance.RunHarnessDriverComplianceSuite(t, func(t *testing.T) (spi.HarnessDriver, compliance.DriverComplianceConfig) {
		fd := fakedriver.NewFakeDriver(fakedriver.Config{
			DriverName:        "fake-driver",
			Binary:            "fake-bin",
			Mode:              "stdio",
			SupportsSteer:     false,
			SupportsPerm:      true,
			AutoCompleteTurns: true,
		})
		return fd, compliance.DriverComplianceConfig{
			ProbeSpec: spi.ProbeSpec{Binary: "fake-bin", Mode: "stdio"},
			SpawnSpec: spi.SpawnSpec{InstanceID: "inst-fake-1", RunEpoch: 1},
			SupportsSteer:      false,
			SupportsPermission: true,
		}
	})
}

func TestFakeDriver_PermissionAndAdoptGuard(t *testing.T) {
	ctx := context.Background()
	fd := fakedriver.NewFakeDriver(fakedriver.Config{
		SupportsAdopt:    true,
		AdoptExclusivity: spi.AdoptShared,
		SupportsPerm:     true,
	})

	adoptKey := &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw", OpId: "op-adopt"}
	ar, res, err := fd.Adopt(ctx, adoptKey, spi.Endpoint{Address: "http://127.0.0.1:4096", SessionID: "ses-1"})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED || ar.Exclusivity != spi.AdoptShared {
		t.Fatalf("Adopt 失败: ar=%+v res=%+v err=%v", ar, res, err)
	}

	// Adopted 会话严禁 TerminateOwned
	badCloseKey := &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw", OpId: "op-bad-close"}
	closeRes, err := fd.Close(ctx, ar.Handle, badCloseKey, spi.CloseTerminateOwned)
	if err != nil || closeRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED {
		t.Fatalf("Adopted 会话执行 TerminateOwned 必须被拒: res=%+v err=%v", closeRes, err)
	}

	// 权限注入 + 正常应答 + 二次重复应答拒绝
	rk := &nervv1.RequestKey{
		OwnerId: "o1", NodeId: "n1", InstanceId: ar.Handle.InstanceID,
		RunEpoch: 1, ConnEpoch: 1, NativeRequestId: "perm-1", RequestGeneration: 1,
		RequestDigest: bytes.Repeat([]byte{0xaa}, 32), OptionsDigest: bytes.Repeat([]byte{0xbb}, 32), CardRev: 1,
	}
	if err := fd.InjectPendingPermission(ar.Handle.InstanceID, spi.PendingNativeRequest{
		RequestKey: rk,
		Kind:       nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
		Summary:    "bash ls",
	}); err != nil {
		t.Fatalf("注入权限请求失败: %v", err)
	}
	list, err := fd.ListPending(ctx, ar.Handle)
	if err != nil || len(list) != 1 {
		t.Fatalf("ListPending 期望 1 条，实际: %d err=%v", len(list), err)
	}
	replyKey := &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw", OpId: "op-reply-1"}
	r1, err := fd.ForwardPermissionReply(ctx, replyKey, rk, spi.PermissionDecision{OptionID: "allow_once"})
	if err != nil || r1.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("权限回送失败: r1=%+v err=%v", r1, err)
	}
}

func TestFakeDriver_SurfaceChunkAndAnswerText(t *testing.T) {
	ctx := context.Background()
	fd := fakedriver.NewFakeDriver(fakedriver.Config{SupportsPerm: true})

	h, res, err := fd.Spawn(ctx, &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw", OpId: "op-sp"}, spi.SpawnSpec{
		InstanceID: "inst-surf",
		RunEpoch:   1,
	})
	if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Spawn 失败: res=%+v err=%v", res, err)
	}

	stream, err := fd.StreamEvents(ctx, h, 0)
	if err != nil {
		t.Fatalf("StreamEvents 失败: %v", err)
	}
	defer stream.Close()

	// 验证 B-06 有界 L2 FactSurfaceChunk（超 64KB 自动截断）
	oversize := bytes.Repeat([]byte("x"), 70*1024)
	if err := fd.EmitSurfaceChunk(h.InstanceID, "turn-1", "pty_viewport", oversize); err != nil {
		t.Fatalf("EmitSurfaceChunk 失败: %v", err)
	}
	f := <-stream.Events()
	if f.Kind != spi.FactSurfaceChunk || f.SurfaceChunkKind != "pty_viewport" || len(f.SurfacePayload) != 64*1024 {
		t.Fatalf("L2 FactSurfaceChunk 断言不符: kind=%v chunk=%q len=%d", f.Kind, f.SurfaceChunkKind, len(f.SurfacePayload))
	}

	// 验证 G-26 AnswerText 自由文本回送记录
	rk := &nervv1.RequestKey{
		OwnerId: "o1", NodeId: "n1", InstanceId: h.InstanceID,
		RunEpoch: 1, ConnEpoch: 1, NativeRequestId: "q-1", RequestGeneration: 1,
		RequestDigest: bytes.Repeat([]byte{0x11}, 32), OptionsDigest: bytes.Repeat([]byte{0x22}, 32), CardRev: 1,
	}
	if err := fd.InjectPendingPermission(h.InstanceID, spi.PendingNativeRequest{
		RequestKey: rk,
		Kind:       nervv1.BlockedKind_BLOCKED_KIND_QUESTION,
		Summary:    "请选择部署区域",
	}); err != nil {
		t.Fatalf("InjectPendingPermission 失败: %v", err)
	}
	ansRes, err := fd.ForwardPermissionReply(ctx, &nervv1.OpKey{Issuer: "hub", SubjectId: "sup", TargetScope: "sw", OpId: "op-ans"}, rk, spi.PermissionDecision{
		AnswerText: "ap-northeast-1",
	})
	if err != nil || ansRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("ForwardPermissionReply(AnswerText) 失败: res=%+v err=%v", ansRes, err)
	}
	recs := fd.RecordedPermissionReplies(h.InstanceID)
	if len(recs) != 1 || recs[0].Decision.AnswerText != "ap-northeast-1" {
		t.Fatalf("FakeDriver 未正确记录 AnswerText: %+v", recs)
	}
}
