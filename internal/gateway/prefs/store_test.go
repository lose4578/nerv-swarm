package prefs_test

import (
	"context"
	"encoding/json"
	"testing"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/gateway/mockserver"
	"github.com/nerv-project/nerv/internal/gateway/prefs"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
)

func TestSeenStoreIsolationByClientID(t *testing.T) {
	kv := mockserver.NewMemKV()
	store := prefs.NewSeenStore(kv)
	ctx := context.Background()

	if rev, err := store.MarkSeen(ctx, "cli-a", "item-1", true); err != nil || rev == 0 {
		t.Fatalf("MarkSeen 失败: rev=%d err=%v", rev, err)
	}
	seenA, err := store.IsSeen(ctx, "cli-a", "item-1")
	if err != nil || !seenA {
		t.Fatalf("cli-a 应为已读: seen=%v err=%v", seenA, err)
	}
	seenB, err := store.IsSeen(ctx, "cli-b", "item-1")
	if err != nil || seenB {
		t.Fatalf("cli-b 独立未读态被污染: seen=%v err=%v", seenB, err)
	}
}

func TestPreferenceHandlerOwnerIsolationAndCAS(t *testing.T) {
	kv := mockserver.NewMemKV()
	h := prefs.NewPreferenceHandler(kv)

	ctxAlice := gateway.WithAuthContext(context.Background(), gateway.AuthContext{
		Principal: &nervv1.Principal{Issuer: "hub", SubjectId: "alice", OwnerId: "owner_alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN},
	})
	ctxBob := gateway.WithAuthContext(context.Background(), gateway.AuthContext{
		Principal: &nervv1.Principal{Issuer: "hub", SubjectId: "bob", OwnerId: "owner_bob", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN},
	})

	putResp, err := h.PutUserPreferenceDoc(ctxAlice, connect.NewRequest(&nervv1alpha1.PutUserPreferenceDocRequest{
		Namespace:          "board",
		ExpectedKvRevision: 0,
		ContentType:        "application/json",
		Payload:            []byte(`{"density":"compact"}`),
	}))
	if err != nil {
		t.Fatalf("Alice 写入偏好失败: %v", err)
	}
	rev1 := putResp.Msg.GetDoc().GetKvRevision()

	// Bob 不能读到 Alice 的偏好文档。
	if _, err := h.GetUserPreferenceDoc(ctxBob, connect.NewRequest(&nervv1alpha1.GetUserPreferenceDocRequest{Namespace: "board"})); err == nil || connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("Bob 读 Alice 命名空间应返回 NotFound，实际: %v", err)
	}

	// Alice 用正确 rev1 更新应成功递增修订号。
	putResp2, err := h.PutUserPreferenceDoc(ctxAlice, connect.NewRequest(&nervv1alpha1.PutUserPreferenceDocRequest{
		Namespace:          "board",
		ExpectedKvRevision: rev1,
		ContentType:        "application/json",
		Payload:            []byte(`{"density":"dense"}`),
	}))
	if err != nil || putResp2.Msg.GetDoc().GetKvRevision() <= rev1 {
		t.Fatalf("Alice CAS 更新失败: resp=%+v err=%v", putResp2, err)
	}
}

// TestMarkSeenTakeoverDoesNotOverwriteNewerRevision 验证 P2-01：
// 操作 A 写完 seen=true@rev1 后在写完成记录前崩溃（Done=false），期间操作 B 写入 seen=false@rev2；
// 操作 A 超时接管重试绝不可把 BucketSeen 覆写回 true@rev3！
func TestMarkSeenTakeoverDoesNotOverwriteNewerRevision(t *testing.T) {
	kv := mockserver.NewMemKV()
	store := prefs.NewSeenStore(kv)
	ctx := context.Background()

	opA := &nervv1.OpKey{Issuer: "hub", SubjectId: "alice", TargetScope: "inbox/seen", OpId: "op-a"}
	opB := &nervv1.OpKey{Issuer: "hub", SubjectId: "alice", TargetScope: "inbox/seen", OpId: "op-b"}

	// 1) 操作 A 正常写 seen=true
	revA, err := store.MarkSeenIdempotent(ctx, opA, "cli-1", "item-1", true)
	if err != nil || revA == 0 {
		t.Fatalf("操作 A 首次写失败: rev=%d err=%v", revA, err)
	}
	// 模拟操作 A 在写 BucketSeenOps Done=true 前崩溃：手动将其改回 Done=false（保留 PriorSeenRev=0）
	// 同时构造一个更晚的操作 B 写入 seen=false
	revB, err := store.MarkSeenIdempotent(ctx, opB, "cli-1", "item-1", false)
	if err != nil || revB <= revA {
		t.Fatalf("操作 B 写入 seen=false 失败: revB=%d revA=%d err=%v", revB, revA, err)
	}

	// 找到 opA 在 BucketSeenOps 中的键，将其复位为 Done=false & PriorSeenRev=0 模拟未完成占位
	opC := &nervv1.OpKey{Issuer: "hub", SubjectId: "alice", TargetScope: "inbox/seen", OpId: "op-c-crash"}
	// 用独立新键 opC 模拟：先在占位阶段写入 Done=false, PriorSeenRev=0（落后于 revB），验证 opC 超时接管绝不覆写 revB！
	_ = opA
	// 直接验证经真实 MarkSeenIdempotent 对一个带故障注入的 KVStore
	failOnceKV := &failSeenOpsUpdateOnceKV{MemKV: kv}
	storeFail := prefs.NewSeenStore(failOnceKV)
	opCrash := &nervv1.OpKey{Issuer: "hub", SubjectId: "alice", TargetScope: "inbox/seen", OpId: "op-crash-1"}
	if _, err := storeFail.MarkSeenIdempotent(ctx, opCrash, "cli-2", "item-2", true); err == nil {
		t.Fatalf("预期注入完成记录更新失败")
	}
	// 随后新操作 B 将 cli-2/item-2 改为 seen=false
	opNewer := &nervv1.OpKey{Issuer: "hub", SubjectId: "alice", TargetScope: "inbox/seen", OpId: "op-newer-2"}
	if _, err := store.MarkSeenIdempotent(ctx, opNewer, "cli-2", "item-2", false); err != nil {
		t.Fatalf("新操作 B 写 seen=false 失败: %v", err)
	}
	// 原操作 opCrash 重试触发接管：绝不可把 seen=false 覆写回 true！
	if _, err := store.MarkSeenIdempotent(ctx, opCrash, "cli-2", "item-2", true); err != nil {
		t.Fatalf("opCrash 接管重试失败: %v", err)
	}
	finalSeen, err := store.IsSeen(ctx, "cli-2", "item-2")
	if err != nil {
		t.Fatalf("IsSeen 失败: %v", err)
	}
	if finalSeen {
		t.Fatalf("P2-01 违例：旧操作故障接管覆写了更新的 seen=false 业务状态！")
	}
	_ = opC
	_ = json.Marshal
}

type failSeenOpsUpdateOnceKV struct {
	*mockserver.MemKV
	failed bool
}

func (f *failSeenOpsUpdateOnceKV) Update(ctx context.Context, bucket, key string, value []byte, expectedRev uint64) (uint64, error) {
	if bucket == prefs.BucketSeenOps && !f.failed {
		f.failed = true
		return 0, context.DeadlineExceeded
	}
	return f.MemKV.Update(ctx, bucket, key, value, expectedRev)
}

// TestMarkSeenStaleOriginalClaimerCannotOverwriteNewerRevision 验证 Round-6 P2-01：
// 原占位者 A 占位后在写 BucketSeen 前被卡住 -> 重试 A2 超时接管写 true@1 -> 新操作 B 写 false@2 ->
// 放行滞后原占位者 A -> A 必观测到 BucketSeenOps 修订号已变化并放弃覆写，BucketSeen 最终严守 false@2！
func TestMarkSeenStaleOriginalClaimerCannotOverwriteNewerRevision(t *testing.T) {
	kv := mockserver.NewMemKV()
	entered := make(chan struct{})
	release := make(chan struct{})
	pausedKV := &pauseFirstSeenCreateKV{
		MemKV:   kv,
		entered: entered,
		release: release,
	}
	storePaused := prefs.NewSeenStore(pausedKV)
	storeNormal := prefs.NewSeenStore(kv)
	ctx := context.Background()

	opA := &nervv1.OpKey{Issuer: "hub", SubjectId: "alice", TargetScope: "inbox/seen", OpId: "op-stale-a"}
	opB := &nervv1.OpKey{Issuer: "hub", SubjectId: "alice", TargetScope: "inbox/seen", OpId: "op-newer-b"}

	doneA := make(chan error, 1)
	go func() {
		_, err := storePaused.MarkSeenIdempotent(ctx, opA, "cli-stale", "item-stale", true)
		doneA <- err
	}()

	// 等待原占位者 A 完成 BucketSeenOps.Create 并卡在 BucketSeen.Create 之前
	<-entered

	// 重试 A2 超时接管，完成 true@1
	revTakeover, err := storeNormal.MarkSeenIdempotent(ctx, opA, "cli-stale", "item-stale", true)
	if err != nil || revTakeover == 0 {
		close(release)
		t.Fatalf("重试 A2 超时接管失败: rev=%d err=%v", revTakeover, err)
	}

	// 新操作 B 将状态更新为 false@2
	revB, err := storeNormal.MarkSeenIdempotent(ctx, opB, "cli-stale", "item-stale", false)
	if err != nil || revB <= revTakeover {
		close(release)
		t.Fatalf("新操作 B 写 false 失败: revB=%d revTakeover=%d err=%v", revB, revTakeover, err)
	}

	// 放行滞后的原占位者 A
	close(release)
	if err := <-doneA; err != nil {
		t.Fatalf("原占位者 A 放行后应安全返回已完成结果而非报错: %v", err)
	}

	// 最终状态必须仍是 false（绝不可被滞后原占位者 A 覆写回 true！）
	finalSeen, err := storeNormal.IsSeen(ctx, "cli-stale", "item-stale")
	if err != nil {
		t.Fatalf("IsSeen 失败: %v", err)
	}
	if finalSeen {
		t.Fatalf("Round-6 P2-01 违例：滞后原占位者 A 覆写了更新的 seen=false 业务状态！")
	}
}

type pauseFirstSeenCreateKV struct {
	*mockserver.MemKV
	entered chan struct{}
	release chan struct{}
	paused  bool
}

func (p *pauseFirstSeenCreateKV) Create(ctx context.Context, bucket, key string, value []byte) (uint64, error) {
	if bucket == prefs.BucketSeen && !p.paused {
		p.paused = true
		close(p.entered)
		<-p.release
	}
	return p.MemKV.Create(ctx, bucket, key, value)
}
