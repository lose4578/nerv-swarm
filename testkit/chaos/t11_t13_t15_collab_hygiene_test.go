package chaos_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nerv-project/nerv/internal/app"
	"github.com/nerv-project/nerv/internal/collab"
	"github.com/nerv-project/nerv/internal/mesh"
	"github.com/nerv-project/nerv/internal/platform/localstore"
	"github.com/nerv-project/nerv/internal/runtime"
	"github.com/nerv-project/nerv/internal/runtime/interlock"
	"github.com/nerv-project/nerv/internal/runtime/mcp"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestChaosT11_ManagedGitUpdateRefCAS4SingleVarAndArtifactReachabilityGate 验证 Doc 05 T11：
// 1. 真实临时 git 仓库：Swarm B 推进 refs/heads/nerv/main H0->H1(T1, epoch=2) 后，4 项单变量负测（仅改旧 epoch / 旧 expected_head / 错 tree_digest / 缺验证回执）100% 各自独立被拒；
// 2. 非受管目标租约诚实返回 AdvisoryOnly=true；
// 3. Artifact 字节未落地前 on_artifact 点火次数严格 == 0；PutArtifact 字节落地并 SHA-256 验真后精确点火 1 次，重启零双火；
// 4. on_stall 显式排除 BLOCKED(awaiting_human)。
func TestChaosT11_ManagedGitUpdateRefCAS4SingleVarAndArtifactReachabilityGate(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	curTime := time.Date(2026, 12, 26, 18, 0, 0, 0, time.UTC)

	tr := startRealNATS(t, mesh.Config{
		Role: mesh.RoleStandalone, NodeID: "node-t11", OwnerID: "owner-alice", AuthorityID: "hub-t11",
		StoreDir: filepath.Join(dir, "nats"),
	})
	ls, anchor := openChaosLocalState(t, filepath.Join(dir, "ls"), collab.LocalStateMigrations())
	proj, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{
		Path: filepath.Join(dir, "projection.db"), Migrations: collab.ProjectionMigrations(),
	})
	if err != nil {
		t.Fatalf("OpenProjection 失败: %v", err)
	}
	defer proj.Close()

	eng, err := collab.NewEngine(collab.Config{
		AuthorityID:  "hub-t11",
		LocalNodeID:  "node-t11",
		AuthorityLog: tr.AuthorityLog(),
		LocalState:   ls,
		Projection:   proj,
		ArtifactDir:  filepath.Join(dir, "artifacts"),
		Now:          func() time.Time { return curTime },
	})
	if err != nil {
		t.Fatalf("NewEngine 失败: %v", err)
	}

	// 初始化真实 git 仓库并构造 H0 -> H1 -> H2 三个真实提交
	repoDir := filepath.Join(dir, "repo")
	_ = os.MkdirAll(repoDir, 0o755)
	mustGit(t, repoDir, "init", "-b", "main")
	mustGit(t, repoDir, "config", "user.email", "chaos@nerv.local")
	mustGit(t, repoDir, "config", "user.name", "nerv-chaos")
	_ = os.WriteFile(filepath.Join(repoDir, "main.go"), []byte("package main // v0\n"), 0o644)
	mustGit(t, repoDir, "add", "main.go")
	mustGit(t, repoDir, "commit", "-m", "v0")
	h0 := mustGit(t, repoDir, "rev-parse", "HEAD")

	_ = os.WriteFile(filepath.Join(repoDir, "main.go"), []byte("package main // v1\n"), 0o644)
	mustGit(t, repoDir, "add", "main.go")
	mustGit(t, repoDir, "commit", "-m", "v1")
	h1 := mustGit(t, repoDir, "rev-parse", "HEAD")
	t1 := mustGit(t, repoDir, "rev-parse", h1+"^{tree}")

	_ = os.WriteFile(filepath.Join(repoDir, "main.go"), []byte("package main // v2\n"), 0o644)
	mustGit(t, repoDir, "add", "main.go")
	mustGit(t, repoDir, "commit", "-m", "v2")
	h2 := mustGit(t, repoDir, "rev-parse", "HEAD")
	t2 := mustGit(t, repoDir, "rev-parse", h2+"^{tree}")

	mustGit(t, repoDir, "update-ref", "refs/heads/nerv/main", h0)
	eng.RegisterRepo("repo-managed", repoDir)

	verifyRef := &nervv1.EventRef{
		StreamKey:   &nervv1.StreamKey{AuthorityId: "hub-t11", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-b", HomeEpoch: 1},
		Seq:         9,
		EventDigest: bytes.Repeat([]byte{0x33}, 32),
	}

	// Swarm A 先拿租约 epoch=1 并释放；Swarm B 拿租约 epoch=2 并合法推进 H0 -> H1
	lease1, rL1, err := eng.OperateLease(ctx, &nervv1.OperateLeaseRequest{
		OpKey: &nervv1.OpKey{Issuer: "hub-t11", SubjectId: "swarm-a", TargetScope: "repo-managed", OpId: "op-l1"},
		Action: nervv1.LeaseAction_LEASE_ACTION_ACQUIRE, RepoId: "repo-managed", TargetRef: "refs/heads/nerv/main",
	})
	if err != nil || rL1.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED || lease1.GetAdvisoryOnly() {
		t.Fatalf("获取受管租约 epoch=1 失败: lease=%+v res=%+v err=%v", lease1, rL1, err)
	}
	_, _, _ = eng.OperateLease(ctx, &nervv1.OperateLeaseRequest{
		OpKey: &nervv1.OpKey{Issuer: "hub-t11", SubjectId: "swarm-a", TargetScope: "repo-managed", OpId: "op-l1-rel"},
		Action: nervv1.LeaseAction_LEASE_ACTION_RELEASE, RepoId: "repo-managed", TargetRef: "refs/heads/nerv/main",
		GrantEpoch: lease1.GetGrantEpoch(),
	})

	lease2, rL2, err := eng.OperateLease(ctx, &nervv1.OperateLeaseRequest{
		OpKey: &nervv1.OpKey{Issuer: "hub-t11", SubjectId: "swarm-b", TargetScope: "repo-managed", OpId: "op-l2"},
		Action: nervv1.LeaseAction_LEASE_ACTION_ACQUIRE, RepoId: "repo-managed", TargetRef: "refs/heads/nerv/main",
	})
	if err != nil || rL2.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED || lease2.GetGrantEpoch() <= lease1.GetGrantEpoch() {
		t.Fatalf("Swarm B 获取租约 epoch=2 失败: lease=%+v res=%+v err=%v", lease2, rL2, err)
	}
	pubH1, err := eng.PublishRef(ctx, &nervv1.PublishRefRequest{
		Key:             &nervv1.OpKey{Issuer: "hub-t11", SubjectId: "swarm-b", TargetScope: "repo-managed", OpId: "op-pub-h1"},
		RepoId:          "repo-managed",
		TargetRef:       "refs/heads/nerv/main",
		ExpectedHead:    h0,
		NewCommit:       h1,
		TreeDigest:      t1,
		GrantEpoch:      lease2.GetGrantEpoch(),
		VerificationRef: verifyRef,
	})
	if err != nil || pubH1.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Swarm B 推进 H0->H1 失败: res=%+v err=%v", pubH1, err)
	}
	if got := mustGit(t, repoDir, "rev-parse", "refs/heads/nerv/main"); got != h1 {
		t.Fatalf("refs/heads/nerv/main 应推进至 H1(%s)，实际 %s", h1, got)
	}

	// 4 项严格单变量负测（其余 3 个参数全部合法有效！）
	singleVarCases := []struct {
		name     string
		req      *nervv1.PublishRefRequest
		wantCode nervv1.ErrorCode
	}{
		{
			name: "仅改旧grant_epoch",
			req: &nervv1.PublishRefRequest{
				Key: &nervv1.OpKey{Issuer: "hub-t11", SubjectId: "swarm-a", TargetScope: "repo-managed", OpId: "neg-epoch"},
				RepoId: "repo-managed", TargetRef: "refs/heads/nerv/main",
				ExpectedHead: h1, NewCommit: h2, TreeDigest: t2, GrantEpoch: lease1.GetGrantEpoch(), VerificationRef: verifyRef,
			},
			wantCode: nervv1.ErrorCode_ERROR_CODE_GRANT_EPOCH_STALE,
		},
		{
			name: "仅改旧基线expected_head(H0)",
			req: &nervv1.PublishRefRequest{
				Key: &nervv1.OpKey{Issuer: "hub-t11", SubjectId: "swarm-b", TargetScope: "repo-managed", OpId: "neg-head"},
				RepoId: "repo-managed", TargetRef: "refs/heads/nerv/main",
				ExpectedHead: h0, NewCommit: h2, TreeDigest: t2, GrantEpoch: lease2.GetGrantEpoch(), VerificationRef: verifyRef,
			},
			wantCode: nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
		},
		{
			name: "仅改错误tree_digest",
			req: &nervv1.PublishRefRequest{
				Key: &nervv1.OpKey{Issuer: "hub-t11", SubjectId: "swarm-b", TargetScope: "repo-managed", OpId: "neg-tree"},
				RepoId: "repo-managed", TargetRef: "refs/heads/nerv/main",
				ExpectedHead: h1, NewCommit: h2, TreeDigest: t1, GrantEpoch: lease2.GetGrantEpoch(), VerificationRef: verifyRef,
			},
			wantCode: nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
		},
		{
			name: "仅缺失verification_ref",
			req: &nervv1.PublishRefRequest{
				Key: &nervv1.OpKey{Issuer: "hub-t11", SubjectId: "swarm-b", TargetScope: "repo-managed", OpId: "neg-verify"},
				RepoId: "repo-managed", TargetRef: "refs/heads/nerv/main",
				ExpectedHead: h1, NewCommit: h2, TreeDigest: t2, GrantEpoch: lease2.GetGrantEpoch(), VerificationRef: nil,
			},
			wantCode: nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
		},
	}
	for _, tc := range singleVarCases {
		res, err := eng.PublishRef(ctx, tc.req)
		if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED || res.GetErrorCode() != tc.wantCode {
			t.Fatalf("单变量负测 [%s] 期望 REJECTED(%v)，实际 res=%+v err=%v", tc.name, tc.wantCode, res, err)
		}
		if got := mustGit(t, repoDir, "rev-parse", "refs/heads/nerv/main"); got != h1 {
			t.Fatalf("单变量负测 [%s] 后目标 ref 必须仍保持 H1，实际 %s", tc.name, got)
		}
	}

	// 非受管路径诚实标 ADVISORY_ONLY
	advLease, advRes, err := eng.OperateLease(ctx, &nervv1.OperateLeaseRequest{
		OpKey: &nervv1.OpKey{Issuer: "hub-t11", SubjectId: "swarm-b", TargetScope: "unmanaged-path", OpId: "op-adv"},
		Action: nervv1.LeaseAction_LEASE_ACTION_ACQUIRE, RepoId: "unmanaged-path", TargetRef: "refs/heads/main",
	})
	if err != nil || advRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED || !advLease.GetAdvisoryOnly() {
		t.Fatalf("非受管目标必须标 advisory_only=true: lease=%+v res=%+v err=%v", advLease, advRes, err)
	}

	// Artifact 字节可达 on_artifact 点火门禁：未落盘前点火严格 == 0；PutArtifact 后精确点火 1 次；重启后零双火！
	artPayload := []byte("verified-diff-for-h2-tree-" + t2)
	artHash := sha256.Sum256(artPayload)
	artURI, _ := spi.FormatArtifactURI(hex.EncodeToString(artHash[:]))

	if _, err := eng.UpsertRule(ctx, &nervv1.UpsertTriggerRequest{
		OpKey: &nervv1.OpKey{Issuer: "hub-t11", SubjectId: "coord", TargetScope: "hub-t11/swarm/sw-b", OpId: "op-art-rule"},
		Rule: &nervv1.TriggerRule{
			RuleId: "verify-artifact-rule", Kind: nervv1.TriggerKind_TRIGGER_KIND_ON_ARTIFACT, TargetRole: "verifier", Enabled: true,
		},
	}); err != nil {
		t.Fatalf("UpsertRule(on_artifact) 失败: %v", err)
	}

	evWithArt := &nervv1.CanonicalEnvelope{Ref: verifyRef, RefUris: []string{artURI}}
	for i := 0; i < 5; i++ {
		if fires, err := eng.EvaluateOnEvent(ctx, evWithArt); err != nil || len(fires) != 0 {
			t.Fatalf("字节未达前第 %d 次评估点火次数必须为 0，实际 %d err=%v", i+1, len(fires), err)
		}
	}
	if _, _, err := eng.PutArtifact(ctx, &nervv1.PutArtifactRequest{
		OpKey: &nervv1.OpKey{Issuer: "hub-t11", SubjectId: "swarm-b", TargetScope: "artifacts", OpId: "op-put-art"},
		Data:  artPayload,
	}); err != nil {
		t.Fatalf("PutArtifact 失败: %v", err)
	}
	fires, err := eng.EvaluateOnEvent(ctx, evWithArt)
	if err != nil || len(fires) != 1 {
		t.Fatalf("字节落地验真后应精确点火 1 次，实际 %d err=%v", len(fires), err)
	}

	// 重启引擎加载同一 local-state.db，确认已落盘 Fire 零双火！
	_ = ls.Close()
	ls2, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path: filepath.Join(dir, "ls", "local-state.db"), Anchor: anchor, Migrations: collab.LocalStateMigrations(),
	})
	if err != nil {
		t.Fatalf("重启 local-state.db 失败: %v", err)
	}
	defer ls2.Close()
	engRestart, err := collab.NewEngine(collab.Config{
		AuthorityID: "hub-t11", LocalNodeID: "node-t11", AuthorityLog: tr.AuthorityLog(),
		LocalState: ls2, Projection: proj, ArtifactDir: filepath.Join(dir, "artifacts"),
		Now: func() time.Time { return curTime },
	})
	if err != nil {
		t.Fatalf("重启 NewEngine 失败: %v", err)
	}
	_, _ = engRestart.UpsertRule(ctx, &nervv1.UpsertTriggerRequest{
		OpKey: &nervv1.OpKey{Issuer: "hub-t11", SubjectId: "coord", TargetScope: "hub-t11/swarm/sw-b", OpId: "op-art-rule-2"},
		Rule: &nervv1.TriggerRule{
			RuleId: "verify-artifact-rule", Kind: nervv1.TriggerKind_TRIGGER_KIND_ON_ARTIFACT, TargetRole: "verifier", Enabled: true,
		},
	})
	if dupFires, err := engRestart.EvaluateOnEvent(ctx, evWithArt); err != nil || len(dupFires) != 0 {
		t.Fatalf("重启后已落盘 Fire 必须严格零双火，实际 %d err=%v", len(dupFires), err)
	}

	// on_stall 排除 BLOCKED(awaiting_human)
	_, _ = engRestart.UpsertRule(ctx, &nervv1.UpsertTriggerRequest{
		OpKey: &nervv1.OpKey{Issuer: "hub-t11", SubjectId: "coord", TargetScope: "hub-t11/swarm/sw-b", OpId: "op-stall-rule"},
		Rule:  &nervv1.TriggerRule{RuleId: "stall-r", Kind: nervv1.TriggerKind_TRIGGER_KIND_ON_STALL, TargetRole: "monitor", Enabled: true},
	})
	engRestart.UpdateStallInfo("sw-b", collab.AgentStallInfo{LastActivity: curTime.Add(-30 * time.Minute), AwaitingHuman: true, StallThreshold: 5 * time.Minute})
	if f, err := engRestart.EvaluateOnStall(ctx, "sw-b", curTime); err != nil || f != nil {
		t.Fatalf("awaiting_human 期间 on_stall 严禁点火: %+v err=%v", f, err)
	}
	engRestart.UpdateStallInfo("sw-b", collab.AgentStallInfo{LastActivity: curTime.Add(-30 * time.Minute), AwaitingHuman: false, StallThreshold: 5 * time.Minute})
	if f, err := engRestart.EvaluateOnStall(ctx, "sw-b", curTime); err != nil || f == nil {
		t.Fatalf("非 awaiting_human 卡死时 on_stall 应点火: %+v err=%v", f, err)
	}
}

// TestChaosT12_LoopInterlockOpenPresetDualLayerFanoutAndInboxAggregation 验证 Doc 05 T12：
// 1. open 档下 ping<->pong 互相 mentions 死循环自动刹车（M3 扇出预算 + M4 单 Agent 窗口与因果深度限额）；
// 2. 仅正文引文含 "@all" 而 mentions[] 为空 -> 0 唤醒；
// 3. Swarm 剩余扇出额度为 3，两次并发 8 成员广播竞争 -> 实际获准总数严格 <= 3 且按字典序确定性分配、余项 suppressed；
// 4. 跨源唤醒合流与重复超限告警聚合（不淹没 Inbox）。
func TestChaosT12_LoopInterlockOpenPresetDualLayerFanoutAndInboxAggregation(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	now := time.Date(2026, 12, 26, 19, 0, 0, 0, time.UTC)

	tr := startRealNATS(t, mesh.Config{
		Role: mesh.RoleStandalone, NodeID: "node-t12", OwnerID: "owner-alice", AuthorityID: "hub-t12",
		StoreDir: filepath.Join(dir, "nats"),
	})
	ls, _ := openChaosLocalState(t, filepath.Join(dir, "ls"), append(collab.LocalStateMigrations(), runtime.Migrations()...))
	proj, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{
		Path: filepath.Join(dir, "projection.db"), Migrations: collab.ProjectionMigrations(),
	})
	if err != nil {
		t.Fatalf("OpenProjection 失败: %v", err)
	}
	defer proj.Close()

	// 配置 Swarm 扇出预算严格为 3
	eng, err := collab.NewEngine(collab.Config{
		AuthorityID:  "hub-t12",
		LocalNodeID:  "node-t12",
		AuthorityLog: tr.AuthorityLog(),
		LocalState:   ls,
		Projection:   proj,
		FanoutBudget: 3,
		Now:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewEngine 失败: %v", err)
	}

	sk := &nervv1.StreamKey{AuthorityId: "hub-t12", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-fanout", HomeEpoch: 1}
	alice := &nervv1.Principal{Issuer: "hub-t12", SubjectId: "coord", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-alice"}

	// 1. 正文引文含 "@all" 但 explicit_mentions 为空 -> 0 唤醒！
	resQuote, err := eng.Submit(ctx, makeSignedIntent(t, sk, alice, "op-quote-all", collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Body: `请核对文档中提到的 "@all" 语法示例`,
	}, nil))
	if err != nil || resQuote.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("引文消息提交失败: %+v err=%v", resQuote, err)
	}
	scopeRef, _ := spi.FormatScopeRef(sk)
	rQuote, _ := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: scopeRef})
	if len(rQuote.GetMessages()[0].GetResolvedMentions()) != 0 {
		t.Fatalf("正文引文 \"@all\" 必须 0 唤醒，实际 resolved=%v", rQuote.GetMessages()[0].GetResolvedMentions())
	}

	// 2. Swarm 剩余额度 = 3，两次并发 8 成员广播竞争单写定序器 -> 获准总数严格 <= 3 且确定性字典序！
	members := []string{"@m8", "@m3", "@m1", "@m6", "@m2", "@m5", "@m7", "@m4"}
	startGate := make(chan struct{})
	var wg sync.WaitGroup
	for i := 1; i <= 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startGate
			_, _ = eng.Submit(ctx, makeSignedIntent(t, sk, alice, fmt.Sprintf("op-bcast-%d", idx), collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
				Body: fmt.Sprintf("concurrent broadcast %d", idx),
			}, func(e *nervv1.CanonicalEnvelope) {
				e.ExplicitMentions = append([]string(nil), members...)
			}))
		}(i)
	}
	close(startGate)
	wg.Wait()

	msgsResp, err := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: scopeRef, Limit: 20})
	if err != nil {
		t.Fatalf("ReadMessages 失败: %v", err)
	}
	totalGranted := 0
	var firstGranted []string
	for _, m := range msgsResp.GetMessages() {
		if strings.HasPrefix(m.GetBody(), "concurrent broadcast") {
			totalGranted += len(m.GetResolvedMentions())
			if len(m.GetResolvedMentions()) > 0 {
				firstGranted = m.GetResolvedMentions()
			}
		}
	}
	if totalGranted != 3 {
		t.Fatalf("T12 违例：剩余额度=3 遇两次并发 8 成员广播，实际获准总数必须严格为 3（<=3），实际 %d", totalGranted)
	}
	if strings.Join(firstGranted, ",") != "@m1,@m2,@m3" {
		t.Fatalf("获准扇出必须按确定性字典序选中 @m1,@m2,@m3，实际 %v", firstGranted)
	}

	// 3. M4 Layer A 回路联锁：open 档 ping<->pong 死循环与跨源合并计数自动刹车 + 告警聚合防 Inbox 风暴
	lim := interlock.New(interlock.Config{
		Window:              10 * time.Minute,
		MaxWakeupsPerWindow: 4,
		MaxCausalDepth:      3,
		AggregateTTL:        5 * time.Minute,
		Now:                 func() time.Time { return now },
	})
	pingKey := interlock.Key{OwnerID: "owner-alice", NodeID: "node-t12", AgentID: "ping"}

	// 跨源（board + room + steer + self）合流计数，前 4 次放行，第 5..10 次全部熔断并聚合为 1 条带期限告警项！
	allowedCnt, trippedCnt, firstAlertCnt := 0, 0, 0
	for i := 0; i < 10; i++ {
		dec := lim.Allow(pingKey, 1)
		if dec.Allowed {
			allowedCnt++
		} else {
			trippedCnt++
			if dec.AggregatedCount == 1 {
				firstAlertCnt++
			}
		}
	}
	if allowedCnt != 4 || trippedCnt != 6 {
		t.Fatalf("M4 窗口限额(4) 应精确放行 4 拦截 6，实际 allowed=%d tripped=%d", allowedCnt, trippedCnt)
	}
	aggTotal, blockedUntil := lim.AggregatedCount(pingKey)
	if firstAlertCnt != 1 || aggTotal != 6 || blockedUntil.IsZero() {
		t.Fatalf("T12 告警聚合违例：连续 6 次熔断必须聚合为 1 条带期限告警项（agg=6），实际 first=%d agg=%d until=%v", firstAlertCnt, aggTotal, blockedUntil)
	}

	// 因果链深度超过上限（4 > 3）自动熔断乒乓死循环
	pongKey := interlock.Key{OwnerID: "owner-alice", NodeID: "node-t12", AgentID: "pong"}
	depthDec := lim.Allow(pongKey, 4)
	if depthDec.Allowed || depthDec.AggregatedCount != 1 || depthDec.BlockedUntil.IsZero() {
		t.Fatalf("因果链深度超限(4>3) 必须自动刹车并聚合带期限告警: %+v", depthDec)
	}
}

// crashBeforeFlipLog 包装真实 JetStream AuthorityLog，在写入 room.reveal_body 后、写入 ctl.room_round_revealed 前注入崩溃（用于 T13）。
type crashBeforeFlipLog struct {
	spi.AuthorityLog
	mu        sync.Mutex
	crashOnce bool
	crashed   bool
}

func (l *crashBeforeFlipLog) Append(ctx context.Context, stream *nervv1.StreamKey, expectedLastSeq uint64, env *nervv1.CanonicalEnvelope) (*nervv1.EventRef, error) {
	l.mu.Lock()
	if l.crashOnce && !l.crashed && env.GetPayloadType() == collab.PayloadRoomRevealed {
		l.crashed = true
		l.mu.Unlock()
		return nil, errors.New("simulated Hub SIGKILL right before ctl.room_round_revealed atomic flip")
	}
	l.mu.Unlock()
	return l.AuthorityLog.Append(ctx, stream, expectedLastSeq, env)
}

// TestChaosT13_MeetingRoomBlindRoundEscrowAtomicFlipVoidAndGraduation 验证 Doc 05 T13：
// 1. 档位 A（单机 API 零泄）与档位 B（Hub+Node 物理托管零泄，escrow 私有流仅在 Hub、公开扇出流零明文零 salt）；
// 2. 首交即定（新 op_id 返 ALREADY_COMMITTED，原键重放返原回执）、Observer 禁交、兼任投票者主持人未交卷禁早揭；
// 3. 最后一票写完 room.reveal_body 后、尚未写入单条原子翻面事件 ctl.room_round_revealed 时强杀崩溃 -> 零半场揭晓泄露 ->
//    重启后完成原子翻面、三方同步见全量第 1 轮，且删 projection.db 单流确定性重建 100% 一致，揭晓后补交返 ROUND_CLOSED；
// 4. 第 2 轮不足法定人数到点落 VOID（正文永不公开）；
// 5. 重复 promote_to_forum / promote_to_board 幂等去重、归档后读写拒收、外部成员被拒、direct_link_room 限额、论坛禁盲评、moderated 返 UNSUPPORTED_FEATURE、Focus Worker 恒 7 工具。
func TestChaosT13_MeetingRoomBlindRoundEscrowAtomicFlipVoidAndGraduation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dir := t.TempDir()
	curTime := time.Date(2026, 12, 26, 20, 0, 0, 0, time.UTC)

	// 档位 B 真实双进程/双节点拓扑（Hub Home + Node Leaf）验证 escrow 流不镜像外泄
	hubTr := startRealNATS(t, mesh.Config{
		Role:            mesh.RoleHub,
		NodeID:          "hub-t13",
		OwnerID:         "owner-alice",
		AuthorityID:     "hub_t13",
		JetStreamDomain: "hub_t13",
		StoreDir:        filepath.Join(dir, "nats-hub"),
		LeafListenPort:  -1,
		SequencerUser:   "seq_t13",
		SequencerPassword: "pass_t13",
	})
	leafURL := fmt.Sprintf("nats-leaf://seq_t13:pass_t13@127.0.0.1:%d", hubTr.LeafNodePort())
	nodeTr := startRealNATS(t, mesh.Config{
		Role:               mesh.RoleNode,
		NodeID:             "node-t13-worker",
		OwnerID:            "owner-alice",
		AuthorityID:        "node_t13",
		JetStreamDomain:    "leaf_t13",
		HubJetStreamDomain: "hub_t13",
		HubAuthorityID:     "hub_t13",
		StoreDir:           filepath.Join(dir, "nats-node"),
		LeafRemotes:        []mesh.LeafRemoteConfig{{URL: leafURL}},
	})

	ls, _ := openChaosLocalState(t, filepath.Join(dir, "ls"), collab.LocalStateMigrations())
	projPath := filepath.Join(dir, "projection.db")
	proj, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{
		Path: projPath, Migrations: collab.ProjectionMigrations(),
	})
	if err != nil {
		t.Fatalf("OpenProjection 失败: %v", err)
	}
	defer proj.Close()

	crashLog := &crashBeforeFlipLog{AuthorityLog: hubTr.AuthorityLog(), crashOnce: true}
	eng, err := collab.NewEngine(collab.Config{
		AuthorityID:  "hub_t13",
		LocalNodeID:  "hub-t13",
		AuthorityLog: crashLog,
		LocalState:   ls,
		Projection:   proj,
		Now:          func() time.Time { return curTime },
	})
	if err != nil {
		t.Fatalf("NewEngine 失败: %v", err)
	}

	// Focus Worker 工具面恒为静态 7 工具校验
	if len(mcp.ToolsForEndpoint(mcp.PathWorker)) != 7 {
		t.Fatalf("Focus Worker 工具面必须恒为 7，实际 %d", len(mcp.ToolsForEndpoint(mcp.PathWorker)))
	}

	codexP := &nervv1.Principal{Issuer: "hub_t13", SubjectId: "codex-mod", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-alice"}
	ocP := &nervv1.Principal{Issuer: "hub_t13", SubjectId: "opencode-v", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-alice"}
	acpP := &nervv1.Principal{Issuer: "hub_t13", SubjectId: "acp-v", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-alice"}
	obsP := &nervv1.Principal{Issuer: "hub_t13", SubjectId: "observer-1", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-alice"}
	outP := &nervv1.Principal{Issuer: "hub_t13", SubjectId: "outsider-1", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-alice"}

	roomSK := &nervv1.StreamKey{AuthorityId: "hub_t13", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM, ScopeId: "blind-t13", HomeEpoch: 1}
	roomURI, _ := spi.FormatScopeRef(roomSK)

	// 建房
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, codexP, "op-r-create", collab.PayloadRoomCreated, &nervv1.RoomCreatedEvent{
		Config: &nervv1.ScopeConfig{
			Preset:         "room_blind_round",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        "blind-t13",
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_ALL_MEMBERS,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND,
			EscrowEnabled:  true,
			Participants: []*nervv1.RoomParticipant{
				{ParticipantId: "codex-mod", Principal: codexP, Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR},
				{ParticipantId: "opencode-v", Principal: ocP, Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
				{ParticipantId: "acp-v", Principal: acpP, Role: nervv1.RoomRole_ROOM_ROLE_VOTER},
				{ParticipantId: "observer-1", Principal: obsP, Role: nervv1.RoomRole_ROOM_ROLE_OBSERVER},
			},
		},
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("创建 blind_round 失败: %+v err=%v", r, err)
	}

	// 开第 1 轮（允许兼任投票者的主持人交卷后早揭，但交卷前严禁早揭！）
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, codexP, "op-r1-open", collab.PayloadRoomRoundOpened, &nervv1.RoomRoundOpenedEvent{
		Spec: &nervv1.BlindRoundOpenSpec{
			Round:       1,
			PhaseRev:    1,
			Voters:      []string{"codex-mod", "opencode-v", "acp-v"},
			MinQuorum:   2,
			Deadline:    timestamppb.New(curTime.Add(10 * time.Minute)),
			OnShortfall: nervv1.ShortfallPolicy_SHORTFALL_POLICY_VOID,
			EarlyReveal: nervv1.EarlyRevealPolicy_EARLY_REVEAL_POLICY_MODERATOR_AFTER_OWN_COMMIT,
		},
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("开启第 1 轮失败: %+v err=%v", r, err)
	}

	// Observer 禁交盲稿
	if r, _ := eng.Submit(ctx, makeSignedIntent(t, roomSK, obsP, "op-obs", collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, Round: 1, Body: "obs illegal",
	}, nil)); r.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("Observer 提交盲稿必须被拒 AUTH_DENIED: %+v", r)
	}

	// opencode-v 先提交盲稿，检查全路径零明文泄露！
	secretOC := "TOP_SECRET_BLIND_DRAFT_OPENCODE_8848"
	ocIntent := makeSignedIntent(t, roomSK, ocP, "op-r1-oc", collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, Round: 1, Body: secretOC,
	}, nil)
	resOC, err := eng.Submit(ctx, ocIntent)
	if err != nil || resOC.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("opencode-v 交稿失败: %+v err=%v", resOC, err)
	}

	// 兼任投票者的主持人 codex-mod 未交卷前尝试早揭 -> 必拒 EARLY_REVEAL_DENIED！
	if rEarly, _ := eng.Submit(ctx, makeSignedIntent(t, roomSK, codexP, "op-early-deny", collab.PayloadRoomRevealReq, &nervv1.ControlRoomRequest{
		RoomScopeRef: roomURI, Action: nervv1.RoomControlAction_ROOM_CONTROL_ACTION_REVEAL_ROUND, Round: 1,
	}, nil)); rEarly.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_EARLY_REVEAL_DENIED {
		t.Fatalf("兼任投票者的主持人未交卷早揭必须返 EARLY_REVEAL_DENIED，实际 %+v", rEarly)
	}

	// 首交即定：opencode-v 用新键再交返 ALREADY_COMMITTED；原键同文重放返原回执
	if rDup, _ := eng.Submit(ctx, makeSignedIntent(t, roomSK, ocP, "op-r1-oc-2", collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, Round: 1, Body: "revised",
	}, nil)); rDup.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_ALREADY_COMMITTED {
		t.Fatalf("首交即定再交必须返 ALREADY_COMMITTED: %+v", rDup)
	}
	if rRep, _ := eng.Submit(ctx, ocIntent); rRep.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED ||
		rRep.GetReceipt().GetEventRef().GetSeq() != resOC.GetReceipt().GetEventRef().GetSeq() {
		t.Fatalf("原键同文重放应返回原回执: %+v", rRep)
	}

	// 揭晓前全路径零明文泄露检测：ReadMessages / FTS5 / 公开扇出流原始载荷 / Node 本地 JetStream 零 escrow 流！
	if rmPre, _ := eng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: roomURI}); len(rmPre.GetMessages()) != 0 {
		t.Fatalf("揭晓前 ReadMessages 必须为 0 条，实际 %d", len(rmPre.GetMessages()))
	}
	if hits, _ := proj.SearchFTS(ctx, "OPENCODE", 10); len(hits) != 0 {
		t.Fatalf("揭晓前 FTS5 严禁泄漏盲稿: %+v", hits)
	}
	pubEvs, _ := hubTr.AuthorityLog().Read(ctx, roomSK, 0, 100)
	for _, ev := range pubEvs {
		if bytes.Contains(ev.GetPayload(), []byte(secretOC)) {
			t.Fatal("T13 违例：揭晓前公开扇出流包含盲稿明文！")
		}
		if ev.GetPayloadType() == collab.PayloadRoomCommit {
			var cm nervv1.RoomCommitEvent
			_ = proto.Unmarshal(ev.GetPayload(), &cm)
			if len(cm.GetCommitment()) != 32 {
				t.Fatalf("room.commit 必须包含 32 字节加盐 SHA-256 承诺: %+v", &cm)
			}
		}
	}
	// 验证 Node 侧本地域 JetStream 没有任何 escrow 私有流！
	escrowName := mesh.StreamNameForKey(roomSK, true)
	if _, err := nodeTr.SequencerJetStream().Stream(ctx, escrowName); err == nil {
		t.Fatalf("T13 档位 B 违例：Node 侧本地 JetStream 绝不可存在 Home 私有 escrow 流 %s", escrowName)
	}

	// codex-mod 交稿（2/3），随后 acp-v 交第 3 票触发两步揭晓 -> 故意在写完 room.reveal_body、写 ctl.room_round_revealed 前强杀崩溃！
	if r, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, codexP, "op-r1-codex", collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, Round: 1, Body: "CODEX_PROPOSAL_方案一",
	}, nil)); err != nil || r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("codex-mod 交稿失败: %+v err=%v", r, err)
	}
	_, crashErr := eng.Submit(ctx, makeSignedIntent(t, roomSK, acpP, "op-r1-acp", collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, Round: 1, Body: "ACP_PROPOSAL_方案三",
	}, nil))
	if crashErr == nil {
		t.Fatal("预期最后一票在原子翻面事件前触发模拟崩溃错误")
	}

	// 零半场揭晓验证：即使公开流已落盘 room.reveal_body，但在 ctl.room_round_revealed 写入前重建投影，所有参会者可见明文必须严格为 0！
	engHalf, err := collab.NewEngine(collab.Config{
		AuthorityID: "hub_t13", LocalNodeID: "hub-t13", AuthorityLog: hubTr.AuthorityLog(),
		LocalState: ls, Projection: proj, Now: func() time.Time { return curTime },
	})
	if err != nil {
		t.Fatalf("半场检验 NewEngine 失败: %v", err)
	}
	if err := engHalf.RebuildProjection(ctx, []*nervv1.StreamKey{roomSK}); err != nil {
		t.Fatalf("半场 RebuildProjection 失败: %v", err)
	}
	if halfMsgs, _ := engHalf.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: roomURI}); len(halfMsgs.GetMessages()) != 0 {
		t.Fatalf("T13 违例：缺少 ctl.room_round_revealed 原子翻面前出现半场揭晓泄露！visible=%d", len(halfMsgs.GetMessages()))
	}
	if halfHits, _ := proj.SearchFTS(ctx, "方案一", 10); len(halfHits) != 0 {
		t.Fatalf("T13 违例：缺少原子翻面前 FTS5 出现半场揭晓泄露！hits=%+v", halfHits)
	}

	// 重启后恢复流并补发原子翻面（经主持人早揭/重放补齐 ctl.room_round_revealed）-> 三方同步见全部 3 条第 1 轮盲稿！
	if err := engHalf.RecoverStream(ctx, roomSK, nil); err != nil {
		t.Fatalf("崩溃后 RecoverStream 失败: %v", err)
	}
	revRes, err := engHalf.Submit(ctx, makeSignedIntent(t, roomSK, codexP, "op-r1-complete-flip", collab.PayloadRoomRevealReq, &nervv1.ControlRoomRequest{
		RoomScopeRef: roomURI, Action: nervv1.RoomControlAction_ROOM_CONTROL_ACTION_REVEAL_ROUND, Round: 1,
	}, nil))
	if err != nil || revRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("重启补齐原子翻面失败: res=%+v err=%v", revRes, err)
	}
	revealedMsgs, err := engHalf.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: roomURI})
	if err != nil || len(revealedMsgs.GetMessages()) != 3 {
		t.Fatalf("原子翻面后应同步可见全部 3 条盲稿，实际 %d err=%v", len(revealedMsgs.GetMessages()), err)
	}

	// 揭晓后再交返 ROUND_CLOSED
	if rLate, _ := engHalf.Submit(ctx, makeSignedIntent(t, roomSK, codexP, "op-r1-late", collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, Round: 1, Body: "too late",
	}, nil)); rLate.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_ROUND_CLOSED {
		t.Fatalf("揭晓后补交必须返 ROUND_CLOSED，实际 %+v", rLate)
	}

	// 外部非受邀者 ResolveRef 拒绝
	if _, err := engHalf.ResolveRef(ctx, outP, revealedMsgs.GetMessages()[0].GetEventUri(), nil); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("非受邀外部成员 ResolveRef 必须返 AUTH_DENIED，实际 %v", err)
	}

	// 第 2 轮不足法定人数到点失败关闭 VOID，正文永不公开！
	_, _ = engHalf.Submit(ctx, makeSignedIntent(t, roomSK, codexP, "op-r2-open", collab.PayloadRoomRoundOpened, &nervv1.RoomRoundOpenedEvent{
		Spec: &nervv1.BlindRoundOpenSpec{
			Round: 2, PhaseRev: 2, Voters: []string{"codex-mod", "opencode-v", "acp-v"}, MinQuorum: 2,
			Deadline: timestamppb.New(curTime.Add(5 * time.Minute)), OnShortfall: nervv1.ShortfallPolicy_SHORTFALL_POLICY_VOID,
		},
	}, nil))
	_, _ = engHalf.Submit(ctx, makeSignedIntent(t, roomSK, codexP, "op-r2-only1", collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, Round: 2, Body: "VOID_SECRET_NEVER_DISCLOSE_999",
	}, nil))
	curTime = curTime.Add(10 * time.Minute)
	voidRefs, err := engHalf.EvaluateBlindRoundDeadlines(ctx)
	if err != nil || len(voidRefs) != 1 {
		t.Fatalf("不足法定人数到点必须落 VOID，实际 %d err=%v", len(voidRefs), err)
	}

	// 删除 projection.db 后单流确定性重建：仍仅见第 1 轮 3 条，VOID 轮永不泄露！
	if err := engHalf.RebuildProjection(ctx, []*nervv1.StreamKey{roomSK}); err != nil {
		t.Fatalf("单流重建失败: %v", err)
	}
	afterReb, _ := engHalf.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: roomURI})
	if len(afterReb.GetMessages()) != 3 {
		t.Fatalf("单流重建后应严格保持 3 条已揭盲稿（VOID 零泄），实际 %d", len(afterReb.GetMessages()))
	}
	if voidHits, _ := proj.SearchFTS(ctx, "VOID_SECRET", 10); len(voidHits) != 0 {
		t.Fatalf("VOID 轮正文严禁出现在 FTS5: %+v", voidHits)
	}

	// 毕业外发 promote_to_forum + promote_to_board 幂等去重 + 论坛禁 blind_commit + 归档后拒写 + moderated 返 UNSUPPORTED_FEATURE
	forumSK := &nervv1.StreamKey{AuthorityId: "hub_t13", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT, ScopeId: "arch", HomeEpoch: 1}
	forumURI, _ := spi.FormatScopeRef(forumSK)
	boardSK := &nervv1.StreamKey{AuthorityId: "hub_t13", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-main", HomeEpoch: 1}
	boardURI, _ := spi.FormatScopeRef(boardSK)

	if rFB, _ := engHalf.Submit(ctx, makeSignedIntent(t, forumSK, codexP, "op-fb", collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, Body: "forbidden forum blind",
	}, nil)); rFB.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE {
		t.Fatalf("论坛必须永久禁止 blind_commit/ROUND_ENTRY: %+v", rFB)
	}

	gradForum := &nervv1.ControlRoomRequest{
		RoomScopeRef: roomURI, Action: nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_FORUM,
		TargetScopeRef: forumURI, SummaryTitle: "盲评共识", SummaryBody: "采用两步原子揭晓",
	}
	if r, _ := engHalf.Submit(ctx, makeSignedIntent(t, roomSK, codexP, "op-gf-1", collab.PayloadRoomRevealReq, gradForum, nil)); r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("首次 promote_to_forum 失败: %+v", r)
	}
	if r, _ := engHalf.Submit(ctx, makeSignedIntent(t, roomSK, codexP, "op-gf-2", collab.PayloadRoomRevealReq, gradForum, nil)); r.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_ALREADY_COMMITTED {
		t.Fatalf("重复 promote_to_forum 必须去重返 ALREADY_COMMITTED: %+v", r)
	}

	gradBoard := &nervv1.ControlRoomRequest{
		RoomScopeRef: roomURI, Action: nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_BOARD,
		TargetScopeRef: boardURI, SummaryTitle: "回帖结论", SummaryBody: "已定稿进入执行",
	}
	if r, _ := engHalf.Submit(ctx, makeSignedIntent(t, roomSK, codexP, "op-gb-1", collab.PayloadRoomRevealReq, gradBoard, nil)); r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("首次 promote_to_board 失败: %+v", r)
	}
	if r, _ := engHalf.Submit(ctx, makeSignedIntent(t, roomSK, codexP, "op-gb-2", collab.PayloadRoomRevealReq, gradBoard, nil)); r.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_ALREADY_COMMITTED {
		t.Fatalf("重复 promote_to_board 必须去重返 ALREADY_COMMITTED: %+v", r)
	}

	// 归档后继续发帖必须被拒
	if r, _ := engHalf.Submit(ctx, makeSignedIntent(t, roomSK, codexP, "op-arch", collab.PayloadRoomRevealReq, &nervv1.ControlRoomRequest{
		RoomScopeRef: roomURI, Action: nervv1.RoomControlAction_ROOM_CONTROL_ACTION_CLOSE,
	}, nil)); r.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("归档 Room 失败: %+v", r)
	}
	if rPostArch, _ := engHalf.Submit(ctx, makeSignedIntent(t, roomSK, codexP, "op-post-arch", collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Body: "after archive",
	}, nil)); rPostArch.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED {
		t.Fatalf("归档后继续写入必须被拒: %+v", rPostArch)
	}

	// Wave 1 moderated 必须返 UNSUPPORTED_FEATURE
	modSK := &nervv1.StreamKey{AuthorityId: "hub_t13", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM, ScopeId: "mod-t13", HomeEpoch: 1}
	if rMod, _ := engHalf.Submit(ctx, makeSignedIntent(t, modSK, codexP, "op-mod-t13", collab.PayloadRoomCreated, &nervv1.RoomCreatedEvent{
		Config: &nervv1.ScopeConfig{Preset: "room_free_floor", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM, ScopeId: "mod-t13", Rhythm: nervv1.RoomRhythm_ROOM_RHYTHM_MODERATED},
	}, nil)); rMod.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE {
		t.Fatalf("moderated 模式必须返 UNSUPPORTED_FEATURE: %+v", rMod)
	}
}

// TestChaosT15_ZeroWrapperConfigDiffGateAndReversibleHooks 验证 Doc 05 T15（零套壳配置差分门禁）：
// 1. 隔离 HOME 预置全部 6 大默认 Harness 全局配置与 Shell 启动文件并计算 SHA-256 基线快照；
// 2. 跑完默认全流程（standalone + nervctl up/swarm start/chat/room start/promote）后校验未授权改动差分严格 == 0；
// 3. 显式 nervctl hooks install 仅追加受管边界块/键且保留原用户配置（重复安装幂等）；
// 4. 模拟遗留中断 .tmp 临时文件后执行 nervctl hooks uninstall（含二次幂等卸载），全部文件 SHA-256 100% 字节级还原基线！
func TestChaosT15_ZeroWrapperConfigDiffGateAndReversibleHooks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	_, cBin := buildChaosBinaries(t)
	homeDir := t.TempDir()

	// 1. 预置 6 大 Harness 全局配置 + Shell 启动文件基线
	seedFiles := map[string]string{
		".claude/settings.json":            "{\n  \"theme\": \"dark\",\n  \"user_custom_hook\": \"keep-me\"\n}\n",
		".codex/config.toml":               "# user codex config\nmodel = \"gpt-5\"\n",
		".antigravity/hooks.json":          "{\n  \"existing\": true\n}\n",
		".config/opencode/opencode.json":   "{\n  \"model\": \"anthropic/claude\"\n}\n",
		".pi/agent/settings.json":          "{\n  \"provider\": \"openai\"\n}\n",
		".dsh/config.toml":                 "# user dsh config\nprofile = \"default\"\n",
		".bashrc":                          "export PATH=\"$HOME/bin:$PATH\"\n",
		".zshrc":                           "autoload -Uz compinit\n",
	}
	for rel, content := range seedFiles {
		full := filepath.Join(homeDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
			t.Fatalf("创建预置目录失败: %v", err)
		}
		if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
			t.Fatalf("写入预置配置失败: %v", err)
		}
	}
	baselineSnap := hashDirSnapshot(t, homeDir)

	// 2. 在独立 DataDir 启动真实 Standalone 并通过真实 cmd/nervctl 跑完默认全流程（HOME 指向隔离 homeDir）
	dataDir := t.TempDir()
	inst, err := app.StartStandalone(ctx, app.CommonFlags{
		DataDir:        dataDir,
		ListenAddr:     "127.0.0.1:0",
		MCPListenAddr:  "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		AuthorityID:    "hub-t15",
		AuthorityName:  "T15 Standalone",
		NodeID:         "node-t15",
		OwnerID:        "owner-alice",
		LocalTrustOnly: true,
	}, nil)
	if err != nil {
		t.Fatalf("StartStandalone 失败: %v", err)
	}
	defer inst.Close(context.Background())

	env := append(os.Environ(), "HOME="+homeDir)
	ep := inst.ListenURL

	if out, errOut, code := runCLI(t, cBin, env, "up", "--endpoint", ep, "--no-spawn", "--json"); code != 0 {
		t.Fatalf("nervctl up 失败: code=%d out=%s err=%s", code, out, errOut)
	}
	swOut, swErr, swCode := runCLI(t, cBin, env, "swarm", "start", "--endpoint", ep, "--title", "T15 Zero Wrapper", "--json")
	if swCode != 0 {
		t.Fatalf("nervctl swarm start 失败: code=%d out=%s err=%s", swCode, swOut, swErr)
	}
	var swParsed struct {
		Swarm struct {
			SwarmID     string `json:"swarm_id"`
			AuthorityID string `json:"authority_id"`
		} `json:"swarm"`
	}
	_ = json.Unmarshal([]byte(swOut), &swParsed)
	scopeRef := fmt.Sprintf("board://%s/%s/1", swParsed.Swarm.AuthorityID, swParsed.Swarm.SwarmID)

	if out, errOut, code := runCLI(t, cBin, env, "chat", scopeRef, "post", "--endpoint", ep, "--body", "t15-zero-diff", "--json"); code != 0 {
		t.Fatalf("nervctl chat post 失败: code=%d out=%s err=%s", code, out, errOut)
	}
	if out, errOut, code := runCLI(t, cBin, env, "chat", scopeRef, "read", "--endpoint", ep, "--json"); code != 0 || !strings.Contains(out, "t15-zero-diff") {
		t.Fatalf("nervctl chat read 失败: code=%d out=%s err=%s", code, out, errOut)
	}
	if out, errOut, code := runCLI(t, cBin, env, "room", "start", "--endpoint", ep, "--rhythm", "blind_round", "--rounds", "2", "--invite", "codex,opencode", "--topic", "t15-topic", "--json"); code != 0 {
		t.Fatalf("nervctl room start 失败: code=%d out=%s err=%s", code, out, errOut)
	}
	if out, errOut, code := runCLI(t, cBin, env, "promote", "--endpoint", ep, "--profile", "local", "--json"); code != 0 {
		t.Fatalf("nervctl promote 失败: code=%d out=%s err=%s", code, out, errOut)
	}

	// 强断言：默认全流程运行后，用户全局配置与 Shell 启动文件差分严格为 0！
	afterDefaultSnap := hashDirSnapshot(t, homeDir)
	if !reflect.DeepEqual(afterDefaultSnap, baselineSnap) {
		t.Fatalf("T15 违例：默认全流程未授权修改了用户全局配置!\nbaseline=%v\nafter   =%v", baselineSnap, afterDefaultSnap)
	}

	// 3. 逐一执行显式 nervctl hooks install <harness>（6 家全覆盖）：仅写受管边界块/键且保留原配置，重复安装幂等
	harnesses := []struct {
		name    string
		relPath string
		keep    string
		marker  string
	}{
		{"claude", ".claude/settings.json", "user_custom_hook", "nerv_managed_hook"},
		{"codex", ".codex/config.toml", `model = "gpt-5"`, "nerv-managed-hook:codex:begin"},
		{"antigravity", ".antigravity/hooks.json", `"existing"`, "nerv_managed_hook"},
		{"opencode", ".config/opencode/opencode.json", `"anthropic/claude"`, "nerv_managed_hook"},
		{"pi", ".pi/agent/settings.json", `"openai"`, "nerv_managed_hook"},
		{"dsh", ".dsh/config.toml", `profile = "default"`, "nerv-managed-hook:dsh:begin"},
	}

	for _, h := range harnesses {
		out1, err1, code1 := runCLI(t, cBin, env, "hooks", "install", h.name, "--home", homeDir, "--json")
		if code1 != 0 || !strings.Contains(out1, `"changed": true`) && !strings.Contains(out1, `"changed":true`) {
			t.Fatalf("hooks install %s 失败: code=%d out=%s err=%s", h.name, code1, out1, err1)
		}
		raw, err := os.ReadFile(filepath.Join(homeDir, filepath.FromSlash(h.relPath)))
		if err != nil {
			t.Fatalf("读取安装后配置 %s 失败: %v", h.relPath, err)
		}
		if !strings.Contains(string(raw), h.keep) || !strings.Contains(string(raw), h.marker) {
			t.Fatalf("hooks install %s 未保留原有配置或缺少受管块标记:\n%s", h.name, string(raw))
		}
		// 重复安装幂等（changed=false）
		out2, err2, code2 := runCLI(t, cBin, env, "hooks", "install", h.name, "--home", homeDir, "--json")
		if code2 != 0 || !strings.Contains(out2, `"changed": false`) && !strings.Contains(out2, `"changed":false`) {
			t.Fatalf("重复 hooks install %s 必须幂等 changed=false: code=%d out=%s err=%s", h.name, code2, out2, err2)
		}

		// 模拟安装/卸载中途遗留临时文件（对齐 cleanupStaleTemps 命名规范），随后执行卸载并验证清理 + 100% 还原
		targetFull := filepath.Join(homeDir, filepath.FromSlash(h.relPath))
		_ = os.WriteFile(targetFull+".nerv-hook.tmp-stale", []byte("partial"), 0o600)

		uOut1, uErr1, uCode1 := runCLI(t, cBin, env, "hooks", "uninstall", h.name, "--home", homeDir, "--json")
		if uCode1 != 0 {
			t.Fatalf("hooks uninstall %s 失败: code=%d out=%s err=%s", h.name, uCode1, uOut1, uErr1)
		}
		// 重复卸载幂等
		uOut2, uErr2, uCode2 := runCLI(t, cBin, env, "hooks", "uninstall", h.name, "--home", homeDir, "--json")
		if uCode2 != 0 || !strings.Contains(uOut2, `"changed": false`) && !strings.Contains(uOut2, `"changed":false`) {
			t.Fatalf("重复 hooks uninstall %s 必须幂等 changed=false: code=%d out=%s err=%s", h.name, uCode2, uOut2, uErr2)
		}
	}

	// 4. 最终核验：全部 6 大 Harness 全局配置 + Shell 启动文件与安装前基线 SHA-256 100% 字节级一致、零残留临时文件！
	afterUninstallSnap := hashDirSnapshot(t, homeDir)
	if !reflect.DeepEqual(afterUninstallSnap, baselineSnap) {
		t.Fatalf("T15 违例：hooks uninstall 后文件快照未 100%% 字节级还原基线!\nbaseline=%v\nafter   =%v", baselineSnap, afterUninstallSnap)
	}
}
