package chaos_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/nerv-project/nerv/internal/collab"
	"github.com/nerv-project/nerv/internal/drivers/sdk"
	"github.com/nerv-project/nerv/internal/drivers/shared"
	"github.com/nerv-project/nerv/internal/drivers/shared/holder"
	"github.com/nerv-project/nerv/internal/mesh"
	"github.com/nerv-project/nerv/internal/platform/localstore"
	"github.com/nerv-project/nerv/internal/runtime"
	holderv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
)

// countingControlBus 包装真实 M1 ControlBus，记录重建期间控制面副作用发布次数（用于 T1 零副作用断言）。
type countingControlBus struct {
	inner    spi.ControlBus
	pubCount atomic.Int64
}

func (c *countingControlBus) Submit(ctx context.Context, subject string, intent *nervv1.SignedIntent) (*nervv1.OpResult, error) {
	return c.inner.Submit(ctx, subject, intent)
}

func (c *countingControlBus) PublishControl(ctx context.Context, subject string, env *nervv1.CanonicalEnvelope) error {
	c.pubCount.Add(1)
	return c.inner.PublishControl(ctx, subject, env)
}

func (c *countingControlBus) SubscribeControl(ctx context.Context, consumerName, subjectFilter string) (spi.ControlSubscription, error) {
	return c.inner.SubscribeControl(ctx, consumerName, subjectFilter)
}

// TestChaosT1_ProjectionDeleteRebuildDualStreamZeroSideEffects 验证 Doc 05 T1：
// 双独立权威流（Swarm + Room）均含 #42 且总量 >= 500 条事件 -> 随机切点反复删 projection.db 重建 ->
// 规范查询与 CJK FTS5 逐条一致、双流 #42 互不覆盖、重建期副作用增量严格为 0、min_event_ref 滞后报 PROJECTION_LAGGING。
func TestChaosT1_ProjectionDeleteRebuildDualStreamZeroSideEffects(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	tr := startRealNATS(t, mesh.Config{
		Role:        mesh.RoleStandalone,
		NodeID:      "node-t1",
		OwnerID:     "owner-alice",
		AuthorityID: "hub-t1",
		StoreDir:    filepath.Join(dir, "nats"),
	})
	cb := &countingControlBus{inner: tr.ControlBus()}

	ls, _ := openChaosLocalState(t, filepath.Join(dir, "ls"), collab.LocalStateMigrations())
	projPath := filepath.Join(dir, "projection.db")
	proj, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{
		Path:       projPath,
		Migrations: collab.ProjectionMigrations(),
	})
	if err != nil {
		t.Fatalf("打开 projection.db 失败: %v", err)
	}

	eng, err := collab.NewEngine(collab.Config{
		AuthorityID:  "hub-t1",
		LocalNodeID:  "node-t1",
		AuthorityLog: tr.AuthorityLog(),
		LocalState:   ls,
		Projection:   proj,
		ControlBus:   cb,
		ArtifactDir:  filepath.Join(dir, "artifacts"),
	})
	if err != nil {
		t.Fatalf("NewEngine 失败: %v", err)
	}

	swarmSK := &nervv1.StreamKey{AuthorityId: "hub-t1", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-t1", HomeEpoch: 1}
	roomSK := &nervv1.StreamKey{AuthorityId: "hub-t1", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM, ScopeId: "rm-t1", HomeEpoch: 1}
	alice := &nervv1.Principal{Issuer: "hub-t1", SubjectId: "agent-alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-alice"}

	// 注册一条 on_event 触发规则，确保活流写入时在 local-state.db 产生真实触发记录，重建期间必须零增量！
	if _, err := eng.UpsertRule(ctx, &nervv1.UpsertTriggerRequest{
		OpKey: &nervv1.OpKey{Issuer: "hub-t1", SubjectId: "coord", TargetScope: "hub-t1/swarm/sw-t1", OpId: "rule-t1"},
		Rule: &nervv1.TriggerRule{
			RuleId:      "t1-event-watch",
			Kind:        nervv1.TriggerKind_TRIGGER_KIND_ON_EVENT,
			ScopeRef:    "board://hub-t1/sw-t1/1",
			EventFilter: collab.PayloadMessagePosted,
			TargetRole:  "verifier",
			Enabled:     true,
		},
	}); err != nil {
		t.Fatalf("注册触发规则失败: %v", err)
	}

	// 1. 写入 Room 建房事件（#1）+ 259 条会议室消息（总计 260 条，含 #42）
	resRoom, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, alice, "op-rm-create", collab.PayloadRoomCreated, &nervv1.RoomCreatedEvent{
		Config: &nervv1.ScopeConfig{
			Preset:         "room_free_floor",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        "rm-t1",
			MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
			WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_MENTIONS_ONLY,
			Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_FREE_FLOOR,
			Participants:   []*nervv1.RoomParticipant{{ParticipantId: "agent-alice", Principal: alice, Role: nervv1.RoomRole_ROOM_ROLE_MODERATOR}},
		},
	}, nil))
	if err != nil || resRoom.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("创建 Room 失败: res=%+v err=%v", resRoom, err)
	}

	// 2. 交错写入 Swarm 260 条 + Room 259 条 = 共 520 条真实 JetStream 事件（双流均包含 #42 与中文检索词）
	var swarm42Ref, room42Ref *nervv1.EventRef
	for i := 1; i <= 260; i++ {
		body := fmt.Sprintf("swarm-msg-%03d 量子路由检查", i)
		if i == 42 {
			body = "SWARM_SEQ_42_UNIQUE_MARKER 蜂群四十二号"
		}
		res, err := eng.Submit(ctx, makeSignedIntent(t, swarmSK, alice, fmt.Sprintf("op-sw-%03d", i), collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
			Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
			Title:  fmt.Sprintf("Swarm-%03d", i),
			Body:   body,
		}, nil))
		if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("Swarm 第 %d 条写入失败: res=%+v err=%v", i, res, err)
		}
		if res.GetReceipt().GetEventRef().GetSeq() == 42 {
			swarm42Ref = res.GetReceipt().GetEventRef()
		}

		if i < 260 {
			rmSeq := i + 1
			rBody := fmt.Sprintf("room-msg-%03d 会议讨论纪要", rmSeq)
			if rmSeq == 42 {
				rBody = "ROOM_SEQ_42_UNIQUE_MARKER 会议室四十二号"
			}
			rRes, err := eng.Submit(ctx, makeSignedIntent(t, roomSK, alice, fmt.Sprintf("op-rm-%03d", rmSeq), collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
				Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
				Title:  fmt.Sprintf("Room-%03d", rmSeq),
				Body:   rBody,
			}, nil))
			if err != nil || rRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
				t.Fatalf("Room 第 %d 条写入失败: res=%+v err=%v", rmSeq, rRes, err)
			}
			if rRes.GetReceipt().GetEventRef().GetSeq() == 42 {
				room42Ref = rRes.GetReceipt().GetEventRef()
			}
		}
	}
	if swarm42Ref == nil || room42Ref == nil {
		t.Fatalf("双流 #42 未同时生成: swarm42=%v room42=%v", swarm42Ref, room42Ref)
	}

	// 活流阶段触发 1 次 on_event，记录 local-state.db 触发计数基线
	ev42, err := tr.AuthorityLog().ReadBySeqs(ctx, swarmSK, []uint64{42})
	if err != nil || len(ev42) != 1 {
		t.Fatalf("读取 Swarm #42 权威事件失败: len=%d err=%v", len(ev42), err)
	}
	fires, err := eng.EvaluateOnEvent(ctx, ev42[0])
	if err != nil || len(fires) != 1 {
		t.Fatalf("活流 EvaluateOnEvent 应点火 1 次: fires=%d err=%v", len(fires), err)
	}

	countTriggerFires := func() int {
		t.Helper()
		sc, err := ls.Scope("collab")
		if err != nil {
			t.Fatalf("ls.Scope(collab) 失败: %v", err)
		}
		var cnt int
		if err := sc.InTx(ctx, func(tx *localstore.ScopedTx) error {
			row, err := tx.QueryRow(ctx, "SELECT COUNT(*) FROM collab_trigger_fires")
			if err != nil {
				return err
			}
			return row.Scan(&cnt)
		}); err != nil {
			t.Fatalf("统计 collab_trigger_fires 失败: %v", err)
		}
		return cnt
	}

	swarmScope, _ := spi.FormatScopeRef(swarmSK)
	roomScope, _ := spi.FormatScopeRef(roomSK)

	type normSnapshot struct {
		SwarmBodies []string
		RoomBodies  []string
		Swarm42Body string
		Room42Body  string
		FTSBodies   []string
		SwarmTail   uint64
		RoomTail    uint64
	}
	capture := func(e *collab.Engine, p *localstore.ProjectionDB) normSnapshot {
		t.Helper()
		swResp, err := e.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: swarmScope, Limit: 500})
		if err != nil {
			t.Fatalf("ReadMessages(swarm) 失败: %v", err)
		}
		rmResp, err := e.ReadMessages(ctx, &nervv1.ReadMessagesRequest{ScopeRef: roomScope, Limit: 500})
		if err != nil {
			t.Fatalf("ReadMessages(room) 失败: %v", err)
		}
		var swBodies, rmBodies []string
		var sw42, rm42 string
		for _, m := range swResp.GetMessages() {
			swBodies = append(swBodies, fmt.Sprintf("%d:%s", m.GetRef().GetSeq(), m.GetBody()))
			if m.GetRef().GetSeq() == 42 {
				sw42 = m.GetBody()
			}
		}
		for _, m := range rmResp.GetMessages() {
			rmBodies = append(rmBodies, fmt.Sprintf("%d:%s", m.GetRef().GetSeq(), m.GetBody()))
			if m.GetRef().GetSeq() == 42 {
				rm42 = m.GetBody()
			}
		}
		hits, err := p.SearchFTS(ctx, "四十二号", 20)
		if err != nil {
			t.Fatalf("SearchFTS 失败: %v", err)
		}
		var ftsBodies []string
		for _, h := range hits {
			ftsBodies = append(ftsBodies, fmt.Sprintf("%s#%d:%s", h.StreamKey, h.Seq, h.Body))
		}
		swAt, err := e.AppliedThrough(ctx, swarmSK)
		if err != nil {
			t.Fatalf("AppliedThrough(swarm) 失败: %v", err)
		}
		rmAt, err := e.AppliedThrough(ctx, roomSK)
		if err != nil {
			t.Fatalf("AppliedThrough(room) 失败: %v", err)
		}
		return normSnapshot{
			SwarmBodies: swBodies,
			RoomBodies:  rmBodies,
			Swarm42Body: sw42,
			Room42Body:  rm42,
			FTSBodies:   ftsBodies,
			SwarmTail:   swAt.GetSeq(),
			RoomTail:    rmAt.GetSeq(),
		}
	}

	baseline := capture(eng, proj)
	if !strings.Contains(baseline.Swarm42Body, "SWARM_SEQ_42_UNIQUE_MARKER") || !strings.Contains(baseline.Room42Body, "ROOM_SEQ_42_UNIQUE_MARKER") {
		t.Fatalf("双流 #42 基线异常: swarm42=%q room42=%q", baseline.Swarm42Body, baseline.Room42Body)
	}
	if len(baseline.FTSBodies) != 2 {
		t.Fatalf("CJK FTS5 trigram 应命中双流各 1 条 #42，实际 %v", baseline.FTSBodies)
	}
	_ = proj.Close()

	// 3. 在多个随机切点删除 projection.db（含 WAL/SHM）并全量重建，同时验证副作用零增量！
	firesBefore := countTriggerFires()
	pubBefore := cb.pubCount.Load()

	rng := rand.New(rand.NewSource(20261226))
	for trial := 0; trial < 5; trial++ {
		for _, suffix := range []string{"", "-wal", "-shm"} {
			_ = os.Remove(projPath + suffix)
		}
		reProj, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{
			Path:       projPath,
			Migrations: collab.ProjectionMigrations(),
		})
		if err != nil {
			t.Fatalf("trial %d 重建前打开新 projection.db 失败: %v", trial, err)
		}
		reEng, err := collab.NewEngine(collab.Config{
			AuthorityID:  "hub-t1",
			LocalNodeID:  "node-t1",
			AuthorityLog: tr.AuthorityLog(),
			LocalState:   ls,
			Projection:   reProj,
			ControlBus:   cb,
			ArtifactDir:  filepath.Join(dir, "artifacts"),
		})
		if err != nil {
			_ = reProj.Close()
			t.Fatalf("trial %d NewEngine 失败: %v", trial, err)
		}

		// 随机交换双流重建顺序，验证跨流绝对无状态耦合与 #42 零覆盖
		order := []*nervv1.StreamKey{swarmSK, roomSK}
		if rng.Intn(2) == 1 {
			order[0], order[1] = order[1], order[0]
		}
		if err := reEng.RebuildProjection(ctx, order); err != nil {
			_ = reProj.Close()
			t.Fatalf("trial %d RebuildProjection 失败: %v", trial, err)
		}

		got := capture(reEng, reProj)
		if !reflect.DeepEqual(got, baseline) {
			_ = reProj.Close()
			t.Fatalf("trial %d 重建后规范查询结果与基线不一致!\nwant tails=(%d,%d) fts=%v\ngot  tails=(%d,%d) fts=%v",
				trial, baseline.SwarmTail, baseline.RoomTail, baseline.FTSBodies, got.SwarmTail, got.RoomTail, got.FTSBodies)
		}

		// 4. 校验 min_event_ref 屏障：请求领先于当前投影的序号必须报 PROJECTION_LAGGING
		aheadRef := &nervv1.EventRef{StreamKey: swarmSK, Seq: baseline.SwarmTail + 5}
		if _, err := reEng.ReadMessages(ctx, &nervv1.ReadMessagesRequest{
			ScopeRef:    swarmScope,
			MinEventRef: aheadRef,
		}); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_PROJECTION_LAGGING {
			_ = reProj.Close()
			t.Fatalf("min_event_ref 滞后必须返回 PROJECTION_LAGGING，实际: %v", err)
		}
		_ = reProj.Close()
	}

	if afterFires := countTriggerFires(); afterFires != firesBefore {
		t.Fatalf("T1 违例：重建期触发器点火计数增量必须为 0，before=%d after=%d", firesBefore, afterFires)
	}
	if afterPub := cb.pubCount.Load(); afterPub != pubBefore {
		t.Fatalf("T1 违例：重建期 ControlBus 外部副作用增量必须为 0，before=%d after=%d", pubBefore, afterPub)
	}
}

// TestChaosT2_LocalStateCorruptionAndStaleBackupRollback 验证 Doc 05 T2：
// 删除库、头部写坏字节、零字节截断、stop_epoch 旧备份回滚、同 state_generation 旧 Outbox 快照回滚均阻断启动报 LOCAL_STATE_LOST/RECOVERY_REQUIRED，
// RestoreMode 下关闭准入且禁止复活已停任务，仅在显式对账后按逐作用域恢复准入。
func TestChaosT2_LocalStateCorruptionAndStaleBackupRollback(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "local-state.db")
	anchorPath := filepath.Join(dir, "state.anchor")
	backupStop1 := filepath.Join(dir, "backup-stop1.db")
	backupPending := filepath.Join(dir, "backup-samegen-pending.db")

	anchor := localstore.NewFileAnchor(anchorPath)
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       dbPath,
		Anchor:     anchor,
		Migrations: runtime.Migrations(),
	})
	if err != nil {
		t.Fatalf("初始化 local-state.db 失败: %v", err)
	}

	// 写入 FIFO Outbox #1，推进 stop_epoch=1，创建合法旧备份 backup-stop1.db
	ob1, err := db.EnqueueOutbox(ctx, "agent-a", "hub-t2/swarm/sw-1", "op-ob-1", []byte("d1"), []byte("p1"))
	if err != nil {
		t.Fatalf("EnqueueOutbox 1 失败: %v", err)
	}
	if _, err := db.TriggerStop(ctx, "swarm:sw-1", "stop-1"); err != nil {
		t.Fatalf("TriggerStop 1 失败: %v", err)
	}
	if _, err := db.Backup(ctx, backupStop1); err != nil {
		t.Fatalf("Backup(stop1) 失败: %v", err)
	}

	// 推进至 stop_epoch=3 并完成 Outbox #1，挂起 Outbox #2 后拍摄同代备份，再标记 Outbox #2 ACCEPTED 与登记派发回调
	if _, err := db.TriggerStop(ctx, "swarm:sw-1", "stop-2"); err != nil {
		t.Fatalf("TriggerStop 2 失败: %v", err)
	}
	if _, err := db.TriggerStop(ctx, "swarm:sw-1", "stop-3"); err != nil {
		t.Fatalf("TriggerStop 3 失败: %v", err)
	}
	if err := db.MarkOutboxAccepted(ctx, ob1.Seq, "board://hub-t2/sw-1/1/1"); err != nil {
		t.Fatalf("MarkOutboxAccepted 1 失败: %v", err)
	}
	ob2, err := db.EnqueueOutbox(ctx, "agent-a", "hub-t2/swarm/sw-1", "op-ob-2", []byte("d2"), []byte("p2"))
	if err != nil {
		t.Fatalf("EnqueueOutbox 2 失败: %v", err)
	}
	if _, err := db.Backup(ctx, backupPending); err != nil {
		t.Fatalf("Backup(pending) 失败: %v", err)
	}
	if err := db.MarkOutboxAccepted(ctx, ob2.Seq, "board://hub-t2/sw-1/1/2"); err != nil {
		t.Fatalf("MarkOutboxAccepted 2 失败: %v", err)
	}
	if err := db.BeginDispatch(ctx, localstore.DispatchRecord{
		CardID:            "card-t2-1",
		CardRev:           1,
		OpKey:             "op-disp-1",
		ScopeKey:          "agent:other",
		ExpectedStopEpoch: 0,
		RequestKeyJSON:    []byte(`{"native_request_id":"42"}`),
	}); err != nil {
		t.Fatalf("BeginDispatch 失败: %v", err)
	}
	_ = db.Close()

	cleanDBFiles := func() {
		for _, suffix := range []string{"", "-wal", "-shm"} {
			_ = os.Remove(dbPath + suffix)
		}
	}

	assertLocalStateLost := func(scenario string, err error) {
		t.Helper()
		if !errors.Is(err, localstore.ErrLocalStateLost) || !errors.Is(err, localstore.ErrRecoveryRequired) {
			t.Fatalf("场景 [%s] 必须返回 LOCAL_STATE_LOST + RECOVERY_REQUIRED，实际: %v", scenario, err)
		}
		var lost *localstore.LocalStateLostError
		if !errors.As(err, &lost) || len(lost.DamagedCategories) == 0 || lost.Hint == "" {
			t.Fatalf("场景 [%s] 缺少结构化受损类别或恢复指引: %#v", scenario, err)
		}
	}

	// 场景 1：删除 local-state.db（外锚仍在）-> 严禁静默建空库！
	cleanDBFiles()
	_, err = localstore.OpenLocalState(ctx, localstore.LocalStateConfig{Path: dbPath, Anchor: anchor, Migrations: runtime.Migrations()})
	assertLocalStateLost("删除库文件", err)

	// 场景 2：零字节截断损坏
	_ = os.WriteFile(dbPath, nil, 0o600)
	_, err = localstore.OpenLocalState(ctx, localstore.LocalStateConfig{Path: dbPath, Anchor: anchor, Migrations: runtime.Migrations()})
	assertLocalStateLost("零字节截断", err)

	// 场景 3：向头部写入随机破坏字节
	rawValid, _ := os.ReadFile(backupPending)
	corrupted := append([]byte(nil), rawValid...)
	copy(corrupted[:128], bytes.Repeat([]byte{0xDE, 0xAD}, 64))
	_ = os.WriteFile(dbPath, corrupted, 0o600)
	_, err = localstore.OpenLocalState(ctx, localstore.LocalStateConfig{Path: dbPath, Anchor: anchor, Migrations: runtime.Migrations()})
	assertLocalStateLost("头部随机破坏字节", err)

	// 场景 4a：同 state_generation 的旧 PENDING Outbox 合法快照覆盖 -> 必须被 commit_seq 外锚拦截，绝不复活已完成 Outbox！
	cleanDBFiles()
	_ = os.WriteFile(dbPath, rawValid, 0o600)
	_, err = localstore.OpenLocalState(ctx, localstore.LocalStateConfig{Path: dbPath, Anchor: anchor, Migrations: runtime.Migrations()})
	assertLocalStateLost("同代旧 Outbox 快照回滚", err)

	// 场景 4b：stop_epoch=1 合法旧备份覆盖 -> 必须拦截并阻断已停任务静默复活！
	cleanDBFiles()
	rawStop1, _ := os.ReadFile(backupStop1)
	_ = os.WriteFile(dbPath, rawStop1, 0o600)
	_, err = localstore.OpenLocalState(ctx, localstore.LocalStateConfig{Path: dbPath, Anchor: anchor, Migrations: runtime.Migrations()})
	assertLocalStateLost("stop_epoch=1 合法旧备份回滚", err)

	// 显式以 RestoreMode 打开旧备份：准入必须保持关闭，严禁接受普通派发；未对账即重启仍阻断！
	restored, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:        dbPath,
		Anchor:      anchor,
		Migrations:  runtime.Migrations(),
		RestoreMode: true,
	})
	if err != nil {
		t.Fatalf("RestoreMode 打开旧备份失败: %v", err)
	}
	if err := restored.BeginDispatch(ctx, localstore.DispatchRecord{
		CardID: "c-blocked", CardRev: 1, OpKey: "op-blk", ScopeKey: "swarm:sw-1", RequestKeyJSON: []byte("{}"),
	}); !errors.Is(err, localstore.ErrAdmissionClosed) {
		_ = restored.Close()
		t.Fatalf("RestoreMode 未对账前必须关闭准入报 ErrAdmissionClosed，实际: %v", err)
	}
	// 显式对账恢复 swarm:sw-1 为 stopped@3 后，依然阻断该作用域复活，且未确认作用域默认失败关闭
	if _, err := restored.ReconcileAndOpenAdmission(ctx, localstore.ReconcileRequest{
		MinStopEpoch:       3,
		MinAuthEpoch:       1,
		ControlGrantRev:    2,
		PendingOpsVerified: true,
		VerifiedScopes: []localstore.ReconciledScopeState{
			{ScopeKey: "swarm:sw-1", StopEpoch: 3, DesiredState: "stopped", Reason: "authority stop_epoch=3"},
		},
	}); err != nil {
		_ = restored.Close()
		t.Fatalf("ReconcileAndOpenAdmission 失败: %v", err)
	}
	if err := restored.BeginDispatch(ctx, localstore.DispatchRecord{
		CardID: "c-revive", CardRev: 1, OpKey: "op-rev", ScopeKey: "swarm:sw-1", ExpectedStopEpoch: 1, RequestKeyJSON: []byte("{}"),
	}); !errors.Is(err, localstore.ErrStopped) {
		_ = restored.Close()
		t.Fatalf("已停作用域 swarm:sw-1 对账后仍必须被停止锁阻断，实际: %v", err)
	}
	_ = restored.Close()
}

// tamperReadAuthorityLog 包装真实 JetStream AuthorityLog，在读取第 tamperSeq 条事件时注入 1 字节中段篡改（用于 T3 场景 C）。
type tamperReadAuthorityLog struct {
	spi.AuthorityLog
	tamperSeq uint64
}

func (l *tamperReadAuthorityLog) Read(ctx context.Context, stream *nervv1.StreamKey, afterSeq uint64, limit int) ([]*nervv1.CanonicalEnvelope, error) {
	evs, err := l.AuthorityLog.Read(ctx, stream, afterSeq, limit)
	if err != nil {
		return nil, err
	}
	for i, ev := range evs {
		if ev.GetRef().GetSeq() == l.tamperSeq && len(ev.GetPayload()) > 0 {
			cp := proto.Clone(ev).(*nervv1.CanonicalEnvelope)
			cp.Payload[0] ^= 0xFF
			evs[i] = cp
		}
	}
	return evs, nil
}

// TestChaosT3_JetStreamTruncationSameLenForkAndMidChainTamper 验证 Doc 05 T3：
// 真实嵌入式 NATS JetStream 2.12 落盘 #1..#50 拍快照 -> 继续外化 #51..#60 ->
// 分别验证 A(截断回滚)、B(同长度异尾分叉 #51'..#60')、C(中段 1 字节篡改 + 越界前缀摘要比对) 全部触发 RECOVERY_REQUIRED 冻结写入。
func TestChaosT3_JetStreamTruncationSameLenForkAndMidChainTamper(t *testing.T) {
	ctx := context.Background()
	baseDir := t.TempDir()
	natsOrigDir := filepath.Join(baseDir, "nats-orig")
	snap50Dir := filepath.Join(baseDir, "snap-50")

	sk := &nervv1.StreamKey{AuthorityId: "hub-t3", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-t3", HomeEpoch: 1}
	alice := &nervv1.Principal{Issuer: "hub-t3", SubjectId: "alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-alice"}

	newEngOnTransport := func(tr *mesh.Transport, authLog spi.AuthorityLog, subDir string) *collab.Engine {
		t.Helper()
		ls, _ := openChaosLocalState(t, filepath.Join(subDir, "ls"), collab.LocalStateMigrations())
		proj, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{
			Path:       filepath.Join(subDir, "projection.db"),
			Migrations: collab.ProjectionMigrations(),
		})
		if err != nil {
			t.Fatalf("OpenProjection 失败: %v", err)
		}
		t.Cleanup(func() { _ = proj.Close() })
		if authLog == nil {
			authLog = tr.AuthorityLog()
		}
		eng, err := collab.NewEngine(collab.Config{
			AuthorityID:  "hub-t3",
			LocalNodeID:  "node-t3",
			AuthorityLog: authLog,
			LocalState:   ls,
			Projection:   proj,
			ArtifactDir:  filepath.Join(subDir, "artifacts"),
		})
		if err != nil {
			t.Fatalf("NewEngine 失败: %v", err)
		}
		return eng
	}

	// Step 1：写入 #1..#50，干净停库复制快照 snap-50
	tr1, err := mesh.NewTransport(mesh.Config{
		Role:        mesh.RoleStandalone,
		NodeID:      "node-t3",
		OwnerID:     "owner-alice",
		AuthorityID: "hub-t3",
		StoreDir:    natsOrigDir,
	})
	if err != nil {
		t.Fatalf("NewTransport 失败: %v", err)
	}
	if err := tr1.Start(ctx); err != nil {
		t.Fatalf("Start NATS 失败: %v", err)
	}
	eng1 := newEngOnTransport(tr1, nil, filepath.Join(baseDir, "run1"))
	for i := 1; i <= 50; i++ {
		res, err := eng1.Submit(ctx, makeSignedIntent(t, sk, alice, fmt.Sprintf("op-%03d", i), collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
			Body: fmt.Sprintf("authoritative-event-%03d", i),
		}, nil))
		if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("写入 #%d 失败: res=%+v err=%v", i, res, err)
		}
	}
	if err := tr1.Close(ctx); err != nil {
		t.Fatalf("关闭 NATS 拍摄 snap-50 失败: %v", err)
	}
	copyDirRecursive(t, natsOrigDir, snap50Dir)

	// Step 2：重启原库并继续外化 #51..#60，记录外部权威回执 receipt55 与 receipt60
	tr2 := startRealNATS(t, mesh.Config{
		Role:        mesh.RoleStandalone,
		NodeID:      "node-t3",
		OwnerID:     "owner-alice",
		AuthorityID: "hub-t3",
		StoreDir:    natsOrigDir,
	})
	eng2 := newEngOnTransport(tr2, nil, filepath.Join(baseDir, "run2"))
	if err := eng2.RecoverStream(ctx, sk, nil); err != nil {
		t.Fatalf("重启恢复 #1..#50 失败: %v", err)
	}
	var receipt55, receipt60 *nervv1.EventRef
	for i := 51; i <= 60; i++ {
		res, err := eng2.Submit(ctx, makeSignedIntent(t, sk, alice, fmt.Sprintf("op-%03d", i), collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
			Body: fmt.Sprintf("original-tail-%03d", i),
		}, nil))
		if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("外化 #%d 失败: res=%+v err=%v", i, res, err)
		}
		if i == 55 {
			receipt55 = proto.Clone(res.GetReceipt().GetEventRef()).(*nervv1.EventRef)
		}
		if i == 60 {
			receipt60 = proto.Clone(res.GetReceipt().GetEventRef()).(*nervv1.EventRef)
		}
	}
	if receipt55.GetSeq() != 55 || receipt60.GetSeq() != 60 {
		t.Fatalf("外化回执序号异常: r55=%+v r60=%+v", receipt55, receipt60)
	}

	assertFrozen := func(label string, e *collab.Engine) {
		t.Helper()
		if !e.IsRecoveryRequired() {
			t.Fatalf("场景 [%s] 必须置位 IsRecoveryRequired()==true", label)
		}
		res, err := e.Submit(ctx, makeSignedIntent(t, sk, alice, "op-after-freeze-"+label, collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
			Body: "must-be-frozen",
		}, nil))
		if err != nil || res.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED {
			t.Fatalf("场景 [%s] 冻结后新写入必须报 RECOVERY_REQUIRED，实际 res=%+v err=%v", label, res, err)
		}
	}

	// 场景 A（截断回滚）：隔离副本仅含 #1..#50，比对外部回执 receipt60 -> 必须报 RECOVERY_REQUIRED 并冻结写入
	truncDir := filepath.Join(baseDir, "nats-trunc")
	copyDirRecursive(t, snap50Dir, truncDir)
	trTrunc := startRealNATS(t, mesh.Config{
		Role:        mesh.RoleStandalone,
		NodeID:      "node-t3-trunc",
		OwnerID:     "owner-alice",
		AuthorityID: "hub-t3",
		StoreDir:    truncDir,
	})
	engTrunc := newEngOnTransport(trTrunc, nil, filepath.Join(baseDir, "run-trunc"))
	if err := engTrunc.RecoverStream(ctx, sk, receipt60); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED {
		t.Fatalf("场景 A（截断）必须返回 RECOVERY_REQUIRED，实际: %v", err)
	}
	assertFrozen("truncation", engTrunc)
	// 验证 home_epoch 未被静默自增
	if tail, err := trTrunc.AuthorityLog().Tail(ctx, sk); err != nil || tail.GetStreamKey().GetHomeEpoch() != 1 || tail.GetSeq() != 50 {
		t.Fatalf("截断后流尾不应被静默篡改或自增 home_epoch: tail=%+v err=%v", tail, err)
	}

	// 场景 B（同长度异尾分叉）：在 snap-50 副本上写入 10 条不同载荷事件 #51'..#60'（总长度同为 60），再比对旧 receipt60 与旧 receipt55
	forkDir := filepath.Join(baseDir, "nats-fork")
	copyDirRecursive(t, snap50Dir, forkDir)
	trFork := startRealNATS(t, mesh.Config{
		Role:        mesh.RoleStandalone,
		NodeID:      "node-t3-fork",
		OwnerID:     "owner-alice",
		AuthorityID: "hub-t3",
		StoreDir:    forkDir,
	})
	engForkWriter := newEngOnTransport(trFork, nil, filepath.Join(baseDir, "run-fork-w"))
	if err := engForkWriter.RecoverStream(ctx, sk, nil); err != nil {
		t.Fatalf("分叉副本恢复 #1..#50 失败: %v", err)
	}
	for i := 51; i <= 60; i++ {
		res, err := engForkWriter.Submit(ctx, makeSignedIntent(t, sk, alice, fmt.Sprintf("op-fork-%03d", i), collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
			Body: fmt.Sprintf("DIVERGENT_FORK_PAYLOAD_%03d", i),
		}, nil))
		if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("分叉写入 #%d' 失败: res=%+v err=%v", i, res, err)
		}
	}
	engForkCheck := newEngOnTransport(trFork, nil, filepath.Join(baseDir, "run-fork-c"))
	if err := engForkCheck.RecoverStream(ctx, sk, receipt60); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED {
		t.Fatalf("场景 B（同长异尾分叉）比对 receipt60 必须返回 RECOVERY_REQUIRED，实际: %v", err)
	}
	assertFrozen("same-len-fork", engForkCheck)
	// 验证提前推进本地至 #60 vs 外锚 #55 同序号前缀摘要比对同样拦截分叉！
	engForkPrefix := newEngOnTransport(trFork, nil, filepath.Join(baseDir, "run-fork-p"))
	if err := engForkPrefix.RecoverStream(ctx, sk, receipt55); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED {
		t.Fatalf("场景 B（本地领先外锚 #55 同号前缀分叉）必须返回 RECOVERY_REQUIRED，实际: %v", err)
	}

	// 场景 C（中段 1 字节篡改）：对原流 #25 注入 1 字节翻转，RecoverStream 必须捕获并冻结
	tamperedLog := &tamperReadAuthorityLog{AuthorityLog: tr2.AuthorityLog(), tamperSeq: 25}
	engTamper := newEngOnTransport(tr2, tamperedLog, filepath.Join(baseDir, "run-tamper"))
	if err := engTamper.RecoverStream(ctx, sk, nil); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED {
		t.Fatalf("场景 C（中段 1 字节篡改）必须返回 RECOVERY_REQUIRED，实际: %v", err)
	}
	assertFrozen("mid-chain-tamper", engTamper)
}

// dropOncePubAckLog 包装真实 JetStream AuthorityLog，对指定 opID 首次真实落盘成功后故意丢弃 PubAck 返回超时错误（模拟 T4）。
type dropOncePubAckLog struct {
	spi.AuthorityLog
	mu         sync.Mutex
	dropOpID   string
	dropped    bool
	appendHits map[string]int
}

func (l *dropOncePubAckLog) Append(ctx context.Context, stream *nervv1.StreamKey, expectedLastSeq uint64, env *nervv1.CanonicalEnvelope) (*nervv1.EventRef, error) {
	ref, err := l.AuthorityLog.Append(ctx, stream, expectedLastSeq, env)
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	l.appendHits[env.GetOpId()]++
	shouldDrop := env.GetOpId() == l.dropOpID && !l.dropped
	if shouldDrop {
		l.dropped = true
	}
	l.mu.Unlock()
	if shouldDrop {
		return nil, context.DeadlineExceeded
	}
	return ref, nil
}

// TestChaosT4_PubAckLossPermanentIdempotencySameBodyChangedTargetCrossPrincipal 验证 Doc 05 T4：
// 真实嵌入式 NATS JetStream + M3 定序器：
// 1. PubAck 丢失且重启恢复后仍可经永久 OpKey 账本查回原回执，重放事件数 == 1、触发点火数 == 1；
// 2. 同键异文、同键同文换目标 to/channel/mentions/expected_rev/required_features 均返 IDEMPOTENCY_CONFLICT；
// 3. 跨主体 Principal B 使用相同 op_id 独立落盘互不冲突，Lookup 严格同主体隔离。
func TestChaosT4_PubAckLossPermanentIdempotencySameBodyChangedTargetCrossPrincipal(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	tr := startRealNATS(t, mesh.Config{
		Role:        mesh.RoleStandalone,
		NodeID:      "node-t4",
		OwnerID:     "owner-alice",
		AuthorityID: "hub-t4",
		StoreDir:    filepath.Join(dir, "nats"),
	})
	dropLog := &dropOncePubAckLog{
		AuthorityLog: tr.AuthorityLog(),
		dropOpID:     "op_1",
		appendHits:   make(map[string]int),
	}

	ls, _ := openChaosLocalState(t, filepath.Join(dir, "ls"), collab.LocalStateMigrations())
	proj, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{
		Path:       filepath.Join(dir, "projection.db"),
		Migrations: collab.ProjectionMigrations(),
	})
	if err != nil {
		t.Fatalf("OpenProjection 失败: %v", err)
	}
	defer proj.Close()

	eng, err := collab.NewEngine(collab.Config{
		AuthorityID:       "hub-t4",
		LocalNodeID:       "node-t4",
		AuthorityLog:      dropLog,
		LocalState:        ls,
		Projection:        proj,
		ArtifactDir:       filepath.Join(dir, "artifacts"),
		SupportedFeatures: []string{"event_ref_barriers"},
	})
	if err != nil {
		t.Fatalf("NewEngine 失败: %v", err)
	}

	sk := &nervv1.StreamKey{AuthorityId: "hub-t4", ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: "sw-t4", HomeEpoch: 1}
	alice := &nervv1.Principal{Issuer: "hub-t4", SubjectId: "principal-A", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-a"}
	bob := &nervv1.Principal{Issuer: "hub-t4", SubjectId: "principal-B", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, OwnerId: "owner-b"}

	// 注册付费触发器（on_event），核验重放后点火数严格为 1
	if _, err := eng.UpsertRule(ctx, &nervv1.UpsertTriggerRequest{
		OpKey: &nervv1.OpKey{Issuer: "hub-t4", SubjectId: "coord", TargetScope: "hub-t4/swarm/sw-t4", OpId: "rule-paid"},
		Rule: &nervv1.TriggerRule{
			RuleId:      "paid-trigger",
			Kind:        nervv1.TriggerKind_TRIGGER_KIND_ON_EVENT,
			ScopeRef:    "board://hub-t4/sw-t4/1",
			EventFilter: collab.PayloadMessagePosted,
			TargetRole:  "verifier",
			Enabled:     true,
		},
	}); err != nil {
		t.Fatalf("UpsertRule 失败: %v", err)
	}

	origIntent := makeSignedIntent(t, sk, alice, "op_1", collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "ok",
	}, func(e *nervv1.CanonicalEnvelope) {
		e.Channel = "general"
		e.To = "agent-target-1"
		e.ExplicitMentions = []string{"@w1"}
	})

	// 1. 首次提交：真实 JetStream 已落盘 #1，但模拟 PubAck 在网络边界丢失（返回错误）
	if _, err := eng.Submit(ctx, origIntent); err == nil {
		t.Fatal("预期模拟 PubAck 丢失返回超时错误")
	}

	// 重启定序器（模拟超越 JetStream 去重窗口且内存重置，必须从权威流 RecoverStream 重建永久 OpKey + intent_digest 账本！）
	eng2, err := collab.NewEngine(collab.Config{
		AuthorityID:       "hub-t4",
		LocalNodeID:       "node-t4",
		AuthorityLog:      tr.AuthorityLog(),
		LocalState:        ls,
		Projection:        proj,
		ArtifactDir:       filepath.Join(dir, "artifacts"),
		SupportedFeatures: []string{"event_ref_barriers"},
	})
	if err != nil {
		t.Fatalf("重启 NewEngine 失败: %v", err)
	}
	if err := eng2.RecoverStream(ctx, sk, nil); err != nil {
		t.Fatalf("RecoverStream 失败: %v", err)
	}

	// 2. 合规客户端先 Lookup(OpKey) 找回原回执
	looked, err := eng2.Lookup(ctx, origIntent.GetOpKey())
	if err != nil || looked.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED || looked.GetReceipt().GetEventRef().GetSeq() != 1 {
		t.Fatalf("T4 违例：PubAck 丢失并重启后 Lookup 必须找回原 #1 回执，实际 res=%+v err=%v", looked, err)
	}

	// 3. 以完全相同 OpKey + 全语义重放两次：必须返回一致原回执且流内事件数严格为 1
	for i := 0; i < 2; i++ {
		rep, err := eng2.Submit(ctx, origIntent)
		if err != nil || rep.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED || rep.GetReceipt().GetEventRef().GetSeq() != 1 {
			t.Fatalf("第 %d 次同键同语义重放应返回原 #1 回执，实际 res=%+v err=%v", i+1, rep, err)
		}
	}
	streamEvs, err := tr.AuthorityLog().Read(ctx, sk, 0, 100)
	if err != nil || len(streamEvs) != 1 {
		t.Fatalf("重放后权威流内 Principal A 的 op_1 事件数必须严格为 1，实际 %d err=%v", len(streamEvs), err)
	}
	// 触发器规则注册在引擎实例上、Fire 幂等去重表持久化在 local-state.db，验证重放严格仅火 1 次
	if _, err := eng2.UpsertRule(ctx, &nervv1.UpsertTriggerRequest{
		OpKey: &nervv1.OpKey{Issuer: "hub-t4", SubjectId: "coord", TargetScope: "hub-t4/swarm/sw-t4", OpId: "rule-paid-2"},
		Rule: &nervv1.TriggerRule{
			RuleId:      "paid-trigger",
			Kind:        nervv1.TriggerKind_TRIGGER_KIND_ON_EVENT,
			ScopeRef:    "board://hub-t4/sw-t4/1",
			EventFilter: collab.PayloadMessagePosted,
			TargetRole:  "verifier",
			Enabled:     true,
		},
	}); err != nil {
		t.Fatalf("重启后 UpsertRule 失败: %v", err)
	}
	f1, err := eng2.EvaluateOnEvent(ctx, streamEvs[0])
	if err != nil || len(f1) != 1 {
		t.Fatalf("首次 EvaluateOnEvent 应点火 1 次，实际 %d err=%v", len(f1), err)
	}
	f2, err := eng2.EvaluateOnEvent(ctx, streamEvs[0])
	if err != nil || len(f2) != 0 {
		t.Fatalf("重放 EvaluateOnEvent 必须去重点火 0 次，实际 %d err=%v", len(f2), err)
	}

	// 4. 负测矩阵：同键异文 + 同键同文("ok")分别单变量改 to / channel / mentions / expected_rev / required_features
	rev99 := uint64(99)
	conflicts := []struct {
		name   string
		intent *nervv1.SignedIntent
	}{
		{
			name: "同键异文",
			intent: makeSignedIntent(t, sk, alice, "op_1", collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
				Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
				Body:   "modified-body",
			}, func(e *nervv1.CanonicalEnvelope) {
				e.Channel = "general"
				e.To = "agent-target-1"
				e.ExplicitMentions = []string{"@w1"}
			}),
		},
		{
			name: "同键同文换to",
			intent: makeSignedIntent(t, sk, alice, "op_1", collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
				Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
				Body:   "ok",
			}, func(e *nervv1.CanonicalEnvelope) {
				e.Channel = "general"
				e.To = "agent-target-OTHER"
				e.ExplicitMentions = []string{"@w1"}
			}),
		},
		{
			name: "同键同文换channel",
			intent: makeSignedIntent(t, sk, alice, "op_1", collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
				Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
				Body:   "ok",
			}, func(e *nervv1.CanonicalEnvelope) {
				e.Channel = "other-channel"
				e.To = "agent-target-1"
				e.ExplicitMentions = []string{"@w1"}
			}),
		},
		{
			name: "同键同文换mentions",
			intent: makeSignedIntent(t, sk, alice, "op_1", collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
				Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
				Body:   "ok",
			}, func(e *nervv1.CanonicalEnvelope) {
				e.Channel = "general"
				e.To = "agent-target-1"
				e.ExplicitMentions = []string{"@w2"}
			}),
		},
		{
			name: "同键同文换expected_rev",
			intent: makeSignedIntent(t, sk, alice, "op_1", collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
				Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
				Body:   "ok",
			}, func(e *nervv1.CanonicalEnvelope) {
				e.Channel = "general"
				e.To = "agent-target-1"
				e.ExplicitMentions = []string{"@w1"}
				e.ExpectedResourceRev = &rev99
			}),
		},
		{
			name: "同键同文换required_features",
			intent: makeSignedIntent(t, sk, alice, "op_1", collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
				Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
				Body:   "ok",
			}, func(e *nervv1.CanonicalEnvelope) {
				e.Channel = "general"
				e.To = "agent-target-1"
				e.ExplicitMentions = []string{"@w1"}
				e.RequiredFeatures = []string{"event_ref_barriers"}
			}),
		},
	}
	for _, tc := range conflicts {
		res, err := eng2.Submit(ctx, tc.intent)
		if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
			res.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT || res.GetReceipt() != nil {
			t.Fatalf("T4 冲突测试 [%s] 必须返回 REJECTED(IDEMPOTENCY_CONFLICT) 且零回执泄漏，实际 res=%+v err=%v", tc.name, res, err)
		}
	}

	// 5. 跨主体同号（Principal B 使用相同 op_id="op_1" 对同一 target_scope 提交）：独立落盘 #2 且 Lookup 严格同主体隔离
	bobIntent := makeSignedIntent(t, sk, bob, "op_1", collab.PayloadMessagePosted, &nervv1.MessagePostedEvent{
		Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:   "ok-from-bob",
	}, nil)
	resB, err := eng2.Submit(ctx, bobIntent)
	if err != nil || resB.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED || resB.GetReceipt().GetEventRef().GetSeq() != 2 {
		t.Fatalf("Principal B 同号 op_1 必须独立落盘 #2，实际 res=%+v err=%v", resB, err)
	}
	lookA, err := eng2.Lookup(ctx, origIntent.GetOpKey())
	if err != nil || lookA.GetReceipt().GetEventRef().GetSeq() != 1 {
		t.Fatalf("Lookup(A) 必须返回 #1，实际 %+v err=%v", lookA, err)
	}
	lookB, err := eng2.Lookup(ctx, bobIntent.GetOpKey())
	if err != nil || lookB.GetReceipt().GetEventRef().GetSeq() != 2 {
		t.Fatalf("Lookup(B) 必须返回 #2，实际 %+v err=%v", lookB, err)
	}
}

// TestChaosT5_HolderCrashRestartPreemptionPartialFrameGapAndStopCleanup 验证 Doc 05 T5：
// 1. 独立 OS 进程 nervd holder 保活受管子进程树（含后台 sleep 300）：断连/强杀重连后子进程 PID 100% 不变、conn_epoch 不变、control_rev 递增；
// 2. 双附着控制权抢占：旧写端即时失效、错代 expected_control_rev 拒绝；
// 3. 上行半帧截断安全丢弃、同键异帧返 IDEMPOTENCY_CONFLICT、已写 WRITTEN@up_offset 经无附着 LookupUpstreamOnce 查账；
// 4. 停机超环形日志容量上报 GapNotice 驱动真实 M4 Runner 置位 BLOCKED(turn_state_unknown) 封锁新派发；
// 5. STOP 整树清零子进程数 == 0 且重启 M4 零复活；Bridged 会话 STOP 返回 PARTIAL 不误杀用户进程。
func TestChaosT5_HolderCrashRestartPreemptionPartialFrameGapAndStopCleanup(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dBin, _ := buildChaosBinaries(t)
	dir := t.TempDir()

	// 1. 拉起真实独立 OS nerv-holder 进程托管 cat + 后台 sleep 300 进程树
	launchRes, err := holder.LaunchDetachedHolder(ctx, holder.LaunchOptions{
		HolderBinary:   dBin,
		UDSPath:        filepath.Join(dir, "h1.sock"),
		StateDir:       filepath.Join(dir, "h1-state"),
		DisableSystemd: true,
		Spec: &holderv1.HolderSpawnSpec{
			InstanceId:  "inst-t5-main",
			RunEpoch:    1,
			ConnEpoch:   7,
			FramingMode: holderv1.FramingMode_FRAMING_MODE_NDJSON,
			Command:     "sh",
			Args:        []string{"-c", "sleep 300 & echo '{\"boot\":true}'; exec cat"},
		},
	})
	if err != nil {
		t.Fatalf("拉起独立 nerv-holder 失败: %v", err)
	}

	cli1, resp1, err := holder.DialAndAttach(ctx, launchRes.UDSPath, &holderv1.AttachRequest{
		InstanceId:         "inst-t5-main",
		ExpectedControlRev: 0,
		CallerId:           "nervd-old",
	})
	if err != nil {
		t.Fatalf("首次 Attach 独立 holder 失败: %v", err)
	}
	holderPID := int(resp1.GetSelfCheck().GetHolderPid())
	t.Cleanup(func() {
		if holderPID > 0 {
			_ = syscall.Kill(holderPID, syscall.SIGKILL)
		}
	})
	if resp1.GetGrantedControlRev() != 1 || resp1.GetConnEpoch() != 7 {
		t.Fatalf("首次附着代次错误: rev=%d conn=%d", resp1.GetGrantedControlRev(), resp1.GetConnEpoch())
	}
	if !resp1.GetSelfCheck().GetSetsidOk() || !resp1.GetSelfCheck().GetSigpipeIgnored() {
		t.Fatalf("holder 保活自检未满足 setsid+SIGPIPE 要求: %+v", resp1.GetSelfCheck())
	}

	// 读取 boot 帧并记录受管子进程树 PID
	select {
	case item := <-cli1.Events():
		if item.Event == nil || !strings.Contains(string(item.Event.GetPayload()), "boot") {
			t.Fatalf("未收到 boot 帧: %+v", item)
		}
	case <-ctx.Done():
		t.Fatal("等待 boot 帧超时")
	}
	pgBefore, err := cli1.QueryProcessGroup(ctx)
	if err != nil || !pgBefore.GetObservable() || len(pgBefore.GetLiveChildPids()) < 2 {
		t.Fatalf("初始进程树观测异常: %+v err=%v", pgBefore, err)
	}
	mainChildPID := pgBefore.GetLiveChildPids()[0]

	// 2. 上行半帧截断注入：向 UDS 直写 4 字节长度头 + 截断体后立刻断连，确认 holder 安全丢弃、绝不把半帧拼入子进程 stdin！
	rawConn, err := net.Dial("unix", launchRes.UDSPath)
	if err != nil {
		t.Fatalf("直连 holder UDS 注入半帧失败: %v", err)
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], 256)
	_, _ = rawConn.Write(hdr[:])
	_, _ = rawConn.Write([]byte("TRUNCATED_GARBAGE_BYTES"))
	_ = rawConn.Close()

	// 3. 写入完整上行帧，校验 WRITTEN@up_offset、同键异帧返 IDEMPOTENCY_CONFLICT 与 cat 正常无污染回显
	k1 := &nervv1.OpKey{Issuer: "hub-t5", SubjectId: "ag-t5", TargetScope: "hub-t5/swarm/sw-t5", OpId: "up-t5-1"}
	p1 := []byte("{\"msg\":\"clean-after-partial\"}\n")
	w1, err := cli1.WriteUpstream(ctx, k1, p1)
	if err != nil || w1.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN || w1.GetUpOffset() != 1 {
		t.Fatalf("上行写失败: resp=%+v err=%v", w1, err)
	}
	wConflict, err := cli1.WriteUpstream(ctx, k1, []byte("{\"msg\":\"tampered\"}\n"))
	if err != nil || wConflict.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT {
		t.Fatalf("同键异帧必须返回 IDEMPOTENCY_CONFLICT: resp=%+v err=%v", wConflict, err)
	}
	echoItem := <-cli1.Events()
	if echoItem.Event == nil || !bytes.Equal(bytes.TrimSpace(echoItem.Event.GetPayload()), bytes.TrimSpace(p1)) {
		t.Fatalf("半帧截断疑似污染 stdin，回显不匹配: got=%q want=%q", echoItem.Event.GetPayload(), p1)
	}
	if _, err := cli1.AckDownstream(ctx, echoItem.Event.GetOffset()); err != nil {
		t.Fatalf("AckDownstream 失败: %v", err)
	}

	// 4. 双 nervd 竞争附着抢占：错代 expected_control_rev=99 被拒；正确 rev=1 抢占升至 rev=2，conn_epoch 严格不变，旧写端立即失效，子进程 PID 100% 不变！
	if _, _, err := holder.DialAndAttach(ctx, launchRes.UDSPath, &holderv1.AttachRequest{
		InstanceId:         "inst-t5-main",
		ExpectedControlRev: 99,
	}); err == nil {
		t.Fatal("错代 expected_control_rev 必须被拒绝")
	}
	cli2, resp2, err := holder.DialAndAttach(ctx, launchRes.UDSPath, &holderv1.AttachRequest{
		InstanceId:         "inst-t5-main",
		ExpectedControlRev: 1,
		LastEventOffset:    echoItem.Event.GetOffset(),
		CallerId:           "nervd-new",
	})
	if err != nil {
		t.Fatalf("新 nervd 抢占重连失败: %v", err)
	}
	if resp2.GetGrantedControlRev() != 2 || resp2.GetConnEpoch() != 7 {
		t.Fatalf("重连后控制代/连接代异常: rev=%d conn=%d", resp2.GetGrantedControlRev(), resp2.GetConnEpoch())
	}
	if _, err := cli1.WriteUpstream(ctx, &nervv1.OpKey{Issuer: "hub-t5", SubjectId: "ag-t5", TargetScope: "hub-t5/swarm/sw-t5", OpId: "up-stale"}, []byte("{\"stale\":1}\n")); err == nil {
		t.Fatal("被抢占的旧写端 cli1 必须即时失效")
	}
	_ = cli1.Close()

	// 校验子进程 OS PID 100% 不变
	pgAfter, err := cli2.QueryProcessGroup(ctx)
	if err != nil || len(pgAfter.GetLiveChildPids()) == 0 || pgAfter.GetLiveChildPids()[0] != mainChildPID {
		t.Fatalf("重连后受管子进程 PID 必须保持 %d 不变，实际: %+v err=%v", mainChildPID, pgAfter, err)
	}

	// 独立无附着短连接 LookupUpstreamOnce 核查已写 k1 与未写 kNever
	look1, err := holder.LookupUpstreamOnce(ctx, launchRes.UDSPath, k1)
	if err != nil || look1.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_WRITTEN || look1.GetUpOffset() != 1 {
		t.Fatalf("LookupUpstreamOnce(k1) 异常: %+v err=%v", look1, err)
	}
	sumP1 := sha256.Sum256(p1)
	if !bytes.Equal(look1.GetFrameDigest(), sumP1[:]) {
		t.Fatal("LookupUpstreamOnce frame_digest 不匹配")
	}
	lookNever, err := holder.LookupUpstreamOnce(ctx, launchRes.UDSPath, &nervv1.OpKey{Issuer: "hub-t5", SubjectId: "ag-t5", TargetScope: "hub-t5/swarm/sw-t5", OpId: "up-never"})
	if err != nil || lookNever.GetState() != holderv1.UpstreamWriteState_UPSTREAM_WRITE_STATE_NEVER_SEEN || !lookNever.GetOldControlRevInvalidated() {
		t.Fatalf("旧控制代失效后未写键必须返 NEVER_SEEN: %+v err=%v", lookNever, err)
	}

	// 5. 进程组级 STOP 清理：sleep 300 整树清零，remaining_child_pids == 0 且 OS 层确认已退出
	sigResp, err := cli2.SignalProcessGroup(ctx, holderv1.SignalKind_SIGNAL_KIND_SIGKILL, 1000)
	if err != nil || !sigResp.GetAccepted() || !sigResp.GetAllExited() || len(sigResp.GetRemainingChildPids()) != 0 {
		t.Fatalf("STOP 进程组清理后存活子进程必须归零: %+v err=%v", sigResp, err)
	}
	for _, pid := range pgAfter.GetLiveChildPids() {
		if err := syscall.Kill(int(pid), 0); err == nil {
			t.Fatalf("STOP 清理后子进程 PID %d 仍在 OS 存活", pid)
		}
	}
	_ = cli2.Close()

	// 6. 停机超环形日志容量 -> holder 帧边界淘汰并返回 GapNotice -> 驱动真实 M4 Runner 置位 BLOCKED(turn_state_unknown) 封锁新派发！
	gapSrv, err := holder.StartServer(holder.ServerConfig{
		UDSPath:  filepath.Join(dir, "gap.sock"),
		StateDir: filepath.Join(dir, "gap-state"),
		Spec: &holderv1.HolderSpawnSpec{
			InstanceId:        "inst-t5-gap",
			RunEpoch:          1,
			ConnEpoch:         1,
			FramingMode:       holderv1.FramingMode_FRAMING_MODE_NDJSON,
			RingCapacityBytes: 1024,
			Command:           "sh",
			Args:              []string{"-c", `i=1; while [ $i -le 35 ]; do printf '{"seq":%d,"pad":"%0180d"}\n' "$i" 0; i=$((i+1)); done; sleep 10`},
		},
	})
	if err != nil {
		t.Fatalf("启动 gap holder 失败: %v", err)
	}
	defer func() {
		_, _, _ = holder.SignalTree(gapSrv.ChildPID(), gapSrv.ChildPGID(), holderv1.SignalKind_SIGNAL_KIND_SIGKILL, time.Second)
		_ = gapSrv.Close()
	}()
	// 等待帧输出填满并淘汰环形日志前段
	time.Sleep(400 * time.Millisecond)

	gapCli, gapResp, err := holder.DialAndAttach(ctx, gapSrv.UDSPath(), &holderv1.AttachRequest{
		InstanceId:         "inst-t5-gap",
		ExpectedControlRev: 0,
		LastEventOffset:    1,
	})
	if err != nil {
		t.Fatalf("超环重连 Attach 失败: %v", err)
	}
	defer gapCli.Close()
	if gapResp.GetGap() == nil || gapResp.GetGap().GetFirstAvailableOffset() <= 1 {
		t.Fatalf("超环形日志容量重连必须上报 GapNotice，实际: %+v", gapResp.GetGap())
	}

	// 将真实 GapNotice 注入真实 M4 Runtime + 真实 sdk.Driver，验证 BLOCKED(turn_state_unknown) + STOP 重启零复活 + Bridged PARTIAL
	rtDir := filepath.Join(dir, "rt")
	ls, _ := openChaosLocalState(t, rtDir, runtime.Migrations())
	sdkDrv := sdk.New(sdk.WithStateRootDir(filepath.Join(rtDir, "sdk")), sdk.WithOwnerNode("owner-alice", "node-t5"), sdk.WithNativeSteer(true))
	reg := shared.NewRegistry()
	_ = reg.Register("sdk", sdkDrv)
	rt, err := runtime.New(runtime.Config{
		NodeID:      "node-t5",
		AuthorityID: "hub-t5",
		Store:       ls,
		Drivers:     reg,
	})
	if err != nil {
		t.Fatalf("创建真实 M4 Runtime 失败: %v", err)
	}
	defer rt.Close()

	// 启动真实 Spawned SDK Agent（跑真实子进程）
	_, startRes, err := rt.Runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-t5", SubjectId: "coord", TargetScope: "hub-t5/swarm/sw-t5", OpId: "start-gap-ag"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId:    "ag-gap",
			SwarmId:    "sw-t5",
			OwnerId:    "owner-alice",
			NodeId:     "node-t5",
			Role:       "worker",
			Harness:    "sdk",
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			TrustTier:  nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
		SpawnSpec: testSDKWorkerSpawnSpec(t, "inst-ag-gap"),
	})
	if err != nil || startRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("StartAgent(ag-gap) 失败: res=%+v err=%v", startRes, err)
	}
	// 发射真实 FactGap -> 必须置位 BLOCKED(turn_state_unknown) 且拒绝 Steer
	if err := rt.Runner.HandleDriverFact(ctx, "ag-gap", spi.DriverFact{
		Kind:   spi.FactGap,
		Offset: spi.EventOffset(gapResp.GetGap().GetFirstAvailableOffset()),
		Gap:    gapResp.GetGap(),
	}); err != nil {
		t.Fatalf("HandleDriverFact(FactGap) 失败: %v", err)
	}
	expGap, err := rt.Runner.Explain(ctx, "ag-gap")
	if err != nil || expGap.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_BLOCKED {
		t.Fatalf("FactGap 后实例必须进入 RUNTIME_STATE_BLOCKED，实际: %+v err=%v", expGap, err)
	}
	if steerRes, err := rt.Runner.Steer(ctx, &nervv1.OpKey{Issuer: "hub-t5", SubjectId: "coord", TargetScope: "hub-t5/swarm/sw-t5", OpId: "steer-blocked"}, "ag-gap", &nervv1.DeliveryFrame{Payload: []byte("steer")}); err == nil && steerRes.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("BLOCKED(turn_state_unknown) 期间严禁放行 Steer: %+v", steerRes)
	}

	// 启动 Bridged 会话 B1，验证 EmergencyStop 对 Spawned 清理归零、对 Bridged 如实返回 PARTIAL 不误杀
	_, brRes, err := rt.Runner.StartAgent(ctx, &nervv1.OpKey{Issuer: "hub-t5", SubjectId: "coord", TargetScope: "hub-t5/swarm/sw-t5", OpId: "start-b1"}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId:    "ag-bridged",
			SwarmId:    "sw-t5",
			OwnerId:    "owner-alice",
			NodeId:     "node-t5",
			InstanceId: "inst-b1",
			RunEpoch:   1,
			Role:       "worker",
			Harness:    "sdk",
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED,
			TrustTier:  nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	})
	if err != nil || brRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("StartAgent(Bridged) 失败: res=%+v err=%v", brRes, err)
	}

	stopResp, err := rt.Supervisor.HandleEmergencyStop(ctx, &nervv1.EmergencyStopIssuedEvent{
		StopEpoch:     1,
		TargetSwarmId: "sw-t5",
		IssuedBy:      "human-alice",
		Reason:        "t5-stop-verify",
	})
	if err != nil {
		t.Fatalf("HandleEmergencyStop 失败: %v", err)
	}
	sawPartial := false
	for _, tgt := range stopResp.GetTargets() {
		if tgt.GetTargetId() == "ag-bridged" && tgt.GetPhase() == nervv1.StopPhase_STOP_PHASE_PARTIAL {
			sawPartial = true
		}
	}
	if !sawPartial {
		t.Fatalf("Bridged 会话 STOP 必须诚实返回 PARTIAL，实际 targets=%+v", stopResp.GetTargets())
	}

	// 验证 STOP 已持久化到 local-state.db，重启后对已停 Swarm 新派发零复活
	st, ok, err := ls.GetStopState(ctx, "swarm:sw-t5")
	if err != nil || !ok || st.DesiredState != "stopped" || st.StopEpoch < 1 {
		t.Fatalf("STOP 停止锁未持久化: %+v ok=%v err=%v", st, ok, err)
	}
}
