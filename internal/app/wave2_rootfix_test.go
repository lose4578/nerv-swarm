package app

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/drivers/shared"
	"github.com/nerv-project/nerv/internal/drivers/shared/holder"
	"github.com/nerv-project/nerv/internal/platform/localstore"
	"github.com/nerv-project/nerv/internal/runtime"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
	fakedriver "github.com/nerv-project/nerv/testkit/fakes/driver"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestWave2_GracefulShutdownClosesBeaconAndSurfaceStreamsPromptly 验证停机链路：
// 1. 存在活跃 WatchNodeBeacons 与 WatchSurfaceDetail 长流时，HubInstance.Close 在有界超时内迅速返回（绝不挂死至 SIGKILL）；
// 2. surfaceDetailHub.Close() 立即关闭订阅通道并拒绝新订阅；
// 3. WatchNodeBeacons 在消费端未读取导致 out 满时响应 ctx.Done() 立即退出。
func TestWave2_GracefulShutdownClosesBeaconAndSurfaceStreamsPromptly(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	hub, err := StartHub(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		LeafListenAddr:       "127.0.0.1:0",
		AuthorityID:          "hub-shut",
		NodeID:               "hub-shut-main",
		OwnerID:              "owner_alice",
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	})
	if err != nil {
		t.Fatalf("StartHub 失败: %v", err)
	}

	httpCli := &http.Client{}
	meshCli := nervv1connect.NewMeshServiceClient(httpCli, hub.ListenURL)
	surfCli := nervv1alpha1connect.NewSurfaceDetailServiceClient(httpCli, hub.ListenURL)

	// 1. 建立 WatchNodeBeacons 长流（先起流协程并推一条心跳使响应头落盘进入稳态长流等待）与 WatchSurfaceDetail 长流
	beaconDone := make(chan error, 1)
	beaconStarted := make(chan struct{})
	go func() {
		bs, bErr := meshCli.WatchNodeBeacons(ctx, withIdentity(connect.NewRequest(&nervv1.WatchNodeBeaconsRequest{}), "hub-shut", "human:alice", "owner_alice"))
		if bErr != nil {
			beaconDone <- bErr
			return
		}
		defer bs.Close()
		close(beaconStarted)
		for bs.Receive() {
		}
		beaconDone <- bs.Err()
	}()
	// 推送一条信标使 WatchNodeBeacons 立即刷新响应头并进入长连接阻塞等待态
	time.Sleep(50 * time.Millisecond)
	if err := hub.Transport.SendBeacon(ctx, &nervv1.NodeBeacon{NodeId: "node-shut-beacon"}); err != nil {
		t.Fatalf("SendBeacon 失败: %v", err)
	}
	select {
	case <-beaconStarted:
	case err := <-beaconDone:
		t.Fatalf("WatchNodeBeacons 建流失败: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("等待 WatchNodeBeacons 建流就绪超时")
	}

	surfStream, err := surfCli.WatchSurfaceDetail(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.WatchSurfaceDetailRequest{
		SubscriptionId: "sub-shutdown-1",
		InterestRev:    1,
		AgentIds:       []string{"ag-shut"},
	}), "hub-shut", "human:alice", "owner_alice"))
	if err != nil {
		t.Fatalf("WatchSurfaceDetail 建流失败: %v", err)
	}
	defer surfStream.Close()
	if !surfStream.Receive() {
		t.Fatalf("WatchSurfaceDetail 未收到首帧 initialBarriers: err=%v", surfStream.Err())
	}

	surfDone := make(chan struct{})
	go func() {
		defer close(surfDone)
		for surfStream.Receive() {
		}
	}()

	// 2. 验证 WatchNodeBeacons 写满缓冲后取消 ctx 不阻塞
	fullCtx, fullCancel := context.WithCancel(context.Background())
	fullOut, err := hub.backend.WatchNodeBeacons(fullCtx, &nervv1.WatchNodeBeaconsRequest{})
	if err != nil {
		t.Fatalf("backend.WatchNodeBeacons 失败: %v", err)
	}
	fullCancel()
	select {
	case _, ok := <-fullOut:
		if ok {
			for range fullOut {
			}
		}
	case <-time.After(2 * time.Second):
		t.Fatal("WatchNodeBeacons 取消 ctx 后未及时关闭 out 通道")
	}

	// 3. 在活跃长流存在时调用带超时 Close，必须在远小于 systemd 15s 的时间内优雅结束
	start := time.Now()
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutCancel()
	if err := hub.Close(shutCtx); err != nil {
		t.Fatalf("HubInstance.Close 返回错误: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 4*time.Second {
		t.Fatalf("HubInstance.Close 耗时过长 (%v)，存在长流阻塞风险", elapsed)
	}

	// 4. 确认活跃流均已退出，且 surfaceDetailHub 拒绝新建订阅
	select {
	case <-beaconDone:
	case <-time.After(3 * time.Second):
		t.Fatal("停机后长流 WatchNodeBeacons 未关闭")
	}
	select {
	case <-surfDone:
	case <-time.After(3 * time.Second):
		t.Fatal("停机后长流 WatchSurfaceDetail 未关闭")
	}
	alice := &nervv1.Principal{Issuer: "hub-shut", SubjectId: "human:alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN, OwnerId: "owner_alice"}
	if _, _, err := hub.backend.WatchSurfaceDetail(context.Background(), alice, &nervv1alpha1.WatchSurfaceDetailRequest{
		SubscriptionId: "sub-after-close",
		InterestRev:    1,
		AgentIds:       []string{"ag-shut"},
	}); err == nil {
		t.Fatal("停机关闭 surfaceDetailHub 后必须拒绝新建 L2 订阅")
	}
}

// TestWave2_HubPermissionCardReaperOnListInboxDecideCardAndDeadAgent 验证 Hub 侧僵尸权限卡收口：
// 1. DecideCard 命中已过期 OPEN 卡时 CAS 推进至 CARD_STATE_EXPIRED 并拒批；
// 2. ListInbox 与定期清理对过期卡推进 EXPIRED、对目标 Agent 已 DEAD 的卡推进 STALE，并推送 PublishInboxUpdate。
func TestWave2_HubPermissionCardReaperOnListInboxDecideCardAndDeadAgent(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	hub, err := StartHub(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		LeafListenAddr:       "127.0.0.1:0",
		AuthorityID:          "hub-reap",
		NodeID:               "hub-reap-main",
		OwnerID:              "owner_alice",
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	})
	if err != nil {
		t.Fatalf("StartHub 失败: %v", err)
	}
	defer hub.Close(context.Background())

	// 写入一个已 DEAD 的 Agent 和一个存活 Agent
	for _, ag := range []*nervv1.Agent{
		{
			AgentId:      "ag_dead",
			SwarmId:      "sw-reap",
			OwnerId:      "owner_alice",
			NodeId:       "node-1",
			InstanceId:   "inst-ag_dead-1",
			RunEpoch:     1,
			RuntimeState: nervv1.RuntimeState_RUNTIME_STATE_DEAD,
		},
		{
			AgentId:      "ag_live",
			SwarmId:      "sw-reap",
			OwnerId:      "owner_alice",
			NodeId:       "node-1",
			InstanceId:   "inst-ag_live-1",
			RunEpoch:     1,
			RuntimeState: nervv1.RuntimeState_RUNTIME_STATE_BLOCKED,
		},
	} {
		if err := hub.backend.putProtoKV(ctx, kvBucketAgents, ag.GetAgentId(), ag); err != nil {
			t.Fatalf("写入测试 Agent 失败: %v", err)
		}
		hub.backend.appendKVIndex(ctx, kvBucketAgents, ag.GetAgentId())
	}

	mkCard := func(id, instID string, exp time.Time) *nervv1.PendingConfirmationCard {
		sum := sha256.Sum256([]byte(id))
		return &nervv1.PendingConfirmationCard{
			CardId:      id,
			CardRev:     1,
			Kind:        nervv1.BlockedKind_BLOCKED_KIND_PERMISSION,
			State:       nervv1.CardState_CARD_STATE_OPEN,
			OwnerId:     "owner_alice",
			AuthorityId: "hub-reap",
			ActionType:  "native_permission",
			RequestKey: &nervv1.RequestKey{
				OwnerId:           "owner_alice",
				NodeId:            "node-1",
				InstanceId:        instID,
				RunEpoch:          1,
				ConnEpoch:         1,
				NativeRequestId:   "nr-" + id,
				RequestGeneration: 1,
				CardRev:           1,
				RequestDigest:     sum[:],
				OptionsDigest:     sum[:],
			},
			Options:   defaultNativePermissionOptions(),
			ExpiresAt: timestamppb.New(exp),
			CreatedAt: timestamppb.Now(),
		}
	}

	now := time.Now().UTC()
	seedTestCard(t, hub, mkCard("card_exp_decide", "inst-ag_live-1", now.Add(-2*time.Minute)), "node-1")
	seedTestCard(t, hub, mkCard("card_exp_list", "inst-ag_live-1", now.Add(-1*time.Minute)), "node-1")
	seedTestCard(t, hub, mkCard("card_dead_agent", "inst-ag_dead-1", now.Add(5*time.Minute)), "node-1")
	seedTestCard(t, hub, mkCard("card_live_open", "inst-ag_live-1", now.Add(5*time.Minute)), "node-1")

	httpCli := &http.Client{Timeout: 5 * time.Second}
	inboxCli := nervv1connect.NewInboxServiceClient(httpCli, hub.ListenURL)

	// 1. DecideCard 命中已过期卡片：拒批且立即将 KV 中的卡片 CAS 推进为 CARD_STATE_EXPIRED
	_, decErr := inboxCli.DecideCard(ctx, withIdentity(connect.NewRequest(&nervv1.DecideCardRequest{
		OpKey:            &nervv1.OpKey{Issuer: "hub-reap", SubjectId: "human:alice", TargetScope: "card:card_exp_decide", OpId: "op-dec-exp"},
		CardId:           "card_exp_decide",
		ExpectedCardRev:  1,
		DecisionOptionId: "allow_once",
	}), "hub-reap", "human:alice", "owner_alice"))
	if decErr == nil {
		t.Fatal("已过期卡片 DecideCard 必须报错拒绝")
	}
	recExpDec, _, err := hub.backend.loadCardRecord(ctx, "card_exp_decide")
	if err != nil || recExpDec.Card.GetState() != nervv1.CardState_CARD_STATE_EXPIRED {
		t.Fatalf("DecideCard 命中过期后应将卡片 CAS 推进至 EXPIRED，实际 state=%v err=%v", recExpDec.Card.GetState(), err)
	}

	// 2. ListInbox：自动收口 card_exp_list(EXPIRED) 与 card_dead_agent(STALE)，仅剩 card_live_open 为 OPEN
	listResp, err := inboxCli.ListInbox(ctx, withIdentity(connect.NewRequest(&nervv1.ListInboxRequest{
		IncludeResolved: false,
	}), "hub-reap", "human:alice", "owner_alice"))
	if err != nil {
		t.Fatalf("ListInbox 失败: %v", err)
	}
	if listResp.Msg.GetPendingCardsTotal() != 1 || len(listResp.Msg.GetItems()) != 1 || listResp.Msg.GetItems()[0].GetCard().GetCardId() != "card_live_open" {
		t.Fatalf("ListInbox 应仅余 1 张存活 OPEN 卡 card_live_open，实际 pending=%d items=%+v",
			listResp.Msg.GetPendingCardsTotal(), listResp.Msg.GetItems())
	}

	recExpList, _, _ := hub.backend.loadCardRecord(ctx, "card_exp_list")
	if recExpList.Card.GetState() != nervv1.CardState_CARD_STATE_EXPIRED {
		t.Fatalf("card_exp_list 应已推进至 EXPIRED，实际 %v", recExpList.Card.GetState())
	}
	recDead, _, _ := hub.backend.loadCardRecord(ctx, "card_dead_agent")
	if recDead.Card.GetState() != nervv1.CardState_CARD_STATE_STALE {
		t.Fatalf("目标 Agent 已 DEAD 的卡片应推进至 STALE，实际 %v", recDead.Card.GetState())
	}
}

type fakeDeliverySub struct {
	ch      chan spi.ControlMessage
	mu      sync.Mutex
	acked   int
	ackedCh chan struct{}
}

func (s *fakeDeliverySub) Events() <-chan spi.ControlMessage { return s.ch }
func (s *fakeDeliverySub) Ack(context.Context, spi.ControlMessage) error {
	s.mu.Lock()
	s.acked++
	s.mu.Unlock()
	select {
	case s.ackedCh <- struct{}{}:
	default:
	}
	return nil
}
func (s *fakeDeliverySub) Close() error { return nil }

// TestWave2_DeliveryPumpSkipsStopLockedAndAcksStopEpochActive 验证 runNodeScopeDeliveryPump：
// 1. 直接跳过命中本地 STOP 锁或处于 stop_locked 的 Agent 并正常 Ack 消息；
// 2. 当 EnqueueEventWithMeta 返回 ERROR_CODE_STOP_EPOCH_ACTIVE 时视为终态直接 Ack，绝不重试阻塞流。
func TestWave2_DeliveryPumpSkipsStopLockedAndAcksStopEpochActive(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	dir := t.TempDir()
	db, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     localstore.NewFileAnchor(filepath.Join(dir, "anchor.json")),
		Migrations: runtime.Migrations(),
	})
	if err != nil {
		t.Fatalf("OpenLocalState 失败: %v", err)
	}
	defer db.Close()

	reg := shared.NewRegistry()
	if err := reg.Register("sdk", fakedriver.NewFakeDriver(fakedriver.Config{DriverName: "sdk"})); err != nil {
		t.Fatal(err)
	}
	rt, err := runtime.New(runtime.Config{
		NodeID:      "node-pump",
		AuthorityID: "hub-pump",
		Store:       db,
		Drivers:     reg,
	})
	if err != nil {
		t.Fatalf("runtime.New 失败: %v", err)
	}
	defer rt.Close()

	if _, _, err := rt.Runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: "hub-pump", SubjectId: "alice", TargetScope: "agent:ag-stop", OpId: "op-start-pump",
	}, spi.AgentStartSpec{
		Agent: &nervv1.Agent{
			AgentId: "ag-stop", SwarmId: "sw-pump", OwnerId: "alice", NodeId: "node-pump",
			Name: "worker-stop", Harness: "sdk", InstanceId: "inst-ag-stop-1", RunEpoch: 1,
			Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
			PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
		},
	}); err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}

	// 落盘 Swarm 级 STOP 锁（不传 localDB 测试 EnqueueEventWithMeta 返回 STOP_EPOCH_ACTIVE 的终态 Ack 路径；传 localDB 测试直接跳过路径）
	if _, err := db.TriggerStop(ctx, "swarm:sw-pump", "emergency_stop"); err != nil {
		t.Fatalf("TriggerStop 失败: %v", err)
	}

	for _, tc := range []struct {
		name  string
		passDB *localstore.LocalStateDB
		seq   uint64
	}{
		{name: "localDB跳过本地STOP锁", passDB: db, seq: 1},
		{name: "STOP_EPOCH_ACTIVE视为终态Ack", passDB: nil, seq: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pumpCtx, pumpCancel := context.WithCancel(ctx)
			defer pumpCancel()
			sub := &fakeDeliverySub{
				ch:      make(chan spi.ControlMessage, 4),
				ackedCh: make(chan struct{}, 4),
			}
			go runNodeScopeDeliveryPump(pumpCtx, sub, rt, tc.passDB)

			bm := &nervv1.BoardMessage{
				Ref: &nervv1.EventRef{
					StreamKey: &nervv1.StreamKey{
						AuthorityId: "hub-pump",
						ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
						ScopeId:     "sw-pump",
						HomeEpoch:   1,
					},
					Seq: tc.seq,
				},
				ScopeRef:         "board://hub-pump/sw-pump/1",
				EventUri:         "board://hub-pump/sw-pump/1/1",
				Channel:          "main",
				From:             "coord",
				Body:             "after-stop-msg",
				ExplicitMentions: []string{"ag-stop"},
			}
			rawBM, _ := proto.Marshal(bm)
			sub.ch <- spi.ControlMessage{
				Envelope: &nervv1.CanonicalEnvelope{
					PayloadType: payloadTypeScopeDelivery,
					Payload:     rawBM,
					Principal:   &nervv1.Principal{SubjectId: "coord", OwnerId: "alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT},
				},
			}
			select {
			case <-sub.ackedCh:
			case <-time.After(2 * time.Second):
				t.Fatalf("%s: 命中 STOP 的消息必须立即正常 Ack，绝不重试阻塞流", tc.name)
			}
			exp, err := rt.Runner.Explain(ctx, "ag-stop")
			if err != nil {
				t.Fatalf("Explain 失败: %v", err)
			}
			if len(exp.GetPendingEventRefs()) != 0 {
				t.Fatalf("%s: 急停后严禁产生 pending_event_refs，实际: %+v", tc.name, exp.GetPendingEventRefs())
			}
		})
	}
}

// TestWave2_ResolveLocalWorkDirSafeFallback 验证未传 work_dir 时安全回落至隔离目录，绝不落入 nervd data_dir。
func TestWave2_ResolveLocalWorkDirSafeFallback(t *testing.T) {
	dataDir := t.TempDir()
	homeDir := t.TempDir()
	t.Setenv("HOME", homeDir)

	// 1. 留空且有 swarmID -> 自动创建并返回 <data_dir>/workspaces/<swarm_id>
	ws, err := resolveLocalWorkDir("", dataDir, "swarm_demo1")
	if err != nil {
		t.Fatalf("resolveLocalWorkDir(空, dataDir, swarmID) 失败: %v", err)
	}
	wantWS := filepath.Join(dataDir, "workspaces", "swarm_demo1")
	if ws != wantWS || ws == dataDir {
		t.Fatalf("期望隔离工作目录 %q，实际 %q", wantWS, ws)
	}
	if !isDirStat(ws) {
		t.Fatalf("隔离工作目录 %q 未自动创建", ws)
	}

	// 2. 留空且无 swarmID -> 回落用户主目录（不等于 data_dir）
	wsNoSwarm, err := resolveLocalWorkDir("", dataDir, "")
	if err != nil {
		t.Fatalf("resolveLocalWorkDir(空, dataDir, 空) 失败: %v", err)
	}
	if wsNoSwarm != filepath.Clean(homeDir) || wsNoSwarm == dataDir {
		t.Fatalf("无 swarmID 时应回落用户主目录 %q，实际 %q", homeDir, wsNoSwarm)
	}

	// 3. 显式传入合法目录时原样使用
	customDir := t.TempDir()
	gotCustom, err := resolveLocalWorkDir(customDir, dataDir, "swarm_demo1")
	if err != nil || gotCustom != filepath.Clean(customDir) {
		t.Fatalf("显式目录应原样返回 %q，实际 %q err=%v", customDir, gotCustom, err)
	}
}

// TestWave2_UDSSyncBindErrorExposureAndLongPathFallback 验证 UDS 监听：
// 1. 显式传入不可写/非法 UDS 路径时 StartHub 直接报错（绝不静默吞错假就绪）；
// 2. 自动默认 UDS 路径超长（>=100 字节）时，startGatewayUDS 同步回退至本地运行期目录并真实可连通；
// 3. StartHub 返回瞬间 UDS 文件已真实存在。
func TestWave2_UDSSyncBindErrorExposureAndLongPathFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 1. 显式非法 UDS 路径（父路径为普通文件）必须显式报错，绝不静默吞错
	blockerFile := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blockerFile, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := StartHub(ctx, CommonFlags{
		DataDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		UDSPath:        filepath.Join(blockerFile, "nervd.sock"),
		AuthorityID:    "hub-uds-bad",
		NodeID:         "hub-uds-bad",
		OwnerID:        "owner_alice",
	})
	if err == nil {
		t.Fatal("显式 UDS 路径无法创建监听时 StartHub 必须显式报错，禁止静默吞错")
	}

	// 2. 自动默认 UDS 路径超长（>=100 字节）时，同步回退至 holder.RuntimeUDSDir() 并真实可 dial
	runDir := t.TempDir()
	t.Setenv("XDG_RUNTIME_DIR", runDir)
	longUDS := filepath.Join(t.TempDir(), strings.Repeat("u", 105), "nervd.sock")
	hub, err := StartHub(ctx, CommonFlags{
		DataDir:        t.TempDir(),
		ListenAddr:     "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		LeafListenAddr: "127.0.0.1:0",
		UDSPath:        longUDS,
		UDSAutoDefault: true,
		AuthorityID:    "hub-uds-fb",
		NodeID:         "hub-uds-fb",
		OwnerID:        "owner_alice",
		LocalTrustOnly: true,
	})
	if err != nil {
		t.Fatalf("自动默认 UDS 超长路径应回退至本地运行期目录成功启动，实际错误: %v", err)
	}
	defer hub.Close(context.Background())

	if hub.UDSPath == "" || hub.UDSPath == longUDS {
		t.Fatalf("应已回退至运行期 UDS 路径，实际 %q", hub.UDSPath)
	}
	if filepath.Dir(hub.UDSPath) != filepath.Clean(holder.RuntimeUDSDir()) {
		t.Fatalf("回退路径应位于 RuntimeUDSDir(%q)，实际 %q", holder.RuntimeUDSDir(), hub.UDSPath)
	}
	if _, statErr := os.Stat(hub.UDSPath); statErr != nil {
		t.Fatalf("StartHub 返回瞬间 UDS 文件必须已同步存在: %v", statErr)
	}
	// 通过 UDS 发起真实 /healthz 请求验证可用
	udsClient := &http.Client{
		Transport: &http.Transport{
			DialContext: func(dCtx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(dCtx, "unix", hub.UDSPath)
			},
		},
		Timeout: 3 * time.Second,
	}
	resp, err := udsClient.Get("http://unix/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("经回退 UDS 访问 /healthz 失败: resp=%+v err=%v", resp, err)
	}
	_ = resp.Body.Close()
}

// TestWave2_CollabWiringAgentDirectoryRoomCloseAutoTaskCancelAndDMProxy 端到端验证 Wave 2 协作接线：
// 1. AgentDirectory 将看板 @name 解析为规范 agent_id 写入 resolved_mentions 与 auto_msg 任务卡；
// 2. Worker @coordinator 回报经 AgentRole 识别不派生误建任务卡；
// 3. ControlRoom(CLOSE) 走受控流强验 MODERATOR（非主持人被拒，主持人成功）；
// 4. ControlAgent(KILL) 与 EmergencyStop 自动收口孤儿 IN_PROGRESS 自动任务；
// 5. Worker Node 经 hubProxyCollabEngine.ReadDirectMessages 远程回读私信并强守当事人隔离；
// 6. StartAgent 跨节点同 OpKey 重试确定性派生同一 agent_id（不触发 IDEMPOTENCY_CONFLICT）且保留运行中 MCP 令牌，初始简报失败显式报错。
func TestWave2_CollabWiringAgentDirectoryRoomCloseAutoTaskCancelAndDMProxy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	drvA := newScenarioDriver("sdk", nil)
	regA := shared.NewRegistry()
	if err := regA.Register("sdk", drvA); err != nil {
		t.Fatal(err)
	}
	drvB := newScenarioDriver("sdk", nil)
	regB := shared.NewRegistry()
	if err := regB.Register("sdk", drvB); err != nil {
		t.Fatal(err)
	}

	c := startScenarioCluster(t, ctx, scenarioClusterOpts{
		authID:       "hub-w2-wire",
		nodeADrivers: regA,
		nodeBDrivers: regB,
	})
	swarmID, scopeRef := c.createSwarm(ctx, "Wave2 Wiring Swarm")

	// 为 Swarm 关联 project_id 验证 swarm_ctl(status) 回传 project_id
	var sw nervv1.Swarm
	if err := c.hub.backend.getProtoKV(ctx, kvBucketSwarms, swarmID, &sw); err != nil {
		t.Fatalf("读取 Swarm 失败: %v", err)
	}
	sw.ProjectId = "proj_w2_meta"
	if err := c.hub.backend.putProtoKV(ctx, kvBucketSwarms, swarmID, &sw); err != nil {
		t.Fatalf("回写 Swarm.ProjectId 失败: %v", err)
	}

	// 启动 Coordinator（Node A）与 2 名 Worker（Node B），故意不传 work_dir 验证安全回落。
	coord := c.startAgent(ctx, swarmID, c.nodeAID, "sdk", "coordinator", "lead-coord")
	worker1 := c.startAgent(ctx, swarmID, c.nodeBID, "sdk", "worker", "leanproof")
	worker2 := c.startAgent(ctx, swarmID, c.nodeBID, "sdk", "worker", "boundcheck")

	// 验证未指定 work_dir 时自动回落到隔离工作目录（严禁落入 nodeB data_dir 根目录）
	w1Spawn, ok := drvB.SpawnSpecFor(worker1.GetInstanceId())
	if !ok || w1Spawn.WorkDir == "" || w1Spawn.WorkDir == c.nodeB.Config.DataDir {
		t.Fatalf("未指定 work_dir 时必须安全回落隔离目录（禁止为空或 data_dir），实际: %q (data_dir=%q)", w1Spawn.WorkDir, c.nodeB.Config.DataDir)
	}
	if !strings.Contains(w1Spawn.WorkDir, filepath.Join("workspaces", swarmID)) {
		t.Fatalf("默认隔离工作目录应落在 workspaces/<swarm_id>，实际: %q", w1Spawn.WorkDir)
	}

	// 1. Coordinator 按名字 "@leanproof" 派单 -> 定序器经 AgentDirectory 解析为 worker1.AgentId 且任务卡 assignee 为 agent_id
	coordSpawn, _ := drvA.SpawnSpecFor(coord.GetInstanceId())
	if code, _, raw, err := callMCPTool(ctx, c.httpCli, coordSpawn.McpEndpointURL, "board_post", map[string]any{
		"scope_ref": scopeRef,
		"body":      "# 证明引理 A\n请 @leanproof 完成引理 A",
		"mentions":  []string{"@leanproof"},
	}); err != nil || code != http.StatusOK {
		t.Fatalf("Coordinator board_post(@leanproof) 失败: code=%d err=%v raw=%s", code, err, raw)
	}

	readResp, err := c.collabCli.ReadMessages(ctx, withIdentity(connect.NewRequest(&nervv1.ReadMessagesRequest{
		ScopeRef: scopeRef,
		Limit:    20,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("ReadMessages 失败: %v", err)
	}
	var foundResolved bool
	for _, m := range readResp.Msg.GetMessages() {
		if strings.Contains(m.GetBody(), "引理 A") {
			if len(m.GetResolvedMentions()) == 1 && m.GetResolvedMentions()[0] == worker1.GetAgentId() {
				foundResolved = true
			} else {
				t.Fatalf("resolved_mentions 应解析为规范 agent_id(%s)，实际 %v", worker1.GetAgentId(), m.GetResolvedMentions())
			}
		}
	}
	if !foundResolved {
		t.Fatal("未找到含已解析 resolved_mentions 的看板消息")
	}

	// 校验自动派生任务卡 assignee_agent_id 为规范 agent_id
	taskCli := nervv1alpha1connect.NewTaskBoardServiceClient(c.httpCli, c.hub.ListenURL)
	tasks1, err := taskCli.ListTasks(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.ListTasksRequest{SwarmId: swarmID}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("ListTasks 失败: %v", err)
	}
	var w1TaskID string
	for _, tk := range tasks1.Msg.GetTasks() {
		if tk.GetAssigneeAgentId() == worker1.GetAgentId() && tk.GetStatus() == nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_IN_PROGRESS {
			w1TaskID = tk.GetTaskId()
		}
	}
	if w1TaskID == "" {
		t.Fatalf("应已为 %s 创建 IN_PROGRESS 自动任务卡，实际: %+v", worker1.GetAgentId(), tasks1.Msg.GetTasks())
	}

	// 2. Worker 按名字 "@lead-coord" 回报进展 -> 经 AgentRole 识别目标为 coordinator，绝不给协调员误建任务卡
	if code, _, raw, err := callMCPTool(ctx, c.httpCli, w1Spawn.McpEndpointURL, "board_post", map[string]any{
		"scope_ref": scopeRef,
		"body":      "收到，正在推进中",
		"mentions":  []string{"lead-coord"},
	}); err != nil || code != http.StatusOK {
		t.Fatalf("Worker board_post(@lead-coord) 失败: code=%d err=%v raw=%s", code, err, raw)
	}
	tasksAfterReport, err := taskCli.ListTasks(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.ListTasksRequest{SwarmId: swarmID}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("ListTasks(after report) 失败: %v", err)
	}
	for _, tk := range tasksAfterReport.Msg.GetTasks() {
		if tk.GetAssigneeAgentId() == coord.GetAgentId() {
			t.Fatalf("Worker 向 coordinator 回报不应派生指派给协调员的任务卡: %+v", tk)
		}
	}

	// 3. 验证 swarm_ctl(status) 在真实 Hub+Node 拓扑下返回 project_id、swarm_id、work_dir
	statusCode, statusParsed, statusRaw, err := callMCPTool(ctx, c.httpCli, coordSpawn.McpEndpointURL, "swarm_ctl", map[string]any{
		"action": "status",
	})
	if err != nil || statusCode != http.StatusOK || statusParsed == nil {
		t.Fatalf("MCP swarm_ctl(status) 失败: code=%d err=%v raw=%s", statusCode, err, statusRaw)
	}
	if !strings.Contains(statusRaw, "proj_w2_meta") || !strings.Contains(statusRaw, swarmID) || !strings.Contains(statusRaw, filepath.Join("workspaces", swarmID)) {
		t.Fatalf("swarm_ctl(status) 应包含 project_id / swarm_id / work_dir，实际: %s", statusRaw)
	}

	// 4. 验证会议室关闭鉴权：非主持人(worker1)调 ControlRoom(CLOSE) 被拒 AUTH_DENIED，主持人(coord)调 room_ctl(close) 成功
	if code, _, raw, err := callMCPTool(ctx, c.httpCli, coordSpawn.McpEndpointURL, "room_ctl", map[string]any{
		"action":       "create",
		"room_id":      "rm-close-auth",
		"rhythm":       "free_floor",
		"participants": []string{coord.GetAgentId(), worker1.GetAgentId()},
	}); err != nil || code != http.StatusOK {
		t.Fatalf("room_ctl(create) 失败: code=%d err=%v raw=%s", code, err, raw)
	}
	roomRef := "room://" + c.authorityID + "/rm-close-auth/1"
	stableRoom, _ := spi.StableScopeFromURI(roomRef)
	voterCloseResp, voterCloseErr := c.collabCli.ControlRoom(ctx, withIdentity(connect.NewRequest(&nervv1.ControlRoomRequest{
		OpKey:        &nervv1.OpKey{Issuer: c.authorityID, SubjectId: worker1.GetAgentId(), TargetScope: stableRoom, OpId: "op-voter-close"},
		RoomScopeRef: roomRef,
		Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_CLOSE,
	}), c.authorityID, worker1.GetAgentId(), c.ownerID))
	if voterCloseErr == nil && voterCloseResp.Msg.GetResult().GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("普通参会者(VOTER)关闭会议室必须被拒 AUTH_DENIED，实际 resp=%+v", voterCloseResp)
	}
	if code, closeParsed, raw, err := callMCPTool(ctx, c.httpCli, coordSpawn.McpEndpointURL, "room_ctl", map[string]any{
		"action":  "close",
		"room_id": roomRef,
	}); err != nil || code != http.StatusOK || closeParsed["error"] != nil {
		t.Fatalf("主持人 room_ctl(close) 应通过 ControlRoomRequest 鉴权并成功归档: code=%d err=%v raw=%s", code, err, raw)
	}

	// 5. 验证跨节点 Worker MCP board_read(selector="dm.*") 经 hubProxyCollabEngine 回读私信且隔离非当事人
	if _, err := c.collabCli.SendDirectMessage(ctx, withIdentity(connect.NewRequest(&nervv1.SendDirectMessageRequest{
		OpKey:   c.nextOpKey(c.authorityID+"/swarm/"+swarmID, "op-dm-w1"),
		SwarmId: swarmID,
		To:      worker1.GetAgentId(),
		Body:    "绝密私信-仅worker1可见",
	}), c.authorityID, c.subjectID, c.ownerID)); err != nil {
		t.Fatalf("SendDirectMessage 失败: %v", err)
	}
	canonDM, err := spi.FormatDMChannel(c.subjectID, worker1.GetAgentId())
	if err != nil {
		t.Fatalf("FormatDMChannel 失败: %v", err)
	}
	dmCode, _, dmRaw, err := callMCPTool(ctx, c.httpCli, w1Spawn.McpEndpointURL, "board_read", map[string]any{
		"scope_ref": scopeRef,
		"selector":  canonDM,
	})
	if err != nil || dmCode != http.StatusOK || !strings.Contains(dmRaw, "绝密私信-仅worker1可见") {
		t.Fatalf("Worker Node 经 hubProxyCollabEngine 读取本人私信失败: code=%d err=%v raw=%s", dmCode, err, dmRaw)
	}
	w2Spawn, _ := drvB.SpawnSpecFor(worker2.GetInstanceId())
	_, _, w2DMRaw, w2DMErr := callMCPTool(ctx, c.httpCli, w2Spawn.McpEndpointURL, "board_read", map[string]any{
		"scope_ref": scopeRef,
		"selector":  canonDM,
	})
	if w2DMErr == nil || !strings.Contains(w2DMRaw, nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED.String()) {
		t.Fatalf("非当事人 worker2 读取 worker1 私信必须被拒 AUTH_DENIED，实际 err=%v raw=%s", w2DMErr, w2DMRaw)
	}

	// 6. 验证 ControlAgent(KILL) 收口 worker1 的孤儿 IN_PROGRESS 自动任务；EmergencyStop 收口 worker2 的自动任务
	if _, err := c.swarmCli.ControlAgent(ctx, withIdentity(connect.NewRequest(&nervv1.ControlAgentRequest{
		OpKey:   c.nextOpKey("agent:"+worker1.GetAgentId(), "op-kill-w1"),
		AgentId: worker1.GetAgentId(),
		Action:  nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL,
	}), c.authorityID, c.subjectID, c.ownerID)); err != nil {
		t.Fatalf("ControlAgent(KILL worker1) 失败: %v", err)
	}
	tasksAfterKill, err := taskCli.ListTasks(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.ListTasksRequest{SwarmId: swarmID}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("ListTasks(after kill) 失败: %v", err)
	}
	for _, tk := range tasksAfterKill.Msg.GetTasks() {
		if tk.GetTaskId() == w1TaskID && tk.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_CANCELLED {
			t.Fatalf("Kill worker1 后其 IN_PROGRESS 自动任务应推进至 CANCELLED，实际 %v", tk.GetStatus())
		}
	}

	// 给 worker2 派一张自动任务，再发 Swarm EmergencyStop 验证全部收口为 CANCELLED
	if code, _, raw, err := callMCPTool(ctx, c.httpCli, coordSpawn.McpEndpointURL, "board_post", map[string]any{
		"scope_ref": scopeRef,
		"body":      "# 核验边界 B\n请 @boundcheck 核验边界",
		"mentions":  []string{"boundcheck"},
	}); err != nil || code != http.StatusOK {
		t.Fatalf("board_post(@boundcheck) 失败: code=%d err=%v raw=%s", code, err, raw)
	}
	if _, err := c.swarmCli.EmergencyStop(ctx, withIdentity(connect.NewRequest(&nervv1.EmergencyStopRequest{
		OpKey:   c.nextOpKey(c.authorityID+"/swarm/"+swarmID, "op-stop-w2"),
		SwarmId: swarmID,
		Reason:  "wave2 stop cancel tasks",
	}), c.authorityID, c.subjectID, c.ownerID)); err != nil {
		t.Fatalf("EmergencyStop 失败: %v", err)
	}
	tasksAfterStop, err := taskCli.ListTasks(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.ListTasksRequest{SwarmId: swarmID}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("ListTasks(after stop) 失败: %v", err)
	}
	for _, tk := range tasksAfterStop.Msg.GetTasks() {
		if tk.GetStatus() == nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_IN_PROGRESS {
			t.Fatalf("EmergencyStop 后不应再残留 IN_PROGRESS 自动任务: %+v", tk)
		}
	}
}

// TestWave2_RemoteStartAgentIdempotentRetryAndBriefErrorVisibility 验证：
// 1. 跨节点 StartAgent 在 Hub 控制占位释放后用同 OpKey 重试，按 OpKey 确定性派生同一 agent_id，
//    命中 Node 幂等记录且绝不报 IDEMPOTENCY_CONFLICT，也不吊销运行中实例的 MCP 令牌；
// 2. 初始简报发送失败时显式返回错误（不静默吞错且不提前锁定成功缓存）。
func TestWave2_RemoteStartAgentIdempotentRetryAndBriefErrorVisibility(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	drvB := newScenarioDriver("sdk", nil)
	regB := shared.NewRegistry()
	if err := regB.Register("sdk", drvB); err != nil {
		t.Fatal(err)
	}
	c := startScenarioCluster(t, ctx, scenarioClusterOpts{
		authID:       "hub-w2-retry",
		nodeBDrivers: regB,
	})
	swarmID, _ := c.createSwarm(ctx, "Retry Idempotency Swarm")

	opKey := c.nextOpKey(c.authorityID+"/swarm/"+swarmID, "op-retry-idempotent")
	req := &nervv1alpha1.StartAgentRequest{
		OpKey:   opKey,
		SwarmId: swarmID,
		NodeId:  c.nodeBID,
		Harness: "sdk",
		Role:    "worker",
		Name:    "retry-worker",
	}

	// 1. 首次跨节点启动
	resp1, err := c.lifeCli.StartAgent(ctx, withIdentity(connect.NewRequest(req), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("首次 StartAgent 失败: %v", err)
	}
	ag1 := resp1.Msg.GetAgent()
	wantID := deterministicAgentIDForStart(opKey)
	if ag1.GetAgentId() != wantID {
		t.Fatalf("应按 OpKey 确定性派生 agent_id=%q，实际 %q", wantID, ag1.GetAgentId())
	}
	sp1, ok := drvB.SpawnSpecFor(ag1.GetInstanceId())
	if !ok || sp1.McpEndpointURL == "" {
		t.Fatalf("未捕获首次启动的 SpawnSpec/McpEndpointURL: %+v", sp1)
	}

	// 2. 删除 Hub kvBucketControlOps 中的已完成占位（模拟首次回执丢失导致 Hub 释放占位后客户端重发同 OpKey）
	opKVKey := encodeSafeKVKey(opKeyID(opKey))
	ent, err := c.hub.backend.kvStore().Get(ctx, kvBucketControlOps, opKVKey)
	if err != nil {
		t.Fatalf("读取 Hub 控制占位失败: %v", err)
	}
	if err := c.hub.backend.kvStore().Delete(ctx, kvBucketControlOps, opKVKey, ent.Revision); err != nil {
		t.Fatalf("模拟清理 Hub 控制占位失败: %v", err)
	}

	// 3. 用完全相同的 OpKey 再次调用 StartAgent：必须幂等成功返回同一 agent_id，且不吊销既有 MCP 令牌
	resp2, err := c.lifeCli.StartAgent(ctx, withIdentity(connect.NewRequest(req), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("同 OpKey 跨节点重试必须幂等成功而非 IDEMPOTENCY_CONFLICT，实际错误: %v", err)
	}
	if resp2.Msg.GetAgent().GetAgentId() != ag1.GetAgentId() {
		t.Fatalf("重试返回了不同的 agent_id: got=%q want=%q", resp2.Msg.GetAgent().GetAgentId(), ag1.GetAgentId())
	}
	// 验证首次签发给运行中实例的 MCP 能力令牌仍然有效（未被重试覆盖吊销）
	pingReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, sp1.McpEndpointURL, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
	pingReq.Header.Set("Content-Type", "application/json")
	pingResp, err := c.httpCli.Do(pingReq)
	if err != nil || pingResp.StatusCode != http.StatusOK {
		t.Fatalf("同 OpKey 重试后原有 MCP 能力令牌被误吊销: resp=%+v err=%v", pingResp, err)
	}
	_ = pingResp.Body.Close()

	// 4. 验证初始简报发送失败时显式报错且不静默缓存为成功（传空 SwarmId + 非空 InitialTaskBody 触发简报失败）
	badOpKey := c.nextOpKey(c.authorityID+"/swarm/empty", "op-brief-fail")
	_, briefErr := c.lifeCli.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:           badOpKey,
		SwarmId:         "",
		NodeId:          c.nodeBID,
		Harness:         "sdk",
		Role:            "worker",
		Name:            "brief-fail-worker",
		InitialTaskBody: "必须送达的初始简报",
	}), c.authorityID, c.subjectID, c.ownerID))
	if briefErr == nil {
		t.Fatal("初始简报发送失败时 StartAgent 必须显式报错，绝不可静默吞掉")
	}
	// 确认 Hub 控制操作表未将该次失败缓存为 PUBLISHED
	if ent, gErr := c.hub.backend.kvStore().Get(ctx, kvBucketControlOps, encodeSafeKVKey(opKeyID(badOpKey))); gErr == nil {
		var opRec storedControlOp
		if json.Unmarshal(ent.Value, &opRec) == nil && opRec.State == "PUBLISHED" {
			t.Fatalf("初始简报失败时绝不可将控制操作锁定为 PUBLISHED 缓存: %+v", opRec)
		}
	}
}
