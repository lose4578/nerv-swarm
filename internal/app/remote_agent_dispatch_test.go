package app

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/drivers/shared"
	"github.com/nerv-project/nerv/internal/gateway"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
	fakedriver "github.com/nerv-project/nerv/testkit/fakes/driver"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestRemoteAgentDispatch_HubToNodeLifecycle 端到端验证双进程内 Hub(rt=nil) + Worker Node（经嵌入式 NATS LeafNode）：
// 非 ACTIVE/离线节点硬拒收、远程 StartAgent（含 EffectEvidence 与 Presence 广播）、Steer、CancelTurn、
// RespawnFromHandoff、Kill、OpKey 幂等重放/异参冲突、三层 RequiredFeatures 校验与 S2-P1-07 不伪造 DEAD。
func TestRemoteAgentDispatch_HubToNodeLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const (
		authorityID  = "hub-epic3"
		ownerID      = "owner_alice"
		subjectID    = "human:alice"
		workerNodeID = "worker-epic3-a"
	)

	hub, err := StartHub(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		TCBListenAddr:        "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		LeafListenAddr:       "127.0.0.1:0",
		AuthorityID:          authorityID,
		AuthorityName:        "Epic3 Hub",
		NodeID:               "hub-epic3-main",
		OwnerID:              ownerID,
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	})
	if err != nil {
		t.Fatalf("StartHub 失败: %v", err)
	}
	defer hub.Close(context.Background())

	if hub.backend.rt != nil {
		t.Fatalf("严守架构红线：Hub 侧 rt 必须恒为 nil")
	}

	fd := fakedriver.NewFakeDriver(fakedriver.Config{
		DriverName:        "sdk",
		SupportsSteer:     true,
		AutoCompleteTurns: false,
	})
	reg := shared.NewRegistry()
	if err := reg.Register("sdk", fd); err != nil {
		t.Fatalf("注册 FakeDriver 失败: %v", err)
	}
	worker, err := StartNode(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		HubNATSURL:           hub.LeafURL,
		AuthorityID:          authorityID,
		NodeID:               workerNodeID,
		OwnerID:              ownerID,
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	}, reg)
	if err != nil {
		t.Fatalf("StartNode(%s) 失败: %v", workerNodeID, err)
	}
	workerClosed := false
	defer func() {
		if !workerClosed {
			_ = worker.Close(context.Background())
		}
	}()

	httpCli := &http.Client{Timeout: 10 * time.Second}
	hubMesh := nervv1connect.NewMeshServiceClient(httpCli, hub.ListenURL)
	hubSwarm := nervv1connect.NewSwarmServiceClient(httpCli, hub.ListenURL)
	hubCollab := nervv1connect.NewCollabServiceClient(httpCli, hub.ListenURL)
	hubStream := nervv1connect.NewStreamServiceClient(httpCli, hub.ListenURL)
	hubLife := nervv1alpha1connect.NewAgentLifecycleServiceClient(httpCli, hub.ListenURL)
	tcbInbox := nervv1connect.NewInboxServiceClient(httpCli, hub.TCBListenURL)

	mkKey := func(scope, opID string) *nervv1.OpKey {
		return &nervv1.OpKey{
			Issuer:      authorityID,
			SubjectId:   subjectID,
			TargetScope: scope,
			OpId:        opID,
		}
	}

	// 1. 创建 Swarm 并上报 Worker Beacon（初始状态为 PENDING）。
	swResp, err := hubSwarm.StartSwarm(ctx, withIdentity(connect.NewRequest(&nervv1.StartSwarmRequest{
		OpKey:             mkKey(authorityID+"/swarm/init", "op-sw-1"),
		InitialBriefTitle: "Epic3 Remote Dispatch Swarm",
	}), authorityID, subjectID, ownerID))
	if err != nil {
		t.Fatalf("StartSwarm 失败: %v", err)
	}
	swarmID := swResp.Msg.GetSwarm().GetSwarmId()
	boardScope := fmt.Sprintf("board://%s/%s/1", authorityID, swarmID)

	if _, err := hubMesh.ReportNodeBeacon(ctx, withIdentity(connect.NewRequest(&nervv1.ReportNodeBeaconRequest{
		OpKey:  mkKey(authorityID+"/node/"+workerNodeID, "op-bc-w1"),
		Beacon: &nervv1.NodeBeacon{NodeId: workerNodeID, Harnesses: []string{"sdk"}},
	}), authorityID, subjectID, ownerID)); err != nil {
		t.Fatalf("ReportNodeBeacon(%s) 失败: %v", workerNodeID, err)
	}

	// 2. 非 ACTIVE（PENDING / QUARANTINED / REVOKED）、未登记及离线节点均必须硬拒收且 Worker 零启动。
	if _, err := hubLife.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:   mkKey(authorityID+"/swarm/"+swarmID, "op-start-pending"),
		SwarmId: swarmID,
		NodeId:  workerNodeID,
		Harness: "sdk",
		Role:    "worker",
	}), authorityID, subjectID, ownerID)); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("PENDING 节点 StartAgent 必须返回 PermissionDenied，实际: %v", err)
	}
	if ags, err := worker.Runtime.Runner.ListAgents(ctx); err != nil || len(ags) != 0 {
		t.Fatalf("PENDING 节点被拒后 Worker 必须零启动，实际 ags=%d err=%v", len(ags), err)
	}

	// 校验未登记节点返回 NotFound。
	if _, err := hubLife.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:   mkKey(authorityID+"/swarm/"+swarmID, "op-start-missing"),
		SwarmId: swarmID,
		NodeId:  "node-not-registered",
		Harness: "sdk",
		Role:    "worker",
	}), authorityID, subjectID, ownerID)); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("未登记节点 StartAgent 必须返回 NotFound，实际: %v", err)
	}

	// 校验 QUARANTINED / REVOKED / 离线 ACTIVE 节点硬拒收。
	for _, tc := range []struct {
		nodeID   string
		state    nervv1.NodeLifecycleState
		online   bool
		wantCode connect.Code
	}{
		{"node-quarantined", nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_QUARANTINED, true, connect.CodePermissionDenied},
		{"node-revoked", nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_REVOKED, true, connect.CodePermissionDenied},
		{"node-offline-active", nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE, false, connect.CodeUnavailable},
	} {
		if err := hub.backend.putProtoKV(ctx, kvBucketNodes, tc.nodeID, &nervv1.Node{
			NodeId:         tc.nodeID,
			OwnerId:        ownerID,
			State:          tc.state,
			NodeStateEpoch: 2,
			Online:         tc.online,
		}); err != nil {
			t.Fatalf("写入测试节点 %s 失败: %v", tc.nodeID, err)
		}
		if _, err := hubLife.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
			OpKey:   mkKey(authorityID+"/swarm/"+swarmID, "op-start-"+tc.nodeID),
			SwarmId: swarmID,
			NodeId:  tc.nodeID,
			Harness: "sdk",
			Role:    "worker",
		}), authorityID, subjectID, ownerID)); connect.CodeOf(err) != tc.wantCode {
			t.Fatalf("节点 %s (state=%s online=%v) 期望 %v，实际: %v", tc.nodeID, tc.state, tc.online, tc.wantCode, err)
		}
	}

	// 3. 经主权签字卡审批 worker-node 为 ACTIVE。
	updResp, err := hubMesh.UpdateNodeState(ctx, withIdentity(connect.NewRequest(&nervv1.UpdateNodeStateRequest{
		OpKey:       mkKey(authorityID+"/node/"+workerNodeID, "op-node-activate"),
		NodeId:      workerNodeID,
		TargetState: nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE,
	}), authorityID, subjectID, ownerID))
	if err != nil || updResp.Msg.GetPendingCardId() == "" {
		t.Fatalf("UpdateNodeState(PENDING->ACTIVE) 必须返回 pending_card_id，实际 resp=%+v err=%v", updResp, err)
	}
	if _, err := tcbInbox.DecideCard(ctx, withIdentity(connect.NewRequest(&nervv1.DecideCardRequest{
		OpKey:            mkKey(authorityID+"/card/"+updResp.Msg.GetPendingCardId(), "op-card-activate"),
		CardId:           updResp.Msg.GetPendingCardId(),
		ExpectedCardRev:  1,
		DecisionOptionId: "approve",
	}), authorityID, subjectID, ownerID)); err != nil {
		t.Fatalf("审批节点卡失败: %v", err)
	}

	// 跨 Owner 启动必须硬拒。
	if _, err := hubLife.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:   &nervv1.OpKey{Issuer: authorityID, SubjectId: "human:bob", TargetScope: authorityID + "/swarm/" + swarmID, OpId: "op-start-xowner"},
		SwarmId: swarmID,
		NodeId:  workerNodeID,
		Harness: "sdk",
		Role:    "worker",
	}), authorityID, "human:bob", "owner_bob")); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("跨 Owner 远程 StartAgent 必须返回 PermissionDenied，实际: %v", err)
	}

	// 订阅 TailScope 核验远程 StartAgent 广播 AgentPresence。
	tailCtx, tailCancel := context.WithCancel(ctx)
	defer tailCancel()
	tailStream, err := hubStream.TailScope(tailCtx, withIdentity(connect.NewRequest(&nervv1.TailScopeRequest{
		ScopeRef: boardScope,
	}), authorityID, subjectID, ownerID))
	if err != nil {
		t.Fatalf("TailScope 订阅失败: %v", err)
	}
	presenceCh := make(chan *nervv1.AgentPresence, 16)
	go func() {
		defer tailStream.Close()
		for tailStream.Receive() {
			if p := tailStream.Msg().GetAgentPresence(); p != nil {
				select {
				case presenceCh <- p:
				default:
				}
			}
		}
	}()
	// 稍候让 TailScope 订阅注册到 StreamHub。
	time.Sleep(80 * time.Millisecond)

	// 4. 远程 StartAgent 成功 + EffectEvidence 校验 + OpKey 幂等重放与异参冲突。
	startKey := mkKey(authorityID+"/swarm/"+swarmID, "op-remote-start-1")
	startReq := &nervv1alpha1.StartAgentRequest{
		OpKey:   startKey,
		SwarmId: swarmID,
		NodeId:  workerNodeID,
		Harness: "sdk",
		Role:    "worker",
		Name:    "remote-worker-1",
	}
	saResp, err := hubLife.StartAgent(ctx, withIdentity(connect.NewRequest(startReq), authorityID, subjectID, ownerID))
	if err != nil {
		t.Fatalf("Hub 远程 StartAgent 失败: %v", err)
	}
	ag := saResp.Msg.GetAgent()
	if saResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED ||
		ag == nil || ag.GetAgentId() == "" || ag.GetNodeId() != workerNodeID ||
		ag.GetRunEpoch() != 1 || ag.GetInstanceId() == "" ||
		ag.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING {
		t.Fatalf("远程 StartAgent 返回异常: %+v", saResp.Msg)
	}
	if len(saResp.Msg.GetEffectivePlanDigest()) != 32 {
		t.Fatalf("EffectivePlanDigest 必须为 32 字节，实际 %d", len(saResp.Msg.GetEffectivePlanDigest()))
	}
	if ee := saResp.Msg.GetResult().GetReceipt().GetEffectEvidence(); ee == nil || ee.GetDetailType() != effectDetailTypeAgent || len(ee.GetDetailBytes()) == 0 {
		t.Fatalf("远程 StartAgent 回执必须携带 DetailType=%s 的 EffectEvidence，实际: %+v", effectDetailTypeAgent, ee)
	}
	agentID := ag.GetAgentId()
	oldInstanceID := ag.GetInstanceId()

	// 核验 Worker 真实运行态与 Hub ListAgents 投影一致。
	wRec, err := worker.Runtime.Runner.GetAgent(ctx, agentID)
	if err != nil || wRec.Agent.GetInstanceId() != oldInstanceID || wRec.Agent.GetRunEpoch() != 1 {
		t.Fatalf("Worker Runner 必须真实运行该 Agent: rec=%+v err=%v", wRec, err)
	}
	listed, err := hubSwarm.ListAgents(ctx, withIdentity(connect.NewRequest(&nervv1.ListAgentsRequest{SwarmId: swarmID}), authorityID, subjectID, ownerID))
	if err != nil || len(listed.Msg.GetAgents()) != 1 || listed.Msg.GetAgents()[0].GetAgentId() != agentID {
		t.Fatalf("Hub ListAgents 未反映远端已启动 Agent: resp=%+v err=%v", listed, err)
	}

	// 核验 StreamHub 收到 AgentPresence 广播。
	select {
	case p := <-presenceCh:
		if p.GetAgentId() != agentID || p.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING {
			t.Fatalf("AgentPresence 不匹配: %+v", p)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("超时未收到远程 StartAgent 的 StreamHub AgentPresence 广播")
	}

	// 同 OpKey 同参重放必须返回同一 AgentID 与 InstanceID。
	saReplay, err := hubLife.StartAgent(ctx, withIdentity(connect.NewRequest(startReq), authorityID, subjectID, ownerID))
	if err != nil || saReplay.Msg.GetAgent().GetAgentId() != agentID || saReplay.Msg.GetAgent().GetInstanceId() != oldInstanceID {
		t.Fatalf("远程 StartAgent 同 OpKey 重放不一致: first=%s replay=%+v err=%v", agentID, saReplay, err)
	}
	// 同 OpKey 异参必须报 IDEMPOTENCY_CONFLICT（AlreadyExists）。
	diffStart := proto.Clone(startReq).(*nervv1alpha1.StartAgentRequest)
	diffStart.Role = "coordinator"
	if _, err := hubLife.StartAgent(ctx, withIdentity(connect.NewRequest(diffStart), authorityID, subjectID, ownerID)); connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatalf("远程 StartAgent 同 OpKey 异参应返回 AlreadyExists，实际: %v", err)
	}

	// 5. 远程 Steer + OpKey 幂等重放与异参冲突。
	steerKey := mkKey(authorityID+"/agent/"+agentID, "op-remote-steer-1")
	steerReq := &nervv1.ControlAgentRequest{
		OpKey:     steerKey,
		AgentId:   agentID,
		Action:    nervv1.AgentControlAction_AGENT_CONTROL_ACTION_STEER,
		SteerBody: "优先完成远程管控校验",
	}
	steerResp, err := hubSwarm.ControlAgent(ctx, withIdentity(connect.NewRequest(steerReq), authorityID, subjectID, ownerID))
	if err != nil || steerResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Hub 远程 Steer 失败: resp=%+v err=%v", steerResp, err)
	}
	steerReplay, err := hubSwarm.ControlAgent(ctx, withIdentity(connect.NewRequest(steerReq), authorityID, subjectID, ownerID))
	if err != nil || steerReplay.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Hub 远程 Steer 同键重放失败: resp=%+v err=%v", steerReplay, err)
	}
	diffSteer := proto.Clone(steerReq).(*nervv1.ControlAgentRequest)
	diffSteer.SteerBody = "改参冲突"
	if _, err := hubSwarm.ControlAgent(ctx, withIdentity(connect.NewRequest(diffSteer), authorityID, subjectID, ownerID)); connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatalf("Hub 远程 Steer 异参应返回 AlreadyExists，实际: %v", err)
	}

	// 6. 远程 CancelTurn：先经权威看板发消息触发 Worker 开启在途回合，再经 Hub ControlAgent(CANCEL_TURN) 取消。
	openRemoteTurn := func(opID, body string) {
		pmResp, err := hubCollab.PostMessage(ctx, withIdentity(connect.NewRequest(&nervv1.PostMessageRequest{
			OpKey:            mkKey(authorityID+"/swarm/"+swarmID, opID),
			ScopeRef:         boardScope,
			Channel:          "main",
			Intent:           nervv1.IntentKind_INTENT_KIND_MESSAGE,
			Body:             body,
			ExplicitMentions: []string{agentID},
		}), authorityID, subjectID, ownerID))
		if err != nil {
			t.Fatalf("PostMessage 唤醒远端 Agent 失败: %v", err)
		}
		dl := time.Now().Add(5 * time.Second)
		for time.Now().Before(dl) {
			if exp, eErr := worker.Runtime.Runner.Explain(ctx, agentID); eErr == nil && exp.GetTurnOpen() {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		exp, eErr := worker.Runtime.Runner.Explain(ctx, agentID)
		t.Fatalf("等待 Worker 远端 Agent 开启回合超时: pm=%+v exp=%+v err=%v", pmResp.Msg, exp, eErr)
	}

	openRemoteTurn("op-post-turn-1", "开始第一轮任务")
	cancelKey := mkKey(authorityID+"/agent/"+agentID, "op-remote-cancel-1")
	cancelResp, err := hubSwarm.ControlAgent(ctx, withIdentity(connect.NewRequest(&nervv1.ControlAgentRequest{
		OpKey:   cancelKey,
		AgentId: agentID,
		Action:  nervv1.AgentControlAction_AGENT_CONTROL_ACTION_CANCEL_TURN,
	}), authorityID, subjectID, ownerID))
	if err != nil || cancelResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Hub 远程 ControlAgent(CANCEL_TURN) 失败: resp=%+v err=%v", cancelResp, err)
	}
	dl := time.Now().Add(5 * time.Second)
	for time.Now().Before(dl) {
		if exp, eErr := worker.Runtime.Runner.Explain(ctx, agentID); eErr == nil && !exp.GetTurnOpen() {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if exp, eErr := worker.Runtime.Runner.Explain(ctx, agentID); eErr != nil || exp.GetTurnOpen() {
		t.Fatalf("远程 ControlAgent(CANCEL_TURN) 后 Worker 回合未关闭: exp=%+v err=%v", exp, eErr)
	}

	// 7. 远程 RespawnFromHandoff + 投影更新（新 run_epoch/instance_id）+ OpKey 幂等重放不二次换代。
	respawnKey := mkKey(authorityID+"/agent/"+agentID, "op-remote-respawn-1")
	respawnReq := &nervv1.ControlAgentRequest{
		OpKey:   respawnKey,
		AgentId: agentID,
		Action:  nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RESPAWN_FROM_HANDOFF,
	}
	respawnResp, err := hubSwarm.ControlAgent(ctx, withIdentity(connect.NewRequest(respawnReq), authorityID, subjectID, ownerID))
	if err != nil || respawnResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Hub 远程 RespawnFromHandoff 失败: resp=%+v err=%v", respawnResp, err)
	}
	newAg := respawnResp.Msg.GetAgent()
	if newAg == nil || newAg.GetRunEpoch() != 2 || newAg.GetInstanceId() == "" || newAg.GetInstanceId() == oldInstanceID ||
		newAg.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING {
		t.Fatalf("RespawnFromHandoff 必须递增 run_epoch=2 并切换 instance_id，实际: %+v", newAg)
	}
	wAfterRespawn, err := worker.Runtime.Runner.GetAgent(ctx, agentID)
	if err != nil || wAfterRespawn.Agent.GetRunEpoch() != 2 || wAfterRespawn.Agent.GetInstanceId() != newAg.GetInstanceId() {
		t.Fatalf("Worker Runner 换代状态不一致: rec=%+v err=%v", wAfterRespawn, err)
	}
	listedAfterRespawn, err := hubSwarm.ListAgents(ctx, withIdentity(connect.NewRequest(&nervv1.ListAgentsRequest{SwarmId: swarmID}), authorityID, subjectID, ownerID))
	if err != nil || len(listedAfterRespawn.Msg.GetAgents()) != 1 ||
		listedAfterRespawn.Msg.GetAgents()[0].GetRunEpoch() != 2 ||
		listedAfterRespawn.Msg.GetAgents()[0].GetInstanceId() != newAg.GetInstanceId() {
		t.Fatalf("Hub 投影未更新 Respawn 新 run_epoch/instance_id: %+v err=%v", listedAfterRespawn, err)
	}
	// 同 OpKey 重放必须返回同一代次（绝不升至 run_epoch=3）。
	respawnReplay, err := hubSwarm.ControlAgent(ctx, withIdentity(connect.NewRequest(respawnReq), authorityID, subjectID, ownerID))
	if err != nil || respawnReplay.Msg.GetAgent().GetRunEpoch() != 2 || respawnReplay.Msg.GetAgent().GetInstanceId() != newAg.GetInstanceId() {
		t.Fatalf("RespawnFromHandoff 同键重放不应二次换代: resp=%+v err=%v", respawnReplay, err)
	}

	// 验证换代后的 run_epoch=2 实例可接收新消息开轮，并经独立 SwarmService.CancelTurn 跨节点取消。
	openRemoteTurn("op-post-turn-2", "换代后第二轮任务")
	ctResp, err := hubSwarm.CancelTurn(ctx, withIdentity(connect.NewRequest(&nervv1.CancelTurnRequest{
		OpKey:   mkKey(authorityID+"/agent/"+agentID, "op-remote-cancel-rpc-2"),
		AgentId: agentID,
	}), authorityID, subjectID, ownerID))
	if err != nil || ctResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Hub 远程 SwarmService.CancelTurn 失败: resp=%+v err=%v", ctResp, err)
	}

	// 跨 Owner ControlAgent 硬拒。
	if _, err := hubSwarm.ControlAgent(ctx, withIdentity(connect.NewRequest(&nervv1.ControlAgentRequest{
		OpKey:   &nervv1.OpKey{Issuer: authorityID, SubjectId: "human:bob", TargetScope: authorityID + "/agent/" + agentID, OpId: "op-kill-xowner"},
		AgentId: agentID,
		Action:  nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL,
	}), authorityID, "human:bob", "owner_bob")); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("跨 Owner ControlAgent 必须返回 PermissionDenied，实际: %v", err)
	}

	// 8. 远程 Kill + 真实确认后更新 DEAD 投影 + OpKey 幂等重放。
	killKey := mkKey(authorityID+"/agent/"+agentID, "op-remote-kill-1")
	killReq := &nervv1.ControlAgentRequest{
		OpKey:   killKey,
		AgentId: agentID,
		Action:  nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL,
	}
	killResp, err := hubSwarm.ControlAgent(ctx, withIdentity(connect.NewRequest(killReq), authorityID, subjectID, ownerID))
	if err != nil || killResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED ||
		killResp.Msg.GetAgent().GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
		t.Fatalf("Hub 远程 Kill 失败: resp=%+v err=%v", killResp, err)
	}
	if wDead, err := worker.Runtime.Runner.GetAgent(ctx, agentID); err != nil || wDead.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
		t.Fatalf("Worker Runner 必须确认进入 DEAD: rec=%+v err=%v", wDead, err)
	}
	listedDead, err := hubSwarm.ListAgents(ctx, withIdentity(connect.NewRequest(&nervv1.ListAgentsRequest{SwarmId: swarmID}), authorityID, subjectID, ownerID))
	if err != nil || len(listedDead.Msg.GetAgents()) != 1 || listedDead.Msg.GetAgents()[0].GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
		t.Fatalf("Hub 投影必须更新为 DEAD: %+v err=%v", listedDead, err)
	}
	killReplay, err := hubSwarm.ControlAgent(ctx, withIdentity(connect.NewRequest(killReq), authorityID, subjectID, ownerID))
	if err != nil || killReplay.Msg.GetAgent().GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
		t.Fatalf("Kill 同键重放失败: resp=%+v err=%v", killReplay, err)
	}

	// 9. P1-14：直投 Node start_agent / control_agent 入口验证三层 RequiredFeatures 未知特性硬拒收。
	assertUnknownFeatureRejected := func(subj, payloadType string, payloadBytes []byte, outerFeats, envFeats []string) {
		t.Helper()
		opk := mkKey(authorityID+"/p1-14", fmt.Sprintf("op-feat-%d", time.Now().UnixNano()))
		env := &nervv1.CanonicalEnvelope{
			ProtocolVersion:  gateway.DefaultProtocolVersion,
			RequiredFeatures: envFeats,
			OpId:             opk.GetOpId(),
			OpKey:            opk,
			AuthorityId:      authorityID,
			PayloadType:      payloadType,
			Payload:          payloadBytes,
		}
		rawEnv, _ := proto.Marshal(env)
		intent := &nervv1.SignedIntent{
			ProtocolVersion:   gateway.DefaultProtocolVersion,
			RequiredFeatures:  outerFeats,
			OpKey:             opk,
			RawEnvelopeBytes:  rawEnv,
			TargetAuthorityId: authorityID,
			SignedAt:          timestamppb.Now(),
		}
		res, err := hub.Transport.ControlBus().Submit(ctx, subj, intent)
		if err != nil {
			t.Fatalf("直投 %s 传输失败: %v", subj, err)
		}
		if res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
			res.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_REQUIRED_FEATURE {
			t.Fatalf("P1-14 违例：%s 未知必选特性必须返 REJECTED(UNSUPPORTED_REQUIRED_FEATURE)，实际: %+v", subj, res)
		}
	}

	startSubj := fmt.Sprintf("nerv.%s.ingress.start_agent.%s", authorityID, workerNodeID)
	controlSubj := fmt.Sprintf("nerv.%s.ingress.control_agent.%s", authorityID, workerNodeID)
	innerBadStart, _ := json.Marshal(remoteStartAgentPayload{RequiredFeatures: []string{"future.unknown.v99"}})
	assertUnknownFeatureRejected(startSubj, payloadTypeStartAgent, innerBadStart, []string{"future.outer.v99"}, nil)
	assertUnknownFeatureRejected(startSubj, payloadTypeStartAgent, innerBadStart, nil, []string{"future.env.v99"})
	assertUnknownFeatureRejected(startSubj, payloadTypeStartAgent, innerBadStart, nil, nil)

	innerBadCtrl, _ := proto.Marshal(&nervv1.ControlAgentRequest{
		OpKey:            mkKey(authorityID+"/p1-14", "op-inner-ctrl"),
		AgentId:          agentID,
		Action:           nervv1.AgentControlAction_AGENT_CONTROL_ACTION_STEER,
		RequiredFeatures: []string{"future.ctrl.v99"},
	})
	assertUnknownFeatureRejected(controlSubj, payloadTypeControlAgent, innerBadCtrl, []string{"future.outer.v99"}, nil)
	assertUnknownFeatureRejected(controlSubj, payloadTypeControlAgent, innerBadCtrl, nil, []string{"future.env.v99"})
	assertUnknownFeatureRejected(controlSubj, payloadTypeControlAgent, innerBadCtrl, nil, nil)

	// 10. S2-P1-07：再启动第二个 Agent，随后关闭 Worker Node，Hub 发起 Kill 必须报错且绝不把 KV 伪标 DEAD。
	sa2, err := hubLife.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:   mkKey(authorityID+"/swarm/"+swarmID, "op-remote-start-2"),
		SwarmId: swarmID,
		NodeId:  workerNodeID,
		Harness: "sdk",
		Role:    "worker",
	}), authorityID, subjectID, ownerID))
	if err != nil {
		t.Fatalf("启动第二个远端 Agent 失败: %v", err)
	}
	ag2ID := sa2.Msg.GetAgent().GetAgentId()

	_ = worker.Close(ctx)
	workerClosed = true
	time.Sleep(150 * time.Millisecond)

	if _, err := hubSwarm.ControlAgent(ctx, withIdentity(connect.NewRequest(&nervv1.ControlAgentRequest{
		OpKey:   mkKey(authorityID+"/agent/"+ag2ID, "op-kill-offline"),
		AgentId: ag2ID,
		Action:  nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL,
	}), authorityID, subjectID, ownerID)); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("目标节点下线后 Kill 必须返回 Unavailable，实际: %v", err)
	}
	var kvAg2 nervv1.Agent
	if err := hub.backend.getProtoKV(ctx, kvBucketAgents, ag2ID, &kvAg2); err != nil {
		t.Fatalf("读取 KV 中 ag2 失败: %v", err)
	}
	if kvAg2.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING {
		t.Fatalf("S2-P1-07 违例：未获节点真实确认时绝不可将 KV 投影改为 DEAD，实际: %s", kvAg2.GetRuntimeState())
	}
}

// TestRemoteAgentDispatch_StandaloneLocalRespawnIdempotency 验证本机执行路径中
// RESPAWN_FROM_HANDOFF 真实换代、KV 投影同步、同键幂等重放不误杀新实例以及跨操作 OpKey 冲突拦截。
func TestRemoteAgentDispatch_StandaloneLocalRespawnIdempotency(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	fd := fakedriver.NewFakeDriver(fakedriver.Config{DriverName: "sdk", SupportsSteer: true})
	reg := shared.NewRegistry()
	_ = reg.Register("sdk", fd)

	solo, err := StartStandalone(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		AuthorityID:          "solo-respawn",
		AuthorityName:        "Solo Respawn",
		NodeID:               "node-solo-r",
		OwnerID:              "owner_alice",
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	}, reg)
	if err != nil {
		t.Fatalf("StartStandalone 失败: %v", err)
	}
	defer solo.Close(context.Background())

	httpCli := &http.Client{Timeout: 10 * time.Second}
	swarmCli := nervv1connect.NewSwarmServiceClient(httpCli, solo.ListenURL)
	lifeCli := nervv1alpha1connect.NewAgentLifecycleServiceClient(httpCli, solo.ListenURL)

	sw, err := swarmCli.StartSwarm(ctx, withIdentity(connect.NewRequest(&nervv1.StartSwarmRequest{
		OpKey:             &nervv1.OpKey{Issuer: "solo-respawn", SubjectId: "human:alice", TargetScope: "solo-respawn/swarm/s1", OpId: "op-sw"},
		InitialBriefTitle: "Solo Respawn Swarm",
	}), "solo-respawn", "human:alice", "owner_alice"))
	if err != nil {
		t.Fatalf("StartSwarm 失败: %v", err)
	}
	swarmID := sw.Msg.GetSwarm().GetSwarmId()

	startKey := &nervv1.OpKey{Issuer: "solo-respawn", SubjectId: "human:alice", TargetScope: "solo-respawn/agent/start", OpId: "op-start-local"}
	sa, err := lifeCli.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:   startKey,
		SwarmId: swarmID,
		NodeId:  "node-solo-r",
		Harness: "sdk",
		Role:    "worker",
	}), "solo-respawn", "human:alice", "owner_alice"))
	if err != nil {
		t.Fatalf("StartAgent 失败: %v", err)
	}
	agID := sa.Msg.GetAgent().GetAgentId()
	inst1 := sa.Msg.GetAgent().GetInstanceId()

	// 复用 StartAgent 的 OpKey 发起 RESPAWN_FROM_HANDOFF 必须冲突。
	if _, err := swarmCli.ControlAgent(ctx, withIdentity(connect.NewRequest(&nervv1.ControlAgentRequest{
		OpKey:   startKey,
		AgentId: agID,
		Action:  nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RESPAWN_FROM_HANDOFF,
	}), "solo-respawn", "human:alice", "owner_alice")); connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatalf("复用 StartAgent OpKey 执行 Respawn 应返回 AlreadyExists，实际: %v", err)
	}

	respawnKey := &nervv1.OpKey{Issuer: "solo-respawn", SubjectId: "human:alice", TargetScope: "solo-respawn/agent/" + agID, OpId: "op-respawn-local"}
	r1, err := swarmCli.ControlAgent(ctx, withIdentity(connect.NewRequest(&nervv1.ControlAgentRequest{
		OpKey:   respawnKey,
		AgentId: agID,
		Action:  nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RESPAWN_FROM_HANDOFF,
	}), "solo-respawn", "human:alice", "owner_alice"))
	if err != nil || r1.Msg.GetAgent().GetRunEpoch() != 2 || r1.Msg.GetAgent().GetInstanceId() == inst1 {
		t.Fatalf("本机 RespawnFromHandoff 失败: resp=%+v err=%v", r1, err)
	}
	inst2 := r1.Msg.GetAgent().GetInstanceId()

	// 同 OpKey 重放绝不可再次换代或误杀 run_epoch=2 新实例。
	r2, err := swarmCli.ControlAgent(ctx, withIdentity(connect.NewRequest(&nervv1.ControlAgentRequest{
		OpKey:   respawnKey,
		AgentId: agID,
		Action:  nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RESPAWN_FROM_HANDOFF,
	}), "solo-respawn", "human:alice", "owner_alice"))
	if err != nil || r2.Msg.GetAgent().GetRunEpoch() != 2 || r2.Msg.GetAgent().GetInstanceId() != inst2 {
		t.Fatalf("本机 RespawnFromHandoff 同键重放异常: resp=%+v err=%v", r2, err)
	}
}
