package app

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/drivers/shared"
	"github.com/nerv-project/nerv/internal/gateway"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
)

// TestEmergencyStop_TerminatesExternalBridgedCoordinator 验证按 swarm_id 执行 EmergencyStop 时：
// 1. Hub 侧除向 Worker Node 广播急停控制帧外，同步将本 Swarm 下无托管 Supervisor 的
//    OWNERSHIP_MODE_BRIDGED / external_host=true Agent 推进至 RUNTIME_STATE_DEAD 并推送 AgentPresence；
// 2. 其他 Swarm 的外部协调员不受影响；
// 3. Standalone 侧按 swarm_id 执行 EmergencyStop 同样将外部 Coordinator 置 DEAD 并吊销本机 MCP 能力代理令牌。
func TestEmergencyStop_TerminatesExternalBridgedCoordinator(t *testing.T) {
	t.Run("hub_swarm_stop_cleans_external_bridged_coordinators", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		tmp := t.TempDir()
		repoDir := initTempGitRepo(t, filepath.Join(tmp, "hub-stop-ext-repo"))

		drvB := newScenarioDriver("sdk", nil)
		regB := shared.NewRegistry()
		if err := regB.Register("sdk", drvB); err != nil {
			t.Fatal(err)
		}
		c := startScenarioCluster(t, ctx, scenarioClusterOpts{
			authID:       "hub-stop-ext",
			nodeBDrivers: regB,
		})

		// 1. 在目标 Swarm 登记两个外部 BRIDGED Coordinator：一个绑定 Hub 节点（复现 #90 实机场景），一个绑定 Worker 节点。
		sessHubNode, err := c.hub.AttachExternalCoordinator(ctx, ExternalCoordinatorRequest{
			OwnerID:   c.ownerID,
			WorkDir:   repoDir,
			NodeID:    c.hub.Config.NodeID,
			AgentName: "coord-hub",
			Harness:   "codex",
		})
		if err != nil {
			t.Fatalf("AttachExternalCoordinator(hub node) 失败: %v", err)
		}
		sessWorkerNode, err := c.hub.AttachExternalCoordinator(ctx, ExternalCoordinatorRequest{
			OwnerID:   c.ownerID,
			ProjectID: sessHubNode.ProjectID,
			SwarmID:   sessHubNode.SwarmID,
			WorkDir:   repoDir,
			NodeID:    c.nodeBID,
			AgentName: "coord-worker-node",
			Harness:   "codex",
		})
		if err != nil {
			t.Fatalf("AttachExternalCoordinator(worker node) 失败: %v", err)
		}

		// 2. 在另一无关 Swarm 登记对照组外部 Coordinator，验证急停不会误伤其他群。
		sessOther, err := c.hub.AttachExternalCoordinator(ctx, ExternalCoordinatorRequest{
			OwnerID:   c.ownerID,
			WorkDir:   repoDir,
			NodeID:    c.hub.Config.NodeID,
			AgentName: "coord-other",
			Harness:   "codex",
		})
		if err != nil {
			t.Fatalf("AttachExternalCoordinator(other swarm) 失败: %v", err)
		}

		// 3. 订阅目标 Swarm 看板 TailScope，验证急停同步推送 DEAD 在线态变更。
		_, presCh, tailCancel := c.subscribeTailScope(ctx, "board://"+c.authorityID+"/"+sessHubNode.SwarmID+"/1")
		defer tailCancel()

		// 4. 按目标 swarm_id 发起 EmergencyStop（与 nerv_swarm(action="stop") 完全同路径）。
		stopResp, err := c.swarmCli.EmergencyStop(ctx, withIdentity(connect.NewRequest(&nervv1.EmergencyStopRequest{
			OpKey:   c.nextOpKey(c.authorityID+"/swarm/"+sessHubNode.SwarmID, "op-stop-ext-swarm"),
			SwarmId: sessHubNode.SwarmID,
			Reason:  "stop swarm and retire external bridged coordinators",
		}), c.authorityID, c.subjectID, c.ownerID))
		if err != nil {
			t.Fatalf("Hub EmergencyStop(swarm_id) 失败: %v", err)
		}
		if stopResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("Hub EmergencyStop 应被接受，实际: %+v", stopResp.Msg)
		}

		// 5. 立即校验 kvBucketAgents 与 ListAgents：目标群外部协调员均已转 DEAD，对照群仍保持 WAITING。
		for _, id := range []string{sessHubNode.AgentID, sessWorkerNode.AgentID} {
			var kvAg nervv1.Agent
			if err := c.hub.backend.getProtoKV(ctx, kvBucketAgents, id, &kvAg); err != nil {
				t.Fatalf("读取外部协调员 %s KV 记录失败: %v", id, err)
			}
			if kvAg.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
				t.Fatalf("EmergencyStop 后外部协调员 %s 应立即转 DEAD，实际: %v", id, kvAg.GetRuntimeState())
			}
		}
		var otherKV nervv1.Agent
		if err := c.hub.backend.getProtoKV(ctx, kvBucketAgents, sessOther.AgentID, &otherKV); err != nil {
			t.Fatalf("读取对照外部协调员 KV 记录失败: %v", err)
		}
		if otherKV.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING {
			t.Fatalf("非目标 Swarm 的外部协调员不应被误杀，实际: %v", otherKV.GetRuntimeState())
		}

		// 6. 校验 GetMeshOverview 目标 Swarm waiting_agents==0 且 status_badge=="stopped"。
		ovResp, err := c.swarmCli.GetMeshOverview(ctx, withIdentity(connect.NewRequest(&nervv1.GetMeshOverviewRequest{}), c.authorityID, c.subjectID, c.ownerID))
		if err != nil {
			t.Fatalf("GetMeshOverview 失败: %v", err)
		}
		foundTargetSwarm := false
		for _, sw := range ovResp.Msg.GetSwarms() {
			if sw.GetSwarmId() == sessHubNode.SwarmID {
				foundTargetSwarm = true
				if sw.GetStatusBadge() != "stopped" || sw.GetWaitingAgents() != 0 {
					t.Fatalf("停群后 GetMeshOverview 不应再残留 waiting 外部协调员: %+v", sw)
				}
			}
		}
		if !foundTargetSwarm {
			t.Fatalf("GetMeshOverview 缺少目标 Swarm %s", sessHubNode.SwarmID)
		}

		// 7. 校验 TailScope 收到两个外部协调员的 DEAD 在线态推送。
		seenDead := map[string]bool{}
		dl := time.After(3 * time.Second)
		for !(seenDead[sessHubNode.AgentID] && seenDead[sessWorkerNode.AgentID]) {
			select {
			case p := <-presCh:
				if p.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD {
					seenDead[p.GetAgentId()] = true
				}
			case <-dl:
				t.Fatalf("TailScope 未收到全部外部协调员的 DEAD 推送: seen=%+v", seenDead)
			}
		}
	})

	t.Run("standalone_swarm_stop_terminates_and_revokes_mcp_token", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		tmp := t.TempDir()
		repoDir := initTempGitRepo(t, filepath.Join(tmp, "solo-stop-ext-repo"))

		reg := shared.NewRegistry()
		if err := reg.Register("sdk", newScenarioDriver("sdk", nil)); err != nil {
			t.Fatal(err)
		}
		solo, err := StartStandalone(ctx, CommonFlags{
			DataDir:              filepath.Join(tmp, "solo-data"),
			ListenAddr:           "127.0.0.1:0",
			MCPListenAddr:        "127.0.0.1:0",
			NATSAddr:             "127.0.0.1:0",
			AuthorityID:          "solo-stop-ext",
			NodeID:               "node-solo-stop-ext",
			OwnerID:              "owner_alice",
			LocalTrustOnly:       true,
			TrustIdentityHeaders: true,
		}, reg)
		if err != nil {
			t.Fatalf("StartStandalone 失败: %v", err)
		}
		defer solo.Close(context.Background())

		sess, err := solo.AttachExternalCoordinator(ctx, ExternalCoordinatorRequest{
			OwnerID:        "owner_alice",
			WorkDir:        repoDir,
			Harness:        "codex",
			PermissionMode: nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE,
		})
		if err != nil {
			t.Fatalf("Standalone AttachExternalCoordinator 失败: %v", err)
		}
		if !solo.backend.mcpProxy.HasAgent(sess.AgentID) {
			t.Fatal("绑定后本机 mcpProxy 应已签发外部协调员能力令牌")
		}

		authCtx := gateway.WithAuthContext(ctx, gateway.AuthContext{
			Principal: &nervv1.Principal{
				Issuer:    "solo-stop-ext",
				SubjectId: "human:alice",
				OwnerId:   "owner_alice",
				NodeId:    "node-solo-stop-ext",
			},
		})
		stopResp, err := solo.backend.EmergencyStop(authCtx, &nervv1.EmergencyStopRequest{
			OpKey: &nervv1.OpKey{
				Issuer:      "solo-stop-ext",
				SubjectId:   "human:alice",
				TargetScope: "solo-stop-ext/swarm/" + sess.SwarmID,
				OpId:        "op-solo-stop-ext",
			},
			SwarmId: sess.SwarmID,
			Reason:  "standalone swarm stop",
		})
		if err != nil || stopResp.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("Standalone EmergencyStop 失败: resp=%+v err=%v", stopResp, err)
		}

		var kvAg nervv1.Agent
		if err := solo.backend.getProtoKV(ctx, kvBucketAgents, sess.AgentID, &kvAg); err != nil {
			t.Fatalf("读取 Standalone 外部协调员失败: %v", err)
		}
		if kvAg.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
			t.Fatalf("Standalone EmergencyStop 后外部协调员应立即转 DEAD，实际: %v", kvAg.GetRuntimeState())
		}
		if solo.backend.mcpProxy.HasAgent(sess.AgentID) {
			t.Fatal("Standalone EmergencyStop 后必须吊销外部协调员本机 MCP 能力代理令牌")
		}
	})
}
