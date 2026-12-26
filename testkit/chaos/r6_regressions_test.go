package chaos_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/app"
	"github.com/nerv-project/nerv/internal/drivers/sdk"
	"github.com/nerv-project/nerv/internal/drivers/shared"
	"github.com/nerv-project/nerv/internal/runtime/mcp"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/testkit/harness"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestChaosR6_BlindRoundCommittingZeroLeakAndPostRevealWakeup 回归验证 R6-P0-01（Standalone 与双进程 Hub+Node 双形态）：
//  1. 建立两人盲评会议室（主持人 mod-alice 与真实受管 SDK Worker worker-1 均具投票席位），worker-1 经独立 OS nervd holder
//     与真实 MCP `/mcp/v1/worker` 泊停于 WAITING（mentions_only=false）；
//  2. 提交期（COMMITTING）：仅 mod-alice 提交 ROUND_ENTRY（故意含显式 ExplicitMentions: ["worker-1"] 与原文），尚未揭晓：
//     - 公开查询返回 COMMITTING 且零正文；
//     - worker-1 驱动零收到任何包含盲交原文的帧，严格保持 WAITING / !turn_open（绝不提前泄露或唤醒）；
//  3. 翻面后（REVEALED）：mod-alice 合法触发 REVEAL_ROUND(round=1)：
//     - 公开查询返回 REVEALED 且可见已揭晓正文；
//     - 生产投递泵按 included_refs 正常唤醒 worker-1 进入 WORKING / turn_open=true，驱动收到揭晓正文。
func TestChaosR6_BlindRoundCommittingZeroLeakAndPostRevealWakeup(t *testing.T) {
	dBin, _ := buildChaosBinaries(t)

	for _, mode := range []harness.ClusterMode{harness.ModeStandalone, harness.ModeDualProcess} {
		t.Run(string(mode), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
			defer cancel()

			authorityID := "hub-r6-blind"
			swarmID := "swarm-r6-blind"
			roomID := "room-r6-blind"
			ownerID := "owner-alice"
			nodeID := "node-r6-blind"
			modID := "mod-alice"
			workerID := "worker-1"

			var hubURL, hubLeafURL string
			if mode == harness.ModeDualProcess {
				hubAddr := harness.ReserveLoopbackPort(t)
				natsAddr := harness.ReserveLoopbackPort(t)
				leafAddr := harness.ReserveLoopbackPort(t)
				seqUser := "nerv_sequencer"
				seqPass := "r6-blind-pass"

				proc := harness.StartManagedProcess(t, harness.ManagedProcessSpec{
					Name:   "nervd-hub-r6-blind",
					Binary: dBin,
					Args: []string{
						"hub",
						"--data-dir", t.TempDir(),
						"--listen", hubAddr,
						"--nats-listen", natsAddr,
						"--leaf-listen", leafAddr,
						"--nats-user", seqUser,
						"--nats-pass", seqPass,
						"--authority-id", authorityID,
						"--authority-name", "R6 Blind Hub",
						"--node-id", "hub-r6-blind-proc",
						"--owner-id", ownerID,
						"--local-trust-only",
					},
					ReadyAddr:  hubAddr,
					ReadyDelay: 10 * time.Second,
				})
				wCtx, wCancel := context.WithTimeout(ctx, 8*time.Second)
				defer wCancel()
				if err := harness.WaitTCPReady(wCtx, leafAddr); err != nil {
					t.Fatalf("等待 Hub LeafNode 就绪失败: %v\nstderr=%s", err, proc.Stderr())
				}
				hubURL = "http://" + hubAddr
				hubLeafURL = fmt.Sprintf("nats-leaf://%s:%s@%s", seqUser, seqPass, leafAddr)
			}

			nodeData := t.TempDir()
			realSDK := sdk.New(
				sdk.WithStateRootDir(filepath.Join(nodeData, "sdk-holder")),
				sdk.WithOwnerNode(ownerID, nodeID),
				sdk.WithNativeSteer(true),
				sdk.WithHolderBinary(dBin),
			)
			recDrv := newPerAgentSubmitRecorder(realSDK)
			reg := shared.NewRegistry()
			if err := reg.Register("sdk", recDrv); err != nil {
				t.Fatalf("注册 sdk 驱动失败: %v", err)
			}

			nodeCfg := app.CommonFlags{
				DataDir:        nodeData,
				ListenAddr:     "127.0.0.1:0",
				MCPListenAddr:  "127.0.0.1:0",
				NATSAddr:       "127.0.0.1:0",
				HubNATSURL:     hubLeafURL,
				AuthorityID:    authorityID,
				AuthorityName:  "R6 Blind Authority",
				NodeID:         nodeID,
				OwnerID:        ownerID,
				LocalTrustOnly: true,
			}

			var inst *app.NodeInstance
			var err error
			if mode == harness.ModeStandalone {
				inst, err = app.StartStandalone(ctx, nodeCfg, reg)
			} else {
				inst, err = app.StartNode(ctx, nodeCfg, reg)
			}
			if err != nil {
				t.Fatalf("启动 %s 节点失败: %v", mode, err)
			}
			if mode == harness.ModeStandalone {
				hubURL = inst.ListenURL
			}

			tag := fmt.Sprintf("inst-r6-blind-%s-%d", workerID, time.Now().UnixNano())
			spawnSpec := testSDKWorkerSpawnSpec(t, tag)
			spawnSpec.UseHolder = true
			spawnSpec.McpEndpointURL = inst.MCPURL + mcp.PathWorker
			spawnSpec.ExtraEnv["NERV_CHAOS_R6_BLIND_TAG"] = tag

			ag, res, err := inst.Runtime.Runner.StartAgent(ctx, &nervv1.OpKey{
				Issuer: authorityID, SubjectId: "coordinator", TargetScope: authorityID + "/swarm/" + swarmID, OpId: "start-r6-worker",
			}, spi.AgentStartSpec{
				Agent: &nervv1.Agent{
					AgentId:    workerID,
					SwarmId:    swarmID,
					OwnerId:    ownerID,
					NodeId:     nodeID,
					Role:       "worker",
					Harness:    "sdk",
					Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
					TrustTier:  nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN,
					PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
				},
				SpawnSpec:  spawnSpec,
				McpBaseURL: inst.MCPURL,
			})
			if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
				_ = inst.Close(context.Background())
				t.Fatalf("StartAgent 失败: res=%+v err=%v", res, err)
			}

			var childPID, holderPID int32
			pidDL := time.Now().Add(3 * time.Second)
			for time.Now().Before(pidDL) {
				if pid := findLiveChildPIDByEnvTag("NERV_CHAOS_R6_BLIND_TAG=" + tag); pid > 0 {
					childPID = pid
					holderPID, _ = readParentProcessCmdline(pid)
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			t.Cleanup(func() {
				_, _ = inst.Runtime.Runner.KillAgent(context.Background(), &nervv1.OpKey{
					Issuer: authorityID, SubjectId: ownerID, TargetScope: "node/cleanup", OpId: "cleanup-r6-blind",
				}, workerID, spi.CloseTerminateOwned)
				_ = inst.Close(context.Background())
				waitPIDExited(childPID, 2*time.Second)
				waitPIDExited(holderPID, 2*time.Second)
			})

			// 走真实初始回合 + 真实 MCP /mcp/v1/worker swarm_park(mentions_only=false) + 真实 Steer 关轮进入 WAITING
			if err := inst.Runtime.Runner.EnqueueEvent(ctx, workerID, &nervv1.DeliveryFrame{
				FrameVersion: "v1", AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_PEER,
				From: "coordinator", OwnerId: ownerID, Trust: "same_owner_open",
				Payload: []byte("wait_steer:r6-blind-boot"),
			}); err != nil {
				t.Fatalf("启动初始回合失败: %v", err)
			}
			openDL := time.Now().Add(6 * time.Second)
			for time.Now().Before(openDL) {
				if exp, err := inst.Runtime.Runner.Explain(ctx, workerID); err == nil &&
					exp.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WORKING && exp.GetTurnOpen() {
					break
				}
				time.Sleep(15 * time.Millisecond)
			}
			mcpBody, _ := json.Marshal(map[string]any{
				"jsonrpc": "2.0", "id": 1, "method": "tools/call",
				"params": map[string]any{"name": "swarm_park", "arguments": map[string]any{"mentions_only": false}},
			})
			mcpReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, inst.MCPURL+mcp.PathWorker, strings.NewReader(string(mcpBody)))
			mcpReq.Header.Set("Content-Type", "application/json")
			mcpReq.Header.Set(mcp.HeaderAgentID, workerID)
			mcpReq.Header.Set(mcp.HeaderInstanceID, ag.GetInstanceId())
			mcpReq.Header.Set(mcp.HeaderRunEpoch, fmt.Sprintf("%d", ag.GetRunEpoch()))
			mcpResp, err := http.DefaultClient.Do(mcpReq)
			if err != nil {
				t.Fatalf("MCP swarm_park 失败: %v", err)
			}
			rawMCP, _ := io.ReadAll(mcpResp.Body)
			_ = mcpResp.Body.Close()
			if mcpResp.StatusCode != http.StatusOK {
				t.Fatalf("MCP swarm_park HTTP %d: %s", mcpResp.StatusCode, string(rawMCP))
			}
			if _, err := inst.Runtime.Runner.Steer(ctx, &nervv1.OpKey{
				Issuer: authorityID, SubjectId: ownerID, TargetScope: authorityID + "/swarm/" + swarmID, OpId: "r6-blind-done",
			}, workerID, &nervv1.DeliveryFrame{Payload: []byte("done")}); err != nil {
				t.Fatalf("Steer 结束初始回合失败: %v", err)
			}
			idleDL := time.Now().Add(6 * time.Second)
			for time.Now().Before(idleDL) {
				if exp, err := inst.Runtime.Runner.Explain(ctx, workerID); err == nil &&
					exp.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WAITING && !exp.GetTurnOpen() {
					break
				}
				time.Sleep(15 * time.Millisecond)
			}

			collabCli := nervv1connect.NewCollabServiceClient(&http.Client{Timeout: 8 * time.Second}, hubURL)
			setActor := func(h http.Header, subject string) {
				h.Set("X-Nerv-Issuer", authorityID)
				h.Set("X-Nerv-Subject", subject)
				h.Set("X-Nerv-Owner", ownerID)
			}

			// 1. 创建 room_blind_round 会议室并开启第 1 轮
			createReq := connect.NewRequest(&nervv1.CreateRoomRequest{
				OpKey: &nervv1.OpKey{
					Issuer: authorityID, SubjectId: modID, TargetScope: authorityID + "/room/" + roomID, OpId: "op-r6-create-room",
				},
				Config: &nervv1.ScopeConfig{
					Preset:         "room_blind_round",
					ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
					ScopeId:        roomID,
					Topic:          "R6 blind round commit visibility gate",
					MembershipMode: nervv1.MembershipMode_MEMBERSHIP_MODE_EXPLICIT_INVITE,
					WakePolicy:     nervv1.WakePolicy_WAKE_POLICY_ALL_MEMBERS,
					Rhythm:         nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND,
					EscrowEnabled:  true,
					Participants: []*nervv1.RoomParticipant{
						{
							ParticipantId: modID,
							Principal:     &nervv1.Principal{Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN, SubjectId: modID, OwnerId: ownerID},
							Role:          nervv1.RoomRole_ROOM_ROLE_MODERATOR,
						},
						{
							ParticipantId: workerID,
							Principal:     &nervv1.Principal{Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT, SubjectId: workerID, OwnerId: ownerID},
							Role:          nervv1.RoomRole_ROOM_ROLE_VOTER,
						},
					},
				},
			})
			setActor(createReq.Header(), modID)
			createResp, err := collabCli.CreateRoom(ctx, createReq)
			if err != nil || createResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
				t.Fatalf("CreateRoom 失败: resp=%+v err=%v", createResp, err)
			}
			roomScopeRef := createResp.Msg.GetRoomScopeRef()
			stableScope, err := spi.StableScopeFromURI(roomScopeRef)
			if err != nil {
				t.Fatalf("StableScopeFromURI(%q) 失败: %v", roomScopeRef, err)
			}

			openReq := connect.NewRequest(&nervv1.ControlRoomRequest{
				OpKey:        &nervv1.OpKey{Issuer: authorityID, SubjectId: modID, TargetScope: stableScope, OpId: "op-r6-open-r1"},
				RoomScopeRef: roomScopeRef,
				Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_OPEN_ROUND,
				Round:        1,
				RoundSpec: &nervv1.BlindRoundOpenSpec{
					Round:       1,
					PhaseRev:    1,
					PromptRef:   "r6-blind-prompt-1",
					Voters:      []string{modID, workerID},
					MinQuorum:   1,
					Deadline:    timestamppb.New(time.Now().Add(5 * time.Minute)),
					OnShortfall: nervv1.ShortfallPolicy_SHORTFALL_POLICY_VOID,
					EarlyReveal: nervv1.EarlyRevealPolicy_EARLY_REVEAL_POLICY_MODERATOR_AFTER_OWN_COMMIT,
				},
			})
			setActor(openReq.Header(), modID)
			if openResp, err := collabCli.ControlRoom(ctx, openReq); err != nil || openResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
				t.Fatalf("开启盲评第 1 轮失败: resp=%+v err=%v", openResp, err)
			}

			// 2. 提交期（COMMITTING）：mod-alice 提交带 @worker-1 显式提及的盲交原文，尚未揭晓！
			const blindSecret = "wait_steer:blind-secret-r6-fixture"
			submitReq := connect.NewRequest(&nervv1.PostMessageRequest{
				OpKey:            &nervv1.OpKey{Issuer: authorityID, SubjectId: modID, TargetScope: stableScope, OpId: "op-r6-blind-commit"},
				ScopeRef:         roomScopeRef,
				Intent:           nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY,
				Round:            1,
				Body:             blindSecret,
				ExplicitMentions: []string{workerID},
			})
			setActor(submitReq.Header(), modID)
			if subResp, err := collabCli.PostMessage(ctx, submitReq); err != nil || subResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
				t.Fatalf("提交盲交失败: resp=%+v err=%v", subResp, err)
			}

			// 给予生产投递泵充足观察窗口：COMMITTING 阶段绝不可泄露原文或唤醒未交卷 worker-1！
			time.Sleep(600 * time.Millisecond)

			readPreReq := connect.NewRequest(&nervv1.ReadMessagesRequest{ScopeRef: roomScopeRef, Limit: 50})
			setActor(readPreReq.Header(), workerID)
			readPreResp, err := collabCli.ReadMessages(ctx, readPreReq)
			if err != nil {
				t.Fatalf("揭晓前 ReadMessages 失败: %v", err)
			}
			if st := readPreResp.Msg.GetRoomState(); st == nil || st.GetPhase() != nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_COMMITTING {
				t.Fatalf("揭晓前会议室应处于 COMMITTING，实际 room_state=%+v", st)
			}
			for _, m := range readPreResp.Msg.GetMessages() {
				if strings.Contains(m.GetBody(), blindSecret) {
					t.Fatalf("R6-P0-01 违例：盲评提交期公开查询泄露原文: %+v", m)
				}
			}

			preExp, err := inst.Runtime.Runner.Explain(ctx, workerID)
			if err != nil {
				t.Fatalf("Explain(%s) 失败: %v", workerID, err)
			}
			if preExp.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING || preExp.GetTurnOpen() {
				t.Fatalf("R6-P0-01 违例：盲评 COMMITTING 阶段提前唤醒了未交卷 %s (state=%v turn_open=%v)", workerID, preExp.GetRuntimeState(), preExp.GetTurnOpen())
			}
			if recDrv.ContainsPayload(ag.GetInstanceId(), blindSecret) {
				t.Fatalf("R6-P0-01 违例：盲评 COMMITTING 阶段把原文直接投递进了未交卷 %s 的驱动输入！", workerID)
			}

			// 3. 翻面后（REVEALED）：主持人合法触发 REVEAL_ROUND(round=1) -> 公开可见且按 included_refs 正常唤醒 worker-1！
			revReq := connect.NewRequest(&nervv1.ControlRoomRequest{
				OpKey:        &nervv1.OpKey{Issuer: authorityID, SubjectId: modID, TargetScope: stableScope, OpId: "op-r6-reveal-r1"},
				RoomScopeRef: roomScopeRef,
				Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_REVEAL_ROUND,
				Round:        1,
			})
			setActor(revReq.Header(), modID)
			if revResp, err := collabCli.ControlRoom(ctx, revReq); err != nil || revResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
				t.Fatalf("REVEAL_ROUND(round=1) 失败: resp=%+v err=%v", revResp, err)
			}

			readPostReq := connect.NewRequest(&nervv1.ReadMessagesRequest{ScopeRef: roomScopeRef, Limit: 50})
			setActor(readPostReq.Header(), workerID)
			readPostResp, err := collabCli.ReadMessages(ctx, readPostReq)
			if err != nil {
				t.Fatalf("揭晓后 ReadMessages 失败: %v", err)
			}
			if st := readPostResp.Msg.GetRoomState(); st == nil || st.GetPhase() != nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_REVEALED {
				t.Fatalf("揭晓后会议室应处于 REVEALED，实际 room_state=%+v", st)
			}
			foundInPublic := false
			for _, m := range readPostResp.Msg.GetMessages() {
				if strings.Contains(m.GetBody(), blindSecret) {
					foundInPublic = true
					break
				}
			}
			if !foundInPublic {
				t.Fatalf("翻面后公开消息流未包含已揭晓正文 %q: msgs=%+v", blindSecret, readPostResp.Msg.GetMessages())
			}

			wakeDL := time.Now().Add(6 * time.Second)
			wokeAfterReveal := false
			for time.Now().Before(wakeDL) {
				if exp, err := inst.Runtime.Runner.Explain(ctx, workerID); err == nil &&
					exp.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WORKING &&
					exp.GetTurnOpen() &&
					recDrv.ContainsPayload(ag.GetInstanceId(), blindSecret) {
					wokeAfterReveal = true
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			if !wokeAfterReveal {
				exp, _ := inst.Runtime.Runner.Explain(ctx, workerID)
				t.Fatalf("盲评翻面后生产投递泵未能按 included_refs 唤醒 %s 并投递揭晓正文: explain=%+v", workerID, exp)
			}
		})
	}
}

// TestChaosR6_CrossScopeStopEpochCollisionTerminatesRunEpoch2 回归验证 P0-05（跨域 stop_epoch=1 碰撞不复用旧 Close 回执）：
//  1. 真实 Standalone + 真实 SDK + 独立 OS nervd holder 启动 w1（run_epoch=1）；
//  2. 经 ConnectRPC EmergencyStop 停止 swarm:sw-r6-stop（获得 STOPPED@1，验证 run_epoch=1 Worker 与 holder 双双退出）；
//  3. 显式 ClearStopScope("swarm:sw-r6-stop", 1) 后，以新实例与 run_epoch=2 重启同名 w1（核验新 Worker PID2 与 holder PID2 存活）；
//  4. 以全新合法 OpKey 经 ConnectRPC EmergencyStop 首次停止 agent:w1（此域本地 stop_epoch 同样为 1！）：
//     - 必须返回 STOPPED + L4 EFFECT_CONFIRMED；
//     - 真实 run_epoch=2 Worker PID2 与独立 OS nervd holder PID2 必须均实际退出（绝不得命中 swarm@1 缓存而漏杀活进程）！
func TestChaosR6_CrossScopeStopEpochCollisionTerminatesRunEpoch2(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()

	dBin, _ := buildChaosBinaries(t)
	authorityID := "hub-r6-stop"
	swarmID := "sw-r6-stop"
	ownerID := "owner-alice"
	nodeID := "node-r6-stop"
	agentID := "w1"
	nodeData := t.TempDir()

	realSDK := sdk.New(
		sdk.WithStateRootDir(filepath.Join(nodeData, "sdk-holder")),
		sdk.WithOwnerNode(ownerID, nodeID),
		sdk.WithNativeSteer(true),
		sdk.WithHolderBinary(dBin),
	)
	reg := shared.NewRegistry()
	if err := reg.Register("sdk", realSDK); err != nil {
		t.Fatalf("注册 sdk 驱动失败: %v", err)
	}

	inst, err := app.StartStandalone(ctx, app.CommonFlags{
		DataDir:        nodeData,
		ListenAddr:     "127.0.0.1:0",
		MCPListenAddr:  "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		AuthorityID:    authorityID,
		AuthorityName:  "R6 Stop Hub",
		NodeID:         nodeID,
		OwnerID:        ownerID,
		LocalTrustOnly: true,
	}, reg)
	if err != nil {
		t.Fatalf("StartStandalone 失败: %v", err)
	}

	var trackedPIDs []int32
	t.Cleanup(func() {
		_, _ = inst.Runtime.Runner.KillAgent(context.Background(), &nervv1.OpKey{
			Issuer: authorityID, SubjectId: ownerID, TargetScope: "node/cleanup", OpId: "cleanup-r6-stop",
		}, agentID, spi.CloseTerminateOwned)
		_ = inst.Close(context.Background())
		for _, pid := range trackedPIDs {
			waitPIDExited(pid, 2*time.Second)
		}
	})

	startEpoch := func(runEpoch uint64, opID string) (childPID, holderPID int32) {
		t.Helper()
		tag := fmt.Sprintf("inst-r6-stop-%s-e%d-%d", agentID, runEpoch, time.Now().UnixNano())
		spawnSpec := testSDKWorkerSpawnSpec(t, tag)
		spawnSpec.UseHolder = true
		spawnSpec.McpEndpointURL = inst.MCPURL + mcp.PathWorker
		spawnSpec.ExtraEnv["NERV_CHAOS_R6_STOP_TAG"] = tag

		_, res, err := inst.Runtime.Runner.StartAgent(ctx, &nervv1.OpKey{
			Issuer: authorityID, SubjectId: "coordinator", TargetScope: authorityID + "/swarm/" + swarmID, OpId: opID,
		}, spi.AgentStartSpec{
			Agent: &nervv1.Agent{
				AgentId:    agentID,
				SwarmId:    swarmID,
				OwnerId:    ownerID,
				NodeId:     nodeID,
				InstanceId: tag,
				RunEpoch:   runEpoch,
				Role:       "worker",
				Harness:    "sdk",
				Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
				TrustTier:  nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN,
				PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
			},
			SpawnSpec:  spawnSpec,
			McpBaseURL: inst.MCPURL,
		})
		if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("StartAgent(run_epoch=%d) 失败: res=%+v err=%v", runEpoch, res, err)
		}
		dl := time.Now().Add(3 * time.Second)
		for time.Now().Before(dl) {
			if pid := findLiveChildPIDByEnvTag("NERV_CHAOS_R6_STOP_TAG=" + tag); pid > 0 {
				childPID = pid
				holderPID, _ = readParentProcessCmdline(pid)
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if childPID <= 0 || syscall.Kill(int(childPID), 0) != nil {
			t.Fatalf("run_epoch=%d 未观测到存活 Worker PID (tag=%s)", runEpoch, tag)
		}
		if holderPID <= 1 || syscall.Kill(int(holderPID), 0) != nil {
			t.Fatalf("run_epoch=%d 未观测到存活独立 nervd holder 父进程 (ppid=%d)", runEpoch, holderPID)
		}
		trackedPIDs = append(trackedPIDs, childPID, holderPID)
		return childPID, holderPID
	}

	swarmCli := nervv1connect.NewSwarmServiceClient(&http.Client{Timeout: 8 * time.Second}, inst.ListenURL)
	callStop := func(opID, targetSwarm, targetAgent string) *nervv1.EmergencyStopResponse {
		t.Helper()
		scope := authorityID + "/swarm/" + targetSwarm
		if targetAgent != "" {
			scope = authorityID + "/agent/" + targetAgent
		}
		req := connect.NewRequest(&nervv1.EmergencyStopRequest{
			OpKey:   &nervv1.OpKey{Issuer: authorityID, SubjectId: ownerID, TargetScope: scope, OpId: opID},
			SwarmId: targetSwarm,
			AgentId: targetAgent,
			Reason:  "r6 cross-scope stop_epoch collision test",
		})
		req.Header().Set("X-Nerv-Issuer", authorityID)
		req.Header().Set("X-Nerv-Subject", ownerID)
		req.Header().Set("X-Nerv-Owner", ownerID)
		resp, err := swarmCli.EmergencyStop(ctx, req)
		if err != nil {
			t.Fatalf("EmergencyStop(%s) 失败: %v", opID, err)
		}
		return resp.Msg
	}

	// 1. 启动 run_epoch=1 并经 RPC 停止 swarm:sw-r6-stop（获得 stop_epoch=1）
	pid1, holder1 := startEpoch(1, "op-start-e1")
	stop1 := callStop("op-stop-swarm-e1", swarmID, "")
	if stop1.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_STOPPED {
		t.Fatalf("首次 swarm STOP 应返回 STOPPED，实际: %+v", stop1)
	}
	waitPIDExited(pid1, 4*time.Second)
	waitPIDExited(holder1, 4*time.Second)
	if syscall.Kill(int(pid1), 0) == nil || syscall.Kill(int(holder1), 0) == nil {
		t.Fatalf("首次 swarm STOP 后 run_epoch=1 进程未退出: child_alive=%v holder_alive=%v",
			syscall.Kill(int(pid1), 0) == nil, syscall.Kill(int(holder1), 0) == nil)
	}

	// 2. 显式解停 swarm:sw-r6-stop，以新实例与 run_epoch=2 重启同名 w1
	if err := inst.Runtime.Runner.ClearStopScope(ctx, "swarm:"+swarmID, 1); err != nil {
		t.Fatalf("ClearStopScope(swarm:%s, 1) 失败: %v", swarmID, err)
	}
	pid2, holder2 := startEpoch(2, "op-start-e2")

	// 3. 以全新合法 OpKey 首次停止 agent:w1（本地 agent:w1 stop_epoch 同样为 1 -> 精确复现跨域 stop_epoch=1 碰撞！）
	stop2 := callStop("op-stop-agent-e1-new", "", agentID)
	if stop2.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_STOPPED {
		t.Fatalf("agent:w1 STOP 应返回 STOPPED，实际: %+v", stop2)
	}
	if rcpt := stop2.GetResult().GetReceipt(); rcpt == nil || rcpt.GetEvidenceLevel() != nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED {
		t.Fatalf("agent:w1 STOP 应返回真 L4 EFFECT_CONFIRMED 回执，实际: %+v", stop2.GetResult())
	}

	// 核验 run_epoch=2 真实 OS Worker 与独立 nervd holder 均实际退出，绝不因命中 swarm@1 旧 Close 缓存而漏杀活进程！
	waitPIDExited(pid2, 4*time.Second)
	waitPIDExited(holder2, 4*time.Second)
	if syscall.Kill(int(pid2), 0) == nil || syscall.Kill(int(holder2), 0) == nil {
		t.Fatalf("P0-05 违例：跨域 stop_epoch=1 碰撞导致 agent:w1 STOP 返回 STOPPED/L4 但 run_epoch=2 进程仍存活！(pid2=%d alive=%v, holder2=%d alive=%v)",
			pid2, syscall.Kill(int(pid2), 0) == nil, holder2, syscall.Kill(int(holder2), 0) == nil)
	}
	exp2, err := inst.Runtime.Runner.Explain(ctx, agentID)
	if err != nil || exp2.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
		t.Fatalf("agent:w1 STOP 后 Runtime 应收敛至 DEAD，实际: exp=%+v err=%v", exp2, err)
	}
}

// TestChaosR7_CrossSwarmDirectMessageZeroWakeup 回归验证第 7 轮跨群 DM 范围校验（Standalone 与双进程 Hub+Node 双形态）：
//  1. worker-1 隶属于 swarm-r7-home（经独立 OS nervd holder 托管并由真实 MCP `/mcp/v1/worker` 泊停于 WAITING，mentions_only=false）；
//  2. 向非所属群 sw-r7-other 提交目标为 worker-1 的 SendDirectMessage：
//     - 无论在写入口被拒或在节点消费端拦截，worker-1 均严格保持 WAITING / !turn_open 且驱动零收到跨群私信正文；
//  3. 正向对照：向所属群 swarm-r7-home 提交目标为 worker-1 的 SendDirectMessage，生产投递泵正常唤醒 worker-1 并送达正文。
func TestChaosR7_CrossSwarmDirectMessageZeroWakeup(t *testing.T) {
	dBin, _ := buildChaosBinaries(t)

	for _, mode := range []harness.ClusterMode{harness.ModeStandalone, harness.ModeDualProcess} {
		t.Run(string(mode), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
			defer cancel()

			authorityID := "hub-r7-xdm"
			homeSwarm := "swarm-r7-home"
			otherSwarm := "sw-r7-other"
			ownerID := "owner-alice"
			nodeID := "node-r7-xdm"
			workerID := "worker-1"

			var hubURL, hubLeafURL string
			if mode == harness.ModeDualProcess {
				hubAddr := harness.ReserveLoopbackPort(t)
				natsAddr := harness.ReserveLoopbackPort(t)
				leafAddr := harness.ReserveLoopbackPort(t)
				seqUser := "nerv_sequencer"
				seqPass := "r7-xdm-pass"

				proc := harness.StartManagedProcess(t, harness.ManagedProcessSpec{
					Name:   "nervd-hub-r7-xdm",
					Binary: dBin,
					Args: []string{
						"hub",
						"--data-dir", t.TempDir(),
						"--listen", hubAddr,
						"--nats-listen", natsAddr,
						"--leaf-listen", leafAddr,
						"--nats-user", seqUser,
						"--nats-pass", seqPass,
						"--authority-id", authorityID,
						"--authority-name", "R7 Cross-Swarm DM Hub",
						"--node-id", "hub-r7-xdm-proc",
						"--owner-id", ownerID,
						"--local-trust-only",
					},
					ReadyAddr:  hubAddr,
					ReadyDelay: 10 * time.Second,
				})
				wCtx, wCancel := context.WithTimeout(ctx, 8*time.Second)
				defer wCancel()
				if err := harness.WaitTCPReady(wCtx, leafAddr); err != nil {
					t.Fatalf("等待 Hub LeafNode 就绪失败: %v\nstderr=%s", err, proc.Stderr())
				}
				hubURL = "http://" + hubAddr
				hubLeafURL = fmt.Sprintf("nats-leaf://%s:%s@%s", seqUser, seqPass, leafAddr)
			}

			nodeData := t.TempDir()
			realSDK := sdk.New(
				sdk.WithStateRootDir(filepath.Join(nodeData, "sdk-holder")),
				sdk.WithOwnerNode(ownerID, nodeID),
				sdk.WithNativeSteer(true),
				sdk.WithHolderBinary(dBin),
			)
			recDrv := newPerAgentSubmitRecorder(realSDK)
			reg := shared.NewRegistry()
			if err := reg.Register("sdk", recDrv); err != nil {
				t.Fatalf("注册 sdk 驱动失败: %v", err)
			}

			nodeCfg := app.CommonFlags{
				DataDir:        nodeData,
				ListenAddr:     "127.0.0.1:0",
				MCPListenAddr:  "127.0.0.1:0",
				NATSAddr:       "127.0.0.1:0",
				HubNATSURL:     hubLeafURL,
				AuthorityID:    authorityID,
				AuthorityName:  "R7 Cross-Swarm DM Authority",
				NodeID:         nodeID,
				OwnerID:        ownerID,
				LocalTrustOnly: true,
			}

			var inst *app.NodeInstance
			var err error
			if mode == harness.ModeStandalone {
				inst, err = app.StartStandalone(ctx, nodeCfg, reg)
			} else {
				inst, err = app.StartNode(ctx, nodeCfg, reg)
			}
			if err != nil {
				t.Fatalf("启动 %s 节点失败: %v", mode, err)
			}
			if mode == harness.ModeStandalone {
				hubURL = inst.ListenURL
			}

			tag := fmt.Sprintf("inst-r7-xdm-%s-%d", workerID, time.Now().UnixNano())
			spawnSpec := testSDKWorkerSpawnSpec(t, tag)
			spawnSpec.UseHolder = true
			spawnSpec.McpEndpointURL = inst.MCPURL + mcp.PathWorker
			spawnSpec.ExtraEnv["NERV_CHAOS_R7_XDM_TAG"] = tag

			ag, res, err := inst.Runtime.Runner.StartAgent(ctx, &nervv1.OpKey{
				Issuer: authorityID, SubjectId: "coordinator", TargetScope: authorityID + "/swarm/" + homeSwarm, OpId: "start-r7-xdm-worker",
			}, spi.AgentStartSpec{
				Agent: &nervv1.Agent{
					AgentId:    workerID,
					SwarmId:    homeSwarm,
					OwnerId:    ownerID,
					NodeId:     nodeID,
					Role:       "worker",
					Harness:    "sdk",
					Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
					TrustTier:  nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN,
					PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
				},
				SpawnSpec:  spawnSpec,
				McpBaseURL: inst.MCPURL,
			})
			if err != nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
				_ = inst.Close(context.Background())
				t.Fatalf("StartAgent 失败: res=%+v err=%v", res, err)
			}

			var childPID, holderPID int32
			pidDL := time.Now().Add(3 * time.Second)
			for time.Now().Before(pidDL) {
				if pid := findLiveChildPIDByEnvTag("NERV_CHAOS_R7_XDM_TAG=" + tag); pid > 0 {
					childPID = pid
					holderPID, _ = readParentProcessCmdline(pid)
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			t.Cleanup(func() {
				_, _ = inst.Runtime.Runner.KillAgent(context.Background(), &nervv1.OpKey{
					Issuer: authorityID, SubjectId: ownerID, TargetScope: "node/cleanup", OpId: "cleanup-r7-xdm",
				}, workerID, spi.CloseTerminateOwned)
				_ = inst.Close(context.Background())
				waitPIDExited(childPID, 2*time.Second)
				waitPIDExited(holderPID, 2*time.Second)
			})

			// 等待节点放置同步将 worker-1 归属群写入权威 KV
			kvDL := time.Now().Add(4 * time.Second)
			for time.Now().Before(kvDL) {
				if entry, kErr := inst.Transport.KVStore().Get(ctx, "nerv_agents", workerID); kErr == nil && len(entry.Value) > 0 {
					break
				}
				time.Sleep(25 * time.Millisecond)
			}

			// 真实初始回合 + 真实 MCP `/mcp/v1/worker` swarm_park(mentions_only=false) + 真实 Steer 关轮进入 WAITING
			if err := inst.Runtime.Runner.EnqueueEvent(ctx, workerID, &nervv1.DeliveryFrame{
				FrameVersion: "v1", AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_PEER,
				From: "coordinator", OwnerId: ownerID, Trust: "same_owner_open",
				Payload: []byte("wait_steer:r7-xdm-boot"),
			}); err != nil {
				t.Fatalf("启动初始回合失败: %v", err)
			}
			openDL := time.Now().Add(6 * time.Second)
			for time.Now().Before(openDL) {
				if exp, err := inst.Runtime.Runner.Explain(ctx, workerID); err == nil &&
					exp.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WORKING && exp.GetTurnOpen() {
					break
				}
				time.Sleep(15 * time.Millisecond)
			}
			mcpBody, _ := json.Marshal(map[string]any{
				"jsonrpc": "2.0", "id": 1, "method": "tools/call",
				"params": map[string]any{"name": "swarm_park", "arguments": map[string]any{"mentions_only": false}},
			})
			mcpReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, inst.MCPURL+mcp.PathWorker, strings.NewReader(string(mcpBody)))
			mcpReq.Header.Set("Content-Type", "application/json")
			mcpReq.Header.Set(mcp.HeaderAgentID, workerID)
			mcpReq.Header.Set(mcp.HeaderInstanceID, ag.GetInstanceId())
			mcpReq.Header.Set(mcp.HeaderRunEpoch, fmt.Sprintf("%d", ag.GetRunEpoch()))
			mcpResp, err := http.DefaultClient.Do(mcpReq)
			if err != nil {
				t.Fatalf("MCP swarm_park 失败: %v", err)
			}
			rawMCP, _ := io.ReadAll(mcpResp.Body)
			_ = mcpResp.Body.Close()
			if mcpResp.StatusCode != http.StatusOK {
				t.Fatalf("MCP swarm_park HTTP %d: %s", mcpResp.StatusCode, string(rawMCP))
			}
			if _, err := inst.Runtime.Runner.Steer(ctx, &nervv1.OpKey{
				Issuer: authorityID, SubjectId: ownerID, TargetScope: authorityID + "/swarm/" + homeSwarm, OpId: "r7-xdm-done",
			}, workerID, &nervv1.DeliveryFrame{Payload: []byte("done")}); err != nil {
				t.Fatalf("Steer 结束初始回合失败: %v", err)
			}
			idleDL := time.Now().Add(6 * time.Second)
			for time.Now().Before(idleDL) {
				if exp, err := inst.Runtime.Runner.Explain(ctx, workerID); err == nil &&
					exp.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WAITING && !exp.GetTurnOpen() {
					break
				}
				time.Sleep(15 * time.Millisecond)
			}

			collabCli := nervv1connect.NewCollabServiceClient(&http.Client{Timeout: 8 * time.Second}, hubURL)
			sendDM := func(swarm, opID, body string) (*nervv1.SendDirectMessageResponse, error) {
				req := connect.NewRequest(&nervv1.SendDirectMessageRequest{
					OpKey: &nervv1.OpKey{
						Issuer:      authorityID,
						SubjectId:   ownerID,
						TargetScope: authorityID + "/swarm/" + swarm,
						OpId:        opID,
					},
					SwarmId: swarm,
					To:      workerID,
					Body:    body,
				})
				req.Header().Set("X-Nerv-Issuer", authorityID)
				req.Header().Set("X-Nerv-Subject", ownerID)
				req.Header().Set("X-Nerv-Owner", ownerID)
				resp, err := collabCli.SendDirectMessage(ctx, req)
				if err != nil {
					return nil, err
				}
				return resp.Msg, nil
			}

			// 1. 负例：发往非所属群 sw-r7-other 的跨群 DM 绝不得唤醒 worker-1 或把正文送入驱动输入！
			const crossBody = "wait_steer:cross-swarm-dm-must-not-wake"
			_, _ = sendDM(otherSwarm, "op-r7-cross-swarm-dm", crossBody)
			time.Sleep(600 * time.Millisecond)

			expAfterCross, err := inst.Runtime.Runner.Explain(ctx, workerID)
			if err != nil {
				t.Fatalf("Explain(%s) 失败: %v", workerID, err)
			}
			if expAfterCross.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING || expAfterCross.GetTurnOpen() {
				t.Fatalf("跨群 DM 违例：向 %s 发往属于 %s 的 %s 的私信误唤醒了目标 (state=%v turn_open=%v)",
					otherSwarm, homeSwarm, workerID, expAfterCross.GetRuntimeState(), expAfterCross.GetTurnOpen())
			}
			if recDrv.ContainsPayload(ag.GetInstanceId(), crossBody) {
				t.Fatalf("跨群 DM 违例：向 %s 发出的私信正文泄露至属于 %s 的 %s 驱动输入！", otherSwarm, homeSwarm, workerID)
			}

			// 2. 正向对照：向所属群 swarm-r7-home 发出同目标 DM，必须由生产投递泵正常唤醒 worker-1！
			const homeBody = "wait_steer:same-swarm-dm-ok"
			homeResp, err := sendDM(homeSwarm, "op-r7-home-swarm-dm", homeBody)
			if err != nil || homeResp.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
				t.Fatalf("同群正向 DM 失败: resp=%+v err=%v", homeResp, err)
			}
			wakeDL := time.Now().Add(6 * time.Second)
			woke := false
			for time.Now().Before(wakeDL) {
				if exp, err := inst.Runtime.Runner.Explain(ctx, workerID); err == nil &&
					exp.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WORKING &&
					exp.GetTurnOpen() &&
					recDrv.ContainsPayload(ag.GetInstanceId(), homeBody) {
					woke = true
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			if !woke {
				exp, _ := inst.Runtime.Runner.Explain(ctx, workerID)
				t.Fatalf("同群正向 DM 未能唤醒 %s: explain=%+v", workerID, exp)
			}
		})
	}
}

// TestChaosR7_DoubleStartSameAgentNoSilentHandleOverwriteOrFakeStopped 回归验证第 7 轮 P0-05（同 Agent 连续双启动防覆盖旧句柄致假 STOPPED/L4）：
//  1. 真实 Standalone + 真实 SDK + 独立 OS nervd holder 启动 w1（run_epoch=1），核验 pid1/holder1 存活；
//  2. 未停第一代即以不同 OpKey 连续发起第二次 StartAgent(w1, run_epoch=2)：
//     - 若运行时拒绝重复起发：核验未泄漏第二代孤儿进程，且随后 EmergencyStop(agent:w1) 返 STOPPED/L4 并真实杀死 pid1/holder1；
//     - 若运行时允许多代并存追踪：核验随后 EmergencyStop(agent:w1) 返 STOPPED/L4 时必须真实杀死全部已启动代次（pid1/holder1 与 pid2/holder2 均不可存活）！
func TestChaosR7_DoubleStartSameAgentNoSilentHandleOverwriteOrFakeStopped(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()

	dBin, _ := buildChaosBinaries(t)
	authorityID := "hub-r7-dbl"
	swarmID := "sw-r7-dbl"
	ownerID := "owner-alice"
	nodeID := "node-r7-dbl"
	agentID := "w1"
	nodeData := t.TempDir()

	realSDK := sdk.New(
		sdk.WithStateRootDir(filepath.Join(nodeData, "sdk-holder")),
		sdk.WithOwnerNode(ownerID, nodeID),
		sdk.WithNativeSteer(true),
		sdk.WithHolderBinary(dBin),
	)
	reg := shared.NewRegistry()
	if err := reg.Register("sdk", realSDK); err != nil {
		t.Fatalf("注册 sdk 驱动失败: %v", err)
	}

	inst, err := app.StartStandalone(ctx, app.CommonFlags{
		DataDir:        nodeData,
		ListenAddr:     "127.0.0.1:0",
		MCPListenAddr:  "127.0.0.1:0",
		NATSAddr:       "127.0.0.1:0",
		AuthorityID:    authorityID,
		AuthorityName:  "R7 Double Start Hub",
		NodeID:         nodeID,
		OwnerID:        ownerID,
		LocalTrustOnly: true,
	}, reg)
	if err != nil {
		t.Fatalf("StartStandalone 失败: %v", err)
	}

	var trackedPIDs []int32
	t.Cleanup(func() {
		_, _ = inst.Runtime.Runner.KillAgent(context.Background(), &nervv1.OpKey{
			Issuer: authorityID, SubjectId: ownerID, TargetScope: "node/cleanup", OpId: "cleanup-r7-dbl",
		}, agentID, spi.CloseTerminateOwned)
		_ = inst.Close(context.Background())
		for _, pid := range trackedPIDs {
			waitPIDExited(pid, 2*time.Second)
			if pid > 1 && syscall.Kill(int(pid), 0) == nil {
				_ = syscall.Kill(int(pid), syscall.SIGKILL)
			}
		}
	})

	makeStartSpec := func(runEpoch uint64, tag string) spi.AgentStartSpec {
		spawnSpec := testSDKWorkerSpawnSpec(t, tag)
		spawnSpec.UseHolder = true
		spawnSpec.McpEndpointURL = inst.MCPURL + mcp.PathWorker
		spawnSpec.ExtraEnv["NERV_CHAOS_R7_DBL_TAG"] = tag
		return spi.AgentStartSpec{
			Agent: &nervv1.Agent{
				AgentId:    agentID,
				SwarmId:    swarmID,
				OwnerId:    ownerID,
				NodeId:     nodeID,
				InstanceId: tag,
				RunEpoch:   runEpoch,
				Role:       "worker",
				Harness:    "sdk",
				Ownership:  nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED,
				TrustTier:  nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN,
				PromptMode: nervv1.PromptMode_PROMPT_MODE_NONE,
			},
			SpawnSpec:  spawnSpec,
			McpBaseURL: inst.MCPURL,
		}
	}

	// 1. 启动第一代 run_epoch=1
	tag1 := fmt.Sprintf("inst-r7-dbl-e1-%d", time.Now().UnixNano())
	_, res1, err := inst.Runtime.Runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: authorityID, SubjectId: "coordinator", TargetScope: authorityID + "/swarm/" + swarmID, OpId: "op-r7-start-e1",
	}, makeStartSpec(1, tag1))
	if err != nil || res1.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("StartAgent(run_epoch=1) 失败: res=%+v err=%v", res1, err)
	}
	var pid1, holder1 int32
	dl1 := time.Now().Add(3 * time.Second)
	for time.Now().Before(dl1) {
		if p := findLiveChildPIDByEnvTag("NERV_CHAOS_R7_DBL_TAG=" + tag1); p > 0 {
			pid1 = p
			holder1, _ = readParentProcessCmdline(p)
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if pid1 <= 0 || holder1 <= 1 {
		t.Fatalf("未观测到第一代存活 Worker/holder (pid1=%d holder1=%d)", pid1, holder1)
	}
	trackedPIDs = append(trackedPIDs, pid1, holder1)

	// 2. 未停止第一代即对同一 agent_id 连续发起第二次 StartAgent(run_epoch=2)
	tag2 := fmt.Sprintf("inst-r7-dbl-e2-%d", time.Now().UnixNano())
	_, res2, err2 := inst.Runtime.Runner.StartAgent(ctx, &nervv1.OpKey{
		Issuer: authorityID, SubjectId: "coordinator", TargetScope: authorityID + "/swarm/" + swarmID, OpId: "op-r7-start-e2",
	}, makeStartSpec(2, tag2))

	var pid2, holder2 int32
	secondAccepted := err2 == nil && res2.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED
	if !secondAccepted {
		// 被拒绝时严禁残留第二代孤儿进程
		time.Sleep(200 * time.Millisecond)
		if leak := findLiveChildPIDByEnvTag("NERV_CHAOS_R7_DBL_TAG=" + tag2); leak > 0 {
			trackedPIDs = append(trackedPIDs, leak)
			t.Fatalf("P0-05 违例：第二次重复 StartAgent 被拒绝但仍泄漏了第二代活进程 pid=%d", leak)
		}
	} else {
		dl2 := time.Now().Add(3 * time.Second)
		for time.Now().Before(dl2) {
			if p := findLiveChildPIDByEnvTag("NERV_CHAOS_R7_DBL_TAG=" + tag2); p > 0 {
				pid2 = p
				holder2, _ = readParentProcessCmdline(p)
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if pid2 > 0 {
			trackedPIDs = append(trackedPIDs, pid2, holder2)
		}
	}

	// 3. 经真实 ConnectRPC 发起 EmergencyStop(agent:w1)：绝不允许在第一代 pid1/holder1 仍存活时返回假 STOPPED/L4！
	swarmCli := nervv1connect.NewSwarmServiceClient(&http.Client{Timeout: 8 * time.Second}, inst.ListenURL)
	stopReq := connect.NewRequest(&nervv1.EmergencyStopRequest{
		OpKey:   &nervv1.OpKey{Issuer: authorityID, SubjectId: ownerID, TargetScope: authorityID + "/agent/" + agentID, OpId: "op-r7-stop-dbl"},
		AgentId: agentID,
		Reason:  "r7 double start stop convergence check",
	})
	stopReq.Header().Set("X-Nerv-Issuer", authorityID)
	stopReq.Header().Set("X-Nerv-Subject", ownerID)
	stopReq.Header().Set("X-Nerv-Owner", ownerID)
	stopResp, err := swarmCli.EmergencyStop(ctx, stopReq)
	if err != nil {
		t.Fatalf("EmergencyStop(agent:%s) 失败: %v", agentID, err)
	}
	if stopResp.Msg.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_STOPPED {
		t.Fatalf("EmergencyStop(agent:%s) 应收敛至 STOPPED，实际: %+v", agentID, stopResp.Msg)
	}
	if rcpt := stopResp.Msg.GetResult().GetReceipt(); rcpt == nil || rcpt.GetEvidenceLevel() != nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED {
		t.Fatalf("EmergencyStop(agent:%s) 收敛 STOPPED 时应返回真 L4 EFFECT_CONFIRMED，实际: %+v", agentID, stopResp.Msg.GetResult())
	}

	// 验证所有已启动代次（核心为第一代 pid1/holder1，以及若二开成功则含 pid2/holder2）全部真实退出！
	waitPIDExited(pid1, 4*time.Second)
	waitPIDExited(holder1, 4*time.Second)
	if syscall.Kill(int(pid1), 0) == nil || syscall.Kill(int(holder1), 0) == nil {
		t.Fatalf("P0-05 违例：同 Agent 连续双启动覆盖旧句柄，EmergencyStop 返回 STOPPED/L4 但第一代真实进程仍存活！(pid1=%d alive=%v, holder1=%d alive=%v)",
			pid1, syscall.Kill(int(pid1), 0) == nil, holder1, syscall.Kill(int(holder1), 0) == nil)
	}
	if pid2 > 0 {
		waitPIDExited(pid2, 4*time.Second)
		waitPIDExited(holder2, 4*time.Second)
		if syscall.Kill(int(pid2), 0) == nil || syscall.Kill(int(holder2), 0) == nil {
			t.Fatalf("P0-05 违例：EmergencyStop 返回 STOPPED/L4 但第二代进程仍存活！(pid2=%d alive=%v, holder2=%d alive=%v)",
				pid2, syscall.Kill(int(pid2), 0) == nil, holder2, syscall.Kill(int(holder2), 0) == nil)
		}
	}
}
