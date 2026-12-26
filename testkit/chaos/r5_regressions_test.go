package chaos_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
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
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// perAgentSubmitRecorder 只读旁路记录真实 sdk.Driver.SubmitTurn 收到的所有按实例区分的 DeliveryFrame，
// 绝不拦截或修改任何生产投递行为。
type perAgentSubmitRecorder struct {
	spi.HarnessDriver
	mu     sync.Mutex
	frames map[string][]*nervv1.DeliveryFrame
}

func newPerAgentSubmitRecorder(inner spi.HarnessDriver) *perAgentSubmitRecorder {
	return &perAgentSubmitRecorder{
		HarnessDriver: inner,
		frames:        make(map[string][]*nervv1.DeliveryFrame),
	}
}

func (d *perAgentSubmitRecorder) SubmitTurn(ctx context.Context, h spi.Handle, key *nervv1.OpKey, frame *nervv1.DeliveryFrame) (*nervv1.OpResult, error) {
	if frame != nil {
		d.mu.Lock()
		d.frames[h.InstanceID] = append(d.frames[h.InstanceID], proto.Clone(frame).(*nervv1.DeliveryFrame))
		d.mu.Unlock()
	}
	return d.HarnessDriver.SubmitTurn(ctx, h, key, frame)
}

func (d *perAgentSubmitRecorder) ContainsPayload(instanceID, needle string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, f := range d.frames[instanceID] {
		if bytes.Contains(f.GetPayload(), []byte(needle)) {
			return true
		}
	}
	return false
}

// TestChaosR5_DirectMessageThirdPartyZeroWakeup 回归验证 R5-P0-01（Standalone 与双进程 Hub+Node 双形态）：
// 同一 Swarm 内同时挂载两位真实 SDK Worker（均经独立 OS nervd holder 托管，且均以 mentions_only=false 泊停）：
//  1. 向第三主体 coordinator 发送群内私信（DM）-> 两位非收件人 Worker 均绝不被唤醒、驱动零收到私信正文；
//  2. 向 worker-recipient 发送群内私信（DM）-> 仅 worker-recipient 被生产投递泵精确唤醒并收到私信，
//     同群第三方 worker-thirdparty 仍严格保持 WAITING / turn_open=false 且零收到任何私信帧。
func TestChaosR5_DirectMessageThirdPartyZeroWakeup(t *testing.T) {
	dBin, _ := buildChaosBinaries(t)

	for _, mode := range []harness.ClusterMode{harness.ModeStandalone, harness.ModeDualProcess} {
		t.Run(string(mode), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			authorityID := "hub-r5-dm"
			swarmID := "swarm-r5-dm"
			ownerID := "owner-alice"
			nodeID := "node-r5-dm"

			var hubURL, hubLeafURL string
			if mode == harness.ModeDualProcess {
				hubAddr := harness.ReserveLoopbackPort(t)
				natsAddr := harness.ReserveLoopbackPort(t)
				leafAddr := harness.ReserveLoopbackPort(t)
				seqUser := "nerv_sequencer"
				seqPass := "r5-dm-pass"

				proc := harness.StartManagedProcess(t, harness.ManagedProcessSpec{
					Name:   "nervd-hub-r5-dm",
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
						"--authority-name", "R5 DM Hub",
						"--node-id", "hub-r5-dm-proc",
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
				AuthorityName:  "R5 DM Authority",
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

			type workerInfo struct {
				id         string
				instanceID string
				runEpoch   uint64
				childPID   int32
				holderPID  int32
			}
			var workers []*workerInfo
			t.Cleanup(func() {
				for _, w := range workers {
					_, _ = inst.Runtime.Runner.KillAgent(context.Background(), &nervv1.OpKey{
						Issuer: authorityID, SubjectId: ownerID, TargetScope: "node/cleanup", OpId: "cleanup-" + w.id,
					}, w.id, spi.CloseTerminateOwned)
				}
				_ = inst.Close(context.Background())
				for _, w := range workers {
					waitPIDExited(w.childPID, 2*time.Second)
					waitPIDExited(w.holderPID, 2*time.Second)
				}
			})

			startAndParkAll := func(agentID string) *workerInfo {
				t.Helper()
				tag := fmt.Sprintf("inst-r5-dm-%s-%d", agentID, time.Now().UnixNano())
				spawnSpec := testSDKWorkerSpawnSpec(t, tag)
				spawnSpec.UseHolder = true
				spawnSpec.McpEndpointURL = inst.MCPURL + mcp.PathWorker
				spawnSpec.ExtraEnv["NERV_CHAOS_R5_DM_TAG"] = tag

				ag, res, err := inst.Runtime.Runner.StartAgent(ctx, &nervv1.OpKey{
					Issuer: authorityID, SubjectId: "coordinator", TargetScope: authorityID + "/swarm/" + swarmID, OpId: "start-" + agentID,
				}, spi.AgentStartSpec{
					Agent: &nervv1.Agent{
						AgentId:    agentID,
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
					t.Fatalf("StartAgent(%s) 失败: res=%+v err=%v", agentID, res, err)
				}
				w := &workerInfo{id: agentID, instanceID: ag.GetInstanceId(), runEpoch: ag.GetRunEpoch()}
				dl := time.Now().Add(3 * time.Second)
				for time.Now().Before(dl) {
					if pid := findLiveChildPIDByEnvTag("NERV_CHAOS_R5_DM_TAG=" + tag); pid > 0 {
						w.childPID = pid
						w.holderPID, _ = readParentProcessCmdline(pid)
						break
					}
					time.Sleep(20 * time.Millisecond)
				}
				workers = append(workers, w)

				// 走真实回合 + 真实 MCP /mcp/v1/worker swarm_park(mentions_only=false) + 真实 Steer 关轮进入 WAITING（最严苛非点名监听态）
				if err := inst.Runtime.Runner.EnqueueEvent(ctx, agentID, &nervv1.DeliveryFrame{
					FrameVersion: "v1", AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_PEER,
					From: "coordinator", OwnerId: ownerID, Trust: "same_owner_open",
					Payload: []byte("wait_steer:boot-before-park"),
				}); err != nil {
					t.Fatalf("启动 %s 初始回合失败: %v", agentID, err)
				}
				waitOpenDL := time.Now().Add(6 * time.Second)
				for time.Now().Before(waitOpenDL) {
					if exp, err := inst.Runtime.Runner.Explain(ctx, agentID); err == nil &&
						exp.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WORKING && exp.GetTurnOpen() {
						break
					}
					time.Sleep(15 * time.Millisecond)
				}
				body, _ := json.Marshal(map[string]any{
					"jsonrpc": "2.0", "id": 1, "method": "tools/call",
					"params": map[string]any{"name": "swarm_park", "arguments": map[string]any{"mentions_only": false}},
				})
				httpReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, inst.MCPURL+mcp.PathWorker, strings.NewReader(string(body)))
				httpReq.Header.Set("Content-Type", "application/json")
				httpReq.Header.Set(mcp.HeaderAgentID, agentID)
				httpReq.Header.Set(mcp.HeaderInstanceID, w.instanceID)
				httpReq.Header.Set(mcp.HeaderRunEpoch, fmt.Sprintf("%d", w.runEpoch))
				httpResp, err := http.DefaultClient.Do(httpReq)
				if err != nil {
					t.Fatalf("MCP swarm_park(%s) 失败: %v", agentID, err)
				}
				rawResp, _ := io.ReadAll(httpResp.Body)
				_ = httpResp.Body.Close()
				if httpResp.StatusCode != http.StatusOK {
					t.Fatalf("MCP swarm_park(%s) HTTP %d: %s", agentID, httpResp.StatusCode, string(rawResp))
				}
				if _, err := inst.Runtime.Runner.Steer(ctx, &nervv1.OpKey{
					Issuer: authorityID, SubjectId: ownerID, TargetScope: authorityID + "/swarm/" + swarmID, OpId: "done-" + agentID,
				}, agentID, &nervv1.DeliveryFrame{Payload: []byte("done")}); err != nil {
					t.Fatalf("Steer(%s) 结束初始回合失败: %v", agentID, err)
				}
				waitIdleDL := time.Now().Add(6 * time.Second)
				for time.Now().Before(waitIdleDL) {
					if exp, err := inst.Runtime.Runner.Explain(ctx, agentID); err == nil &&
						exp.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WAITING && !exp.GetTurnOpen() {
						return w
					}
					time.Sleep(15 * time.Millisecond)
				}
				t.Fatalf("等待 %s 进入 WAITING 超时", agentID)
				return nil
			}

			recipient := startAndParkAll("worker-recipient")
			thirdParty := startAndParkAll("worker-thirdparty")

			collabCli := nervv1connect.NewCollabServiceClient(&http.Client{Timeout: 8 * time.Second}, hubURL)
			sendDM := func(opID, to, text string) {
				t.Helper()
				req := connect.NewRequest(&nervv1.SendDirectMessageRequest{
					OpKey: &nervv1.OpKey{
						Issuer:      authorityID,
						SubjectId:   ownerID,
						TargetScope: authorityID + "/swarm/" + swarmID,
						OpId:        opID,
					},
					SwarmId: swarmID,
					To:      to,
					Body:    text,
				})
				req.Header().Set("X-Nerv-Issuer", authorityID)
				req.Header().Set("X-Nerv-Subject", ownerID)
				req.Header().Set("X-Nerv-Owner", ownerID)
				resp, err := collabCli.SendDirectMessage(ctx, req)
				if err != nil || resp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
					t.Fatalf("SendDirectMessage(to=%s) 失败: resp=%+v err=%v", to, resp, err)
				}
			}

			// 场景 A（精确复现 R5-P0-01）：发给 coordinator 的私信绝不得投递或唤醒同群任何非收件人 Worker！
			sendDM("op-dm-coord-1", "coordinator", "wait_steer:private-dm-only-for-coordinator")
			time.Sleep(600 * time.Millisecond)
			for _, w := range []*workerInfo{recipient, thirdParty} {
				exp, err := inst.Runtime.Runner.Explain(ctx, w.id)
				if err != nil {
					t.Fatalf("Explain(%s) 失败: %v", w.id, err)
				}
				if exp.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING || exp.GetTurnOpen() {
					t.Fatalf("R5-P0-01 违例：发给 coordinator 的私信误唤醒了非收件人 %s (state=%v turn_open=%v)", w.id, exp.GetRuntimeState(), exp.GetTurnOpen())
				}
				if recDrv.ContainsPayload(w.instanceID, "private-dm-only-for-coordinator") {
					t.Fatalf("R5-P0-01 违例：非收件人 %s 的驱动收到了发给 coordinator 的私信正文！", w.id)
				}
			}

			// 场景 A2（精确复现第 6 轮 R5-P0-01 逗号注入扩大收件人）：单值 To 含逗号必须被入口强拒，绝不得拆分投递给 worker-thirdparty！
			commaReq := connect.NewRequest(&nervv1.SendDirectMessageRequest{
				OpKey: &nervv1.OpKey{
					Issuer:      authorityID,
					SubjectId:   ownerID,
					TargetScope: authorityID + "/swarm/" + swarmID,
					OpId:        "op-dm-comma-inject",
				},
				SwarmId: swarmID,
				To:      "coordinator," + thirdParty.id,
				Body:    "wait_steer:comma-injected-dm-secret",
			})
			commaReq.Header().Set("X-Nerv-Issuer", authorityID)
			commaReq.Header().Set("X-Nerv-Subject", ownerID)
			commaReq.Header().Set("X-Nerv-Owner", ownerID)
			if commaResp, commaErr := collabCli.SendDirectMessage(ctx, commaReq); commaErr == nil &&
				commaResp.Msg.GetResult().GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
				t.Fatalf("R5-P0-01 违例：含逗号的单值 DM 收件人 %q 必须被入口强拒，却返回 ACCEPTED: %+v", "coordinator,"+thirdParty.id, commaResp.Msg)
			}
			time.Sleep(300 * time.Millisecond)
			if recDrv.ContainsPayload(thirdParty.instanceID, "comma-injected-dm-secret") {
				t.Fatalf("R5-P0-01 违例：逗号注入私信正文泄露至第三方 %s 驱动输入！", thirdParty.id)
			}

			// 场景 B（正向定向 + 负向隔离）：发给 worker-recipient 的私信仅唤醒 worker-recipient，worker-thirdparty 零泄漏！
			const secretBody = "wait_steer:secret-dm-for-recipient-only"
			sendDM("op-dm-recipient-2", recipient.id, secretBody)

			wakeDL := time.Now().Add(6 * time.Second)
			wokeRecipient := false
			for time.Now().Before(wakeDL) {
				if exp, err := inst.Runtime.Runner.Explain(ctx, recipient.id); err == nil &&
					exp.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WORKING &&
					exp.GetTurnOpen() &&
					recDrv.ContainsPayload(recipient.instanceID, secretBody) {
					wokeRecipient = true
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			if !wokeRecipient {
				exp, _ := inst.Runtime.Runner.Explain(ctx, recipient.id)
				t.Fatalf("定向私信未能由生产投递泵唤醒真实收件人 %s: explain=%+v", recipient.id, exp)
			}

			// 额外留出观测窗口确认第三方非收件人完全免疫
			time.Sleep(400 * time.Millisecond)
			tpExp, err := inst.Runtime.Runner.Explain(ctx, thirdParty.id)
			if err != nil {
				t.Fatalf("Explain(%s) 失败: %v", thirdParty.id, err)
			}
			if tpExp.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING || tpExp.GetTurnOpen() {
				t.Fatalf("R5-P0-01 违例：发给 %s 的私信误唤醒了第三方 %s (state=%v turn_open=%v)", recipient.id, thirdParty.id, tpExp.GetRuntimeState(), tpExp.GetTurnOpen())
			}
			if recDrv.ContainsPayload(thirdParty.instanceID, secretBody) {
				t.Fatalf("R5-P0-01 违例：第三方 %s 的驱动输入收到了发给 %s 的私信正文！", thirdParty.id, recipient.id)
			}
		})
	}
}

// TestChaosR5_BlindRoundEarlyRevealRestartCrossRoundIdempotency 回归验证 NEW-P0-03（盲评提前揭晓重启跨轮永久幂等）：
//  1. 真实 Hub 创建 blind_round 会议室，开启第 1 轮，主持人交卷后以 opKeyR1Reveal 提前揭晓（记录首次 seq）；
//  2. 同目录重启真实 Hub（完整 RecoverAllStreams）；
//  3. LookupOperation(opKeyR1Reveal) 必须找回原回执（绝不 NOT_FOUND）；
//  4. 开启第 2 轮并提交 1 份未揭晓盲交密文后，原封不动重投第 1 轮 opKeyR1Reveal 请求：
//     - 必须幂等返回原第 1 轮回执（同一 seq），绝不揭晓第 2 轮！
//     - 第 2 轮盲交密文对未交卷方仍严格不可见；
//  5. 换用新 OpKey 请求揭晓过期的第 1 轮（当前活动轮为第 2 轮），必须被明确拒绝！
func TestChaosR5_BlindRoundEarlyRevealRestartCrossRoundIdempotency(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	hubData := t.TempDir()
	authorityID := "hub-r5-blind"
	roomID := "room-r5-blind"
	ownerID := "owner-alice"
	modID := "alice-mod"
	voterID := "bob-voter"

	startHub := func() (*app.HubInstance, nervv1connect.CollabServiceClient, nervv1connect.DiagnosticServiceClient) {
		t.Helper()
		hub, err := app.StartHub(ctx, app.CommonFlags{
			DataDir:        hubData,
			ListenAddr:     "127.0.0.1:0",
			NATSAddr:       "127.0.0.1:0",
			LeafListenAddr: "127.0.0.1:0",
			AuthorityID:    authorityID,
			AuthorityName:  "R5 Blind Hub",
			NodeID:         "hub-r5-blind-node",
			OwnerID:        ownerID,
			LocalTrustOnly: true,
		})
		if err != nil {
			t.Fatalf("StartHub 失败: %v", err)
		}
		httpCli := &http.Client{Timeout: 8 * time.Second}
		return hub,
			nervv1connect.NewCollabServiceClient(httpCli, hub.ListenURL),
			nervv1connect.NewDiagnosticServiceClient(httpCli, hub.ListenURL)
	}

	withActor := func(subject string) func(http.Header) {
		return func(h http.Header) {
			h.Set("X-Nerv-Issuer", authorityID)
			h.Set("X-Nerv-Subject", subject)
			h.Set("X-Nerv-Owner", ownerID)
		}
	}

	// 1. 首次启动 Hub：建盲评会议室 -> 开第 1 轮 -> 主持人交卷 -> 提前揭晓第 1 轮
	hub1, collab1, _ := startHub()
	createReq := connect.NewRequest(&nervv1.CreateRoomRequest{
		OpKey: &nervv1.OpKey{
			Issuer:      authorityID,
			SubjectId:   modID,
			TargetScope: authorityID + "/room/" + roomID,
			OpId:        "op-create-blind-room",
		},
		Config: &nervv1.ScopeConfig{
			Preset:         "room_blind_round",
			ScopeKind:      nervv1.ScopeKind_SCOPE_KIND_ROOM,
			ScopeId:        roomID,
			Topic:          "R5 blind round permanent idempotency",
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
					ParticipantId: voterID,
					Principal:     &nervv1.Principal{Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN, SubjectId: voterID, OwnerId: ownerID},
					Role:          nervv1.RoomRole_ROOM_ROLE_VOTER,
				},
			},
		},
	})
	withActor(modID)(createReq.Header())
	createResp, err := collab1.CreateRoom(ctx, createReq)
	if err != nil || createResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		_ = hub1.Close(context.Background())
		t.Fatalf("CreateRoom 失败: resp=%+v err=%v", createResp, err)
	}
	roomScopeRef := createResp.Msg.GetRoomScopeRef()
	stableScope, err := spi.StableScopeFromURI(roomScopeRef)
	if err != nil {
		_ = hub1.Close(context.Background())
		t.Fatalf("StableScopeFromURI(%q) 失败: %v", roomScopeRef, err)
	}

	openRound := func(cli nervv1connect.CollabServiceClient, round uint32, opID string) {
		t.Helper()
		req := connect.NewRequest(&nervv1.ControlRoomRequest{
			OpKey: &nervv1.OpKey{
				Issuer: authorityID, SubjectId: modID, TargetScope: stableScope, OpId: opID,
			},
			RoomScopeRef: roomScopeRef,
			Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_OPEN_ROUND,
			Round:        round,
			RoundSpec: &nervv1.BlindRoundOpenSpec{
				Round:       round,
				PhaseRev:    uint64(round),
				PromptRef:   fmt.Sprintf("blind-prompt-r%d", round),
				Voters:      []string{modID, voterID},
				MinQuorum:   1,
				Deadline:    timestamppb.New(time.Now().Add(5 * time.Minute)),
				OnShortfall: nervv1.ShortfallPolicy_SHORTFALL_POLICY_VOID,
				EarlyReveal: nervv1.EarlyRevealPolicy_EARLY_REVEAL_POLICY_MODERATOR_AFTER_OWN_COMMIT,
			},
		})
		withActor(modID)(req.Header())
		resp, err := cli.ControlRoom(ctx, req)
		if err != nil || resp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("开启盲评第 %d 轮失败: resp=%+v err=%v", round, resp, err)
		}
	}

	submitBlind := func(cli nervv1connect.CollabServiceClient, round uint32, actor, opID, body string) {
		t.Helper()
		req := connect.NewRequest(&nervv1.PostMessageRequest{
			OpKey: &nervv1.OpKey{
				Issuer: authorityID, SubjectId: actor, TargetScope: stableScope, OpId: opID,
			},
			ScopeRef: roomScopeRef,
			Intent:   nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY,
			Round:    round,
			Body:     body,
		})
		withActor(actor)(req.Header())
		resp, err := cli.PostMessage(ctx, req)
		if err != nil || resp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("提交盲交(%s) 失败: resp=%+v err=%v", opID, resp, err)
		}
	}

	openRound(collab1, 1, "op-open-r1")
	submitBlind(collab1, 1, modID, "op-blind-r1-mod", "r1-moderator-answer")

	revealR1OpKey := &nervv1.OpKey{
		Issuer:      authorityID,
		SubjectId:   modID,
		TargetScope: stableScope,
		OpId:        "op-early-reveal-r1",
	}
	makeRevealR1Req := func() *connect.Request[nervv1.ControlRoomRequest] {
		r := connect.NewRequest(&nervv1.ControlRoomRequest{
			OpKey:        proto.Clone(revealR1OpKey).(*nervv1.OpKey),
			RoomScopeRef: roomScopeRef,
			Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_REVEAL_ROUND,
			Round:        1,
		})
		withActor(modID)(r.Header())
		return r
	}

	rev1Resp, err := collab1.ControlRoom(ctx, makeRevealR1Req())
	if err != nil || rev1Resp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		_ = hub1.Close(context.Background())
		t.Fatalf("第 1 轮提前揭晓失败: resp=%+v err=%v", rev1Resp, err)
	}
	firstRevealSeq := rev1Resp.Msg.GetResult().GetReceipt().GetEventRef().GetSeq()
	if firstRevealSeq == 0 {
		_ = hub1.Close(context.Background())
		t.Fatalf("第 1 轮提前揭晓回执缺少合法 EventRef.Seq: %+v", rev1Resp.Msg.GetResult())
	}

	// 重启前同键重投必须返回同一 seq
	rev1Dup, err := collab1.ControlRoom(ctx, makeRevealR1Req())
	if err != nil || rev1Dup.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED ||
		rev1Dup.Msg.GetResult().GetReceipt().GetEventRef().GetSeq() != firstRevealSeq {
		_ = hub1.Close(context.Background())
		t.Fatalf("重启前同键重投应返回原 seq=%d，实际 resp=%+v err=%v", firstRevealSeq, rev1Dup, err)
	}

	// 2. 同目录关闭并重启真实 Hub（触发完整启动恢复）
	if err := hub1.Close(ctx); err != nil {
		t.Fatalf("关闭 Hub1 失败: %v", err)
	}
	hub2, collab2, diag2 := startHub()
	defer hub2.Close(context.Background())

	// 3. 重启后 LookupOperation(op-early-reveal-r1) 必须找回永久回执（绝不可 NOT_FOUND！）
	lookupReq := connect.NewRequest(&nervv1.LookupOperationRequest{Key: revealR1OpKey})
	withActor(modID)(lookupReq.Header())
	lookupResp, err := diag2.LookupOperation(ctx, lookupReq)
	if err != nil || lookupResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED ||
		lookupResp.Msg.GetResult().GetReceipt().GetEventRef().GetSeq() != firstRevealSeq {
		t.Fatalf("NEW-P0-03 违例：Hub 重启后 LookupOperation 丢失盲评早揭永久回执，want seq=%d got resp=%+v err=%v",
			firstRevealSeq, lookupResp, err)
	}

	// 4. 开启第 2 轮并提交主持人盲交密文（第 2 轮未满法定人数且未揭晓），原封不动重投第 1 轮早揭请求 ->
	//    必须返回原第 1 轮回执（seq == firstRevealSeq），严禁误揭晓第 2 轮！
	openRound(collab2, 2, "op-open-r2")
	const r2Secret = "r2-secret-unrevealed-submission"
	submitBlind(collab2, 2, modID, "op-blind-r2-mod", r2Secret)

	replayAfterRestart, err := collab2.ControlRoom(ctx, makeRevealR1Req())
	if err != nil || replayAfterRestart.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("NEW-P0-03 违例：重启后同键重投第 1 轮早揭必须幂等返回原 ACCEPTED 回执，实际 resp=%+v err=%v", replayAfterRestart, err)
	}
	if gotSeq := replayAfterRestart.Msg.GetResult().GetReceipt().GetEventRef().GetSeq(); gotSeq != firstRevealSeq {
		t.Fatalf("NEW-P0-03 违例：重启后重投第 1 轮早揭产生了新事件 seq=%d（期望原 seq=%d），可能已跨轮误揭晓第 2 轮！", gotSeq, firstRevealSeq)
	}

	// 核验第 2 轮仍处于未揭晓阶段，且 bob-voter 读取会议室绝看不到 r2Secret！
	readBobReq := connect.NewRequest(&nervv1.ReadMessagesRequest{ScopeRef: roomScopeRef, Limit: 50})
	withActor(voterID)(readBobReq.Header())
	readBobResp, err := collab2.ReadMessages(ctx, readBobReq)
	if err != nil {
		t.Fatalf("bob-voter ReadMessages 失败: %v", err)
	}
	if st := readBobResp.Msg.GetRoomState(); st == nil || st.GetRound() != 2 ||
		st.GetPhase() == nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_REVEALED {
		t.Fatalf("NEW-P0-03 违例：第 1 轮旧键重投竟将第 2 轮推进至已揭晓状态！room_state=%+v", st)
	}
	for _, m := range readBobResp.Msg.GetMessages() {
		if strings.Contains(m.GetBody(), r2Secret) {
			t.Fatalf("NEW-P0-03 违例：第 2 轮未揭晓盲交密文已泄露至公开消息流！msg=%+v", m)
		}
	}

	// 5. 换用新 OpKey 请求揭晓过期的第 1 轮（当前活动轮为第 2 轮）或省略 round=0 -> 均必须明确拒绝！
	for _, tc := range []struct {
		name  string
		opID  string
		round uint32
	}{
		{name: "stale_round_1", opID: "op-new-key-stale-r1-reveal", round: 1},
		{name: "omitted_round_0", opID: "op-new-key-zero-round-reveal", round: 0},
	} {
		badReq := connect.NewRequest(&nervv1.ControlRoomRequest{
			OpKey: &nervv1.OpKey{
				Issuer: authorityID, SubjectId: modID, TargetScope: stableScope, OpId: tc.opID,
			},
			RoomScopeRef: roomScopeRef,
			Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_REVEAL_ROUND,
			Round:        tc.round,
		})
		withActor(modID)(badReq.Header())
		badResp, badErr := collab2.ControlRoom(ctx, badReq)
		if badErr == nil && badResp.Msg.GetResult().GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("NEW-P0-03 违例(%s)：当前活动轮为第 2 轮时，用新 OpKey 请求揭晓 round=%d 绝不得返回 ACCEPTED: %+v", tc.name, tc.round, badResp.Msg)
		}
	}
}
