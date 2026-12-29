// Package compliance 提供供 internal/drivers 各子驱动单元测试复用的 HarnessDriver 黑盒合规套件（仅限 *_test.go 导入）。
package compliance

import (
	"bytes"
	"context"
	"testing"
	"time"

	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

// DriverComplianceConfig 描述待测 HarnessDriver 的实测模式与能力边界（绝不逼迫不支持项造假）。
type DriverComplianceConfig struct {
	ProbeSpec          spi.ProbeSpec
	SpawnSpec          spi.SpawnSpec
	SupportsSteer      bool
	SupportsPermission bool
	SampleDelivery     *nervv1.DeliveryFrame
}

// RunHarnessDriverComplianceSuite 校验任意 16 方法 spi.HarnessDriver 的能力诚实性、事实流、取消、查账与清理契约。
func RunHarnessDriverComplianceSuite(t *testing.T, newDriver func(t *testing.T) (spi.HarnessDriver, DriverComplianceConfig)) {
	t.Helper()

	t.Run("ProbeSpawnLookupSubmitAndClose", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		driver, cfg := newDriver(t)

		// 1. Probe 必须返回绑定五元组的 CapabilityEvidence
		ev, err := driver.Probe(ctx, cfg.ProbeSpec)
		if err != nil || ev == nil || ev.GetBinary() == "" || ev.GetMode() == "" {
			t.Fatalf("Probe 必须返回合法 CapabilityEvidence: ev=%+v err=%v", ev, err)
		}

		// 2. Spawn 创建受管会话并返回 ACCEPTED + 有效 Handle
		spawnKey := &nervv1.OpKey{
			Issuer:      "hub-comp",
			SubjectId:   "supervisor",
			TargetScope: "node-1/agent/" + cfg.SpawnSpec.InstanceID,
			OpId:        "op-spawn-1",
		}
		h, spawnRes, err := driver.Spawn(ctx, spawnKey, cfg.SpawnSpec)
		if err != nil || spawnRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("Spawn 失败: res=%+v err=%v", spawnRes, err)
		}
		if h.InstanceID == "" || h.ConnEpoch == 0 {
			t.Fatalf("Spawn 必须返回包含 InstanceID 与 ConnEpoch>=1 的 Handle: %+v", h)
		}
		t.Cleanup(func() {
			closeKey := &nervv1.OpKey{
				Issuer:      "hub-comp",
				SubjectId:   "supervisor",
				TargetScope: spawnKey.GetTargetScope(),
				OpId:        "op-close-cleanup",
			}
			mode := spi.CloseTerminateOwned
			if h.Ownership != nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED {
				mode = spi.CloseDetach
			}
			_, _ = driver.Close(context.Background(), h, closeKey, mode)
		})

		// 3. Lookup 不依赖存活 Handle，必须查到 Spawn 记录
		looked, err := driver.Lookup(ctx, spawnKey)
		if err != nil || looked.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("Lookup(spawnKey) 必须返回 ACCEPTED: res=%+v err=%v", looked, err)
		}

		// 4. StreamEvents 订阅客观事实流，随后 SubmitTurn 必须观测到 TurnOpened 与 TurnClosed（绝无 IDLE）
		stream, err := driver.StreamEvents(ctx, h, 0)
		if err != nil {
			t.Fatalf("StreamEvents 失败: %v", err)
		}
		defer func() { _ = stream.Close() }()

		frame := cfg.SampleDelivery
		if frame == nil {
			frame = &nervv1.DeliveryFrame{
				FrameVersion:   "v1",
				AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_OWNER,
				From:           "human:@alice",
				OwnerId:        "owner-alice",
				Trust:          "same_owner_open",
				ContentKind:    "board_message",
				DeliveryId:     "dlv-comp-1",
				Payload:        []byte("hello compliance"),
			}
		}
		turnKey := &nervv1.OpKey{
			Issuer:      "hub-comp",
			SubjectId:   "runner",
			TargetScope: spawnKey.GetTargetScope(),
			OpId:        "op-turn-1",
		}
		turnRes, err := driver.SubmitTurn(ctx, h, turnKey, frame)
		if err != nil || turnRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
			t.Fatalf("SubmitTurn 失败: res=%+v err=%v", turnRes, err)
		}

		var sawOpen, sawClose bool
		deadline := time.After(5 * time.Second)
		for !(sawOpen && sawClose) {
			select {
			case fact, ok := <-stream.Events():
				if !ok {
					t.Fatal("DriverFactsStream 意外关闭")
				}
				if fact.Kind == "IDLE" {
					t.Fatal("驱动严禁发射已废弃的 IDLE 状态")
				}
				if fact.Kind == spi.FactTurnOpened {
					sawOpen = true
				}
				if fact.Kind == spi.FactTurnClosed {
					if fact.CloseReason == nervv1.TurnCloseReason_TURN_CLOSE_REASON_UNSPECIFIED {
						t.Fatal("TurnClosed 必须携带明确 CloseReason")
					}
					sawClose = true
				}
			case <-deadline:
				t.Fatalf("等待 TurnOpened/TurnClosed 超时: sawOpen=%v sawClose=%v", sawOpen, sawClose)
			}
		}

		// 5. Steer 能力诚实性校验：不支持时必须显式返回 REJECTED(UNSUPPORTED_FEATURE)
		if !cfg.SupportsSteer {
			steerKey := &nervv1.OpKey{
				Issuer:      "hub-comp",
				SubjectId:   "runner",
				TargetScope: spawnKey.GetTargetScope(),
				OpId:        "op-steer-unsupported",
			}
			steerRes, err := driver.Steer(ctx, h, steerKey, spi.SteerPayload{TurnID: "t-none", Frame: frame})
			if err == nil && (steerRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED ||
				steerRes.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE) {
				t.Fatalf("不支持 Steer 的驱动必须显式返回 REJECTED(UNSUPPORTED_FEATURE)，实际: %+v", steerRes)
			}
		}

		// 6. Quiesce 必须返回明确枚举值（非 UNSPECIFIED）
		q, err := driver.Quiesce(ctx, h)
		if err != nil || q == nervv1.QuiesceState_QUIESCE_STATE_UNSPECIFIED {
			t.Fatalf("Quiesce 返回非法状态: q=%v err=%v", q, err)
		}

		// 7. ForwardPermissionReply 过期 conn_epoch 必须被拒（仅对支持权限回调的驱动验证）
		if cfg.SupportsPermission {
			staleReqKey := &nervv1.RequestKey{
				OwnerId:           "owner-alice",
				NodeId:            "node-1",
				InstanceId:        h.InstanceID,
				RunEpoch:          h.RunEpoch,
				ConnEpoch:         h.ConnEpoch + 99, // 故意错代
				NativeRequestId:   "req-stale",
				RequestGeneration: 1,
				RequestDigest:     bytes.Repeat([]byte{0x01}, 32),
				OptionsDigest:     bytes.Repeat([]byte{0x02}, 32),
				CardRev:           1,
			}
			permKey := &nervv1.OpKey{
				Issuer:      "hub-comp",
				SubjectId:   "supervisor",
				TargetScope: spawnKey.GetTargetScope(),
				OpId:        "op-perm-stale",
			}
			permRes, err := driver.ForwardPermissionReply(ctx, permKey, staleReqKey, spi.PermissionDecision{
				OptionID: "allow_once",
				Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
			})
			if err == nil && permRes.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
				t.Fatalf("错代 conn_epoch 的权限回送严禁返回 ACCEPTED: %+v", permRes)
			}
		}

		// 8. CancelTurn 必须可调用且不死锁
		cancelKey := &nervv1.OpKey{
			Issuer:      "hub-comp",
			SubjectId:   "runner",
			TargetScope: spawnKey.GetTargetScope(),
			OpId:        "op-cancel-1",
		}
		if cancelRes, err := driver.CancelTurn(ctx, h, cancelKey, "t-cancel-check"); err == nil && cancelRes.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_UNSPECIFIED {
			t.Fatalf("CancelTurn 返回了未指定的 OutcomeStatus: %+v", cancelRes)
		}
	})
}
