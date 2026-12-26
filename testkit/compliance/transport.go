package compliance

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

// RunTransportComplianceSuite 校验任意 spi.MeshTransport 实现的 AuthorityLog、KVStore、ControlBus 与 P2P 准入 fail-closed 契约。
func RunTransportComplianceSuite(t *testing.T, newTransport func(t *testing.T) spi.MeshTransport) {
	t.Helper()

	t.Run("AuthorityLog", func(t *testing.T) {
		RunAuthorityLogComplianceSuite(t, func(t *testing.T) spi.AuthorityLog {
			tr := startTransport(t, newTransport)
			return tr.AuthorityLog()
		})
	})

	t.Run("KVStore", func(t *testing.T) {
		RunKVStoreComplianceSuite(t, func(t *testing.T) spi.KVStore {
			tr := startTransport(t, newTransport)
			return tr.KVStore()
		})
	})

	t.Run("LocalNodeAndControlBus", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		tr := startTransport(t, newTransport)

		node, err := tr.LocalNode(ctx)
		if err != nil || node == nil || node.GetNodeId() == "" || node.GetOwnerId() == "" {
			t.Fatalf("LocalNode 必须返回合法的 node_id 与 owner_id: node=%+v err=%v", node, err)
		}

		bus := tr.ControlBus()
		sub, err := bus.SubscribeControl(ctx, "comp-node-sub", "nerv.ctl.node-1.>")
		if err != nil {
			t.Fatalf("SubscribeControl 失败: %v", err)
		}
		defer func() { _ = sub.Close() }()

		sk := sampleStreamKey("hub-comp", "sw-ctl", 1)
		env := makeComplianceEnvelope(sk, "op-card-decided-1", []byte(`{"card_id":"c1"}`))
		env.PayloadType = "nerv.v1.CardDecidedEvent"

		if err := bus.PublishControl(ctx, "nerv.ctl.node-1.card.decided", env); err != nil {
			t.Fatalf("PublishControl 失败: %v", err)
		}

		select {
		case msg, ok := <-sub.Events():
			if !ok {
				t.Fatal("ControlSubscription 通道意外关闭")
			}
			if msg.Envelope == nil || msg.Envelope.GetOpId() != "op-card-decided-1" {
				t.Fatalf("ControlBus 收到不匹配事件: %+v", msg)
			}
			if err := sub.Ack(ctx, msg); err != nil {
				t.Fatalf("ControlSubscription.Ack 失败: %v", err)
			}
		case <-ctx.Done():
			t.Fatal("等待 ControlBus 事件超时")
		}
	})

	t.Run("PeerTransferAdmissionFailClosed", func(t *testing.T) {
		ctx := context.Background()
		tr := startTransport(t, newTransport)
		pt := tr.PeerTransfer()

		// 缺凭证必须 fail-closed 拒绝
		if err := pt.VerifyAdmission(ctx, nil, 1); err == nil {
			t.Fatal("空 NodeAdmissionCred 必须被拒绝")
		}

		// PENDING / QUARANTINED / REVOKED 节点必须被拒绝（封堵 autogroup:self 绕过）
		for _, badState := range []nervv1.NodeLifecycleState{
			nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_PENDING,
			nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_QUARANTINED,
			nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_REVOKED,
		} {
			cred := &nervv1.NodeAdmissionCred{
				OwnerId:        "owner-alice",
				NodeId:         "node-peer",
				NodePubkey:     []byte("pubkey-32-bytes-placeholder-0000"),
				NodeState:      badState,
				NodeStateEpoch: 5,
				ExpiresAt:      timestamppb.New(time.Now().Add(5 * time.Minute)),
				HubSignature:   []byte("sig"),
			}
			if err := pt.VerifyAdmission(ctx, cred, 1); err == nil {
				t.Fatalf("处于 %s 状态的节点凭证必须被拒绝", badState)
			}
		}

		// 过期凭证或落后 node_state_epoch 必须被拒绝
		expired := &nervv1.NodeAdmissionCred{
			OwnerId:        "owner-alice",
			NodeId:         "node-peer",
			NodePubkey:     []byte("pubkey-32-bytes-placeholder-0000"),
			NodeState:      nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE,
			NodeStateEpoch: 5,
			ExpiresAt:      timestamppb.New(time.Now().Add(-1 * time.Minute)),
			HubSignature:   []byte("sig"),
		}
		if err := pt.VerifyAdmission(ctx, expired, 1); err == nil {
			t.Fatal("已过期 NodeAdmissionCred 必须被拒绝")
		}

		staleEpoch := &nervv1.NodeAdmissionCred{
			OwnerId:        "owner-alice",
			NodeId:         "node-peer",
			NodePubkey:     []byte("pubkey-32-bytes-placeholder-0000"),
			NodeState:      nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE,
			NodeStateEpoch: 2,
			ExpiresAt:      timestamppb.New(time.Now().Add(5 * time.Minute)),
			HubSignature:   []byte("sig"),
		}
		if err := pt.VerifyAdmission(ctx, staleEpoch, 5); err == nil {
			t.Fatal("落后于 observedStateEpoch 的凭证必须被拒绝")
		}
	})
}

func startTransport(t *testing.T, newTransport func(t *testing.T) spi.MeshTransport) spi.MeshTransport {
	t.Helper()
	tr := newTransport(t)
	if err := tr.Start(context.Background()); err != nil {
		t.Fatalf("MeshTransport.Start 失败: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close(context.Background()) })
	return tr
}
