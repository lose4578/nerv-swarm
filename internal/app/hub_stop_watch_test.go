package app

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/drivers/shared"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	fakedriver "github.com/nerv-project/nerv/testkit/fakes/driver"
	"google.golang.org/protobuf/proto"
)

// TestHubStopLockWatchPromotesSwarmStopToStopped 验证 Hub(rt=nil) + Worker Node 拓扑下：
// 发起 Swarm 级 EmergencyStop 后，一旦 Worker Node 落盘 stop_lock_holder.* 确认键，
// Hub 的 L1 WatchMeshSummary 立即将权威停机态从 STOP_REQUESTED 推进为 STOPPED。
func TestHubStopLockWatchPromotesSwarmStopToStopped(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	drvA := newScenarioDriver("sdk", nil)
	regA := shared.NewRegistry()
	if err := regA.Register("sdk", drvA); err != nil {
		t.Fatal(err)
	}
	regB := shared.NewRegistry()
	if err := regB.Register("sdk", fakedriver.NewFakeDriver(fakedriver.Config{DriverName: "sdk"})); err != nil {
		t.Fatal(err)
	}

	c := startScenarioCluster(t, ctx, scenarioClusterOpts{
		authID:       "hub-stop-watch",
		nodeADrivers: regA,
		nodeBDrivers: regB,
	})
	swarmID, _ := c.createSwarm(ctx, "StopWatch Swarm")
	_ = c.startAgent(ctx, swarmID, c.nodeAID, "sdk", "coordinator", "lead-stop")

	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()
	sumStream, err := c.streamCli.WatchMeshSummary(
		watchCtx,
		withIdentity(connect.NewRequest(&nervv1.WatchMeshSummaryRequest{ClientId: "test-stop-watch"}), c.authorityID, c.subjectID, c.ownerID),
	)
	if err != nil {
		t.Fatalf("WatchMeshSummary 失败: %v", err)
	}
	badgeCh := make(chan string, 64)
	go func() {
		defer sumStream.Close()
		for sumStream.Receive() {
			if b := sumStream.Msg().GetSummary().GetStatusBadge(); b != "" {
				select {
				case badgeCh <- b:
				default:
				}
			}
		}
	}()
	time.Sleep(100 * time.Millisecond)

	if _, err := c.swarmCli.EmergencyStop(ctx, withIdentity(connect.NewRequest(&nervv1.EmergencyStopRequest{
		OpKey:   c.nextOpKey(c.authorityID+"/swarm/"+swarmID, "stop-watch"),
		SwarmId: swarmID,
		Reason:  "verify hub stop_lock_holder watch",
	}), c.authorityID, c.subjectID, c.ownerID)); err != nil {
		t.Fatalf("EmergencyStop 失败: %v", err)
	}

	wantBadge := "stop_state:STOPPED:swarm:" + swarmID + ":1"
	deadline := time.After(8 * time.Second)
	for {
		select {
		case got := <-badgeCh:
			if got == wantBadge {
				return
			}
		case <-deadline:
			t.Fatalf("超时未在 Hub L1 WatchMeshSummary 收到 %q", wantBadge)
		}
	}
}

// TestReplayPendingControlStopsRespectsLease 验证定时扫描 replayPendingControlStops(false)
// 不会抢占租约未到期的 PENDING_PUBLISH 急停记录，而重启接管 replayPendingControlStops(true) 会立即补发并转为 PUBLISHED。
func TestReplayPendingControlStopsRespectsLease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	c := startScenarioCluster(t, ctx, scenarioClusterOpts{
		authID: "hub-stop-lease",
	})
	kv := c.hub.backend.transport.KVStore()
	envBytes, err := proto.Marshal(&nervv1.CanonicalEnvelope{
		ProtocolVersion: "nerv/1",
		AuthorityId:     c.authorityID,
		PayloadType:     "emergency_stop",
	})
	if err != nil {
		t.Fatal(err)
	}
	rec := storedControlOp{
		Kind:                 "emergency_stop",
		State:                "PENDING_PUBLISH",
		PublishSubject:       "nerv.ctl.broadcast.emergency_stop",
		PublishEnvPB:         envBytes,
		ClaimExpiresAtUnixNs: time.Now().Add(30 * time.Second).UnixNano(),
	}
	raw, err := json.Marshal(&rec)
	if err != nil {
		t.Fatal(err)
	}
	const key = "op_lease_test_pending_stop"
	rev, err := kv.Put(ctx, kvBucketControlOps, key, raw)
	if err != nil {
		t.Fatal(err)
	}

	// 非接管定时扫描不得提前篡改仍在租约内的 PENDING_PUBLISH 记录
	c.hub.backend.replayPendingControlStops(ctx, false)
	afterNormal, err := kv.Get(ctx, kvBucketControlOps, key)
	if err != nil {
		t.Fatal(err)
	}
	var gotNormal storedControlOp
	if err := json.Unmarshal(afterNormal.Value, &gotNormal); err != nil {
		t.Fatal(err)
	}
	if gotNormal.State != "PENDING_PUBLISH" || afterNormal.Revision != rev {
		t.Fatalf("租约未到期时不应被定时扫描抢占: state=%s rev=%d (want PENDING_PUBLISH rev=%d)", gotNormal.State, afterNormal.Revision, rev)
	}

	// 启动恢复强接管 (forceTakeover=true) 必须立即补发并转为 PUBLISHED
	c.hub.backend.replayPendingControlStops(ctx, true)
	afterForce, err := kv.Get(ctx, kvBucketControlOps, key)
	if err != nil {
		t.Fatal(err)
	}
	var gotForce storedControlOp
	if err := json.Unmarshal(afterForce.Value, &gotForce); err != nil {
		t.Fatal(err)
	}
	if gotForce.State != "PUBLISHED" {
		t.Fatalf("forceTakeover=true 应立即补发并推进至 PUBLISHED，实际 state=%s", gotForce.State)
	}
}

var _ nervv1connect.StreamServiceClient
