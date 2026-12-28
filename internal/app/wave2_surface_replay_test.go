package app

import (
	"context"
	"fmt"
	"testing"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
)

// TestSurfaceDetailHubRingReplayAndBounds 验证 surfaceDetailHub：
// 1. 为每个 Agent 分配单调 chunk_seq 并保留 SurfaceChunkKind / turn_id；
// 2. 严格执行 128 块上限淘汰；
// 3. replay_recent=true 与 after_seq>0 先发 initialBarriers 再按序回放并无缝切实时增量；
// 4. 严格同 Owner 隔离（他 Owner 无法回放）。
func TestSurfaceDetailHubRingReplayAndBounds(t *testing.T) {
	ctx := context.Background()
	b := &appBackend{
		surfaceHub: newSurfaceDetailHub(),
	}

	// 写入 140 块（超出 128 块上限 -> 仅保留 seq 13..140）
	for i := 1; i <= 140; i++ {
		b.EmitSurfaceDetailChunk("owner_alice", &nervv1alpha1.SurfaceDetailChunk{
			ScopeRef:  "board://hub/sw-1/1",
			AgentId:   "ag-ring",
			ChunkKind: "token_delta",
			TurnId:    "turn-r1",
			Payload:   []byte(fmt.Sprintf("chunk-%d", i)),
		})
	}

	alice := &nervv1.Principal{Issuer: "hub", SubjectId: "human:alice", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN, OwnerId: "owner_alice"}
	bob := &nervv1.Principal{Issuer: "hub", SubjectId: "human:bob", Kind: nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN, OwnerId: "owner_bob"}

	// 1. replay_recent=true：先收到 initialBarriers，紧接着按序收到全部 128 块（seq 13..140）
	ch, cleanup, err := b.WatchSurfaceDetail(ctx, alice, &nervv1alpha1.WatchSurfaceDetailRequest{
		SubscriptionId: "sub-replay-all",
		InterestRev:    1,
		AgentIds:       []string{"ag-ring"},
		ReplayRecent:   true,
	})
	if err != nil {
		t.Fatalf("WatchSurfaceDetail(replay_recent) 失败: %v", err)
	}
	defer cleanup()

	first := <-ch
	if first.GetInitialBarriers() == nil {
		t.Fatalf("首帧必须为 initialBarriers，实际: %+v", first)
	}
	var got []*nervv1alpha1.SurfaceDetailChunk
	for range surfaceDetailRingMaxChunks {
		f := <-ch
		if f.GetChunk() == nil {
			t.Fatalf("回放帧期望 Chunk，实际: %+v", f)
		}
		got = append(got, f.GetChunk())
	}
	if got[0].GetChunkSeq() != 13 || got[len(got)-1].GetChunkSeq() != 140 {
		t.Fatalf("环缓冲回放序号应为 13..140，实际 %d..%d", got[0].GetChunkSeq(), got[len(got)-1].GetChunkSeq())
	}
	if got[0].GetKind() != nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_TOKEN_DELTA || got[0].GetTurnId() != "turn-r1" {
		t.Fatalf("回放块缺少标准化 kind 或 turn_id: %+v", got[0])
	}

	// 2. 无缝切实时推送（seq 141）
	b.EmitSurfaceDetailChunk("owner_alice", &nervv1alpha1.SurfaceDetailChunk{
		ScopeRef:  "board://hub/sw-1/1",
		AgentId:   "ag-ring",
		ChunkKind: "tool_call",
		TurnId:    "turn-r1",
		Payload:   []byte(`{"tool":"grep"}`),
	})
	select {
	case live := <-ch:
		c := live.GetChunk()
		if c == nil || c.GetChunkSeq() != 141 || c.GetKind() != nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_TOOL_CALL {
			t.Fatalf("实时切换块不符: %+v", live)
		}
	case <-time.After(time.Second):
		t.Fatal("等待实时推送块超时")
	}

	// 3. after_seq=139：仅回放 140 与 141
	ch2, cleanup2, err := b.WatchSurfaceDetail(ctx, alice, &nervv1alpha1.WatchSurfaceDetailRequest{
		SubscriptionId: "sub-after-seq",
		InterestRev:    1,
		AgentIds:       []string{"ag-ring"},
		AfterSeq:       139,
	})
	if err != nil {
		t.Fatalf("WatchSurfaceDetail(after_seq) 失败: %v", err)
	}
	defer cleanup2()
	if (<-ch2).GetInitialBarriers() == nil {
		t.Fatal("after_seq 订阅首帧应为 initialBarriers")
	}
	c140 := (<-ch2).GetChunk()
	c141 := (<-ch2).GetChunk()
	if c140.GetChunkSeq() != 140 || c141.GetChunkSeq() != 141 {
		t.Fatalf("after_seq=139 期望回放 140,141，实际 %d,%d", c140.GetChunkSeq(), c141.GetChunkSeq())
	}

	// 4. Bob（跨 Owner）订阅同一 Agent 绝不能收到 Alice 环中任何回放块
	chBob, cleanupBob, err := b.WatchSurfaceDetail(ctx, bob, &nervv1alpha1.WatchSurfaceDetailRequest{
		SubscriptionId: "sub-bob",
		InterestRev:    1,
		AgentIds:       []string{"ag-ring"},
		ReplayRecent:   true,
	})
	if err != nil {
		t.Fatalf("Bob 建流失败: %v", err)
	}
	defer cleanupBob()
	_ = <-chBob // initialBarriers
	select {
	case leaked := <-chBob:
		t.Fatalf("跨 Owner 严禁回放 Alice 的 L2 环缓冲块: %+v", leaked)
	case <-time.After(50 * time.Millisecond):
	}
}
