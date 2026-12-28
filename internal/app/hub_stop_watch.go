package app

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"slices"
	"strings"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
)

// startHubStopLockWatch 在 Hub 侧（rt==nil）监听 Worker Node 落盘的 stop_lock_holder.* 确认键：
// 当广播型 STOP（swarm / agent）的全部在线目标节点均已确认落锁至 >= stopEpoch 时，
// 立即将 Hub L1 WatchMeshSummary 权威状态从 STOP_REQUESTED 推进为 STOPPED。
func (b *appBackend) startHubStopLockWatch(ctx context.Context) {
	kv := b.kvStore()
	if kv == nil {
		return
	}
	const prefix = "stop_lock_holder."
	handleEntry := func(ev spi.KVWatchEvent) {
		if ev.Deleted || !strings.HasPrefix(ev.Entry.Key, prefix) || len(ev.Entry.Value) != 8 {
			return
		}
		rest := strings.TrimPrefix(ev.Entry.Key, prefix)
		dot := strings.IndexByte(rest, '.')
		if dot <= 0 {
			return
		}
		rawScope, err := base64.RawURLEncoding.DecodeString(rest[:dot])
		if err != nil || len(rawScope) == 0 {
			return
		}
		scopeKey := string(rawScope)
		var swarmID, agentID string
		switch {
		case strings.HasPrefix(scopeKey, "swarm:"):
			swarmID = strings.TrimPrefix(scopeKey, "swarm:")
		case strings.HasPrefix(scopeKey, "agent:"):
			agentID = strings.TrimPrefix(scopeKey, "agent:")
		default:
			return
		}
		stopEpoch := binary.BigEndian.Uint64(ev.Entry.Value)
		if stopEpoch == 0 {
			return
		}
		if resumedFloor, rErr := readStopResumedEpoch(ctx, kv, scopeKey); rErr == nil && resumedFloor >= stopEpoch {
			return
		}
		holders, hErr := b.stopLockHoldersForScope(ctx, scopeKey, stopEpoch)
		if hErr != nil || len(holders) == 0 {
			return
		}
		for _, targetNode := range b.resolveTargetNodes(ctx, "", swarmID, agentID) {
			if targetNode == "" || targetNode == b.cfg.NodeID {
				continue
			}
			if !slices.Contains(holders, targetNode) {
				return
			}
		}
		b.publishStopScopeSummary(scopeKey, nervv1.StopPhase_STOP_PHASE_STOPPED, stopEpoch)
	}

	go func() {
		backoff := 100 * time.Millisecond
		for ctx.Err() == nil {
			ch, err := kv.Watch(ctx, kvBucketPolicyMeta, "stop_lock_holder.>")
			if err != nil {
				select {
				case <-ctx.Done():
					return
				case <-time.After(backoff):
				}
				if backoff < time.Second {
					backoff *= 2
				}
				continue
			}
			backoff = 100 * time.Millisecond
			for {
				select {
				case <-ctx.Done():
					return
				case ev, ok := <-ch:
					if !ok {
						goto reconnect
					}
					handleEntry(ev)
				}
			}
		reconnect:
		}
	}()
}
