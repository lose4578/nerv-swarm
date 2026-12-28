package app

import (
	"context"
	"strings"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const cardReapInterval = 30 * time.Second

// loadAgentSnapshotMap 汇总当前已知全部 Agent 最新快照（优先本机 Runner，补齐 KV 权威记录）。
func (b *appBackend) loadAgentSnapshotMap(ctx context.Context) map[string]*nervv1.Agent {
	byID := make(map[string]*nervv1.Agent)
	if b.kvStore() != nil {
		seen := make(map[string]struct{})
		b.mu.RLock()
		for k := range b.agentKeys {
			seen[k] = struct{}{}
		}
		b.mu.RUnlock()
		for _, k := range b.listBucketKeys(ctx, kvBucketAgents) {
			seen[k] = struct{}{}
		}
		for k := range seen {
			var ag nervv1.Agent
			if b.getProtoKV(ctx, kvBucketAgents, k, &ag) == nil && ag.GetAgentId() != "" {
				byID[ag.GetAgentId()] = &ag
			}
		}
	}
	if b.rt != nil && b.rt.Runner != nil {
		if recs, err := b.rt.Runner.ListAgents(ctx); err == nil {
			for _, rec := range recs {
				if rec != nil && rec.Agent != nil && rec.Agent.GetAgentId() != "" {
					cp := proto.Clone(rec.Agent).(*nervv1.Agent)
					applyAgentLaunchDisplayMeta(cp, rec.WorkDir, rec.PermissionMode, rec.Effort)
					byID[cp.GetAgentId()] = cp
				}
			}
		}
	}
	return byID
}

// matchAgentForRequestKey 通过 RequestKey.InstanceId 定位对应的 Agent 记录（兼容直接匹配与换代前缀匹配）。
func matchAgentForRequestKey(rk *nervv1.RequestKey, agents map[string]*nervv1.Agent) *nervv1.Agent {
	if rk == nil || len(agents) == 0 {
		return nil
	}
	instID := strings.TrimSpace(rk.GetInstanceId())
	if instID == "" {
		return nil
	}
	for _, ag := range agents {
		if ag == nil {
			continue
		}
		if ag.GetInstanceId() == instID {
			return ag
		}
	}
	// 若 Agent 已换代（inst-<agent_id>-2）而旧卡仍持 inst-<agent_id>-1，按标准实例命名前缀匹配同一 Agent。
	for _, ag := range agents {
		if ag == nil || ag.GetAgentId() == "" {
			continue
		}
		if strings.HasPrefix(instID, "inst-"+ag.GetAgentId()+"-") {
			return ag
		}
	}
	return nil
}

// determineOpenCardClosure 判断 OPEN 状态卡片是否已过期或目标 Agent 已终止/换代，返回应收口终态。
func determineOpenCardClosure(card *nervv1.PendingConfirmationCard, now time.Time, agents map[string]*nervv1.Agent) (nervv1.CardState, bool) {
	if card == nil || card.GetState() != nervv1.CardState_CARD_STATE_OPEN {
		return nervv1.CardState_CARD_STATE_UNSPECIFIED, false
	}
	if exp := card.GetExpiresAt(); exp != nil && !now.Before(exp.AsTime()) {
		return nervv1.CardState_CARD_STATE_EXPIRED, true
	}
	if rk := card.GetRequestKey(); rk != nil {
		if ag := matchAgentForRequestKey(rk, agents); ag != nil {
			if ag.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD {
				return nervv1.CardState_CARD_STATE_STALE, true
			}
			if rk.GetRunEpoch() > 0 && ag.GetRunEpoch() > rk.GetRunEpoch() {
				return nervv1.CardState_CARD_STATE_STALE, true
			}
		}
	}
	return nervv1.CardState_CARD_STATE_UNSPECIFIED, false
}

// closeOpenCardCAS 以乐观 CAS 将 OPEN 卡片推进为 EXPIRED/STALE/CANCELLED 终态并向 StreamHub 推送收件箱变更。
func (b *appBackend) closeOpenCardCAS(ctx context.Context, cardID string, targetState nervv1.CardState) (*nervv1.PendingConfirmationCard, bool) {
	if b == nil || b.kvStore() == nil || cardID == "" || !allowedCardResultTransition(nervv1.CardState_CARD_STATE_OPEN, targetState) {
		return nil, false
	}
	for attempt := 0; attempt < 4; attempt++ {
		rec, kvRev, err := b.loadCardRecord(ctx, cardID)
		if err != nil || rec == nil || rec.Card == nil {
			return nil, false
		}
		if rec.Card.GetState() != nervv1.CardState_CARD_STATE_OPEN {
			return rec.Card, false
		}
		rec.Card.State = targetState
		rec.Card.CardRev++
		rec.PendingDispatch = nil
		raw, err := encodeCardRecord(rec)
		if err != nil {
			return nil, false
		}
		if _, err := b.kvStore().Update(ctx, kvBucketCards, cardID, raw, kvRev); err != nil {
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
				continue
			}
			return nil, false
		}
		b.mu.Lock()
		delete(b.lastCardDispatch, cardID)
		hub := b.streams
		b.mu.Unlock()
		if hub != nil {
			hub.PublishInboxUpdate(&nervv1.InboxItem{
				ItemId:    "item_" + cardID,
				Kind:      rec.Card.GetKind(),
				Card:      rec.Card,
				UpdatedAt: timestamppb.Now(),
			})
		}
		return rec.Card, true
	}
	return nil, false
}

// reapStaleAndExpiredCards 扫描全部已登记卡片，将已过期或目标 Agent 已 DEAD 的 OPEN 卡 CAS 收口并推送更新。
func (b *appBackend) reapStaleAndExpiredCards(ctx context.Context) int {
	if b == nil || b.kvStore() == nil {
		return 0
	}
	keySet := make(map[string]struct{})
	b.mu.RLock()
	for k := range b.cardKeys {
		keySet[k] = struct{}{}
	}
	b.mu.RUnlock()
	for _, k := range b.listBucketKeys(ctx, kvBucketCards) {
		keySet[k] = struct{}{}
	}
	if len(keySet) == 0 {
		return 0
	}

	now := time.Now().UTC()
	var agents map[string]*nervv1.Agent
	agentsLoaded := false
	closedCount := 0

	for k := range keySet {
		rec, _, err := b.loadCardRecord(ctx, k)
		if err != nil || rec == nil || rec.Card == nil || rec.Card.GetState() != nervv1.CardState_CARD_STATE_OPEN {
			continue
		}
		if rec.Card.GetRequestKey() != nil && !agentsLoaded {
			agents = b.loadAgentSnapshotMap(ctx)
			agentsLoaded = true
		}
		targetState, shouldClose := determineOpenCardClosure(rec.Card, now, agents)
		if !shouldClose {
			continue
		}
		if _, changed := b.closeOpenCardCAS(ctx, rec.Card.GetCardId(), targetState); changed {
			closedCount++
		}
	}
	return closedCount
}
