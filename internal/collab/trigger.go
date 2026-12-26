package collab

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const maxTriggersPerMinutePerRule = 10

// UpsertRule 注册或更新一等触发规则（cron / on_event / on_artifact / on_idle / on_stall）。
func (e *Engine) UpsertRule(_ context.Context, req *nervv1.UpsertTriggerRequest) (*nervv1.OpResult, error) {
	if req == nil || req.GetRule() == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "UpsertTriggerRequest.rule 不能为空")
	}
	if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
		return rejectedResult(req.GetOpKey(), spi.ErrorCodeOf(err), err.Error()), nil
	}
	rule := proto.Clone(req.GetRule()).(*nervv1.TriggerRule)
	if rule.GetRuleId() == "" || rule.GetKind() == nervv1.TriggerKind_TRIGGER_KIND_UNSPECIFIED {
		return rejectedResult(req.GetOpKey(), nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "rule_id 与 kind 不能为空"), nil
	}
	if rule.GetHomeAuthorityId() == "" {
		rule.HomeAuthorityId = e.cfg.AuthorityID
	}

	e.trigMu.Lock()
	defer e.trigMu.Unlock()

	if prev, ok := e.rules[rule.GetRuleId()]; ok && rule.GetRuleRev() <= prev.GetRuleRev() {
		rule.RuleRev = prev.GetRuleRev() + 1
	} else if rule.GetRuleRev() == 0 {
		rule.RuleRev = 1
	}
	e.rules[rule.GetRuleId()] = rule

	return &nervv1.OpResult{
		Key:    proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Receipt: &nervv1.Receipt{
			OpKey:         proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED,
			AuthorityId:   e.cfg.AuthorityID,
			IssuedAt:      timestamppb.New(e.now()),
			EffectEvidence: &nervv1.EffectEvidence{
				EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED,
				EffectRef:     rule.GetRuleId(),
				EffectRev:     rule.GetRuleRev(),
			},
		},
	}, nil
}

// EvaluateOnEvent 针对已决事件评估 on_event 与 on_artifact 规则：
// 1. on_artifact 强制校验 Artifact 字节可达与 SHA-256 验真（T11）；
// 2. 先落 Fire 唯一键至 local-state.db 再推进检查点，确保删 projection.db 与重启零双火；
// 3. 启用单规则时间窗回路联锁，防止触发器风暴。
func (e *Engine) EvaluateOnEvent(ctx context.Context, decidedEvent *nervv1.CanonicalEnvelope) ([]*nervv1.TriggerFiredEvent, error) {
	if decidedEvent == nil || decidedEvent.GetRef() == nil || e.recoveryRequired.Load() {
		return nil, nil
	}
	scopeRef, err := spi.FormatScopeRef(decidedEvent.GetRef().GetStreamKey())
	if err != nil {
		return nil, err
	}
	sourceURI, err := spi.FormatEventRefURI(decidedEvent.GetRef())
	if err != nil {
		return nil, err
	}

	e.trigMu.Lock()
	var candidates []*nervv1.TriggerRule
	for _, r := range e.rules {
		if !r.GetEnabled() {
			continue
		}
		if r.GetScopeRef() != "" && r.GetScopeRef() != scopeRef {
			continue
		}
		if r.GetKind() == nervv1.TriggerKind_TRIGGER_KIND_ON_EVENT || r.GetKind() == nervv1.TriggerKind_TRIGGER_KIND_ON_ARTIFACT {
			candidates = append(candidates, proto.Clone(r).(*nervv1.TriggerRule))
		}
	}
	e.trigMu.Unlock()

	var fired []*nervv1.TriggerFiredEvent
	for _, rule := range candidates {
		if rule.GetEventFilter() != "" && !strings.Contains(decidedEvent.GetPayloadType(), rule.GetEventFilter()) && !strings.Contains(decidedEvent.GetSubjectSubpath(), rule.GetEventFilter()) {
			continue
		}

		var matchedArtifact string
		if rule.GetKind() == nervv1.TriggerKind_TRIGGER_KIND_ON_ARTIFACT {
			for _, u := range decidedEvent.GetRefUris() {
				if strings.HasPrefix(u, "artifact://") {
					matchedArtifact = u
					break
				}
			}
			if matchedArtifact == "" {
				continue
			}
			// T11 字节可达门禁：目标执行侧未拿到完整校验通过的字节前，点火数严格为 0。
			reachable, err := e.CheckArtifactReachable(ctx, e.cfg.LocalNodeID, matchedArtifact)
			if err != nil || !reachable {
				continue
			}
		}

		if !e.allowTriggerWindow(rule.GetRuleId(), e.now()) {
			continue
		}

		fireKey := fmt.Sprintf("%s|%s|%d|%s", rule.GetHomeAuthorityId(), rule.GetRuleId(), rule.GetRuleRev(), sourceURI)
		derivedOpID := deriveFireOpID(fireKey)

		// 先落 Fire 唯一去重键至 local-state.db（删 projection.db 绝不丢失），再推进消费位点。
		created, err := e.recordFireOnce(ctx, fireKey, rule, derivedOpID, decidedEvent.GetRef().GetSeq())
		if err != nil {
			return nil, err
		}
		if !created {
			continue
		}

		ev := &nervv1.TriggerFiredEvent{
			HomeAuthorityId: rule.GetHomeAuthorityId(),
			RuleId:          rule.GetRuleId(),
			RuleRev:         rule.GetRuleRev(),
			SourceRef:       proto.Clone(decidedEvent.GetRef()).(*nervv1.EventRef),
			DerivedOpId:     derivedOpID,
			TargetRole:      rule.GetTargetRole(),
			ArtifactUri:     matchedArtifact,
		}
		fired = append(fired, ev)
	}
	return fired, nil
}

// EvaluateOnStall 评估 on_stall 规则：显式排除 BLOCKED(awaiting_human) 与进行中盲评轮。
func (e *Engine) EvaluateOnStall(ctx context.Context, swarmID string, now time.Time) (*nervv1.TriggerFiredEvent, error) {
	if swarmID == "" || e.recoveryRequired.Load() {
		return nil, nil
	}

	e.trigMu.Lock()
	info, hasInfo := e.stallStates[swarmID]
	var matchedRule *nervv1.TriggerRule
	for _, r := range e.rules {
		if r.GetEnabled() && r.GetKind() == nervv1.TriggerKind_TRIGGER_KIND_ON_STALL &&
			(r.GetScopeRef() == "" || strings.Contains(r.GetScopeRef(), "/"+swarmID+"/")) {
			matchedRule = proto.Clone(r).(*nervv1.TriggerRule)
			break
		}
	}
	e.trigMu.Unlock()

	if matchedRule == nil || !hasInfo {
		return nil, nil
	}
	// 硬规则：处于 BLOCKED(awaiting_human) 时绝不误报停滞。
	if info.AwaitingHuman {
		return nil, nil
	}
	threshold := info.StallThreshold
	if threshold <= 0 {
		threshold = 5 * time.Minute
	}
	if now.Sub(info.LastActivity) < threshold {
		return nil, nil
	}

	// 排除存在活跃提交期盲评轮的情况。
	e.seqMu.Lock()
	for _, rr := range e.rooms {
		if rr.activeRound != nil && rr.activeRound.phase == nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_COMMITTING {
			e.seqMu.Unlock()
			return nil, nil
		}
	}
	e.seqMu.Unlock()

	slot := now.UTC().Truncate(threshold).Format(time.RFC3339)
	fireKey := fmt.Sprintf("%s|%s|%d|stall:%s:%s", matchedRule.GetHomeAuthorityId(), matchedRule.GetRuleId(), matchedRule.GetRuleRev(), swarmID, slot)
	derivedOpID := deriveFireOpID(fireKey)
	created, err := e.recordFireOnce(ctx, fireKey, matchedRule, derivedOpID, 0)
	if err != nil || !created {
		return nil, err
	}

	return &nervv1.TriggerFiredEvent{
		HomeAuthorityId: matchedRule.GetHomeAuthorityId(),
		RuleId:          matchedRule.GetRuleId(),
		RuleRev:         matchedRule.GetRuleRev(),
		ScheduledSlot:   slot,
		DerivedOpId:     derivedOpID,
		TargetRole:      matchedRule.GetTargetRole(),
	}, nil
}

func (e *Engine) recordFireOnce(ctx context.Context, fireKey string, rule *nervv1.TriggerRule, derivedOpID string, sourceSeq uint64) (bool, error) {
	if e.cfg.LocalState == nil {
		return true, nil
	}
	_, err := e.cfg.LocalState.KV("trigger_fires").Create(ctx, fireKey, []byte(derivedOpID))
	if errors.Is(err, localstore.ErrKeyExists) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if sourceSeq > 0 {
		_ = e.cfg.LocalState.AdvanceMonotonic(ctx, "trigger_checkpoint", rule.GetRuleId(), sourceSeq, nil)
	}
	return true, nil
}

func (e *Engine) allowTriggerWindow(ruleID string, now time.Time) bool {
	e.trigMu.Lock()
	defer e.trigMu.Unlock()

	cutoff := now.Add(-time.Minute)
	hits := e.triggerWindowHits[ruleID]
	kept := hits[:0]
	for _, ts := range hits {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}
	if len(kept) >= maxTriggersPerMinutePerRule {
		e.triggerWindowHits[ruleID] = kept
		return false
	}
	e.triggerWindowHits[ruleID] = append(kept, now)
	return true
}

func deriveFireOpID(fireKey string) string {
	sum := sha256.Sum256([]byte("nerv.fire.v1\x00" + fireKey))
	return "fire-" + hex.EncodeToString(sum[:16])
}
