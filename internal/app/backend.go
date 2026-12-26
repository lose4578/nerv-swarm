package app

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nerv-project/nerv/internal/collab"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/gateway/streaming"
	"github.com/nerv-project/nerv/internal/mesh"
	"github.com/nerv-project/nerv/internal/policy"
	"github.com/nerv-project/nerv/internal/policy/profile"
	"github.com/nerv-project/nerv/internal/runtime"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	kvBucketNodes          = "nerv_nodes"
	kvBucketProjects       = "nerv_projects"
	kvBucketSwarms         = "nerv_swarms"
	kvBucketAgents         = "nerv_agents"
	kvBucketCards          = "nerv_cards"
	kvBucketCardDispatches = "nerv_card_dispatches"
	kvBucketStreams        = "nerv_streams"
	kvBucketProposals      = "nerv_proposals"
	kvBucketDelegations    = "nerv_delegations"
	kvBucketRevocations    = "nerv_revocations"
	kvBucketControlOps        = "nerv_control_ops"
	kvBucketPolicyMeta        = "nerv_policy_meta"
	kvBucketPendingDeliveries = "nerv_pending_deliveries"
	kvBucketDeliveryCursors   = "nerv_delivery_cursors"
	kvBucketDeliveredSeqs     = "nerv_delivered_seqs"

	payloadTypeCardOpened    = "nerv.v1.CardOpenedEvent"
	payloadTypeCardDecided   = "nerv.v1.CardDecidedEvent"
	payloadTypeCardResult    = "nerv.v1.CardResultReportedEvent"
	payloadTypeEmergencyStop = "nerv.v1.EmergencyStopIssuedEvent"
	payloadTypeCancelTurn    = "nerv.v1.CancelTurnRequest"
	payloadTypeScopeDelivery = "nerv.v1.BoardMessage"

	subjectBroadcastScopeDelivery = "nerv.ctl.broadcast.scope_delivery"
)

// appBackend 在组合根内将 M1/M2/M3（以及 Node/Standalone 侧的 M4）桥接为 M6 网关所需的全部后端接口。
// 在 hub 角色中 rt 恒为 nil，物理上不挂载任何 M4/M5 运行时。
type appBackend struct {
	cfg           CommonFlags
	bootID        string
	transport     *mesh.Transport
	policyEngine  *policy.Engine
	profileLoader *policy.ProfileLoader
	collabEngine  *collab.Engine
	rt            *runtime.Runtime // 仅 node / standalone 非空；hub 恒为 nil

	mu             sync.RWMutex
	streams        *streaming.Hub
	nodeKeys       map[string]struct{}
	projectKeys    map[string]struct{}
	swarmKeys      map[string]struct{}
	agentKeys      map[string]struct{}
	cardKeys       map[string]struct{}
	cardTargets    map[string]string // card_id -> target_node_id
	cardPayloads   map[string][]byte
	proposalKeys   map[string]struct{}
	delegationKeys map[string]struct{}
	revocationKeys map[string]struct{}
	stopEpoch         uint64
	opsFallback       map[string]*nervv1.OpResult
	pendingDeliveries map[string]*nervv1.CanonicalEnvelope
	broadcastedSeqs   map[string]struct{}
	revealCleanupRefs map[string][]uint64 // "scopeRef#revealSeq" -> included bodyRef seqs 待游标推进越过 revealSeq 后清理
	streamDelMu       map[string]*sync.Mutex
	ctlCancel         context.CancelFunc
	ready             atomic.Bool
}

func (b *appBackend) markReady()    { b.ready.Store(true) }
func (b *appBackend) isReady() bool { return b.ready.Load() }

func (b *appBackend) stopControlLoops() {
	b.mu.Lock()
	cancel := b.ctlCancel
	b.ctlCancel = nil
	b.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func allowedCardResultTransition(cur, next nervv1.CardState) bool {
	switch cur {
	case nervv1.CardState_CARD_STATE_DECIDED:
		switch next {
		case nervv1.CardState_CARD_STATE_APPLIED,
			nervv1.CardState_CARD_STATE_STALE,
			nervv1.CardState_CARD_STATE_EXPIRED,
			nervv1.CardState_CARD_STATE_UNKNOWN:
			return true
		default:
			return false
		}
	case nervv1.CardState_CARD_STATE_OPEN:
		// 未经 DecideCard 决定的 OPEN 卡片严禁直接进入 APPLIED/UNKNOWN，仅允许原生失效终态！
		switch next {
		case nervv1.CardState_CARD_STATE_STALE,
			nervv1.CardState_CARD_STATE_EXPIRED,
			nervv1.CardState_CARD_STATE_CANCELLED:
			return true
		default:
			return false
		}
	default:
		return false
	}
}

func encodeSafeKVKey(raw string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func isTerminalCardState(s nervv1.CardState) bool {
	switch s {
	case nervv1.CardState_CARD_STATE_APPLIED,
		nervv1.CardState_CARD_STATE_EXPIRED,
		nervv1.CardState_CARD_STATE_STALE,
		nervv1.CardState_CARD_STATE_CANCELLED:
		return true
	default:
		return false
	}
}

func newAppBackend(
	cfg CommonFlags,
	tr *mesh.Transport,
	pe *policy.Engine,
	pl *policy.ProfileLoader,
	ce *collab.Engine,
	rt *runtime.Runtime,
) *appBackend {
	return &appBackend{
		cfg:            cfg,
		bootID:         uuid.NewString(),
		transport:      tr,
		policyEngine:   pe,
		profileLoader:  pl,
		collabEngine:   ce,
		rt:             rt,
		nodeKeys:       make(map[string]struct{}),
		projectKeys:    make(map[string]struct{}),
		swarmKeys:      make(map[string]struct{}),
		agentKeys:      make(map[string]struct{}),
		cardKeys:       make(map[string]struct{}),
		cardTargets:    make(map[string]string),
		cardPayloads:   make(map[string][]byte),
		proposalKeys:   make(map[string]struct{}),
		delegationKeys: make(map[string]struct{}),
		revocationKeys:    make(map[string]struct{}),
		opsFallback:       make(map[string]*nervv1.OpResult),
		pendingDeliveries: make(map[string]*nervv1.CanonicalEnvelope),
		broadcastedSeqs:   make(map[string]struct{}),
		revealCleanupRefs: make(map[string][]uint64),
		streamDelMu:       make(map[string]*sync.Mutex),
	}
}

func (b *appBackend) setStreamHub(h *streaming.Hub) {
	b.mu.Lock()
	b.streams = h
	b.mu.Unlock()
}

// StartHubControlLoop 启动 Hub 侧跨进程控制事件消费循环与未完成发布后台补发循环：
// 接收 Node 上报的 card.open / card.result，并自动恢复未发出的 card.decided、STOP 与权威消息投递广播。
func (b *appBackend) StartHubControlLoop(ctx context.Context) error {
	cb := b.transport.ControlBus()
	if cb == nil {
		return nil
	}

	loopCtx, cancel := context.WithCancel(ctx)
	b.mu.Lock()
	if b.ctlCancel != nil {
		b.ctlCancel()
	}
	b.ctlCancel = cancel
	b.mu.Unlock()

	b.replayPendingCardDispatches(loopCtx)
	b.replayPendingControlStops(loopCtx, true)
	b.reconcilePendingDecideOps(loopCtx, true)
	b.replayPendingDeliveries(loopCtx)
	b.reconcileAuthorityDeliveries(loopCtx)

	openSub, err := cb.SubscribeControl(loopCtx, "nerv-hub-card-open-"+sanitizeSegment(b.cfg.AuthorityID), "nerv.ctl.card.open.>")
	if err != nil {
		cancel()
		return fmt.Errorf("订阅 card.open 控制总线失败: %w", err)
	}
	resSub, err := cb.SubscribeControl(loopCtx, "nerv-hub-card-result-"+sanitizeSegment(b.cfg.AuthorityID), "nerv.ctl.card.result.>")
	if err != nil {
		cancel()
		_ = openSub.Close()
		return fmt.Errorf("订阅 card.result 控制总线失败: %w", err)
	}

	go func() {
		defer openSub.Close()
		for {
			select {
			case <-loopCtx.Done():
				return
			case msg, ok := <-openSub.Events():
				if !ok {
					return
				}
				if err := b.handleCardOpenedControl(loopCtx, msg.Envelope); err == nil {
					_ = openSub.Ack(loopCtx, msg)
				}
			}
		}
	}()

	go func() {
		defer resSub.Close()
		for {
			select {
			case <-loopCtx.Done():
				return
			case msg, ok := <-resSub.Events():
				if !ok {
					return
				}
				if err := b.handleCardResultControl(loopCtx, msg.Envelope); err == nil {
					_ = resSub.Ack(loopCtx, msg)
				}
			}
		}
	}()

	// R5-P1-01 + NEW-P0-01 + NEW-P0-02：后台定时补发未成功写入控制流的权威消息广播（含权威日志游标对账）、待发布/过期占位 STOP 与待派发卡片。
	go func() {
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-loopCtx.Done():
				return
			case <-ticker.C:
				b.replayPendingDeliveries(loopCtx)
				b.reconcileAuthorityDeliveries(loopCtx)
				b.replayPendingControlStops(loopCtx, false)
				b.reconcilePendingDecideOps(loopCtx, false)
				b.replayPendingCardDispatches(loopCtx)
			}
		}
	}()

	return nil
}

func (b *appBackend) handleCardOpenedControl(ctx context.Context, env *nervv1.CanonicalEnvelope) error {
	if env == nil || env.GetPayloadType() != payloadTypeCardOpened {
		return nil
	}
	if err := spi.CheckRequiredFeatures(env.GetRequiredFeatures(), defaultSupportedFeatureSet()); err != nil {
		return nil
	}
	var ev nervv1.CardOpenedEvent
	if err := proto.Unmarshal(env.GetPayload(), &ev); err != nil {
		return nil
	}
	cardID := ev.GetCardId()
	if cardID == "" {
		cardID = "card_" + uuid.NewString()[:8]
	}
	nonce := ev.GetNonce()
	if len(nonce) == 0 {
		nonce = make([]byte, 16)
		_, _ = rand.Read(nonce)
	}
	expiresAt := ev.GetExpiresAt()
	if expiresAt == nil {
		expiresAt = timestamppb.New(time.Now().UTC().Add(5 * time.Minute))
	}
	actionType := ev.GetActionType()
	if actionType == "" {
		actionType = "native_permission"
	}
	actionDigest := ev.GetActionDigest()
	if len(actionDigest) == 0 {
		actionDigest, _ = spi.ComputeActionDigest(actionType, ev.GetRequestDigest(), ev.GetResourceRev(), max(ev.GetPolicyRev(), 1), nonce, expiresAt.AsTime().UnixNano())
	}
	shortCode := ev.GetShortCode()
	if shortCode == "" {
		shortCode = strings.ToUpper(hex.EncodeToString(nonce[:2]) + "-" + hex.EncodeToString(nonce[2:4]))
	}
	cardRev := ev.GetCardRev()
	if cardRev == 0 {
		cardRev = 1
	}
	reqPresence := ev.GetRequiredPresence()
	if reqPresence == nervv1.PresenceTier_PRESENCE_TIER_UNSPECIFIED {
		if b.cfg.LocalTrustOnly {
			reqPresence = nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY
		} else {
			reqPresence = nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND
		}
	}

	ownerID := ev.GetOwnerId()
	if ownerID == "" {
		ownerID = b.cfg.OwnerID
	}

	card := &nervv1.PendingConfirmationCard{
		CardId:           cardID,
		CardRev:          cardRev,
		Kind:             ev.GetKind(),
		State:            nervv1.CardState_CARD_STATE_OPEN,
		OwnerId:          ownerID,
		AuthorityId:      b.cfg.AuthorityID,
		AuthorityName:    b.cfg.AuthorityName,
		ShortCode:        shortCode,
		RequestKey:       ev.GetRequestKey(),
		ActionType:       actionType,
		ActionDigest:     actionDigest,
		RequestDigest:    ev.GetRequestDigest(),
		OptionsDigest:    ev.GetOptionsDigest(),
		ResourceRev:      ev.GetResourceRev(),
		PolicyRev:        max(ev.GetPolicyRev(), 1),
		PairingEpoch:     ev.GetPairingEpoch(),
		Nonce:            nonce,
		RequiredPresence: reqPresence,
		LocalTrustOnly:   b.cfg.LocalTrustOnly,
		RequiredSigners:  ev.GetRequiredSigners(),
		ExpiresAt:        expiresAt,
		CreatedAt:        timestamppb.Now(),
	}
	// NEW-P0-02：优先从 card.open 控制信封 Meta["nerv.card.options"] 还原驱动上报的真实权限选项集合，
	// 仅当信封未携带时对原生权限卡回退标准 3 选项集合，彻底消除 options=0！
	if opts := decodeCardOptionsMeta(env.GetMeta()); len(opts) > 0 {
		card.Options = opts
	} else if ev.GetRequestKey() != nil || actionType == "native_permission" {
		card.Options = defaultNativePermissionOptions()
	}
	targetNode := ev.GetTargetNodeId()
	if targetNode == "" && ev.GetRequestKey() != nil {
		targetNode = ev.GetRequestKey().GetNodeId()
	}

	rawRec, err := encodeCardRecord(&storedCardRecord{Card: card, TargetNode: targetNode})
	if err != nil {
		return err
	}
	// NEW-P0-02：使用 KVStore.Create 保证开卡永久幂等，绝不允许重复 card.open 覆盖已推进/终态卡片（如 STALE@2 回退 OPEN@1）。
	if _, err := b.transport.KVStore().Create(ctx, kvBucketCards, cardID, rawRec); err != nil {
		entry, gErr := b.transport.KVStore().Get(ctx, kvBucketCards, cardID)
		if gErr != nil {
			return err
		}
		if existing, dErr := decodeCardRecord(entry.Value); dErr == nil && existing.Card != nil {
			b.mu.Lock()
			b.cardKeys[cardID] = struct{}{}
			if targetNode != "" {
				b.cardTargets[cardID] = targetNode
			}
			b.mu.Unlock()
			if existing.Card.GetState() != nervv1.CardState_CARD_STATE_OPEN || existing.Card.GetCardRev() >= card.GetCardRev() {
				return nil
			}
		}
		return nil
	}

	b.appendKVIndex(ctx, kvBucketCards, cardID)
	b.mu.Lock()
	b.cardKeys[cardID] = struct{}{}
	if targetNode != "" {
		b.cardTargets[cardID] = targetNode
	}
	hub := b.streams
	b.mu.Unlock()

	if hub != nil {
		hub.PublishInboxUpdate(&nervv1.InboxItem{
			ItemId:    "item_" + cardID,
			Kind:      card.GetKind(),
			Card:      card,
			UpdatedAt: card.GetCreatedAt(),
		})
	}
	return nil
}

func (b *appBackend) handleCardResultControl(ctx context.Context, env *nervv1.CanonicalEnvelope) error {
	if env == nil || env.GetPayloadType() != payloadTypeCardResult {
		return nil
	}
	// P1-14：控制消费端先校验必选特性。
	if err := spi.CheckRequiredFeatures(env.GetRequiredFeatures(), defaultSupportedFeatureSet()); err != nil {
		return nil
	}
	var ev nervv1.CardResultReportedEvent
	if err := proto.Unmarshal(env.GetPayload(), &ev); err != nil {
		return nil
	}
	if ev.GetCardId() == "" || ev.GetFinalState() == nervv1.CardState_CARD_STATE_UNSPECIFIED {
		return nil
	}
	// P1-07：乐观 CAS + 严格版本/节点/派发 OpKey 校验 + 终态不可回退保护 + 原子清除 PendingDispatch：
	var updated *nervv1.PendingConfirmationCard
	for attempt := 0; attempt < 8; attempt++ {
		entry, err := b.transport.KVStore().Get(ctx, kvBucketCards, ev.GetCardId())
		if err != nil {
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				return nil
			}
			return err
		}
		rec, err := decodeCardRecord(entry.Value)
		if err != nil || rec.Card == nil {
			return nil
		}
		card := rec.Card
		if isTerminalCardState(card.GetState()) {
			return nil
		}
		// NEW-P0-02 & P1-07：严格状态迁移白名单（硬拒 DECIDED->OPEN 退回触发二次决定，硬拒未决 OPEN->APPLIED）！
		if !allowedCardResultTransition(card.GetState(), ev.GetFinalState()) {
			return nil
		}
		// 首次写终态前强校验 card_rev、node_id 与 dispatch_op_key（P1-07）！
		if ev.GetCardRev() == 0 || ev.GetCardRev() != card.GetCardRev() {
			return nil
		}
		if rec.TargetNode != "" && ev.GetNodeId() != rec.TargetNode {
			return nil
		}
		if card.GetState() == nervv1.CardState_CARD_STATE_DECIDED {
			if len(rec.ExpectedDispatchOpKeyPB) == 0 {
				return nil
			}
			var expectedKey nervv1.OpKey
			if proto.Unmarshal(rec.ExpectedDispatchOpKeyPB, &expectedKey) != nil {
				return nil
			}
			if ev.GetDispatchOpKey() == nil || opKeyID(ev.GetDispatchOpKey()) != opKeyID(&expectedKey) {
				return nil
			}
		}
		if card.GetState() == ev.GetFinalState() {
			return nil
		}
		card.State = ev.GetFinalState()
		card.CardRev++
		rec.PendingDispatch = nil
		raw, err := encodeCardRecord(rec)
		if err != nil {
			return err
		}
		if _, err := b.transport.KVStore().Update(ctx, kvBucketCards, card.GetCardId(), raw, entry.Revision); err != nil {
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
				continue
			}
			return err
		}
		updated = card
		break
	}
	if updated == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "更新卡片 %s 结果 CAS 冲突超限", ev.GetCardId())
	}

	b.mu.RLock()
	hub := b.streams
	b.mu.RUnlock()
	if hub != nil && updated.GetCardId() != "" {
		hub.PublishInboxUpdate(&nervv1.InboxItem{
			ItemId:    "item_" + updated.GetCardId(),
			Kind:      updated.GetKind(),
			Card:      updated,
			UpdatedAt: timestamppb.Now(),
		})
	}
	return nil
}

type pendingCardDispatch struct {
	CardID   string `json:"card_id"`
	Subject  string `json:"subject"`
	EnvBytes []byte `json:"env_bytes"`
}

// storedCardRecord 将卡片权威状态与可恢复待派发载荷合并在单条 KV 记录内（NEW-P0-02 原子提交边界，根绝部分提交）。
type storedCardRecord struct {
	Card                    *nervv1.PendingConfirmationCard `json:"-"`
	CardPB                  []byte                          `json:"card_pb"`
	TargetNode              string                          `json:"target_node,omitempty"`
	DecideOpKeyPB           []byte                          `json:"decide_op_key_pb,omitempty"`
	DecideIntentDigest      string                          `json:"decide_intent_digest,omitempty"`
	DecisionOptionID        string                          `json:"decision_option_id,omitempty"`
	DecidedOpenCardRev      uint64                          `json:"decided_open_card_rev,omitempty"`
	ExpectedDispatchOpKeyPB []byte                          `json:"expected_dispatch_op_key_pb,omitempty"`
	PendingDispatch         *pendingCardDispatch            `json:"pending_dispatch,omitempty"`
}

func decideIntentDigest(req *nervv1.DecideCardRequest) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%s\x00%d",
		req.GetCardId(),
		req.GetDecisionOptionId(),
		hex.EncodeToString(req.GetActionDigest()),
		req.GetExpectedCardRev(),
	)))
	return hex.EncodeToString(sum[:])
}

// verifyDecideReplayMatches 核验同 OpKey 重试 DecideCard 的意图一致性（R6-P1-01）：
// 本版记录始终携带覆盖 (card_id, decision_option_id, action_digest, expected_card_rev) 的规范意图摘要；
// 历史升级记录只要缺失 DecideIntentDigest（无法证明原请求是否指定 expected_card_rev 等完整入参），
// 一律保守返回 false（由调用方硬拒 ERROR_CODE_IDEMPOTENCY_CONFLICT 且绝不重发旧信封；客户端可经 LookupOperation/GetCard 查已决结果）。
func verifyDecideReplayMatches(rec *storedCardRecord, req *nervv1.DecideCardRequest, reqIntentDigest string) bool {
	if rec == nil || req == nil || rec.DecideIntentDigest == "" {
		return false
	}
	return rec.DecideIntentDigest == reqIntentDigest
}

func isCardDefinitivelyNotFound(err error) bool {
	return err != nil && spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND
}

func cardOpKeyMatches(decideOpKeyPB []byte, key *nervv1.OpKey) bool {
	if len(decideOpKeyPB) == 0 || key == nil {
		return false
	}
	var stored nervv1.OpKey
	if proto.Unmarshal(decideOpKeyPB, &stored) != nil {
		return false
	}
	return opKeyID(&stored) == opKeyID(key)
}

func encodeCardRecord(rec *storedCardRecord) ([]byte, error) {
	if rec == nil || rec.Card == nil {
		return nil, fmt.Errorf("卡片记录不能为空")
	}
	pb, err := proto.Marshal(rec.Card)
	if err != nil {
		return nil, err
	}
	cp := *rec
	cp.CardPB = pb
	return json.Marshal(&cp)
}

func decodeCardRecord(raw []byte) (*storedCardRecord, error) {
	if len(raw) > 0 && raw[0] == '{' {
		var rec storedCardRecord
		if err := json.Unmarshal(raw, &rec); err != nil {
			return nil, err
		}
		c := &nervv1.PendingConfirmationCard{}
		if err := proto.Unmarshal(rec.CardPB, c); err != nil {
			return nil, err
		}
		rec.Card = c
		return &rec, nil
	}
	c := &nervv1.PendingConfirmationCard{}
	if err := proto.Unmarshal(raw, c); err != nil {
		return nil, err
	}
	return &storedCardRecord{Card: c}, nil
}

func (b *appBackend) loadCardRecord(ctx context.Context, cardID string) (*storedCardRecord, uint64, error) {
	entry, err := b.transport.KVStore().Get(ctx, kvBucketCards, cardID)
	if err != nil {
		return nil, 0, err
	}
	rec, err := decodeCardRecord(entry.Value)
	if err != nil {
		return nil, 0, err
	}
	return rec, entry.Revision, nil
}

func decodeCardOptionsMeta(meta map[string]string) []*nervv1.PermissionOption {
	if len(meta) == 0 {
		return nil
	}
	raw := strings.TrimSpace(meta["nerv.card.options"])
	if raw == "" {
		return nil
	}
	type optionMeta struct {
		OptionID                 string `json:"option_id"`
		Label                    string `json:"label,omitempty"`
		Scope                    int32  `json:"scope,omitempty"`
		RequiresSovereignSignoff bool   `json:"requires_sovereign_signoff,omitempty"`
	}
	var items []optionMeta
	if err := json.Unmarshal([]byte(raw), &items); err != nil || len(items) == 0 {
		return nil
	}
	out := make([]*nervv1.PermissionOption, 0, len(items))
	for _, it := range items {
		if it.OptionID == "" {
			continue
		}
		out = append(out, &nervv1.PermissionOption{
			OptionId:                 it.OptionID,
			Label:                    it.Label,
			Scope:                    nervv1.PermissionOptionScope(it.Scope),
			RequiresSovereignSignoff: it.RequiresSovereignSignoff,
		})
	}
	return out
}

func defaultNativePermissionOptions() []*nervv1.PermissionOption {
	return []*nervv1.PermissionOption{
		{
			OptionId: "allow_once",
			Label:    "仅允许本次",
			Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
		},
		{
			OptionId:                 "allow_always",
			Label:                    "始终允许（需主权签字）",
			Scope:                    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_SESSION,
			RequiresSovereignSignoff: true,
		},
		{
			OptionId: "deny",
			Label:    "拒绝",
			Scope:    nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_ONCE,
		},
	}
}

func isPersistentOptionID(optionID string) bool {
	s := strings.ToLower(strings.TrimSpace(optionID))
	return strings.Contains(s, "always") || strings.Contains(s, "persist") || strings.Contains(s, "permanent") || strings.Contains(s, "global")
}

func (b *appBackend) appendKVIndex(ctx context.Context, bucket, key string) {
	if b.transport == nil || b.transport.KVStore() == nil || key == "" {
		return
	}
	kv := b.transport.KVStore()
	for attempt := 0; attempt < 16; attempt++ {
		entry, err := kv.Get(ctx, bucket, "_index")
		if err != nil {
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				raw, _ := json.Marshal([]string{key})
				if _, cErr := kv.Create(ctx, bucket, "_index", raw); cErr == nil {
					return
				}
				continue
			}
			return
		}
		var list []string
		_ = json.Unmarshal(entry.Value, &list)
		if slices.Contains(list, key) {
			return
		}
		list = append(list, key)
		raw, _ := json.Marshal(list)
		if _, uErr := kv.Update(ctx, bucket, "_index", raw, entry.Revision); uErr == nil {
			return
		}
	}
}

// listBucketKeys 优先直连 JetStream KeyValue.ListKeys 枚举全桶全部真实键，
// 彻底摆脱易碎 _index 尺寸限制与写入失败风险（NEW-P0-02）。
func (b *appBackend) listBucketKeysStrict(ctx context.Context, bucket string) ([]string, error) {
	if b.transport == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "transport 未就绪")
	}
	js := b.transport.SequencerJetStream()
	if js == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "JetStream 未就绪，无法严格枚举桶 %s", bucket)
	}
	kv, err := js.KeyValue(ctx, bucket)
	if err != nil {
		if errors.Is(err, jetstream.ErrBucketNotFound) || spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
			return nil, nil
		}
		return nil, err
	}
	lister, err := kv.ListKeys(ctx)
	if err != nil {
		if errors.Is(err, jetstream.ErrNoKeysFound) {
			return nil, nil
		}
		return nil, err
	}
	seen := make(map[string]struct{})
	for k := range lister.Keys() {
		if k != "" && k != "_index" {
			seen[k] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	slices.Sort(out)
	return out, nil
}

func (b *appBackend) listBucketKeys(ctx context.Context, bucket string) []string {
	seen := make(map[string]struct{})
	if b.transport != nil {
		if js := b.transport.SequencerJetStream(); js != nil {
			if kv, err := js.KeyValue(ctx, bucket); err == nil {
				if lister, err := kv.ListKeys(ctx); err == nil {
					for k := range lister.Keys() {
						if k != "" && k != "_index" {
							seen[k] = struct{}{}
						}
					}
				}
			}
		}
	}
	for _, k := range b.listKVIndex(ctx, bucket) {
		if k != "" && k != "_index" {
			seen[k] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func (b *appBackend) listKVIndex(ctx context.Context, bucket string) []string {
	if b.transport == nil || b.transport.KVStore() == nil {
		return nil
	}
	entry, err := b.transport.KVStore().Get(ctx, bucket, "_index")
	if err != nil {
		return nil
	}
	var list []string
	_ = json.Unmarshal(entry.Value, &list)
	return list
}

// RecoverAllStreams 在 Hub / Standalone 开放服务前枚举全部已有权威流（合并 JetStream 磁盘真实流与 KV 索引）
// 并逐流执行 RecoverStream，重建永久 opLedger / rooms / policySnap，防止重启后同 OpKey 重复落盘（NEW-P0-03）。
func (b *appBackend) RecoverAllStreams(ctx context.Context) error {
	// 恢复已知的元数据索引键（直接枚举全桶真实键，绝不因 _index 满容遗漏卡片或节点）。
	b.mu.Lock()
	for _, k := range b.listBucketKeys(ctx, kvBucketNodes) {
		b.nodeKeys[k] = struct{}{}
	}
	for _, k := range b.listBucketKeys(ctx, kvBucketProjects) {
		b.projectKeys[k] = struct{}{}
	}
	for _, k := range b.listBucketKeys(ctx, kvBucketSwarms) {
		b.swarmKeys[k] = struct{}{}
	}
	for _, k := range b.listBucketKeys(ctx, kvBucketAgents) {
		b.agentKeys[k] = struct{}{}
	}
	for _, k := range b.listBucketKeys(ctx, kvBucketCards) {
		b.cardKeys[k] = struct{}{}
	}
	b.mu.Unlock()

	seen := make(map[string]*nervv1.StreamKey)
	// 1. 直接从磁盘 JetStream 枚举全部非私有托管权威流（权威真相源，覆盖一切既有流）。
	if al := b.transport.ConcreteAuthorityLog(); al != nil {
		diskStreams, err := al.ListAuthorityStreams(ctx)
		if err != nil {
			return fmt.Errorf("枚举 JetStream 磁盘权威流失败: %w", err)
		}
		for _, sk := range diskStreams {
			if ref, fErr := spi.FormatScopeRef(sk); fErr == nil {
				seen[ref] = sk
			}
		}
	}
	// 2. 合并 KV 索引中登记的权威流，确保无遗漏。
	for _, ref := range b.listKVIndex(ctx, kvBucketStreams) {
		if _, ok := seen[ref]; ok {
			continue
		}
		sk := &nervv1.StreamKey{}
		if err := b.getProtoKV(ctx, kvBucketStreams, encodeSafeKVKey(ref), sk); err != nil {
			parsed, pErr := spi.ParseScopeRef(ref)
			if pErr != nil {
				return fmt.Errorf("恢复权威流索引项 %q 失败: %w", ref, pErr)
			}
			sk = parsed.StreamKey
		}
		seen[ref] = sk
	}

	refs := make([]string, 0, len(seen))
	for ref := range seen {
		refs = append(refs, ref)
	}
	slices.Sort(refs)
	for _, ref := range refs {
		sk := seen[ref]
		if err := b.transport.AuthorityLog().EnsureStream(ctx, spi.AuthorityStreamConfig{
			StreamKey:   sk,
			DenyDelete:  true,
			DenyPurge:   true,
			AllowRollup: false,
			DiscardNew:  true,
			SyncAlways:  true,
		}); err != nil {
			return fmt.Errorf("重启校验权威流 %s 失败: %w", ref, err)
		}
		if err := b.collabEngine.RecoverStream(ctx, sk, nil); err != nil {
			return fmt.Errorf("重启恢复权威流 %s 失败: %w", ref, err)
		}
	}
	return nil
}

func (b *appBackend) replayPendingCardDispatches(ctx context.Context) {
	// NEW-P0-02：直接全桶枚举 kvBucketCards，恢复全部已决未完的 PendingDispatch，彻底不依赖易碎 _index！
	seen := make(map[string]struct{})
	b.mu.RLock()
	for k := range b.cardKeys {
		seen[k] = struct{}{}
	}
	b.mu.RUnlock()
	for _, k := range b.listBucketKeys(ctx, kvBucketCards) {
		seen[k] = struct{}{}
	}
	for cardID := range seen {
		rec, _, err := b.loadCardRecord(ctx, cardID)
		if err != nil || rec.Card == nil || rec.Card.GetState() != nervv1.CardState_CARD_STATE_DECIDED || rec.PendingDispatch == nil {
			continue
		}
		var env nervv1.CanonicalEnvelope
		if err := proto.Unmarshal(rec.PendingDispatch.EnvBytes, &env); err != nil {
			continue
		}
		_ = b.transport.ControlBus().PublishControl(ctx, rec.PendingDispatch.Subject, &env)
	}
}

func (b *appBackend) replayPendingControlStops(ctx context.Context, forceTakeover bool) {
	if b.transport == nil || b.transport.KVStore() == nil || b.transport.ControlBus() == nil {
		return
	}
	kv := b.transport.KVStore()
	nowNs := time.Now().UnixNano()
	for _, k := range b.listBucketKeys(ctx, kvBucketControlOps) {
		entry, err := kv.Get(ctx, kvBucketControlOps, k)
		if err != nil || len(entry.Value) == 0 || entry.Value[0] != '{' {
			continue
		}
		var rec storedControlOp
		if err := json.Unmarshal(entry.Value, &rec); err != nil {
			continue
		}
		switch rec.State {
		case "PENDING_PUBLISH":
			if !forceTakeover && rec.ClaimExpiresAtUnixNs > 0 && nowNs < rec.ClaimExpiresAtUnixNs {
				continue
			}
			if rec.PublishSubject == "" || len(rec.PublishEnvPB) == 0 {
				continue
			}
			var env nervv1.CanonicalEnvelope
			if err := proto.Unmarshal(rec.PublishEnvPB, &env); err != nil {
				continue
			}
			if err := b.transport.ControlBus().PublishControl(ctx, rec.PublishSubject, &env); err != nil {
				continue
			}
			rec.State = "PUBLISHED"
			rec.PublishEnvPB = nil
			if raw, err := json.Marshal(&rec); err == nil {
				_, _ = kv.Update(ctx, kvBucketControlOps, k, raw, entry.Revision)
			}
		case "CLAIMED":
			// NEW-P0-01：启动时或租约到期后，CAS 接管失主 CLAIMED 占位并续跑 STOP，绝不永久卡死！
			if !forceTakeover && rec.ClaimExpiresAtUnixNs > 0 && nowNs < rec.ClaimExpiresAtUnixNs {
				continue
			}
			if len(rec.StopRequestPB) == 0 {
				continue
			}
			var req nervv1.EmergencyStopRequest
			if err := proto.Unmarshal(rec.StopRequestPB, &req); err != nil {
				continue
			}
			var caller *nervv1.Principal
			if len(rec.CallerPrincipalPB) > 0 {
				caller = &nervv1.Principal{}
				_ = proto.Unmarshal(rec.CallerPrincipalPB, caller)
			}
			if caller == nil {
				caller = b.principalFor(ctx, req.GetOpKey())
			}
			rec.OwnerToken = uuid.NewString()
			rec.ClaimExpiresAtUnixNs = time.Now().Add(stopClaimLeaseTTL).UnixNano()
			rawTakeover, err := json.Marshal(&rec)
			if err != nil {
				continue
			}
			newRev, err := kv.Update(ctx, kvBucketControlOps, k, rawTakeover, entry.Revision)
			if err != nil {
				continue
			}
			_, _ = b.executeClaimedStop(ctx, k, newRev, &req, caller, rec.RequestDigest, rec.RequiredFeatures, rec.StopEpoch)
		}
	}
}

// reconcilePendingDecideOps（R11-P1-02 + R12-P1-01..03 + R13-P1-01..04）：
// 1. 扫描 kvBucketControlOps 中停留在 CLAIMED / COMMITTING 的 DecideCard 占位记录：
//    - 仅当目标卡片明确已决且 DecideOpKeyPB 与 DecideIntentDigest 完全匹配本占位键时，自动推进控制回执至 PUBLISHED；
//    - 周期巡检（forceClean == false）或同进程占位（OwnerBootID == b.bootID）绝不删除占位；
//    - 启动清理（forceClean == true，旧进程已退出）仅对异进程占位（OwnerBootID != b.bootID）且确定取得
//      isCardDefinitivelyNotFound(lErr) 或确定读出卡片仍 OPEN / 已被他键决定时才按修订号清理；
//      遇超时/存储/解码等任何非确定性缺失错误，一律保留占位待下次周期重试！
// 2. 启动期（forceClean == true）额外扫描 kvBucketCards，为缺失控制回执的历史已决卡重建 LEGACY_MISSING_RECEIPT 归属哨兵（R13-P1-04）。
func (b *appBackend) reconcilePendingDecideOps(ctx context.Context, forceClean bool) {
	if b.transport == nil || b.transport.KVStore() == nil {
		return
	}
	kv := b.transport.KVStore()
	for _, k := range b.listBucketKeys(ctx, kvBucketControlOps) {
		entry, err := kv.Get(ctx, kvBucketControlOps, k)
		if err != nil || len(entry.Value) == 0 || entry.Value[0] != '{' {
			continue
		}
		var rec storedControlOp
		if err := json.Unmarshal(entry.Value, &rec); err != nil {
			continue
		}
		if rec.Kind != "decide_card" || (rec.State != "CLAIMED" && rec.State != "COMMITTING") || rec.CardID == "" {
			continue
		}
		cardRec, _, lErr := b.loadCardRecord(ctx, rec.CardID)
		if lErr != nil {
			// R12-P1-03 + R13-P1-01/02：仅当启动强清理、异进程旧占位且确定为 NOT_FOUND 时才可删除；任何非确定性读错一律保留！
			if forceClean && rec.OwnerBootID != b.bootID && isCardDefinitivelyNotFound(lErr) {
				_ = kv.Delete(ctx, kvBucketControlOps, k, entry.Revision)
			}
			continue
		}
		if cardRec == nil || cardRec.Card == nil {
			continue
		}
		if cardRec.Card.GetState() != nervv1.CardState_CARD_STATE_OPEN {
			var cardOpKey nervv1.OpKey
			if len(cardRec.DecideOpKeyPB) > 0 && proto.Unmarshal(cardRec.DecideOpKeyPB, &cardOpKey) == nil &&
				encodeSafeKVKey(opKeyID(&cardOpKey)) == k &&
				cardRec.DecideIntentDigest != "" && cardRec.DecideIntentDigest == rec.DecideIntentDigest {
				_, _ = b.finalizeDecideCardControlOp(ctx, &cardOpKey, rec.CardID, rec.DecideIntentDigest)
				continue
			}
			// R12-P1-02：卡片已被另一 OpKey 决定 -> 竞争败者严禁升级 PUBLISHED；仅在启动强清理异进程占位时清理
			if forceClean && rec.OwnerBootID != b.bootID {
				_ = kv.Delete(ctx, kvBucketControlOps, k, entry.Revision)
			}
			continue
		}
		// 卡片仍为 OPEN：周期巡检（forceClean == false）与同进程占位绝不删除；仅启动强清理异进程旧占位！
		if forceClean && rec.OwnerBootID != b.bootID {
			_ = kv.Delete(ctx, kvBucketControlOps, k, entry.Revision)
		}
	}

	// R13-P1-04：启动期扫描 kvBucketCards，为缺失控制回执的历史已决卡重建 LEGACY_MISSING_RECEIPT 归属哨兵，
	// 防止历史缺回执升级后同 OpKey 被复用去决定第二张卡！
	if forceClean {
		b.reconcileLegacyMissingCardReceipts(ctx)
	}
}

func (b *appBackend) reconcileLegacyMissingCardReceipts(ctx context.Context) {
	if b.transport == nil || b.transport.KVStore() == nil {
		return
	}
	cardKeys, err := b.listBucketKeysStrict(ctx, kvBucketCards)
	if err != nil || len(cardKeys) == 0 {
		return
	}
	byOpKVKey := make(map[string][]*storedCardRecord)
	for _, cid := range cardKeys {
		cRec, _, lErr := b.loadCardRecord(ctx, cid)
		if lErr != nil || cRec == nil || cRec.Card == nil || cRec.Card.GetState() == nervv1.CardState_CARD_STATE_OPEN {
			continue
		}
		if len(cRec.DecideOpKeyPB) == 0 {
			continue
		}
		var k nervv1.OpKey
		if proto.Unmarshal(cRec.DecideOpKeyPB, &k) != nil {
			continue
		}
		opKVKey := encodeSafeKVKey(opKeyID(&k))
		byOpKVKey[opKVKey] = append(byOpKVKey[opKVKey], cRec)
	}
	kv := b.transport.KVStore()
	for opKVKey, recs := range byOpKVKey {
		if _, err := kv.Get(ctx, kvBucketControlOps, opKVKey); err == nil || !isCardDefinitivelyNotFound(err) {
			continue
		}
		sentinel := storedControlOp{
			Kind:                      "decide_card",
			State:                     "LEGACY_MISSING_RECEIPT",
			UniquenessVerifiedVersion: currentDecideUniquenessVersion,
		}
		if len(recs) == 1 {
			sentinel.CardID = recs[0].Card.GetCardId()
			sentinel.DecideIntentDigest = recs[0].DecideIntentDigest
		}
		if raw, mErr := json.Marshal(&sentinel); mErr == nil {
			_, _ = kv.Create(ctx, kvBucketControlOps, opKVKey, raw)
		}
	}
}

func (b *appBackend) replayPendingDeliveries(ctx context.Context) {
	if b.transport == nil || b.transport.ControlBus() == nil {
		return
	}
	replayOne := func(delKey string, env *nervv1.CanonicalEnvelope) {
		var bm nervv1.BoardMessage
		var scopeRef string
		var seq uint64
		if proto.Unmarshal(env.GetPayload(), &bm) == nil && bm.GetScopeRef() != "" && bm.GetRef().GetSeq() > 0 {
			scopeRef = bm.GetScopeRef()
			seq = bm.GetRef().GetSeq()
		}
		if scopeRef != "" && seq > 0 {
			smu := b.streamDeliveryLock(scopeRef)
			smu.Lock()
			defer smu.Unlock()
			cur := b.getDeliveryCursor(ctx, scopeRef)
			var revealSeq uint64
			if rs := env.GetMeta()["reveal_seq"]; rs != "" {
				_, _ = fmt.Sscanf(rs, "%d", &revealSeq)
			}
			if revealSeq > 0 {
				if revealSeq <= cur || b.isRevealRefDelivered(ctx, scopeRef, revealSeq, seq) {
					b.clearPendingDelivery(ctx, delKey)
					return
				}
				if err := b.transport.ControlBus().PublishControl(ctx, subjectBroadcastScopeDelivery, env); err != nil {
					return
				}
				b.markRevealRefDelivered(ctx, scopeRef, revealSeq, seq)
				b.clearPendingDelivery(ctx, delKey)
				return
			}
			if seq <= cur || b.isSeqDelivered(ctx, scopeRef, seq) {
				b.clearPendingDelivery(ctx, delKey)
				return
			}
			if err := b.transport.ControlBus().PublishControl(ctx, subjectBroadcastScopeDelivery, env); err != nil {
				return
			}
			b.markSeqDelivered(ctx, scopeRef, seq, cur)
			b.clearPendingDelivery(ctx, delKey)
			return
		}
		if err := b.transport.ControlBus().PublishControl(ctx, subjectBroadcastScopeDelivery, env); err == nil {
			b.clearPendingDelivery(ctx, delKey)
		}
	}

	// 1. 先重试内存暂存（即使 KV 写入曾瞬时失败亦可恢复）
	b.mu.RLock()
	memSnap := make(map[string]*nervv1.CanonicalEnvelope, len(b.pendingDeliveries))
	for k, env := range b.pendingDeliveries {
		memSnap[k] = env
	}
	b.mu.RUnlock()
	for k, env := range memSnap {
		replayOne(k, env)
	}
	// 2. 全桶枚举持久化待投递队列（覆盖重启前控制流满容残留的已提交权威消息）
	if b.transport.KVStore() == nil {
		return
	}
	kv := b.transport.KVStore()
	for _, k := range b.listBucketKeys(ctx, kvBucketPendingDeliveries) {
		entry, err := kv.Get(ctx, kvBucketPendingDeliveries, k)
		if err != nil {
			continue
		}
		var env nervv1.CanonicalEnvelope
		if err := proto.Unmarshal(entry.Value, &env); err != nil {
			b.clearPendingDelivery(ctx, k)
			continue
		}
		replayOne(k, &env)
	}
}

func (b *appBackend) clearPendingDelivery(ctx context.Context, delKey string) {
	if b.transport != nil && b.transport.KVStore() != nil {
		_ = b.transport.KVStore().Delete(ctx, kvBucketPendingDeliveries, delKey, 0)
	}
	b.mu.Lock()
	delete(b.pendingDeliveries, delKey)
	b.mu.Unlock()
}

// reconcileAuthorityDeliveries（R5-P1-01 + R6-P0-01）：直接基于持久化 AuthorityLog 与分流投递游标对账补发：
// 1. 按流单飞串行化，彻底消除与请求直发、待发重试并发双发；
// 2. 结合持久化 kvBucketDeliveredSeqs 跳过乱序已发序号，重启后绝不重发已投递事件，并随连续游标推进清理已完成标记；
// 3. 严格按已提交事件类型与可见性裁决：盲交 PayloadRoomCommit / PayloadRoomVoided / PayloadRoomEscrow 绝不广播明文，
//    仅在 PayloadRoomRevealed 提交后按 included_refs 投递已揭晓正文！
func (b *appBackend) reconcileAuthorityDeliveries(ctx context.Context) {
	if b.transport == nil || b.transport.ControlBus() == nil || b.transport.AuthorityLog() == nil {
		return
	}
	al := b.transport.ConcreteAuthorityLog()
	if al == nil {
		return
	}
	streams, err := al.ListAuthorityStreams(ctx)
	if err != nil {
		return
	}
	for _, sk := range streams {
		scopeRef, err := spi.FormatScopeRef(sk)
		if err != nil {
			continue
		}
		b.reconcileStreamDeliveries(ctx, sk, scopeRef)
	}
}

func (b *appBackend) reconcileStreamDeliveries(ctx context.Context, sk *nervv1.StreamKey, scopeRef string) {
	smu := b.streamDeliveryLock(scopeRef)
	smu.Lock()
	defer smu.Unlock()

	cursor := b.getDeliveryCursor(ctx, scopeRef)
	for {
		evs, rErr := b.transport.AuthorityLog().Read(ctx, sk, cursor, 100)
		if rErr != nil || len(evs) == 0 {
			break
		}
		progressed := cursor
		allPublished := true
		for _, ev := range evs {
			seq := ev.GetRef().GetSeq()
			if seq <= cursor {
				continue
			}
			// R5-P1-01：游标严格代表连续已投递前缀，遇序号缺口立即停止推进！
			if seq != progressed+1 {
				allPublished = false
				break
			}
			if !b.isSeqDelivered(ctx, scopeRef, seq) {
				if err := b.broadcastCommittedEnvelope(ctx, sk, scopeRef, ev, cursor); err != nil {
					allPublished = false
					break
				}
				if ev.GetPayloadType() == collab.PayloadMessagePosted || ev.GetPayloadType() == collab.PayloadDirectMessage {
					b.markSeqDelivered(ctx, scopeRef, seq, cursor)
				} else {
					b.markBroadcasted(scopeRef, seq)
				}
			} else if ev.GetPayloadType() == collab.PayloadRoomRevealed {
				// 若翻面事件已标记完成但上次崩溃于清理之前，登记其 included_refs 随本次游标推进一并清理！
				var revEv nervv1.RoomRoundRevealedEvent
				if proto.Unmarshal(ev.GetPayload(), &revEv) == nil {
					rk := fmt.Sprintf("%s#%d", scopeRef, seq)
					b.mu.Lock()
					for _, ref := range revEv.GetIncludedRefs() {
						if ref != nil && ref.GetSeq() > 0 {
							b.revealCleanupRefs[rk] = append(b.revealCleanupRefs[rk], ref.GetSeq())
						}
					}
					b.mu.Unlock()
				}
			}
			progressed = seq
		}
		if progressed > cursor {
			prevCursor := cursor
			persisted, advErr := b.advanceDeliveryCursorContiguous(ctx, scopeRef, prevCursor, progressed)
			if advErr != nil {
				break
			}
			if persisted > prevCursor {
				b.cleanupDeliveredSeqMarkers(ctx, scopeRef, prevCursor, persisted)
				cursor = persisted
			} else {
				break
			}
		}
		if !allPublished || len(evs) < 100 {
			break
		}
	}
}

func (b *appBackend) streamDeliveryLock(scopeRef string) *sync.Mutex {
	b.mu.Lock()
	defer b.mu.Unlock()
	m, ok := b.streamDelMu[scopeRef]
	if !ok {
		m = &sync.Mutex{}
		b.streamDelMu[scopeRef] = m
	}
	return m
}

func (b *appBackend) deliveredSeqKVKey(scopeRef string, seq uint64) string {
	return encodeSafeKVKey(fmt.Sprintf("%s#%d", scopeRef, seq))
}

func (b *appBackend) wasBroadcasted(scopeRef string, seq uint64) bool {
	b.mu.RLock()
	_, ok := b.broadcastedSeqs[fmt.Sprintf("%s#%d", scopeRef, seq)]
	b.mu.RUnlock()
	return ok
}

func (b *appBackend) markBroadcasted(scopeRef string, seq uint64) {
	b.mu.Lock()
	b.broadcastedSeqs[fmt.Sprintf("%s#%d", scopeRef, seq)] = struct{}{}
	b.mu.Unlock()
}

func (b *appBackend) isSeqDelivered(ctx context.Context, scopeRef string, seq uint64) bool {
	if b.wasBroadcasted(scopeRef, seq) {
		return true
	}
	if b.transport == nil || b.transport.KVStore() == nil {
		return false
	}
	if _, err := b.transport.KVStore().Get(ctx, kvBucketDeliveredSeqs, b.deliveredSeqKVKey(scopeRef, seq)); err == nil {
		b.markBroadcasted(scopeRef, seq)
		return true
	}
	return false
}

// markSeqDelivered 登记单条序号已完成投递；当该序号领先于连续游标（存在前序缺口或尚未推进游标）时持久化至 KV，
// 确保跨重启对账绝不重发已投递事件！
func (b *appBackend) markSeqDelivered(ctx context.Context, scopeRef string, seq uint64, curCursor uint64) {
	b.markBroadcasted(scopeRef, seq)
	if seq > curCursor && b.transport != nil && b.transport.KVStore() != nil {
		_, _ = b.transport.KVStore().Put(ctx, kvBucketDeliveredSeqs, b.deliveredSeqKVKey(scopeRef, seq), []byte{1})
	}
}

func (b *appBackend) revealRefKVKey(scopeRef string, revealSeq, bodySeq uint64) string {
	return encodeSafeKVKey(fmt.Sprintf("reveal:%s#%d#%d", scopeRef, revealSeq, bodySeq))
}

func (b *appBackend) revealRefMemKey(scopeRef string, revealSeq, bodySeq uint64) string {
	return fmt.Sprintf("reveal:%s#%d#%d", scopeRef, revealSeq, bodySeq)
}

func (b *appBackend) isRevealRefDelivered(ctx context.Context, scopeRef string, revealSeq, bodySeq uint64) bool {
	mk := b.revealRefMemKey(scopeRef, revealSeq, bodySeq)
	b.mu.RLock()
	_, ok := b.broadcastedSeqs[mk]
	b.mu.RUnlock()
	if ok {
		return true
	}
	if b.transport == nil || b.transport.KVStore() == nil {
		return false
	}
	if _, err := b.transport.KVStore().Get(ctx, kvBucketDeliveredSeqs, b.revealRefKVKey(scopeRef, revealSeq, bodySeq)); err == nil {
		b.mu.Lock()
		b.broadcastedSeqs[mk] = struct{}{}
		b.mu.Unlock()
		return true
	}
	return false
}

// markRevealRefDelivered 将单条已揭晓正文标记绑定到所属翻面事件序号 revealSeq 持久化落盘；
// 仅当整个翻面事件（revealSeq）的全部 included_refs 投递完毕且游标推进至 >= revealSeq 后才允许清理！
func (b *appBackend) markRevealRefDelivered(ctx context.Context, scopeRef string, revealSeq, bodySeq uint64) {
	mk := b.revealRefMemKey(scopeRef, revealSeq, bodySeq)
	rk := fmt.Sprintf("%s#%d", scopeRef, revealSeq)
	b.mu.Lock()
	b.broadcastedSeqs[mk] = struct{}{}
	b.revealCleanupRefs[rk] = append(b.revealCleanupRefs[rk], bodySeq)
	b.mu.Unlock()
	if b.transport != nil && b.transport.KVStore() != nil {
		_, _ = b.transport.KVStore().Put(ctx, kvBucketDeliveredSeqs, b.revealRefKVKey(scopeRef, revealSeq, bodySeq), []byte{1})
	}
}

func (b *appBackend) cleanupDeliveredSeqMarkers(ctx context.Context, scopeRef string, fromExclusive, toInclusive uint64) {
	if b.transport == nil || b.transport.KVStore() == nil || toInclusive <= fromExclusive {
		return
	}
	kv := b.transport.KVStore()
	for s := fromExclusive + 1; s <= toInclusive; s++ {
		_ = kv.Delete(ctx, kvBucketDeliveredSeqs, b.deliveredSeqKVKey(scopeRef, s), 0)
		rk := fmt.Sprintf("%s#%d", scopeRef, s)
		b.mu.Lock()
		bodySeqs := b.revealCleanupRefs[rk]
		delete(b.revealCleanupRefs, rk)
		b.mu.Unlock()
		for _, bs := range bodySeqs {
			_ = kv.Delete(ctx, kvBucketDeliveredSeqs, b.revealRefKVKey(scopeRef, s, bs), 0)
		}
	}
}

func (b *appBackend) getDeliveryCursor(ctx context.Context, scopeRef string) uint64 {
	if b.transport == nil || b.transport.KVStore() == nil {
		return 0
	}
	entry, err := b.transport.KVStore().Get(ctx, kvBucketDeliveryCursors, encodeSafeKVKey(scopeRef))
	if err != nil || len(entry.Value) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(entry.Value)
}

// advanceDeliveryCursorContiguous 严格按连续前缀 CAS 推进投递游标（R5-P1-01）：
// 仅当 KV Create/Update CAS 真实落盘成功（或磁盘游标已 >= newSeq）时返回 (persistedCursor, nil)；
// 游标桶写满/传输失败一律返回非 nil 错误，调用方绝不可推进内存游标或提前清理已完成标记！
func (b *appBackend) advanceDeliveryCursorContiguous(ctx context.Context, scopeRef string, expectedPrev, newSeq uint64) (uint64, error) {
	if b.transport == nil || b.transport.KVStore() == nil {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪，无法推进投递游标")
	}
	if newSeq == 0 || newSeq <= expectedPrev {
		return expectedPrev, nil
	}
	kv := b.transport.KVStore()
	k := encodeSafeKVKey(scopeRef)
	var lastErr error
	for attempt := 0; attempt < 8; attempt++ {
		entry, err := kv.Get(ctx, kvBucketDeliveryCursors, k)
		if err != nil {
			if spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				return 0, err
			}
			// 尚无游标（cur==0）时仅允许从 expectedPrev==0 连续推进，严禁直接从 0 跳到 2！
			if expectedPrev != 0 {
				return 0, nil
			}
			var buf [8]byte
			binary.BigEndian.PutUint64(buf[:], newSeq)
			if _, cErr := kv.Create(ctx, kvBucketDeliveryCursors, k, buf[:]); cErr == nil {
				return newSeq, nil
			} else if spi.ErrorCodeOf(cErr) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
				return 0, cErr
			} else {
				lastErr = cErr
			}
			continue
		}
		cur := uint64(0)
		if len(entry.Value) == 8 {
			cur = binary.BigEndian.Uint64(entry.Value)
		}
		if newSeq <= cur {
			return cur, nil
		}
		// 若当前持久化游标落后于本次处理的起始前驱，说明前序存在未投递缺口，严禁跳过！
		if cur < expectedPrev {
			return cur, nil
		}
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], newSeq)
		if _, uErr := kv.Update(ctx, kvBucketDeliveryCursors, k, buf[:], entry.Revision); uErr == nil {
			return newSeq, nil
		} else if spi.ErrorCodeOf(uErr) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
			return 0, uErr
		} else {
			lastErr = uErr
		}
	}
	if lastErr == nil {
		lastErr = spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "推进投递游标 CAS 重试耗尽")
	}
	return 0, lastErr
}

func (b *appBackend) broadcastCommittedEnvelope(ctx context.Context, sk *nervv1.StreamKey, scopeRef string, ev *nervv1.CanonicalEnvelope, curCursor uint64) error {
	if ev == nil || ev.GetRef() == nil {
		return nil
	}
	switch ev.GetPayloadType() {
	case collab.PayloadMessagePosted:
		var posted nervv1.MessagePostedEvent
		if err := proto.Unmarshal(ev.GetPayload(), &posted); err != nil {
			return nil
		}
		uri, _ := spi.FormatEventRefURI(ev.GetRef())
		from := ev.GetFrom()
		if from == "" && ev.GetPrincipal() != nil {
			from = ev.GetPrincipal().GetSubjectId()
		}
		bm := &nervv1.BoardMessage{
			Ref:              ev.GetRef(),
			ScopeRef:         scopeRef,
			EventUri:         uri,
			Channel:          ev.GetChannel(),
			From:             from,
			Intent:           posted.GetIntent(),
			Title:            posted.GetTitle(),
			Body:             posted.GetBody(),
			ExplicitMentions: slices.Clone(ev.GetExplicitMentions()),
			RefUris:          slices.Clone(ev.GetRefUris()),
			Round:            posted.GetRound(),
			CreatedAt:        timestamppb.Now(),
		}
		return b.publishScopeDeliveryStrict(ctx, bm, ev.GetPrincipal(), false, nil, 0)

	case collab.PayloadDirectMessage:
		to := strings.TrimSpace(ev.GetTo())
		if to == "" || strings.ContainsAny(to, ",; \t\r\n/*>\x00") {
			return nil
		}
		var dm nervv1.DirectMessageSentEvent
		if err := proto.Unmarshal(ev.GetPayload(), &dm); err != nil {
			return nil
		}
		uri, _ := spi.FormatEventRefURI(ev.GetRef())
		from := ev.GetFrom()
		if from == "" && ev.GetPrincipal() != nil {
			from = ev.GetPrincipal().GetSubjectId()
		}
		bm := &nervv1.BoardMessage{
			Ref:              ev.GetRef(),
			ScopeRef:         scopeRef,
			EventUri:         uri,
			From:             from,
			Body:             dm.GetBody(),
			ExplicitMentions: []string{to},
			CreatedAt:        timestamppb.Now(),
		}
		return b.publishScopeDeliveryStrict(ctx, bm, ev.GetPrincipal(), true, []string{to}, 0)

	case collab.PayloadRoomRevealed:
		// R6-P0-01：仅在原子翻面事件 PayloadRoomRevealed 提交后，按 included_refs 投递已揭晓可见正文！
		var revEv nervv1.RoomRoundRevealedEvent
		if err := proto.Unmarshal(ev.GetPayload(), &revEv); err != nil {
			return nil
		}
		return b.broadcastRevealedEntries(ctx, sk, scopeRef, ev.GetRef().GetSeq(), &revEv)

	default:
		// PayloadRoomCommit / PayloadRoomRevealBody（单独）/ PayloadRoomVoided / PayloadRoomEscrow 等绝不广播明文！
		return nil
	}
}

func (b *appBackend) broadcastRevealedEntries(ctx context.Context, sk *nervv1.StreamKey, scopeRef string, revealSeq uint64, revEv *nervv1.RoomRoundRevealedEvent) error {
	if revEv == nil || len(revEv.GetIncludedRefs()) == 0 {
		return nil
	}
	for _, ref := range revEv.GetIncludedRefs() {
		if ref == nil || ref.GetSeq() == 0 {
			continue
		}
		// 绑定到所属翻面事件序号 revealSeq：仅当整个 revealSeq 全部成功且游标推进越过 revealSeq 后才清理！
		// 即使前序翻面条目（如 seq=5）已成功、后序（如 seq=6）失败后正常重启，也绝不重发 seq=5！
		if b.isRevealRefDelivered(ctx, scopeRef, revealSeq, ref.GetSeq()) {
			rk := fmt.Sprintf("%s#%d", scopeRef, revealSeq)
			b.mu.Lock()
			b.revealCleanupRefs[rk] = append(b.revealCleanupRefs[rk], ref.GetSeq())
			b.mu.Unlock()
			continue
		}
		evs, err := b.transport.AuthorityLog().Read(ctx, sk, ref.GetSeq()-1, 1)
		if err != nil || len(evs) == 0 {
			continue
		}
		bodyEnv := evs[0]
		if bodyEnv.GetPayloadType() != collab.PayloadRoomRevealBody {
			continue
		}
		var bodyEv nervv1.RoomRevealBodyEvent
		if err := proto.Unmarshal(bodyEnv.GetPayload(), &bodyEv); err != nil {
			continue
		}
		uri, _ := spi.FormatEventRefURI(bodyEnv.GetRef())
		from := bodyEv.GetParticipantId()
		if from == "" {
			from = bodyEnv.GetFrom()
		}
		mentions := slices.Clone(bodyEnv.GetExplicitMentions())
		if len(mentions) == 0 {
			mentions = b.roomRevealRecipients(ctx, sk, bodyEv.GetRound(), from)
		}
		bm := &nervv1.BoardMessage{
			Ref:              bodyEnv.GetRef(),
			ScopeRef:         scopeRef,
			EventUri:         uri,
			From:             from,
			Intent:           nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY,
			Body:             bodyEv.GetBody(),
			ExplicitMentions: mentions,
			Round:            bodyEv.GetRound(),
			CreatedAt:        timestamppb.Now(),
		}
		if err := b.publishScopeDeliveryStrict(ctx, bm, bodyEnv.GetPrincipal(), false, nil, revealSeq); err != nil {
			return err
		}
		b.markRevealRefDelivered(ctx, scopeRef, revealSeq, ref.GetSeq())
	}
	return nil
}

// roomRevealRecipients 从房间权威流中无状态提取本轮应接收揭晓广播的参会者/投票人清单（排除作者自身）。
func (b *appBackend) roomRevealRecipients(ctx context.Context, sk *nervv1.StreamKey, round uint32, excludeFrom string) []string {
	if b.transport == nil || b.transport.AuthorityLog() == nil || sk == nil {
		return nil
	}
	set := make(map[string]struct{})
	var afterSeq uint64
	for {
		evs, err := b.transport.AuthorityLog().Read(ctx, sk, afterSeq, 200)
		if err != nil || len(evs) == 0 {
			break
		}
		for _, ev := range evs {
			if ev.GetRef().GetSeq() > afterSeq {
				afterSeq = ev.GetRef().GetSeq()
			}
			switch ev.GetPayloadType() {
			case collab.PayloadRoomCreated:
				var rc nervv1.RoomCreatedEvent
				if proto.Unmarshal(ev.GetPayload(), &rc) == nil {
					for _, p := range rc.GetConfig().GetParticipants() {
						if pid := strings.TrimSpace(p.GetParticipantId()); pid != "" && pid != excludeFrom {
							set[pid] = struct{}{}
						}
					}
				}
			case collab.PayloadRoomRoundOpened:
				var ro nervv1.RoomRoundOpenedEvent
				if proto.Unmarshal(ev.GetPayload(), &ro) == nil && ro.GetSpec().GetRound() == round {
					for _, v := range ro.GetSpec().GetVoters() {
						if pid := strings.TrimSpace(v); pid != "" && pid != excludeFrom {
							set[pid] = struct{}{}
						}
					}
				}
			}
		}
		if len(evs) < 200 {
			break
		}
	}
	if len(set) == 0 {
		return nil
	}
	out := make([]string, 0, len(set))
	for pid := range set {
		out = append(out, pid)
	}
	slices.Sort(out)
	return out
}

func (b *appBackend) putProtoKV(ctx context.Context, bucket, key string, msg proto.Message) error {
	raw, err := proto.Marshal(msg)
	if err != nil {
		return err
	}
	_, err = b.transport.KVStore().Put(ctx, bucket, key, raw)
	return err
}

func (b *appBackend) getProtoKV(ctx context.Context, bucket, key string, out proto.Message) error {
	entry, err := b.transport.KVStore().Get(ctx, bucket, key)
	if err != nil {
		return err
	}
	return proto.Unmarshal(entry.Value, out)
}

func (b *appBackend) principalFor(ctx context.Context, key *nervv1.OpKey) *nervv1.Principal {
	if ac, ok := gateway.AuthFromContext(ctx); ok && ac.Principal != nil {
		p := proto.Clone(ac.Principal).(*nervv1.Principal)
		if p.GetIssuer() == "" {
			p.Issuer = b.cfg.AuthorityID
		}
		if p.GetOwnerId() == "" {
			p.OwnerId = b.cfg.OwnerID
		}
		if p.GetSubjectId() == "" {
			p.SubjectId = p.GetOwnerId()
		}
		return p
	}
	issuer := b.cfg.AuthorityID
	subject := b.cfg.OwnerID
	if key != nil {
		if key.GetIssuer() != "" {
			issuer = key.GetIssuer()
		}
		if key.GetSubjectId() != "" {
			subject = key.GetSubjectId()
		}
	}
	return &nervv1.Principal{
		Issuer:    issuer,
		SubjectId: subject,
		Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN,
		OwnerId:   b.cfg.OwnerID,
		NodeId:    b.cfg.NodeID,
	}
}

func (b *appBackend) ensureAuthorityStream(ctx context.Context, sk *nervv1.StreamKey) error {
	if err := b.transport.AuthorityLog().EnsureStream(ctx, spi.AuthorityStreamConfig{
		StreamKey:   sk,
		DenyDelete:  true,
		DenyPurge:   true,
		AllowRollup: false,
		DiscardNew:  true,
		SyncAlways:  true,
	}); err != nil {
		return err
	}
	if ref, err := spi.FormatScopeRef(sk); err == nil {
		_ = b.putProtoKV(ctx, kvBucketStreams, encodeSafeKVKey(ref), sk)
		b.appendKVIndex(ctx, kvBucketStreams, ref)
	}
	return nil
}

func (b *appBackend) submitToCollab(
	ctx context.Context,
	key *nervv1.OpKey,
	sk *nervv1.StreamKey,
	subpath, from, to, channel string,
	mentions, refUris []string,
	parents, basis []*nervv1.EventRef,
	expectedRev *uint64,
	payloadType string,
	payloadMsg proto.Message,
) (*nervv1.OpResult, error) {
	if !b.ready.Load() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "权威流恢复屏障尚未完成，拒绝写入")
	}
	if err := b.ensureAuthorityStream(ctx, sk); err != nil {
		return nil, err
	}
	rawPayload, err := proto.Marshal(payloadMsg)
	if err != nil {
		return nil, err
	}
	principal := b.principalFor(ctx, key)
	if from == "" {
		from = principal.GetSubjectId()
	}
	reqFeatures := spi.RequiredFeaturesFromContext(ctx)
	if ac, ok := gateway.AuthFromContext(ctx); ok && len(ac.RequiredFeatures) > 0 {
		reqFeatures = spi.MergeRequiredFeatures(reqFeatures, ac.RequiredFeatures)
	}
	env := &nervv1.CanonicalEnvelope{
		ProtocolVersion:     gateway.DefaultProtocolVersion,
		RequiredFeatures:    reqFeatures,
		TargetStream:        sk,
		OpId:                key.GetOpId(),
		OpKey:               proto.Clone(key).(*nervv1.OpKey),
		ExpectedResourceRev: expectedRev,
		Parents:             parents,
		Basis:               basis,
		Principal:           principal,
		AuthorityId:         sk.GetAuthorityId(),
		SubjectSubpath:      subpath,
		From:                from,
		To:                  to,
		Channel:             channel,
		ExplicitMentions:    mentions,
		RefUris:             refUris,
		PayloadType:         payloadType,
		Payload:             rawPayload,
	}
	digest, err := spi.ComputeIntentDigest(env)
	if err != nil {
		return nil, err
	}
	env.IntentDigest = digest
	rawEnv, err := proto.Marshal(env)
	if err != nil {
		return nil, err
	}
	intent := &nervv1.SignedIntent{
		ProtocolVersion:   gateway.DefaultProtocolVersion,
		RequiredFeatures:  reqFeatures,
		OpKey:             key,
		IntentDigest:      digest,
		RawEnvelopeBytes:  rawEnv,
		Signer:            principal,
		TargetAuthorityId: sk.GetAuthorityId(),
		SignedAt:          timestamppb.Now(),
	}
	return b.collabEngine.Submit(ctx, intent)
}

func (b *appBackend) buildAcceptedOp(key *nervv1.OpKey) *nervv1.OpResult {
	return &nervv1.OpResult{
		Key:    proto.Clone(key).(*nervv1.OpKey),
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Receipt: &nervv1.Receipt{
			OpKey:         proto.Clone(key).(*nervv1.OpKey),
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED,
			AuthorityId:   b.cfg.AuthorityID,
			IssuedAt:      timestamppb.Now(),
		},
	}
}

func (b *appBackend) cacheOpFallback(key *nervv1.OpKey, res *nervv1.OpResult) {
	if key == nil || res == nil {
		return
	}
	b.mu.Lock()
	b.opsFallback[opKeyID(key)] = proto.Clone(res).(*nervv1.OpResult)
	b.mu.Unlock()
}

func (b *appBackend) recordAcceptedOp(key *nervv1.OpKey) *nervv1.OpResult {
	res := b.buildAcceptedOp(key)
	b.cacheOpFallback(key, res)
	return res
}

const (
	stopClaimLeaseTTL              = 2 * time.Second
	currentDecideUniquenessVersion = uint32(3)
)

type storedControlOp struct {
	Kind                      string   `json:"kind,omitempty"` // "emergency_stop" | "cancel_turn" | "decide_card"
	CardID                    string   `json:"card_id,omitempty"`
	DecideIntentDigest        string   `json:"decide_intent_digest,omitempty"`
	UniquenessVerifiedVersion uint32   `json:"uniqueness_verified_version,omitempty"` // 当前认证版=3；v10–v14 旧记录(<3)一律全状态重核全桶唯一性
	OwnerBootID               string   `json:"owner_boot_id,omitempty"`
	OpResultPB                []byte   `json:"op_result_pb,omitempty"`
	RequestDigest             string   `json:"request_digest,omitempty"`
	StopResponsePB            []byte   `json:"stop_response_pb,omitempty"`
	StopEpoch                 uint64   `json:"stop_epoch,omitempty"`
	PublishSubject            string   `json:"publish_subject,omitempty"`
	PublishEnvPB              []byte   `json:"publish_env_pb,omitempty"`
	State                     string   `json:"state,omitempty"` // "CLAIMED" | "COMMITTING" | "PENDING_PUBLISH" | "PUBLISHED" | "LEGACY_MISSING_RECEIPT"
	OwnerToken                string   `json:"owner_token,omitempty"`
	ClaimExpiresAtUnixNs      int64    `json:"claim_expires_at_unix_ns,omitempty"`
	StopRequestPB             []byte   `json:"stop_request_pb,omitempty"`
	CallerPrincipalPB         []byte   `json:"caller_principal_pb,omitempty"`
	RequiredFeatures          []string `json:"required_features,omitempty"`
}

func (b *appBackend) recordControlOp(ctx context.Context, kind string, key *nervv1.OpKey, res *nervv1.OpResult, reqDigest string, stopResp *nervv1.EmergencyStopResponse) error {
	if key == nil || res == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "控制操作缺少 OpKey 或 OpResult")
	}
	cloned := proto.Clone(res).(*nervv1.OpResult)
	if cloned.GetKey() == nil {
		cloned.Key = proto.Clone(key).(*nervv1.OpKey)
	}
	opPB, err := proto.Marshal(cloned)
	if err != nil {
		return err
	}
	rec := storedControlOp{
		Kind:          kind,
		OpResultPB:    opPB,
		RequestDigest: reqDigest,
		State:         "PUBLISHED",
	}
	if stopResp != nil {
		spb, err := proto.Marshal(stopResp)
		if err != nil {
			return err
		}
		rec.StopResponsePB = spb
		rec.StopEpoch = stopResp.GetStopEpoch()
	}
	raw, err := json.Marshal(&rec)
	if err != nil {
		return err
	}
	// NEW-P0-01：控制回执持久化失败必须返回错误，严禁吞错对外汇报 ACCEPTED/COMMITTED！
	if b.transport == nil || b.transport.KVStore() == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪，无法持久化控制操作回执")
	}
	if _, err := b.transport.KVStore().Put(ctx, kvBucketControlOps, encodeSafeKVKey(opKeyID(key)), raw); err != nil {
		return fmt.Errorf("持久化控制操作回执失败: %w", err)
	}
	b.mu.Lock()
	b.opsFallback[opKeyID(key)] = cloned
	b.mu.Unlock()
	return nil
}

// isLegacyCancelTurnRecord 精准识别全仓 8 大驱动（含 OpenCode 空 turnID 双 L4 与 claude/codex/opencode 空 DeliveryStage 格式）
// 签发的历史无类型 CancelTurn 控制回执（与 Hub DecideCard L1 COMMITTED 且 EffectEvidence==nil 回执零交集）。
func isLegacyCancelTurnRecord(rec *storedControlOp, res *nervv1.OpResult, key *nervv1.OpKey) bool {
	if rec == nil || res == nil || key == nil {
		return false
	}
	if rec.Kind != "" || rec.CardID != "" || rec.DecideIntentDigest != "" ||
		rec.StopEpoch != 0 || len(rec.StopRequestPB) != 0 || len(rec.StopResponsePB) != 0 || rec.RequestDigest != "" {
		return false
	}
	if rec.State != "" && rec.State != "PUBLISHED" {
		return false
	}
	if res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		return false
	}
	wantKey := opKeyID(key)
	if res.GetKey() == nil || opKeyID(res.GetKey()) != wantKey {
		return false
	}
	rcpt := res.GetReceipt()
	if rcpt == nil || rcpt.GetOpKey() == nil || opKeyID(rcpt.GetOpKey()) != wantKey {
		return false
	}
	eff := rcpt.GetEffectEvidence()
	if eff == nil || eff.GetCloseReport() != nil {
		return false
	}
	lvl := rcpt.GetEvidenceLevel()
	if lvl == nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED &&
		eff.GetEvidenceLevel() == nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED {
		return true
	}
	if lvl == nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED &&
		eff.GetEvidenceLevel() == nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED {
		return strings.TrimSpace(eff.GetDeliveryStage()) != "" ||
			strings.TrimSpace(eff.GetEffectRef()) != "" ||
			eff.GetHolderUpOffset() > 0
	}
	return false
}

func (b *appBackend) loadControlOp(ctx context.Context, key *nervv1.OpKey) (*storedControlOp, *nervv1.OpResult, bool, error) {
	if key == nil || b.transport == nil || b.transport.KVStore() == nil {
		return nil, nil, false, nil
	}
	entry, err := b.transport.KVStore().Get(ctx, kvBucketControlOps, encodeSafeKVKey(opKeyID(key)))
	if err != nil {
		if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
			return nil, nil, false, nil
		}
		return nil, nil, false, err
	}
	var rec storedControlOp
	if len(entry.Value) > 0 && entry.Value[0] == '{' {
		if err := json.Unmarshal(entry.Value, &rec); err != nil {
			return nil, nil, false, err
		}
	} else {
		rec = storedControlOp{OpResultPB: entry.Value, State: "PUBLISHED"}
	}
	unknownRes := func(reason string) *nervv1.OpResult {
		return &nervv1.OpResult{
			Key:       proto.Clone(key).(*nervv1.OpKey),
			Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN,
			ErrorCode: nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
			Reason:    reason,
		}
	}
	// NEW-P0-01 + R12-P1-01 + R13-P1-04：未完成发布或历史缺回执哨兵绝不可在 LookupOperation 中谎报 ACCEPTED/COMMITTED！
	if rec.State == "CLAIMED" || rec.State == "COMMITTING" || rec.State == "PENDING_PUBLISH" || rec.State == "LEGACY_MISSING_RECEIPT" {
		return &rec, unknownRes("控制操作尚未完成控制流发布（" + rec.State + "）"), true, nil
	}
	res := &nervv1.OpResult{}
	if err := proto.Unmarshal(rec.OpResultPB, res); err != nil {
		return nil, nil, false, err
	}
	// 第 16/17 轮兼容修复：显式 cancel_turn 或全 8 大驱动历史无类型 CancelTurn 回执直接原样返回，严禁受无关卡片桶损坏影响！
	if rec.Kind == "cancel_turn" || isLegacyCancelTurnRecord(&rec, res, key) {
		return &rec, res, true, nil
	}
	// R13-P1-03 公开查账唯一性守卫：凡未达认证版本 3 的历史 decide_card 或旧格式无类型非 STOP/非 CancelTurn 控制记录，
	// 返回 OpResultPB 前必须全桶核验 kvBucketCards 唯一性；读卡故障或多卡歧义一律返回 UNKNOWN（无 Receipt）且绝不改动原记录！
	needsCardUniquenessCheck := rec.UniquenessVerifiedVersion < currentDecideUniquenessVersion &&
		(rec.Kind == "decide_card" || (rec.Kind == "" && rec.StopEpoch == 0 && len(rec.StopRequestPB) == 0 && rec.RequestDigest == ""))
	if needsCardUniquenessCheck {
		matches, mErr := b.findAllDecidedCardsForOpKey(ctx, key)
		if mErr != nil {
			return &rec, unknownRes("核验历史控制记录全桶唯一性时读卡失败"), true, nil
		}
		if len(matches) > 1 {
			return &rec, unknownRes("历史控制记录存在多卡同键歧义"), true, nil
		}
		if rec.Kind == "decide_card" {
			if len(matches) != 1 || matches[0].Card.GetCardId() != rec.CardID ||
				(rec.DecideIntentDigest != "" && matches[0].DecideIntentDigest != rec.DecideIntentDigest) {
				return &rec, unknownRes("历史卡片控制记录未唯一匹配目标已决卡"), true, nil
			}
		}
	}
	return &rec, res, true, nil
}

// nextStopEpoch 通过 KVStore 乐观 CAS 单调递增持久化 stop_epoch（跨重启绝不回退至 1）。
func (b *appBackend) nextStopEpoch(ctx context.Context) (uint64, error) {
	if b.transport == nil || b.transport.KVStore() == nil {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪，无法分配持久化 stop_epoch")
	}
	kv := b.transport.KVStore()
	for attempt := 0; attempt < 16; attempt++ {
		entry, err := kv.Get(ctx, kvBucketPolicyMeta, "stop_epoch")
		if err != nil {
			if spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				return 0, fmt.Errorf("读取持久化 stop_epoch 失败: %w", err)
			}
			var buf [8]byte
			binary.BigEndian.PutUint64(buf[:], 1)
			if _, cErr := kv.Create(ctx, kvBucketPolicyMeta, "stop_epoch", buf[:]); cErr == nil {
				return 1, nil
			}
			continue
		}
		cur := uint64(0)
		if len(entry.Value) == 8 {
			cur = binary.BigEndian.Uint64(entry.Value)
		}
		next := cur + 1
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], next)
		if _, uErr := kv.Update(ctx, kvBucketPolicyMeta, "stop_epoch", buf[:], entry.Revision); uErr == nil {
			return next, nil
		}
	}
	return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "分配持久化 stop_epoch CAS 冲突超限")
}

func stopRequestDigest(req *nervv1.EmergencyStopRequest) string {
	sum := sha256.Sum256([]byte(req.GetNodeId() + "\x00" + req.GetSwarmId() + "\x00" + req.GetAgentId() + "\x00" + req.GetReason()))
	return hex.EncodeToString(sum[:])
}

func (b *appBackend) bumpPolicyRev(ctx context.Context) {
	if b.transport == nil || b.transport.KVStore() == nil {
		return
	}
	kv := b.transport.KVStore()
	var next uint64 = 2
	if entry, err := kv.Get(ctx, kvBucketPolicyMeta, "policy_rev"); err == nil && len(entry.Value) == 8 {
		next = binary.BigEndian.Uint64(entry.Value) + 1
	}
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], next)
	_, _ = kv.Put(ctx, kvBucketPolicyMeta, "policy_rev", buf[:])
}

func (b *appBackend) publishScopeDelivery(ctx context.Context, bm *nervv1.BoardMessage, sender *nervv1.Principal, isDirect bool, directRecipients []string) {
	_ = b.publishScopeDeliveryStrict(ctx, bm, sender, isDirect, directRecipients, 0)
}

func (b *appBackend) publishScopeDeliveryStrict(ctx context.Context, bm *nervv1.BoardMessage, sender *nervv1.Principal, isDirect bool, directRecipients []string, revealSeq uint64) error {
	if bm == nil || b.transport == nil || b.transport.ControlBus() == nil {
		return nil
	}
	raw, err := proto.Marshal(bm)
	if err != nil {
		return err
	}
	subpath := "board.post"
	meta := map[string]string{"msg_kind": "board"}
	if revealSeq > 0 {
		meta["reveal_seq"] = fmt.Sprintf("%d", revealSeq)
	}
	if isDirect {
		subpath = "dm"
		// R5-P0-01：使用结构化 JSON 数组传递单收件人，严禁逗号拼接与再拆分！
		recJSON, mErr := json.Marshal(directRecipients)
		if mErr != nil {
			return mErr
		}
		meta = map[string]string{
			"msg_kind":               "dm",
			"direct_recipients_json": string(recJSON),
		}
	}
	var clonedSender *nervv1.Principal
	if sender != nil {
		clonedSender = proto.Clone(sender).(*nervv1.Principal)
	}
	env := &nervv1.CanonicalEnvelope{
		ProtocolVersion:  gateway.DefaultProtocolVersion,
		RequiredFeatures: spi.RequiredFeaturesFromContext(ctx),
		AuthorityId:      b.cfg.AuthorityID,
		Principal:        clonedSender,
		SubjectSubpath:   subpath,
		Meta:             meta,
		PayloadType:      payloadTypeScopeDelivery,
		Payload:          raw,
	}

	// R5-P1-01：先登记待广播队列再发布；若控制流满容失败，留待后台定时循环与权威日志游标对账补发！
	delKey := encodeSafeKVKey(fmt.Sprintf("%s#%d", bm.GetScopeRef(), bm.GetRef().GetSeq()))
	rawEnv, mErr := proto.Marshal(env)
	if mErr == nil && b.transport.KVStore() != nil {
		_, _ = b.transport.KVStore().Put(ctx, kvBucketPendingDeliveries, delKey, rawEnv)
	}
	if err := b.transport.ControlBus().PublishControl(ctx, subjectBroadcastScopeDelivery, env); err != nil {
		b.mu.Lock()
		b.pendingDeliveries[delKey] = env
		b.mu.Unlock()
		return err
	}
	if b.transport.KVStore() != nil {
		_ = b.transport.KVStore().Delete(ctx, kvBucketPendingDeliveries, delKey, 0)
	}
	return nil
}

func (b *appBackend) publishScopeDeliveryFromEnvelope(ctx context.Context, env *nervv1.CanonicalEnvelope, ref *nervv1.EventRef) {
	if env == nil || ref == nil || ref.GetStreamKey() == nil {
		return
	}
	// R6-P0-01：严禁直接从入参信封广播正文，统一读权威日志实际落盘事件按可见性投递！
	b.broadcastCommittedAfterSeq(ctx, ref.GetStreamKey(), ref.GetSeq())
}

// broadcastCommittedAfterSeq 从 AuthorityLog 读取自 startSeq 起最新已提交批次并按真实事件类型/可见性广播；
// R5-P1-01：按流单飞串行化，并与持久化已完成集合协同：
// 1. 仅当 [cur+1..progressed] 连续无缺口全部投递成功时才推进投递游标并清理已完成标记；
// 2. 若存在前序未投递缺口（startSeq > cur+1），持久化本次已发序号标记到 kvBucketDeliveredSeqs 防止重启重发，游标原地不动留待对账补齐前序！
func (b *appBackend) broadcastCommittedAfterSeq(ctx context.Context, sk *nervv1.StreamKey, startSeq uint64) *nervv1.BoardMessage {
	if sk == nil || startSeq == 0 || b.transport == nil || b.transport.AuthorityLog() == nil {
		return nil
	}
	scopeRef, err := spi.FormatScopeRef(sk)
	if err != nil {
		return nil
	}
	smu := b.streamDeliveryLock(scopeRef)
	smu.Lock()
	defer smu.Unlock()

	evs, err := b.transport.AuthorityLog().Read(ctx, sk, startSeq-1, 32)
	if err != nil || len(evs) == 0 {
		return nil
	}
	curCursor := b.getDeliveryCursor(ctx, scopeRef)
	var firstPublicMsg *nervv1.BoardMessage
	progressed := startSeq - 1
	for _, ev := range evs {
		seq := ev.GetRef().GetSeq()
		if seq == startSeq && ev.GetPayloadType() == collab.PayloadMessagePosted {
			var posted nervv1.MessagePostedEvent
			if proto.Unmarshal(ev.GetPayload(), &posted) == nil {
				uri, _ := spi.FormatEventRefURI(ev.GetRef())
				from := ev.GetFrom()
				if from == "" && ev.GetPrincipal() != nil {
					from = ev.GetPrincipal().GetSubjectId()
				}
				firstPublicMsg = &nervv1.BoardMessage{
					Ref:              ev.GetRef(),
					ScopeRef:         scopeRef,
					EventUri:         uri,
					Channel:          ev.GetChannel(),
					From:             from,
					Intent:           posted.GetIntent(),
					Title:            posted.GetTitle(),
					Body:             posted.GetBody(),
					ExplicitMentions: slices.Clone(ev.GetExplicitMentions()),
					RefUris:          slices.Clone(ev.GetRefUris()),
					Round:            posted.GetRound(),
					CreatedAt:        timestamppb.Now(),
				}
			}
		}
		if seq != progressed+1 {
			break
		}
		if seq > curCursor && !b.isSeqDelivered(ctx, scopeRef, seq) {
			if err := b.broadcastCommittedEnvelope(ctx, sk, scopeRef, ev, curCursor); err != nil {
				break
			}
			// 凡实际发射至控制流的事件（普通消息/私信，翻面正文已在 broadcastRevealedEntries 逐条落盘）
			// 先持久化已完成标记，仅在后续连续游标真实落盘后再清理，彻底杜绝游标写满失败重启重发！
			if ev.GetPayloadType() == collab.PayloadMessagePosted || ev.GetPayloadType() == collab.PayloadDirectMessage || curCursor < startSeq-1 {
				b.markSeqDelivered(ctx, scopeRef, seq, curCursor)
			} else {
				b.markBroadcasted(scopeRef, seq)
			}
		}
		progressed = seq
	}
	if progressed >= startSeq && curCursor >= startSeq-1 {
		if persisted, advErr := b.advanceDeliveryCursorContiguous(ctx, scopeRef, startSeq-1, progressed); advErr == nil && persisted > startSeq-1 {
			b.cleanupDeliveredSeqMarkers(ctx, scopeRef, startSeq-1, persisted)
		}
	}
	return firstPublicMsg
}

func opKeyID(k *nervv1.OpKey) string {
	return k.GetIssuer() + "|" + k.GetSubjectId() + "|" + k.GetTargetScope() + "|" + k.GetOpId()
}

// ---------------- MeshBackend ----------------

func (b *appBackend) ListNodes(ctx context.Context, req *nervv1.ListNodesRequest) (*nervv1.ListNodesResponse, error) {
	b.mu.RLock()
	keys := make([]string, 0, len(b.nodeKeys))
	for k := range b.nodeKeys {
		keys = append(keys, k)
	}
	b.mu.RUnlock()

	var nodes []*nervv1.Node
	for _, k := range keys {
		var n nervv1.Node
		if err := b.getProtoKV(ctx, kvBucketNodes, k, &n); err != nil {
			continue
		}
		if req.GetOwnerId() != "" && n.GetOwnerId() != req.GetOwnerId() {
			continue
		}
		if req.GetStateFilter() != nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_UNSPECIFIED && n.GetState() != req.GetStateFilter() {
			continue
		}
		nodes = append(nodes, &n)
	}
	if len(nodes) == 0 {
		if local, err := b.transport.LocalNode(ctx); err == nil && local != nil {
			nodes = append(nodes, local)
		}
	}
	return &nervv1.ListNodesResponse{Nodes: nodes}, nil
}

func (b *appBackend) GetNode(ctx context.Context, req *nervv1.GetNodeRequest) (*nervv1.GetNodeResponse, error) {
	var n nervv1.Node
	if err := b.getProtoKV(ctx, kvBucketNodes, req.GetNodeId(), &n); err == nil {
		return &nervv1.GetNodeResponse{Node: &n}, nil
	}
	if local, err := b.transport.LocalNode(ctx); err == nil && local != nil && local.GetNodeId() == req.GetNodeId() {
		return &nervv1.GetNodeResponse{Node: local}, nil
	}
	return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "节点 %s 不存在", req.GetNodeId())
}

func (b *appBackend) ReportNodeBeacon(ctx context.Context, req *nervv1.ReportNodeBeaconRequest) (*nervv1.ReportNodeBeaconResponse, error) {
	bc := req.GetBeacon()
	if err := b.transport.SendBeacon(ctx, bc); err != nil {
		return nil, err
	}
	var n nervv1.Node
	if err := b.getProtoKV(ctx, kvBucketNodes, bc.GetNodeId(), &n); err != nil {
		n = nervv1.Node{
			NodeId:         bc.GetNodeId(),
			OwnerId:        b.principalFor(ctx, req.GetOpKey()).GetOwnerId(),
			Track:          nervv1.NodeTrack_NODE_TRACK_USER_OWNED,
			State:          nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_PENDING,
			NodeStateEpoch: 1,
			LocalTrustOnly: b.cfg.LocalTrustOnly,
		}
	}
	n.Beacon = proto.Clone(bc).(*nervv1.NodeBeacon)
	n.Online = true
	n.UpdatedAt = timestamppb.Now()
	if err := b.putProtoKV(ctx, kvBucketNodes, bc.GetNodeId(), &n); err != nil {
		return nil, err
	}
	b.appendKVIndex(ctx, kvBucketNodes, bc.GetNodeId())
	b.mu.Lock()
	b.nodeKeys[bc.GetNodeId()] = struct{}{}
	b.mu.Unlock()
	return &nervv1.ReportNodeBeaconResponse{Result: b.recordAcceptedOp(req.GetOpKey()), Node: &n}, nil
}

func (b *appBackend) WatchNodeBeacons(ctx context.Context, _ *nervv1.WatchNodeBeaconsRequest) (<-chan *nervv1.WatchNodeBeaconsResponse, error) {
	in, err := b.transport.WatchBeacons(ctx)
	if err != nil {
		return nil, err
	}
	out := make(chan *nervv1.WatchNodeBeaconsResponse, 16)
	go func() {
		defer close(out)
		for {
			select {
			case <-ctx.Done():
				return
			case bc, ok := <-in:
				if !ok {
					return
				}
				out <- &nervv1.WatchNodeBeaconsResponse{
					Node: &nervv1.Node{
						NodeId:    bc.GetNodeId(),
						Beacon:    bc,
						Online:    true,
						UpdatedAt: timestamppb.Now(),
					},
				}
			}
		}
	}()
	return out, nil
}

func (b *appBackend) UpdateNodeState(ctx context.Context, req *nervv1.UpdateNodeStateRequest) (*nervv1.UpdateNodeStateResponse, error) {
	var n nervv1.Node
	if err := b.getProtoKV(ctx, kvBucketNodes, req.GetNodeId(), &n); err != nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "节点 %s 不存在", req.GetNodeId())
	}
	if req.GetExpectedNodeStateEpoch() > 0 && n.GetNodeStateEpoch() != req.GetExpectedNodeStateEpoch() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "node_state_epoch 冲突")
	}
	n.State = req.GetTargetState()
	n.NodeStateEpoch++
	if len(req.GetAllowedSwarms()) > 0 {
		n.AllowedSwarms = slices.Clone(req.GetAllowedSwarms())
	}
	if req.GetResourceOwner() != "" {
		n.ResourceOwner = req.GetResourceOwner()
	}
	if req.GetBillingPayer() != "" {
		n.BillingPayer = req.GetBillingPayer()
	}
	n.UpdatedAt = timestamppb.Now()
	if err := b.putProtoKV(ctx, kvBucketNodes, n.GetNodeId(), &n); err != nil {
		return nil, err
	}
	return &nervv1.UpdateNodeStateResponse{Result: b.recordAcceptedOp(req.GetOpKey()), Node: &n}, nil
}

func (b *appBackend) GetTopology(ctx context.Context, _ *nervv1.GetTopologyRequest) (*nervv1.GetTopologyResponse, error) {
	resp, err := b.ListNodes(ctx, &nervv1.ListNodesRequest{})
	if err != nil {
		return nil, err
	}
	return &nervv1.GetTopologyResponse{Nodes: resp.GetNodes()}, nil
}

// ---------------- SwarmBackend ----------------

func (b *appBackend) CreateProject(ctx context.Context, req *nervv1.CreateProjectRequest) (*nervv1.CreateProjectResponse, error) {
	id := "proj_" + uuid.NewString()[:8]
	p := &nervv1.Project{
		ProjectId:     id,
		Name:          req.GetName(),
		OwnerId:       b.principalFor(ctx, req.GetOpKey()).GetOwnerId(),
		RepoIds:       slices.Clone(req.GetRepoIds()),
		ForumScopeRef: fmt.Sprintf("forum://%s/project.%s/1", b.cfg.AuthorityID, id),
		CreatedAt:     timestamppb.Now(),
	}
	if err := b.putProtoKV(ctx, kvBucketProjects, id, p); err != nil {
		return nil, err
	}
	b.mu.Lock()
	b.projectKeys[id] = struct{}{}
	b.mu.Unlock()
	return &nervv1.CreateProjectResponse{Result: b.recordAcceptedOp(req.GetOpKey()), Project: p}, nil
}

func (b *appBackend) ListProjects(ctx context.Context, _ *nervv1.ListProjectsRequest) (*nervv1.ListProjectsResponse, error) {
	b.mu.RLock()
	keys := make([]string, 0, len(b.projectKeys))
	for k := range b.projectKeys {
		keys = append(keys, k)
	}
	b.mu.RUnlock()

	var out []*nervv1.Project
	for _, k := range keys {
		var p nervv1.Project
		if err := b.getProtoKV(ctx, kvBucketProjects, k, &p); err == nil {
			out = append(out, &p)
		}
	}
	return &nervv1.ListProjectsResponse{Projects: out}, nil
}

func (b *appBackend) StartSwarm(ctx context.Context, req *nervv1.StartSwarmRequest) (*nervv1.StartSwarmResponse, error) {
	// T9 供应链防注入门禁：存在仓库级 nerv.toml 时强制经 M2 ProfileLoader 白名单校验与冻结展开。
	if repoCfgPath := strings.TrimSpace(req.GetRepoConfigPath()); repoCfgPath != "" && b.profileLoader != nil {
		repoBytes, err := os.ReadFile(repoCfgPath)
		if err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "读取仓库 nerv.toml 失败: %v", err)
		}
		ownerBytes, err := loadOwnerProfileBytes(req.GetProfileName())
		if err != nil {
			return nil, err
		}
		if _, err := b.profileLoader.LoadAndFreezePlan(ownerBytes, repoBytes, req.GetNoDefaultPrompt()); err != nil {
			return nil, err
		}
	}

	id := "swarm_" + uuid.NewString()[:8]
	sk := &nervv1.StreamKey{
		AuthorityId: b.cfg.AuthorityID,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     id,
		HomeEpoch:   1,
	}
	if err := b.ensureAuthorityStream(ctx, sk); err != nil {
		return nil, err
	}
	sw := &nervv1.Swarm{
		SwarmId:       id,
		ProjectId:     req.GetProjectId(),
		AuthorityId:   b.cfg.AuthorityID,
		HomeStream:    sk,
		MembershipRev: 1,
		SignerSetRev:  1,
		GovernanceRev: 1,
		TrustMode:     nervv1.TrustMode_TRUST_MODE_OPEN,
		Brief: &nervv1.SwarmBrief{
			SwarmId:       id,
			Rev:           1,
			Title:         req.GetInitialBriefTitle(),
			Body:          req.GetInitialBriefBody(),
			GovernanceRev: 1,
			SignerSetRev:  1,
			UpdatedAt:     timestamppb.Now(),
		},
		CreatedAt: timestamppb.Now(),
	}
	if err := b.putProtoKV(ctx, kvBucketSwarms, id, sw); err != nil {
		return nil, err
	}
	b.appendKVIndex(ctx, kvBucketSwarms, id)
	b.mu.Lock()
	b.swarmKeys[id] = struct{}{}
	b.mu.Unlock()
	return &nervv1.StartSwarmResponse{Result: b.recordAcceptedOp(req.GetOpKey()), Swarm: sw}, nil
}

func (b *appBackend) PromoteSession(ctx context.Context, req *nervv1.PromoteSessionRequest) (*nervv1.PromoteSessionResponse, error) {
	swResp, err := b.StartSwarm(ctx, &nervv1.StartSwarmRequest{
		OpKey:             req.GetOpKey(),
		ProjectId:         req.GetProjectId(),
		ProfileName:       req.GetProfileName(),
		NoDefaultPrompt:   req.GetNoDefaultPrompt(),
		InitialBriefTitle: "Promoted Swarm",
	})
	if err != nil {
		return nil, err
	}
	agID := "agent_coord_" + uuid.NewString()[:8]
	ownership := nervv1.OwnershipMode_OWNERSHIP_MODE_SPAWNED
	if req.GetAdopt() {
		ownership = nervv1.OwnershipMode_OWNERSHIP_MODE_ADOPTED
	}
	coord := &nervv1.Agent{
		AgentId:      agID,
		SwarmId:      swResp.GetSwarm().GetSwarmId(),
		Name:         "coordinator",
		Role:         "coordinator",
		RoleFlags:    []string{"envoy"},
		OwnerId:      b.principalFor(ctx, req.GetOpKey()).GetOwnerId(),
		NodeId:       b.cfg.NodeID,
		Ownership:    ownership,
		TrustTier:    nervv1.TrustTier_TRUST_TIER_SAME_OWNER_OPEN,
		McpRole:      nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_GATEKEEPER,
		RuntimeState: nervv1.RuntimeState_RUNTIME_STATE_WAITING,
	}
	_ = b.putProtoKV(ctx, kvBucketAgents, agID, coord)
	b.appendKVIndex(ctx, kvBucketAgents, agID)
	b.mu.Lock()
	b.agentKeys[agID] = struct{}{}
	b.mu.Unlock()

	return &nervv1.PromoteSessionResponse{
		Result:                swResp.GetResult(),
		Swarm:                 swResp.GetSwarm(),
		Coordinator:           coord,
		OriginalSessionLinked: false,
		LinkNote:              "原会话无宿主上行桥，已按 ForkFromHandoff 派生 coordinator；请使用 nervctl chat 交互",
	}, nil
}

func (b *appBackend) ControlAgent(ctx context.Context, req *nervv1.ControlAgentRequest) (*nervv1.ControlAgentResponse, error) {
	if b.rt != nil {
		switch req.GetAction() {
		case nervv1.AgentControlAction_AGENT_CONTROL_ACTION_CANCEL_TURN:
			res, err := b.rt.Runner.CancelTurn(ctx, req.GetOpKey(), req.GetAgentId(), spi.TurnID(req.GetTurnId()))
			if err != nil {
				return nil, err
			}
			return &nervv1.ControlAgentResponse{Result: res}, nil
		case nervv1.AgentControlAction_AGENT_CONTROL_ACTION_STEER:
			frame := &nervv1.DeliveryFrame{
				FrameVersion:   "v1",
				AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_OWNER,
				From:           b.principalFor(ctx, req.GetOpKey()).GetSubjectId(),
				OwnerId:        b.principalFor(ctx, req.GetOpKey()).GetOwnerId(),
				Payload:        []byte(req.GetSteerBody()),
			}
			res, err := b.rt.Runner.Steer(ctx, req.GetOpKey(), req.GetAgentId(), frame)
			if err != nil {
				return nil, err
			}
			return &nervv1.ControlAgentResponse{Result: res}, nil
		case nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL:
			res, err := b.rt.Runner.KillAgent(ctx, req.GetOpKey(), req.GetAgentId(), spi.CloseTerminateOwned)
			if err != nil {
				return nil, err
			}
			return &nervv1.ControlAgentResponse{Result: res}, nil
		case nervv1.AgentControlAction_AGENT_CONTROL_ACTION_DETACH:
			res, err := b.rt.Runner.KillAgent(ctx, req.GetOpKey(), req.GetAgentId(), spi.CloseDetach)
			if err != nil {
				return nil, err
			}
			return &nervv1.ControlAgentResponse{Result: res}, nil
		}
	}

	var ag nervv1.Agent
	if err := b.getProtoKV(ctx, kvBucketAgents, req.GetAgentId(), &ag); err != nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "Agent %s 不存在", req.GetAgentId())
	}
	if req.GetAction() == nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL {
		ag.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_DEAD
		_ = b.putProtoKV(ctx, kvBucketAgents, ag.GetAgentId(), &ag)
	}
	return &nervv1.ControlAgentResponse{Result: b.recordAcceptedOp(req.GetOpKey()), Agent: &ag}, nil
}

func (b *appBackend) CancelTurn(ctx context.Context, req *nervv1.CancelTurnRequest) (*nervv1.CancelTurnResponse, error) {
	if b.rt != nil {
		res, err := b.rt.Runner.CancelTurn(ctx, req.GetOpKey(), req.GetAgentId(), spi.TurnID(req.GetTurnId()))
		if err != nil {
			return nil, err
		}
		if err := b.recordControlOp(ctx, "cancel_turn", req.GetOpKey(), res, "", nil); err != nil {
			return nil, err
		}
		return &nervv1.CancelTurnResponse{Result: res}, nil
	}

	if req.GetOpKey() != nil {
		if storedRec, storedRes, ok, err := b.loadControlOp(ctx, req.GetOpKey()); err != nil {
			return nil, err
		} else if ok && storedRes != nil {
			if storedRec != nil && storedRec.Kind != "" && storedRec.Kind != "cancel_turn" {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "CancelTurn 复用了非 cancel_turn 类型的 OpKey (%s)", storedRec.Kind)
			}
			return &nervv1.CancelTurnResponse{Result: storedRes}, nil
		}
	}

	// NEW-P0-01：优先按权威 Agent 放置记录精准定位目标节点，未命中时再遍历其余已登记节点并跳过 NOT_FOUND，
	// 严禁被第一个返回 NOT_FOUND 的非托管节点短路，且持久化控制回执失败必须报错绝不伪造成功！
	targetNodes := b.orderedCandidateNodesForAgent(ctx, req.GetAgentId())
	if len(targetNodes) == 0 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到 Agent %s 所在的执行节点，无法路由 CancelTurn", req.GetAgentId())
	}

	rawReq, err := proto.Marshal(req)
	if err != nil {
		return nil, err
	}
	caller := b.principalFor(ctx, req.GetOpKey())
	reqFeats := spi.RequiredFeaturesFromContext(ctx)
	env := &nervv1.CanonicalEnvelope{
		ProtocolVersion:  gateway.DefaultProtocolVersion,
		RequiredFeatures: reqFeats,
		OpId:             req.GetOpKey().GetOpId(),
		OpKey:            proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
		AuthorityId:      b.cfg.AuthorityID,
		Principal:        caller,
		PayloadType:      payloadTypeCancelTurn,
		Payload:          rawReq,
	}
	rawEnv, err := proto.Marshal(env)
	if err != nil {
		return nil, err
	}
	intent := &nervv1.SignedIntent{
		ProtocolVersion:   gateway.DefaultProtocolVersion,
		RequiredFeatures:  reqFeats,
		OpKey:             proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
		RawEnvelopeBytes:  rawEnv,
		Signer:            caller,
		TargetAuthorityId: b.cfg.AuthorityID,
		SignedAt:          timestamppb.Now(),
	}

	var lastErr error
	var lastNotFoundRes *nervv1.OpResult
	allNotFound := true
	for _, nodeID := range targetNodes {
		subject := fmt.Sprintf("nerv.%s.ingress.cancel_turn.%s", b.cfg.AuthorityID, nodeID)
		res, err := b.transport.ControlBus().Submit(ctx, subject, intent)
		if err != nil {
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				lastErr = err
				continue
			}
			allNotFound = false
			lastErr = err
			continue
		}
		if res != nil && res.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED &&
			res.GetErrorCode() == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
			lastNotFoundRes = res
			continue
		}
		if res != nil {
			if err := b.recordControlOp(ctx, "cancel_turn", req.GetOpKey(), res, "", nil); err != nil {
				return nil, err
			}
			return &nervv1.CancelTurnResponse{Result: res}, nil
		}
	}
	if allNotFound {
		if lastNotFoundRes != nil {
			return &nervv1.CancelTurnResponse{Result: lastNotFoundRes}, nil
		}
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "全部候选节点均未托管 Agent %s", req.GetAgentId())
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return &nervv1.CancelTurnResponse{
		Result: &nervv1.OpResult{
			Key:       proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
			Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN,
			ErrorCode: nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
			Reason:    "跨进程 CancelTurn 未获执行节点回执，严禁伪造成功",
		},
	}, nil
}

func (b *appBackend) orderedCandidateNodesForAgent(ctx context.Context, agentID string) []string {
	var out []string
	seen := make(map[string]struct{})
	if agentID != "" {
		var ag nervv1.Agent
		if err := b.getProtoKV(ctx, kvBucketAgents, agentID, &ag); err == nil && ag.GetNodeId() != "" {
			out = append(out, ag.GetNodeId())
			seen[ag.GetNodeId()] = struct{}{}
		}
	}
	others := b.allNodeKeys(ctx)
	slices.Sort(others)
	for _, id := range others {
		if id == "" || id == b.cfg.NodeID {
			continue
		}
		if _, ok := seen[id]; !ok {
			out = append(out, id)
			seen[id] = struct{}{}
		}
	}
	return out
}

func (b *appBackend) resolveTargetNodes(ctx context.Context, nodeID, swarmID, agentID string) []string {
	set := make(map[string]struct{})
	if nodeID != "" {
		set[nodeID] = struct{}{}
	}
	if agentID != "" {
		var ag nervv1.Agent
		if err := b.getProtoKV(ctx, kvBucketAgents, agentID, &ag); err == nil && ag.GetNodeId() != "" {
			set[ag.GetNodeId()] = struct{}{}
		}
	}
	if swarmID != "" {
		for _, k := range b.allAgentKeys(ctx) {
			var ag nervv1.Agent
			if err := b.getProtoKV(ctx, kvBucketAgents, k, &ag); err == nil && ag.GetSwarmId() == swarmID && ag.GetNodeId() != "" {
				set[ag.GetNodeId()] = struct{}{}
			}
		}
	}
	if len(set) == 0 {
		for _, k := range b.allNodeKeys(ctx) {
			if k != "" && k != b.cfg.NodeID {
				set[k] = struct{}{}
			}
		}
	}
	out := make([]string, 0, len(set))
	for id := range set {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

func (b *appBackend) allAgentKeys(ctx context.Context) []string {
	set := make(map[string]struct{})
	b.mu.RLock()
	for k := range b.agentKeys {
		set[k] = struct{}{}
	}
	b.mu.RUnlock()
	for _, k := range b.listKVIndex(ctx, kvBucketAgents) {
		set[k] = struct{}{}
	}
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	return out
}

func (b *appBackend) allNodeKeys(ctx context.Context) []string {
	set := make(map[string]struct{})
	b.mu.RLock()
	for k := range b.nodeKeys {
		set[k] = struct{}{}
	}
	b.mu.RUnlock()
	for _, k := range b.listKVIndex(ctx, kvBucketNodes) {
		set[k] = struct{}{}
	}
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	return out
}

func (b *appBackend) EmergencyStop(ctx context.Context, req *nervv1.EmergencyStopRequest) (*nervv1.EmergencyStopResponse, error) {
	if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
		return nil, err
	}
	if b.transport == nil || b.transport.KVStore() == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪，无法执行持久化 EmergencyStop")
	}
	kv := b.transport.KVStore()
	opKVKey := encodeSafeKVKey(opKeyID(req.GetOpKey()))
	reqDigest := stopRequestDigest(req)
	caller := b.principalFor(ctx, req.GetOpKey())
	reqFeatures := spi.RequiredFeaturesFromContext(ctx)

	reqPB, err := proto.Marshal(req)
	if err != nil {
		return nil, err
	}
	callerPB, err := proto.Marshal(caller)
	if err != nil {
		return nil, err
	}

	// NEW-P0-01：先按完整 OpKey 执行 KVStore.Create 原子占位（携带可续作请求、短租约与所有权代次），
	// 严格区分冲突与容量/传输错误，绝不递归重试，且失主占位可被同键重试或后台循环通过 CAS 接管续跑！
	claimRaw, err := json.Marshal(storedControlOp{
		Kind:                 "emergency_stop",
		RequestDigest:        reqDigest,
		State:                "CLAIMED",
		OwnerToken:           uuid.NewString(),
		ClaimExpiresAtUnixNs: time.Now().Add(stopClaimLeaseTTL).UnixNano(),
		StopRequestPB:        reqPB,
		CallerPrincipalPB:    callerPB,
		RequiredFeatures:     reqFeatures,
	})
	if err != nil {
		return nil, err
	}
	claimRev, createErr := kv.Create(ctx, kvBucketControlOps, opKVKey, claimRaw)
	if createErr == nil {
		return b.executeClaimedStop(ctx, opKVKey, claimRev, req, caller, reqDigest, reqFeatures, 0)
	}
	if spi.ErrorCodeOf(createErr) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
		return nil, createErr
	}

	// 同键已存在：轮询等待或接管过期 CLAIMED 占位；严禁递归重入重置预算！
	deadline := time.Now().Add(5 * time.Second)
	for {
		entry, gErr := kv.Get(ctx, kvBucketControlOps, opKVKey)
		if gErr != nil {
			if spi.ErrorCodeOf(gErr) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND && time.Now().Before(deadline) {
				// 原占位者刚回滚清理完毕，本轮内非递归重新尝试 Create 一次
				newClaimRaw, mErr := json.Marshal(storedControlOp{
					Kind:                 "emergency_stop",
					RequestDigest:        reqDigest,
					State:                "CLAIMED",
					OwnerToken:           uuid.NewString(),
					ClaimExpiresAtUnixNs: time.Now().Add(stopClaimLeaseTTL).UnixNano(),
					StopRequestPB:        reqPB,
					CallerPrincipalPB:    callerPB,
					RequiredFeatures:     reqFeatures,
				})
				if mErr != nil {
					return nil, mErr
				}
				cRev, cErr := kv.Create(ctx, kvBucketControlOps, opKVKey, newClaimRaw)
				if cErr == nil {
					return b.executeClaimedStop(ctx, opKVKey, cRev, req, caller, reqDigest, reqFeatures, 0)
				}
				if spi.ErrorCodeOf(cErr) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
					return nil, cErr
				}
				continue
			}
			return nil, gErr
		}
		var rec storedControlOp
		if uErr := json.Unmarshal(entry.Value, &rec); uErr != nil {
			return nil, uErr
		}
		if rec.Kind != "" && rec.Kind != "emergency_stop" {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "EmergencyStop 复用了非 STOP 类型的 OpKey (%s)", rec.Kind)
		}
		if rec.RequestDigest != "" && rec.RequestDigest != reqDigest {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "EmergencyStop 同 OpKey 但目标参数冲突")
		}
		switch rec.State {
		case "PUBLISHED":
			var prevResp nervv1.EmergencyStopResponse
			if len(rec.StopResponsePB) > 0 && proto.Unmarshal(rec.StopResponsePB, &prevResp) == nil {
				if b.rt != nil && (prevResp.GetOverallPhase() == nervv1.StopPhase_STOP_PHASE_PARTIAL || prevResp.GetOverallPhase() == nervv1.StopPhase_STOP_PHASE_UNKNOWN) {
					ev := &nervv1.EmergencyStopIssuedEvent{
						StopEpoch:     prevResp.GetStopEpoch(),
						TargetNodeId:  req.GetNodeId(),
						TargetSwarmId: req.GetSwarmId(),
						TargetAgentId: req.GetAgentId(),
						IssuedBy:      caller.GetSubjectId(),
						Reason:        req.GetReason(),
						IssuedAt:      timestamppb.Now(),
					}
					retryResp, rErr := b.rt.Supervisor.HandleEmergencyStopWithOpKey(ctx, req.GetOpKey(), ev)
					if rErr != nil {
						return nil, rErr
					}
					if retryResp.GetResult() != nil {
						retryResp.Result = proto.Clone(retryResp.GetResult()).(*nervv1.OpResult)
						retryResp.Result.Key = proto.Clone(req.GetOpKey()).(*nervv1.OpKey)
						_ = b.recordControlOp(ctx, "emergency_stop", req.GetOpKey(), retryResp.GetResult(), reqDigest, retryResp)
					}
					return retryResp, nil
				}
				return &prevResp, nil
			}
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN, "已发布 STOP 响应记录损坏")

		case "PENDING_PUBLISH":
			var env nervv1.CanonicalEnvelope
			if err := proto.Unmarshal(rec.PublishEnvPB, &env); err != nil {
				return nil, err
			}
			if err := b.transport.ControlBus().PublishControl(ctx, rec.PublishSubject, &env); err != nil {
				return nil, err
			}
			rec.State = "PUBLISHED"
			rec.PublishEnvPB = nil
			updatedRaw, err := json.Marshal(&rec)
			if err != nil {
				return nil, err
			}
			_, _ = kv.Update(ctx, kvBucketControlOps, opKVKey, updatedRaw, entry.Revision)
			var prevResp nervv1.EmergencyStopResponse
			if err := proto.Unmarshal(rec.StopResponsePB, &prevResp); err != nil {
				return nil, err
			}
			return &prevResp, nil

		default: // CLAIMED
			// 若租约已过期（或旧格式无租约时间戳），通过 CAS 接管失主占位并立即续跑！
			if rec.ClaimExpiresAtUnixNs == 0 || time.Now().UnixNano() >= rec.ClaimExpiresAtUnixNs {
				rec.OwnerToken = uuid.NewString()
				rec.ClaimExpiresAtUnixNs = time.Now().Add(stopClaimLeaseTTL).UnixNano()
				if len(rec.StopRequestPB) == 0 {
					rec.StopRequestPB = reqPB
				}
				if len(rec.CallerPrincipalPB) == 0 {
					rec.CallerPrincipalPB = callerPB
				}
				takeoverRaw, mErr := json.Marshal(&rec)
				if mErr == nil {
					if newRev, uErr := kv.Update(ctx, kvBucketControlOps, opKVKey, takeoverRaw, entry.Revision); uErr == nil {
						return b.executeClaimedStop(ctx, opKVKey, newRev, req, caller, reqDigest, reqFeatures, rec.StopEpoch)
					}
				}
			}
			if !time.Now().Before(deadline) {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN, "等待同键 EmergencyStop 占位收敛超时")
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(15 * time.Millisecond):
			}
		}
	}
}

func (b *appBackend) cleanupClaimedStop(opKVKey string, claimRev uint64) {
	if b.transport == nil || b.transport.KVStore() == nil {
		return
	}
	// 使用独立有界上下文清理占位，避免因调用方 ctx 已取消导致清理失败遗留僵尸 CLAIMED！
	cleanCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	_ = b.transport.KVStore().Delete(cleanCtx, kvBucketControlOps, opKVKey, claimRev)
}

func (b *appBackend) executeClaimedStop(
	ctx context.Context,
	opKVKey string,
	claimRev uint64,
	req *nervv1.EmergencyStopRequest,
	caller *nervv1.Principal,
	reqDigest string,
	reqFeatures []string,
	existingEpoch uint64,
) (*nervv1.EmergencyStopResponse, error) {
	kv := b.transport.KVStore()
	epoch := existingEpoch
	if epoch == 0 {
		var err error
		epoch, err = b.nextStopEpoch(ctx)
		if err != nil {
			b.cleanupClaimedStop(opKVKey, claimRev)
			return nil, err
		}
		// 立即将已分配的 stop_epoch 持久化回 CLAIMED 占位并续租，确保后续接管绝不重复分配新 epoch！
		reqPB, _ := proto.Marshal(req)
		callerPB, _ := proto.Marshal(caller)
		withEpochRaw, mErr := json.Marshal(storedControlOp{
			Kind:                 "emergency_stop",
			RequestDigest:        reqDigest,
			StopEpoch:            epoch,
			State:                "CLAIMED",
			OwnerToken:           uuid.NewString(),
			ClaimExpiresAtUnixNs: time.Now().Add(stopClaimLeaseTTL).UnixNano(),
			StopRequestPB:        reqPB,
			CallerPrincipalPB:    callerPB,
			RequiredFeatures:     reqFeatures,
		})
		if mErr == nil {
			newRev, uErr := kv.Update(ctx, kvBucketControlOps, opKVKey, withEpochRaw, claimRev)
			if uErr != nil {
				if spi.ErrorCodeOf(uErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
					if curEntry, gErr := kv.Get(ctx, kvBucketControlOps, opKVKey); gErr == nil {
						var curRec storedControlOp
						if json.Unmarshal(curEntry.Value, &curRec) == nil && curRec.State == "PUBLISHED" {
							var prevResp nervv1.EmergencyStopResponse
							if len(curRec.StopResponsePB) > 0 && proto.Unmarshal(curRec.StopResponsePB, &prevResp) == nil {
								return &prevResp, nil
							}
						}
					}
				}
				return nil, uErr
			}
			claimRev = newRev
		}
	}

	ev := &nervv1.EmergencyStopIssuedEvent{
		StopEpoch:     epoch,
		TargetNodeId:  req.GetNodeId(),
		TargetSwarmId: req.GetSwarmId(),
		TargetAgentId: req.GetAgentId(),
		IssuedBy:      caller.GetSubjectId(),
		Reason:        req.GetReason(),
		IssuedAt:      timestamppb.Now(),
	}
	rawEv, err := proto.Marshal(ev)
	if err != nil {
		b.cleanupClaimedStop(opKVKey, claimRev)
		return nil, err
	}
	env := &nervv1.CanonicalEnvelope{
		ProtocolVersion:  gateway.DefaultProtocolVersion,
		RequiredFeatures: reqFeatures,
		OpId:             req.GetOpKey().GetOpId(),
		OpKey:            proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
		AuthorityId:      b.cfg.AuthorityID,
		Principal:        caller,
		PayloadType:      payloadTypeEmergencyStop,
		Payload:          rawEv,
	}

	// Node / Standalone：直调 Supervisor.HandleEmergencyStopWithOpKey 透传完整原始 OpKey。
	if b.rt != nil {
		resp, err := b.rt.Supervisor.HandleEmergencyStopWithOpKey(ctx, req.GetOpKey(), ev)
		if err != nil {
			b.cleanupClaimedStop(opKVKey, claimRev)
			return nil, err
		}
		if resp.GetResult() == nil {
			resp.Result = &nervv1.OpResult{
				Key:    proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
				Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
				Receipt: &nervv1.Receipt{
					OpKey:         proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
					EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED,
					AuthorityId:   b.cfg.AuthorityID,
					IssuedAt:      timestamppb.Now(),
				},
			}
		} else {
			resp.Result = proto.Clone(resp.GetResult()).(*nervv1.OpResult)
			resp.Result.Key = proto.Clone(req.GetOpKey()).(*nervv1.OpKey)
		}
		opPB, _ := proto.Marshal(resp.GetResult())
		spb, _ := proto.Marshal(resp)
		doneRaw, err := json.Marshal(storedControlOp{
			Kind:           "emergency_stop",
			OpResultPB:     opPB,
			RequestDigest:  reqDigest,
			StopResponsePB: spb,
			StopEpoch:      resp.GetStopEpoch(),
			State:          "PUBLISHED",
		})
		if err != nil {
			return nil, err
		}
		if _, err := kv.Update(ctx, kvBucketControlOps, opKVKey, doneRaw, claimRev); err != nil {
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
				if curEntry, gErr := kv.Get(ctx, kvBucketControlOps, opKVKey); gErr == nil {
					var curRec storedControlOp
					if json.Unmarshal(curEntry.Value, &curRec) == nil && curRec.State == "PUBLISHED" {
						var prevResp nervv1.EmergencyStopResponse
						if len(curRec.StopResponsePB) > 0 && proto.Unmarshal(curRec.StopResponsePB, &prevResp) == nil {
							return &prevResp, nil
						}
					}
				}
			}
			return nil, fmt.Errorf("持久化 Node EmergencyStop 控制回执失败: %w", err)
		}
		b.mu.Lock()
		b.opsFallback[opKeyID(req.GetOpKey())] = proto.Clone(resp.GetResult()).(*nervv1.OpResult)
		b.mu.Unlock()
		return resp, nil
	}

	// Hub：先持久化 PENDING_PUBLISH（带待发信封），发布控制流成功后再原子升级为 PUBLISHED！
	var outcomes []*nervv1.StopTargetOutcome
	var targetIDs []string
	var publishSubject string
	if req.GetNodeId() != "" {
		publishSubject = fmt.Sprintf("nerv.ctl.node.%s.emergency_stop", req.GetNodeId())
		targetIDs = append(targetIDs, req.GetNodeId())
		outcomes = append(outcomes, &nervv1.StopTargetOutcome{
			TargetId: req.GetNodeId(),
			Phase:    nervv1.StopPhase_STOP_PHASE_STOP_REQUESTED,
			Detail:   "已通过 ControlBus 定向投递至目标节点",
		})
	} else {
		publishSubject = "nerv.ctl.broadcast.emergency_stop"
		targetNodes := b.resolveTargetNodes(ctx, "", req.GetSwarmId(), req.GetAgentId())
		for _, nodeID := range targetNodes {
			targetIDs = append(targetIDs, nodeID)
			outcomes = append(outcomes, &nervv1.StopTargetOutcome{
				TargetId: nodeID,
				Phase:    nervv1.StopPhase_STOP_PHASE_STOP_REQUESTED,
				Detail:   "已通过 ControlBus 广播至目标节点",
			})
		}
		if len(outcomes) == 0 {
			targetLabel := req.GetAgentId()
			if targetLabel == "" {
				targetLabel = req.GetSwarmId()
			}
			if targetLabel == "" {
				targetLabel = "broadcast"
			}
			targetIDs = append(targetIDs, targetLabel)
			outcomes = append(outcomes, &nervv1.StopTargetOutcome{
				TargetId: targetLabel,
				Phase:    nervv1.StopPhase_STOP_PHASE_STOP_REQUESTED,
				Detail:   "已通过 ControlBus 广播停止指令",
			})
		}
	}

	opRes := &nervv1.OpResult{
		Key:    proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Reason: "stop_requested:" + strings.Join(targetIDs, ","),
		Receipt: &nervv1.Receipt{
			OpKey:         proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED,
			AuthorityId:   b.cfg.AuthorityID,
			IssuedAt:      timestamppb.Now(),
			EffectEvidence: &nervv1.EffectEvidence{
				EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED,
				EffectRef:     "stop:" + strings.Join(targetIDs, ","),
				EffectRev:     epoch,
			},
		},
	}
	resp := &nervv1.EmergencyStopResponse{
		Result:       opRes,
		OverallPhase: nervv1.StopPhase_STOP_PHASE_STOP_REQUESTED,
		StopEpoch:    epoch,
		Targets:      outcomes,
	}
	opPB, err := proto.Marshal(opRes)
	if err != nil {
		b.cleanupClaimedStop(opKVKey, claimRev)
		return nil, err
	}
	spb, err := proto.Marshal(resp)
	if err != nil {
		b.cleanupClaimedStop(opKVKey, claimRev)
		return nil, err
	}
	rawEnv, err := proto.Marshal(env)
	if err != nil {
		b.cleanupClaimedStop(opKVKey, claimRev)
		return nil, err
	}

	pendingRec := storedControlOp{
		Kind:                 "emergency_stop",
		OpResultPB:           opPB,
		RequestDigest:        reqDigest,
		StopResponsePB:       spb,
		StopEpoch:            epoch,
		PublishSubject:       publishSubject,
		PublishEnvPB:         rawEnv,
		State:                "PENDING_PUBLISH",
		ClaimExpiresAtUnixNs: time.Now().Add(500 * time.Millisecond).UnixNano(),
	}
	pendingRaw, err := json.Marshal(&pendingRec)
	if err != nil {
		b.cleanupClaimedStop(opKVKey, claimRev)
		return nil, err
	}
	pendRev, err := kv.Update(ctx, kvBucketControlOps, opKVKey, pendingRaw, claimRev)
	if err != nil {
		b.cleanupClaimedStop(opKVKey, claimRev)
		return nil, fmt.Errorf("持久化待发布 STOP 记录失败: %w", err)
	}

	// 实际发布至 ControlBus：若失败保留 PENDING_PUBLISH（查账诚实返 UNKNOWN，后台循环与同键重试自动补发）！
	if err := b.transport.ControlBus().PublishControl(ctx, publishSubject, env); err != nil {
		return nil, err
	}

	pendingRec.State = "PUBLISHED"
	pendingRec.PublishEnvPB = nil
	pubRaw, err := json.Marshal(&pendingRec)
	if err != nil {
		return nil, err
	}
	if _, err := kv.Update(ctx, kvBucketControlOps, opKVKey, pubRaw, pendRev); err != nil {
		if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
			if curEntry, gErr := kv.Get(ctx, kvBucketControlOps, opKVKey); gErr == nil {
				var curRec storedControlOp
				if json.Unmarshal(curEntry.Value, &curRec) == nil && curRec.State == "PUBLISHED" {
					var prevResp nervv1.EmergencyStopResponse
					if len(curRec.StopResponsePB) > 0 && proto.Unmarshal(curRec.StopResponsePB, &prevResp) == nil {
						return &prevResp, nil
					}
					return resp, nil
				}
			}
		}
		return nil, fmt.Errorf("提交已发布 STOP 状态失败: %w", err)
	}
	b.mu.Lock()
	b.opsFallback[opKeyID(req.GetOpKey())] = proto.Clone(opRes).(*nervv1.OpResult)
	b.mu.Unlock()
	return resp, nil
}

func (b *appBackend) GetMeshOverview(ctx context.Context, _ *nervv1.GetMeshOverviewRequest) (*nervv1.GetMeshOverviewResponse, error) {
	b.mu.RLock()
	swKeys := make([]string, 0, len(b.swarmKeys))
	for k := range b.swarmKeys {
		swKeys = append(swKeys, k)
	}
	cKeys := make([]string, 0, len(b.cardKeys))
	for k := range b.cardKeys {
		cKeys = append(cKeys, k)
	}
	b.mu.RUnlock()

	var summaries []*nervv1.SwarmSummary
	for _, k := range swKeys {
		var sw nervv1.Swarm
		if err := b.getProtoKV(ctx, kvBucketSwarms, k, &sw); err == nil {
			summaries = append(summaries, &nervv1.SwarmSummary{
				SwarmId:     sw.GetSwarmId(),
				ProjectId:   sw.GetProjectId(),
				StatusBadge: "green",
			})
		}
	}
	var pending uint32
	for _, k := range cKeys {
		if rec, _, err := b.loadCardRecord(ctx, k); err == nil && rec.Card != nil && rec.Card.GetState() == nervv1.CardState_CARD_STATE_OPEN {
			pending++
		}
	}
	return &nervv1.GetMeshOverviewResponse{
		Swarms:            summaries,
		PendingCardsTotal: pending,
		LocalTrustOnly:    b.cfg.LocalTrustOnly,
	}, nil
}

func (b *appBackend) GetSwarmSnapshot(ctx context.Context, req *nervv1.GetSwarmSnapshotRequest) (*nervv1.GetSwarmSnapshotResponse, error) {
	var sw nervv1.Swarm
	if err := b.getProtoKV(ctx, kvBucketSwarms, req.GetSwarmId(), &sw); err != nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "Swarm %s 不存在", req.GetSwarmId())
	}
	b.mu.RLock()
	aKeys := make([]string, 0, len(b.agentKeys))
	for k := range b.agentKeys {
		aKeys = append(aKeys, k)
	}
	b.mu.RUnlock()

	var ags []*nervv1.Agent
	for _, k := range aKeys {
		var a nervv1.Agent
		if err := b.getProtoKV(ctx, kvBucketAgents, k, &a); err == nil && a.GetSwarmId() == req.GetSwarmId() {
			ags = append(ags, &a)
		}
	}
	return &nervv1.GetSwarmSnapshotResponse{Swarm: &sw, Agents: ags}, nil
}

func (b *appBackend) NotifySelf(ctx context.Context, req *nervv1.NotifySelfRequest) (*nervv1.NotifySelfResponse, error) {
	if b.rt != nil {
		res, err := b.rt.Runner.NotifySelf(ctx, req.GetOpKey(), req.GetInstanceId(), req.GetRunEpoch(), req.GetNote())
		if err != nil {
			return nil, err
		}
		return &nervv1.NotifySelfResponse{Result: res}, nil
	}
	return &nervv1.NotifySelfResponse{Result: b.recordAcceptedOp(req.GetOpKey())}, nil
}

// ---------------- CollabBackend ----------------

func (b *appBackend) PostMessage(ctx context.Context, req *nervv1.PostMessageRequest) (*nervv1.PostMessageResponse, error) {
	parsed, err := spi.ParseScopeRef(req.GetScopeRef())
	if err != nil {
		return nil, err
	}
	ev := &nervv1.MessagePostedEvent{
		Intent: req.GetIntent(),
		Title:  req.GetTitle(),
		Body:   req.GetBody(),
		Round:  req.GetRound(),
	}
	res, err := b.submitToCollab(
		ctx,
		req.GetOpKey(),
		parsed.StreamKey,
		"board.post",
		"",
		"",
		req.GetChannel(),
		req.GetExplicitMentions(),
		req.GetRefUris(),
		req.GetParents(),
		req.GetBasis(),
		req.ExpectedResourceRev,
		collab.PayloadMessagePosted,
		ev,
	)
	if err != nil {
		return nil, err
	}
	var msg *nervv1.BoardMessage
	if res.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED && res.GetReceipt().GetEventRef() != nil {
		// R6-P0-01：严禁直接从原请求构造明文广播！严格按 AuthorityLog 实际落盘事件类型与可见性决定返回值与广播：
		// 盲交 PayloadRoomCommit 绝不回显或广播明文；仅公开 PayloadMessagePosted 与翻面 PayloadRoomRevealed.IncludedRefs 才广播！
		msg = b.broadcastCommittedAfterSeq(ctx, parsed.StreamKey, res.GetReceipt().GetEventRef().GetSeq())
	}
	return &nervv1.PostMessageResponse{Result: res, Message: msg}, nil
}

func (b *appBackend) ReadMessages(ctx context.Context, req *nervv1.ReadMessagesRequest) (*nervv1.ReadMessagesResponse, error) {
	return b.collabEngine.ReadMessages(ctx, req)
}

func (b *appBackend) SendDirectMessage(ctx context.Context, req *nervv1.SendDirectMessageRequest) (*nervv1.SendDirectMessageResponse, error) {
	// R5-P0-01：严格单值收件人校验，硬拒含逗号/分号/空白/通配符的歧义收件人，并校验 swarm_id 非空且与目标 Agent 归属群一致！
	if strings.TrimSpace(req.GetSwarmId()) == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "私信目标 swarm_id 不能为空")
	}
	if strings.TrimSpace(req.GetTo()) == "" || strings.ContainsAny(req.GetTo(), ",; \t\r\n/*>\x00") {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "私信目标 to %q 非法，必须为单一主体标识", req.GetTo())
	}
	// 跨群 DM 防护：若收件人是已登记 Agent 且归属 Swarm 与请求流不匹配，在写入口即硬拒！
	var targetAg nervv1.Agent
	if err := b.getProtoKV(ctx, kvBucketAgents, req.GetTo(), &targetAg); err == nil {
		if targetAg.GetSwarmId() != "" && targetAg.GetSwarmId() != req.GetSwarmId() {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "跨群私信被拒：目标 Agent %q 归属 %q，不属于 %q", req.GetTo(), targetAg.GetSwarmId(), req.GetSwarmId())
		}
	} else if b.rt != nil && b.rt.Runner != nil {
		if rec, rErr := b.rt.Runner.GetAgent(ctx, req.GetTo()); rErr == nil && rec != nil && rec.Agent != nil {
			if rec.Agent.GetSwarmId() != "" && rec.Agent.GetSwarmId() != req.GetSwarmId() {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "跨群私信被拒：目标 Agent %q 归属 %q，不属于 %q", req.GetTo(), rec.Agent.GetSwarmId(), req.GetSwarmId())
			}
		}
	}
	sk := &nervv1.StreamKey{
		AuthorityId: b.cfg.AuthorityID,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     req.GetSwarmId(),
		HomeEpoch:   1,
	}
	from := b.principalFor(ctx, req.GetOpKey()).GetSubjectId()
	pair := []string{from, req.GetTo()}
	slices.Sort(pair)
	pairID := pair[0] + "_" + pair[1]
	res, err := b.submitToCollab(
		ctx,
		req.GetOpKey(),
		sk,
		"dm."+pairID,
		from,
		req.GetTo(),
		"",
		nil,
		req.GetRefUris(),
		nil,
		nil,
		nil,
		collab.PayloadDirectMessage,
		&nervv1.DirectMessageSentEvent{PairId: pairID, Body: req.GetBody()},
	)
	if err != nil {
		return nil, err
	}
	dmMsg := &nervv1.BoardMessage{
		Ref:              res.GetReceipt().GetEventRef(),
		From:             from,
		Body:             req.GetBody(),
		ExplicitMentions: []string{req.GetTo()},
		CreatedAt:        timestamppb.Now(),
	}
	if res.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED && dmMsg.GetRef() != nil {
		if sr, fErr := spi.FormatScopeRef(dmMsg.GetRef().GetStreamKey()); fErr == nil {
			dmMsg.ScopeRef = sr
		}
		if u, fErr := spi.FormatEventRefURI(dmMsg.GetRef()); fErr == nil {
			dmMsg.EventUri = u
		}
		// R5-P0-01 + R5-P1-01：按 AuthorityLog 已提交私信广播并推进游标。
		b.broadcastCommittedAfterSeq(ctx, sk, dmMsg.GetRef().GetSeq())
	}
	return &nervv1.SendDirectMessageResponse{
		Result:  res,
		Message: dmMsg,
	}, nil
}

func (b *appBackend) ManageChannel(ctx context.Context, req *nervv1.ManageChannelRequest) (*nervv1.ManageChannelResponse, error) {
	sk := &nervv1.StreamKey{
		AuthorityId: b.cfg.AuthorityID,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     req.GetSwarmId(),
		HomeEpoch:   1,
	}
	res, err := b.submitToCollab(
		ctx,
		req.GetOpKey(),
		sk,
		"ctl.channel",
		"",
		"",
		req.GetChannel(),
		nil,
		nil,
		nil,
		nil,
		nil,
		collab.PayloadChannelChanged,
		&nervv1.ChannelChangedEvent{
			Channel:  req.GetChannel(),
			Action:   req.GetAction(),
			MemberId: req.GetMemberId(),
		},
	)
	if err != nil {
		return nil, err
	}
	return &nervv1.ManageChannelResponse{Result: res}, nil
}

func (b *appBackend) CreateRoom(ctx context.Context, req *nervv1.CreateRoomRequest) (*nervv1.CreateRoomResponse, error) {
	cfg := proto.Clone(req.GetConfig()).(*nervv1.ScopeConfig)
	if cfg.GetScopeId() == "" {
		cfg.ScopeId = "room_" + uuid.NewString()[:8]
	}
	sk := &nervv1.StreamKey{
		AuthorityId: b.cfg.AuthorityID,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_ROOM,
		ScopeId:     cfg.GetScopeId(),
		HomeEpoch:   1,
	}
	res, err := b.submitToCollab(
		ctx,
		req.GetOpKey(),
		sk,
		"ctl.room_created",
		"",
		"",
		"",
		nil,
		nil,
		nil,
		nil,
		nil,
		collab.PayloadRoomCreated,
		&nervv1.RoomCreatedEvent{Config: cfg, ProjectId: req.GetProjectId()},
	)
	if err != nil {
		return nil, err
	}
	scopeRef, _ := spi.FormatScopeRef(sk)
	return &nervv1.CreateRoomResponse{
		Result:       res,
		RoomScopeRef: scopeRef,
		Config:       cfg,
	}, nil
}

func (b *appBackend) ControlRoom(ctx context.Context, req *nervv1.ControlRoomRequest) (*nervv1.ControlRoomResponse, error) {
	parsed, err := spi.ParseScopeRef(req.GetRoomScopeRef())
	if err != nil {
		return nil, err
	}
	// 毕业至 Forum 或 Board 前确保目标权威流已在 JetStream 就绪并登记索引。
	if req.GetAction() == nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_BOARD ||
		req.GetAction() == nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_FORUM {
		if targetRef := strings.TrimSpace(req.GetTargetScopeRef()); targetRef != "" {
			targetParsed, err := spi.ParseScopeRef(targetRef)
			if err != nil {
				return nil, err
			}
			if err := b.ensureAuthorityStream(ctx, targetParsed.StreamKey); err != nil {
				return nil, err
			}
		}
	}
	var payloadType string
	var payloadMsg proto.Message
	switch req.GetAction() {
	case nervv1.RoomControlAction_ROOM_CONTROL_ACTION_OPEN_ROUND:
		payloadType = collab.PayloadRoomRoundOpened
		payloadMsg = &nervv1.RoomRoundOpenedEvent{Spec: req.GetRoundSpec()}
	case nervv1.RoomControlAction_ROOM_CONTROL_ACTION_CLOSE:
		payloadType = collab.PayloadRoomArchived
		payloadMsg = &nervv1.RoomArchivedEvent{Reason: "closed"}
	default:
		payloadType = collab.PayloadRoomRevealReq
		payloadMsg = req
	}
	res, err := b.submitToCollab(ctx, req.GetOpKey(), parsed.StreamKey, "ctl.room", "", "", "", nil, nil, nil, nil, nil, payloadType, payloadMsg)
	if err != nil {
		return nil, err
	}
	// R6-P0-01：若控制动作触发盲评揭晓（PayloadRoomRevealed），立即按 included_refs 投递已揭晓可见正文！
	if res.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED && res.GetReceipt().GetEventRef() != nil {
		b.broadcastCommittedAfterSeq(ctx, parsed.StreamKey, res.GetReceipt().GetEventRef().GetSeq())
	}
	return &nervv1.ControlRoomResponse{Result: res}, nil
}

func (b *appBackend) BrowseForum(ctx context.Context, req *nervv1.BrowseForumRequest) (*nervv1.BrowseForumResponse, error) {
	resp, err := b.collabEngine.ReadMessages(ctx, &nervv1.ReadMessagesRequest{
		ScopeRef:    req.GetScopeRef(),
		MinEventRef: req.GetMinEventRef(),
		Limit:       req.GetLimit(),
	})
	if err != nil {
		return nil, err
	}
	return &nervv1.BrowseForumResponse{
		Posts:          resp.GetMessages(),
		AppliedThrough: resp.GetAppliedThrough(),
	}, nil
}

func (b *appBackend) SearchForum(ctx context.Context, req *nervv1.SearchForumRequest) (*nervv1.SearchForumResponse, error) {
	return b.collabEngine.SearchForum(ctx, req)
}

func (b *appBackend) ResolveRef(ctx context.Context, viewer *nervv1.Principal, req *nervv1.ResolveRefRequest) (*nervv1.ResolveRefResponse, error) {
	return b.collabEngine.ResolveRef(ctx, viewer, req.GetUri(), req.GetMinEventRef())
}

func (b *appBackend) PutArtifact(ctx context.Context, req *nervv1.PutArtifactRequest) (*nervv1.PutArtifactResponse, error) {
	desc, res, err := b.collabEngine.PutArtifact(ctx, req)
	if err != nil {
		return nil, err
	}
	return &nervv1.PutArtifactResponse{Result: res, Descriptor_: desc}, nil
}

func (b *appBackend) GetArtifact(ctx context.Context, viewer *nervv1.Principal, req *nervv1.GetArtifactRequest) (*nervv1.GetArtifactResponse, error) {
	desc, data, err := b.collabEngine.GetArtifact(ctx, viewer, req.GetUri())
	if err != nil {
		return nil, err
	}
	return &nervv1.GetArtifactResponse{Descriptor_: desc, Data: data}, nil
}

func (b *appBackend) OperateLease(ctx context.Context, req *nervv1.OperateLeaseRequest) (*nervv1.OperateLeaseResponse, error) {
	lease, res, err := b.collabEngine.OperateLease(ctx, req)
	if err != nil {
		return nil, err
	}
	return &nervv1.OperateLeaseResponse{Result: res, Lease: lease}, nil
}

func (b *appBackend) PublishRef(ctx context.Context, req *nervv1.PublishRefRequest) (*nervv1.PublishRefResponse, error) {
	res, err := b.collabEngine.PublishRef(ctx, req)
	if err != nil {
		return nil, err
	}
	return &nervv1.PublishRefResponse{Result: res}, nil
}

func (b *appBackend) QueryTrace(ctx context.Context, viewer *nervv1.Principal, req *nervv1.QueryTraceRequest) (*nervv1.QueryTraceResponse, error) {
	return b.collabEngine.QueryTrace(ctx, viewer, req)
}

func (b *appBackend) UpsertTrigger(ctx context.Context, req *nervv1.UpsertTriggerRequest) (*nervv1.UpsertTriggerResponse, error) {
	res, err := b.collabEngine.UpsertRule(ctx, req)
	if err != nil {
		return nil, err
	}
	return &nervv1.UpsertTriggerResponse{Result: res, Rule: req.GetRule()}, nil
}

// ---------------- InboxBackend ----------------

func (b *appBackend) ListInbox(ctx context.Context, req *nervv1.ListInboxRequest) (*nervv1.ListInboxResponse, error) {
	keySet := make(map[string]struct{})
	b.mu.RLock()
	for k := range b.cardKeys {
		keySet[k] = struct{}{}
	}
	b.mu.RUnlock()
	for _, k := range b.listBucketKeys(ctx, kvBucketCards) {
		keySet[k] = struct{}{}
	}
	keys := make([]string, 0, len(keySet))
	for k := range keySet {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	var items []*nervv1.InboxItem
	var pending uint32
	for _, k := range keys {
		rec, _, err := b.loadCardRecord(ctx, k)
		if err != nil || rec.Card == nil {
			continue
		}
		c := rec.Card
		if !req.GetIncludeResolved() && c.GetState() != nervv1.CardState_CARD_STATE_OPEN {
			continue
		}
		if len(req.GetKindFilters()) > 0 && !slices.Contains(req.GetKindFilters(), c.GetKind()) {
			continue
		}
		if c.GetState() == nervv1.CardState_CARD_STATE_OPEN {
			pending++
		}
		items = append(items, &nervv1.InboxItem{
			ItemId:    "item_" + c.GetCardId(),
			Kind:      c.GetKind(),
			Card:      c,
			UpdatedAt: c.GetCreatedAt(),
		})
	}
	return &nervv1.ListInboxResponse{Items: items, PendingCardsTotal: pending}, nil
}

func (b *appBackend) GetCard(ctx context.Context, req *nervv1.GetCardRequest) (*nervv1.GetCardResponse, error) {
	if req.GetCardId() != "" {
		if rec, _, err := b.loadCardRecord(ctx, req.GetCardId()); err == nil && rec.Card != nil {
			return &nervv1.GetCardResponse{Card: rec.Card}, nil
		}
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "确认卡 %s 不存在", req.GetCardId())
	}
	b.mu.RLock()
	keys := make([]string, 0, len(b.cardKeys))
	for k := range b.cardKeys {
		keys = append(keys, k)
	}
	b.mu.RUnlock()
	for _, k := range keys {
		if rec, _, err := b.loadCardRecord(ctx, k); err == nil && rec.Card != nil && strings.EqualFold(rec.Card.GetShortCode(), req.GetShortCode()) {
			return &nervv1.GetCardResponse{Card: rec.Card}, nil
		}
	}
	return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到短码对应的确认卡")
}

func (b *appBackend) PrepareSignRequest(ctx context.Context, req *nervv1.PrepareSignRequestRequest) (*nervv1.PrepareSignRequestResponse, error) {
	nonce := make([]byte, 16)
	_, _ = rand.Read(nonce)
	expires := time.Now().UTC().Add(5 * time.Minute)
	digest, err := spi.ComputeActionDigest(req.GetActionType(), req.GetTypedParamsBytes(), req.GetExpectedResourceRev(), 1, nonce, expires.UnixNano())
	if err != nil {
		return nil, err
	}
	cardID := "card_" + uuid.NewString()[:8]
	shortCode := strings.ToUpper(hex.EncodeToString(nonce[:2]) + "-" + hex.EncodeToString(nonce[2:4]))
	reqPresence := nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND
	if b.cfg.LocalTrustOnly {
		reqPresence = nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY
	}
	card := &nervv1.PendingConfirmationCard{
		CardId:                  cardID,
		CardRev:                 1,
		Kind:                    nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF,
		State:                   nervv1.CardState_CARD_STATE_OPEN,
		OwnerId:                 b.principalFor(ctx, req.GetOpKey()).GetOwnerId(),
		AuthorityId:             b.cfg.AuthorityID,
		AuthorityName:           b.cfg.AuthorityName,
		ShortCode:               shortCode,
		ActionType:              req.GetActionType(),
		ActionDigest:            digest,
		ResourceRev:             req.GetExpectedResourceRev(),
		PolicyRev:               1,
		Nonce:                   nonce,
		RequiredPresence:        reqPresence,
		LocalTrustOnly:          b.cfg.LocalTrustOnly,
		OperatorSummaryUnsigned: req.GetOperatorSummaryUnsigned(),
		ExpiresAt:               timestamppb.New(expires),
		CreatedAt:               timestamppb.Now(),
	}
	rawRec, err := encodeCardRecord(&storedCardRecord{Card: card})
	if err != nil {
		return nil, err
	}
	if _, err := b.transport.KVStore().Create(ctx, kvBucketCards, cardID, rawRec); err != nil {
		return nil, err
	}
	b.appendKVIndex(ctx, kvBucketCards, cardID)
	b.mu.Lock()
	b.cardKeys[cardID] = struct{}{}
	b.mu.Unlock()
	return &nervv1.PrepareSignRequestResponse{
		Result:           b.recordAcceptedOp(req.GetOpKey()),
		CardId:           cardID,
		ShortCode:        shortCode,
		AuthorityId:      b.cfg.AuthorityID,
		AuthorityName:    b.cfg.AuthorityName,
		ActionDigest:     digest,
		RequiredPresence: card.RequiredPresence,
		ExpiresAt:        card.ExpiresAt,
	}, nil
}

func (b *appBackend) cleanupClaimedDecideOp(opKVKey string, claimRev uint64, ownerToken string) {
	if b.transport == nil || b.transport.KVStore() == nil || claimRev == 0 {
		return
	}
	cleanCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	kv := b.transport.KVStore()
	entry, err := kv.Get(cleanCtx, kvBucketControlOps, opKVKey)
	if err != nil || entry.Revision != claimRev {
		return
	}
	var rec storedControlOp
	if json.Unmarshal(entry.Value, &rec) != nil || rec.OwnerToken != ownerToken || (rec.State != "CLAIMED" && rec.State != "COMMITTING") {
		return
	}
	_ = kv.Delete(cleanCtx, kvBucketControlOps, opKVKey, claimRev)
}

// finalizeDecideCardControlOp（R11-P1-01 + R11-P1-02 + R12-P1-02）：统一由首请、同参重试与后台对账共用的控制回执收口：
// 1. 写入 PUBLISHED 前纵深强验目标卡片确已被同一 OpKey 与同一非空 DecideIntentDigest 决定，绝不替竞争败者落盘 PUBLISHED；
// 2. 循环读取 kvBucketControlOps 最新修订号执行 CAS 升级至 PUBLISHED，遇并发修订冲突重读并复用到同一已落盘 OpResultPB；
// 3. 遇容量/传输等写入失败严格返回错误，绝不吞错、绝不污染 opsFallback、绝不在磁盘仍为 CLAIMED 时谎报 ACCEPTED！
func (b *appBackend) finalizeDecideCardControlOp(ctx context.Context, opKey *nervv1.OpKey, cardID, reqIntentDigest string) (*nervv1.OpResult, error) {
	if opKey == nil {
		return b.recordAcceptedOp(nil), nil
	}
	if b.transport == nil || b.transport.KVStore() == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪，无法持久化 DecideCard 控制回执")
	}
	// R12-P1-02 纵深强验：仅当目标卡片已落盘为非 OPEN 且卡片上的 DecideOpKeyPB 与 DecideIntentDigest 严格属于本 OpKey，才允许收口为 PUBLISHED！
	cardRec, _, cErr := b.loadCardRecord(ctx, cardID)
	if cErr != nil {
		return nil, fmt.Errorf("收口 DecideCard 控制回执前核验卡片失败: %w", cErr)
	}
	if cardRec == nil || cardRec.Card == nil || cardRec.Card.GetState() == nervv1.CardState_CARD_STATE_OPEN {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "目标确认卡 %s 尚未提交决定，拒绝收口 PUBLISHED", cardID)
	}
	if !cardOpKeyMatches(cardRec.DecideOpKeyPB, opKey) {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "目标确认卡 %s 已被其他操作决定，竞争败者禁止收口 PUBLISHED", cardID)
	}
	if cardRec.DecideIntentDigest == "" || cardRec.DecideIntentDigest != reqIntentDigest {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "目标确认卡 %s 意图摘要不匹配，拒绝收口 PUBLISHED", cardID)
	}

	kv := b.transport.KVStore()
	opKVKey := encodeSafeKVKey(opKeyID(opKey))

	for attempt := 0; attempt < 8; attempt++ {
		entry, err := kv.Get(ctx, kvBucketControlOps, opKVKey)
		if err != nil {
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				opRes := b.buildAcceptedOp(opKey)
				opPB, mErr := proto.Marshal(opRes)
				if mErr != nil {
					return nil, mErr
				}
				pubRaw, mErr := json.Marshal(storedControlOp{
					Kind:                      "decide_card",
					CardID:                    cardID,
					DecideIntentDigest:        reqIntentDigest,
					UniquenessVerifiedVersion: currentDecideUniquenessVersion,
					OpResultPB:                opPB,
					State:                     "PUBLISHED",
				})
				if mErr != nil {
					return nil, mErr
				}
				if _, cErr := kv.Create(ctx, kvBucketControlOps, opKVKey, pubRaw); cErr == nil {
					b.cacheOpFallback(opKey, opRes)
					return opRes, nil
				} else if spi.ErrorCodeOf(cErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
					continue
				} else {
					return nil, fmt.Errorf("持久化 DecideCard 控制回执失败: %w", cErr)
				}
			}
			return nil, fmt.Errorf("读取 DecideCard 控制回执失败: %w", err)
		}

		var existing storedControlOp
		isLegacyRawPB := len(entry.Value) == 0 || entry.Value[0] != '{'
		if !isLegacyRawPB {
			if uErr := json.Unmarshal(entry.Value, &existing); uErr != nil {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "DecideCard 控制回执记录损坏")
			}
		} else if len(entry.Value) > 0 {
			existing = storedControlOp{OpResultPB: entry.Value, State: "PUBLISHED"}
		}

		// 1) 已是本版完整 PUBLISHED（且已达认证唯一性版本 2）且同卡同意图 -> 直接复用已落盘 OpResultPB 返回完全同一回执！
		if existing.Kind == "decide_card" && existing.CardID == cardID &&
			existing.DecideIntentDigest == reqIntentDigest && existing.State == "PUBLISHED" &&
			existing.UniquenessVerifiedVersion >= currentDecideUniquenessVersion &&
			len(existing.OpResultPB) > 0 {
			var storedRes nervv1.OpResult
			if proto.Unmarshal(existing.OpResultPB, &storedRes) == nil {
				b.cacheOpFallback(opKey, &storedRes)
				return &storedRes, nil
			}
		}

		// 2) 允许升级的两种前置形态：同卡同意图占位(CLAIMED/COMMITTING/旧版未认证PUBLISHED) OR 已通过全桶唯一性验证的第 10 轮旧版控制记录
		canUpgradeClaimed := existing.Kind == "decide_card" && existing.CardID == cardID && existing.DecideIntentDigest == reqIntentDigest
		canUpgradeLegacy := existing.Kind == "" && existing.CardID == "" && existing.DecideIntentDigest == "" &&
			existing.RequestDigest == "" && existing.StopEpoch == 0 && len(existing.OpResultPB) > 0 &&
			(existing.State == "" || existing.State == "PUBLISHED")
		if !canUpgradeClaimed && !canUpgradeLegacy {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "DecideCard 同 OpKey 跨卡或决策意图冲突")
		}
		// R13-P1-03 终极闭环：任何未达版本 3 的历史控制记录（无条件涵盖 "" / CLAIMED / COMMITTING / PUBLISHED 全状态），
		// 升级至 PUBLISHED + 版本 3 前必须证实全桶严格仅 1 张已决卡携带该 OpKey 且与目标 (cardID, reqIntentDigest) 一致；
		// 遇临时读卡错误原错返回，遇多卡歧义硬拒 IDEMPOTENCY_CONFLICT 且绝不改动原记录！
		if existing.UniquenessVerifiedVersion < currentDecideUniquenessVersion {
			matched, mErr := b.findAllDecidedCardsForOpKey(ctx, opKey)
			if mErr != nil {
				return nil, fmt.Errorf("升级前核验历史记录全桶唯一性失败: %w", mErr)
			}
			if len(matched) != 1 || matched[0].Card.GetCardId() != cardID ||
				matched[0].DecideIntentDigest == "" || matched[0].DecideIntentDigest != reqIntentDigest {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "DecideCard 历史记录全桶归属不唯一，拒绝升级认证版本")
			}
		}

		// 优先复用原记录中的 OpResultPB（确保历史升级重放与首请回执字节完全一致）
		var opRes *nervv1.OpResult
		var opPB []byte
		if len(existing.OpResultPB) > 0 {
			var prevRes nervv1.OpResult
			if proto.Unmarshal(existing.OpResultPB, &prevRes) == nil {
				opRes = &prevRes
				opPB = existing.OpResultPB
			}
		}
		if opRes == nil {
			opRes = b.buildAcceptedOp(opKey)
			var mErr error
			opPB, mErr = proto.Marshal(opRes)
			if mErr != nil {
				return nil, mErr
			}
		}
		pubRaw, mErr := json.Marshal(storedControlOp{
			Kind:                      "decide_card",
			CardID:                    cardID,
			DecideIntentDigest:        reqIntentDigest,
			UniquenessVerifiedVersion: currentDecideUniquenessVersion,
			OpResultPB:                opPB,
			State:                     "PUBLISHED",
		})
		if mErr != nil {
			return nil, mErr
		}
		if _, uErr := kv.Update(ctx, kvBucketControlOps, opKVKey, pubRaw, entry.Revision); uErr == nil {
			b.cacheOpFallback(opKey, opRes)
			return opRes, nil
		} else if spi.ErrorCodeOf(uErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
			continue
		} else {
			return nil, fmt.Errorf("持久化 DecideCard 控制回执失败: %w", uErr)
		}
	}
	return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN, "持久化 DecideCard 控制回执 CAS 重试耗尽")
}

// findAllDecidedCardsForOpKey 全桶严格扫描 kvBucketCards，返回所有已决且 DecideOpKeyPB 匹配 opKey 的卡片；
// 遇任意非 NOT_FOUND 枚举/读卡错误立即原错返回，绝不静默跳过。
func (b *appBackend) findAllDecidedCardsForOpKey(ctx context.Context, opKey *nervv1.OpKey) ([]*storedCardRecord, error) {
	keys, err := b.listBucketKeysStrict(ctx, kvBucketCards)
	if err != nil {
		return nil, err
	}
	var matched []*storedCardRecord
	for _, cid := range keys {
		cRec, _, lErr := b.loadCardRecord(ctx, cid)
		if lErr != nil {
			if isCardDefinitivelyNotFound(lErr) {
				continue
			}
			return nil, lErr
		}
		if cRec == nil || cRec.Card == nil || cRec.Card.GetState() == nervv1.CardState_CARD_STATE_OPEN {
			continue
		}
		if cardOpKeyMatches(cRec.DecideOpKeyPB, opKey) {
			matched = append(matched, cRec)
		}
	}
	return matched, nil
}

// findUniqueLegacyDecidedCardForOpKey（R12-P1-04 + R13-P1-03）：全桶严格枚举 kvBucketCards，
// 核验匹配该 OpKey 的已决卡严格唯一（len == 1）且与请求 (cardID, reqIntentDigest) 完全一致；
// 遇任意读错、0 张匹配或 >=2 张多卡歧义，一律保守返 nil/false，严禁串用回执或改绑原控制记录！
func (b *appBackend) findUniqueLegacyDecidedCardForOpKey(ctx context.Context, opKey *nervv1.OpKey, req *nervv1.DecideCardRequest, reqIntentDigest string) (*storedCardRecord, bool) {
	matched, err := b.findAllDecidedCardsForOpKey(ctx, opKey)
	if err != nil || len(matched) != 1 {
		return nil, false
	}
	rec := matched[0]
	if rec.Card.GetCardId() != req.GetCardId() {
		return nil, false
	}
	if !verifyDecideReplayMatches(rec, req, reqIntentDigest) {
		return nil, false
	}
	return rec, true
}

func (b *appBackend) claimDecideCardOp(ctx context.Context, req *nervv1.DecideCardRequest, reqIntentDigest string) (uint64, string, *nervv1.DecideCardResponse, error) {
	if req.GetOpKey() == nil || b.transport == nil || b.transport.KVStore() == nil {
		return 0, "", nil, nil
	}
	kv := b.transport.KVStore()
	opKVKey := encodeSafeKVKey(opKeyID(req.GetOpKey()))
	makeClaim := func() (string, []byte, error) {
		tok := uuid.NewString()
		raw, err := json.Marshal(storedControlOp{
			Kind:                      "decide_card",
			CardID:                    req.GetCardId(),
			DecideIntentDigest:        reqIntentDigest,
			UniquenessVerifiedVersion: currentDecideUniquenessVersion,
			OwnerBootID:               b.bootID,
			State:                     "CLAIMED",
			OwnerToken:                tok,
			ClaimExpiresAtUnixNs:      time.Now().Add(stopClaimLeaseTTL).UnixNano(),
		})
		return tok, raw, err
	}
	// checkLegacyMissingReceiptAfterCreate（R13-P1-04）：新建占位后写目标卡前，核验全桶是否存在同 OpKey 却缺控制回执的历史已决卡！
	checkLegacyMissingReceiptAfterCreate := func(cRev uint64, cTok string) (bool, error) {
		matched, mErr := b.findAllDecidedCardsForOpKey(ctx, req.GetOpKey())
		if mErr != nil {
			b.cleanupClaimedDecideOp(opKVKey, cRev, cTok)
			return true, mErr
		}
		if len(matched) == 0 {
			return false, nil
		}
		sentinel := storedControlOp{
			Kind:                      "decide_card",
			State:                     "LEGACY_MISSING_RECEIPT",
			UniquenessVerifiedVersion: currentDecideUniquenessVersion,
		}
		if len(matched) == 1 {
			sentinel.CardID = matched[0].Card.GetCardId()
			sentinel.DecideIntentDigest = matched[0].DecideIntentDigest
		}
		if sRaw, sErr := json.Marshal(&sentinel); sErr == nil {
			_, _ = kv.Update(ctx, kvBucketControlOps, opKVKey, sRaw, cRev)
		}
		if len(matched) == 1 && matched[0].Card.GetCardId() == req.GetCardId() && verifyDecideReplayMatches(matched[0], req, reqIntentDigest) {
			return true, spi.NewError(nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN, "历史已决卡片缺少原控制回执，无法还原首回执")
		}
		return true, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "DecideCard 同 OpKey 已绑定历史缺失回执的已决卡片，拒绝跨卡或异参重用")
	}

	ownerTok, claimRaw, err := makeClaim()
	if err != nil {
		return 0, "", nil, err
	}
	claimRev, createErr := kv.Create(ctx, kvBucketControlOps, opKVKey, claimRaw)
	if createErr == nil {
		if blocked, bErr := checkLegacyMissingReceiptAfterCreate(claimRev, ownerTok); blocked {
			return 0, "", nil, bErr
		}
		return claimRev, ownerTok, nil, nil
	}
	if spi.ErrorCodeOf(createErr) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
		return 0, "", nil, createErr
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		entry, gErr := kv.Get(ctx, kvBucketControlOps, opKVKey)
		if gErr != nil {
			if spi.ErrorCodeOf(gErr) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND && time.Now().Before(deadline) {
				retryTok, retryRaw, mErr := makeClaim()
				if mErr != nil {
					return 0, "", nil, mErr
				}
				cRev, cErr := kv.Create(ctx, kvBucketControlOps, opKVKey, retryRaw)
				if cErr == nil {
					if blocked, bErr := checkLegacyMissingReceiptAfterCreate(cRev, retryTok); blocked {
						return 0, "", nil, bErr
					}
					return cRev, retryTok, nil, nil
				}
				if spi.ErrorCodeOf(cErr) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
					return 0, "", nil, cErr
				}
				continue
			}
			return 0, "", nil, gErr
		}
		var existing storedControlOp
		isLegacyRawPB := len(entry.Value) == 0 || entry.Value[0] != '{'
		if !isLegacyRawPB {
			if uErr := json.Unmarshal(entry.Value, &existing); uErr != nil {
				return 0, "", nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "DecideCard 同 OpKey 历史记录损坏")
			}
		} else if len(entry.Value) > 0 {
			existing = storedControlOp{OpResultPB: entry.Value, State: "PUBLISHED"}
		}

		// R13-P1-04：历史缺回执归属哨兵：跨卡/异参/多卡歧义一律硬拒 IDEMPOTENCY_CONFLICT；唯一同卡同参诚实返 OUTCOME_UNKNOWN！
		if existing.State == "LEGACY_MISSING_RECEIPT" {
			if existing.CardID != "" && existing.CardID == req.GetCardId() &&
				existing.DecideIntentDigest != "" && existing.DecideIntentDigest == reqIntentDigest {
				return 0, "", nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN, "历史已决卡片缺少原控制回执，无法还原首回执")
			}
			return 0, "", nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "DecideCard 同 OpKey 与历史缺回执记录冲突")
		}

		// 第 17 轮前置跨类型冲突判定：对显式 cancel_turn 或历史无类型 CancelTurn 控制记录，
		// 先于一切 kvBucketCards 全桶扫描直接硬返 IDEMPOTENCY_CONFLICT，避免透出无关卡片读错！
		if existing.Kind == "cancel_turn" {
			return 0, "", nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "DecideCard 复用了 CancelTurn 的 OpKey")
		}
		if existing.Kind == "" && len(existing.OpResultPB) > 0 {
			var prevRes nervv1.OpResult
			if proto.Unmarshal(existing.OpResultPB, &prevRes) == nil && isLegacyCancelTurnRecord(&existing, &prevRes, req.GetOpKey()) {
				return 0, "", nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "DecideCard 复用了历史 CancelTurn 的 OpKey")
			}
		}

		// R11-P1-01 + R12-P1-04 + R13-P1-03：兼容一切未达认证版本 3 的历史记录（无条件涵盖 "" / CLAIMED / COMMITTING / PUBLISHED 全状态）：
		// 1. 临时读卡错误立即原错返回，保留原占位与修订不变；
		// 2. 多卡歧义（len>1）或唯一卡与请求不符一律保守返 IDEMPOTENCY_CONFLICT 且绝不改动原控制记录；
		// 3. 严格唯一命中 1 张已决卡且完全匹配请求时，CAS 升级至 PUBLISHED + 版本 3 并复用首回执；
		// 4. 仅当 len==0 且原记录为 CLAIMED/COMMITTING（尚未落卡的旧占位）时，继续走下方正常占位/接管逻辑。
		isLegacyDecideControl := existing.Kind == "" && existing.CardID == "" && existing.DecideIntentDigest == "" &&
			existing.RequestDigest == "" && existing.StopEpoch == 0 && len(existing.OpResultPB) > 0 &&
			(existing.State == "" || existing.State == "PUBLISHED")
		isUnverifiedDecide := existing.Kind == "decide_card" && existing.UniquenessVerifiedVersion < currentDecideUniquenessVersion
		if isLegacyDecideControl || isUnverifiedDecide {
			matched, mErr := b.findAllDecidedCardsForOpKey(ctx, req.GetOpKey())
			if mErr != nil {
				return 0, "", nil, mErr
			}
			if len(matched) > 1 {
				return 0, "", nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "DecideCard 同 OpKey 历史全桶归属不唯一（多卡歧义）")
			}
			if len(matched) == 1 {
				rec := matched[0]
				if rec.Card.GetCardId() != req.GetCardId() || !verifyDecideReplayMatches(rec, req, reqIntentDigest) {
					return 0, "", nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "DecideCard 同 OpKey 与历史控制操作冲突")
				}
				if rec.PendingDispatch != nil {
					var env nervv1.CanonicalEnvelope
					if proto.Unmarshal(rec.PendingDispatch.EnvBytes, &env) == nil {
						if err := b.transport.ControlBus().PublishControl(ctx, rec.PendingDispatch.Subject, &env); err != nil {
							return 0, "", nil, err
						}
					}
				}
				opRes, fErr := b.finalizeDecideCardControlOp(ctx, req.GetOpKey(), req.GetCardId(), reqIntentDigest)
				if fErr != nil {
					return 0, "", nil, fErr
				}
				return 0, "", &nervv1.DecideCardResponse{
					Result:     opRes,
					CardState:  rec.Card.GetState(),
					NewCardRev: rec.Card.GetCardRev(),
				}, nil
			}
			// len(matched) == 0：若原记录已声称 PUBLISHED 或为旧格式控制记录，则 0 匹配属于不一致，保守冲突！
			if isLegacyDecideControl || existing.State == "PUBLISHED" {
				return 0, "", nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "DecideCard 历史已发布控制记录未匹配到唯一已决卡片")
			}
		}

		// R6-P1-01 全局 OpKey 防跨卡/防跨操作冲突：凡类型、目标 card_id 或规范意图摘要不一致，一律立刻硬拒！
		if existing.Kind != "decide_card" ||
			existing.CardID != req.GetCardId() ||
			existing.DecideIntentDigest == "" ||
			existing.DecideIntentDigest != reqIntentDigest {
			return 0, "", nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "DecideCard 同 OpKey 跨卡或决策意图冲突")
		}

		// R13-P1-02：统一使用 isCardDefinitivelyNotFound 区分读卡故障与确定不存在——
		// 凡超时、存储或解码等任何非确定性 NOT_FOUND 错误，一律立即原错返回，严禁接管、换代或删除原占位！
		rec, _, lErr := b.loadCardRecord(ctx, req.GetCardId())
		if lErr != nil && !isCardDefinitivelyNotFound(lErr) {
			return 0, "", nil, lErr
		}

		// 同卡同规范意图：若卡片已非 OPEN，必须同时强验 cardOpKeyMatches(rec.DecideOpKeyPB, req.GetOpKey())（R12-P1-02）！
		if lErr == nil && rec != nil && rec.Card != nil && rec.Card.GetState() != nervv1.CardState_CARD_STATE_OPEN {
			if !cardOpKeyMatches(rec.DecideOpKeyPB, req.GetOpKey()) {
				// R12-P1-02：卡片已被另一个 OpKey 决定，本 OpKey 为竞争败者！
				// 若为非 COMMITTING 或跨进程旧占位，清理自身占位并明确报错；同进程 COMMITTING 留由原调用自然收口清理！
				if existing.State != "PUBLISHED" && (existing.State != "COMMITTING" || existing.OwnerBootID != b.bootID) {
					_ = kv.Delete(ctx, kvBucketControlOps, opKVKey, entry.Revision)
				}
				return 0, "", nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "确认卡 %s 已被其他操作决定: %s", req.GetCardId(), rec.Card.GetState())
			}
			if !verifyDecideReplayMatches(rec, req, reqIntentDigest) {
				return 0, "", nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "DecideCard 同 OpKey 但历史卡片记录缺失意图摘要")
			}
			if rec.PendingDispatch != nil {
				var env nervv1.CanonicalEnvelope
				if proto.Unmarshal(rec.PendingDispatch.EnvBytes, &env) == nil {
					if err := b.transport.ControlBus().PublishControl(ctx, rec.PendingDispatch.Subject, &env); err != nil {
						return 0, "", nil, err
					}
				}
			}
			opRes, fErr := b.finalizeDecideCardControlOp(ctx, req.GetOpKey(), req.GetCardId(), reqIntentDigest)
			if fErr != nil {
				return 0, "", nil, fErr
			}
			return 0, "", &nervv1.DecideCardResponse{
				Result:     opRes,
				CardState:  rec.Card.GetState(),
				NewCardRev: rec.Card.GetCardRev(),
			}, nil
		}

		if existing.State == "PUBLISHED" {
			return 0, "", nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "DecideCard 同 OpKey 已完成但目标卡状态不一致")
		}

		// R13-P1-01：进入 COMMITTING 后，同进程内（OwnerBootID == b.bootID 或未设）严禁降级回 CLAIMED、严禁接管、严禁删除占位！
		// 仅跨进程重启后（OwnerBootID != "" && OwnerBootID != b.bootID，旧进程确定已退出）且明确证实卡未决，才允许接管。
		if existing.State == "COMMITTING" {
			if existing.OwnerBootID != "" && existing.OwnerBootID != b.bootID {
				newTok := uuid.NewString()
				existing.OwnerToken = newTok
				existing.OwnerBootID = b.bootID
				existing.State = "CLAIMED"
				existing.UniquenessVerifiedVersion = currentDecideUniquenessVersion
				existing.ClaimExpiresAtUnixNs = time.Now().Add(stopClaimLeaseTTL).UnixNano()
				if rawTakeover, mErr := json.Marshal(&existing); mErr == nil {
					if newRev, uErr := kv.Update(ctx, kvBucketControlOps, opKVKey, rawTakeover, entry.Revision); uErr == nil {
						return newRev, newTok, nil, nil
					}
				}
			}
			if !time.Now().Before(deadline) {
				return 0, "", nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN, "同键 DecideCard 正在提交中（COMMITTING），结果未知")
			}
			select {
			case <-ctx.Done():
				return 0, "", nil, ctx.Err()
			case <-time.After(15 * time.Millisecond):
			}
			continue
		}

		// CLAIMED 占位在租约过期后允许同卡同规范意图 CAS 换代接管（递增 entry.Revision 使滞后旧持有者在 COMMITTING CAS 栅栏立刻中止）
		if existing.ClaimExpiresAtUnixNs == 0 || time.Now().UnixNano() >= existing.ClaimExpiresAtUnixNs {
			newTok := uuid.NewString()
			existing.OwnerToken = newTok
			existing.OwnerBootID = b.bootID
			existing.State = "CLAIMED"
			existing.UniquenessVerifiedVersion = currentDecideUniquenessVersion
			existing.ClaimExpiresAtUnixNs = time.Now().Add(stopClaimLeaseTTL).UnixNano()
			if rawTakeover, mErr := json.Marshal(&existing); mErr == nil {
				if newRev, uErr := kv.Update(ctx, kvBucketControlOps, opKVKey, rawTakeover, entry.Revision); uErr == nil {
					return newRev, newTok, nil, nil
				}
			}
		}
		if !time.Now().Before(deadline) {
			return 0, "", nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN, "等待同键 DecideCard 占位收敛超时")
		}
		select {
		case <-ctx.Done():
			return 0, "", nil, ctx.Err()
		case <-time.After(15 * time.Millisecond):
		}
	}
}

func (b *appBackend) DecideCard(ctx context.Context, req *nervv1.DecideCardRequest) (*nervv1.DecideCardResponse, error) {
	reqIntentDigest := decideIntentDigest(req)
	// R6-P1-01 + R12-P1-01：先按完整 OpKey 在 kvBucketControlOps 全局原子占位，杜绝同一 OpKey 跨卡决定多张卡片或覆盖回执！
	var claimRev uint64
	var claimOwnerToken string
	var opKVKey string
	cardCommitted := false
	if req.GetOpKey() != nil {
		if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
			return nil, err
		}
		var replayResp *nervv1.DecideCardResponse
		var claimErr error
		claimRev, claimOwnerToken, replayResp, claimErr = b.claimDecideCardOp(ctx, req, reqIntentDigest)
		if claimErr != nil {
			return nil, claimErr
		}
		if replayResp != nil {
			return replayResp, nil
		}
		opKVKey = encodeSafeKVKey(opKeyID(req.GetOpKey()))
		defer func() {
			if !cardCommitted && claimRev > 0 {
				b.cleanupClaimedDecideOp(opKVKey, claimRev, claimOwnerToken)
			}
		}()
	}

	rec, kvRev, err := b.loadCardRecord(ctx, req.GetCardId())
	if err != nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "确认卡 %s 不存在", req.GetCardId())
	}
	card := rec.Card
	// NEW-P0-02 + R6-P1-01：若同一 OpKey 重试已决卡片，先比对规范化意图摘要；
	// 凡不一致或历史升级记录缺失摘要，一律硬返 IDEMPOTENCY_CONFLICT，绝不返回 ACCEPTED 也不重发旧信封！
	if card.GetState() != nervv1.CardState_CARD_STATE_OPEN {
		if req.GetOpKey() != nil && len(rec.DecideOpKeyPB) > 0 {
			var prevKey nervv1.OpKey
			if proto.Unmarshal(rec.DecideOpKeyPB, &prevKey) == nil && opKeyID(&prevKey) == opKeyID(req.GetOpKey()) {
				if !verifyDecideReplayMatches(rec, req, reqIntentDigest) {
					return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "DecideCard 同 OpKey 但决策意图冲突或历史记录无法证明一致")
				}
				if rec.PendingDispatch != nil {
					var env nervv1.CanonicalEnvelope
					if proto.Unmarshal(rec.PendingDispatch.EnvBytes, &env) == nil {
						if pErr := b.transport.ControlBus().PublishControl(ctx, rec.PendingDispatch.Subject, &env); pErr != nil {
							return nil, pErr
						}
					}
				}
				cardCommitted = true
				opRes, fErr := b.finalizeDecideCardControlOp(ctx, req.GetOpKey(), card.GetCardId(), reqIntentDigest)
				if fErr != nil {
					return nil, fErr
				}
				return &nervv1.DecideCardResponse{
					Result:     opRes,
					CardState:  card.GetState(),
					NewCardRev: card.GetCardRev(),
				}, nil
			}
		}
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "确认卡已非 OPEN 状态: %s", card.GetState())
	}
	if req.GetExpectedCardRev() > 0 && card.GetCardRev() != req.GetExpectedCardRev() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "card_rev 冲突")
	}
	if len(req.GetActionDigest()) > 0 && len(card.GetActionDigest()) > 0 && !slices.Equal(req.GetActionDigest(), card.GetActionDigest()) {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "action_digest 不匹配")
	}
	now := time.Now().UTC()
	if card.GetExpiresAt() != nil && now.After(card.GetExpiresAt().AsTime()) {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "确认卡已过期，拒绝审批")
	}
	if len(card.GetOptions()) > 0 {
		optValid := false
		for _, opt := range card.GetOptions() {
			if opt.GetOptionId() == req.GetDecisionOptionId() {
				optValid = true
				break
			}
		}
		if !optValid {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "决策选项 %q 不在卡片允许集合内", req.GetDecisionOptionId())
		}
	}

	caller := b.principalFor(ctx, req.GetOpKey())
	if caller.GetKind() == nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "Agent 主体严禁审批确认卡")
	}
	if !b.cfg.LocalTrustOnly && caller.GetKind() == nervv1.PrincipalKind_PRINCIPAL_KIND_UNSPECIFIED {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "未认证调用方严禁审批确认卡")
	}

	crossOwner := card.GetOwnerId() != "" && caller.GetOwnerId() != "" && caller.GetOwnerId() != card.GetOwnerId()
	proof := req.GetPresenceProof()
	hasProof := proof != nil && proof.GetTier() != nervv1.PresenceTier_PRESENCE_TIER_UNSPECIFIED

	verifyCard := proto.Clone(card).(*nervv1.PendingConfirmationCard)
	escalatePersistent := isPersistentOptionID(req.GetDecisionOptionId())
	for _, opt := range verifyCard.GetOptions() {
		if opt.GetOptionId() == req.GetDecisionOptionId() &&
			(opt.GetRequiresSovereignSignoff() ||
				opt.GetScope() == nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_SESSION ||
				opt.GetScope() == nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_WORKSPACE ||
				opt.GetScope() == nervv1.PermissionOptionScope_PERMISSION_OPTION_SCOPE_PERSISTENT_GLOBAL) {
			escalatePersistent = true
		}
	}
	if escalatePersistent {
		verifyCard.SovereignClass = nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_PERSISTENT_NATIVE_PERMISSION
		if verifyCard.GetRequiredPresence() == nervv1.PresenceTier_PRESENCE_TIER_UNSPECIFIED ||
			verifyCard.GetRequiredPresence() == nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY {
			verifyCard.RequiredPresence = nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND
		}
	}

	requiresCryptoVerify := !b.cfg.LocalTrustOnly || crossOwner || !verifyCard.GetLocalTrustOnly() ||
		verifyCard.GetRequiredPresence() == nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND ||
		verifyCard.GetRequiredPresence() == nervv1.PresenceTier_PRESENCE_TIER_VERIFIED

	verifiedTier := nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY
	if requiresCryptoVerify {
		if crossOwner && verifyCard.GetSovereignClass() != nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_ACCEPT_FEDERATION &&
			verifyCard.GetSovereignClass() != nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_RELAX_GOVERNANCE_OR_CROSS_OWNER {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 越权审批卡片")
		}
		if !hasProof {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "当前卡片要求强物理在场证明（%s），必须提供有效 PresenceProof", verifyCard.GetRequiredPresence())
		}
		if b.policyEngine != nil {
			if err := b.policyEngine.VerifyPresence(verifyCard, proof, now); err != nil {
				return nil, err
			}
		}
		verifiedTier = proof.GetTier()
	} else if hasProof {
		hasCryptoSig := len(proof.GetDeviceSignature()) > 0 || len(proof.GetWebauthnSignature()) > 0
		if hasCryptoSig && b.policyEngine != nil {
			if err := b.policyEngine.VerifyPresence(verifyCard, proof, now); err != nil {
				return nil, err
			}
			verifiedTier = proof.GetTier()
		} else {
			verifiedTier = nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY
		}
	}

	openCardRev := card.GetCardRev()
	card.State = nervv1.CardState_CARD_STATE_DECIDED
	card.CardRev++

	targetNode := rec.TargetNode
	if targetNode == "" {
		b.mu.RLock()
		targetNode = b.cardTargets[card.GetCardId()]
		b.mu.RUnlock()
	}
	if targetNode == "" && card.GetRequestKey() != nil {
		targetNode = card.GetRequestKey().GetNodeId()
	}
	rec.TargetNode = targetNode
	rec.DecideIntentDigest = reqIntentDigest
	rec.DecisionOptionID = req.GetDecisionOptionId()
	rec.DecidedOpenCardRev = openCardRev
	if req.GetOpKey() != nil {
		if kpb, err := proto.Marshal(req.GetOpKey()); err == nil {
			rec.DecideOpKeyPB = kpb
		}
	}
	if targetNode != "" {
		// 对齐 Node Supervisor 确定性派发键（card-dispatch-<cardID>-r<decidedRev>），供 handleCardResultControl 强校验（P1-07）。
		expDispatchKey := &nervv1.OpKey{
			Issuer:      b.cfg.AuthorityID,
			SubjectId:   targetNode,
			TargetScope: "card:" + card.GetCardId(),
			OpId:        fmt.Sprintf("card-dispatch-%s-r%d", card.GetCardId(), card.GetCardRev()),
		}
		if dpb, err := proto.Marshal(expDispatchKey); err == nil {
			rec.ExpectedDispatchOpKeyPB = dpb
		}
	}

	var dispatchSubject string
	var dispatchEnv *nervv1.CanonicalEnvelope
	if targetNode != "" {
		decidedEv := &nervv1.CardDecidedEvent{
			CardId:           card.GetCardId(),
			CardRev:          card.GetCardRev(),
			OpenCardRev:      openCardRev,
			ResourceRev:      card.GetResourceRev(),
			PolicyRev:        card.GetPolicyRev(),
			PairingEpoch:     card.GetPairingEpoch(),
			OwnerId:          card.GetOwnerId(),
			TargetNodeId:     targetNode,
			RequestKey:       card.GetRequestKey(),
			ActionDigest:     card.GetActionDigest(),
			DecisionOptionId: req.GetDecisionOptionId(),
			VerifiedPresence: verifiedTier,
			SignerSubjectId:  caller.GetSubjectId(),
			DecidedAt:        timestamppb.Now(),
			ExpiresAt:        card.GetExpiresAt(),
		}
		rawEv, err := proto.Marshal(decidedEv)
		if err != nil {
			return nil, err
		}
		dispatchEnv = &nervv1.CanonicalEnvelope{
			ProtocolVersion:  gateway.DefaultProtocolVersion,
			RequiredFeatures: spi.RequiredFeaturesFromContext(ctx),
			OpId:             req.GetOpKey().GetOpId(),
			OpKey:            proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
			AuthorityId:      b.cfg.AuthorityID,
			Principal:        caller,
			PayloadType:      payloadTypeCardDecided,
			Payload:          rawEv,
		}
		dispatchSubject = fmt.Sprintf("nerv.ctl.node.%s.card_decided", targetNode)
		rawEnv, err := proto.Marshal(dispatchEnv)
		if err != nil {
			return nil, fmt.Errorf("序列化 card.decided 信封失败: %w", err)
		}
		// NEW-P0-02：将待派发信封与 DECIDED 卡片合并写入同一条 KV 记录，彻底消除双桶部分提交！
		rec.PendingDispatch = &pendingCardDispatch{
			CardID:   card.GetCardId(),
			Subject:  dispatchSubject,
			EnvBytes: rawEnv,
		}
	}

	encodedRec, err := encodeCardRecord(rec)
	if err != nil {
		return nil, err
	}
	// R12-P1-01 + R13-P1-01：写卡片前先经 CAS 将 kvBucketControlOps 从 CLAIMED -> COMMITTING，
	// 强验本请求仍独占 (claimRev, claimOwnerToken) 提交权并绑定当前进程 bootID；失去所有权立即中止，绝不写卡或发信封！
	if req.GetOpKey() != nil && claimRev > 0 {
		commitRaw, mErr := json.Marshal(storedControlOp{
			Kind:                      "decide_card",
			CardID:                    card.GetCardId(),
			DecideIntentDigest:        reqIntentDigest,
			UniquenessVerifiedVersion: currentDecideUniquenessVersion,
			OwnerBootID:               b.bootID,
			State:                     "COMMITTING",
			OwnerToken:                claimOwnerToken,
			ClaimExpiresAtUnixNs:      time.Now().Add(stopClaimLeaseTTL).UnixNano(),
		})
		if mErr != nil {
			return nil, mErr
		}
		newRev, uErr := b.transport.KVStore().Update(ctx, kvBucketControlOps, opKVKey, commitRaw, claimRev)
		if uErr != nil {
			if spi.ErrorCodeOf(uErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
				if curCard, _, lErr := b.loadCardRecord(ctx, card.GetCardId()); lErr == nil && curCard.Card != nil &&
					curCard.Card.GetState() != nervv1.CardState_CARD_STATE_OPEN &&
					cardOpKeyMatches(curCard.DecideOpKeyPB, req.GetOpKey()) &&
					verifyDecideReplayMatches(curCard, req, reqIntentDigest) {
					if opRes, fErr := b.finalizeDecideCardControlOp(ctx, req.GetOpKey(), card.GetCardId(), reqIntentDigest); fErr == nil {
						cardCommitted = true
						return &nervv1.DecideCardResponse{
							Result:     opRes,
							CardState:  curCard.Card.GetState(),
							NewCardRev: curCard.Card.GetCardRev(),
						}, nil
					}
				}
			}
			claimRev = 0 // 已失权，defer 绝不可误删他人占位
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "DecideCard 提交前失去 OpKey 占位所有权: %v", uErr)
		}
		claimRev = newRev
	}
	// Single-Winner 单 KV 原子 CAS：同时提交 DECIDED@N+1 与 PendingDispatch，要么全成要么全败！
	if _, err := b.transport.KVStore().Update(ctx, kvBucketCards, card.GetCardId(), encodedRec, kvRev); err != nil {
		// 第 13 轮 §5 并发一致性：若写卡 CAS 遇 EXPECTED_REV_MISMATCH 且目标卡确已被同一 OpKey 同一意图落盘决定，收敛返回同一 ACCEPTED 回执！
		if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH && req.GetOpKey() != nil {
			if curCard, _, lErr := b.loadCardRecord(ctx, card.GetCardId()); lErr == nil && curCard.Card != nil &&
				curCard.Card.GetState() != nervv1.CardState_CARD_STATE_OPEN &&
				cardOpKeyMatches(curCard.DecideOpKeyPB, req.GetOpKey()) &&
				verifyDecideReplayMatches(curCard, req, reqIntentDigest) {
				opRes, fErr := b.finalizeDecideCardControlOp(ctx, req.GetOpKey(), card.GetCardId(), reqIntentDigest)
				if fErr != nil {
					return nil, fErr
				}
				cardCommitted = true
				return &nervv1.DecideCardResponse{
					Result:     opRes,
					CardState:  curCard.Card.GetState(),
					NewCardRev: curCard.Card.GetCardRev(),
				}, nil
			}
		}
		return nil, err
	}
	cardCommitted = true

	if targetNode != "" && dispatchEnv != nil {
		if err := b.transport.ControlBus().PublishControl(ctx, dispatchSubject, dispatchEnv); err != nil {
			return nil, err
		}
	}

	opRes, err := b.finalizeDecideCardControlOp(ctx, req.GetOpKey(), card.GetCardId(), reqIntentDigest)
	if err != nil {
		return nil, err
	}
	return &nervv1.DecideCardResponse{
		Result:     opRes,
		CardState:  card.GetState(),
		NewCardRev: card.GetCardRev(),
	}, nil
}

func (b *appBackend) GetNativePayload(ctx context.Context, req *nervv1.GetNativePayloadRequest) (*nervv1.GetNativePayloadResponse, error) {
	rec, _, err := b.loadCardRecord(ctx, req.GetCardId())
	if err != nil || rec.Card == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "确认卡 %s 不存在", req.GetCardId())
	}
	card := rec.Card
	b.mu.RLock()
	payload := slices.Clone(b.cardPayloads[req.GetCardId()])
	b.mu.RUnlock()
	return &nervv1.GetNativePayloadResponse{
		PayloadBytes:  payload,
		RequestDigest: card.GetRequestDigest(),
		OptionsDigest: card.GetOptionsDigest(),
		DeliveryMode:  card.GetPayloadDeliveryMode(),
		ExpiresAt:     card.GetExpiresAt(),
	}, nil
}

// ---------------- DiagnosticBackend ----------------

func (b *appBackend) LookupOperation(ctx context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	if res, err := b.collabEngine.Lookup(ctx, key); err == nil && res != nil && res.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
		return res, nil
	}
	if b.rt != nil {
		if res, err := b.rt.Runner.Lookup(ctx, key); err == nil && res != nil && res.GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
			return res, nil
		}
	}
	if _, storedRes, ok, err := b.loadControlOp(ctx, key); err != nil {
		// 存储/解码故障严禁回退 opsFallback 返回旧 ACCEPTED，诚实返 UNKNOWN（无 Receipt）！
		return &nervv1.OpResult{
			Key:       proto.Clone(key).(*nervv1.OpKey),
			Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN,
			ErrorCode: nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
			Reason:    "读取持久化控制操作记录失败",
		}, nil
	} else if ok && storedRes != nil {
		return storedRes, nil
	}
	// R13-P1-04：控制桶缺键时回查 kvBucketCards；读错或存在携带同 OpKey 的历史已决卡均严禁回退 opsFallback，诚实返回 UNKNOWN！
	if matched, mErr := b.findAllDecidedCardsForOpKey(ctx, key); mErr != nil || len(matched) >= 1 {
		return &nervv1.OpResult{
			Key:       proto.Clone(key).(*nervv1.OpKey),
			Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN,
			ErrorCode: nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
			Reason:    "发现历史已决卡片但控制回执缺失（LEGACY_MISSING_RECEIPT）",
		}, nil
	}
	b.mu.RLock()
	res, ok := b.opsFallback[opKeyID(key)]
	b.mu.RUnlock()
	if ok {
		return proto.Clone(res).(*nervv1.OpResult), nil
	}
	return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到操作记录")
}

func (b *appBackend) ExplainAgent(ctx context.Context, agentID string) (*nervv1.AgentExplanation, error) {
	if b.rt != nil {
		return b.rt.Runner.Explain(ctx, agentID)
	}
	var ag nervv1.Agent
	if err := b.getProtoKV(ctx, kvBucketAgents, agentID, &ag); err != nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "Agent %s 不存在", agentID)
	}
	return &nervv1.AgentExplanation{
		AgentId:      ag.GetAgentId(),
		SwarmId:      ag.GetSwarmId(),
		NodeId:       ag.GetNodeId(),
		InstanceId:   ag.GetInstanceId(),
		RunEpoch:     ag.GetRunEpoch(),
		Ownership:    ag.GetOwnership(),
		RuntimeState: ag.GetRuntimeState(),
		Role:         ag.GetRole(),
		TrustTier:    ag.GetTrustTier(),
	}, nil
}

func (b *appBackend) GetCacheMetrics(_ context.Context, _ *nervv1.GetCacheMetricsRequest) (*nervv1.GetCacheMetricsResponse, error) {
	return &nervv1.GetCacheMetricsResponse{}, nil
}

// ---------------- FederationBackend ----------------

func (b *appBackend) Propose(ctx context.Context, req *nervv1.ProposeRequest) (*nervv1.ProposeResponse, error) {
	id := "chg_" + uuid.NewString()[:8]
	digest := sha256.Sum256(req.GetTypedDelta())
	signer := b.principalFor(ctx, req.GetOpKey()).GetSubjectId()
	prop := &nervv1.ProposalChange{
		ChangeId:        id,
		ResourceKind:    req.GetResourceKind(),
		ResourceKey:     req.GetResourceKey(),
		BaseRev:         req.GetBaseRev(),
		TypedDelta:      slices.Clone(req.GetTypedDelta()),
		ChangeDigest:    digest[:],
		GovernanceRev:   1,
		SignerSetRev:    1,
		RequiredSigners: []string{signer},
		State:           nervv1.ProposalState_PROPOSAL_STATE_PROPOSED,
		ExpiresAt:       req.GetExpiresAt(),
		CreatedAt:       timestamppb.Now(),
	}
	if err := b.putProtoKV(ctx, kvBucketProposals, id, prop); err != nil {
		return nil, err
	}
	cardID := "card_prop_" + id
	card := &nervv1.PendingConfirmationCard{
		CardId:        cardID,
		CardRev:       1,
		Kind:          nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF,
		State:         nervv1.CardState_CARD_STATE_OPEN,
		OwnerId:       b.principalFor(ctx, req.GetOpKey()).GetOwnerId(),
		AuthorityId:   b.cfg.AuthorityID,
		AuthorityName: b.cfg.AuthorityName,
		ActionType:    "sign_proposal",
		ActionDigest:  digest[:],
		CreatedAt:     timestamppb.Now(),
	}
	if rawPropCard, err := encodeCardRecord(&storedCardRecord{Card: card}); err == nil {
		_, _ = b.transport.KVStore().Put(ctx, kvBucketCards, cardID, rawPropCard)
		b.appendKVIndex(ctx, kvBucketCards, cardID)
	}
	b.mu.Lock()
	b.proposalKeys[id] = struct{}{}
	b.cardKeys[cardID] = struct{}{}
	b.mu.Unlock()
	return &nervv1.ProposeResponse{
		Result:        b.recordAcceptedOp(req.GetOpKey()),
		Proposal:      prop,
		OpenedCardIds: []string{cardID},
	}, nil
}

func (b *appBackend) SignProposal(ctx context.Context, req *nervv1.SignProposalRequest) (*nervv1.SignProposalResponse, error) {
	var prop nervv1.ProposalChange
	if err := b.getProtoKV(ctx, kvBucketProposals, req.GetChangeId(), &prop); err != nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "提案 %s 不存在", req.GetChangeId())
	}
	signer := b.principalFor(ctx, req.GetOpKey()).GetSubjectId()
	if !slices.Contains(prop.SignedBy, signer) {
		prop.SignedBy = append(prop.SignedBy, signer)
	}
	if len(prop.SignedBy) >= len(prop.RequiredSigners) {
		prop.State = nervv1.ProposalState_PROPOSAL_STATE_COMMITTED
	}
	if err := b.putProtoKV(ctx, kvBucketProposals, prop.GetChangeId(), &prop); err != nil {
		return nil, err
	}
	return &nervv1.SignProposalResponse{Result: b.recordAcceptedOp(req.GetOpKey()), Proposal: &prop}, nil
}

func (b *appBackend) GetProposal(ctx context.Context, req *nervv1.GetProposalRequest) (*nervv1.GetProposalResponse, error) {
	var prop nervv1.ProposalChange
	if err := b.getProtoKV(ctx, kvBucketProposals, req.GetChangeId(), &prop); err != nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "提案 %s 不存在", req.GetChangeId())
	}
	return &nervv1.GetProposalResponse{Proposal: &prop}, nil
}

func (b *appBackend) GrantDelegation(ctx context.Context, req *nervv1.GrantDelegationRequest) (*nervv1.GrantDelegationResponse, error) {
	d := proto.Clone(req.GetDelegation()).(*nervv1.Delegation)
	if d.GetDelegationId() == "" {
		d.DelegationId = "del_" + uuid.NewString()[:8]
	}
	d.DelegationRev++
	if err := b.putProtoKV(ctx, kvBucketDelegations, d.GetDelegationId(), d); err != nil {
		return nil, err
	}
	b.bumpPolicyRev(ctx)
	b.mu.Lock()
	b.delegationKeys[d.GetDelegationId()] = struct{}{}
	b.mu.Unlock()
	return &nervv1.GrantDelegationResponse{Result: b.recordAcceptedOp(req.GetOpKey()), Delegation: d}, nil
}

func (b *appBackend) RevokeDelegation(ctx context.Context, req *nervv1.RevokeDelegationRequest) (*nervv1.RevokeDelegationResponse, error) {
	_ = b.transport.KVStore().Delete(ctx, kvBucketDelegations, req.GetDelegationId(), 0)
	b.bumpPolicyRev(ctx)
	b.mu.Lock()
	delete(b.delegationKeys, req.GetDelegationId())
	b.mu.Unlock()
	return &nervv1.RevokeDelegationResponse{Result: b.recordAcceptedOp(req.GetOpKey())}, nil
}

func (b *appBackend) ListDelegations(ctx context.Context, req *nervv1.ListDelegationsRequest) (*nervv1.ListDelegationsResponse, error) {
	b.mu.RLock()
	keys := make([]string, 0, len(b.delegationKeys))
	for k := range b.delegationKeys {
		keys = append(keys, k)
	}
	b.mu.RUnlock()
	var out []*nervv1.Delegation
	for _, k := range keys {
		var d nervv1.Delegation
		if err := b.getProtoKV(ctx, kvBucketDelegations, k, &d); err == nil {
			if req.GetOwnerId() == "" || d.GetOwnerId() == req.GetOwnerId() {
				out = append(out, &d)
			}
		}
	}
	return &nervv1.ListDelegationsResponse{Delegations: out}, nil
}

func (b *appBackend) RevokePeer(ctx context.Context, req *nervv1.RevokePeerRequest) (*nervv1.RevokePeerResponse, error) {
	var prev nervv1.RevocationStatus
	var nextEpoch uint64 = 1
	if err := b.getProtoKV(ctx, kvBucketRevocations, req.GetPeerOwnerId(), &prev); err == nil {
		nextEpoch = prev.GetAuthEpoch() + 1
	} else if req.GetExpectedAuthEpoch() > 0 {
		nextEpoch = req.GetExpectedAuthEpoch() + 1
	}
	receipt, _ := b.transport.DisconnectPeerSessions(ctx, req.GetPeerOwnerId(), nextEpoch)
	st := &nervv1.RevocationStatus{
		AuthorityId:  b.cfg.AuthorityID,
		PeerOwnerId:  req.GetPeerOwnerId(),
		AuthEpoch:    nextEpoch,
		Phase:        nervv1.RevocationPhase_REVOCATION_PHASE_DENIED,
		AccessClosed: true,
		CommittedAt:  timestamppb.Now(),
	}
	if receipt != nil {
		st.CleanupReceipts = []*nervv1.CleanupPointReceipt{receipt}
		if receipt.GetConfirmed() {
			st.Phase = nervv1.RevocationPhase_REVOCATION_PHASE_LOCAL_CLEANUP_VERIFIED
		}
	}
	if err := b.putProtoKV(ctx, kvBucketRevocations, req.GetPeerOwnerId(), st); err != nil {
		return nil, err
	}
	b.bumpPolicyRev(ctx)
	b.mu.Lock()
	b.revocationKeys[req.GetPeerOwnerId()] = struct{}{}
	b.mu.Unlock()
	return &nervv1.RevokePeerResponse{Result: b.recordAcceptedOp(req.GetOpKey()), Status: st}, nil
}

func (b *appBackend) GetRevocationStatus(ctx context.Context, req *nervv1.GetRevocationStatusRequest) (*nervv1.GetRevocationStatusResponse, error) {
	var st nervv1.RevocationStatus
	if err := b.getProtoKV(ctx, kvBucketRevocations, req.GetPeerOwnerId(), &st); err != nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到撤权记录: %s", req.GetPeerOwnerId())
	}
	return &nervv1.GetRevocationStatusResponse{Status: &st}, nil
}

// ---------------- DraftBackend ----------------

func (b *appBackend) UpdateDraft(ctx context.Context, ownerID string, req *nervv1.UpdateDraftRequest) (*nervv1.DraftState, error) {
	if b.rt != nil {
		return b.rt.Runner.UpdateDraftForOwner(ctx, ownerID, req)
	}
	return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "Hub 角色不承载本地 Agent draft_wait")
}

func loadOwnerProfileBytes(profileName string) ([]byte, error) {
	name := strings.TrimSpace(profileName)
	if name == "" || name == "local" {
		return profile.BuiltinLocalProfileTOML(), nil
	}
	if strings.ContainsAny(name, `/\`) || strings.Contains(name, "..") {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "非法 profile 名称: %q", name)
	}
	home, err := os.UserHomeDir()
	if err == nil && home != "" {
		p := filepath.Join(home, ".config", "nerv", "profiles", name+".toml")
		if raw, readErr := os.ReadFile(p); readErr == nil {
			return raw, nil
		}
	}
	return profile.BuiltinLocalProfileTOML(), nil
}
