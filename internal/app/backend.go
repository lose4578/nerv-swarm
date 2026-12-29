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
	"github.com/nerv-project/nerv/internal/platform/localstore"
	"github.com/nerv-project/nerv/internal/policy"
	"github.com/nerv-project/nerv/internal/policy/profile"
	"github.com/nerv-project/nerv/internal/runtime"
	"github.com/nerv-project/nerv/internal/runtime/supervisor"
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
	kvBucketStreams           = "nerv_streams"
	kvBucketRooms             = "nerv_rooms"
	kvBucketProposals         = "nerv_proposals"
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
	payloadTypeResumeStop    = "nerv.v1.ResumeAfterStopRequest"
	payloadTypeScopeDelivery = "nerv.v1.BoardMessage"

	subjectBroadcastScopeDelivery = "nerv.ctl.broadcast.scope_delivery"
)

type idleScanEntry struct {
	lastSeq   uint64
	hasActive bool
}

// appBackend 在组合根内将 M1/M2/M3（以及 Node/Standalone 侧的 M4）桥接为 M6 网关所需的全部后端接口。
// 在 hub 角色中 rt 恒为 nil，物理上不挂载任何 M4/M5 运行时。
type appBackend struct {
	cfg           CommonFlags
	bootID        string
	transport     *mesh.Transport
	policyEngine  *policy.Engine
	profileLoader *policy.ProfileLoader
	collabEngine  *collab.Engine
	rt            *runtime.Runtime      // 仅 node / standalone 非空；hub 恒为 nil
	mcpProxy      *mcpCapabilityProxy   // 仅 node / standalone 非空；提供 per-agent 能力路径代理
	hubCollab     *hubProxyCollabEngine // 仅 RoleNode 上联 Hub 时非空
	drivers       spi.DriverRegistry    // 仅 node / standalone 非空；hub 恒为 nil
	modelCache    *nodeModelCache       // 仅 node / standalone 非空；5min TTL 模型探测缓存

	mu                sync.RWMutex
	streams           *streaming.Hub
	nodeKeys          map[string]struct{}
	projectKeys       map[string]struct{}
	swarmKeys         map[string]struct{}
	agentKeys         map[string]struct{}
	cardKeys          map[string]struct{}
	cardTargets       map[string]string // card_id -> target_node_id
	cardPayloads      map[string][]byte
	proposalKeys      map[string]struct{}
	delegationKeys    map[string]struct{}
	revocationKeys    map[string]struct{}
	stopEpoch         uint64
	pendingDeliveries map[string]*nervv1.CanonicalEnvelope
	broadcastedSeqs   map[string]struct{}
	revealCleanupRefs map[string][]uint64 // "scopeRef#revealSeq" -> included bodyRef seqs 待游标推进越过 revealSeq 后清理
	streamDelMu       map[string]*sync.Mutex
	cardEffectMu      map[string]*sync.Mutex
	revokePeerMu      map[string]*sync.Mutex
	lastCardDispatch  map[string]time.Time
	idleScanState     map[string]idleScanEntry // 记录周期巡检桶的 (lastScannedSeq, hasActive)，空闲 Hub 零临时消费者
	surfaceHub        *surfaceDetailHub
	peerMTLSStatus    map[string]*peerMTLSObs
	hubVerifyPubKey   []byte
	hubLeafHost       string
	hubNATSUser       string
	hubNATSPass       string
	hubListenURL      string
	listenURL         string
	ensureProjMu      sync.Mutex
	tlsCAProvider     tlsCAPEMProvider
	localDB           *localstore.LocalStateDB
	ctlCancel         context.CancelFunc
	ready             atomic.Bool
}

func (b *appBackend) setListenURL(u string) {
	b.mu.Lock()
	b.listenURL = strings.TrimSpace(u)
	b.mu.Unlock()
}

func (b *appBackend) currentListenURL() string {
	b.mu.RLock()
	u := b.listenURL
	if u == "" {
		u = b.hubListenURL
	}
	b.mu.RUnlock()
	return strings.TrimSpace(u)
}

func (b *appBackend) setLocalStateDB(db *localstore.LocalStateDB) {
	b.mu.Lock()
	b.localDB = db
	b.mu.Unlock()
}

func (b *appBackend) kvStore() spi.KVStore {
	if b.transport == nil {
		return nil
	}
	return b.transport.KVStore()
}

func (b *appBackend) markReady()    { b.ready.Store(true) }
func (b *appBackend) isReady() bool { return b.ready.Load() }

func (b *appBackend) stopControlLoops() {
	b.mu.Lock()
	cancel := b.ctlCancel
	b.ctlCancel = nil
	sHub := b.surfaceHub
	b.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if sHub != nil {
		sHub.Close()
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
	b := &appBackend{
		cfg:               cfg,
		bootID:            uuid.NewString(),
		transport:         tr,
		policyEngine:      pe,
		profileLoader:     pl,
		collabEngine:      ce,
		rt:                rt,
		nodeKeys:          make(map[string]struct{}),
		projectKeys:       make(map[string]struct{}),
		swarmKeys:         make(map[string]struct{}),
		agentKeys:         make(map[string]struct{}),
		cardKeys:          make(map[string]struct{}),
		cardTargets:       make(map[string]string),
		cardPayloads:      make(map[string][]byte),
		proposalKeys:      make(map[string]struct{}),
		delegationKeys:    make(map[string]struct{}),
		revocationKeys:    make(map[string]struct{}),
		pendingDeliveries: make(map[string]*nervv1.CanonicalEnvelope),
		broadcastedSeqs:   make(map[string]struct{}),
		revealCleanupRefs: make(map[string][]uint64),
		streamDelMu:       make(map[string]*sync.Mutex),
		cardEffectMu:      make(map[string]*sync.Mutex),
		revokePeerMu:      make(map[string]*sync.Mutex),
		lastCardDispatch:  make(map[string]time.Time),
		idleScanState:     make(map[string]idleScanEntry),
		surfaceHub:        newSurfaceDetailHub(),
		peerMTLSStatus:    make(map[string]*peerMTLSObs),
	}
	if ce != nil {
		ce.SetAgentDirectory(newAppAgentDirectory(b))
	}
	return b
}

func (b *appBackend) setStreamHub(h *streaming.Hub) {
	b.mu.Lock()
	b.streams = h
	b.mu.Unlock()
	if h != nil {
		preCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		b.seedActiveStopSummaries(preCtx, h)
		cancel()
	}
}

// seedActiveStopSummaries 在网关开放监听前，将持久化中的活跃 STOP 状态同步注入流中枢，
// 确保客户端重连时在 stop_state:SYNC_COMPLETE 之前收到最新活跃停机态。
func (b *appBackend) seedActiveStopSummaries(ctx context.Context, h *streaming.Hub) {
	kv := b.kvStore()
	if kv == nil || h == nil {
		return
	}
	activeEpochs := make(map[string]uint64)
	if keys, err := b.listBucketKeysStrict(ctx, kvBucketPolicyMeta); err == nil {
		for _, k := range keys {
			if !strings.HasPrefix(k, "stop_lock_holder.") {
				continue
			}
			rest := strings.TrimPrefix(k, "stop_lock_holder.")
			dot := strings.IndexByte(rest, '.')
			if dot <= 0 {
				continue
			}
			rawScope, dErr := base64.RawURLEncoding.DecodeString(rest[:dot])
			if dErr != nil || len(rawScope) == 0 {
				continue
			}
			ent, gErr := kv.Get(ctx, kvBucketPolicyMeta, k)
			if gErr != nil || len(ent.Value) != 8 {
				continue
			}
			scopeKey := string(rawScope)
			if ep := binary.BigEndian.Uint64(ent.Value); ep > activeEpochs[scopeKey] {
				activeEpochs[scopeKey] = ep
			}
		}
	}
	b.mu.RLock()
	ldb := b.localDB
	b.mu.RUnlock()
	if ldb != nil && b.cfg.NodeID != "" {
		nodeScope := "node:" + b.cfg.NodeID
		if lst, found, lErr := ldb.GetStopState(ctx, nodeScope); lErr == nil && found && lst.DesiredState == "stopped" && lst.StopEpoch > activeEpochs[nodeScope] {
			activeEpochs[nodeScope] = lst.StopEpoch
		}
	}
	for scopeKey, ep := range activeEpochs {
		if resumedFloor, rErr := readStopResumedEpoch(ctx, kv, scopeKey); rErr == nil && resumedFloor >= ep {
			continue
		}
		b.publishStopScopeSummary(scopeKey, nervv1.StopPhase_STOP_PHASE_STOPPED, ep)
	}
}

func (b *appBackend) notifyPeerRevokedStream(peerID string, authEpoch uint64) {
	if peerID == "" || authEpoch == 0 {
		return
	}
	b.mu.RLock()
	sHub := b.streams
	b.mu.RUnlock()
	if sHub == nil {
		return
	}
	if sHub.AdvanceControlRev("auth_epoch:"+peerID, authEpoch) {
		sHub.InvalidateAll("peer_revoked")
	}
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

	b.replayPendingCardDispatches(loopCtx, true)
	b.replayPendingControlStops(loopCtx, true)
	b.reconcilePendingDecideOps(loopCtx, true)
	b.replayPendingDeliveries(loopCtx)
	b.reconcileAuthorityDeliveries(loopCtx)
	b.reapStaleAndExpiredCards(loopCtx)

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

	// 后台定时补发未成功写入控制流的权威消息广播（含权威日志游标对账）、待发布/过期占位 STOP 与待派发卡片，
	// 并定期收口已过期或目标 Agent 已死亡的僵尸 OPEN 权限卡。
	go func() {
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		reapTicker := time.NewTicker(cardReapInterval)
		defer reapTicker.Stop()
		for {
			select {
			case <-loopCtx.Done():
				return
			case <-ticker.C:
				b.replayPendingDeliveries(loopCtx)
				b.reconcileAuthorityDeliveries(loopCtx)
				b.replayPendingControlStops(loopCtx, false)
				b.reconcilePendingDecideOps(loopCtx, false)
				b.replayPendingCardDispatches(loopCtx, false)
			case <-reapTicker.C:
				b.reapStaleAndExpiredCards(loopCtx)
			}
		}
	}()

	// Hub 侧（rt==nil）监听远端 Node 写回的 nerv_agents KV 与 stop_lock_holder KV，实时向本机 StreamHub 广播 AgentPresence 与 STOPPED 确认。
	if b.rt == nil {
		b.startHubAgentPresenceWatch(loopCtx)
		b.startHubStopLockWatch(loopCtx)
	}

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
	// #307：严禁接纳任何携带 failClosed 哨兵值 (^uint64(0)) 的毒卡污染人类收件箱（防止受管 Agent 永久死锁）！
	const failClosedRev = ^uint64(0)
	if ev.GetResourceRev() == failClosedRev || ev.GetPolicyRev() == failClosedRev || ev.GetPairingEpoch() == failClosedRev {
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
		if _, err := b.kvStore().Update(ctx, kvBucketCards, card.GetCardId(), raw, entry.Revision); err != nil {
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
				continue
			}
			return err
		}
		updated = card
		b.mu.Lock()
		delete(b.lastCardDispatch, updated.GetCardId())
		b.mu.Unlock()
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
	ProposalChangeID        string                          `json:"proposal_change_id,omitempty"`   // B-13：关联的多签提案 ID
	PendingDelegationPB     []byte                          `json:"pending_delegation_pb,omitempty"` // S2-P0-04：待签字生效的委托对象
	PendingNodeUpdatePB     []byte                          `json:"pending_node_update_pb,omitempty"` // S2-P0-04：待签字生效的节点审批请求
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
	entry, err := b.kvStore().Get(ctx, kvBucketCards, cardID)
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
// kvJetStream（R20-P0-01 / R20-P1-01 / P2-01）：统一返回共享 KV 所在的 JetStream 域（联网 LeafNode Worker 下命中 Hub 共享域）。
func (b *appBackend) kvJetStream() jetstream.JetStream {
	if b.transport == nil {
		return nil
	}
	if js := b.transport.KVJetStream(); js != nil {
		return js
	}
	return b.transport.SequencerJetStream()
}

// bucketScanInfo 以纯本地 STREAM.INFO 查询桶状态（零临时消费者、零 LS+/LS- 广播，#269/#270）。
func (b *appBackend) bucketScanInfo(ctx context.Context, bucket string) (lastSeq uint64, empty bool, ok bool) {
	js := b.kvJetStream()
	if js == nil {
		return 0, true, false
	}
	kv, err := js.KeyValue(ctx, bucket)
	if err != nil {
		if errors.Is(err, jetstream.ErrBucketNotFound) || spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
			return 0, true, true
		}
		return 0, false, false
	}
	st, err := kv.Status(ctx)
	if err != nil || st == nil {
		return 0, false, false
	}
	if st.Values() == 0 {
		return 0, true, true
	}
	var seq uint64
	if bSt, isBucket := st.(*jetstream.KeyValueBucketStatus); isBucket && bSt.StreamInfo() != nil {
		seq = bSt.StreamInfo().State.LastSeq
	} else {
		seq = st.Values()
	}
	return seq, false, true
}

func (b *appBackend) shouldSkipIdleScan(ctx context.Context, taskName, bucket string) (uint64, bool) {
	lastSeq, empty, ok := b.bucketScanInfo(ctx, bucket)
	if !ok {
		return 0, false
	}
	if empty {
		b.mu.Lock()
		b.idleScanState[taskName] = idleScanEntry{lastSeq: 0, hasActive: false}
		b.mu.Unlock()
		return 0, true
	}
	b.mu.RLock()
	prev, exists := b.idleScanState[taskName]
	b.mu.RUnlock()
	if exists && !prev.hasActive && prev.lastSeq == lastSeq {
		return lastSeq, true
	}
	return lastSeq, false
}

func (b *appBackend) recordIdleScan(taskName string, lastSeq uint64, hasActive bool) {
	b.mu.Lock()
	b.idleScanState[taskName] = idleScanEntry{lastSeq: lastSeq, hasActive: hasActive}
	b.mu.Unlock()
}

// listBucketKeysStrict 优先直连 JetStream KeyValue.ListKeys 枚举全桶全部真实键，
// #269/#270：调用 ListKeys 前先经 kv.Status 判空（0 键时直接返回，绝不创建临时 Push Consumer 引发 LS+/LS- 风暴）。
func (b *appBackend) listBucketKeysStrict(ctx context.Context, bucket string) ([]string, error) {
	if b.transport == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "transport 未就绪")
	}
	js := b.kvJetStream()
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
	if st, sErr := kv.Status(ctx); sErr == nil && st != nil && st.Values() == 0 {
		return nil, nil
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
	if js := b.kvJetStream(); js != nil {
		if kv, err := js.KeyValue(ctx, bucket); err == nil {
			if st, sErr := kv.Status(ctx); sErr == nil && st != nil && st.Values() == 0 {
				return nil
			}
			if lister, err := kv.ListKeys(ctx); err == nil {
				for k := range lister.Keys() {
					if k != "" && k != "_index" {
						seen[k] = struct{}{}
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
	if b.collabEngine != nil {
		if err := b.collabEngine.EnsureDerivedTasks(ctx); err != nil {
			return fmt.Errorf("回填存量蜂群派生任务失败: %w", err)
		}
	}
	return nil
}

const cardDispatchReplayInterval = 3 * time.Second

// dispatchPendingCardControl 将已决卡片派发至目标节点，并在 3s 内避免重复广播。
func (b *appBackend) dispatchPendingCardControl(ctx context.Context, cardID, subject string, env *nervv1.CanonicalEnvelope, force bool) error {
	if env == nil || subject == "" || b.transport == nil || b.transport.ControlBus() == nil {
		return nil
	}
	now := time.Now()
	b.mu.Lock()
	if !force {
		if last, ok := b.lastCardDispatch[cardID]; ok && now.Sub(last) < cardDispatchReplayInterval {
			b.mu.Unlock()
			return nil
		}
	}
	b.lastCardDispatch[cardID] = now
	b.mu.Unlock()

	if err := b.transport.ControlBus().PublishControl(ctx, subject, env); err != nil {
		b.mu.Lock()
		delete(b.lastCardDispatch, cardID)
		b.mu.Unlock()
		return err
	}
	return nil
}

func (b *appBackend) replayPendingCardDispatches(ctx context.Context, force bool) {
	var lastSeq uint64
	if !force {
		var skip bool
		if lastSeq, skip = b.shouldSkipIdleScan(ctx, "card_dispatches", kvBucketCards); skip {
			return
		}
	} else {
		lastSeq, _, _ = b.bucketScanInfo(ctx, kvBucketCards)
	}
	keys, listErr := b.listBucketKeysStrict(ctx, kvBucketCards)
	hadError := listErr != nil
	seen := make(map[string]struct{})
	b.mu.RLock()
	for k := range b.cardKeys {
		seen[k] = struct{}{}
	}
	b.mu.RUnlock()
	for _, k := range keys {
		seen[k] = struct{}{}
	}
	hasActive := false
	for cardID := range seen {
		rec, _, err := b.loadCardRecord(ctx, cardID)
		if err != nil {
			if !isCardDefinitivelyNotFound(err) {
				hadError = true
			}
			continue
		}
		if rec.Card == nil || rec.Card.GetState() != nervv1.CardState_CARD_STATE_DECIDED || rec.PendingDispatch == nil {
			b.mu.Lock()
			delete(b.lastCardDispatch, cardID)
			b.mu.Unlock()
			continue
		}
		hasActive = true
		var env nervv1.CanonicalEnvelope
		if proto.Unmarshal(rec.PendingDispatch.EnvBytes, &env) != nil {
			continue
		}
		if err := b.dispatchPendingCardControl(ctx, cardID, rec.PendingDispatch.Subject, &env, force); err != nil {
			hadError = true
		}
	}
	b.recordIdleScan("card_dispatches", lastSeq, hasActive || hadError)
}

func (b *appBackend) replayPendingControlStops(ctx context.Context, forceTakeover bool) {
	if b.transport == nil || b.transport.KVStore() == nil || b.transport.ControlBus() == nil {
		return
	}
	var lastSeq uint64
	if !forceTakeover {
		var skip bool
		if lastSeq, skip = b.shouldSkipIdleScan(ctx, "control_stops", kvBucketControlOps); skip {
			return
		}
	} else {
		lastSeq, _, _ = b.bucketScanInfo(ctx, kvBucketControlOps)
	}
	kv := b.transport.KVStore()
	nowNs := time.Now().UnixNano()
	keys, listErr := b.listBucketKeysStrict(ctx, kvBucketControlOps)
	hadError := listErr != nil
	hasActive := false
	for _, k := range keys {
		entry, err := kv.Get(ctx, kvBucketControlOps, k)
		if err != nil {
			if !isCardDefinitivelyNotFound(err) {
				hadError = true
			}
			continue
		}
		if len(entry.Value) == 0 || entry.Value[0] != '{' {
			continue
		}
		var rec storedControlOp
		if json.Unmarshal(entry.Value, &rec) != nil {
			hadError = true
			continue
		}
		if rec.Kind != "" && rec.Kind != "emergency_stop" {
			continue
		}
		switch rec.State {
		case "PENDING_PUBLISH":
			if rec.PublishSubject == "" || len(rec.PublishEnvPB) == 0 {
				continue
			}
			hasActive = true
			if !forceTakeover && rec.ClaimExpiresAtUnixNs > 0 && nowNs < rec.ClaimExpiresAtUnixNs {
				continue
			}
			var env nervv1.CanonicalEnvelope
			if proto.Unmarshal(rec.PublishEnvPB, &env) != nil {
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
			if len(rec.StopRequestPB) == 0 {
				continue
			}
			// 仅恢复本角色签发的过期占位（Worker 不接管 Hub 记录，Hub 不接管 Worker 显式记录）
			if b.rt != nil && rec.IssuedByHub {
				continue
			}
			if b.rt == nil && !rec.IssuedByHub && rec.Kind != "" {
				continue
			}
			hasActive = true
			if !forceTakeover && rec.ClaimExpiresAtUnixNs > 0 && nowNs < rec.ClaimExpiresAtUnixNs {
				continue
			}
			var req nervv1.EmergencyStopRequest
			if proto.Unmarshal(rec.StopRequestPB, &req) != nil {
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
			rec.OwnerBootID = b.bootID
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
	b.recordIdleScan("control_stops", lastSeq, hasActive || hadError)
}

func (b *appBackend) reconcilePendingDecideOps(ctx context.Context, forceClean bool) {
	if b.transport == nil || b.transport.KVStore() == nil {
		return
	}
	var lastSeq uint64
	if !forceClean {
		var skip bool
		if lastSeq, skip = b.shouldSkipIdleScan(ctx, "pending_decide_ops", kvBucketControlOps); skip {
			return
		}
	} else {
		lastSeq, _, _ = b.bucketScanInfo(ctx, kvBucketControlOps)
	}
	kv := b.transport.KVStore()
	keys, listErr := b.listBucketKeysStrict(ctx, kvBucketControlOps)
	hadError := listErr != nil
	hasActive := false
	for _, k := range keys {
		entry, err := kv.Get(ctx, kvBucketControlOps, k)
		if err != nil {
			if !isCardDefinitivelyNotFound(err) {
				hadError = true
			}
			continue
		}
		if len(entry.Value) == 0 || entry.Value[0] != '{' {
			continue
		}
		var rec storedControlOp
		if json.Unmarshal(entry.Value, &rec) != nil {
			hadError = true
			continue
		}
		if rec.Kind != "decide_card" || (rec.State != "CLAIMED" && rec.State != "COMMITTING") || rec.CardID == "" {
			continue
		}
		hasActive = true
		cardRec, _, lErr := b.loadCardRecord(ctx, rec.CardID)
		if lErr != nil {
			if forceClean && rec.OwnerBootID != b.bootID && isCardDefinitivelyNotFound(lErr) {
				_ = kv.Delete(ctx, kvBucketControlOps, k, entry.Revision)
			}
			continue
		}
		if cardRec == nil || cardRec.Card == nil {
			continue
		}
		if cardRec.Card.GetState() != nervv1.CardState_CARD_STATE_OPEN {
			if b.isLocalAuthorityCard(cardRec) && cardRec.Card.GetState() == nervv1.CardState_CARD_STATE_DECIDED {
				continue
			}
			var cardOpKey nervv1.OpKey
			if len(cardRec.DecideOpKeyPB) > 0 && proto.Unmarshal(cardRec.DecideOpKeyPB, &cardOpKey) == nil &&
				encodeSafeKVKey(opKeyID(&cardOpKey)) == k &&
				cardRec.DecideIntentDigest != "" && cardRec.DecideIntentDigest == rec.DecideIntentDigest {
				_, _ = b.finalizeDecideCardControlOp(ctx, &cardOpKey, rec.CardID, rec.DecideIntentDigest)
				continue
			}
			if forceClean && rec.OwnerBootID != b.bootID {
				_ = kv.Delete(ctx, kvBucketControlOps, k, entry.Revision)
			}
			continue
		}
		if forceClean && rec.OwnerBootID != b.bootID {
			_ = kv.Delete(ctx, kvBucketControlOps, k, entry.Revision)
		}
	}
	b.recordIdleScan("pending_decide_ops", lastSeq, hasActive || hadError)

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
	lastSeq, skip := b.shouldSkipIdleScan(ctx, "pending_deliveries", kvBucketPendingDeliveries)
	if skip {
		return
	}
	kv := b.transport.KVStore()
	// #269/#270 + R3-P0-02：JetStream KV Delete 留 tombstone 使 Values() 长期 >= 1，
	// 必须以实际严格枚举到的活跃键数（且无读取错误）判断空闲，彻底消除消息投递后每 100ms 10 消费者的删除标记风暴！
	keys, listErr := b.listBucketKeysStrict(ctx, kvBucketPendingDeliveries)
	if listErr != nil {
		b.recordIdleScan("pending_deliveries", lastSeq, true)
		return
	}
	hadRemaining := false
	for _, k := range keys {
		entry, err := kv.Get(ctx, kvBucketPendingDeliveries, k)
		if err != nil {
			if !isCardDefinitivelyNotFound(err) {
				hadRemaining = true
			}
			continue
		}
		var env nervv1.CanonicalEnvelope
		if err := proto.Unmarshal(entry.Value, &env); err != nil {
			b.clearPendingDelivery(ctx, k)
			continue
		}
		replayOne(k, &env)
		// 若本轮未能成功投递清除，则留待下轮继续重试
		if _, gErr := kv.Get(ctx, kvBucketPendingDeliveries, k); gErr == nil {
			hadRemaining = true
		}
	}
	b.mu.RLock()
	hasMemPending := len(b.pendingDeliveries) > 0
	b.mu.RUnlock()
	// 仅当本轮严格枚举到 0 个活跃键且无错时，才按扫描前的 lastSeq 缓存空闲跳过（消除并发写入漏扫且杜绝 tombstone 消费者风暴）。
	b.recordIdleScan("pending_deliveries", lastSeq, hadRemaining || hasMemPending || len(keys) > 0)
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
		ch := strings.TrimSpace(ev.GetChannel())
		if ch == "" && from != "" && to != "" {
			if canonCh, err := spi.FormatDMChannel(from, to); err == nil {
				ch = canonCh
			}
		}
		if ch == "" {
			ch = strings.TrimSpace(ev.GetSubjectSubpath())
		}
		bm := &nervv1.BoardMessage{
			Ref:              ev.GetRef(),
			ScopeRef:         scopeRef,
			EventUri:         uri,
			Channel:          ch,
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

func (b *appBackend) recordAcceptedOp(key *nervv1.OpKey) *nervv1.OpResult {
	return b.buildAcceptedOp(key)
}

const (
	stopClaimLeaseTTL              = 2 * time.Second
	controlOpClaimLeaseTTL         = 2 * time.Second
	currentDecideUniquenessVersion = uint32(3)
)

type storedControlOp struct {
	Kind                      string   `json:"kind,omitempty"`
	CardID                    string   `json:"card_id,omitempty"`
	AgentID                   string   `json:"agent_id,omitempty"`
	DecideIntentDigest        string   `json:"decide_intent_digest,omitempty"`
	UniquenessVerifiedVersion uint32   `json:"uniqueness_verified_version,omitempty"`
	OwnerBootID               string   `json:"owner_boot_id,omitempty"`
	OpResultPB                []byte   `json:"op_result_pb,omitempty"`
	RequestDigest             string   `json:"request_digest,omitempty"`
	StopResponsePB            []byte   `json:"stop_response_pb,omitempty"`
	IssuedByHub               bool     `json:"issued_by_hub,omitempty"`
	StartAgentRespPB          []byte   `json:"start_agent_resp_pb,omitempty"`
	ControlAgentRespPB        []byte   `json:"control_agent_resp_pb,omitempty"`
	ResumeRespPB              []byte   `json:"resume_resp_pb,omitempty"`
	ProposeRespPB             []byte   `json:"propose_resp_pb,omitempty"`
	SignProposalRespPB        []byte   `json:"sign_proposal_resp_pb,omitempty"`
	GrantDelegationRespPB     []byte   `json:"grant_delegation_resp_pb,omitempty"`
	RevokeDelegationRespPB    []byte   `json:"revoke_delegation_resp_pb,omitempty"`
	RevokePeerRespPB          []byte   `json:"revoke_peer_resp_pb,omitempty"`
	UpdateNodeStateRespPB     []byte   `json:"update_node_state_resp_pb,omitempty"`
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

// claimControlOp 为控制面写操作提供统一 OpKey 幂等占位与重放查询：
// 首次调用写入 CLAIMED；同键已 PUBLISHED 且参数一致直接返回缓存记录；跨类型或改参直接返回 IDEMPOTENCY_CONFLICT。
func (b *appBackend) claimControlOp(ctx context.Context, kind string, key *nervv1.OpKey, reqDigest string) (opKVKey string, claimRev uint64, cached *storedControlOp, err error) {
	if key == nil || b.kvStore() == nil {
		return "", 0, nil, nil
	}
	if err := spi.ValidateOpKey(key); err != nil {
		return "", 0, nil, err
	}
	kv := b.kvStore()
	opKVKey = encodeSafeKVKey(opKeyID(key))
	makeClaim := func() ([]byte, error) {
		return json.Marshal(storedControlOp{
			Kind:                 kind,
			RequestDigest:        reqDigest,
			State:                "CLAIMED",
			OwnerToken:           uuid.NewString(),
			OwnerBootID:          b.bootID,
			ClaimExpiresAtUnixNs: time.Now().Add(controlOpClaimLeaseTTL).UnixNano(),
		})
	}
	claimRaw, mErr := makeClaim()
	if mErr != nil {
		return "", 0, nil, mErr
	}
	rev, cErr := kv.Create(ctx, kvBucketControlOps, opKVKey, claimRaw)
	if cErr == nil {
		return opKVKey, rev, nil, nil
	}
	if spi.ErrorCodeOf(cErr) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
		return "", 0, nil, cErr
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		entry, gErr := kv.Get(ctx, kvBucketControlOps, opKVKey)
		if gErr != nil {
			if spi.ErrorCodeOf(gErr) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND && time.Now().Before(deadline) {
				if rev2, cErr2 := kv.Create(ctx, kvBucketControlOps, opKVKey, claimRaw); cErr2 == nil {
					return opKVKey, rev2, nil, nil
				} else if spi.ErrorCodeOf(cErr2) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
					return "", 0, nil, cErr2
				}
				continue
			}
			return "", 0, nil, gErr
		}
		var existing storedControlOp
		if uErr := json.Unmarshal(entry.Value, &existing); uErr != nil {
			return "", 0, nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "%s 控制记录损坏", kind)
		}
		if existing.Kind != "" && existing.Kind != kind {
			return "", 0, nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "%s 复用了其他类型的 OpKey (%s)", kind, existing.Kind)
		}
		if existing.RequestDigest != "" && existing.RequestDigest != reqDigest {
			return "", 0, nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "%s 同 OpKey 参数冲突", kind)
		}
		if existing.State == "PUBLISHED" {
			return opKVKey, entry.Revision, &existing, nil
		}
		if existing.ClaimExpiresAtUnixNs == 0 || time.Now().UnixNano() >= existing.ClaimExpiresAtUnixNs {
			takeRaw, mErr := makeClaim()
			if mErr != nil {
				return "", 0, nil, mErr
			}
			if newRev, uErr := kv.Update(ctx, kvBucketControlOps, opKVKey, takeRaw, entry.Revision); uErr == nil {
				return opKVKey, newRev, nil, nil
			}
		}
		if !time.Now().Before(deadline) {
			return "", 0, nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN, "等待同键 %s 并发执行超时", kind)
		}
		select {
		case <-ctx.Done():
			return "", 0, nil, ctx.Err()
		case <-time.After(15 * time.Millisecond):
		}
	}
}

func (b *appBackend) commitControlOp(ctx context.Context, opKVKey string, claimRev uint64, rec storedControlOp) error {
	kv := b.kvStore()
	if opKVKey == "" || kv == nil {
		return nil
	}
	rec.State = "PUBLISHED"
	rec.ClaimExpiresAtUnixNs = 0
	raw, err := json.Marshal(&rec)
	if err != nil {
		return err
	}
	if claimRev > 0 {
		if _, err := kv.Update(ctx, kvBucketControlOps, opKVKey, raw, claimRev); err != nil {
			return fmt.Errorf("持久化控制回执(%s)失败: %w", rec.Kind, err)
		}
		return nil
	}
	if _, err := kv.Put(ctx, kvBucketControlOps, opKVKey, raw); err != nil {
		return fmt.Errorf("持久化控制回执(%s)失败: %w", rec.Kind, err)
	}
	return nil
}

func (b *appBackend) releaseControlOp(opKVKey string, claimRev uint64) {
	kv := b.kvStore()
	if opKVKey == "" || claimRev == 0 || kv == nil {
		return
	}
	cleanCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	_ = kv.Delete(cleanCtx, kvBucketControlOps, opKVKey, claimRev)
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
	if b.kvStore() == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪，无法持久化控制操作回执")
	}
	if _, err := b.kvStore().Put(ctx, kvBucketControlOps, encodeSafeKVKey(opKeyID(key)), raw); err != nil {
		return fmt.Errorf("持久化控制操作回执失败: %w", err)
	}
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

// stopScopeKey 生成与 Node 侧 localstore.TriggerStopAtomic 1:1 对齐的规范作用域键（S1-P1-02）。
func stopScopeKey(nodeID, swarmID, agentID, fallbackNodeID string) string {
	switch {
	case strings.TrimSpace(agentID) != "":
		return "agent:" + strings.TrimSpace(agentID)
	case strings.TrimSpace(swarmID) != "":
		return "swarm:" + strings.TrimSpace(swarmID)
	case strings.TrimSpace(nodeID) != "":
		return "node:" + strings.TrimSpace(nodeID)
	case strings.TrimSpace(fallbackNodeID) != "":
		return "node:" + strings.TrimSpace(fallbackNodeID)
	default:
		return "global"
	}
}

func stopEpochKVKey(scopeKey string) string {
	if strings.TrimSpace(scopeKey) == "" || scopeKey == "global" {
		return "stop_epoch"
	}
	return "stop_epoch." + encodeSafeKVKey(scopeKey)
}

// currentStopEpochForScope 读取指定作用域最新持久化 stop_epoch（与 Node 分作用域锁代次保持 1:1 一致）。
func (b *appBackend) currentStopEpochForScope(ctx context.Context, scopeKey string) uint64 {
	if b.transport == nil || b.transport.KVStore() == nil {
		return 0
	}
	entry, err := b.transport.KVStore().Get(ctx, kvBucketPolicyMeta, stopEpochKVKey(scopeKey))
	if err != nil || len(entry.Value) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(entry.Value)
}

// nextStopEpochForScope 通过 KVStore 乐观 CAS 按作用域单调递增持久化 stop_epoch（跨重启绝不回退至 1，且与 Node per-scope 锁代次严格对齐）。
func (b *appBackend) nextStopEpochForScope(ctx context.Context, scopeKey string) (uint64, error) {
	if b.transport == nil || b.transport.KVStore() == nil {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪，无法分配持久化 stop_epoch")
	}
	kv := b.transport.KVStore()
	k := stopEpochKVKey(scopeKey)
	for attempt := 0; attempt < 16; attempt++ {
		entry, err := kv.Get(ctx, kvBucketPolicyMeta, k)
		if err != nil {
			if spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				return 0, fmt.Errorf("读取持久化 stop_epoch(%s) 失败: %w", scopeKey, err)
			}
			var buf [8]byte
			binary.BigEndian.PutUint64(buf[:], 1)
			if _, cErr := kv.Create(ctx, kvBucketPolicyMeta, k, buf[:]); cErr == nil {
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
		if _, uErr := kv.Update(ctx, kvBucketPolicyMeta, k, buf[:], entry.Revision); uErr == nil {
			return next, nil
		}
	}
	return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "分配持久化 stop_epoch(%s) CAS 冲突超限", scopeKey)
}

func (b *appBackend) nextStopEpoch(ctx context.Context) (uint64, error) {
	return b.nextStopEpochForScope(ctx, "global")
}

func stopRequestDigest(req *nervv1.EmergencyStopRequest) string {
	allOwned := "0"
	if req.GetAllOwnedNodes() {
		allOwned = "1"
	}
	sum := sha256.Sum256([]byte(req.GetNodeId() + "\x00" + req.GetSwarmId() + "\x00" + req.GetAgentId() + "\x00" + req.GetReason() + "\x00" + allOwned))
	return hex.EncodeToString(sum[:])
}

func stopResumedEpochKVKey(scopeKey string) string {
	return "stop_resumed_epoch." + encodeSafeKVKey(scopeKey)
}

func stopLockHolderKVPrefix(scopeKey string) string {
	return "stop_lock_holder." + encodeSafeKVKey(scopeKey) + "."
}

func stopLockHolderKVKey(scopeKey, nodeID string) string {
	return stopLockHolderKVPrefix(scopeKey) + encodeSafeKVKey(nodeID)
}

// recordStopLockHolderEpoch（S2-P0-01 / P1-05）：持锁登记持久存储 8 字节大端 stop_epoch（CAS 单调推进），按代次严格隔离！
func recordStopLockHolderEpoch(ctx context.Context, kv spi.KVStore, scopeKey, nodeID string, stopEpoch uint64) error {
	if kv == nil || scopeKey == "" || nodeID == "" || stopEpoch == 0 {
		return nil
	}
	k := stopLockHolderKVKey(scopeKey, nodeID)
	for attempt := 0; attempt < 8; attempt++ {
		entry, err := kv.Get(ctx, kvBucketPolicyMeta, k)
		if err != nil {
			if spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				return err
			}
			var buf [8]byte
			binary.BigEndian.PutUint64(buf[:], stopEpoch)
			if _, cErr := kv.Create(ctx, kvBucketPolicyMeta, k, buf[:]); cErr == nil {
				return nil
			} else if spi.ErrorCodeOf(cErr) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
				return cErr
			}
			continue
		}
		var cur uint64
		if len(entry.Value) == 8 {
			cur = binary.BigEndian.Uint64(entry.Value)
		}
		if cur >= stopEpoch {
			return nil
		}
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], stopEpoch)
		if _, uErr := kv.Update(ctx, kvBucketPolicyMeta, k, buf[:], entry.Revision); uErr == nil {
			return nil
		} else if spi.ErrorCodeOf(uErr) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
			return uErr
		}
	}
	return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "登记持锁节点 %s(%s) CAS 冲突超限", nodeID, scopeKey)
}

// deleteStopLockHolderIfLeq 仅清理持锁代次 <= maxEpoch（或无代次旧格式）的持锁登记，防止误删更新代次！
func deleteStopLockHolderIfLeq(ctx context.Context, kv spi.KVStore, scopeKey, nodeID string, maxEpoch uint64) {
	if kv == nil || scopeKey == "" || nodeID == "" {
		return
	}
	k := stopLockHolderKVKey(scopeKey, nodeID)
	entry, err := kv.Get(ctx, kvBucketPolicyMeta, k)
	if err != nil {
		return
	}
	if maxEpoch > 0 && len(entry.Value) == 8 {
		if holderEpoch := binary.BigEndian.Uint64(entry.Value); holderEpoch > maxEpoch {
			return
		}
	}
	_ = kv.Delete(ctx, kvBucketPolicyMeta, k, entry.Revision)
}

func (b *appBackend) cleanupStopLockHoldersLeq(ctx context.Context, scopeKey string, maxEpoch uint64) {
	if b.transport == nil || b.transport.KVStore() == nil || maxEpoch == 0 {
		return
	}
	keys, err := b.listBucketKeysStrict(ctx, kvBucketPolicyMeta)
	if err != nil {
		return
	}
	kv := b.transport.KVStore()
	prefix := stopLockHolderKVPrefix(scopeKey)
	for _, k := range keys {
		if !strings.HasPrefix(k, prefix) {
			continue
		}
		entry, gErr := kv.Get(ctx, kvBucketPolicyMeta, k)
		if gErr != nil {
			continue
		}
		if len(entry.Value) == 8 && binary.BigEndian.Uint64(entry.Value) > maxEpoch {
			continue
		}
		_ = kv.Delete(ctx, kvBucketPolicyMeta, k, entry.Revision)
	}
}

func readStopResumedEpoch(ctx context.Context, kv spi.KVStore, scopeKey string) (uint64, error) {
	if kv == nil || scopeKey == "" {
		return 0, nil
	}
	entry, err := kv.Get(ctx, kvBucketPolicyMeta, stopResumedEpochKVKey(scopeKey))
	if err != nil {
		if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
			return 0, nil
		}
		return 0, err
	}
	if len(entry.Value) != 8 {
		return 0, nil
	}
	return binary.BigEndian.Uint64(entry.Value), nil
}

func (b *appBackend) recordStopResumedEpoch(ctx context.Context, scopeKey string, epoch uint64) error {
	kv := b.kvStore()
	if epoch == 0 || kv == nil {
		return nil
	}
	return recordStopResumedEpochKV(ctx, kv, scopeKey, epoch)
}

func recordStopResumedEpochKV(ctx context.Context, kv spi.KVStore, scopeKey string, epoch uint64) error {
	if epoch == 0 || kv == nil || scopeKey == "" {
		return nil
	}
	k := stopResumedEpochKVKey(scopeKey)
	for attempt := 0; attempt < 16; attempt++ {
		entry, err := kv.Get(ctx, kvBucketPolicyMeta, k)
		if err != nil {
			if spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				return err
			}
			var buf [8]byte
			binary.BigEndian.PutUint64(buf[:], epoch)
			if _, cErr := kv.Create(ctx, kvBucketPolicyMeta, k, buf[:]); cErr == nil {
				return nil
			} else if spi.ErrorCodeOf(cErr) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
				return cErr
			}
			continue
		}
		var cur uint64
		if len(entry.Value) == 8 {
			cur = binary.BigEndian.Uint64(entry.Value)
		}
		if cur >= epoch {
			return nil
		}
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], epoch)
		if _, uErr := kv.Update(ctx, kvBucketPolicyMeta, k, buf[:], entry.Revision); uErr == nil {
			return nil
		} else if spi.ErrorCodeOf(uErr) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
			return uErr
		}
	}
	return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "持久化 stop_resumed_epoch(%s) CAS 冲突超限", scopeKey)
}

func (b *appBackend) stopLockHoldersForScope(ctx context.Context, scopeKey string, minEpoch uint64) ([]string, error) {
	keys, err := b.listBucketKeysStrict(ctx, kvBucketPolicyMeta)
	if err != nil {
		return nil, err
	}
	kv := b.transport.KVStore()
	resumedFloor, _ := readStopResumedEpoch(ctx, kv, scopeKey)
	prefix := stopLockHolderKVPrefix(scopeKey)
	var out []string
	for _, k := range keys {
		if !strings.HasPrefix(k, prefix) {
			continue
		}
		rawNode, dErr := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(k, prefix))
		if dErr != nil || len(rawNode) == 0 {
			continue
		}
		if kv != nil {
			entry, gErr := kv.Get(ctx, kvBucketPolicyMeta, k)
			if gErr != nil {
				if spi.ErrorCodeOf(gErr) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
					continue
				}
				return nil, gErr
			}
			if len(entry.Value) == 8 {
				holderEpoch := binary.BigEndian.Uint64(entry.Value)
				// 跳过并自动清理已过期/陈旧代次的持锁登记，彻底杜绝跨代残留污染下一代恢复！
				if (minEpoch > 0 && holderEpoch < minEpoch) || (resumedFloor > 0 && holderEpoch <= resumedFloor) {
					_ = kv.Delete(ctx, kvBucketPolicyMeta, k, entry.Revision)
					continue
				}
			}
		}
		out = append(out, string(rawNode))
	}
	slices.Sort(out)
	return out, nil
}

// bumpPolicyRevStrict 通过单键 KVStore 乐观 CAS 单调递增权威 policy_rev（初值 1，首次递增至 2）。
func (b *appBackend) bumpPolicyRevStrict(ctx context.Context) (uint64, error) {
	kv := b.kvStore()
	if kv == nil {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪，无法递增 policy_rev")
	}
	for attempt := 0; attempt < 16; attempt++ {
		entry, err := kv.Get(ctx, kvBucketPolicyMeta, "policy_rev")
		if err != nil {
			if spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				return 0, fmt.Errorf("读取 policy_rev 失败: %w", err)
			}
			var buf [8]byte
			binary.BigEndian.PutUint64(buf[:], 2)
			if _, cErr := kv.Create(ctx, kvBucketPolicyMeta, "policy_rev", buf[:]); cErr == nil {
				return 2, nil
			} else if spi.ErrorCodeOf(cErr) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
				return 0, fmt.Errorf("初始化 policy_rev 失败: %w", cErr)
			}
			continue
		}
		if len(entry.Value) != 8 {
			return 0, fmt.Errorf("policy_rev 记录格式损坏(len=%d)", len(entry.Value))
		}
		next := binary.BigEndian.Uint64(entry.Value) + 1
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], next)
		if _, uErr := kv.Update(ctx, kvBucketPolicyMeta, "policy_rev", buf[:], entry.Revision); uErr == nil {
			return next, nil
		} else if spi.ErrorCodeOf(uErr) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
			return 0, fmt.Errorf("递增 policy_rev 失败: %w", uErr)
		}
	}
	return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "递增 policy_rev CAS 冲突超限")
}

func (b *appBackend) bumpPolicyRev(ctx context.Context) {
	_, _ = b.bumpPolicyRevStrict(ctx)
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
	seen := make(map[string]struct{})
	b.mu.RLock()
	for k := range b.nodeKeys {
		seen[k] = struct{}{}
	}
	b.mu.RUnlock()
	for _, k := range b.listBucketKeys(ctx, kvBucketNodes) {
		seen[k] = struct{}{}
	}
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	slices.Sort(keys)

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
	t0 := time.Now()
	if err := b.transport.SendBeacon(ctx, bc); err != nil {
		return nil, err
	}
	rttMs := uint32(max(int64(1), time.Since(t0).Milliseconds()))
	relayRegion := ""
	if strings.TrimSpace(b.cfg.Socks5ProxyURL) != "" {
		relayRegion = "socks5"
	}
	kv := b.transport.KVStore()
	var saved *nervv1.Node
	updated := false
	// R2-P0-03：心跳更新节点记录必须经乐观 CAS 循环且仅合并心跳字段，
	// 严禁无条件 Put 覆写并发审批刚刚落盘的 ACTIVE@2 / billing_payer / resource_owner！
	for attempt := 0; attempt < 16; attempt++ {
		entry, err := kv.Get(ctx, kvBucketNodes, bc.GetNodeId())
		if err != nil {
			if spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				return nil, err
			}
			n := &nervv1.Node{
				NodeId:          bc.GetNodeId(),
				OwnerId:         b.principalFor(ctx, req.GetOpKey()).GetOwnerId(),
				Track:           nervv1.NodeTrack_NODE_TRACK_USER_OWNED,
				State:           nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_PENDING,
				NodeStateEpoch:  1,
				LocalTrustOnly:  b.cfg.LocalTrustOnly,
				Beacon:          proto.Clone(bc).(*nervv1.NodeBeacon),
				DirectLatencyMs: rttMs,
				RelayRegion:     relayRegion,
				Online:          true,
				UpdatedAt:       timestamppb.Now(),
			}
			raw, mErr := proto.Marshal(n)
			if mErr != nil {
				return nil, mErr
			}
			if _, cErr := kv.Create(ctx, kvBucketNodes, bc.GetNodeId(), raw); cErr != nil {
				if spi.ErrorCodeOf(cErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
					continue
				}
				return nil, cErr
			}
			saved = n
			updated = true
			break
		}
		n := &nervv1.Node{}
		if uErr := proto.Unmarshal(entry.Value, n); uErr != nil {
			return nil, uErr
		}
		n.Beacon = proto.Clone(bc).(*nervv1.NodeBeacon)
		n.DirectLatencyMs = rttMs
		if relayRegion != "" {
			n.RelayRegion = relayRegion
		}
		n.Online = true
		n.UpdatedAt = timestamppb.Now()
		raw, mErr := proto.Marshal(n)
		if mErr != nil {
			return nil, mErr
		}
		if _, uErr := kv.Update(ctx, kvBucketNodes, bc.GetNodeId(), raw, entry.Revision); uErr != nil {
			if spi.ErrorCodeOf(uErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
				continue
			}
			return nil, uErr
		}
		saved = n
		updated = true
		break
	}
	if !updated {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "心跳更新节点 %s CAS 冲突超限", bc.GetNodeId())
	}
	b.appendKVIndex(ctx, kvBucketNodes, bc.GetNodeId())
	b.mu.Lock()
	b.nodeKeys[bc.GetNodeId()] = struct{}{}
	b.mu.Unlock()
	return &nervv1.ReportNodeBeaconResponse{Result: b.recordAcceptedOp(req.GetOpKey()), Node: saved}, nil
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
				resp := &nervv1.WatchNodeBeaconsResponse{
					Node: &nervv1.Node{
						NodeId:    bc.GetNodeId(),
						Beacon:    bc,
						Online:    true,
						UpdatedAt: timestamppb.Now(),
					},
				}
				select {
				case out <- resp:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return out, nil
}

func updateNodeStateRequestDigest(req *nervv1.UpdateNodeStateRequest) string {
	swarms := slices.Clone(req.GetAllowedSwarms())
	slices.Sort(swarms)
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%d\x00%d\x00%s\x00%s\x00%s",
		req.GetNodeId(), req.GetTargetState(), req.GetExpectedNodeStateEpoch(),
		strings.Join(swarms, ","), req.GetResourceOwner(), req.GetBillingPayer())))
	return hex.EncodeToString(sum[:])
}

func (b *appBackend) UpdateNodeState(ctx context.Context, req *nervv1.UpdateNodeStateRequest) (*nervv1.UpdateNodeStateResponse, error) {
	kv := b.kvStore()
	if kv == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪")
	}
	reqDigest := updateNodeStateRequestDigest(req)
	opKVKey, claimRev, existingOp, cErr := b.claimControlOp(ctx, "update_node_state", req.GetOpKey(), reqDigest)
	if cErr != nil {
		return nil, cErr
	}
	if existingOp != nil && len(existingOp.UpdateNodeStateRespPB) > 0 {
		var cached nervv1.UpdateNodeStateResponse
		if proto.Unmarshal(existingOp.UpdateNodeStateRespPB, &cached) == nil {
			return &cached, nil
		}
	}
	committed := false
	defer func() {
		if !committed {
			b.releaseControlOp(opKVKey, claimRev)
		}
	}()

	var n nervv1.Node
	if err := b.getProtoKV(ctx, kvBucketNodes, req.GetNodeId(), &n); err != nil {
		if isCardDefinitivelyNotFound(err) {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "节点 %s 不存在", req.GetNodeId())
		}
		return nil, err
	}
	if req.GetExpectedNodeStateEpoch() > 0 && n.GetNodeStateEpoch() != req.GetExpectedNodeStateEpoch() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "node_state_epoch 冲突")
	}

	// 首次批准 PENDING->ACTIVE 或变更节点计费/归属关系必须经人类主权确认卡签字生效。
	needsSignoffForNode := func(cur *nervv1.Node) bool {
		return (cur.GetState() == nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_PENDING &&
			req.GetTargetState() == nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE) ||
			(req.GetResourceOwner() != "" && req.GetResourceOwner() != cur.GetResourceOwner()) ||
			(req.GetBillingPayer() != "" && req.GetBillingPayer() != cur.GetBillingPayer())
	}
	if needsSignoffForNode(&n) {
		cardID := "card_node_" + uuid.NewString()[:8]
		caller := b.principalFor(ctx, req.GetOpKey())
		frozenReq := proto.Clone(req).(*nervv1.UpdateNodeStateRequest)
		if frozenReq.GetExpectedNodeStateEpoch() == 0 {
			frozenReq.ExpectedNodeStateEpoch = n.GetNodeStateEpoch()
		}
		rawReq, err := proto.Marshal(frozenReq)
		if err != nil {
			return nil, err
		}
		nonce := make([]byte, 16)
		_, _ = rand.Read(nonce)
		expires := time.Now().UTC().Add(15 * time.Minute)
		digest, err := spi.ComputeActionDigest("approve_node", rawReq, n.GetNodeStateEpoch(), 1, nonce, expires.UnixNano())
		if err != nil {
			return nil, err
		}
		shortCode := strings.ToUpper(hex.EncodeToString(nonce[:2]) + "-" + hex.EncodeToString(nonce[2:4]))
		reqPresence := nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND
		if b.cfg.LocalTrustOnly {
			reqPresence = nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY
		}
		rendered := []*nervv1.RenderedParamLine{
			{Label: "node_id", NewValue: n.GetNodeId(), Critical: true},
			{Label: "state", OldValue: n.GetState().String(), NewValue: req.GetTargetState().String(), Critical: true},
			{Label: "node_state_epoch", OldValue: fmt.Sprintf("%d", n.GetNodeStateEpoch()), NewValue: fmt.Sprintf("%d", n.GetNodeStateEpoch()+1)},
		}
		if req.GetBillingPayer() != "" {
			rendered = append(rendered, &nervv1.RenderedParamLine{Label: "billing_payer", OldValue: n.GetBillingPayer(), NewValue: req.GetBillingPayer(), Critical: true})
		}
		if req.GetResourceOwner() != "" {
			rendered = append(rendered, &nervv1.RenderedParamLine{Label: "resource_owner", OldValue: n.GetResourceOwner(), NewValue: req.GetResourceOwner(), Critical: true})
		}
		if len(req.GetAllowedSwarms()) > 0 {
			rendered = append(rendered, &nervv1.RenderedParamLine{Label: "allowed_swarms", OldValue: strings.Join(n.GetAllowedSwarms(), ", "), NewValue: strings.Join(req.GetAllowedSwarms(), ", "), Critical: true})
		}
		card := &nervv1.PendingConfirmationCard{
			CardId:           cardID,
			CardRev:          1,
			Kind:             nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF,
			State:            nervv1.CardState_CARD_STATE_OPEN,
			OwnerId:          caller.GetOwnerId(),
			AuthorityId:      b.cfg.AuthorityID,
			AuthorityName:    b.cfg.AuthorityName,
			ShortCode:        shortCode,
			ActionType:       "approve_node",
			SovereignClass:   nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_APPROVE_NODE,
			ActionDigest:     digest,
			ResourceRev:      n.GetNodeStateEpoch(),
			PolicyRev:        1,
			Nonce:            nonce,
			RequiredPresence: reqPresence,
			LocalTrustOnly:   b.cfg.LocalTrustOnly,
			RequiredSigners:  []string{caller.GetOwnerId()},
			RenderedParams:   rendered,
			Options: []*nervv1.PermissionOption{
				{OptionId: "approve", Label: "批准节点变更"},
				{OptionId: "reject", Label: "拒绝节点变更"},
			},
			ExpiresAt: timestamppb.New(expires),
			CreatedAt: timestamppb.Now(),
		}
		rawCard, err := encodeCardRecord(&storedCardRecord{Card: card, PendingNodeUpdatePB: rawReq})
		if err != nil {
			return nil, err
		}
		if _, err := kv.Create(ctx, kvBucketCards, cardID, rawCard); err != nil {
			return nil, err
		}
		b.appendKVIndex(ctx, kvBucketCards, cardID)
		b.mu.Lock()
		b.cardKeys[cardID] = struct{}{}
		hub := b.streams
		b.mu.Unlock()
		if hub != nil {
			hub.PublishInboxUpdate(&nervv1.InboxItem{ItemId: "item_" + cardID, Kind: card.GetKind(), Card: card, UpdatedAt: card.GetCreatedAt()})
		}
		opRes := b.buildAcceptedOp(req.GetOpKey())
		resp := &nervv1.UpdateNodeStateResponse{Result: opRes, Node: &n, PendingCardId: cardID}
		opPB, _ := proto.Marshal(opRes)
		respPB, _ := proto.Marshal(resp)
		if err := b.commitControlOp(ctx, opKVKey, claimRev, storedControlOp{
			Kind:                  "update_node_state",
			CardID:                cardID,
			RequestDigest:         reqDigest,
			OpResultPB:            opPB,
			UpdateNodeStateRespPB: respPB,
		}); err != nil {
			return nil, err
		}
		committed = true
		return resp, nil
	}

	var updatedNode *nervv1.Node
	for attempt := 0; attempt < 16; attempt++ {
		nEntry, gErr := kv.Get(ctx, kvBucketNodes, req.GetNodeId())
		if gErr != nil {
			if spi.ErrorCodeOf(gErr) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "节点 %s 不存在", req.GetNodeId())
			}
			return nil, gErr
		}
		cur := &nervv1.Node{}
		if uErr := proto.Unmarshal(nEntry.Value, cur); uErr != nil {
			return nil, uErr
		}
		if req.GetExpectedNodeStateEpoch() > 0 && cur.GetNodeStateEpoch() != req.GetExpectedNodeStateEpoch() {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "node_state_epoch 冲突 (expected=%d, current=%d)", req.GetExpectedNodeStateEpoch(), cur.GetNodeStateEpoch())
		}
		if needsSignoffForNode(cur) {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "节点 %s 状态已并发变更，当前修改需走主权审批卡流程", req.GetNodeId())
		}
		cur.State = req.GetTargetState()
		cur.NodeStateEpoch++
		if len(req.GetAllowedSwarms()) > 0 {
			cur.AllowedSwarms = slices.Clone(req.GetAllowedSwarms())
		}
		if req.GetResourceOwner() != "" {
			cur.ResourceOwner = req.GetResourceOwner()
		}
		if req.GetBillingPayer() != "" {
			cur.BillingPayer = req.GetBillingPayer()
		}
		cur.UpdatedAt = timestamppb.Now()
		rawNode, mErr := proto.Marshal(cur)
		if mErr != nil {
			return nil, mErr
		}
		if _, uErr := kv.Update(ctx, kvBucketNodes, cur.GetNodeId(), rawNode, nEntry.Revision); uErr != nil {
			if spi.ErrorCodeOf(uErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
				continue
			}
			return nil, uErr
		}
		updatedNode = cur
		break
	}
	if updatedNode == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "更新节点 %s 状态 CAS 冲突超限", req.GetNodeId())
	}
	opRes := b.buildAcceptedOp(req.GetOpKey())
	resp := &nervv1.UpdateNodeStateResponse{Result: opRes, Node: updatedNode}
	opPB, _ := proto.Marshal(opRes)
	respPB, _ := proto.Marshal(resp)
	if err := b.commitControlOp(ctx, opKVKey, claimRev, storedControlOp{
		Kind:                  "update_node_state",
		RequestDigest:         reqDigest,
		OpResultPB:            opPB,
		UpdateNodeStateRespPB: respPB,
	}); err != nil {
		return nil, err
	}
	committed = true
	return resp, nil
}

func (b *appBackend) GetTopology(ctx context.Context, _ *nervv1.GetTopologyRequest) (*nervv1.GetTopologyResponse, error) {
	return b.buildTopology(ctx)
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
	b.appendKVIndex(ctx, kvBucketProjects, id)
	b.mu.Lock()
	b.projectKeys[id] = struct{}{}
	b.mu.Unlock()
	return &nervv1.CreateProjectResponse{Result: b.recordAcceptedOp(req.GetOpKey()), Project: p}, nil
}

func (b *appBackend) ListProjects(ctx context.Context, _ *nervv1.ListProjectsRequest) (*nervv1.ListProjectsResponse, error) {
	seen := make(map[string]struct{})
	b.mu.RLock()
	for k := range b.projectKeys {
		seen[k] = struct{}{}
	}
	b.mu.RUnlock()
	for _, k := range b.listBucketKeys(ctx, kvBucketProjects) {
		seen[k] = struct{}{}
	}
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	var out []*nervv1.Project
	for _, k := range keys {
		var p nervv1.Project
		if err := b.getProtoKV(ctx, kvBucketProjects, k, &p); err == nil {
			out = append(out, &p)
		}
	}
	return &nervv1.ListProjectsResponse{Projects: out}, nil
}

// loadProjectNames 汇总全部已持久化 Project 的 project_id -> name 映射，供 Swarm 标题补全复用。
func (b *appBackend) loadProjectNames(ctx context.Context) map[string]string {
	resp, err := b.ListProjects(ctx, &nervv1.ListProjectsRequest{})
	if err != nil || resp == nil {
		return nil
	}
	names := make(map[string]string, len(resp.GetProjects()))
	for _, p := range resp.GetProjects() {
		if id := strings.TrimSpace(p.GetProjectId()); id != "" {
			if name := strings.TrimSpace(p.GetName()); name != "" {
				names[id] = name
			}
		}
	}
	return names
}

// resolveProjectName 按 project_id 读取单个 Project 的人类可读名称。
func (b *appBackend) resolveProjectName(ctx context.Context, projectID string) string {
	pid := strings.TrimSpace(projectID)
	if pid == "" {
		return ""
	}
	var p nervv1.Project
	if err := b.getProtoKV(ctx, kvBucketProjects, pid, &p); err == nil {
		return strings.TrimSpace(p.GetName())
	}
	return ""
}

// hydrateSwarmBriefTitle 确保 Swarm 在 brief.Title 为空且关联项目已有名称时优先回填 project.Name，
// 避免前端因标题留空回落裸显 swarm_xxxx。
func hydrateSwarmBriefTitle(sw *nervv1.Swarm, projectNames map[string]string) {
	if sw == nil {
		return
	}
	if sw.GetBrief() != nil && strings.TrimSpace(sw.GetBrief().GetTitle()) != "" {
		return
	}
	projName := strings.TrimSpace(projectNames[strings.TrimSpace(sw.GetProjectId())])
	if projName == "" {
		return
	}
	if sw.Brief == nil {
		sw.Brief = &nervv1.SwarmBrief{
			SwarmId:       sw.GetSwarmId(),
			Rev:           1,
			GovernanceRev: sw.GetGovernanceRev(),
			SignerSetRev:  sw.GetSignerSetRev(),
		}
	}
	sw.Brief.Title = projName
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
	briefTitle := strings.TrimSpace(req.GetInitialBriefTitle())
	if briefTitle == "" {
		briefTitle = b.resolveProjectName(ctx, req.GetProjectId())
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
			Title:         briefTitle,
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
	// G-13：当浏览器无法本地构造 HandoffSnapshot 时，按 source_agent_id 从服务端已登记 Agent 派生交接快照。
	handoff := req.GetHandoff()
	var srcWorkDir, srcEffort string
	if handoff == nil && strings.TrimSpace(req.GetSourceAgentId()) != "" {
		if b.rt != nil && b.rt.Runner != nil {
			if rec, gErr := b.rt.Runner.GetAgent(ctx, req.GetSourceAgentId()); gErr == nil && rec != nil {
				srcWorkDir = strings.TrimSpace(rec.WorkDir)
				srcEffort = strings.TrimSpace(rec.Effort)
			}
			if exported, hErr := b.rt.Runner.ExportHandoff(ctx, req.GetSourceAgentId(), ""); hErr == nil {
				handoff = exported
			}
		}
		if handoff == nil {
			var src nervv1.Agent
			if gErr := b.getProtoKV(ctx, kvBucketAgents, req.GetSourceAgentId(), &src); gErr == nil {
				tokens := src.GetDisplayMeta().GetTokens()
				if srcWorkDir == "" {
					srcWorkDir = strings.TrimSpace(tokens["work_dir"])
				}
				if srcEffort == "" {
					srcEffort = strings.TrimSpace(tokens["effort"])
				}
				handoff = &nervv1.HandoffSnapshot{
					SchemaVersion:    "nerv.handoff/v1",
					HandoffId:        "ho_" + uuid.NewString()[:8],
					CreatedAt:        timestamppb.Now(),
					SourceAgentId:    src.GetAgentId(),
					Role:             src.GetRole(),
					PromptMode:       src.GetPromptMode(),
					BaselineRev:      src.GetBaselineRev(),
					Harness:          src.GetHarness(),
					Model:            src.GetModel(),
					NodeId:           src.GetNodeId(),
					TrustTier:        src.GetTrustTier(),
					WorkspaceBinding: src.GetWorkspaceBinding(),
				}
			}
		}
	}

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

	caller := b.principalFor(ctx, req.GetOpKey())
	attachReq := ExternalCoordinatorRequest{
		OwnerID:   caller.GetOwnerId(),
		ProjectID: req.GetProjectId(),
		SwarmID:   swResp.GetSwarm().GetSwarmId(),
		AgentName: "coordinator",
		NodeID:    b.cfg.NodeID,
		WorkDir:   srcWorkDir,
		Effort:    srcEffort,
	}
	if handoff != nil {
		if handoff.GetHarness() != "" {
			attachReq.Harness = handoff.GetHarness()
		}
		if handoff.GetModel() != "" {
			attachReq.Model = handoff.GetModel()
		}
		if handoff.GetNodeId() != "" {
			attachReq.NodeID = handoff.GetNodeId()
		}
		if handoff.GetWorkspaceBinding() != nil {
			attachReq.Workspace = handoff.GetWorkspaceBinding()
		}
	}

	sess, err := b.AttachExternalCoordinator(ctx, attachReq)
	if err != nil {
		return nil, err
	}
	linkNote := "已原地登记为外部宿主 Coordinator（external_host=true，无托管 holder 进程）；请经 MCP 能力通道或 Web Console 交互"
	if sess.ConsoleURL != "" {
		linkNote += "：" + sess.ConsoleURL
	}

	return &nervv1.PromoteSessionResponse{
		Result:                swResp.GetResult(),
		Swarm:                 swResp.GetSwarm(),
		Coordinator:           sess.Coordinator,
		OriginalSessionLinked: false,
		LinkNote:              linkNote,
	}, nil
}

func (b *appBackend) ControlAgent(ctx context.Context, req *nervv1.ControlAgentRequest) (*nervv1.ControlAgentResponse, error) {
	caller := b.principalFor(ctx, req.GetOpKey())
	inLocalRunner := false
	if b.rt != nil && b.rt.Runner != nil {
		if _, err := b.rt.Runner.GetAgent(ctx, req.GetAgentId()); err == nil {
			inLocalRunner = true
		}
	}
	if !inLocalRunner && b.kvStore() != nil {
		var kvAg nervv1.Agent
		if gErr := b.getProtoKV(ctx, kvBucketAgents, req.GetAgentId(), &kvAg); gErr == nil && isExternalHostAgent(&kvAg) {
			return b.controlExternalHostAgent(ctx, caller, req, &kvAg)
		}
	}
	if b.rt != nil && b.rt.Runner != nil {
		localTarget := inLocalRunner
		if !localTarget {
			localTarget = true
			var kvAg nervv1.Agent
			if gErr := b.getProtoKV(ctx, kvBucketAgents, req.GetAgentId(), &kvAg); gErr == nil &&
				kvAg.GetNodeId() != "" && kvAg.GetNodeId() != b.cfg.NodeID {
				localTarget = false
			}
		}
		if localTarget {
			res, ag, err := execLocalControlAgent(ctx, b.cfg, b.rt, b.mcpProxy, caller, req)
			if err != nil {
				return nil, err
			}
			synced, err := b.syncControlledAgentProjection(ctx, req.GetAction(), res, ag, req.GetAgentId())
			if err != nil {
				return nil, err
			}
			return &nervv1.ControlAgentResponse{Result: res, Agent: synced}, nil
		}
	}
	return b.dispatchRemoteControlAgent(ctx, caller, req)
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

// publishStopScopeSummary 按规范化 scopeKey 向本机 L1 streamHub 推送权威控制态。
func (b *appBackend) publishStopScopeSummary(scopeKey string, phase nervv1.StopPhase, stopEpoch uint64) {
	if strings.TrimSpace(scopeKey) == "" || stopEpoch == 0 {
		return
	}
	var nid, sid, aid string
	switch {
	case strings.HasPrefix(scopeKey, "node:"):
		nid = strings.TrimPrefix(scopeKey, "node:")
	case strings.HasPrefix(scopeKey, "swarm:"):
		sid = strings.TrimPrefix(scopeKey, "swarm:")
	case strings.HasPrefix(scopeKey, "agent:"):
		aid = strings.TrimPrefix(scopeKey, "agent:")
	}
	b.publishStopControlSummary(nid, sid, aid, phase, stopEpoch)
}

// publishStopControlSummary 在 STOP / Resume 落盘后经 L1 WatchMeshSummary 实时推送控制状态与代次。
func (b *appBackend) publishStopControlSummary(nodeID, swarmID, agentID string, phase nervv1.StopPhase, stopEpoch uint64) {
	b.mu.RLock()
	hub := b.streams
	b.mu.RUnlock()
	if hub == nil {
		return
	}
	fallbackNode := ""
	if b.rt != nil {
		fallbackNode = b.cfg.NodeID
	}
	scopeKey := stopScopeKey(nodeID, swarmID, agentID, fallbackNode)
	phaseTag := ""
	switch phase {
	case nervv1.StopPhase_STOP_PHASE_STOPPED:
		phaseTag = "STOPPED"
	case nervv1.StopPhase_STOP_PHASE_PARTIAL:
		phaseTag = "PARTIAL"
	case nervv1.StopPhase_STOP_PHASE_STOP_REQUESTED:
		phaseTag = "STOP_REQUESTED"
	case nervv1.StopPhase_STOP_PHASE_RUNNING:
		phaseTag = "RUNNING"
	default:
		return
	}
	evNode := nodeID
	if evNode == "" && b.rt != nil {
		evNode = b.cfg.NodeID
	}
	hub.PublishSummary(&nervv1.MeshSummaryEvent{
		NodeId:      evNode,
		SwarmId:     swarmID,
		StatusBadge: fmt.Sprintf("stop_state:%s:%s:%d", phaseTag, scopeKey, stopEpoch),
		EmittedAt:   timestamppb.Now(),
	})
}

func formatStopControlOpReason(kind, scopeKey string, epoch uint64, detail string) string {
	prefix := fmt.Sprintf("control_op:%s:%s@%d", kind, scopeKey, epoch)
	if strings.TrimSpace(detail) == "" {
		return prefix
	}
	if strings.HasPrefix(detail, "control_op:") {
		return detail
	}
	return prefix + "|" + detail
}

// normalizeLocalStopTargets 保证 Node/Standalone 急停回执 targets 与实际落锁作用域严格一致。
func normalizeLocalStopTargets(req *nervv1.EmergencyStopRequest, localNodeID string, resp *nervv1.EmergencyStopResponse) {
	if resp == nil {
		return
	}
	scopeKind := "node"
	scopeID := localNodeID
	switch {
	case req.GetAgentId() != "":
		scopeKind = "agent"
		scopeID = req.GetAgentId()
	case req.GetSwarmId() != "":
		scopeKind = "swarm"
		scopeID = req.GetSwarmId()
	case req.GetNodeId() != "":
		scopeKind = "node"
		scopeID = req.GetNodeId()
	}
	var details []string
	for _, t := range resp.GetTargets() {
		if t.GetTargetId() != "" {
			details = append(details, fmt.Sprintf("%s=%s", t.GetTargetId(), t.GetPhase()))
		}
	}
	detailStr := "本机已落盘持久化 STOP 锁"
	if len(details) > 0 {
		detailStr = "本机已落盘 STOP 锁 (" + strings.Join(details, ", ") + ")"
	}
	resp.Targets = []*nervv1.StopTargetOutcome{{
		TargetId:   scopeID,
		TargetKind: scopeKind,
		StopEpoch:  resp.GetStopEpoch(),
		Phase:      resp.GetOverallPhase(),
		Detail:     detailStr,
	}}
}

func (b *appBackend) EmergencyStop(ctx context.Context, req *nervv1.EmergencyStopRequest) (*nervv1.EmergencyStopResponse, error) {
	if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
		return nil, err
	}
	if (req.GetNodeId() != "" && strings.TrimSpace(req.GetNodeId()) == "") ||
		(req.GetSwarmId() != "" && strings.TrimSpace(req.GetSwarmId()) == "") ||
		(req.GetAgentId() != "" && strings.TrimSpace(req.GetAgentId()) == "") {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "EmergencyStop 的 node_id/swarm_id/agent_id 不可为空白字符串")
	}
	req = proto.Clone(req).(*nervv1.EmergencyStopRequest)
	req.NodeId = strings.TrimSpace(req.GetNodeId())
	req.SwarmId = strings.TrimSpace(req.GetSwarmId())
	req.AgentId = strings.TrimSpace(req.GetAgentId())
	targetCount := 0
	if req.GetAllOwnedNodes() {
		targetCount++
	}
	if req.GetNodeId() != "" {
		targetCount++
	}
	if req.GetSwarmId() != "" {
		targetCount++
	}
	if req.GetAgentId() != "" {
		targetCount++
	}
	if targetCount != 1 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF,
			"EmergencyStop 中 all_owned_nodes、node_id、swarm_id、agent_id 必须且仅能指定其中一项 (got=%d)", targetCount)
	}
	// 在线 Worker Node 仅能直办本机目标；跨节点/全局 STOP 必须经由 Hub 发起。
	if b.rt != nil {
		if req.GetNodeId() != "" && req.GetNodeId() != b.cfg.NodeID {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE,
				"当前节点 %q 无法直接对远端节点 %q 执行本地 EmergencyStop，请通过 Hub 发起定向停止", b.cfg.NodeID, req.GetNodeId())
		}
		if strings.TrimSpace(b.cfg.HubNATSURL) != "" {
			if req.GetAllOwnedNodes() {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE,
					"Worker Node %q 无法直接执行全局 all_owned_nodes EmergencyStop，请通过 Hub 发起", b.cfg.NodeID)
			}
			if req.GetSwarmId() != "" {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE,
					"Worker Node %q 无法直接执行跨节点 Swarm(%s) EmergencyStop，请通过 Hub 发起广播停止", b.cfg.NodeID, req.GetSwarmId())
			}
			if req.GetAgentId() != "" {
				if b.rt.Runner == nil {
					return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE,
						"Worker Node %q 未就绪本地 Runner，无法直接停止 Agent %s", b.cfg.NodeID, req.GetAgentId())
				}
				if _, gErr := b.rt.Runner.GetAgent(ctx, req.GetAgentId()); gErr != nil {
					return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE,
						"Worker Node %q 本地未托管 Agent %s，请通过 Hub 发起", b.cfg.NodeID, req.GetAgentId())
				}
			}
		}
	}
	kv := b.kvStore()
	if kv == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪，无法执行持久化 EmergencyStop")
	}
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

	makeClaim := func() ([]byte, error) {
		return json.Marshal(storedControlOp{
			Kind:                 "emergency_stop",
			RequestDigest:        reqDigest,
			IssuedByHub:          b.rt == nil,
			State:                "CLAIMED",
			OwnerToken:           uuid.NewString(),
			OwnerBootID:          b.bootID,
			ClaimExpiresAtUnixNs: time.Now().Add(stopClaimLeaseTTL).UnixNano(),
			StopRequestPB:        reqPB,
			CallerPrincipalPB:    callerPB,
			RequiredFeatures:     reqFeatures,
		})
	}
	claimRaw, err := makeClaim()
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

	deadline := time.Now().Add(5 * time.Second)
	for {
		entry, gErr := kv.Get(ctx, kvBucketControlOps, opKVKey)
		if gErr != nil {
			if spi.ErrorCodeOf(gErr) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND && time.Now().Before(deadline) {
				newClaimRaw, mErr := makeClaim()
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
			if err := b.terminateExternalBridgedAgentsForStop(ctx, req, caller); err != nil {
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
			if rec.ClaimExpiresAtUnixNs == 0 || time.Now().UnixNano() >= rec.ClaimExpiresAtUnixNs || rec.OwnerBootID != b.bootID {
				rec.OwnerToken = uuid.NewString()
				rec.OwnerBootID = b.bootID
				rec.ClaimExpiresAtUnixNs = time.Now().Add(stopClaimLeaseTTL).UnixNano()
				if len(rec.StopRequestPB) == 0 {
					rec.StopRequestPB = reqPB
				}
				if len(rec.CallerPrincipalPB) == 0 {
					rec.CallerPrincipalPB = callerPB
				}
				if takeoverRaw, mErr := json.Marshal(&rec); mErr == nil {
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
	b.releaseControlOp(opKVKey, claimRev)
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
	kv := b.kvStore()
	fallbackNode := ""
	if b.rt != nil {
		fallbackNode = b.cfg.NodeID
	}
	scopeKey := stopScopeKey(req.GetNodeId(), req.GetSwarmId(), req.GetAgentId(), fallbackNode)
	epoch := existingEpoch

	buildEnv := func(ep uint64, targetNode string) (*nervv1.EmergencyStopIssuedEvent, *nervv1.CanonicalEnvelope, error) {
		ev := &nervv1.EmergencyStopIssuedEvent{
			StopEpoch:     ep,
			TargetNodeId:  targetNode,
			TargetSwarmId: req.GetSwarmId(),
			TargetAgentId: req.GetAgentId(),
			IssuedBy:      caller.GetSubjectId(),
			Reason:        req.GetReason(),
			IssuedAt:      timestamppb.Now(),
		}
		rawEv, err := proto.Marshal(ev)
		if err != nil {
			return nil, nil, err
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
		return ev, env, nil
	}

	// 1. Node / Standalone 本地急停：直接写入本地 SQLite STOP 锁并通知 L1 流。
	if b.rt != nil {
		if req.GetNodeId() != "" && req.GetNodeId() != b.cfg.NodeID {
			b.cleanupClaimedStop(opKVKey, claimRev)
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE,
				"当前节点 %q 拒绝执行指向远端节点 %q 的本地 STOP", b.cfg.NodeID, req.GetNodeId())
		}
		if epoch == 0 {
			var err error
			epoch, err = b.nextStopEpochForScope(ctx, scopeKey)
			if err != nil {
				b.cleanupClaimedStop(opKVKey, claimRev)
				return nil, err
			}
		}
		targetNode := req.GetNodeId()
		if req.GetAllOwnedNodes() {
			targetNode = b.cfg.NodeID
		}
		ev, _, err := buildEnv(epoch, targetNode)
		if err != nil {
			b.cleanupClaimedStop(opKVKey, claimRev)
			return nil, err
		}
		resp, err := b.rt.Supervisor.HandleEmergencyStopWithOpKey(ctx, req.GetOpKey(), ev)
		if err != nil {
			b.cleanupClaimedStop(opKVKey, claimRev)
			return nil, err
		}
		if resp.GetResult() == nil {
			resp.Result = b.buildAcceptedOp(req.GetOpKey())
		} else {
			resp.Result = proto.Clone(resp.GetResult()).(*nervv1.OpResult)
			resp.Result.Key = proto.Clone(req.GetOpKey()).(*nervv1.OpKey)
		}
		normalizeLocalStopTargets(req, b.cfg.NodeID, resp)
		resp.Result.Reason = formatStopControlOpReason("emergency_stop", scopeKey, resp.GetStopEpoch(), resp.Result.GetReason())
		if err := b.terminateExternalBridgedAgentsForStop(ctx, req, caller); err != nil {
			b.cleanupClaimedStop(opKVKey, claimRev)
			return nil, err
		}
		b.publishStopControlSummary(req.GetNodeId(), req.GetSwarmId(), req.GetAgentId(), resp.GetOverallPhase(), resp.GetStopEpoch())
		b.cancelAutoTasksForEmergencyStop(ctx, req, []string{b.cfg.NodeID})

		opPB, _ := proto.Marshal(resp.GetResult())
		spb, _ := proto.Marshal(resp)
		if err := b.commitControlOp(ctx, opKVKey, claimRev, storedControlOp{
			Kind:           "emergency_stop",
			OpResultPB:     opPB,
			RequestDigest:  reqDigest,
			StopResponsePB: spb,
			StopEpoch:      resp.GetStopEpoch(),
		}); err != nil {
			return nil, err
		}
		return resp, nil
	}

	// 2. Hub 全局 all_owned_nodes：按 caller.OwnerId 过滤自有节点并逐节点分配独立 stop_epoch 定向投递。
	if req.GetAllOwnedNodes() {
		ownerID := caller.GetOwnerId()
		ownedSet := make(map[string]struct{})
		nodeKeys, err := b.listBucketKeysStrict(ctx, kvBucketNodes)
		if err != nil {
			b.cleanupClaimedStop(opKVKey, claimRev)
			return nil, fmt.Errorf("枚举节点桶失败: %w", err)
		}
		for _, nid := range nodeKeys {
			var n nervv1.Node
			if gErr := b.getProtoKV(ctx, kvBucketNodes, nid, &n); gErr != nil {
				if isCardDefinitivelyNotFound(gErr) {
					continue
				}
				b.cleanupClaimedStop(opKVKey, claimRev)
				return nil, fmt.Errorf("读取节点 %s 失败: %w", nid, gErr)
			}
			if ownerID == "" || n.GetOwnerId() == ownerID {
				if n.GetNodeId() != "" {
					ownedSet[n.GetNodeId()] = struct{}{}
				} else {
					ownedSet[nid] = struct{}{}
				}
			}
		}
		agentKeys, err := b.listBucketKeysStrict(ctx, kvBucketAgents)
		if err != nil {
			b.cleanupClaimedStop(opKVKey, claimRev)
			return nil, fmt.Errorf("枚举 Agent 桶失败: %w", err)
		}
		for _, aid := range agentKeys {
			var ag nervv1.Agent
			if gErr := b.getProtoKV(ctx, kvBucketAgents, aid, &ag); gErr != nil {
				if isCardDefinitivelyNotFound(gErr) {
					continue
				}
				b.cleanupClaimedStop(opKVKey, claimRev)
				return nil, fmt.Errorf("读取 Agent %s 失败: %w", aid, gErr)
			}
			if ag.GetNodeId() != "" && ag.GetNodeId() != b.cfg.NodeID && (ownerID == "" || ag.GetOwnerId() == ownerID) {
				ownedSet[ag.GetNodeId()] = struct{}{}
			}
		}
		ownedNodes := make([]string, 0, len(ownedSet))
		for nid := range ownedSet {
			ownedNodes = append(ownedNodes, nid)
		}
		slices.Sort(ownedNodes)

		if len(ownedNodes) == 0 {
			opRes := &nervv1.OpResult{
				Key:       proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
				Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN,
				ErrorCode: nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
				Reason:    "no_owned_nodes_found: 未解析到任何已登记自有节点，拒绝谎报已停机",
			}
			resp := &nervv1.EmergencyStopResponse{
				Result:       opRes,
				OverallPhase: nervv1.StopPhase_STOP_PHASE_UNKNOWN,
			}
			opPB, _ := proto.Marshal(opRes)
			spb, _ := proto.Marshal(resp)
			if err := b.commitControlOp(ctx, opKVKey, claimRev, storedControlOp{
				Kind:           "emergency_stop",
				OpResultPB:     opPB,
				RequestDigest:  reqDigest,
				StopResponsePB: spb,
				IssuedByHub:    true,
			}); err != nil {
				return nil, err
			}
			return resp, nil
		}

		var outcomes []*nervv1.StopTargetOutcome
		var targetIDs []string
		var maxEpoch uint64
		succeeded, failed := 0, 0
		for _, nid := range ownedNodes {
			nodeEpoch, eErr := b.nextStopEpochForScope(ctx, "node:"+nid)
			if eErr != nil {
				failed++
				outcomes = append(outcomes, &nervv1.StopTargetOutcome{
					TargetId:   nid,
					TargetKind: "node",
					Phase:      nervv1.StopPhase_STOP_PHASE_UNKNOWN,
					Detail:     "分配节点 stop_epoch 失败: " + eErr.Error(),
				})
				continue
			}
			if nodeEpoch > maxEpoch {
				maxEpoch = nodeEpoch
			}
			targetIDs = append(targetIDs, fmt.Sprintf("%s@%d", nid, nodeEpoch))
			_, perEnv, err := buildEnv(nodeEpoch, nid)
			if err != nil {
				failed++
				continue
			}
			perEnv.OpId = req.GetOpKey().GetOpId() + ":" + nid
			subj := fmt.Sprintf("nerv.ctl.node.%s.emergency_stop", nid)
			phase := nervv1.StopPhase_STOP_PHASE_STOP_REQUESTED
			detail := fmt.Sprintf("已定向投递至自有节点 (stop_epoch=%d)", nodeEpoch)
			if pErr := b.transport.ControlBus().PublishControl(ctx, subj, perEnv); pErr != nil {
				phase = nervv1.StopPhase_STOP_PHASE_UNKNOWN
				detail = "定向投递失败: " + pErr.Error()
				failed++
			} else {
				succeeded++
				b.publishStopControlSummary(nid, "", "", phase, nodeEpoch)
			}
			outcomes = append(outcomes, &nervv1.StopTargetOutcome{
				TargetId:   nid,
				TargetKind: "node",
				StopEpoch:  nodeEpoch,
				Phase:      phase,
				Detail:     detail,
			})
		}

		overall := nervv1.StopPhase_STOP_PHASE_STOP_REQUESTED
		opRes := b.buildAcceptedOp(req.GetOpKey())
		opRes.Reason = formatStopControlOpReason("emergency_stop", "all_owned_nodes", maxEpoch, "stop_all_owned:"+strings.Join(targetIDs, ","))
		if failed > 0 {
			if succeeded > 0 {
				overall = nervv1.StopPhase_STOP_PHASE_PARTIAL
			} else {
				overall = nervv1.StopPhase_STOP_PHASE_UNKNOWN
			}
			opRes.Status = nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN
			opRes.ErrorCode = nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN
			opRes.Receipt = nil
			opRes.Reason = formatStopControlOpReason("emergency_stop", "all_owned_nodes", maxEpoch,
				fmt.Sprintf("stop_all_owned_partial: succeeded=%d failed=%d targets=%s", succeeded, failed, strings.Join(targetIDs, ",")))
		}
		if succeeded > 0 {
			var stoppedNodes []string
			for _, out := range outcomes {
				if out.GetPhase() == nervv1.StopPhase_STOP_PHASE_STOP_REQUESTED || out.GetPhase() == nervv1.StopPhase_STOP_PHASE_STOPPED {
					stoppedNodes = append(stoppedNodes, out.GetTargetId())
				}
			}
			if err := b.terminateExternalBridgedAgentsForStop(ctx, req, caller); err != nil {
				return nil, err
			}
			b.cancelAutoTasksForEmergencyStop(ctx, req, stoppedNodes)
		}
		resp := &nervv1.EmergencyStopResponse{
			Result:       opRes,
			OverallPhase: overall,
			StopEpoch:    maxEpoch,
			Targets:      outcomes,
		}
		opPB, _ := proto.Marshal(opRes)
		spb, _ := proto.Marshal(resp)
		if err := b.commitControlOp(ctx, opKVKey, claimRev, storedControlOp{
			Kind:           "emergency_stop",
			OpResultPB:     opPB,
			RequestDigest:  reqDigest,
			StopResponsePB: spb,
			IssuedByHub:    true,
			StopEpoch:      maxEpoch,
		}); err != nil {
			return nil, err
		}
		return resp, nil
	}

	// 3. Hub 定向（node_id）或广播（swarm_id / agent_id）STOP：先落 PENDING_PUBLISH，发布 ControlBus 后转 PUBLISHED。
	if epoch == 0 {
		var err error
		epoch, err = b.nextStopEpochForScope(ctx, scopeKey)
		if err != nil {
			b.cleanupClaimedStop(opKVKey, claimRev)
			return nil, err
		}
	}
	_, env, err := buildEnv(epoch, req.GetNodeId())
	if err != nil {
		b.cleanupClaimedStop(opKVKey, claimRev)
		return nil, err
	}

	var publishSubject string
	var targetIDs []string
	var outcomes []*nervv1.StopTargetOutcome
	if req.GetNodeId() != "" {
		nid := req.GetNodeId()
		publishSubject = fmt.Sprintf("nerv.ctl.node.%s.emergency_stop", nid)
		targetIDs = append(targetIDs, nid)
		outcomes = append(outcomes, &nervv1.StopTargetOutcome{
			TargetId:   nid,
			TargetKind: "node",
			StopEpoch:  epoch,
			Phase:      nervv1.StopPhase_STOP_PHASE_STOP_REQUESTED,
			Detail:     "已通过 ControlBus 定向投递至目标节点",
		})
	} else {
		publishSubject = "nerv.ctl.broadcast.emergency_stop"
		targetKind := "swarm"
		targetLabel := req.GetSwarmId()
		if req.GetAgentId() != "" {
			targetKind = "agent"
			targetLabel = req.GetAgentId()
		}
		targetIDs = append(targetIDs, targetLabel)
		outcomes = append(outcomes, &nervv1.StopTargetOutcome{
			TargetId:   targetLabel,
			TargetKind: targetKind,
			StopEpoch:  epoch,
			Phase:      nervv1.StopPhase_STOP_PHASE_STOP_REQUESTED,
			Detail:     "已通过 ControlBus 广播停止指令",
		})
	}

	opRes := b.buildAcceptedOp(req.GetOpKey())
	opRes.Reason = formatStopControlOpReason("emergency_stop", scopeKey, epoch, "stop_requested:"+strings.Join(targetIDs, ","))
	opRes.Receipt.EffectEvidence = &nervv1.EffectEvidence{
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED,
		EffectRef:     "stop:" + strings.Join(targetIDs, ","),
		EffectRev:     epoch,
	}
	resp := &nervv1.EmergencyStopResponse{
		Result:       opRes,
		OverallPhase: nervv1.StopPhase_STOP_PHASE_STOP_REQUESTED,
		StopEpoch:    epoch,
		Targets:      outcomes,
	}
	opPB, _ := proto.Marshal(opRes)
	spb, _ := proto.Marshal(resp)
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
		IssuedByHub:          true,
		StopEpoch:            epoch,
		PublishSubject:       publishSubject,
		PublishEnvPB:         rawEnv,
		OwnerBootID:          b.bootID,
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
		return nil, fmt.Errorf("持久化待发布 STOP 记录失败: %w", err)
	}
	if err := b.transport.ControlBus().PublishControl(ctx, publishSubject, env); err != nil {
		return nil, err
	}
	if err := b.terminateExternalBridgedAgentsForStop(ctx, req, caller); err != nil {
		return nil, err
	}
	b.publishStopControlSummary(req.GetNodeId(), req.GetSwarmId(), req.GetAgentId(), nervv1.StopPhase_STOP_PHASE_STOP_REQUESTED, epoch)
	b.cancelAutoTasksForEmergencyStop(ctx, req, nil)

	pendingRec.PublishEnvPB = nil
	if err := b.commitControlOp(ctx, opKVKey, pendRev, pendingRec); err != nil {
		// 若租约到期后已被后台 replayPendingControlStops 抢先发布并转为 PUBLISHED，且请求摘要一致，则直接返回幂等结果。
		if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
			if cur, gErr := kv.Get(ctx, kvBucketControlOps, opKVKey); gErr == nil {
				var latest storedControlOp
				if json.Unmarshal(cur.Value, &latest) == nil &&
					latest.State == "PUBLISHED" &&
					latest.RequestDigest == reqDigest {
					return resp, nil
				}
			}
		}
		return nil, err
	}
	return resp, nil
}

// isUnmanagedExternalBridgedAgent 判断 Agent 是否为无托管 Supervisor 的外部 BRIDGED 记录
// （external_host=true，或直接登记在本节点/无归属节点且不在本地 Runner 内的 BRIDGED 记录）。
func (b *appBackend) isUnmanagedExternalBridgedAgent(ctx context.Context, ag *nervv1.Agent) bool {
	if ag == nil || ag.GetAgentId() == "" {
		return false
	}
	if b.rt != nil && b.rt.Runner != nil {
		if _, err := b.rt.Runner.GetAgent(ctx, ag.GetAgentId()); err == nil {
			return false
		}
	}
	if isExternalHostAgent(ag) {
		return true
	}
	return ag.GetOwnership() == nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED &&
		(ag.GetNodeId() == "" || ag.GetNodeId() == b.cfg.NodeID)
}

// terminateExternalBridgedAgentsForStop 在 EmergencyStop 生效后，将停止作用域内无托管 Supervisor 的
// 外部 BRIDGED Agent 在 kvBucketAgents 中推进至 RUNTIME_STATE_DEAD，吊销本机能力代理令牌并推送状态变更。
func (b *appBackend) terminateExternalBridgedAgentsForStop(
	ctx context.Context,
	req *nervv1.EmergencyStopRequest,
	caller *nervv1.Principal,
) error {
	if b == nil || b.kvStore() == nil || req == nil {
		return nil
	}
	keys := make(map[string]struct{})
	b.mu.RLock()
	for k := range b.agentKeys {
		keys[k] = struct{}{}
	}
	b.mu.RUnlock()
	for _, k := range b.listBucketKeys(ctx, kvBucketAgents) {
		keys[k] = struct{}{}
	}
	if len(keys) == 0 {
		return nil
	}

	sortedKeys := make([]string, 0, len(keys))
	for k := range keys {
		sortedKeys = append(sortedKeys, k)
	}
	slices.Sort(sortedKeys)

	ownerID := strings.TrimSpace(caller.GetOwnerId())
	terminatedAny := false
	for _, k := range sortedKeys {
		var ag nervv1.Agent
		if err := b.getProtoKV(ctx, kvBucketAgents, k, &ag); err != nil {
			if isCardDefinitivelyNotFound(err) {
				continue
			}
			return err
		}
		if ag.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD {
			continue
		}
		if !b.isUnmanagedExternalBridgedAgent(ctx, &ag) {
			continue
		}

		matched := false
		switch {
		case req.GetSwarmId() != "":
			matched = ag.GetSwarmId() == req.GetSwarmId()
		case req.GetAgentId() != "":
			matched = ag.GetAgentId() == req.GetAgentId()
		case req.GetNodeId() != "":
			matched = ag.GetNodeId() == req.GetNodeId()
		case req.GetAllOwnedNodes():
			matched = ownerID == "" || ag.GetOwnerId() == "" || ag.GetOwnerId() == ownerID
			if matched && b.rt != nil && ag.GetNodeId() != "" && ag.GetNodeId() != b.cfg.NodeID {
				matched = false
			}
		}
		if !matched {
			continue
		}

		updated := proto.Clone(&ag).(*nervv1.Agent)
		updated.RuntimeState = nervv1.RuntimeState_RUNTIME_STATE_DEAD
		updated.TurnOpen = false
		updated.BlockedKind = nervv1.BlockedKind_BLOCKED_KIND_UNSPECIFIED
		if b.mcpProxy != nil {
			b.mcpProxy.RevokeInstance(updated.GetAgentId(), updated.GetInstanceId(), updated.GetRunEpoch())
		}
		if err := b.putProtoKV(ctx, kvBucketAgents, updated.GetAgentId(), updated); err != nil {
			return err
		}
		b.appendKVIndex(ctx, kvBucketAgents, updated.GetAgentId())
		b.mu.Lock()
		b.agentKeys[updated.GetAgentId()] = struct{}{}
		b.mu.Unlock()
		b.publishAgentPresenceEvent(updated, "")
		terminatedAny = true
	}
	if terminatedAny {
		b.reapStaleAndExpiredCards(ctx)
	}
	return nil
}

func (b *appBackend) GetMeshOverview(ctx context.Context, _ *nervv1.GetMeshOverviewRequest) (*nervv1.GetMeshOverviewResponse, error) {
	swSet := make(map[string]struct{})
	cSet := make(map[string]struct{})
	b.mu.RLock()
	for k := range b.swarmKeys {
		swSet[k] = struct{}{}
	}
	for k := range b.cardKeys {
		cSet[k] = struct{}{}
	}
	b.mu.RUnlock()
	for _, k := range b.listBucketKeys(ctx, kvBucketSwarms) {
		swSet[k] = struct{}{}
	}
	for _, k := range b.listBucketKeys(ctx, kvBucketCards) {
		cSet[k] = struct{}{}
	}
	swKeys := make([]string, 0, len(swSet))
	for k := range swSet {
		swKeys = append(swKeys, k)
	}
	slices.Sort(swKeys)

	type swarmAgentCounts struct {
		working uint32
		waiting uint32
		blocked uint32
		dead    uint32
		total   uint32
	}
	countsBySwarm := make(map[string]*swarmAgentCounts)
	swarmByInstance := make(map[string]string)
	if agentsResp, aErr := b.ListAgents(ctx, nil, &nervv1.ListAgentsRequest{}); aErr == nil && agentsResp != nil {
		for _, ag := range agentsResp.GetAgents() {
			sid := ag.GetSwarmId()
			if sid == "" {
				continue
			}
			if inst := ag.GetInstanceId(); inst != "" {
				swarmByInstance[inst] = sid
			}
			st := countsBySwarm[sid]
			if st == nil {
				st = &swarmAgentCounts{}
				countsBySwarm[sid] = st
			}
			st.total++
			switch ag.GetRuntimeState() {
			case nervv1.RuntimeState_RUNTIME_STATE_WORKING,
				nervv1.RuntimeState_RUNTIME_STATE_SUBMITTING,
				nervv1.RuntimeState_RUNTIME_STATE_RECONCILING:
				st.working++
			case nervv1.RuntimeState_RUNTIME_STATE_WAITING,
				nervv1.RuntimeState_RUNTIME_STATE_ARMED:
				st.waiting++
			case nervv1.RuntimeState_RUNTIME_STATE_BLOCKED:
				st.blocked++
			case nervv1.RuntimeState_RUNTIME_STATE_DEAD,
				nervv1.RuntimeState_RUNTIME_STATE_SUSPENDED:
				st.dead++
			}
		}
	}

	var pending uint32
	sovereignBySwarm := make(map[string]uint32)
	for k := range cSet {
		if rec, _, err := b.loadCardRecord(ctx, k); err == nil && rec.Card != nil && rec.Card.GetState() == nervv1.CardState_CARD_STATE_OPEN {
			pending++
			if rec.Card.GetKind() == nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF ||
				rec.Card.GetSovereignClass() != nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_UNSPECIFIED {
				if inst := rec.Card.GetRequestKey().GetInstanceId(); inst != "" {
					if sid := swarmByInstance[inst]; sid != "" {
						sovereignBySwarm[sid]++
					}
				}
			}
		}
	}

	var summaries []*nervv1.SwarmSummary
	barriersByScope := make(map[string]*nervv1.EventRef)
	mergeBarrier := func(ref *nervv1.EventRef) {
		if ref == nil || ref.GetStreamKey() == nil {
			return
		}
		sr, err := spi.FormatScopeRef(ref.GetStreamKey())
		if err != nil {
			return
		}
		if prev, ok := barriersByScope[sr]; !ok || ref.GetSeq() > prev.GetSeq() {
			barriersByScope[sr] = proto.Clone(ref).(*nervv1.EventRef)
		}
	}
	for _, k := range swKeys {
		var sw nervv1.Swarm
		if err := b.getProtoKV(ctx, kvBucketSwarms, k, &sw); err == nil {
			counts := countsBySwarm[sw.GetSwarmId()]
			var working, waiting, blocked, dead, total uint32
			if counts != nil {
				working, waiting, blocked, dead, total = counts.working, counts.waiting, counts.blocked, counts.dead, counts.total
			}
			badge := "idle"
			switch {
			case b.isStopScopeActive(ctx, "swarm:"+sw.GetSwarmId()):
				badge = "stopped"
			case blocked > 0:
				badge = "blocked"
			case working > 0:
				badge = "working"
			case waiting > 0:
				badge = "waiting"
			case total > 0 && dead == total:
				badge = "dead"
			}
			summaries = append(summaries, &nervv1.SwarmSummary{
				SwarmId:               sw.GetSwarmId(),
				ProjectId:             sw.GetProjectId(),
				StatusBadge:           badge,
				WorkingAgents:         working,
				WaitingAgents:         waiting,
				BlockedAgents:         blocked,
				PendingSovereignCards: sovereignBySwarm[sw.GetSwarmId()],
			})
			// S2-P1-10：按作用域采集真实 M3 AppliedThrough 进度证明，供前端判断是否追平断线屏障！
			if sw.GetHomeStream() != nil && b.collabEngine != nil {
				if at, atErr := b.collabEngine.AppliedThrough(ctx, sw.GetHomeStream()); atErr == nil && at != nil {
					mergeBarrier(at)
				}
			}
		}
	}
	// R10-P1-02：补齐 Room 及流中枢已记录的全部分作用域屏障，确保 GetMeshOverview.AppliedThrough
	// 严格覆盖 WatchMeshSummary(InitialBarriers / MissedEvents) 声明的全部作用域（杜绝混合 ROOM+SWARM 永久断流）！
	for _, rk := range b.listBucketKeys(ctx, kvBucketRooms) {
		var rm nervv1.RoomSummary
		if err := b.getProtoKV(ctx, kvBucketRooms, rk, &rm); err == nil && rm.GetRoomScopeRef() != "" && b.collabEngine != nil {
			if parsed, pErr := spi.ParseScopeRef(rm.GetRoomScopeRef()); pErr == nil && parsed.StreamKey != nil {
				if at, atErr := b.collabEngine.AppliedThrough(ctx, parsed.StreamKey); atErr == nil && at != nil {
					mergeBarrier(at)
				}
			}
		}
	}
	b.mu.RLock()
	hubStreams := b.streams
	b.mu.RUnlock()
	if hubStreams != nil {
		for _, ref := range hubStreams.SnapshotBarriers(ctx) {
			if ref == nil || ref.GetStreamKey() == nil {
				continue
			}
			mergeBarrier(ref)
			if b.collabEngine != nil {
				if at, atErr := b.collabEngine.AppliedThrough(ctx, ref.GetStreamKey()); atErr == nil && at != nil {
					mergeBarrier(at)
				}
			}
		}
	}
	barrierKeys := make([]string, 0, len(barriersByScope))
	for sr := range barriersByScope {
		barrierKeys = append(barrierKeys, sr)
	}
	slices.Sort(barrierKeys)
	appliedThrough := make([]*nervv1.EventRef, 0, len(barrierKeys))
	for _, sr := range barrierKeys {
		appliedThrough = append(appliedThrough, barriersByScope[sr])
	}
	return &nervv1.GetMeshOverviewResponse{
		Swarms:            summaries,
		PendingCardsTotal: pending,
		AppliedThrough:    appliedThrough,
		LocalTrustOnly:    b.cfg.LocalTrustOnly,
	}, nil
}

// isStopScopeActive 判断指定作用域当前是否存在未恢复的生效 STOP 锁。
func (b *appBackend) isStopScopeActive(ctx context.Context, scopeKey string) bool {
	b.mu.RLock()
	ldb := b.localDB
	b.mu.RUnlock()
	if ldb != nil {
		if st, ok, err := ldb.GetStopState(ctx, scopeKey); err == nil && ok && st.DesiredState == "stopped" {
			return true
		}
	}
	curEpoch := b.currentStopEpochForScope(ctx, scopeKey)
	if curEpoch == 0 {
		return false
	}
	resumed, err := readStopResumedEpoch(ctx, b.kvStore(), scopeKey)
	if err != nil {
		return false
	}
	return curEpoch > resumed
}

func (b *appBackend) GetSwarmSnapshot(ctx context.Context, req *nervv1.GetSwarmSnapshotRequest) (*nervv1.GetSwarmSnapshotResponse, error) {
	var sw nervv1.Swarm
	if err := b.getProtoKV(ctx, kvBucketSwarms, req.GetSwarmId(), &sw); err != nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "Swarm %s 不存在", req.GetSwarmId())
	}
	if sw.GetBrief() == nil || strings.TrimSpace(sw.GetBrief().GetTitle()) == "" {
		if projName := b.resolveProjectName(ctx, sw.GetProjectId()); projName != "" {
			hydrateSwarmBriefTitle(&sw, map[string]string{strings.TrimSpace(sw.GetProjectId()): projName})
		}
	}
	seen := make(map[string]struct{})
	b.mu.RLock()
	for k := range b.agentKeys {
		seen[k] = struct{}{}
	}
	b.mu.RUnlock()
	for _, k := range b.listBucketKeys(ctx, kvBucketAgents) {
		seen[k] = struct{}{}
	}
	aKeys := make([]string, 0, len(seen))
	for k := range seen {
		aKeys = append(aKeys, k)
	}
	slices.Sort(aKeys)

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
	// S2-P1-09：统一使用 pkg/spi 单源可逆 DM v2 编码（免疫含下划线/冒号主体 ID）。
	pairID, err := spi.FormatDMPairID(from, req.GetTo())
	if err != nil {
		return nil, err
	}
	dmChannel, err := spi.FormatDMChannel(from, req.GetTo())
	if err != nil {
		return nil, err
	}
	res, err := b.submitToCollab(
		ctx,
		req.GetOpKey(),
		sk,
		dmChannel,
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
		Channel:          dmChannel,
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
		// B-04：同步发布私信到网关 TailScope 扇出中枢（频道 dm.<a>_<b>，受 S-03 双方鉴权保护）。
		b.mu.RLock()
		streamHub := b.streams
		b.mu.RUnlock()
		if streamHub != nil {
			streamHub.PublishScopeMessage(dmMsg)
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
	b.saveRoomSummaryMeta(ctx, &nervv1.RoomSummary{
		RoomScopeRef: scopeRef,
		Config:       cfg,
		CreatedBy:    b.principalFor(ctx, req.GetOpKey()),
		ProjectId:    req.GetProjectId(),
		Closed:       false,
		CreatedAt:    timestamppb.Now(),
	})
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
		// 经 PayloadRoomRevealReq(ControlRoomRequest) 走 M3 定序器受控流与主持人（MODERATOR）鉴权闭环。
		payloadType = collab.PayloadRoomRevealReq
		payloadMsg = req
	case nervv1.RoomControlAction_ROOM_CONTROL_ACTION_VOID_ROUND:
		// B-09：仅作废当前盲评轮次（严禁提交 RoomArchivedEvent 归档整个房间），并强验主持人角色。
		caller := b.principalFor(ctx, req.GetOpKey())
		if rm, gErr := b.GetRoom(ctx, caller, &nervv1.GetRoomRequest{RoomScopeRef: req.GetRoomScopeRef()}); gErr == nil && rm.GetRoom() != nil {
			if rm.GetRoom().GetState().GetMyRole() != nervv1.RoomRole_ROOM_ROLE_MODERATOR {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "仅会议室主持人（MODERATOR）可执行 VOID_ROUND 作废本轮")
			}
		}
		payloadType = collab.PayloadRoomRevealReq
		payloadMsg = req
	default:
		payloadType = collab.PayloadRoomRevealReq
		payloadMsg = req
	}
	res, err := b.submitToCollab(ctx, req.GetOpKey(), parsed.StreamKey, "ctl.room", "", "", "", nil, nil, nil, nil, nil, payloadType, payloadMsg)
	if err != nil {
		return nil, err
	}
	// 同步更新会议室摘要元数据（G-04/G-05/G-19）。
	if res.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		b.updateRoomMetaOnControl(ctx, req)
	}
	// R6-P0-01：若控制动作触发盲评揭晓（PayloadRoomRevealed），立即按 included_refs 投递已揭晓可见正文；
	// 若触发毕业外发（promote_to_forum / promote_to_board），同步登记并实时广播目标论坛/看板新帖。
	if res.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED && res.GetReceipt().GetEventRef() != nil {
		b.broadcastCommittedAfterSeq(ctx, parsed.StreamKey, res.GetReceipt().GetEventRef().GetSeq())
		if req.GetAction() == nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_FORUM ||
			req.GetAction() == nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_BOARD {
			b.publishGraduatedTargetPost(ctx, parsed.StreamKey, res.GetReceipt().GetEventRef().GetSeq())
		}
	}
	var rs *nervv1.RoomStateHeader
	if rm, rErr := b.GetRoom(ctx, b.principalFor(ctx, req.GetOpKey()), &nervv1.GetRoomRequest{RoomScopeRef: req.GetRoomScopeRef()}); rErr == nil && rm.GetRoom() != nil {
		rs = rm.GetRoom().GetState()
	}
	return &nervv1.ControlRoomResponse{Result: res, RoomState: rs}, nil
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
	viewerOwner := ""
	viewerSub := ""
	if ac, ok := gateway.AuthFromContext(ctx); ok && ac.Principal != nil {
		viewerOwner = ac.Principal.GetOwnerId()
		viewerSub = ac.Principal.GetSubjectId()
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
	keys := make([]string, 0, len(keySet))
	for k := range keySet {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	now := time.Now().UTC()
	var agentSnap map[string]*nervv1.Agent
	agentSnapLoaded := false
	var items []*nervv1.InboxItem
	var pending uint32
	for _, k := range keys {
		rec, _, err := b.loadCardRecord(ctx, k)
		if err != nil || rec.Card == nil {
			continue
		}
		c := rec.Card
		if c.GetState() == nervv1.CardState_CARD_STATE_OPEN {
			if c.GetRequestKey() != nil && !agentSnapLoaded {
				agentSnap = b.loadAgentSnapshotMap(ctx)
				agentSnapLoaded = true
			}
			if targetState, shouldClose := determineOpenCardClosure(c, now, agentSnap); shouldClose {
				if updated, closed := b.closeOpenCardCAS(ctx, c.GetCardId(), targetState); closed && updated != nil {
					c = updated
				}
			}
		}
		// S-03：严格按 Owner 过滤 Attention Inbox，禁止跨 Owner 窃看他人待批卡片。
		if viewerOwner != "" && c.GetOwnerId() != "" && c.GetOwnerId() != viewerOwner && c.GetOwnerId() != viewerSub {
			continue
		}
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
	viewerOwner := ""
	viewerSub := ""
	if ac, ok := gateway.AuthFromContext(ctx); ok && ac.Principal != nil {
		viewerOwner = ac.Principal.GetOwnerId()
		viewerSub = ac.Principal.GetSubjectId()
	}
	checkOwner := func(c *nervv1.PendingConfirmationCard) error {
		if viewerOwner != "" && c.GetOwnerId() != "" && c.GetOwnerId() != viewerOwner && c.GetOwnerId() != viewerSub {
			if c.GetSovereignClass() != nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_ACCEPT_FEDERATION &&
				c.GetSovereignClass() != nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_RELAX_GOVERNANCE_OR_CROSS_OWNER {
				return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 查看他人确认卡 %s", c.GetCardId())
			}
		}
		return nil
	}
	if req.GetCardId() != "" {
		if rec, _, err := b.loadCardRecord(ctx, req.GetCardId()); err == nil && rec.Card != nil {
			if err := checkOwner(rec.Card); err != nil {
				return nil, err
			}
			return &nervv1.GetCardResponse{Card: rec.Card}, nil
		}
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "确认卡 %s 不存在", req.GetCardId())
	}
	seen := make(map[string]struct{})
	b.mu.RLock()
	for k := range b.cardKeys {
		seen[k] = struct{}{}
	}
	b.mu.RUnlock()
	for _, k := range b.listBucketKeys(ctx, kvBucketCards) {
		seen[k] = struct{}{}
	}
	for k := range seen {
		if rec, _, err := b.loadCardRecord(ctx, k); err == nil && rec.Card != nil && strings.EqualFold(rec.Card.GetShortCode(), req.GetShortCode()) {
			if err := checkOwner(rec.Card); err != nil {
				return nil, err
			}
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

// finalizeDecideCardControlOp 统一收口 DecideCard 控制回执为 PUBLISHED；写失败直接返回错误。
func (b *appBackend) finalizeDecideCardControlOp(ctx context.Context, opKey *nervv1.OpKey, cardID, reqIntentDigest string) (*nervv1.OpResult, error) {
	if opKey == nil {
		return b.recordAcceptedOp(nil), nil
	}
	kv := b.kvStore()
	if kv == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪，无法持久化 DecideCard 控制回执")
	}
	cardRec, _, cErr := b.loadCardRecord(ctx, cardID)
	if cErr != nil {
		return nil, fmt.Errorf("收口 DecideCard 控制回执前核验卡片失败: %w", cErr)
	}
	if cardRec == nil || cardRec.Card == nil || cardRec.Card.GetState() == nervv1.CardState_CARD_STATE_OPEN {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "目标确认卡 %s 尚未提交决定，拒绝收口 PUBLISHED", cardID)
	}
	if b.isLocalAuthorityCard(cardRec) && cardRec.Card.GetState() != nervv1.CardState_CARD_STATE_APPLIED {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "本权威域审批卡 %s 尚未进入 APPLIED 终态（当前 %s），拒绝收口 PUBLISHED(ACCEPTED)", cardID, cardRec.Card.GetState())
	}
	if !cardOpKeyMatches(cardRec.DecideOpKeyPB, opKey) {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "目标确认卡 %s 已被其他操作决定，竞争败者禁止收口 PUBLISHED", cardID)
	}
	if cardRec.DecideIntentDigest == "" || cardRec.DecideIntentDigest != reqIntentDigest {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "目标确认卡 %s 意图摘要不匹配，拒绝收口 PUBLISHED", cardID)
	}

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

		if existing.Kind == "decide_card" && existing.CardID == cardID &&
			existing.DecideIntentDigest == reqIntentDigest && existing.State == "PUBLISHED" &&
			existing.UniquenessVerifiedVersion >= currentDecideUniquenessVersion &&
			len(existing.OpResultPB) > 0 {
			var storedRes nervv1.OpResult
			if proto.Unmarshal(existing.OpResultPB, &storedRes) == nil {
				return &storedRes, nil
			}
		}

		canUpgradeClaimed := existing.Kind == "decide_card" && existing.CardID == cardID && existing.DecideIntentDigest == reqIntentDigest
		canUpgradeLegacy := existing.Kind == "" && existing.CardID == "" && existing.DecideIntentDigest == "" &&
			existing.RequestDigest == "" && existing.StopEpoch == 0 && len(existing.OpResultPB) > 0 &&
			(existing.State == "" || existing.State == "PUBLISHED")
		if !canUpgradeClaimed && !canUpgradeLegacy {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "DecideCard 同 OpKey 跨卡或决策意图冲突")
		}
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
			return opRes, nil
		} else if spi.ErrorCodeOf(uErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
			continue
		} else {
			return nil, fmt.Errorf("持久化 DecideCard 控制回执失败: %w", uErr)
		}
	}
	return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN, "持久化 DecideCard 控制回执 CAS 重试耗尽")
}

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

func (b *appBackend) claimDecideCardOp(ctx context.Context, req *nervv1.DecideCardRequest, reqIntentDigest string) (uint64, string, *nervv1.DecideCardResponse, error) {
	if req.GetOpKey() == nil || b.kvStore() == nil {
		return 0, "", nil, nil
	}
	kv := b.kvStore()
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

		if existing.State == "LEGACY_MISSING_RECEIPT" {
			if existing.CardID != "" && existing.CardID == req.GetCardId() &&
				existing.DecideIntentDigest != "" && existing.DecideIntentDigest == reqIntentDigest {
				return 0, "", nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN, "历史已决卡片缺少原控制回执，无法还原首回执")
			}
			return 0, "", nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "DecideCard 同 OpKey 与历史缺回执记录冲突")
		}
		if existing.Kind == "cancel_turn" {
			return 0, "", nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "DecideCard 复用了 CancelTurn 的 OpKey")
		}
		if existing.Kind == "" && len(existing.OpResultPB) > 0 {
			var prevRes nervv1.OpResult
			if proto.Unmarshal(existing.OpResultPB, &prevRes) == nil && isLegacyCancelTurnRecord(&existing, &prevRes, req.GetOpKey()) {
				return 0, "", nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "DecideCard 复用了历史 CancelTurn 的 OpKey")
			}
		}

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
						if err := b.dispatchPendingCardControl(ctx, rec.Card.GetCardId(), rec.PendingDispatch.Subject, &env, false); err != nil {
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
			if isLegacyDecideControl || existing.State == "PUBLISHED" {
				return 0, "", nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "DecideCard 历史已发布控制记录未匹配到唯一已决卡片")
			}
		}

		if existing.Kind != "decide_card" ||
			existing.CardID != req.GetCardId() ||
			existing.DecideIntentDigest == "" ||
			existing.DecideIntentDigest != reqIntentDigest {
			return 0, "", nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "DecideCard 同 OpKey 跨卡或决策意图冲突")
		}

		rec, _, lErr := b.loadCardRecord(ctx, req.GetCardId())
		if lErr != nil && !isCardDefinitivelyNotFound(lErr) {
			return 0, "", nil, lErr
		}

		if lErr == nil && rec != nil && rec.Card != nil && rec.Card.GetState() != nervv1.CardState_CARD_STATE_OPEN {
			if !cardOpKeyMatches(rec.DecideOpKeyPB, req.GetOpKey()) {
				if existing.State != "PUBLISHED" && (existing.State != "COMMITTING" || existing.OwnerBootID != b.bootID) {
					_ = kv.Delete(ctx, kvBucketControlOps, opKVKey, entry.Revision)
				}
				return 0, "", nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "确认卡 %s 已被其他操作决定: %s", req.GetCardId(), rec.Card.GetState())
			}
			if !verifyDecideReplayMatches(rec, req, reqIntentDigest) {
				return 0, "", nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "DecideCard 同 OpKey 但历史卡片记录缺失意图摘要")
			}
			if b.isLocalAuthorityCard(rec) {
				if rec.Card.GetState() == nervv1.CardState_CARD_STATE_STALE {
					return 0, "", nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "审批卡 %s 已因资源版本漂移失效(STALE)", req.GetCardId())
				}
				if rec.Card.GetState() == nervv1.CardState_CARD_STATE_CANCELLED {
					return 0, "", nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "审批卡 %s 已被取消(CANCELLED)", req.GetCardId())
				}
				if rec.Card.GetState() == nervv1.CardState_CARD_STATE_DECIDED {
					finalCard, cErr := b.completeLocalCardEffects(ctx, req.GetCardId(), b.principalFor(ctx, req.GetOpKey()), req.GetDecisionOptionId())
					if cErr != nil {
						return 0, "", nil, cErr
					}
					rec.Card = finalCard
				}
			}
			if rec.PendingDispatch != nil {
				var env nervv1.CanonicalEnvelope
				if proto.Unmarshal(rec.PendingDispatch.EnvBytes, &env) == nil {
					if err := b.dispatchPendingCardControl(ctx, rec.Card.GetCardId(), rec.PendingDispatch.Subject, &env, false); err != nil {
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

		if existing.State == "COMMITTING" {
			if existing.OwnerBootID != b.bootID {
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
	return b.decideCardInternal(ctx, req, false)
}

func (b *appBackend) decideCardInternal(ctx context.Context, req *nervv1.DecideCardRequest, allowConsoleSessionBypass bool) (*nervv1.DecideCardResponse, error) {
	reqIntentDigest := decideIntentDigest(req)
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
	if card.GetState() != nervv1.CardState_CARD_STATE_OPEN {
		if req.GetOpKey() != nil && cardOpKeyMatches(rec.DecideOpKeyPB, req.GetOpKey()) {
			if !verifyDecideReplayMatches(rec, req, reqIntentDigest) {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "DecideCard 同 OpKey 但决策意图冲突")
			}
			if b.isLocalAuthorityCard(rec) {
				if card.GetState() == nervv1.CardState_CARD_STATE_STALE {
					return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "审批卡 %s 已因资源版本漂移失效(STALE)", card.GetCardId())
				}
				if card.GetState() == nervv1.CardState_CARD_STATE_CANCELLED {
					return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "审批卡 %s 已被取消(CANCELLED)", card.GetCardId())
				}
				if card.GetState() == nervv1.CardState_CARD_STATE_DECIDED {
					finalCard, cErr := b.completeLocalCardEffects(ctx, card.GetCardId(), b.principalFor(ctx, req.GetOpKey()), req.GetDecisionOptionId())
					if cErr != nil {
						return nil, cErr
					}
					card = finalCard
				}
			}
			if rec.PendingDispatch != nil {
				var env nervv1.CanonicalEnvelope
				if proto.Unmarshal(rec.PendingDispatch.EnvBytes, &env) == nil {
					if pErr := b.dispatchPendingCardControl(ctx, card.GetCardId(), rec.PendingDispatch.Subject, &env, false); pErr != nil {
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
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "确认卡已非 OPEN 状态: %s", card.GetState())
	}
	if req.GetExpectedCardRev() > 0 && card.GetCardRev() != req.GetExpectedCardRev() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "card_rev 冲突")
	}
	if len(req.GetActionDigest()) > 0 && len(card.GetActionDigest()) > 0 && !slices.Equal(req.GetActionDigest(), card.GetActionDigest()) {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "action_digest 不匹配")
	}
	now := time.Now().UTC()
	if card.GetExpiresAt() != nil && !now.Before(card.GetExpiresAt().AsTime()) {
		_, _ = b.closeOpenCardCAS(ctx, card.GetCardId(), nervv1.CardState_CARD_STATE_EXPIRED)
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "确认卡已过期，拒绝审批")
	}
	if card.GetRequestKey() != nil {
		agentSnap := b.loadAgentSnapshotMap(ctx)
		if targetState, shouldClose := determineOpenCardClosure(card, now, agentSnap); shouldClose {
			_, _ = b.closeOpenCardCAS(ctx, card.GetCardId(), targetState)
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "确认卡目标 Agent 已终止，卡片已自动置为 %s", targetState)
		}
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

	if allowConsoleSessionBypass && crossOwner {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 越权审批卡片")
	}

	requiresCryptoVerify := !allowConsoleSessionBypass && (!b.cfg.LocalTrustOnly || crossOwner || !verifyCard.GetLocalTrustOnly() ||
		verifyCard.GetRequiredPresence() == nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND ||
		verifyCard.GetRequiredPresence() == nervv1.PresenceTier_PRESENCE_TIER_VERIFIED)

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

	// 提案签字卡在进入 DECIDED 前先核验提案仍处于 PROPOSED。
	if rec.ProposalChangeID != "" {
		var curProp nervv1.ProposalChange
		if pErr := b.getProtoKV(ctx, kvBucketProposals, rec.ProposalChangeID, &curProp); pErr != nil {
			return nil, pErr
		}
		if curProp.GetState() != nervv1.ProposalState_PROPOSAL_STATE_PROPOSED {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
				"提案 %s 已处于非待签状态 %s，拒绝决定确认卡 %s", rec.ProposalChangeID, curProp.GetState(), card.GetCardId())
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
		expDispatchKey := supervisor.CardDispatchOpKey(b.cfg.AuthorityID, targetNode, card.GetCardId(), card.GetCardRev())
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
					(!b.isLocalAuthorityCard(curCard) || curCard.Card.GetState() == nervv1.CardState_CARD_STATE_APPLIED) &&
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
			claimRev = 0
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "DecideCard 提交前失去 OpKey 占位所有权: %v", uErr)
		}
		claimRev = newRev
	}
	if _, err := b.transport.KVStore().Update(ctx, kvBucketCards, card.GetCardId(), encodedRec, kvRev); err != nil {
		if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH && req.GetOpKey() != nil {
			if curCard, _, lErr := b.loadCardRecord(ctx, card.GetCardId()); lErr == nil && curCard.Card != nil &&
				curCard.Card.GetState() != nervv1.CardState_CARD_STATE_OPEN &&
				(!b.isLocalAuthorityCard(curCard) || curCard.Card.GetState() == nervv1.CardState_CARD_STATE_APPLIED) &&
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

	if b.isLocalAuthorityCard(rec) {
		finalCard, cErr := b.completeLocalCardEffects(ctx, card.GetCardId(), caller, req.GetDecisionOptionId())
		if cErr != nil {
			return nil, cErr
		}
		card = finalCard
	}

	if targetNode != "" && dispatchEnv != nil {
		if err := b.dispatchPendingCardControl(ctx, card.GetCardId(), dispatchSubject, dispatchEnv, false); err != nil {
			return nil, err
		}
	}

	b.mu.RLock()
	sHub := b.streams
	b.mu.RUnlock()
	if sHub != nil && card != nil {
		sHub.PublishInboxUpdate(&nervv1.InboxItem{
			ItemId:    "item_" + card.GetCardId(),
			Kind:      card.GetKind(),
			Card:      card,
			UpdatedAt: timestamppb.Now(),
		})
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

func (b *appBackend) isLocalAuthorityCard(rec *storedCardRecord) bool {
	if rec == nil || rec.Card == nil {
		return false
	}
	return rec.ProposalChangeID != "" || rec.Card.GetActionType() == "sign_proposal" ||
		len(rec.PendingDelegationPB) > 0 || len(rec.PendingNodeUpdatePB) > 0
}

type storedDelegationRecord struct {
	DelegationPB  []byte `json:"delegation_pb,omitempty"`
	DelegationRev uint64 `json:"delegation_rev"`
	Revoked       bool   `json:"revoked,omitempty"`
	RevokedRev    uint64 `json:"revoked_rev,omitempty"`
}

func decodeDelegationRecord(raw []byte) (*storedDelegationRecord, error) {
	if len(raw) > 0 && raw[0] == '{' {
		var rec storedDelegationRecord
		if err := json.Unmarshal(raw, &rec); err != nil {
			return nil, err
		}
		return &rec, nil
	}
	var d nervv1.Delegation
	if err := proto.Unmarshal(raw, &d); err != nil {
		return nil, err
	}
	return &storedDelegationRecord{
		DelegationPB:  slices.Clone(raw),
		DelegationRev: d.GetDelegationRev(),
	}, nil
}

func encodeDelegationRecord(rec *storedDelegationRecord) ([]byte, error) {
	return json.Marshal(rec)
}

func (b *appBackend) cardEffectLock(cardID string) *sync.Mutex {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.cardEffectMu == nil {
		b.cardEffectMu = make(map[string]*sync.Mutex)
	}
	m, ok := b.cardEffectMu[cardID]
	if !ok {
		m = &sync.Mutex{}
		b.cardEffectMu[cardID] = m
	}
	return m
}

func (b *appBackend) markCardTerminalStateCASStrict(ctx context.Context, cardID string, state nervv1.CardState) error {
	kv := b.kvStore()
	for sAtt := 0; sAtt < 8; sAtt++ {
		sRec, sRev, sErr := b.loadCardRecord(ctx, cardID)
		if sErr != nil {
			return sErr
		}
		if sRec == nil || sRec.Card == nil {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "确认卡 %s 不存在", cardID)
		}
		if sRec.Card.GetState() == state {
			return nil
		}
		if isTerminalCardState(sRec.Card.GetState()) {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
				"确认卡 %s 已处于终态 %s，拒绝改写为 %s", cardID, sRec.Card.GetState(), state)
		}
		sRec.Card.State = state
		sRec.Card.CardRev++
		rawS, eErr := encodeCardRecord(sRec)
		if eErr != nil {
			return eErr
		}
		if _, uErr := kv.Update(ctx, kvBucketCards, cardID, rawS, sRev); uErr == nil {
			return nil
		} else if spi.ErrorCodeOf(uErr) != nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
			return uErr
		}
	}
	return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "更新卡片 %s 状态为 %s CAS 冲突超限", cardID, state)
}

// completeLocalCardEffects 执行本权威域待签卡的业务副作用并将卡片 CAS 推进至 CARD_STATE_APPLIED。
func (b *appBackend) completeLocalCardEffects(ctx context.Context, cardID string, caller *nervv1.Principal, decisionOption string) (*nervv1.PendingConfirmationCard, error) {
	cmu := b.cardEffectLock(cardID)
	cmu.Lock()
	defer cmu.Unlock()

	kv := b.kvStore()
	rec, _, err := b.loadCardRecord(ctx, cardID)
	if err != nil || rec.Card == nil {
		return nil, err
	}
	if rec.Card.GetState() == nervv1.CardState_CARD_STATE_APPLIED {
		return rec.Card, nil
	}
	if rec.Card.GetState() == nervv1.CardState_CARD_STATE_STALE {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "审批卡 %s 已因资源版本漂移失效(STALE)", cardID)
	}
	if rec.Card.GetState() == nervv1.CardState_CARD_STATE_CANCELLED {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "审批卡 %s 已被取消(CANCELLED)", cardID)
	}
	isReject := strings.EqualFold(decisionOption, "reject") || strings.EqualFold(decisionOption, "deny")

	// 1. 多签提案卡
	if rec.ProposalChangeID != "" {
		if err := b.applyProposalCardDecision(ctx, rec.ProposalChangeID, caller.GetSubjectId(), caller.GetOwnerId(), decisionOption); err != nil {
			if errors.Is(err, errProposalAlreadyWithdrawn) || errors.Is(err, errProposalAlreadyTerminal) {
				if uErr := b.markCardTerminalStateCASStrict(ctx, cardID, nervv1.CardState_CARD_STATE_CANCELLED); uErr != nil {
					return nil, uErr
				}
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "提案 %s 已进入非待签终态，投票卡 %s 已取消", rec.ProposalChangeID, cardID)
			}
			return nil, err
		}
		if isReject {
			if err := b.cancelOpenProposalCards(ctx, rec.ProposalChangeID, cardID); err != nil {
				return nil, err
			}
		}
	}

	// 2. 委托签发卡
	if len(rec.PendingDelegationPB) > 0 && !isReject {
		var d nervv1.Delegation
		if err := proto.Unmarshal(rec.PendingDelegationPB, &d); err != nil {
			return nil, err
		}
		rawDel, err := proto.Marshal(&d)
		if err != nil {
			return nil, err
		}
		delID := d.GetDelegationId()
		applied := false
		for attempt := 0; attempt < 16; attempt++ {
			dEntry, gErr := kv.Get(ctx, kvBucketDelegations, delID)
			if gErr != nil {
				if spi.ErrorCodeOf(gErr) != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
					return nil, gErr
				}
				rawRec, mErr := encodeDelegationRecord(&storedDelegationRecord{
					DelegationPB:  rawDel,
					DelegationRev: d.GetDelegationRev(),
				})
				if mErr != nil {
					return nil, mErr
				}
				if _, cErr := kv.Create(ctx, kvBucketDelegations, delID, rawRec); cErr != nil {
					if spi.ErrorCodeOf(cErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
						continue
					}
					return nil, cErr
				}
				applied = true
				break
			}
			curRec, dErr := decodeDelegationRecord(dEntry.Value)
			if dErr != nil {
				return nil, dErr
			}
			maxSeenRev := max(curRec.DelegationRev, curRec.RevokedRev)
			if d.GetDelegationRev() <= maxSeenRev {
				if uErr := b.markCardTerminalStateCASStrict(ctx, cardID, nervv1.CardState_CARD_STATE_STALE); uErr != nil {
					return nil, uErr
				}
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
					"委托 %s 当前版本/撤销水位(%d)已不低于审批卡目标版本(%d)，审批卡 %s 已转入 STALE",
					delID, maxSeenRev, d.GetDelegationRev(), cardID)
			}
			curRec.DelegationPB = rawDel
			curRec.DelegationRev = d.GetDelegationRev()
			curRec.Revoked = false
			rawRec, mErr := encodeDelegationRecord(curRec)
			if mErr != nil {
				return nil, mErr
			}
			if _, uErr := kv.Update(ctx, kvBucketDelegations, delID, rawRec, dEntry.Revision); uErr != nil {
				if spi.ErrorCodeOf(uErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
					continue
				}
				return nil, uErr
			}
			applied = true
			break
		}
		if !applied {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "更新委托 %s CAS 冲突超限", delID)
		}
		if _, pErr := b.bumpPolicyRevStrict(ctx); pErr != nil {
			return nil, pErr
		}
		b.appendKVIndex(ctx, kvBucketDelegations, delID)
		b.mu.Lock()
		b.delegationKeys[delID] = struct{}{}
		b.mu.Unlock()
	}

	// 3. 节点变更审批卡
	if len(rec.PendingNodeUpdatePB) > 0 && !isReject {
		var uReq nervv1.UpdateNodeStateRequest
		if err := proto.Unmarshal(rec.PendingNodeUpdatePB, &uReq); err != nil {
			return nil, err
		}
		expectedEpoch := uReq.GetExpectedNodeStateEpoch()
		if expectedEpoch == 0 {
			expectedEpoch = rec.Card.GetResourceRev()
		}
		appliedNode := false
		for attempt := 0; attempt < 16; attempt++ {
			nEntry, gErr := kv.Get(ctx, kvBucketNodes, uReq.GetNodeId())
			if gErr != nil {
				return nil, gErr
			}
			var n nervv1.Node
			if err := proto.Unmarshal(nEntry.Value, &n); err != nil {
				return nil, err
			}
			if expectedEpoch > 0 && n.GetNodeStateEpoch() != expectedEpoch {
				_ = b.markCardTerminalStateCASStrict(ctx, cardID, nervv1.CardState_CARD_STATE_STALE)
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
					"节点 %s 版本已从 %d 变更为 %d，审批卡 %s 已转入 STALE",
					n.GetNodeId(), expectedEpoch, n.GetNodeStateEpoch(), cardID)
			}
			n.State = uReq.GetTargetState()
			n.NodeStateEpoch++
			if len(uReq.GetAllowedSwarms()) > 0 {
				n.AllowedSwarms = slices.Clone(uReq.GetAllowedSwarms())
			}
			if uReq.GetResourceOwner() != "" {
				n.ResourceOwner = uReq.GetResourceOwner()
			}
			if uReq.GetBillingPayer() != "" {
				n.BillingPayer = uReq.GetBillingPayer()
			}
			n.UpdatedAt = timestamppb.Now()
			rawNode, mErr := proto.Marshal(&n)
			if mErr != nil {
				return nil, mErr
			}
			if _, uErr := kv.Update(ctx, kvBucketNodes, n.GetNodeId(), rawNode, nEntry.Revision); uErr != nil {
				if spi.ErrorCodeOf(uErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
					continue
				}
				return nil, uErr
			}
			appliedNode = true
			break
		}
		if !appliedNode {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "更新节点 %s 状态 CAS 冲突超限", uReq.GetNodeId())
		}
	}

	// 4. 全部业务落盘完成后推进卡片至 CARD_STATE_APPLIED。
	for attempt := 0; attempt < 8; attempt++ {
		curRec, curRev, lErr := b.loadCardRecord(ctx, cardID)
		if lErr != nil || curRec.Card == nil {
			return nil, lErr
		}
		if curRec.Card.GetState() == nervv1.CardState_CARD_STATE_APPLIED {
			return curRec.Card, nil
		}
		if isTerminalCardState(curRec.Card.GetState()) {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
				"审批卡 %s 已处于其他终态(%s)，拒绝覆写为 APPLIED", cardID, curRec.Card.GetState())
		}
		curRec.Card.State = nervv1.CardState_CARD_STATE_APPLIED
		curRec.Card.CardRev++
		raw, eErr := encodeCardRecord(curRec)
		if eErr != nil {
			return nil, eErr
		}
		if _, uErr := kv.Update(ctx, kvBucketCards, cardID, raw, curRev); uErr != nil {
			if spi.ErrorCodeOf(uErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
				continue
			}
			return nil, uErr
		}
		return curRec.Card, nil
	}
	return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "推进卡片 %s 至 APPLIED CAS 冲突超限", cardID)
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
		return &nervv1.OpResult{
			Key:       proto.Clone(key).(*nervv1.OpKey),
			Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN,
			ErrorCode: nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
			Reason:    "读取持久化控制操作记录失败",
		}, nil
	} else if ok && storedRes != nil {
		return storedRes, nil
	}
	if matched, mErr := b.findAllDecidedCardsForOpKey(ctx, key); mErr != nil || len(matched) >= 1 {
		return &nervv1.OpResult{
			Key:       proto.Clone(key).(*nervv1.OpKey),
			Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN,
			ErrorCode: nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
			Reason:    "发现历史已决卡片但控制回执缺失（LEGACY_MISSING_RECEIPT）",
		}, nil
	}
	return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到操作记录")
}

func (b *appBackend) ExplainAgent(ctx context.Context, agentID string) (*nervv1.AgentExplanation, error) {
	// S-03：强验调用方 Owner 隔离，禁止跨 Owner 窥探他人 Agent 白盒诊断详情！
	var viewer *nervv1.Principal
	if ac, ok := gateway.AuthFromContext(ctx); ok && ac.Principal != nil {
		viewer = ac.Principal
		if viewer.GetOwnerId() != "" {
			if ownerID, found := b.lookupAgentOwner(ctx, agentID); found && ownerID != "" && ownerID != viewer.GetOwnerId() {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 查看他人 Agent %s 的白盒诊断详情", agentID)
			}
		}
	}
	if b.rt != nil {
		exp, err := b.rt.Runner.Explain(ctx, agentID)
		if err == nil {
			return exp, nil
		}
		if spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
			return nil, err
		}
	}
	return b.explainAgentViaRemoteOrKV(ctx, viewer, agentID)
}

func (b *appBackend) GetCacheMetrics(_ context.Context, _ *nervv1.GetCacheMetricsRequest) (*nervv1.GetCacheMetricsResponse, error) {
	return &nervv1.GetCacheMetricsResponse{}, nil
}

// ---------------- FederationBackend ----------------

func proposeRequestDigest(req *nervv1.ProposeRequest) string {
	var expNs int64
	if req.GetExpiresAt() != nil {
		expNs = req.GetExpiresAt().AsTime().UnixNano()
	}
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%d\x00%s\x00%d\x00%d\x00", req.GetResourceKind(), req.GetResourceKey(), req.GetBaseRev(), expNs)
	h.Write(req.GetTypedDelta())
	return hex.EncodeToString(h.Sum(nil))
}

func (b *appBackend) proposalConfigFor(ctx context.Context, kind nervv1.GovernedResourceKind, resourceKey string, proposer *nervv1.Principal) policy.ProposalConfig {
	proposerOwner := ""
	if proposer != nil {
		proposerOwner = strings.TrimSpace(proposer.GetOwnerId())
		if proposerOwner == "" {
			proposerOwner = strings.TrimSpace(proposer.GetSubjectId())
		}
	}
	cfg := policy.ProposalConfig{
		AuthorityOwnerID: proposerOwner,
		Rules:            make(map[string]policy.GovernanceRule),
	}
	if kind == nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_SWARM_BRIEF && resourceKey != "" {
		signers := []string{}
		if proposer != nil && proposer.GetSubjectId() != "" {
			signers = append(signers, proposer.GetSubjectId())
		} else if proposerOwner != "" {
			signers = append(signers, proposerOwner)
		}
		for _, k := range b.listBucketKeys(ctx, kvBucketAgents) {
			var ag nervv1.Agent
			if err := b.getProtoKV(ctx, kvBucketAgents, k, &ag); err == nil &&
				ag.GetSwarmId() == resourceKey &&
				ag.GetOwnerId() != "" &&
				!slices.Contains(signers, ag.GetOwnerId()) &&
				ag.GetOwnerId() != proposerOwner {
				signers = append(signers, ag.GetOwnerId())
			}
		}
		if len(signers) > 0 {
			cfg.Rules[fmt.Sprintf("%d:%s", int32(kind), resourceKey)] = policy.GovernanceRule{
				RequiredSigners: signers,
				Threshold:       len(signers),
			}
		}
	}
	return cfg
}

func (b *appBackend) Propose(ctx context.Context, req *nervv1.ProposeRequest) (*nervv1.ProposeResponse, error) {
	reqDigest := proposeRequestDigest(req)
	opKVKey, claimRev, cachedOp, cErr := b.claimControlOp(ctx, "propose", req.GetOpKey(), reqDigest)
	if cErr != nil {
		return nil, cErr
	}
	if cachedOp != nil && len(cachedOp.ProposeRespPB) > 0 {
		var cached nervv1.ProposeResponse
		if proto.Unmarshal(cachedOp.ProposeRespPB, &cached) == nil {
			return &cached, nil
		}
	}
	committed := false
	defer func() {
		if !committed {
			b.releaseControlOp(opKVKey, claimRev)
		}
	}()

	proposer := b.principalFor(ctx, req.GetOpKey())
	proposerOwner := proposer.GetOwnerId()
	if proposerOwner == "" {
		proposerOwner = proposer.GetSubjectId()
	}
	propCfg := b.proposalConfigFor(ctx, req.GetResourceKind(), req.GetResourceKey(), proposer)
	rule, _, rErr := policy.ResolveProposalRule(propCfg, nil, req.GetResourceKind(), req.GetResourceKey(), req.GetTypedDelta(), proposerOwner)
	if rErr != nil {
		return nil, rErr
	}
	requiredSigners := slices.Clone(rule.RequiredSigners)
	if len(requiredSigners) == 0 {
		requiredSigners = []string{proposer.GetSubjectId()}
	}

	id := "chg_" + uuid.NewString()[:8]
	digest := sha256.Sum256(req.GetTypedDelta())
	expiresAt := req.GetExpiresAt()
	if expiresAt == nil {
		expiresAt = timestamppb.New(time.Now().UTC().Add(15 * time.Minute))
	}
	prop := &nervv1.ProposalChange{
		ChangeId:        id,
		ResourceKind:    req.GetResourceKind(),
		ResourceKey:     req.GetResourceKey(),
		BaseRev:         req.GetBaseRev(),
		TypedDelta:      slices.Clone(req.GetTypedDelta()),
		ChangeDigest:    digest[:],
		GovernanceRev:   1,
		SignerSetRev:    1,
		RequiredSigners: requiredSigners,
		State:           nervv1.ProposalState_PROPOSAL_STATE_PROPOSED,
		ExpiresAt:       expiresAt,
		CreatedAt:       timestamppb.Now(),
	}
	rawProp, err := proto.Marshal(prop)
	if err != nil {
		return nil, err
	}
	if _, err := b.kvStore().Create(ctx, kvBucketProposals, id, rawProp); err != nil {
		return nil, err
	}
	b.appendKVIndex(ctx, kvBucketProposals, id)

	reqPresence := nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND
	if b.cfg.LocalTrustOnly {
		reqPresence = nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY
	}
	openedCardIDs := make([]string, 0, len(requiredSigners))
	myCardID := ""
	for idx, signer := range requiredSigners {
		cardID := fmt.Sprintf("card_prop_%s_%d", id, idx)
		ownerID := signer
		if signer == proposer.GetSubjectId() && proposer.GetOwnerId() != "" {
			ownerID = proposer.GetOwnerId()
		}
		if ownerID == proposer.GetOwnerId() || ownerID == proposer.GetSubjectId() ||
			signer == proposer.GetOwnerId() || signer == proposer.GetSubjectId() {
			myCardID = cardID
		}
		nonce := make([]byte, 16)
		_, _ = rand.Read(nonce)
		cardDigest, dErr := spi.ComputeActionDigest(
			"sign_proposal",
			append([]byte(id+"\x00"+signer+"\x00"), req.GetTypedDelta()...),
			req.GetBaseRev(),
			1,
			nonce,
			expiresAt.AsTime().UnixNano(),
		)
		if dErr != nil {
			return nil, dErr
		}
		shortCode := strings.ToUpper(hex.EncodeToString(nonce[:2]) + "-" + hex.EncodeToString(nonce[2:4]))
		card := &nervv1.PendingConfirmationCard{
			CardId:           cardID,
			CardRev:          1,
			Kind:             nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF,
			State:            nervv1.CardState_CARD_STATE_OPEN,
			OwnerId:          ownerID,
			AuthorityId:      b.cfg.AuthorityID,
			AuthorityName:    b.cfg.AuthorityName,
			ShortCode:        shortCode,
			ActionType:       "sign_proposal",
			SovereignClass:   nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_RELAX_GOVERNANCE_OR_CROSS_OWNER,
			ActionDigest:     cardDigest,
			ResourceRev:      req.GetBaseRev(),
			PolicyRev:        1,
			Nonce:            nonce,
			RequiredPresence: reqPresence,
			LocalTrustOnly:   b.cfg.LocalTrustOnly,
			RequiredSigners:  slices.Clone(requiredSigners),
			RenderedParams: []*nervv1.RenderedParamLine{
				{Label: "change_id", NewValue: id, Critical: true},
				{Label: "resource_kind", NewValue: req.GetResourceKind().String(), Critical: true},
				{Label: "resource_key", NewValue: req.GetResourceKey(), Critical: true},
				{Label: "required_signers", NewValue: strings.Join(requiredSigners, ", "), Critical: true},
			},
			Options: []*nervv1.PermissionOption{
				{OptionId: "approve", Label: "同意签署提案"},
				{OptionId: "reject", Label: "拒绝提案"},
			},
			ExpiresAt: expiresAt,
			CreatedAt: timestamppb.Now(),
		}
		rawPropCard, err := encodeCardRecord(&storedCardRecord{Card: card, ProposalChangeID: id})
		if err != nil {
			return nil, err
		}
		if _, err := b.kvStore().Create(ctx, kvBucketCards, cardID, rawPropCard); err != nil {
			return nil, err
		}
		b.appendKVIndex(ctx, kvBucketCards, cardID)
		openedCardIDs = append(openedCardIDs, cardID)
	}
	b.mu.Lock()
	b.proposalKeys[id] = struct{}{}
	for _, cid := range openedCardIDs {
		b.cardKeys[cid] = struct{}{}
	}
	b.mu.Unlock()

	opRes := b.recordAcceptedOp(req.GetOpKey())
	resp := &nervv1.ProposeResponse{
		Result:        opRes,
		Proposal:      prop,
		OpenedCardIds: openedCardIDs,
		MyCardId:      myCardID,
	}
	if opKVKey != "" {
		opPB, _ := proto.Marshal(opRes)
		respPB, _ := proto.Marshal(resp)
		if err := b.commitControlOp(ctx, opKVKey, claimRev, storedControlOp{
			Kind:          "propose",
			RequestDigest: reqDigest,
			OpResultPB:    opPB,
			ProposeRespPB: respPB,
		}); err != nil {
			return nil, err
		}
		committed = true
	}
	return resp, nil
}

func signProposalRequestDigest(req *nervv1.SignProposalRequest) string {
	sum := sha256.Sum256([]byte(req.GetChangeId() + "\x00" + req.GetCardId()))
	return hex.EncodeToString(sum[:])
}

func (b *appBackend) SignProposal(ctx context.Context, req *nervv1.SignProposalRequest) (*nervv1.SignProposalResponse, error) {
	kv := b.kvStore()
	if kv == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪")
	}
	reqDigest := signProposalRequestDigest(req)
	opKVKey, claimRev, cachedOp, cErr := b.claimControlOp(ctx, "sign_proposal", req.GetOpKey(), reqDigest)
	if cErr != nil {
		return nil, cErr
	}
	if cachedOp != nil && len(cachedOp.SignProposalRespPB) > 0 {
		var cached nervv1.SignProposalResponse
		if proto.Unmarshal(cachedOp.SignProposalRespPB, &cached) == nil {
			return &cached, nil
		}
	}
	committed := false
	defer func() {
		if !committed {
			b.releaseControlOp(opKVKey, claimRev)
		}
	}()

	caller := b.principalFor(ctx, req.GetOpKey())
	entry0, err := kv.Get(ctx, kvBucketProposals, req.GetChangeId())
	if err != nil {
		if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "提案 %s 不存在", req.GetChangeId())
		}
		return nil, err
	}
	var initProp nervv1.ProposalChange
	if err := proto.Unmarshal(entry0.Value, &initProp); err != nil {
		return nil, err
	}
	signer := caller.GetSubjectId()
	if !slices.Contains(initProp.RequiredSigners, signer) && slices.Contains(initProp.RequiredSigners, caller.GetOwnerId()) {
		signer = caller.GetOwnerId()
	}
	idx := slices.Index(initProp.RequiredSigners, signer)
	if idx < 0 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "调用方 %s 不在提案 %s 的法定签字人清单中", signer, initProp.GetChangeId())
	}
	signerCardID := fmt.Sprintf("card_prop_%s_%d", initProp.GetChangeId(), idx)
	if req.GetCardId() != "" && req.GetCardId() != signerCardID {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "SignProposal 传入的 card_id %s 与本人提案签字卡 %s 不一致", req.GetCardId(), signerCardID)
	}
	if initProp.GetState() != nervv1.ProposalState_PROPOSAL_STATE_PROPOSED {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "提案 %s 已处于非待签状态 %s，拒绝签署", initProp.GetChangeId(), initProp.GetState())
	}

	// 步骤 1：CAS 锁定本人签字卡 OPEN -> DECIDED(approve)
	cardLocked := false
	for attempt := 0; attempt < 8; attempt++ {
		cRec, cRev, cErr := b.loadCardRecord(ctx, signerCardID)
		if cErr != nil {
			if isCardDefinitivelyNotFound(cErr) {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "提案 %s 关联签字卡 %s 不存在", initProp.GetChangeId(), signerCardID)
			}
			return nil, cErr
		}
		if cRec == nil || cRec.Card == nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "提案 %s 关联签字卡 %s 内容为空", initProp.GetChangeId(), signerCardID)
		}
		if cRec.Card.GetState() != nervv1.CardState_CARD_STATE_OPEN {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "提案签字卡 %s 已非 OPEN 状态: %s", signerCardID, cRec.Card.GetState())
		}
		cRec.Card.State = nervv1.CardState_CARD_STATE_DECIDED
		cRec.Card.CardRev++
		cRec.DecisionOptionID = "approve"
		if req.GetOpKey() != nil {
			if kpb, kErr := proto.Marshal(req.GetOpKey()); kErr == nil {
				cRec.DecideOpKeyPB = kpb
			}
		}
		rawCard, eErr := encodeCardRecord(cRec)
		if eErr != nil {
			return nil, eErr
		}
		if _, uErr := kv.Update(ctx, kvBucketCards, signerCardID, rawCard, cRev); uErr != nil {
			if spi.ErrorCodeOf(uErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
				continue
			}
			return nil, uErr
		}
		cardLocked = true
		break
	}
	if !cardLocked {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "锁定提案签字卡 %s CAS 冲突超限", signerCardID)
	}

	// 步骤 2：CAS 记票并检查法定人数
	var finalProp *nervv1.ProposalChange
	propUpdated := false
	for attempt := 0; attempt < 16; attempt++ {
		entry, err := kv.Get(ctx, kvBucketProposals, req.GetChangeId())
		if err != nil {
			return nil, err
		}
		prop := &nervv1.ProposalChange{}
		if err := proto.Unmarshal(entry.Value, prop); err != nil {
			return nil, err
		}
		if prop.GetState() != nervv1.ProposalState_PROPOSAL_STATE_PROPOSED {
			_ = b.markCardTerminalStateCASStrict(ctx, signerCardID, nervv1.CardState_CARD_STATE_CANCELLED)
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "提案 %s 已处于非待签状态 %s，签字卡 %s 已取消", prop.GetChangeId(), prop.GetState(), signerCardID)
		}
		if !slices.Contains(prop.SignedBy, signer) {
			prop.SignedBy = append(prop.SignedBy, signer)
		}
		propCfg := b.proposalConfigFor(ctx, prop.GetResourceKind(), prop.GetResourceKey(), caller)
		if policy.CheckProposalQuorum(propCfg, nil, prop, prop.SignedBy) ||
			(len(prop.RequiredSigners) > 0 && len(prop.SignedBy) >= len(prop.RequiredSigners)) {
			prop.State = nervv1.ProposalState_PROPOSAL_STATE_COMMITTED
		}
		raw, err := proto.Marshal(prop)
		if err != nil {
			return nil, err
		}
		if _, uErr := kv.Update(ctx, kvBucketProposals, prop.GetChangeId(), raw, entry.Revision); uErr != nil {
			if spi.ErrorCodeOf(uErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
				continue
			}
			return nil, uErr
		}
		finalProp = prop
		propUpdated = true
		break
	}
	if !propUpdated {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "签署提案 %s CAS 并发冲突超限", req.GetChangeId())
	}
	if finalProp != nil && finalProp.GetState() == nervv1.ProposalState_PROPOSAL_STATE_COMMITTED {
		if err := b.applyCommittedProposalEffect(ctx, finalProp); err != nil {
			return nil, err
		}
	}

	// 步骤 3：推进签字卡 DECIDED -> APPLIED
	if err := b.markCardTerminalStateCASStrict(ctx, signerCardID, nervv1.CardState_CARD_STATE_APPLIED); err != nil {
		return nil, fmt.Errorf("推进提案签字卡 %s 至 APPLIED 失败: %w", signerCardID, err)
	}

	opRes := b.recordAcceptedOp(req.GetOpKey())
	resp := &nervv1.SignProposalResponse{Result: opRes, Proposal: finalProp}
	if opKVKey != "" {
		opPB, _ := proto.Marshal(opRes)
		respPB, _ := proto.Marshal(resp)
		if err := b.commitControlOp(ctx, opKVKey, claimRev, storedControlOp{
			Kind:               "sign_proposal",
			CardID:             signerCardID,
			RequestDigest:      reqDigest,
			OpResultPB:         opPB,
			SignProposalRespPB: respPB,
		}); err != nil {
			return nil, err
		}
		committed = true
	}
	return resp, nil
}

func (b *appBackend) GetProposal(ctx context.Context, req *nervv1.GetProposalRequest) (*nervv1.GetProposalResponse, error) {
	var prop nervv1.ProposalChange
	if err := b.getProtoKV(ctx, kvBucketProposals, req.GetChangeId(), &prop); err != nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "提案 %s 不存在", req.GetChangeId())
	}
	return &nervv1.GetProposalResponse{Proposal: &prop}, nil
}

func grantDelegationRequestDigest(req *nervv1.GrantDelegationRequest) string {
	raw, _ := proto.Marshal(req.GetDelegation())
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (b *appBackend) GrantDelegation(ctx context.Context, req *nervv1.GrantDelegationRequest) (*nervv1.GrantDelegationResponse, error) {
	reqDigest := grantDelegationRequestDigest(req)
	opKVKey, claimRev, cachedOp, cErr := b.claimControlOp(ctx, "grant_delegation", req.GetOpKey(), reqDigest)
	if cErr != nil {
		return nil, cErr
	}
	if cachedOp != nil && len(cachedOp.GrantDelegationRespPB) > 0 {
		var cached nervv1.GrantDelegationResponse
		if proto.Unmarshal(cachedOp.GrantDelegationRespPB, &cached) == nil {
			return &cached, nil
		}
	}
	committed := false
	defer func() {
		if !committed {
			b.releaseControlOp(opKVKey, claimRev)
		}
	}()

	d := proto.Clone(req.GetDelegation()).(*nervv1.Delegation)
	if d.GetDelegationId() == "" {
		d.DelegationId = "del_" + uuid.NewString()[:8]
	}
	caller := b.principalFor(ctx, req.GetOpKey())
	if d.GetOwnerId() == "" {
		d.OwnerId = caller.GetOwnerId()
	}

	nextRev := d.GetDelegationRev() + 1
	if kv := b.kvStore(); kv != nil {
		if dEntry, gErr := kv.Get(ctx, kvBucketDelegations, d.GetDelegationId()); gErr == nil {
			curRec, dErr := decodeDelegationRecord(dEntry.Value)
			if dErr != nil {
				return nil, dErr
			}
			nextRev = max(d.GetDelegationRev(), curRec.DelegationRev, curRec.RevokedRev) + 1
		} else if !isCardDefinitivelyNotFound(gErr) {
			return nil, gErr
		}
	}
	d.DelegationRev = nextRev

	// 签发委托必须先创建 OPEN 主权签字卡，审批通过后才写入活跃委托表。
	rawDel, err := proto.Marshal(d)
	if err != nil {
		return nil, err
	}
	cardID := "card_del_" + uuid.NewString()[:8]
	nonce := make([]byte, 16)
	_, _ = rand.Read(nonce)
	expires := time.Now().UTC().Add(15 * time.Minute)
	digest, err := spi.ComputeActionDigest("grant_delegation", rawDel, d.GetDelegationRev(), 1, nonce, expires.UnixNano())
	if err != nil {
		return nil, err
	}
	shortCode := strings.ToUpper(hex.EncodeToString(nonce[:2]) + "-" + hex.EncodeToString(nonce[2:4]))
	reqPresence := nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND
	if b.cfg.LocalTrustOnly {
		reqPresence = nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY
	}
	card := &nervv1.PendingConfirmationCard{
		CardId:           cardID,
		CardRev:          1,
		Kind:             nervv1.BlockedKind_BLOCKED_KIND_SOVEREIGN_SIGNOFF,
		State:            nervv1.CardState_CARD_STATE_OPEN,
		OwnerId:          d.GetOwnerId(),
		AuthorityId:      b.cfg.AuthorityID,
		AuthorityName:    b.cfg.AuthorityName,
		ShortCode:        shortCode,
		ActionType:       "grant_delegation",
		SovereignClass:   nervv1.SovereignActionClass_SOVEREIGN_ACTION_CLASS_RELAX_GOVERNANCE_OR_CROSS_OWNER,
		ActionDigest:     digest,
		ResourceRev:      d.GetDelegationRev(),
		PolicyRev:        1,
		Nonce:            nonce,
		RequiredPresence: reqPresence,
		LocalTrustOnly:   b.cfg.LocalTrustOnly,
		RequiredSigners:  []string{d.GetOwnerId()},
		RenderedParams: []*nervv1.RenderedParamLine{
			{Label: "delegation_id", NewValue: d.GetDelegationId(), Critical: true},
			{Label: "owner_id", NewValue: d.GetOwnerId(), Critical: true},
			{Label: "target_nodes", NewValue: strings.Join(d.GetTargetNodes(), ", "), Critical: true},
		},
		Options: []*nervv1.PermissionOption{
			{OptionId: "approve", Label: "批准签发委托"},
			{OptionId: "reject", Label: "拒绝签发委托"},
		},
		ExpiresAt: timestamppb.New(expires),
		CreatedAt: timestamppb.Now(),
	}
	rawCard, err := encodeCardRecord(&storedCardRecord{
		Card:                card,
		PendingDelegationPB: rawDel,
	})
	if err != nil {
		return nil, err
	}
	if _, err := b.kvStore().Create(ctx, kvBucketCards, cardID, rawCard); err != nil {
		return nil, err
	}
	b.appendKVIndex(ctx, kvBucketCards, cardID)
	b.mu.Lock()
	b.cardKeys[cardID] = struct{}{}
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

	opRes := b.recordAcceptedOp(req.GetOpKey())
	resp := &nervv1.GrantDelegationResponse{
		Result:        opRes,
		Delegation:    d,
		PendingCardId: cardID,
	}
	if opKVKey != "" {
		opPB, _ := proto.Marshal(opRes)
		respPB, _ := proto.Marshal(resp)
		if err := b.commitControlOp(ctx, opKVKey, claimRev, storedControlOp{
			Kind:                  "grant_delegation",
			CardID:                cardID,
			RequestDigest:         reqDigest,
			OpResultPB:            opPB,
			GrantDelegationRespPB: respPB,
		}); err != nil {
			return nil, err
		}
		committed = true
	}
	return resp, nil
}

func revokeDelegationRequestDigest(req *nervv1.RevokeDelegationRequest) string {
	sum := sha256.Sum256([]byte(req.GetDelegationId() + "\x00" + req.GetReason()))
	return hex.EncodeToString(sum[:])
}

func (b *appBackend) RevokeDelegation(ctx context.Context, req *nervv1.RevokeDelegationRequest) (*nervv1.RevokeDelegationResponse, error) {
	kv := b.kvStore()
	if kv == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪")
	}
	delID := req.GetDelegationId()
	if strings.TrimSpace(delID) == "" || strings.ContainsAny(delID, ":*>/\\ \t\r\n") {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "无效的 delegation_id: %q", delID)
	}
	reqDigest := revokeDelegationRequestDigest(req)
	opKVKey, claimRev, cachedOp, cErr := b.claimControlOp(ctx, "revoke_delegation", req.GetOpKey(), reqDigest)
	if cErr != nil {
		return nil, cErr
	}
	if cachedOp != nil && len(cachedOp.RevokeDelegationRespPB) > 0 {
		var cached nervv1.RevokeDelegationResponse
		if proto.Unmarshal(cachedOp.RevokeDelegationRespPB, &cached) == nil {
			return &cached, nil
		}
	}
	committed := false
	defer func() {
		if !committed {
			b.releaseControlOp(opKVKey, claimRev)
		}
	}()

	revokedDone := false
	for attempt := 0; attempt < 16; attempt++ {
		dEntry, gErr := kv.Get(ctx, kvBucketDelegations, delID)
		if gErr != nil {
			if spi.ErrorCodeOf(gErr) != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				return nil, fmt.Errorf("读取待撤销委托 %s 失败: %w", delID, gErr)
			}
			rawRec, mErr := encodeDelegationRecord(&storedDelegationRecord{
				DelegationRev: 1,
				Revoked:       true,
				RevokedRev:    1,
			})
			if mErr != nil {
				return nil, mErr
			}
			if _, cErr := kv.Create(ctx, kvBucketDelegations, delID, rawRec); cErr != nil {
				if spi.ErrorCodeOf(cErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
					continue
				}
				return nil, fmt.Errorf("写入委托 %s 撤销记录失败: %w", delID, cErr)
			}
			revokedDone = true
			break
		}
		curRec, dErr := decodeDelegationRecord(dEntry.Value)
		if dErr != nil {
			return nil, fmt.Errorf("解码待撤销委托 %s 失败: %w", delID, dErr)
		}
		rev := max(curRec.RevokedRev, curRec.DelegationRev, 1)
		curRec.Revoked = true
		curRec.DelegationPB = nil
		curRec.RevokedRev = rev
		curRec.DelegationRev = rev
		rawRec, mErr := encodeDelegationRecord(curRec)
		if mErr != nil {
			return nil, mErr
		}
		if _, uErr := kv.Update(ctx, kvBucketDelegations, delID, rawRec, dEntry.Revision); uErr != nil {
			if spi.ErrorCodeOf(uErr) == nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH {
				continue
			}
			return nil, fmt.Errorf("撤销委托 %s 失败: %w", delID, uErr)
		}
		revokedDone = true
		break
	}
	if !revokedDone {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "撤销委托 %s CAS 冲突超限", delID)
	}
	if _, err := b.bumpPolicyRevStrict(ctx); err != nil {
		return nil, fmt.Errorf("撤销委托 %s 推进 policy_rev 失败: %w", delID, err)
	}
	b.mu.Lock()
	delete(b.delegationKeys, delID)
	b.mu.Unlock()

	opRes := b.recordAcceptedOp(req.GetOpKey())
	resp := &nervv1.RevokeDelegationResponse{Result: opRes}
	if opKVKey != "" {
		opPB, _ := proto.Marshal(opRes)
		respPB, _ := proto.Marshal(resp)
		if err := b.commitControlOp(ctx, opKVKey, claimRev, storedControlOp{
			Kind:                   "revoke_delegation",
			RequestDigest:          reqDigest,
			OpResultPB:             opPB,
			RevokeDelegationRespPB: respPB,
		}); err != nil {
			return nil, err
		}
		committed = true
	}
	return resp, nil
}

func (b *appBackend) ListDelegations(ctx context.Context, req *nervv1.ListDelegationsRequest) (*nervv1.ListDelegationsResponse, error) {
	viewerOwner := ""
	if ac, ok := gateway.AuthFromContext(ctx); ok && ac.Principal != nil {
		viewerOwner = ac.Principal.GetOwnerId()
	}
	filterOwner := strings.TrimSpace(req.GetOwnerId())
	if viewerOwner != "" {
		if filterOwner == "" {
			filterOwner = viewerOwner
		} else if filterOwner != viewerOwner {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 查询他人节点委托列表")
		}
	}

	seen := make(map[string]struct{})
	b.mu.RLock()
	for k := range b.delegationKeys {
		seen[k] = struct{}{}
	}
	b.mu.RUnlock()
	for _, k := range b.listBucketKeys(ctx, kvBucketDelegations) {
		seen[k] = struct{}{}
	}
	var out []*nervv1.Delegation
	if kv := b.kvStore(); kv != nil {
		for k := range seen {
			entry, err := kv.Get(ctx, kvBucketDelegations, k)
			if err != nil {
				continue
			}
			rec, err := decodeDelegationRecord(entry.Value)
			if err != nil || rec.Revoked || len(rec.DelegationPB) == 0 {
				continue
			}
			var d nervv1.Delegation
			if proto.Unmarshal(rec.DelegationPB, &d) == nil {
				if filterOwner == "" || d.GetOwnerId() == filterOwner {
					out = append(out, &d)
				}
			}
		}
	}
	return &nervv1.ListDelegationsResponse{Delegations: out}, nil
}

func revokePeerRequestDigest(req *nervv1.RevokePeerRequest) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%d\x00%s", req.GetPeerOwnerId(), req.GetExpectedAuthEpoch(), req.GetReason())))
	return hex.EncodeToString(sum[:])
}

func (b *appBackend) RevokePeer(ctx context.Context, req *nervv1.RevokePeerRequest) (*nervv1.RevokePeerResponse, error) {
	kv := b.kvStore()
	if kv == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪")
	}
	peerID := strings.TrimSpace(req.GetPeerOwnerId())
	if peerID == "" || peerID == "_index" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "peer_owner_id 不能为空或保留标识 _index")
	}
	reqDigest := revokePeerRequestDigest(req)
	opKVKey, claimRev, cachedOp, cErr := b.claimControlOp(ctx, "revoke_peer", req.GetOpKey(), reqDigest)
	if cErr != nil {
		return nil, cErr
	}
	if cachedOp != nil && len(cachedOp.RevokePeerRespPB) > 0 {
		var cached nervv1.RevokePeerResponse
		if proto.Unmarshal(cachedOp.RevokePeerRespPB, &cached) == nil {
			return &cached, nil
		}
	}

	peerMu := b.revokePeerLock(peerID)
	peerMu.Lock()
	defer peerMu.Unlock()

	committed := false
	defer func() {
		if !committed {
			b.releaseControlOp(opKVKey, claimRev)
		}
	}()

	curSt, curKVRev, curErr := b.loadRevocationRecord(ctx, peerID)
	if curErr != nil && !isCardDefinitivelyNotFound(curErr) {
		return nil, fmt.Errorf("读取 Peer %s 撤权状态失败: %w", peerID, curErr)
	}
	var curEpoch uint64
	if curErr == nil && curSt != nil {
		curEpoch = curSt.GetAuthEpoch()
	}
	if curEpoch != 0 && req.GetExpectedAuthEpoch() != 0 && req.GetExpectedAuthEpoch() != curEpoch {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
			"撤权代次失配：期望 %d，当前 %d", req.GetExpectedAuthEpoch(), curEpoch)
	}
	nextEpoch := curEpoch + 1
	if curEpoch == 0 && req.GetExpectedAuthEpoch() > 0 {
		nextEpoch = req.GetExpectedAuthEpoch() + 1
	}

	if _, err := b.bumpPolicyRevStrict(ctx); err != nil {
		return nil, fmt.Errorf("撤销 Peer %s 推进 policy_rev 失败: %w", peerID, err)
	}

	receipt, _ := b.transport.DisconnectPeerSessions(ctx, peerID, nextEpoch)
	st := &nervv1.RevocationStatus{
		AuthorityId:  b.cfg.AuthorityID,
		PeerOwnerId:  peerID,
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
	raw, err := encodeRevocationRecord(st)
	if err != nil {
		return nil, err
	}
	if curErr != nil {
		if _, err := kv.Create(ctx, kvBucketRevocations, peerID, raw); err != nil {
			return nil, err
		}
	} else {
		if _, err := kv.Update(ctx, kvBucketRevocations, peerID, raw, curKVRev); err != nil {
			return nil, err
		}
	}
	b.appendKVIndex(ctx, kvBucketRevocations, peerID)
	b.mu.Lock()
	b.revocationKeys[peerID] = struct{}{}
	b.mu.Unlock()
	b.notifyPeerRevokedStream(peerID, st.GetAuthEpoch())

	opRes := b.recordAcceptedOp(req.GetOpKey())
	resp := &nervv1.RevokePeerResponse{Result: opRes, Status: st}
	if opKVKey != "" {
		opPB, _ := proto.Marshal(opRes)
		respPB, _ := proto.Marshal(resp)
		if err := b.commitControlOp(ctx, opKVKey, claimRev, storedControlOp{
			Kind:             "revoke_peer",
			RequestDigest:    reqDigest,
			OpResultPB:       opPB,
			RevokePeerRespPB: respPB,
		}); err != nil {
			return nil, err
		}
		committed = true
	}
	return resp, nil
}

func encodeRevocationRecord(st *nervv1.RevocationStatus) ([]byte, error) {
	return proto.Marshal(st)
}

func decodeRevocationRecord(raw []byte) (*nervv1.RevocationStatus, error) {
	if len(raw) > 0 && raw[0] == '{' {
		var legacy struct {
			StatusPB []byte `json:"status_pb"`
		}
		if err := json.Unmarshal(raw, &legacy); err != nil {
			return nil, err
		}
		st := &nervv1.RevocationStatus{}
		if len(legacy.StatusPB) > 0 {
			if err := proto.Unmarshal(legacy.StatusPB, st); err != nil {
				return nil, err
			}
		}
		return st, nil
	}
	st := &nervv1.RevocationStatus{}
	if err := proto.Unmarshal(raw, st); err != nil {
		return nil, err
	}
	return st, nil
}

func (b *appBackend) loadRevocationRecord(ctx context.Context, peerID string) (*nervv1.RevocationStatus, uint64, error) {
	kv := b.kvStore()
	if kv == nil {
		return nil, 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "KVStore 未就绪")
	}
	entry, err := kv.Get(ctx, kvBucketRevocations, peerID)
	if err != nil {
		return nil, 0, err
	}
	st, err := decodeRevocationRecord(entry.Value)
	if err != nil {
		return nil, 0, err
	}
	if st.GetAuthEpoch() == 0 {
		return nil, entry.Revision, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "Peer %s 尚无已提交撤权状态", peerID)
	}
	return st, entry.Revision, nil
}

func (b *appBackend) revokePeerLock(peerID string) *sync.Mutex {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.revokePeerMu == nil {
		b.revokePeerMu = make(map[string]*sync.Mutex)
	}
	m, ok := b.revokePeerMu[peerID]
	if !ok {
		m = &sync.Mutex{}
		b.revokePeerMu[peerID] = m
	}
	return m
}

func (b *appBackend) HandlesPeerRevokeStreamInvalidation() bool {
	return true
}

func (b *appBackend) GetRevocationStatus(ctx context.Context, req *nervv1.GetRevocationStatusRequest) (*nervv1.GetRevocationStatusResponse, error) {
	st, _, err := b.loadRevocationRecord(ctx, req.GetPeerOwnerId())
	if err != nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到撤权记录: %s", req.GetPeerOwnerId())
	}
	return &nervv1.GetRevocationStatusResponse{Status: st}, nil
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
	if err != nil || home == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "无法定位用户目录以加载 Owner Profile %q", name)
	}
	p := filepath.Join(home, ".config", "nerv", "profiles", name+".toml")
	raw, readErr := os.ReadFile(p)
	if readErr != nil {
		// S2-P1-06：显式指定的非默认 Profile 缺失或不可读时必须返回确定性错误，绝不静默回退内建 local Profile！
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "读取指定 Owner Profile %q 失败: %v", name, readErr)
	}
	return raw, nil
}
