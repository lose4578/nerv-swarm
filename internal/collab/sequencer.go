package collab

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// unmarshalPayload 兼容 Protobuf 二进制与 ProtoJSON 载荷编码（不静默忽略非法输入）。
func unmarshalPayload(data []byte, m proto.Message) error {
	if err := proto.Unmarshal(data, m); err == nil {
		return nil
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) > 0 && trimmed[0] == '{' {
		return protojson.Unmarshal(trimmed, m)
	}
	return proto.Unmarshal(data, m)
}

// RecoverStream 启动核验指定权威流的链式 event_digest 前缀与外部期望检查点。
// 若检测到截断、同长异尾分叉或中段篡改，立即置位 recoveryRequired 并冻结一切副作用。
func (e *Engine) RecoverStream(ctx context.Context, sk *nervv1.StreamKey, expectedCheckpoint *nervv1.EventRef) error {
	if err := spi.ValidateStreamKey(sk); err != nil {
		return err
	}
	e.seqMu.Lock()
	defer e.seqMu.Unlock()
	return e.recoverStreamLocked(ctx, sk, expectedCheckpoint)
}

func (e *Engine) recoverStreamLocked(ctx context.Context, sk *nervv1.StreamKey, expectedCheckpoint *nervv1.EventRef) error {
	genesis, err := spi.GenesisDigest(sk)
	if err != nil {
		return err
	}
	// 分页读取至权威流尾，确保大流完整恢复（NEW-P0-03）。
	var events []*nervv1.CanonicalEnvelope
	var afterSeq uint64
	for {
		page, err := e.cfg.AuthorityLog.Read(ctx, sk, afterSeq, 10000)
		if err != nil {
			return err
		}
		if len(page) == 0 {
			break
		}
		events = append(events, page...)
		nextAfter := page[len(page)-1].GetRef().GetSeq()
		if nextAfter <= afterSeq {
			break
		}
		afterSeq = nextAfter
	}

	tailDigest, err := spi.VerifyEventChainAtTail(sk, genesis, 1, events, expectedCheckpoint)
	if err != nil {
		e.enterRecovery("链式 event_digest 与可信流尾校验失败: " + err.Error())
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "%s", e.recoveryReason)
	}

	// P1-14 根治：重放恢复与实时提交统一强制校验 required_features[]；
	// 遇不支持必选特性立即冻结并拒收，绝不折叠进 opLedger 返回 ACCEPTED！
	for _, ev := range events {
		if err := e.checkRequiredFeatures(ev.GetRequiredFeatures()); err != nil {
			e.enterRecovery("权威流事件包含不支持的必选特性: " + err.Error())
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_REQUIRED_FEATURE, "%s", err.Error())
		}
	}

	var tailSeq uint64
	if len(events) > 0 {
		tailSeq = events[len(events)-1].GetRef().GetSeq()
	}

	skID := streamKeyID(sk)
	// 温重启核验既有 projection.db 水位：若投影水位与权威流前缀一致，仅重放内存折叠态并跳过已投影前缀；
	// 若发现权威流相对投影被截断或同号分叉，立即进入 RECOVERY_REQUIRED 冻结副作用。
	var projectedSeq uint64
	if cp, cpErr := e.cfg.Projection.GetCheckpoint(ctx, skID); cpErr == nil {
		if cp.LastSeq > tailSeq {
			e.enterRecovery(fmt.Sprintf("权威流相对既有投影截断：权威尾 #%d < 投影水位 #%d", tailSeq, cp.LastSeq))
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "%s", e.recoveryReason)
		}
		if cp.LastSeq > 0 && !bytes.Equal(events[cp.LastSeq-1].GetRef().GetEventDigest(), cp.LastEventDigest) {
			e.enterRecovery(fmt.Sprintf("权威流 #%d 摘要与既有投影水位失配（疑似分叉）", cp.LastSeq))
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "%s", e.recoveryReason)
		}
		projectedSeq = cp.LastSeq
	} else if !errors.Is(cpErr, localstore.ErrNotFound) {
		return cpErr
	}

	e.streamTails[skID] = &streamTail{seq: tailSeq, digest: tailDigest}
	for _, ev := range events {
		if ev.GetRef().GetSeq() > projectedSeq {
			break
		}
		if err := e.foldMemoryLocked(ev); err != nil {
			return err
		}
	}
	if sk.GetScopeKind() == nervv1.ScopeKind_SCOPE_KIND_SWARM && projectedSeq > 0 {
		if err := e.syncLegacySwarmTasksLocked(ctx, skID, events[:projectedSeq], projectedSeq); err != nil {
			return err
		}
	}
	for _, ev := range events {
		if ev.GetRef().GetSeq() <= projectedSeq {
			continue
		}
		if err := e.foldMemoryLocked(ev); err != nil {
			return err
		}
		if err := e.projectEnvelope(ctx, ev); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) enterRecovery(reason string) {
	e.recoveryReason = reason
	e.recoveryRequired.Store(true)
}

// Submit 受理签名意图，在单写定序循环内完成永久 OpKey 幂等、M2 Decide/Apply、4 宫格裁决、链式追加与投影。
func (e *Engine) Submit(ctx context.Context, intent *nervv1.SignedIntent) (*nervv1.OpResult, error) {
	if intent == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "signed_intent 不能为空")
	}
	if err := spi.ValidateOpKey(intent.GetOpKey()); err != nil {
		return rejectedResult(intent.GetOpKey(), spi.ErrorCodeOf(err), err.Error()), nil
	}
	if e.recoveryRequired.Load() {
		return rejectedResult(intent.GetOpKey(), nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "权威流处于 RECOVERY_REQUIRED 冻结态"), nil
	}

	// 前向防降级：检查外层与内层 required_features[]。
	if err := e.checkRequiredFeatures(intent.GetRequiredFeatures()); err != nil {
		return rejectedResult(intent.GetOpKey(), nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_REQUIRED_FEATURE, err.Error()), nil
	}

	env := &nervv1.CanonicalEnvelope{}
	if err := proto.Unmarshal(intent.GetRawEnvelopeBytes(), env); err != nil {
		return rejectedResult(intent.GetOpKey(), nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 raw_envelope_bytes 失败: "+err.Error()), nil
	}
	if err := e.checkRequiredFeatures(env.GetRequiredFeatures()); err != nil {
		return rejectedResult(intent.GetOpKey(), nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_REQUIRED_FEATURE, err.Error()), nil
	}
	if env.GetOpId() == "" {
		env.OpId = intent.GetOpKey().GetOpId()
	}

	digest, err := spi.ComputeIntentDigest(env)
	if err != nil {
		return rejectedResult(intent.GetOpKey(), spi.ErrorCodeOf(err), err.Error()), nil
	}
	if len(intent.GetIntentDigest()) > 0 && !bytes.Equal(intent.GetIntentDigest(), digest) {
		return rejectedResult(intent.GetOpKey(), nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "signed_intent.intent_digest 与规范语义摘要不一致"), nil
	}
	env.IntentDigest = digest

	e.seqMu.Lock()
	defer e.seqMu.Unlock()

	if e.recoveryRequired.Load() {
		return rejectedResult(intent.GetOpKey(), nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "权威流处于 RECOVERY_REQUIRED 冻结态"), nil
	}

	// NEW-P0-03 纵深根治：若目标权威流尚未恢复且在底层日志中已非空，必须在幂等查账前强制全量恢复重建 opLedger，
	// 严禁任何非空权威流仅凭懒加载 Tail 就开放写入导致同完整 OpKey 重复落盘！
	if targetSK := env.GetTargetStream(); targetSK != nil {
		if _, loaded := e.streamTails[streamKeyID(targetSK)]; !loaded {
			if err := e.ensureNonEmptyStreamRecoveredLocked(ctx, targetSK); err != nil {
				code := spi.ErrorCodeOf(err)
				if code == nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
					return nil, err
				}
				return rejectedResult(intent.GetOpKey(), code, err.Error()), nil
			}
		}
	}

	// 1. 永久 OpKey + 全语义 intent_digest 幂等校验，并将完整 4 元组 OpKey 固化进已决信封（严禁借 meta 恢复，P1-13）。
	okey := opKeyID(intent.GetOpKey())
	if prev, ok := e.opLedger[okey]; ok {
		if bytes.Equal(prev.intentDigest, digest) {
			return proto.Clone(prev.result).(*nervv1.OpResult), nil
		}
		return rejectedResult(intent.GetOpKey(), nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "同 OpKey 但规范语义 intent_digest 冲突"), nil
	}
	env.OpKey = proto.Clone(intent.GetOpKey()).(*nervv1.OpKey)

	// 2. M2 零存储纯策略评估与裁决。
	if e.cfg.Policy != nil {
		dec := e.cfg.Policy.Evaluate(e.policySnap, env)
		if !dec.Allowed {
			code := dec.ErrorCode
			if code == nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
				code = nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED
			}
			return rejectedResult(intent.GetOpKey(), code, dec.Reason), nil
		}
		if isPolicyPayload(env.GetPayloadType()) {
			outcome := e.cfg.Policy.Decide(e.policySnap, env)
			if outcome.Rejected {
				code := outcome.ErrorCode
				if code == nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
					code = nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED
				}
				return rejectedResult(intent.GetOpKey(), code, outcome.Reason), nil
			}
			return e.commitDecidedBatchLocked(ctx, intent.GetOpKey(), digest, outcome.Events)
		}
	}

	// 3. M3 4 宫格领域裁决。
	decidedEvents, rejectCode, rejectReason, err := e.decideCollabLocked(ctx, env)
	if err != nil {
		return nil, err
	}
	if rejectCode != nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
		return rejectedResult(intent.GetOpKey(), rejectCode, rejectReason), nil
	}

	return e.commitDecidedBatchLocked(ctx, intent.GetOpKey(), digest, decidedEvents)
}

// Lookup 实现全系统唯一幂等与同范围鉴权查账（EffectAuthority）。
func (e *Engine) Lookup(_ context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error) {
	if err := spi.ValidateOpKey(key); err != nil {
		return nil, err
	}
	e.seqMu.Lock()
	defer e.seqMu.Unlock()

	entry, ok := e.opLedger[opKeyID(key)]
	if !ok {
		return rejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到该 OpKey 对应的历史操作记录"), nil
	}
	// 严格同范围鉴权：issuer / subject_id / target_scope 必须完全匹配。
	if entry.issuer != key.GetIssuer() || entry.subjectID != key.GetSubjectId() || entry.targetScope != key.GetTargetScope() {
		return rejectedResult(key, nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "无权查询他主体或他作用域的操作回执"), nil
	}
	return proto.Clone(entry.result).(*nervv1.OpResult), nil
}

func (e *Engine) checkRequiredFeatures(feats []string) error {
	for _, f := range feats {
		if !e.supportedFeatures[f] {
			return fmt.Errorf("不支持必选协议特性 %q", f)
		}
	}
	return nil
}

func isPolicyPayload(payloadType string) bool {
	return strings.HasPrefix(payloadType, "nerv.v1.Card") ||
		strings.HasPrefix(payloadType, "nerv.v1.Proposal") ||
		strings.HasPrefix(payloadType, "nerv.v1.Delegation") ||
		strings.HasPrefix(payloadType, "nerv.v1.PeerRevocation") ||
		strings.HasPrefix(payloadType, "nerv.v1.PeerCleanup") ||
		strings.HasPrefix(payloadType, "nerv.v1.NodeState") ||
		strings.HasPrefix(payloadType, "nerv.v1.EmergencyStop") ||
		payloadType == "nerv.v1.DecideCardRequest" ||
		payloadType == "nerv.v1.AnswerQuestionRequest" ||
		payloadType == "nerv.v1.PrepareSignRequestRequest" ||
		payloadType == "nerv.v1.ProposeRequest" ||
		payloadType == "nerv.v1.SignProposalRequest" ||
		payloadType == "nerv.v1.WithdrawProposalRequest" ||
		payloadType == "nerv.v1.GrantDelegationRequest" ||
		payloadType == "nerv.v1.RevokeDelegationRequest" ||
		payloadType == "nerv.v1.RevokePeerRequest" ||
		payloadType == "nerv.v1.UpdateNodeStateRequest"
}

// ensureNonEmptyStreamRecoveredLocked 核查尚未加载的目标权威流：若底层日志已存在历史事件，
// 强制立即执行全量 recoverStreamLocked 重建永久 opLedger，严禁跳过恢复直接写新事件（NEW-P0-03）。
func (e *Engine) ensureNonEmptyStreamRecoveredLocked(ctx context.Context, sk *nervv1.StreamKey) error {
	if err := spi.ValidateStreamKey(sk); err != nil {
		return err
	}
	tailRef, err := e.cfg.AuthorityLog.Tail(ctx, sk)
	if err != nil {
		if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
			return nil
		}
		return err
	}
	if tailRef == nil || tailRef.GetSeq() == 0 {
		return nil
	}
	return e.recoverStreamLocked(ctx, sk, nil)
}

func (e *Engine) ensureTailLocked(ctx context.Context, sk *nervv1.StreamKey, privateEscrow bool) (*streamTail, error) {
	id := streamKeyID(sk)
	if t, ok := e.streamTails[id]; ok {
		return t, nil
	}
	cfg := spi.AuthorityStreamConfig{
		StreamKey:     sk,
		Subjects:      []string{streamSubjectPrefix(sk, privateEscrow) + ".>"},
		DenyDelete:    true,
		DenyPurge:     true,
		AllowRollup:   false,
		DiscardNew:    true,
		SyncAlways:    true,
		PrivateEscrow: privateEscrow,
	}
	if err := e.cfg.AuthorityLog.EnsureStream(ctx, cfg); err != nil {
		return nil, err
	}
	tailRef, err := e.cfg.AuthorityLog.Tail(ctx, sk)
	if err != nil {
		return nil, err
	}
	if tailRef == nil || tailRef.GetSeq() == 0 {
		genesis, err := spi.GenesisDigest(sk)
		if err != nil {
			return nil, err
		}
		t := &streamTail{seq: 0, digest: genesis}
		e.streamTails[id] = t
		return t, nil
	}
	// NEW-P0-03：非私有非空权威流严禁仅读 Tail 就开放写入，必须先完成全量链校验与 opLedger 恢复！
	if !privateEscrow {
		if err := e.recoverStreamLocked(ctx, sk, nil); err != nil {
			return nil, err
		}
		if t, ok := e.streamTails[id]; ok {
			return t, nil
		}
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "非空权威流未完成恢复")
	}
	t := &streamTail{seq: tailRef.GetSeq(), digest: bytes.Clone(tailRef.GetEventDigest())}
	e.streamTails[id] = t
	return t, nil
}

func streamSubjectPrefix(sk *nervv1.StreamKey, privateEscrow bool) string {
	if privateEscrow {
		return fmt.Sprintf("nerv.%s.escrow.room.%s.e%d", sk.GetAuthorityId(), sk.GetScopeId(), sk.GetHomeEpoch())
	}
	switch sk.GetScopeKind() {
	case nervv1.ScopeKind_SCOPE_KIND_SWARM:
		return fmt.Sprintf("nerv.%s.swarm.%s.e%d", sk.GetAuthorityId(), sk.GetScopeId(), sk.GetHomeEpoch())
	case nervv1.ScopeKind_SCOPE_KIND_ROOM:
		return fmt.Sprintf("nerv.%s.room.%s.e%d", sk.GetAuthorityId(), sk.GetScopeId(), sk.GetHomeEpoch())
	case nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT:
		return fmt.Sprintf("nerv.%s.forum.project.%s.e%d", sk.GetAuthorityId(), sk.GetScopeId(), sk.GetHomeEpoch())
	case nervv1.ScopeKind_SCOPE_KIND_FORUM_GLOBAL:
		return fmt.Sprintf("nerv.%s.forum.global.e%d", sk.GetAuthorityId(), sk.GetHomeEpoch())
	default:
		return fmt.Sprintf("nerv.%s.unknown.%s.e%d", sk.GetAuthorityId(), sk.GetScopeId(), sk.GetHomeEpoch())
	}
}

func (e *Engine) appendEnvelopeLocked(ctx context.Context, env *nervv1.CanonicalEnvelope, privateEscrow bool) (*nervv1.EventRef, error) {
	sk := env.GetTargetStream()
	tail, err := e.ensureTailLocked(ctx, sk, privateEscrow)
	if err != nil {
		return nil, err
	}
	nextSeq := tail.seq + 1
	env.Ref = &nervv1.EventRef{
		StreamKey: proto.Clone(sk).(*nervv1.StreamKey),
		Seq:       nextSeq,
	}
	evDigest, err := spi.ComputeEventDigest(tail.digest, env)
	if err != nil {
		return nil, err
	}
	env.Ref.EventDigest = evDigest

	ref, err := e.cfg.AuthorityLog.Append(ctx, sk, tail.seq, env)
	if err != nil {
		return nil, err
	}
	tail.seq = ref.GetSeq()
	tail.digest = bytes.Clone(evDigest)
	env.Ref = ref
	return ref, nil
}

// isTwoStepBlindRevealBatch 判断事件批次是否为 Doc 01 协议定义的 blind_round 两步揭晓批次：
// 前导事件仅包含 room.commit / room.reveal_body（在翻面事件落盘前对读端严格不可见），末尾为原子翻面事件 ctl.room_round_revealed。
func isTwoStepBlindRevealBatch(envs []*nervv1.CanonicalEnvelope) bool {
	if len(envs) < 2 || envs[len(envs)-1].GetPayloadType() != PayloadRoomRevealed {
		return false
	}
	for _, ev := range envs[:len(envs)-1] {
		pt := ev.GetPayloadType()
		if pt != PayloadRoomCommit && pt != PayloadRoomRevealBody {
			return false
		}
	}
	return true
}

func (e *Engine) appendEnvelopesAtomicLocked(ctx context.Context, envs []*nervv1.CanonicalEnvelope, privateEscrow bool) ([]*nervv1.EventRef, error) {
	if len(envs) == 0 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "空事件批次不可提交")
	}
	if len(envs) == 1 {
		ref, err := e.appendEnvelopeLocked(ctx, envs[0], privateEscrow)
		if err != nil {
			return nil, err
		}
		return []*nervv1.EventRef{ref}, nil
	}

	sk := envs[0].GetTargetStream()
	if err := spi.ValidateStreamKey(sk); err != nil {
		return nil, err
	}
	skID := streamKeyID(sk)
	for i := 1; i < len(envs); i++ {
		if streamKeyID(envs[i].GetTargetStream()) != skID {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "跨流多事件不支持单流原子批提交，禁止非原子拆分")
		}
	}

	// P1-15 根治：
	// 1. 只要底层 AuthorityLog 实现 AtomicBatchAuthorityLog（如生产 NATSAuthorityLog / FakeAuthorityLog），
	//    一律走服务端全有或全无原子批提交；
	// 2. 若底层未实现原子批，仅 Doc 01 原生带不可见缓冲+最终翻面屏障的 blind_round 两步揭晓允许按两步协议顺序落盘
	//    （且在全部成功前严禁写 opLedger 或暴露明文）；其余一切多事件决定一律硬拒 UNSUPPORTED_FEATURE！
	atomicLog, ok := e.cfg.AuthorityLog.(spi.AtomicBatchAuthorityLog)
	if !ok {
		if !isTwoStepBlindRevealBatch(envs) {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "底层 AuthorityLog 未实现 AtomicBatchAuthorityLog，拒绝非原子拆分提交多事件决定")
		}
		refs := make([]*nervv1.EventRef, 0, len(envs))
		for _, ev := range envs {
			ref, err := e.appendEnvelopeLocked(ctx, ev, privateEscrow)
			if err != nil {
				return nil, err
			}
			refs = append(refs, ref)
		}
		return refs, nil
	}

	tail, err := e.ensureTailLocked(ctx, sk, privateEscrow)
	if err != nil {
		return nil, err
	}

	// 先在副本上预计算链式序号与摘要；AppendBatch 全部提交成功前严禁修改 tail 或原事件状态。
	curSeq := tail.seq
	curDigest := tail.digest
	prepared := make([]*nervv1.CanonicalEnvelope, len(envs))
	for i, ev := range envs {
		cp := proto.Clone(ev).(*nervv1.CanonicalEnvelope)
		curSeq++
		cp.Ref = &nervv1.EventRef{
			StreamKey: proto.Clone(sk).(*nervv1.StreamKey),
			Seq:       curSeq,
		}
		evDigest, err := spi.ComputeEventDigest(curDigest, cp)
		if err != nil {
			return nil, err
		}
		cp.Ref.EventDigest = evDigest
		prepared[i] = cp
		curDigest = evDigest
	}

	refs, err := atomicLog.AppendBatch(ctx, sk, tail.seq, prepared)
	if err != nil {
		return nil, err
	}
	if len(refs) != len(envs) {
		return nil, fmt.Errorf("原子批提交返回引用数量失配: got=%d want=%d", len(refs), len(envs))
	}

	tail.seq = refs[len(refs)-1].GetSeq()
	tail.digest = bytes.Clone(curDigest)
	for i := range envs {
		envs[i].Ref = refs[i]
	}
	return refs, nil
}

func (e *Engine) commitDecidedBatchLocked(ctx context.Context, opKey *nervv1.OpKey, intentDigest []byte, events []*nervv1.CanonicalEnvelope) (*nervv1.OpResult, error) {
	if len(events) == 0 {
		return rejectedResult(opKey, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "未产生任何可提交决定事件"), nil
	}
	// NEW-P0-03 / P1-13 根治：无条件将触发操作的完整 4 元组 OpKey 与规范 intent_digest 固化到首条主事件上
	//（含盲评提前揭晓、毕业等合成事件批次），保证任何重启 RecoverStream 均 100% 重建完整永久 opLedger！
	if opKey != nil && events[0].GetOpKey() == nil {
		events[0].OpKey = proto.Clone(opKey).(*nervv1.OpKey)
	}
	if len(intentDigest) > 0 && len(events[0].GetIntentDigest()) == 0 {
		events[0].IntentDigest = bytes.Clone(intentDigest)
	}
	// P1-15 根治：先全有或全无原子落盘全部事件，成功后再统一折叠、投影、写入 opLedger 与发布控制事件。
	// 若批提交失败或底层不支持原子批，绝不落盘半提交事件，也绝不污染内存态或 opLedger。
	refs, err := e.appendEnvelopesAtomicLocked(ctx, events, false)
	if err != nil {
		code := spi.ErrorCodeOf(err)
		if code == nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
			return nil, err
		}
		return rejectedResult(opKey, code, err.Error()), nil
	}

	primaryRef := refs[0]
	for _, ev := range events {
		if err := e.foldDecidedLocked(ctx, ev); err != nil {
			return nil, err
		}
		if e.cfg.ControlBus != nil && isPolicyPayload(ev.GetPayloadType()) {
			_ = e.cfg.ControlBus.PublishControl(ctx, fmt.Sprintf("nerv.%s.ctl.%s", e.cfg.AuthorityID, ev.GetPayloadType()), ev)
		}
	}

	receipt := &nervv1.Receipt{
		OpKey:         proto.Clone(opKey).(*nervv1.OpKey),
		EventRef:      proto.Clone(primaryRef).(*nervv1.EventRef),
		IntentDigest:  bytes.Clone(intentDigest),
		EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED,
		AuthorityId:   e.cfg.AuthorityID,
		IssuedAt:      timestamppb.New(e.now()),
		EffectEvidence: &nervv1.EffectEvidence{
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED,
			CommittedRef:  proto.Clone(primaryRef).(*nervv1.EventRef),
		},
	}
	res := &nervv1.OpResult{
		Key:     proto.Clone(opKey).(*nervv1.OpKey),
		Status:  nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Receipt: receipt,
	}
	e.opLedger[opKeyID(opKey)] = &opLedgerEntry{
		issuer:       opKey.GetIssuer(),
		subjectID:    opKey.GetSubjectId(),
		targetScope:  opKey.GetTargetScope(),
		intentDigest: bytes.Clone(intentDigest),
		result:       proto.Clone(res).(*nervv1.OpResult),
	}
	return res, nil
}

// decideCollabLocked 在单写定序循环内执行 4 宫格业务裁决，返回待原子追加的已决事件批次。
func (e *Engine) decideCollabLocked(ctx context.Context, env *nervv1.CanonicalEnvelope) ([]*nervv1.CanonicalEnvelope, nervv1.ErrorCode, string, error) {
	scopeRef, err := spi.FormatScopeRef(env.GetTargetStream())
	if err != nil {
		return nil, spi.ErrorCodeOf(err), err.Error(), nil
	}

	switch env.GetPayloadType() {
	case PayloadRoomCreated:
		ev := &nervv1.RoomCreatedEvent{}
		if err := proto.Unmarshal(env.GetPayload(), ev); err != nil {
			return nil, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 RoomCreatedEvent 失败", nil
		}
		if err := spi.ValidateScopeConfig(ev.GetConfig()); err != nil {
			return nil, spi.ErrorCodeOf(err), err.Error(), nil
		}
		if _, exists := e.rooms[scopeRef]; exists {
			return nil, nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "会议室已存在: " + scopeRef, nil
		}
		if ev.GetConfig().GetEscrowEnabled() {
			if _, err := e.ensureTailLocked(ctx, escrowStreamKey(env.GetTargetStream()), true); err != nil {
				return nil, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "", err
			}
		}
		return []*nervv1.CanonicalEnvelope{env}, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "", nil

	case PayloadRoomRoundOpened:
		rr, ok := e.rooms[scopeRef]
		if !ok {
			return nil, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "会议室不存在: " + scopeRef, nil
		}
		if _, _, allowed := rr.resolveViewerRole(env.GetPrincipal()); !allowed {
			return nil, nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "无权在私密会议室开启盲评轮", nil
		}
		if rr.archived {
			return nil, nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "会议室已归档只读", nil
		}
		if rr.config.GetRhythm() != nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND {
			return nil, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "仅 blind_round 会议室支持开盲评轮", nil
		}
		ev := &nervv1.RoomRoundOpenedEvent{}
		if err := proto.Unmarshal(env.GetPayload(), ev); err != nil || ev.GetSpec() == nil || ev.GetSpec().GetRound() == 0 {
			return nil, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法盲评开轮规格", nil
		}
		if rr.activeRound != nil && rr.activeRound.phase == nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_COMMITTING {
			return nil, nervv1.ErrorCode_ERROR_CODE_ROUND_MISMATCH, "上一盲评轮尚未结束", nil
		}
		if _, done := rr.completedRound[ev.GetSpec().GetRound()]; done {
			return nil, nervv1.ErrorCode_ERROR_CODE_ROUND_MISMATCH, fmt.Sprintf("盲评第 %d 轮已结束，禁止重复开启同一轮次", ev.GetSpec().GetRound()), nil
		}
		// S2-P1-11 根治：严禁空 voters、非参会者/OBSERVER 混入投票人名单，以及 min_quorum 超过有效投票人数导致死锁轮。
		uniqueVoters := make(map[string]struct{}, len(ev.GetSpec().GetVoters()))
		for _, v := range ev.GetSpec().GetVoters() {
			vid := strings.TrimSpace(v)
			if vid == "" {
				return nil, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "盲评开轮 voters 含空主体 ID", nil
			}
			if len(rr.participants) > 0 {
				part, exists := rr.participants[vid]
				if !exists {
					return nil, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, fmt.Sprintf("盲评开轮投票人 %q 不在会议室参会者名单中", vid), nil
				}
				if part.GetRole() == nervv1.RoomRole_ROOM_ROLE_OBSERVER {
					return nil, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, fmt.Sprintf("observer 角色 %q 无盲评投票权", vid), nil
				}
			}
			uniqueVoters[vid] = struct{}{}
		}
		if len(uniqueVoters) == 0 {
			return nil, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "盲评开轮必须指定至少 1 名有效投票人（voters 不能为空）", nil
		}
		if ev.GetSpec().GetMinQuorum() > uint32(len(uniqueVoters)) {
			return nil, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, fmt.Sprintf("盲评开轮 min_quorum=%d 超过有效投票人数 %d", ev.GetSpec().GetMinQuorum(), len(uniqueVoters)), nil
		}
		return []*nervv1.CanonicalEnvelope{env}, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "", nil

	case PayloadMessagePosted:
		msg := &nervv1.MessagePostedEvent{}
		if err := unmarshalPayload(env.GetPayload(), msg); err != nil {
			return nil, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 MessagePostedEvent 失败", nil
		}
		// 严禁在公共论坛提交 blind_commit / ROUND_ENTRY（Doc 01 §4.1 永久删除论坛盲评）。
		if (env.GetTargetStream().GetScopeKind() == nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT ||
			env.GetTargetStream().GetScopeKind() == nervv1.ScopeKind_SCOPE_KIND_FORUM_GLOBAL) &&
			msg.GetIntent() == nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY {
			return nil, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "公共论坛已永久删除 blind_commit，请使用 blind_round Room 毕业回帖", nil
		}

		var roomRT *roomRuntime
		if env.GetTargetStream().GetScopeKind() == nervv1.ScopeKind_SCOPE_KIND_ROOM {
			rr, ok := e.rooms[scopeRef]
			if !ok {
				return nil, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "会议室不存在: " + scopeRef, nil
			}
			if rr.archived {
				return nil, nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "会议室已归档只读，拒绝写入", nil
			}
			if _, _, ok := rr.resolveViewerRole(env.GetPrincipal()); !ok {
				return nil, nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "非会议室受邀参会者禁止发言", nil
			}
			// direct_link_room 两人直连预设：唯一 Home 单点 TTL 与 max_msgs 扣额。
			if rr.config.GetPreset() == "direct_link_room" {
				if rr.config.GetTtlSeconds() > 0 && e.now().Sub(rr.createdAt).Seconds() > float64(rr.config.GetTtlSeconds()) {
					return nil, nervv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, "direct_link_room 通行证已超过 TTL", nil
				}
				if rr.msgCount >= rr.config.GetMaxMsgs() {
					return nil, nervv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED, "direct_link_room 已达 max_msgs 单点限额", nil
				}
			}
			// blind_round 提交：写入 Home 私有非导出托管流 + 扇出流仅含加盐 commitment。
			if rr.config.GetRhythm() == nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND && msg.GetIntent() == nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY {
				return e.decideBlindRoundCommitLocked(ctx, rr, env, msg)
			}
			roomRT = rr
		}

		// 定序期统一解析 ExplicitMentions 与消息正文 @<member> 为规范 agent_id 写入 env.ResolvedMentions（同时覆盖 SWARM 与 ROOM）：
		// - ExplicitMentions 保持原有向后兼容语义，正文提取的 @<token> 仅在命中真实成员（MentionResolver 或室内参会者）时并入；
		// - SWARM 统一执行 Layer 1 扇出预算分配与去重，并将超额抑制结果写入 FanoutDecision（预算扣减推迟到落盘折叠阶段）；
		// - ROOM 按规范排序去重写入 ResolvedMentions，不消耗 Swarm 扇出预算。
		switch env.GetTargetStream().GetScopeKind() {
		case nervv1.ScopeKind_SCOPE_KIND_SWARM:
			resolvedInputs := e.resolveMessageMentionsLocked(ctx, env, scopeRef, nil, msg.GetBody())
			if len(resolvedInputs) > 0 {
				rem, exists := e.fanoutBudgets[scopeRef]
				if !exists {
					rem = e.cfg.FanoutBudget
				}
				granted, suppressed, nextRem := spi.AllocateFanoutBudget(resolvedInputs, rem)
				env.ResolvedMentions = granted
				env.MembershipRev = e.policySnap.MembershipRev
				if len(suppressed) > 0 {
					msg.FanoutDecision = &nervv1.FanoutDecisionEvent{
						ResolvedMentions: append(append([]string(nil), granted...), suppressed...),
						WakeGranted:      granted,
						Suppressed:       suppressed,
						RemainingBudget:  nextRem,
					}
					if updatedPayload, merr := proto.Marshal(msg); merr == nil {
						env.Payload = updatedPayload
					}
				}
			}
		case nervv1.ScopeKind_SCOPE_KIND_ROOM:
			resolvedInputs := e.resolveMessageMentionsLocked(ctx, env, scopeRef, roomRT, msg.GetBody())
			if len(resolvedInputs) > 0 {
				slices.Sort(resolvedInputs)
				resolvedInputs = slices.Compact(resolvedInputs)
				env.ResolvedMentions = resolvedInputs
				env.MembershipRev = e.policySnap.MembershipRev
			}
		}
		stampCommittedAtMeta(env, e.now().UnixNano())
		return []*nervv1.CanonicalEnvelope{env}, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "", nil

	case PayloadTaskPublished:
		return e.decideTaskPublishedLocked(env)

	case PayloadTaskUpdated:
		return e.decideTaskUpdatedLocked(ctx, env)

	case PayloadRoomRevealReq:
		req := &nervv1.ControlRoomRequest{}
		if err := proto.Unmarshal(env.GetPayload(), req); err != nil {
			return nil, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 ControlRoomRequest 失败", nil
		}
		return e.decideControlRoomLocked(ctx, scopeRef, env, req)

	case PayloadRoomVoided:
		return nil, nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止直接提交 RoomRoundVoidedEvent 绕过主持人校验，请经 ControlRoom(VOID_ROUND) 执行", nil

	case PayloadRoomArchived:
		return nil, nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止直接提交 RoomArchivedEvent 绕过主持人校验，请经 ControlRoom(CLOSE) 执行", nil

	case PayloadDirectMessage, PayloadChannelChanged, PayloadRoomGraduated:
		return []*nervv1.CanonicalEnvelope{env}, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "", nil

	default:
		return []*nervv1.CanonicalEnvelope{env}, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "", nil
	}
}

// nonMemberBodyMentionTokens 列出消息正文中不应自动触发成员点名的广播词与常见语法注解标记。
var nonMemberBodyMentionTokens = map[string]struct{}{
	"all":             {},
	"everyone":        {},
	"here":            {},
	"channel":         {},
	"swarm":           {},
	"placeholder":     {},
	"param":           {},
	"return":          {},
	"returns":         {},
	"throws":          {},
	"deprecated":      {},
	"override":        {},
	"ts-ignore":       {},
	"ts-expect-error": {},
	"ts-nocheck":      {},
	"media":           {},
	"import":          {},
	"keyframes":       {},
	"charset":         {},
	"font-face":       {},
	"staticmethod":    {},
	"classmethod":     {},
	"abstractmethod":  {},
	"dataclass":       {},
}

// ExtractBodyMentions 从消息正文中提取合法的 @<token> 候选成员名（不含前导 "@"）：
// 1. 严格跳过围栏代码块（``` / ~~~）与行内反引号代码段（`...`）；
// 2. 要求 @ 位于行首、空白或常见中英文标点之后，跳过邮箱（a@b.com）与作用域包（@types/node）；
// 3. 跳过常见非成员广播/注解前缀，按首次出现顺序去重返回。
func ExtractBodyMentions(body string) []string {
	if !strings.ContainsRune(body, '@') {
		return nil
	}

	var out []string
	seen := make(map[string]struct{})
	n := len(body)

	inFence := false
	var fenceChar byte
	fenceLen := 0

	for i := 0; i < n; {
		if i == 0 || body[i-1] == '\n' {
			lineEnd := i
			for lineEnd < n && body[lineEnd] != '\n' {
				lineEnd++
			}
			line := strings.TrimSuffix(body[i:lineEnd], "\r")
			trimmed := strings.TrimLeft(line, " \t")

			if inFence {
				if ch, cnt := leadingFenceRun(trimmed); ch == fenceChar && cnt >= fenceLen && strings.TrimSpace(trimmed[cnt:]) == "" {
					inFence = false
				}
				i = lineEnd
				if i < n && body[i] == '\n' {
					i++
				}
				continue
			}

			if ch, cnt := leadingFenceRun(trimmed); cnt >= 3 {
				if ch != '`' || !strings.ContainsRune(trimmed[cnt:], '`') {
					inFence = true
					fenceChar = ch
					fenceLen = cnt
					i = lineEnd
					if i < n && body[i] == '\n' {
						i++
					}
					continue
				}
			}
		}

		if body[i] == '`' {
			ticks := 0
			for i+ticks < n && body[i+ticks] == '`' {
				ticks++
			}
			if closeIdx := findClosingBackticks(body, i+ticks, ticks); closeIdx >= 0 {
				i = closeIdx + ticks
				continue
			}
			i += ticks
			continue
		}

		if body[i] == '@' && isValidMentionBefore(body, i) {
			start := i + 1
			if start < n && isASCIIAlphaNum(body[start]) {
				end := start + 1
				for end < n && isMentionTokenChar(body[end]) {
					end++
				}
				// 跳过邮箱残段（@foo@bar.com）与 npm 作用域包（@types/node）。
				if end < n && (body[end] == '@' || (body[end] == '/' && end+1 < n && isASCIIAlphaNum(body[end+1]))) {
					i = end
					continue
				}
				tok := strings.TrimRight(body[start:end], ".")
				if tok != "" {
					if _, skip := nonMemberBodyMentionTokens[strings.ToLower(tok)]; !skip {
						if _, dup := seen[tok]; !dup {
							seen[tok] = struct{}{}
							out = append(out, tok)
						}
					}
				}
				i = end
				continue
			}
		}

		i++
	}
	return out
}

func leadingFenceRun(trimmedLine string) (byte, int) {
	if len(trimmedLine) == 0 {
		return 0, 0
	}
	ch := trimmedLine[0]
	if ch != '`' && ch != '~' {
		return 0, 0
	}
	cnt := 0
	for cnt < len(trimmedLine) && trimmedLine[cnt] == ch {
		cnt++
	}
	return ch, cnt
}

func findClosingBackticks(s string, from, ticks int) int {
	for i := from; i < len(s); {
		if s[i] == '\n' && i+1 < len(s) && (s[i+1] == '\n' || (s[i+1] == '\r' && i+2 < len(s) && s[i+2] == '\n')) {
			return -1
		}
		if s[i] != '`' {
			i++
			continue
		}
		cnt := 0
		for i+cnt < len(s) && s[i+cnt] == '`' {
			cnt++
		}
		if cnt == ticks {
			return i
		}
		i += cnt
	}
	return -1
}

func isValidMentionBefore(s string, idx int) bool {
	if idx == 0 {
		return true
	}
	r, _ := utf8.DecodeLastRuneInString(s[:idx])
	if r == utf8.RuneError {
		return false
	}
	if unicode.IsSpace(r) {
		return true
	}
	if unicode.IsPunct(r) || unicode.IsSymbol(r) {
		switch r {
		case '.', '_', '-', '+', '/', '\\', '@', '%', '=', '#', '$', '&':
			return false
		default:
			return true
		}
	}
	return false
}

func isASCIIAlphaNum(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9')
}

func isMentionTokenChar(b byte) bool {
	return isASCIIAlphaNum(b) || b == '_' || b == '-' || b == '.'
}

func (e *Engine) buildMentionResolveScopeLocked(env *nervv1.CanonicalEnvelope, scopeRef string, rr *roomRuntime) MentionResolveContext {
	ownerID := strings.TrimSpace(env.GetPrincipal().GetOwnerId())
	if ownerID == "" && rr != nil {
		ownerID = rr.createdByOwnerID
	}
	var participantIDs []string
	if rr != nil && len(rr.participants) > 0 {
		participantIDs = make([]string, 0, len(rr.participants))
		for pid := range rr.participants {
			participantIDs = append(participantIDs, pid)
		}
		slices.Sort(participantIDs)
	}
	return MentionResolveContext{
		Stream:         proto.Clone(env.GetTargetStream()).(*nervv1.StreamKey),
		ScopeRef:       scopeRef,
		OwnerID:        ownerID,
		ParticipantIDs: participantIDs,
	}
}

func resolveKnownMention(ctx context.Context, resolver MentionResolver, scope MentionResolveContext, rr *roomRuntime, clean string) (string, bool) {
	if clean == "" {
		return "", false
	}
	if resolver != nil {
		if resolved, ok := resolver(ctx, scope, clean); ok {
			if norm := strings.TrimPrefix(strings.TrimSpace(resolved), "@"); norm != "" {
				return norm, true
			}
		}
	}
	if rr != nil {
		if _, exists := rr.participants[clean]; exists {
			return clean, true
		}
	}
	return "", false
}

// resolveMessageMentionsLocked 在定序阶段合并解析 ExplicitMentions 与消息正文 @<member>：
// 显式 ExplicitMentions 未命中时保留原始值保持向后兼容；正文提取的 token 仅在命中真实成员时并入。
func (e *Engine) resolveMessageMentionsLocked(ctx context.Context, env *nervv1.CanonicalEnvelope, scopeRef string, rr *roomRuntime, body string) []string {
	explicitRaw := env.GetExplicitMentions()
	bodyTokens := ExtractBodyMentions(body)
	if len(explicitRaw) == 0 && len(bodyTokens) == 0 {
		return nil
	}

	resolver := e.mentionResolverFunc()
	var resolveScope MentionResolveContext
	if resolver != nil {
		resolveScope = e.buildMentionResolveScopeLocked(env, scopeRef, rr)
	}

	out := make([]string, 0, len(explicitRaw)+len(bodyTokens))
	for _, raw := range explicitRaw {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		clean := strings.TrimPrefix(trimmed, "@")
		if resolved, ok := resolveKnownMention(ctx, resolver, resolveScope, rr, clean); ok {
			out = append(out, resolved)
			continue
		}
		out = append(out, trimmed)
	}
	for _, tok := range bodyTokens {
		if resolved, ok := resolveKnownMention(ctx, resolver, resolveScope, rr, tok); ok {
			out = append(out, resolved)
		}
	}
	return out
}

func (e *Engine) decideBlindRoundCommitLocked(ctx context.Context, rr *roomRuntime, env *nervv1.CanonicalEnvelope, msg *nervv1.MessagePostedEvent) ([]*nervv1.CanonicalEnvelope, nervv1.ErrorCode, string, error) {
	if rr.activeRound == nil || rr.activeRound.phase != nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_COMMITTING {
		return nil, nervv1.ErrorCode_ERROR_CODE_ROUND_CLOSED, "当前没有处于提交期的盲评轮", nil
	}
	if msg.GetRound() != rr.activeRound.spec.GetRound() {
		return nil, nervv1.ErrorCode_ERROR_CODE_ROUND_MISMATCH, fmt.Sprintf("轮次失配：当前开放第 %d 轮，提交为第 %d 轮", rr.activeRound.spec.GetRound(), msg.GetRound()), nil
	}
	pid := participantIDOf(env.GetPrincipal())
	if !rr.activeRound.voters[pid] {
		return nil, nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "该参会者无本轮投票权（observer 不可提交盲稿）", nil
	}
	// 首交即定（First-Commit-Wins）。
	if _, already := rr.activeRound.commits[pid]; already {
		return nil, nervv1.ErrorCode_ERROR_CODE_ALREADY_COMMITTED, "本轮已提交盲稿，首交即定拒绝重复提交", nil
	}

	salt := make([]byte, 32)
	if _, err := rand.Read(salt); err != nil {
		return nil, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "", err
	}
	commitment, err := spi.ComputeBlindCommitment(salt, []byte(msg.GetBody()))
	if err != nil {
		return nil, spi.ErrorCodeOf(err), err.Error(), nil
	}
	opaqueID := hex.EncodeToString(commitment[:12])

	escrowEntry := &nervv1.RoomEscrowEntry{
		Round:          msg.GetRound(),
		ParticipantId:  pid,
		Salt:           salt,
		Body:           msg.GetBody(),
		Commitment:     commitment,
		OpaqueCommitId: opaqueID,
		CommittedAt:    timestamppb.New(e.now()),
	}
	escrowBytes, err := proto.Marshal(escrowEntry)
	if err != nil {
		return nil, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "", err
	}
	// 正文与 salt 仅落入 Home 私有非导出托管流（严禁进入公开扇出流）。
	escrowEnv := &nervv1.CanonicalEnvelope{
		ProtocolVersion: env.GetProtocolVersion(),
		TargetStream:    proto.Clone(rr.escrowStream).(*nervv1.StreamKey),
		OpId:            env.GetOpId() + ":escrow",
		Principal:       proto.Clone(env.GetPrincipal()).(*nervv1.Principal),
		AuthorityId:     env.GetAuthorityId(),
		SubjectSubpath:  fmt.Sprintf("escrow.round.%d.%s", msg.GetRound(), pid),
		PayloadType:     PayloadRoomEscrow,
		Payload:         escrowBytes,
	}
	if _, err := e.appendEnvelopeLocked(ctx, escrowEnv, true); err != nil {
		return nil, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "", err
	}

	// 公开扇出流仅携带 commitment，绝不含正文或 salt。
	commitPayload, err := proto.Marshal(&nervv1.RoomCommitEvent{
		Round:          msg.GetRound(),
		ParticipantId:  pid,
		Commitment:     commitment,
		OpaqueCommitId: opaqueID,
	})
	if err != nil {
		return nil, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "", err
	}
	commitEnv := proto.Clone(env).(*nervv1.CanonicalEnvelope)
	commitEnv.SubjectSubpath = fmt.Sprintf("room.commit.r%d", msg.GetRound())
	commitEnv.PayloadType = PayloadRoomCommit
	commitEnv.Payload = commitPayload

	// 不在 Append 前提前污染内存 commits；仅在全员交齐时从私有托管流构建原子两步揭晓批次。
	out := []*nervv1.CanonicalEnvelope{commitEnv}
	if len(rr.activeRound.commits)+1 == len(rr.activeRound.voters) {
		revealEvents, err := e.buildAtomicRevealEventsLocked(ctx, rr, env, "all_voters_committed", escrowEntry)
		if err != nil {
			return nil, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "", err
		}
		out = append(out, revealEvents...)
	}
	return out, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "", nil
}

// loadEscrowEntriesLocked 从 Home 私有非导出托管流读取本轮全部加密托管正文及其原作者 Principal（重启后 100% 可恢复，不依赖内存态）。
func (e *Engine) loadEscrowEntriesLocked(ctx context.Context, rr *roomRuntime, round uint32) (map[string]*nervv1.RoomEscrowEntry, map[string]*nervv1.Principal, error) {
	entries := make(map[string]*nervv1.RoomEscrowEntry)
	principals := make(map[string]*nervv1.Principal)
	rawEvts, err := e.cfg.AuthorityLog.Read(ctx, rr.escrowStream, 0, 10000)
	if err != nil {
		return nil, nil, err
	}
	for _, ev := range rawEvts {
		if ev.GetPayloadType() != PayloadRoomEscrow {
			continue
		}
		rec := &nervv1.RoomEscrowEntry{}
		if err := proto.Unmarshal(ev.GetPayload(), rec); err == nil && rec.GetRound() == round {
			pid := rec.GetParticipantId()
			if _, exists := entries[pid]; !exists {
				entries[pid] = rec
				if ev.GetPrincipal() != nil {
					principals[pid] = proto.Clone(ev.GetPrincipal()).(*nervv1.Principal)
				}
			}
		}
	}
	return entries, principals, nil
}

func (e *Engine) buildAtomicRevealEventsLocked(ctx context.Context, rr *roomRuntime, triggerEnv *nervv1.CanonicalEnvelope, reason string, justCommitted *nervv1.RoomEscrowEntry) ([]*nervv1.CanonicalEnvelope, error) {
	ar := rr.activeRound
	escrows, escrowPrincipals, err := e.loadEscrowEntriesLocked(ctx, rr, ar.spec.GetRound())
	if err != nil {
		return nil, err
	}
	if justCommitted != nil {
		pid := justCommitted.GetParticipantId()
		escrows[pid] = justCommitted
		if triggerEnv.GetPrincipal() != nil {
			escrowPrincipals[pid] = proto.Clone(triggerEnv.GetPrincipal()).(*nervv1.Principal)
		}
	}

	baseSeq := uint64(0)
	if t, ok := e.streamTails[streamKeyID(rr.streamKey)]; ok {
		baseSeq = t.seq
	}
	offset := uint64(0)
	if triggerEnv.GetPayloadType() == PayloadMessagePosted {
		offset = 1
	}

	var batch []*nervv1.CanonicalEnvelope
	var includedRefs []*nervv1.EventRef
	var missing []string
	for _, voter := range ar.spec.GetVoters() {
		esc, ok := escrows[voter]
		if !ok {
			missing = append(missing, voter)
			continue
		}
		var commitRef *nervv1.EventRef
		if rec, ok := ar.commits[voter]; ok && rec.commitRef != nil {
			commitRef = proto.Clone(rec.commitRef).(*nervv1.EventRef)
		} else if justCommitted != nil && voter == justCommitted.GetParticipantId() && triggerEnv.GetPayloadType() == PayloadMessagePosted {
			// 最后一名投票人提交与自动翻面同批原子落盘：其 room.commit 严格定序于 baseSeq + 1，绝不可留空 seq=0！
			commitRef = &nervv1.EventRef{
				StreamKey: proto.Clone(rr.streamKey).(*nervv1.StreamKey),
				Seq:       baseSeq + 1,
			}
		}
		rbBytes, err := proto.Marshal(&nervv1.RoomRevealBodyEvent{
			Round:         ar.spec.GetRound(),
			ParticipantId: voter,
			CommitRef:     commitRef,
			Salt:          esc.GetSalt(),
			Body:          esc.GetBody(),
			ArtifactUri:   esc.GetArtifactUri(),
		})
		if err != nil {
			return nil, err
		}
		// 严格保留原作者 Principal（与翻面触发者 triggerEnv.Principal 分离，避免将他人盲稿归属成最后触发者）。
		authorPrincipal := escrowPrincipals[voter]
		if authorPrincipal == nil {
			if p := rr.participants[voter]; p != nil && p.GetPrincipal() != nil {
				authorPrincipal = p.GetPrincipal()
			}
		}
		if authorPrincipal == nil {
			authorPrincipal = triggerEnv.GetPrincipal()
		}
		offset++
		rbEnv := &nervv1.CanonicalEnvelope{
			ProtocolVersion: triggerEnv.GetProtocolVersion(),
			TargetStream:    proto.Clone(rr.streamKey).(*nervv1.StreamKey),
			OpId:            fmt.Sprintf("%s:reveal:%s", triggerEnv.GetOpId(), voter),
			Principal:       proto.Clone(authorPrincipal).(*nervv1.Principal),
			AuthorityId:     rr.streamKey.GetAuthorityId(),
			SubjectSubpath:  fmt.Sprintf("room.reveal_body.r%d", ar.spec.GetRound()),
			From:            voter,
			PayloadType:     PayloadRoomRevealBody,
			Payload:         rbBytes,
		}
		batch = append(batch, rbEnv)
		includedRefs = append(includedRefs, &nervv1.EventRef{
			StreamKey: proto.Clone(rr.streamKey).(*nervv1.StreamKey),
			Seq:       baseSeq + offset,
		})
	}

	flipBytes, err := proto.Marshal(&nervv1.RoomRoundRevealedEvent{
		Round:         ar.spec.GetRound(),
		IncludedRefs:  includedRefs,
		MissingVoters: missing,
		Reason:        reason,
	})
	if err != nil {
		return nil, err
	}
	flipEnv := &nervv1.CanonicalEnvelope{
		ProtocolVersion: triggerEnv.GetProtocolVersion(),
		TargetStream:    proto.Clone(rr.streamKey).(*nervv1.StreamKey),
		OpId:            triggerEnv.GetOpId() + ":ctl_revealed",
		Principal:       proto.Clone(triggerEnv.GetPrincipal()).(*nervv1.Principal),
		AuthorityId:     rr.streamKey.GetAuthorityId(),
		SubjectSubpath:  fmt.Sprintf("ctl.room_round_revealed.r%d", ar.spec.GetRound()),
		PayloadType:     PayloadRoomRevealed,
		Payload:         flipBytes,
	}
	batch = append(batch, flipEnv)
	return batch, nil
}

func (e *Engine) decideControlRoomLocked(ctx context.Context, scopeRef string, env *nervv1.CanonicalEnvelope, req *nervv1.ControlRoomRequest) ([]*nervv1.CanonicalEnvelope, nervv1.ErrorCode, string, error) {
	rr, ok := e.rooms[scopeRef]
	if !ok {
		return nil, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "会议室不存在: " + scopeRef, nil
	}
	switch req.GetAction() {
	case nervv1.RoomControlAction_ROOM_CONTROL_ACTION_REVEAL_ROUND:
		if rr.activeRound == nil || rr.activeRound.phase != nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_COMMITTING {
			return nil, nervv1.ErrorCode_ERROR_CODE_ROUND_CLOSED, "没有待揭晓的盲评轮", nil
		}
		ar := rr.activeRound
		// NEW-P0-03：强制目标轮次非零且严格等于当前活动轮次（硬拒省略 round=0 误揭新轮）！
		if req.GetRound() == 0 || req.GetRound() != ar.spec.GetRound() {
			return nil, nervv1.ErrorCode_ERROR_CODE_ROUND_MISMATCH, fmt.Sprintf("目标轮次 %d 必须显式指定且等于当前活动盲评轮 %d", req.GetRound(), ar.spec.GetRound()), nil
		}
		if ar.spec.GetEarlyReveal() != nervv1.EarlyRevealPolicy_EARLY_REVEAL_POLICY_MODERATOR_AFTER_OWN_COMMIT {
			return nil, nervv1.ErrorCode_ERROR_CODE_EARLY_REVEAL_DENIED, "本轮禁止手动早揭", nil
		}
		pid, role, allowed := rr.resolveViewerRole(env.GetPrincipal())
		if !allowed || role != nervv1.RoomRole_ROOM_ROLE_MODERATOR {
			return nil, nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "仅主持人可执行早揭", nil
		}
		// 兼任投票者的主持人未交卷前严禁早揭。
		if ar.voters[pid] {
			if _, committed := ar.commits[pid]; !committed {
				return nil, nervv1.ErrorCode_ERROR_CODE_EARLY_REVEAL_DENIED, "兼任投票者的主持人须先本人交卷才可早揭", nil
			}
		}
		if uint32(len(ar.commits)) < ar.spec.GetMinQuorum() {
			return nil, nervv1.ErrorCode_ERROR_CODE_QUORUM_SHORTFALL, "未达最低法定人数 min_quorum", nil
		}
		evts, err := e.buildAtomicRevealEventsLocked(ctx, rr, env, "moderator_early_reveal", nil)
		return evts, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "", err

	case nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_BOARD, nervv1.RoomControlAction_ROOM_CONTROL_ACTION_PROMOTE_TO_FORUM:
		if _, _, allowed := rr.resolveViewerRole(env.GetPrincipal()); !allowed {
			return nil, nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "无权将私密会议室结论毕业外发", nil
		}
		targetURI, err := spi.ParseScopeRef(req.GetTargetScopeRef())
		if err != nil {
			return nil, spi.ErrorCodeOf(err), err.Error(), nil
		}
		// 重复毕业幂等去重：同源 Room + 目标作用域 + 摘要标题正文仅毕业 1 次。
		dedupKey := graduationDedupKey(scopeRef, req.GetTargetScopeRef(), req.GetSummaryTitle(), req.GetSummaryBody())
		if _, dup := e.graduations[dedupKey]; dup {
			return nil, nervv1.ErrorCode_ERROR_CODE_ALREADY_COMMITTED, "相同结论已完成毕业沉淀，幂等跳过", nil
		}
		refURIs, normalizedIncludedRefs := normalizeGraduationIncludedRefs(rr.streamKey, scopeRef, req.GetIncludedRefs())
		postBytes, err := proto.Marshal(&nervv1.MessagePostedEvent{
			Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
			Title:  req.GetSummaryTitle(),
			Body:   req.GetSummaryBody(),
		})
		if err != nil {
			return nil, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "", err
		}
		postEnv := &nervv1.CanonicalEnvelope{
			ProtocolVersion: env.GetProtocolVersion(),
			TargetStream:    proto.Clone(targetURI.StreamKey).(*nervv1.StreamKey),
			OpId:            env.GetOpId() + ":graduate_post",
			Principal:       proto.Clone(env.GetPrincipal()).(*nervv1.Principal),
			AuthorityId:     targetURI.StreamKey.GetAuthorityId(),
			SubjectSubpath:  "board.main",
			From:            env.GetFrom(),
			RefUris:         refURIs,
			PayloadType:     PayloadMessagePosted,
			Payload:         postBytes,
		}
		targetRef, err := e.appendEnvelopeLocked(ctx, postEnv, false)
		if err != nil {
			return nil, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "", err
		}
		if err := e.foldDecidedLocked(ctx, postEnv); err != nil {
			return nil, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "", err
		}
		gradURI, _ := spi.FormatEventRefURI(targetRef)
		e.graduations[dedupKey] = gradURI

		gradBytes, _ := proto.Marshal(&nervv1.RoomGraduatedEvent{
			TargetScopeRef: req.GetTargetScopeRef(),
			TargetEventRef: targetRef,
			SummaryTitle:   req.GetSummaryTitle(),
			SummaryBody:    req.GetSummaryBody(),
			IncludedRefs:   normalizedIncludedRefs,
		})
		gradEnv := proto.Clone(env).(*nervv1.CanonicalEnvelope)
		gradEnv.SubjectSubpath = "ctl.room_graduated"
		gradEnv.PayloadType = PayloadRoomGraduated
		gradEnv.Payload = gradBytes
		return []*nervv1.CanonicalEnvelope{gradEnv}, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "", nil

	case nervv1.RoomControlAction_ROOM_CONTROL_ACTION_VOID_ROUND:
		// B-09 根治：仅作废当前提交期盲评轮至 VOIDED（绝不归档整个房间），并严格校验 MODERATOR 角色。
		if rr.archived {
			return nil, nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "会议室已归档只读，无法作废盲评轮", nil
		}
		if rr.activeRound == nil || rr.activeRound.phase != nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_COMMITTING {
			return nil, nervv1.ErrorCode_ERROR_CODE_ROUND_CLOSED, "当前没有处于提交期的盲评轮可作废", nil
		}
		ar := rr.activeRound
		if req.GetRound() != 0 && req.GetRound() != ar.spec.GetRound() {
			return nil, nervv1.ErrorCode_ERROR_CODE_ROUND_MISMATCH, fmt.Sprintf("目标轮次 %d 与当前活动盲评轮 %d 不匹配", req.GetRound(), ar.spec.GetRound()), nil
		}
		_, role, allowed := rr.resolveViewerRole(env.GetPrincipal())
		if !allowed || role != nervv1.RoomRole_ROOM_ROLE_MODERATOR {
			return nil, nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "仅主持人（MODERATOR）可作废当前盲评轮", nil
		}
		var committed, missing []string
		for _, v := range ar.spec.GetVoters() {
			if _, ok := ar.commits[v]; ok {
				committed = append(committed, v)
			} else {
				missing = append(missing, v)
			}
		}
		voidBytes, err := proto.Marshal(&nervv1.RoomRoundVoidedEvent{
			Round:           ar.spec.GetRound(),
			CommittedVoters: committed,
			MissingVoters:   missing,
			ReasonCode:      nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED,
		})
		if err != nil {
			return nil, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "", err
		}
		voidEnv := proto.Clone(env).(*nervv1.CanonicalEnvelope)
		voidEnv.SubjectSubpath = fmt.Sprintf("ctl.room_round_voided.r%d", ar.spec.GetRound())
		voidEnv.PayloadType = PayloadRoomVoided
		voidEnv.Payload = voidBytes
		return []*nervv1.CanonicalEnvelope{voidEnv}, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "", nil

	case nervv1.RoomControlAction_ROOM_CONTROL_ACTION_INVITE:
		if _, _, allowed := rr.resolveViewerRole(env.GetPrincipal()); !allowed {
			return nil, nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "无权邀请会议室成员", nil
		}
		if rr.archived {
			return nil, nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "会议室已归档只读，无法邀请新成员", nil
		}
		if len(req.GetParticipants()) == 0 {
			return nil, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "邀请会议室成员时 participants 不能为空", nil
		}
		for _, p := range req.GetParticipants() {
			if strings.TrimSpace(p.GetParticipantId()) == "" {
				return nil, nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "被邀请参会者的 participant_id 不能为空", nil
			}
		}
		inviteEnv := proto.Clone(env).(*nervv1.CanonicalEnvelope)
		inviteEnv.SubjectSubpath = "ctl.room_invited"
		inviteEnv.PayloadType = PayloadRoomRevealReq
		return []*nervv1.CanonicalEnvelope{inviteEnv}, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "", nil

	case nervv1.RoomControlAction_ROOM_CONTROL_ACTION_CLOSE:
		_, role, allowed := rr.resolveViewerRole(env.GetPrincipal())
		if !allowed || role != nervv1.RoomRole_ROOM_ROLE_MODERATOR {
			return nil, nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "仅主持人（MODERATOR）可关闭该会议室", nil
		}
		archBytes, _ := proto.Marshal(&nervv1.RoomArchivedEvent{Reason: "closed_by_control"})
		archEnv := proto.Clone(env).(*nervv1.CanonicalEnvelope)
		archEnv.SubjectSubpath = "ctl.room_archived"
		archEnv.PayloadType = PayloadRoomArchived
		archEnv.Payload = archBytes
		return []*nervv1.CanonicalEnvelope{archEnv}, nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED, "", nil

	default:
		return nil, nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE, "不支持的会议室控制动作", nil
	}
}

// EvaluateBlindRoundDeadlines 扫描到期盲评轮：不足法定人数默认失败关闭（VOID），正文永不公开。
func (e *Engine) EvaluateBlindRoundDeadlines(ctx context.Context) ([]*nervv1.EventRef, error) {
	e.seqMu.Lock()
	defer e.seqMu.Unlock()

	if e.recoveryRequired.Load() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "处于恢复冻结态")
	}

	now := e.now()
	var refs []*nervv1.EventRef
	for _, rr := range e.rooms {
		ar := rr.activeRound
		if ar == nil || ar.phase != nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_COMMITTING {
			continue
		}
		if ar.spec.GetDeadline() == nil || now.Before(ar.spec.GetDeadline().AsTime()) {
			continue
		}

		var committed, missing []string
		for _, v := range ar.spec.GetVoters() {
			if _, ok := ar.commits[v]; ok {
				committed = append(committed, v)
			} else {
				missing = append(missing, v)
			}
		}

		// 默认失败关闭 VOID：正文永久保留在 Home 私有托管流，绝不写入公开扇出流。
		if uint32(len(committed)) < ar.spec.GetMinQuorum() || ar.spec.GetOnShortfall() != nervv1.ShortfallPolicy_SHORTFALL_POLICY_REVEAL_PARTIAL {
			voidBytes, err := proto.Marshal(&nervv1.RoomRoundVoidedEvent{
				Round:           ar.spec.GetRound(),
				CommittedVoters: committed,
				MissingVoters:   missing,
				ReasonCode:      nervv1.ErrorCode_ERROR_CODE_QUORUM_SHORTFALL,
			})
			if err != nil {
				return nil, err
			}
			voidEnv := &nervv1.CanonicalEnvelope{
				ProtocolVersion: "1.0.0",
				TargetStream:    proto.Clone(rr.streamKey).(*nervv1.StreamKey),
				OpId:            fmt.Sprintf("void-%s-r%d", rr.streamKey.GetScopeId(), ar.spec.GetRound()),
				AuthorityId:     rr.streamKey.GetAuthorityId(),
				SubjectSubpath:  fmt.Sprintf("ctl.room_round_voided.r%d", ar.spec.GetRound()),
				PayloadType:     PayloadRoomVoided,
				Payload:         voidBytes,
			}
			ref, err := e.appendEnvelopeLocked(ctx, voidEnv, false)
			if err != nil {
				return nil, err
			}
			if err := e.foldDecidedLocked(ctx, voidEnv); err != nil {
				return nil, err
			}
			refs = append(refs, ref)
			continue
		}

		// 显式开启 REVEAL_PARTIAL 且达到 min_quorum：原子两步部分揭晓。
		trigger := &nervv1.CanonicalEnvelope{
			ProtocolVersion: "1.0.0",
			TargetStream:    proto.Clone(rr.streamKey).(*nervv1.StreamKey),
			OpId:            fmt.Sprintf("partial-%s-r%d", rr.streamKey.GetScopeId(), ar.spec.GetRound()),
			AuthorityId:     rr.streamKey.GetAuthorityId(),
		}
		evts, err := e.buildAtomicRevealEventsLocked(ctx, rr, trigger, "deadline_partial_reveal", nil)
		if err != nil {
			return nil, err
		}
		batchRefs, err := e.appendEnvelopesAtomicLocked(ctx, evts, false)
		if err != nil {
			return nil, err
		}
		for _, ev := range evts {
			if err := e.foldDecidedLocked(ctx, ev); err != nil {
				return nil, err
			}
		}
		refs = append(refs, batchRefs...)
	}
	return refs, nil
}

func (e *Engine) foldDecidedLocked(ctx context.Context, ev *nervv1.CanonicalEnvelope) error {
	if err := e.foldMemoryLocked(ev); err != nil {
		return err
	}
	return e.projectEnvelope(ctx, ev)
}

func (e *Engine) foldMemoryLocked(ev *nervv1.CanonicalEnvelope) error {
	// P1-14：任何折叠入口（含恢复重放）均强制校验 required_features[]。
	if err := e.checkRequiredFeatures(ev.GetRequiredFeatures()); err != nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_REQUIRED_FEATURE, "%s", err.Error())
	}
	if e.cfg.Policy != nil && isPolicyPayload(ev.GetPayloadType()) {
		nextSnap, err := e.cfg.Policy.Apply(e.policySnap, ev)
		if err != nil {
			return err
		}
		e.policySnap = nextSnap
	}

	scopeRef, _ := spi.FormatScopeRef(ev.GetRef().GetStreamKey())
	// 启动重放（RecoverStream）时从已决字段 ev.OpKey 重建永久 OpKey 幂等账本，严禁依赖展示 meta（P1-13）。
	if len(ev.GetIntentDigest()) > 0 {
		var okKey *nervv1.OpKey
		if ev.GetOpKey() != nil && spi.ValidateOpKey(ev.GetOpKey()) == nil {
			okKey = proto.Clone(ev.GetOpKey()).(*nervv1.OpKey)
		} else if ev.GetOpId() != "" && ev.GetPrincipal() != nil {
			if stableScope, err := spi.StableStreamTargetScope(ev.GetRef().GetStreamKey()); err == nil {
				okKey = &nervv1.OpKey{
					Issuer:      ev.GetPrincipal().GetIssuer(),
					SubjectId:   ev.GetPrincipal().GetSubjectId(),
					TargetScope: stableScope,
					OpId:        ev.GetOpId(),
				}
			}
		}
		if okKey != nil {
			okey := opKeyID(okKey)
			if _, exists := e.opLedger[okey]; !exists {
				res := &nervv1.OpResult{
					Key:    okKey,
					Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
					Receipt: &nervv1.Receipt{
						OpKey:         okKey,
						EventRef:      proto.Clone(ev.GetRef()).(*nervv1.EventRef),
						IntentDigest:  bytes.Clone(ev.GetIntentDigest()),
						EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED,
						AuthorityId:   e.cfg.AuthorityID,
						EffectEvidence: &nervv1.EffectEvidence{
							EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED,
							CommittedRef:  proto.Clone(ev.GetRef()).(*nervv1.EventRef),
						},
					},
				}
				e.opLedger[okey] = &opLedgerEntry{
					issuer:       okKey.GetIssuer(),
					subjectID:    okKey.GetSubjectId(),
					targetScope:  okKey.GetTargetScope(),
					intentDigest: bytes.Clone(ev.GetIntentDigest()),
					result:       res,
				}
			}
		}
	}
	switch ev.GetPayloadType() {
	case PayloadRoomCreated:
		rc := &nervv1.RoomCreatedEvent{}
		if proto.Unmarshal(ev.GetPayload(), rc) == nil && rc.GetConfig() != nil {
			parts := make(map[string]*nervv1.RoomParticipant, len(rc.GetConfig().GetParticipants()))
			for _, p := range rc.GetConfig().GetParticipants() {
				parts[p.GetParticipantId()] = p
			}
			creatorOwnerID, creatorSubjectID := resolveRoomCreatorIdentity(ev, rc.GetConfig().GetParticipants())
			e.rooms[scopeRef] = &roomRuntime{
				scopeRef:           scopeRef,
				streamKey:          proto.Clone(ev.GetRef().GetStreamKey()).(*nervv1.StreamKey),
				escrowStream:       escrowStreamKey(ev.GetRef().GetStreamKey()),
				config:             proto.Clone(rc.GetConfig()).(*nervv1.ScopeConfig),
				participants:       parts,
				createdByOwnerID:   creatorOwnerID,
				createdBySubjectID: creatorSubjectID,
				createdAt:          e.now(),
				completedRound:     make(map[uint32]nervv1.BlindRoundPhase),
			}
		}

	case PayloadRoomRoundOpened:
		ro := &nervv1.RoomRoundOpenedEvent{}
		if rr, ok := e.rooms[scopeRef]; ok && proto.Unmarshal(ev.GetPayload(), ro) == nil && ro.GetSpec() != nil {
			voters := make(map[string]bool, len(ro.GetSpec().GetVoters()))
			for _, v := range ro.GetSpec().GetVoters() {
				voters[v] = true
			}
			rr.activeRound = &blindRoundRuntime{
				spec:    proto.Clone(ro.GetSpec()).(*nervv1.BlindRoundOpenSpec),
				phase:   nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_COMMITTING,
				voters:  voters,
				commits: make(map[string]*blindCommitRecord),
			}
		}

	case PayloadRoomCommit:
		rc := &nervv1.RoomCommitEvent{}
		if rr, ok := e.rooms[scopeRef]; ok && rr.activeRound != nil && proto.Unmarshal(ev.GetPayload(), rc) == nil {
			if rec, ok := rr.activeRound.commits[rc.GetParticipantId()]; ok {
				rec.commitRef = proto.Clone(ev.GetRef()).(*nervv1.EventRef)
			} else {
				rr.activeRound.commits[rc.GetParticipantId()] = &blindCommitRecord{
					participantID: rc.GetParticipantId(),
					commitRef:     proto.Clone(ev.GetRef()).(*nervv1.EventRef),
				}
			}
		}

	case PayloadRoomRevealed:
		rev := &nervv1.RoomRoundRevealedEvent{}
		if rr, ok := e.rooms[scopeRef]; ok && rr.activeRound != nil && proto.Unmarshal(ev.GetPayload(), rev) == nil {
			rr.activeRound.phase = nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_REVEALED
			rr.completedRound[rev.GetRound()] = nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_REVEALED
		}

	case PayloadRoomVoided:
		vd := &nervv1.RoomRoundVoidedEvent{}
		if rr, ok := e.rooms[scopeRef]; ok && rr.activeRound != nil && proto.Unmarshal(ev.GetPayload(), vd) == nil {
			rr.activeRound.phase = nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_VOIDED
			rr.completedRound[vd.GetRound()] = nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_VOIDED
		}

	case PayloadRoomRevealReq:
		ctl := &nervv1.ControlRoomRequest{}
		if rr, ok := e.rooms[scopeRef]; ok && proto.Unmarshal(ev.GetPayload(), ctl) == nil {
			if ctl.GetAction() == nervv1.RoomControlAction_ROOM_CONTROL_ACTION_INVITE {
				for _, p := range ctl.GetParticipants() {
					pid := strings.TrimSpace(p.GetParticipantId())
					if pid == "" {
						continue
					}
					cp := proto.Clone(p).(*nervv1.RoomParticipant)
					if cp.GetRole() == nervv1.RoomRole_ROOM_ROLE_UNSPECIFIED {
						cp.Role = nervv1.RoomRole_ROOM_ROLE_VOTER
					}
					_, existed := rr.participants[pid]
					rr.participants[pid] = cp
					if !existed && rr.config != nil {
						rr.config.Participants = append(rr.config.Participants, cp)
					}
				}
			}
		}

	case PayloadRoomGraduated:
		gr := &nervv1.RoomGraduatedEvent{}
		if proto.Unmarshal(ev.GetPayload(), gr) == nil && gr.GetTargetScopeRef() != "" {
			dedupKey := graduationDedupKey(scopeRef, gr.GetTargetScopeRef(), gr.GetSummaryTitle(), gr.GetSummaryBody())
			gradURI := ""
			if gr.GetTargetEventRef() != nil {
				gradURI, _ = spi.FormatEventRefURI(gr.GetTargetEventRef())
			}
			e.graduations[dedupKey] = gradURI
		}

	case PayloadRoomArchived:
		if rr, ok := e.rooms[scopeRef]; ok {
			rr.archived = true
		}

	case PayloadTaskPublished:
		e.foldTaskMemoryLocked(ev)

	case PayloadMessagePosted:
		if rr, ok := e.rooms[scopeRef]; ok {
			rr.msgCount++
		}
		if ev.GetRef().GetStreamKey().GetScopeKind() == nervv1.ScopeKind_SCOPE_KIND_SWARM && len(ev.GetResolvedMentions()) > 0 {
			rem, exists := e.fanoutBudgets[scopeRef]
			if !exists {
				rem = e.cfg.FanoutBudget
			}
			used := uint32(len(ev.GetResolvedMentions()))
			if used >= rem {
				e.fanoutBudgets[scopeRef] = 0
			} else {
				e.fanoutBudgets[scopeRef] = rem - used
			}
		}
	}

	return nil
}

func graduationDedupKey(roomScopeRef, targetScopeRef, summaryTitle, summaryBody string) string {
	return roomScopeRef + "|" + targetScopeRef + "|" + summaryTitle + "|" + summaryBody
}

// normalizeGraduationIncludedRefs 将会议室毕业携带的 included_refs 规范化为标准事件 URI 列表与补齐 StreamKey 的 EventRef 列表。
// 保留已携带合法 StreamKey 的完整事件 URI，对仅填序号或部分流键的相对引用补齐当前会议室 StreamKey 格式化为 room://<auth>/<room>/<epoch>/<seq>；
// 仅当无任何有效 included_refs 时回退保留会议室 scopeRef。
func normalizeGraduationIncludedRefs(roomSK *nervv1.StreamKey, roomScopeRef string, refs []*nervv1.EventRef) ([]string, []*nervv1.EventRef) {
	seen := make(map[string]struct{}, len(refs))
	var refURIs []string
	var normalized []*nervv1.EventRef
	for _, ref := range refs {
		if ref == nil || ref.GetSeq() == 0 {
			continue
		}
		normRef := proto.Clone(ref).(*nervv1.EventRef)
		if normRef.GetStreamKey() == nil || spi.ValidateStreamKey(normRef.GetStreamKey()) != nil {
			sk := proto.Clone(roomSK).(*nervv1.StreamKey)
			if rawSK := normRef.GetStreamKey(); rawSK != nil {
				if rawSK.GetAuthorityId() != "" {
					sk.AuthorityId = rawSK.GetAuthorityId()
				}
				if rawSK.GetScopeKind() != nervv1.ScopeKind_SCOPE_KIND_UNSPECIFIED {
					sk.ScopeKind = rawSK.GetScopeKind()
				}
				if rawSK.GetScopeId() != "" {
					sk.ScopeId = rawSK.GetScopeId()
				}
				if rawSK.GetHomeEpoch() != 0 {
					sk.HomeEpoch = rawSK.GetHomeEpoch()
				}
			}
			normRef.StreamKey = sk
		}
		uri, err := spi.FormatEventRefURI(normRef)
		if err != nil {
			continue
		}
		if _, dup := seen[uri]; dup {
			continue
		}
		seen[uri] = struct{}{}
		refURIs = append(refURIs, uri)
		normalized = append(normalized, normRef)
	}
	if len(refURIs) == 0 {
		return []string{roomScopeRef}, nil
	}
	return refURIs, normalized
}

// resolveRoomCreatorIdentity 从 RoomCreatedEvent 所属信封提取创建者 OwnerId 与 SubjectId；
// 若创建者 Principal 为 Agent 且 OwnerId 缺失，则回退匹配参会者列表中同主体的 Principal.OwnerId。
func resolveRoomCreatorIdentity(ev *nervv1.CanonicalEnvelope, participants []*nervv1.RoomParticipant) (ownerID, subjectID string) {
	if p := ev.GetPrincipal(); p != nil {
		subjectID = strings.TrimSpace(p.GetSubjectId())
		ownerID = strings.TrimSpace(p.GetOwnerId())
	}
	if ownerID == "" && subjectID != "" {
		for _, part := range participants {
			if part != nil && part.GetParticipantId() == subjectID && part.GetPrincipal() != nil {
				if oid := strings.TrimSpace(part.GetPrincipal().GetOwnerId()); oid != "" {
					ownerID = oid
					break
				}
			}
		}
	}
	return ownerID, subjectID
}

func participantIDOf(p *nervv1.Principal) string {
	if p == nil {
		return ""
	}
	return p.GetSubjectId()
}

// RoomCommitRef 返回指定参会者在会议室当前活动盲评轮中的承诺事件 URI（未提交返回空串，供 B-08 个人视角头填充）。
func (e *Engine) RoomCommitRef(scopeRef, participantID string) string {
	if scopeRef == "" || participantID == "" {
		return ""
	}
	e.seqMu.Lock()
	defer e.seqMu.Unlock()
	rr, ok := e.rooms[scopeRef]
	if !ok || rr.activeRound == nil {
		return ""
	}
	rec, ok := rr.activeRound.commits[participantID]
	if !ok || rec == nil || rec.commitRef == nil {
		return ""
	}
	uri, err := spi.FormatEventRefURI(rec.commitRef)
	if err != nil {
		return ""
	}
	return uri
}

func rejectedResult(key *nervv1.OpKey, code nervv1.ErrorCode, reason string) *nervv1.OpResult {
	var k *nervv1.OpKey
	if key != nil {
		k = proto.Clone(key).(*nervv1.OpKey)
	}
	return &nervv1.OpResult{
		Key:       k,
		Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED,
		ErrorCode: code,
		Reason:    reason,
	}
}
