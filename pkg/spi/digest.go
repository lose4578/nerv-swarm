package spi

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"hash"
	"slices"

	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
)

const (
	domainIntentV1  = "nerv.intent.v1\x00"
	domainGenesisV1 = "nerv.genesis.v1\x00"
	domainEventV1   = "nerv.event.v1\x00"
	domainActionV1  = "nerv.action.v1\x00"
	domainCommitV1  = "nerv.blind_commit.v1\x00"
)

// canonicalHasher 实现语言无关、域隔离、定长前缀的确定性规范哈希编码。
// 严禁依赖 proto.Marshal 二进制布局做密码学摘要，以便 Go 与 TypeScript 共享黄金测试向量。
type canonicalHasher struct {
	h hash.Hash
}

func newCanonicalHasher(domain string) *canonicalHasher {
	h := sha256.New()
	h.Write([]byte(domain))
	return &canonicalHasher{h: h}
}

func (c *canonicalHasher) writeByte(b byte) {
	var buf [1]byte
	buf[0] = b
	c.h.Write(buf[:])
}

func (c *canonicalHasher) writeUint32(v uint32) {
	var buf [4]byte
	binary.BigEndian.PutUint32(buf[:], v)
	c.h.Write(buf[:])
}

func (c *canonicalHasher) writeUint64(v uint64) {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], v)
	c.h.Write(buf[:])
}

func (c *canonicalHasher) writeInt64(v int64) {
	c.writeUint64(uint64(v))
}

func (c *canonicalHasher) writeBytes(b []byte) {
	c.writeUint32(uint32(len(b)))
	c.h.Write(b)
}

func (c *canonicalHasher) writeString(s string) {
	c.writeUint32(uint32(len(s)))
	c.h.Write([]byte(s))
}

func (c *canonicalHasher) writeStrings(ss []string) {
	c.writeUint32(uint32(len(ss)))
	for _, s := range ss {
		c.writeString(s)
	}
}

func (c *canonicalHasher) writeSortedStrings(ss []string) {
	cp := slices.Clone(ss)
	slices.Sort(cp)
	c.writeStrings(cp)
}

func (c *canonicalHasher) writeStreamKey(sk *nervv1.StreamKey) {
	if sk == nil {
		c.writeByte(0)
		return
	}
	c.writeByte(1)
	c.writeString(sk.GetAuthorityId())
	c.writeUint32(uint32(sk.GetScopeKind()))
	c.writeString(sk.GetScopeId())
	c.writeUint64(sk.GetHomeEpoch())
}

func (c *canonicalHasher) writeEventRef(ref *nervv1.EventRef) {
	if ref == nil {
		c.writeByte(0)
		return
	}
	c.writeByte(1)
	c.writeStreamKey(ref.GetStreamKey())
	c.writeUint64(ref.GetSeq())
	c.writeBytes(ref.GetEventDigest())
}

func (c *canonicalHasher) writeEventRefs(refs []*nervv1.EventRef) {
	c.writeUint32(uint32(len(refs)))
	for _, r := range refs {
		c.writeEventRef(r)
	}
}

func (c *canonicalHasher) writePrincipal(p *nervv1.Principal) {
	if p == nil {
		c.writeByte(0)
		return
	}
	c.writeByte(1)
	c.writeString(p.GetIssuer())
	c.writeString(p.GetSubjectId())
	c.writeUint32(uint32(p.GetKind()))
	c.writeString(p.GetOwnerId())
	c.writeString(p.GetNodeId())
	c.writeString(p.GetInstanceId())
	c.writeUint64(p.GetRunEpoch())
	c.writeString(p.GetDelegationId())
}

func (c *canonicalHasher) sum() []byte {
	return c.h.Sum(nil)
}

// ComputeIntentDigest 计算覆盖全部规范语义字段的 SHA-256 意图摘要。
// 严格排除纯展示 meta、传输头（trace_id/span_id）、签名包装（proof_kind/proof_bytes）及定序输出（ref/resolved_mentions/membership_rev）。
// 显式区分 expected_resource_rev 未设与 0；对 explicit_mentions 与 required_features 做规范排序。
func ComputeIntentDigest(env *nervv1.CanonicalEnvelope) ([]byte, error) {
	if env == nil {
		return nil, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "envelope 不能为空")
	}
	if env.GetProtocolVersion() == "" || env.GetPayloadType() == "" {
		return nil, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "envelope 必须指定 protocol_version 与 payload_type")
	}
	if err := ValidateStreamKey(env.GetTargetStream()); err != nil {
		return nil, err
	}
	if env.GetAuthorityId() == "" || env.GetAuthorityId() != env.GetTargetStream().GetAuthorityId() {
		return nil, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "authority_id 必须非空且与 target_stream.authority_id 一致")
	}
	if err := ValidatePrincipal(env.GetPrincipal()); err != nil {
		return nil, err
	}
	for i, parent := range env.GetParents() {
		if err := ValidateEventRef(parent); err != nil {
			return nil, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "parents[%d] 非法: %s", i, err.Error())
		}
	}
	for i, basis := range env.GetBasis() {
		if err := ValidateEventRef(basis); err != nil {
			return nil, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "basis[%d] 非法: %s", i, err.Error())
		}
	}

	h := newCanonicalHasher(domainIntentV1)
	h.writeString(env.GetProtocolVersion())
	h.writeSortedStrings(env.GetRequiredFeatures())
	h.writeStreamKey(env.GetTargetStream())
	if env.ExpectedResourceRev != nil {
		h.writeByte(1)
		h.writeUint64(*env.ExpectedResourceRev)
	} else {
		h.writeByte(0)
	}
	h.writeEventRefs(env.GetParents())
	h.writeEventRefs(env.GetBasis())
	h.writePrincipal(env.GetPrincipal())
	h.writeString(env.GetAuthorityId())
	h.writeUint64(env.GetAuthEpoch())
	h.writeString(env.GetSubjectSubpath())
	h.writeString(env.GetFrom())
	h.writeString(env.GetTo())
	h.writeString(env.GetChannel())
	h.writeSortedStrings(env.GetExplicitMentions())
	h.writeStrings(env.GetRefUris())
	h.writeString(env.GetPayloadType())
	h.writeBytes(env.GetPayload())
	return h.sum(), nil
}

// GenesisDigest 计算权威流创世前驱摘要：SHA-256("nerv.genesis.v1\x00" || canonical(StreamKey))。
func GenesisDigest(sk *nervv1.StreamKey) ([]byte, error) {
	if err := ValidateStreamKey(sk); err != nil {
		return nil, err
	}
	h := newCanonicalHasher(domainGenesisV1)
	h.writeStreamKey(sk)
	return h.sum(), nil
}

// ComputeEventDigest 计算链式权威事件摘要：SHA-256(prev_digest || "nerv.event.v1\x00" || canonical(decided_event_without_event_digest_and_receipt_sig))。
func ComputeEventDigest(prevDigest []byte, env *nervv1.CanonicalEnvelope) ([]byte, error) {
	if len(prevDigest) != sha256.Size {
		return nil, NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "prev_digest 长度必须为 32 字节，实际为 %d", len(prevDigest))
	}
	if env == nil || env.GetRef() == nil || env.GetRef().GetSeq() == 0 {
		return nil, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "已决事件必须携带合法的 ref(stream_key, seq >= 1)")
	}
	if err := ValidateStreamKey(env.GetRef().GetStreamKey()); err != nil {
		return nil, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "%s", err.Error())
	}
	if env.GetTargetStream() != nil && !streamKeysEqual(env.GetTargetStream(), env.GetRef().GetStreamKey()) {
		return nil, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "ref.stream_key 必须与 target_stream 完全一致")
	}
	if env.GetAuthorityId() == "" || env.GetAuthorityId() != env.GetRef().GetStreamKey().GetAuthorityId() {
		return nil, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "authority_id 必须与 ref.stream_key.authority_id 一致")
	}
	for i, parent := range env.GetParents() {
		if err := ValidateEventRef(parent); err != nil {
			return nil, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "parents[%d] 非法: %s", i, err.Error())
		}
	}
	for i, basis := range env.GetBasis() {
		if err := ValidateEventRef(basis); err != nil {
			return nil, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "basis[%d] 非法: %s", i, err.Error())
		}
	}

	rawHash := sha256.New()
	rawHash.Write(prevDigest)
	rawHash.Write([]byte(domainEventV1))
	h := &canonicalHasher{h: rawHash}
	h.writeStreamKey(env.GetRef().GetStreamKey())
	h.writeUint64(env.GetRef().GetSeq())
	h.writeString(env.GetProtocolVersion())
	h.writeSortedStrings(env.GetRequiredFeatures())
	h.writeString(env.GetOpId())
	h.writeBytes(env.GetIntentDigest())
	if env.ExpectedResourceRev != nil {
		h.writeByte(1)
		h.writeUint64(*env.ExpectedResourceRev)
	} else {
		h.writeByte(0)
	}
	h.writeEventRefs(env.GetParents())
	h.writeEventRefs(env.GetBasis())
	h.writePrincipal(env.GetPrincipal())
	h.writeString(env.GetAuthorityId())
	h.writeUint64(env.GetAuthEpoch())
	h.writeString(env.GetSubjectSubpath())
	h.writeString(env.GetFrom())
	h.writeString(env.GetTo())
	h.writeString(env.GetChannel())
	h.writeSortedStrings(env.GetExplicitMentions())
	h.writeSortedStrings(env.GetResolvedMentions())
	h.writeUint64(env.GetMembershipRev())
	h.writeStrings(env.GetRefUris())
	h.writeString(env.GetPayloadType())
	h.writeBytes(env.GetPayload())
	return h.sum(), nil
}

// VerifyEventChain 从指定起点前驱摘要与起始序号逐条校验权威事件链，防截断、中段篡改与同长分叉。
func VerifyEventChain(startPrevDigest []byte, expectedFirstSeq uint64, events []*nervv1.CanonicalEnvelope) ([]byte, error) {
	if len(startPrevDigest) != sha256.Size {
		return nil, NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "起始前驱摘要长度非法")
	}
	prev := slices.Clone(startPrevDigest)
	wantSeq := expectedFirstSeq
	for _, ev := range events {
		if ev == nil || ev.GetRef() == nil {
			return nil, NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "事件链中存在空事件或空 EventRef")
		}
		if ev.GetRef().GetSeq() != wantSeq {
			return nil, NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "事件链序号不连续：期望 %d，实际 %d", wantSeq, ev.GetRef().GetSeq())
		}
		got, err := ComputeEventDigest(prev, ev)
		if err != nil {
			return nil, err
		}
		if !bytes.Equal(got, ev.GetRef().GetEventDigest()) {
			return nil, NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "事件 #%d 链式 event_digest 校验失败，疑似截断或篡改", wantSeq)
		}
		prev = got
		wantSeq++
	}
	return prev, nil
}

// VerifyEventChainAtTail 在链式摘要核验基础上进一步校验所有事件严格属于预期 StreamKey，
// 且最终核验到达并精确匹配外部可信流尾 trustedTail（防传回截断前缀绕过检验）。
func VerifyEventChainAtTail(expectedStream *nervv1.StreamKey, startPrevDigest []byte, expectedFirstSeq uint64, events []*nervv1.CanonicalEnvelope, trustedTail *nervv1.EventRef) ([]byte, error) {
	if err := ValidateStreamKey(expectedStream); err != nil {
		return nil, NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "%s", err.Error())
	}
	if trustedTail != nil {
		if err := ValidateEventRef(trustedTail); err != nil {
			return nil, NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "可信流尾引用非法: %s", err.Error())
		}
		if !streamKeysEqual(expectedStream, trustedTail.GetStreamKey()) {
			return nil, NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "可信流尾 StreamKey 与目标流不一致")
		}
	}
	for _, ev := range events {
		if ev == nil || ev.GetRef() == nil || !streamKeysEqual(expectedStream, ev.GetRef().GetStreamKey()) {
			return nil, NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "事件链中包含不属于目标 StreamKey 的事件")
		}
	}
	tailDigest, err := VerifyEventChain(startPrevDigest, expectedFirstSeq, events)
	if err != nil {
		return nil, err
	}
	if trustedTail != nil {
		if len(events) == 0 {
			return nil, NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "事件链为空，未覆盖可信流尾 #%d", trustedTail.GetSeq())
		}
		lastSeq := events[len(events)-1].GetRef().GetSeq()
		if lastSeq < trustedTail.GetSeq() {
			return nil, NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "事件链截断：最后序号 #%d 落后于可信流尾 #%d", lastSeq, trustedTail.GetSeq())
		}
		if lastSeq == trustedTail.GetSeq() && !bytes.Equal(tailDigest, trustedTail.GetEventDigest()) {
			return nil, NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "同长度异内容分叉：序号 #%d 链尾摘要与可信流尾不一致", lastSeq)
		}
		if lastSeq > trustedTail.GetSeq() {
			// 在已校验链中精确定位 trustedTail.Seq 复核历史前缀摘要，防分叉覆盖。
			idx := int(trustedTail.GetSeq() - expectedFirstSeq)
			if idx < 0 || idx >= len(events) || !bytes.Equal(events[idx].GetRef().GetEventDigest(), trustedTail.GetEventDigest()) {
				return nil, NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "历史前缀序号 #%d 摘要与可信流尾不一致", trustedTail.GetSeq())
			}
		}
	}
	return tailDigest, nil
}

// ComputeBlindCommitment 计算盲评扇出流加盐承诺：SHA-256("nerv.blind_commit.v1\x00" || salt || canonical_payload)。
// 强制要求高熵随机 salt（>= 16 字节），防止低熵文本字典反推。
func ComputeBlindCommitment(salt, canonicalBodyOrArtifactRef []byte) ([]byte, error) {
	if len(salt) < 16 {
		return nil, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "盲评 salt 长度不足 16 字节")
	}
	if len(canonicalBodyOrArtifactRef) == 0 {
		return nil, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "盲评提交载荷不能为空")
	}
	h := newCanonicalHasher(domainCommitV1)
	h.writeBytes(salt)
	h.writeBytes(canonicalBodyOrArtifactRef)
	return h.sum(), nil
}

// ComputeActionDigest 计算主权确认卡签字绑定的 action_digest（严格排除非签名 Operator 附注）。
func ComputeActionDigest(actionType string, canonicalTypedParams []byte, resourceRev, policyRev uint64, nonce []byte, expiresAtUnixNs int64) ([]byte, error) {
	if actionType == "" || len(nonce) == 0 {
		return nil, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "actionType 与 nonce 均不能为空")
	}
	h := newCanonicalHasher(domainActionV1)
	h.writeString(actionType)
	h.writeBytes(canonicalTypedParams)
	h.writeUint64(resourceRev)
	h.writeUint64(policyRev)
	h.writeBytes(nonce)
	h.writeInt64(expiresAtUnixNs)
	return h.sum(), nil
}

func streamKeysEqual(a, b *nervv1.StreamKey) bool {
	if a == nil || b == nil {
		return false
	}
	return a.GetAuthorityId() == b.GetAuthorityId() &&
		a.GetScopeKind() == b.GetScopeKind() &&
		a.GetScopeId() == b.GetScopeId() &&
		a.GetHomeEpoch() == b.GetHomeEpoch()
}
