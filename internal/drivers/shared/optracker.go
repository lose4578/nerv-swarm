package shared

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sync"

	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type opLedgerEntry struct {
	digest []byte
	result *nervv1.OpResult
}

// OpTracker 维护驱动侧不依赖存活 Handle 的 4 元组 OpKey 幂等账本，
// 支撑 EffectAuthority.Lookup(ctx, OpKey) 与同键异参冲突检出。
type OpTracker struct {
	mu      sync.RWMutex
	entries map[string]opLedgerEntry
}

// NewOpTracker 创建通用 OpKey 追踪器。
func NewOpTracker() *OpTracker {
	return &OpTracker{
		entries: make(map[string]opLedgerEntry),
	}
}

// OpKeyID 将 4 元组 OpKey 编码为无歧义的规范查找键。
func OpKeyID(key *nervv1.OpKey) string {
	if key == nil {
		return ""
	}
	return fmt.Sprintf("%d:%s|%d:%s|%d:%s|%d:%s",
		len(key.GetIssuer()), key.GetIssuer(),
		len(key.GetSubjectId()), key.GetSubjectId(),
		len(key.GetTargetScope()), key.GetTargetScope(),
		len(key.GetOpId()), key.GetOpId(),
	)
}

// CheckOrGet 检查 OpKey 是否已执行。
// 若已存在且语义摘要一致，返回 (已存结果, true, nil)；
// 若已存在但摘要不同，返回 (冲突拒绝结果, true, nil)；
// 若尚未记录，返回 (nil, false, nil)。
func (t *OpTracker) CheckOrGet(key *nervv1.OpKey, semanticDigest []byte) (*nervv1.OpResult, bool, error) {
	if err := spi.ValidateOpKey(key); err != nil {
		return nil, false, err
	}
	id := OpKeyID(key)
	t.mu.RLock()
	entry, ok := t.entries[id]
	t.mu.RUnlock()
	if !ok {
		return nil, false, nil
	}
	if len(entry.digest) > 0 && len(semanticDigest) > 0 && !bytes.Equal(entry.digest, semanticDigest) {
		return NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "同 OpKey 对应不同的操作语义载荷"), true, nil
	}
	return proto.Clone(entry.result).(*nervv1.OpResult), true, nil
}

// Record 保存 OpKey 的最终三态结果与语义摘要。
func (t *OpTracker) Record(key *nervv1.OpKey, semanticDigest []byte, res *nervv1.OpResult) {
	if key == nil || res == nil {
		return
	}
	id := OpKeyID(key)
	digestCopy := append([]byte(nil), semanticDigest...)
	resCopy := proto.Clone(res).(*nervv1.OpResult)
	t.mu.Lock()
	t.entries[id] = opLedgerEntry{
		digest: digestCopy,
		result: resCopy,
	}
	t.mu.Unlock()
}

// Lookup 不依赖存活 Handle 按 4 元组 OpKey 核对操作结果。
func (t *OpTracker) Lookup(key *nervv1.OpKey) (*nervv1.OpResult, error) {
	if err := spi.ValidateOpKey(key); err != nil {
		return nil, err
	}
	id := OpKeyID(key)
	t.mu.RLock()
	entry, ok := t.entries[id]
	t.mu.RUnlock()
	if !ok {
		return NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到该 OpKey 对应的驱动执行记录"), nil
	}
	return proto.Clone(entry.result).(*nervv1.OpResult), nil
}

// SemanticDigest 对驱动操作名称及关键参数计算确定性 SHA-256 语义摘要。
func SemanticDigest(op string, parts ...[]byte) []byte {
	h := sha256.New()
	writeLenPrefixed(h, []byte(op))
	for _, p := range parts {
		writeLenPrefixed(h, p)
	}
	return h.Sum(nil)
}

// PermissionReplyDigest 绑定完整 10 元组 RequestKey 与审批决策生成语义摘要，
// 防止跨 request_generation 或正文/选项变更时复用旧 OpKey 误命中历史 L4 缓存。
func PermissionReplyDigest(op string, reqKey *nervv1.RequestKey, decision spi.PermissionDecision) []byte {
	return SemanticDigest(op,
		[]byte(reqKey.GetOwnerId()),
		[]byte(reqKey.GetNodeId()),
		[]byte(reqKey.GetInstanceId()),
		[]byte(fmt.Sprintf("%d:%d:%d:%d",
			reqKey.GetRunEpoch(),
			reqKey.GetConnEpoch(),
			reqKey.GetRequestGeneration(),
			reqKey.GetCardRev(),
		)),
		[]byte(reqKey.GetNativeRequestId()),
		reqKey.GetRequestDigest(),
		reqKey.GetOptionsDigest(),
		[]byte(decision.OptionID),
		[]byte(decision.Scope.String()),
		[]byte(decision.Reason),
		[]byte(decision.AnswerText),
	)
}

// ComputeRequestKeyDigests 计算原生权限请求正文与结构化选项列表的 32 字节 SHA-256 摘要。
func ComputeRequestKeyDigests(rawPayload []byte, options []*nervv1.PermissionOption) (reqDigest []byte, optsDigest []byte) {
	reqSum := sha256.Sum256(rawPayload)
	h := sha256.New()
	var cnt [4]byte
	binary.BigEndian.PutUint32(cnt[:], uint32(len(options)))
	h.Write(cnt[:])
	for _, opt := range options {
		if opt == nil {
			continue
		}
		writeLenPrefixed(h, []byte(opt.GetOptionId()))
		writeLenPrefixed(h, []byte(opt.GetLabel()))
		var scope [4]byte
		binary.BigEndian.PutUint32(scope[:], uint32(opt.GetScope()))
		h.Write(scope[:])
		if opt.GetRequiresSovereignSignoff() {
			h.Write([]byte{1})
		} else {
			h.Write([]byte{0})
		}
	}
	return reqSum[:], h.Sum(nil)
}

// VerifyRequestKeyMatch 严格核验 10 元组 RequestKey 每一字段完全匹配（防跨代、跨连接、跨正文错答）。
func VerifyRequestKeyMatch(expected, actual *nervv1.RequestKey) error {
	if err := spi.ValidateRequestKey(actual); err != nil {
		return err
	}
	if expected == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "待答原生权限请求不存在或已失效")
	}
	if expected.GetOwnerId() != actual.GetOwnerId() ||
		expected.GetNodeId() != actual.GetNodeId() ||
		expected.GetInstanceId() != actual.GetInstanceId() ||
		expected.GetNativeRequestId() != actual.GetNativeRequestId() {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "RequestKey 归属标识不匹配")
	}
	if expected.GetRunEpoch() != actual.GetRunEpoch() ||
		expected.GetConnEpoch() != actual.GetConnEpoch() ||
		expected.GetRequestGeneration() != actual.GetRequestGeneration() ||
		expected.GetCardRev() != actual.GetCardRev() {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
			"RequestKey 代次不匹配: expected(run=%d,conn=%d,gen=%d,card=%d) != actual(run=%d,conn=%d,gen=%d,card=%d)",
			expected.GetRunEpoch(), expected.GetConnEpoch(), expected.GetRequestGeneration(), expected.GetCardRev(),
			actual.GetRunEpoch(), actual.GetConnEpoch(), actual.GetRequestGeneration(), actual.GetCardRev(),
		)
	}
	if !bytes.Equal(expected.GetRequestDigest(), actual.GetRequestDigest()) ||
		!bytes.Equal(expected.GetOptionsDigest(), actual.GetOptionsDigest()) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "RequestKey 正文摘要或选项摘要不匹配")
	}
	return nil
}

// NewAcceptedResult 构造带有 L3/L4 证据回执的 ACCEPTED 操作结果。
func NewAcceptedResult(key *nervv1.OpKey, level nervv1.EvidenceLevel, evidence *nervv1.EffectEvidence) *nervv1.OpResult {
	var keyCopy *nervv1.OpKey
	if key != nil {
		keyCopy = proto.Clone(key).(*nervv1.OpKey)
	}
	return &nervv1.OpResult{
		Key:    keyCopy,
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Receipt: &nervv1.Receipt{
			OpKey:          keyCopy,
			EvidenceLevel:  level,
			IssuedAt:       timestamppb.Now(),
			EffectEvidence: evidence,
		},
	}
}

// NewRejectedResult 构造确定未生效的 REJECTED 操作结果。
func NewRejectedResult(key *nervv1.OpKey, code nervv1.ErrorCode, reason string) *nervv1.OpResult {
	var keyCopy *nervv1.OpKey
	if key != nil {
		keyCopy = proto.Clone(key).(*nervv1.OpKey)
	}
	return &nervv1.OpResult{
		Key:       keyCopy,
		Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED,
		ErrorCode: code,
		Reason:    reason,
	}
}

// NewUnknownResult 构造故障边界结果未明的 UNKNOWN 操作结果（严禁上游盲重试）。
func NewUnknownResult(key *nervv1.OpKey, reason string) *nervv1.OpResult {
	var keyCopy *nervv1.OpKey
	if key != nil {
		keyCopy = proto.Clone(key).(*nervv1.OpKey)
	}
	return &nervv1.OpResult{
		Key:       keyCopy,
		Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN,
		ErrorCode: nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
		Reason:    reason,
	}
}

func writeLenPrefixed(h interface{ Write([]byte) (int, error) }, b []byte) {
	var sz [4]byte
	binary.BigEndian.PutUint32(sz[:], uint32(len(b)))
	_, _ = h.Write(sz[:])
	_, _ = h.Write(b)
}
