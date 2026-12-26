package mesh

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
)

const (
	metaAuthorityID   = "nerv.authority_id"
	metaScopeKind     = "nerv.scope_kind"
	metaScopeID       = "nerv.scope_id"
	metaHomeEpoch     = "nerv.home_epoch"
	metaPrivateEscrow = "nerv.private_escrow"
)

var _ spi.AuthorityLog = (*NATSAuthorityLog)(nil)

// streamTrackState 维护单条权威流在定序器侧缓存的链尾摘要与恢复保护状态。
type streamTrackState struct {
	streamName       string
	subjectPrefix    string
	privateEscrow    bool
	lastSeq          uint64
	lastDigest       []byte
	recoveryRequired bool
	recoveryReason   string
}

// NATSAuthorityLog 基于嵌入式 NATS JetStream 2.12 实现单写者 spi.AuthorityLog。
type NATSAuthorityLog struct {
	js     jetstream.JetStream
	mu     sync.RWMutex
	states map[string]*streamTrackState
}

// NewNATSAuthorityLog 使用定序器独占的 JetStream 上下文构造 AuthorityLog。
func NewNATSAuthorityLog(js jetstream.JetStream) *NATSAuthorityLog {
	return &NATSAuthorityLog{
		js:     js,
		states: make(map[string]*streamTrackState),
	}
}

// StreamKeyID 返回 StreamKey 的规范索引键。
func StreamKeyID(sk *nervv1.StreamKey) string {
	return fmt.Sprintf("%s|%d|%s|%d", sk.GetAuthorityId(), sk.GetScopeKind(), sk.GetScopeId(), sk.GetHomeEpoch())
}

// StreamNameForKey 将 StreamKey 映射为合法的物理 JetStream Stream 名称（每个 Swarm/Room/Forum 1 条物理流）。
func StreamNameForKey(sk *nervv1.StreamKey, privateEscrow bool) string {
	kindTag := "SWARM"
	switch sk.GetScopeKind() {
	case nervv1.ScopeKind_SCOPE_KIND_ROOM:
		if privateEscrow {
			kindTag = "ESCROW_ROOM"
		} else {
			kindTag = "ROOM"
		}
	case nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT:
		kindTag = "FORUM_PROJ"
	case nervv1.ScopeKind_SCOPE_KIND_FORUM_GLOBAL:
		kindTag = "FORUM_GLOBAL"
	}
	raw := fmt.Sprintf("NERV_%s_%s_%s_E%d", sk.GetAuthorityId(), kindTag, sk.GetScopeId(), sk.GetHomeEpoch())
	return sanitizeStreamName(raw)
}

// SubjectPrefixForKey 生成符合 Doc 01 §3.1 的隔离权威 Subject 前缀。
func SubjectPrefixForKey(sk *nervv1.StreamKey, privateEscrow bool) string {
	switch sk.GetScopeKind() {
	case nervv1.ScopeKind_SCOPE_KIND_ROOM:
		if privateEscrow {
			return fmt.Sprintf("nerv.%s.escrow.room.%s.e%d", sk.GetAuthorityId(), sk.GetScopeId(), sk.GetHomeEpoch())
		}
		return fmt.Sprintf("nerv.%s.room.%s.e%d", sk.GetAuthorityId(), sk.GetScopeId(), sk.GetHomeEpoch())
	case nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT:
		return fmt.Sprintf("nerv.%s.forum.project.%s.e%d", sk.GetAuthorityId(), sk.GetScopeId(), sk.GetHomeEpoch())
	case nervv1.ScopeKind_SCOPE_KIND_FORUM_GLOBAL:
		return fmt.Sprintf("nerv.%s.forum.global.e%d", sk.GetAuthorityId(), sk.GetHomeEpoch())
	default:
		return fmt.Sprintf("nerv.%s.swarm.%s.e%d", sk.GetAuthorityId(), sk.GetScopeId(), sk.GetHomeEpoch())
	}
}

func sanitizeStreamName(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

// EnsureStream 按防裁切不变量创建或校验权威 JetStream 流。
func (l *NATSAuthorityLog) EnsureStream(ctx context.Context, cfg spi.AuthorityStreamConfig) error {
	if err := spi.ValidateAuthorityStreamConfig(cfg); err != nil {
		return err
	}
	if err := spi.ValidateStreamKey(cfg.StreamKey); err != nil {
		return err
	}

	streamName := StreamNameForKey(cfg.StreamKey, cfg.PrivateEscrow)
	prefix := SubjectPrefixForKey(cfg.StreamKey, cfg.PrivateEscrow)
	subjects := cfg.Subjects
	if len(subjects) == 0 {
		subjects = []string{prefix + ".>"}
	}
	// 严格校验每个 subject 都落在当前 authority_id 隔离前缀下，防跨权威交叠
	authPrefix := fmt.Sprintf("nerv.%s.", cfg.StreamKey.GetAuthorityId())
	for _, s := range subjects {
		if !strings.HasPrefix(s, authPrefix) {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "权威流 subject %q 必须以 %q 为隔离前缀", s, authPrefix)
		}
	}

	jsCfg := jetstream.StreamConfig{
		Name:               streamName,
		Subjects:           subjects,
		Storage:            jetstream.FileStorage,
		MaxBytes:           cfg.MaxBytes,
		MaxAge:             0, // 严禁按时间自动老化截断
		DenyDelete:         true,
		DenyPurge:          true,
		AllowRollup:        false,
		AllowAtomicPublish: true, // NATS 2.12 原生全有或全无原子批提交（支撑 P1-15）
		Discard:            jetstream.DiscardNew,
		Metadata: map[string]string{
			metaAuthorityID:   cfg.StreamKey.GetAuthorityId(),
			metaScopeKind:     strconv.Itoa(int(cfg.StreamKey.GetScopeKind())),
			metaScopeID:       cfg.StreamKey.GetScopeId(),
			metaHomeEpoch:     strconv.FormatUint(cfg.StreamKey.GetHomeEpoch(), 10),
			metaPrivateEscrow: strconv.FormatBool(cfg.PrivateEscrow),
		},
	}

	st, err := l.js.Stream(ctx, streamName)
	if err != nil {
		if !errors.Is(err, jetstream.ErrStreamNotFound) {
			return err
		}
		st, err = l.js.CreateStream(ctx, jsCfg)
		if err != nil {
			return mapJetStreamErr(err)
		}
	} else {
		// 既有流必须核验防裁切不变量
		info, err := st.Info(ctx)
		if err != nil {
			return mapJetStreamErr(err)
		}
		sc := info.Config
		if !sc.DenyDelete || !sc.DenyPurge || sc.AllowRollup || sc.MaxAge != 0 || sc.Discard != jetstream.DiscardNew {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "既有权威流 %s 违反防裁切不变量", streamName)
		}
	}

	genesis, err := spi.GenesisDigest(cfg.StreamKey)
	if err != nil {
		return err
	}

	info, err := st.Info(ctx)
	if err != nil {
		return mapJetStreamErr(err)
	}
	lastSeq := info.State.LastSeq
	lastDigest := genesis
	if lastSeq > 0 {
		msg, err := st.GetMsg(ctx, lastSeq)
		if err != nil {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "读取流尾 #%d 失败: %v", lastSeq, err)
		}
		var env nervv1.CanonicalEnvelope
		if err := proto.Unmarshal(msg.Data, &env); err != nil {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "解析流尾 #%d 信封失败: %v", lastSeq, err)
		}
		if len(env.GetRef().GetEventDigest()) != 32 {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "流尾 #%d 缺少 32 字节链式 event_digest", lastSeq)
		}
		lastDigest = env.GetRef().GetEventDigest()
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	key := StreamKeyID(cfg.StreamKey)
	existing := l.states[key]
	if existing != nil && existing.recoveryRequired {
		// 已进入 RECOVERY_REQUIRED 的流绝不因重新 EnsureStream 静默解除保护
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "%s", existing.recoveryReason)
	}
	l.states[key] = &streamTrackState{
		streamName:    streamName,
		subjectPrefix: prefix,
		privateEscrow: cfg.PrivateEscrow,
		lastSeq:       lastSeq,
		lastDigest:    bytes.Clone(lastDigest),
	}
	return nil
}

// VerifyStartupChain 启动时全量重算权威流链式 event_digest 并与外部检查点核验；
// 一旦发现截断、同长分叉或中段篡改，立即冻结该流为 RECOVERY_REQUIRED 并拒绝全部写入。
func (l *NATSAuthorityLog) VerifyStartupChain(ctx context.Context, stream *nervv1.StreamKey, externalCheckpoint *nervv1.EventRef) error {
	if err := spi.ValidateStreamKey(stream); err != nil {
		return err
	}
	st, track, err := l.resolveStream(ctx, stream)
	if err != nil {
		return err
	}
	info, err := st.Info(ctx)
	if err != nil {
		return mapJetStreamErr(err)
	}

	genesis, err := spi.GenesisDigest(stream)
	if err != nil {
		return err
	}

	markRecovery := func(reason string) error {
		l.mu.Lock()
		track.recoveryRequired = true
		track.recoveryReason = reason
		l.mu.Unlock()
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "%s", reason)
	}

	events := make([]*nervv1.CanonicalEnvelope, 0, info.State.LastSeq)
	for seq := uint64(1); seq <= info.State.LastSeq; seq++ {
		rawMsg, err := st.GetMsg(ctx, seq)
		if err != nil {
			return markRecovery(fmt.Sprintf("权威流 #%d 缺失或块校验损坏: %v", seq, err))
		}
		var env nervv1.CanonicalEnvelope
		if err := proto.Unmarshal(rawMsg.Data, &env); err != nil {
			return markRecovery(fmt.Sprintf("权威流 #%d 信封反序列化损坏: %v", seq, err))
		}
		events = append(events, &env)
	}

	tailDigest, err := spi.VerifyEventChain(genesis, 1, events)
	if err != nil {
		return markRecovery(err.Error())
	}

	if externalCheckpoint != nil && externalCheckpoint.GetSeq() > 0 {
		if info.State.LastSeq < externalCheckpoint.GetSeq() {
			return markRecovery(fmt.Sprintf("检测到日志截断: disk_seq=%d < external_seq=%d", info.State.LastSeq, externalCheckpoint.GetSeq()))
		}
		ckptEv := events[externalCheckpoint.GetSeq()-1]
		if !bytes.Equal(ckptEv.GetRef().GetEventDigest(), externalCheckpoint.GetEventDigest()) {
			return markRecovery(fmt.Sprintf("检测到同序号链式摘要分叉/篡改 at seq=%d", externalCheckpoint.GetSeq()))
		}
	}

	l.mu.Lock()
	track.lastSeq = info.State.LastSeq
	track.lastDigest = bytes.Clone(tailDigest)
	l.mu.Unlock()
	return nil
}

// Append 携带 Nats-Expected-Last-Sequence 条件追加已决事件，并自动计算写入链式 event_digest。
func (l *NATSAuthorityLog) Append(ctx context.Context, stream *nervv1.StreamKey, expectedLastSeq uint64, env *nervv1.CanonicalEnvelope) (*nervv1.EventRef, error) {
	if err := spi.ValidateStreamKey(stream); err != nil {
		return nil, err
	}
	if env == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "待追加信封不能为空")
	}

	st, track, err := l.resolveStream(ctx, stream)
	if err != nil {
		return nil, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if track.recoveryRequired {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "%s", track.recoveryReason)
	}

	// 若调用方传入的 expectedLastSeq 与本地缓存不同，先查一次真实流尾以便精准返回 EXPECTED_SEQ_MISMATCH
	if expectedLastSeq != track.lastSeq {
		info, ierr := st.Info(ctx)
		if ierr != nil {
			return nil, mapJetStreamErr(ierr)
		}
		if info.State.LastSeq != expectedLastSeq {
			return nil, spi.NewError(
				nervv1.ErrorCode_ERROR_CODE_EXPECTED_SEQ_MISMATCH,
				"条件追加期望流尾 %d 与实际流尾 %d 不一致", expectedLastSeq, info.State.LastSeq,
			)
		}
		// 同步真实流尾摘要（适配外部同步写入或重启恢复后的首次写入）
		if info.State.LastSeq == 0 {
			g, gerr := spi.GenesisDigest(stream)
			if gerr != nil {
				return nil, gerr
			}
			track.lastSeq = 0
			track.lastDigest = g
		} else {
			rawMsg, gerr := st.GetMsg(ctx, info.State.LastSeq)
			if gerr != nil {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "读取流尾 #%d 失败: %v", info.State.LastSeq, gerr)
			}
			var tailEnv nervv1.CanonicalEnvelope
			if uerr := proto.Unmarshal(rawMsg.Data, &tailEnv); uerr != nil {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "解析流尾 #%d 失败: %v", info.State.LastSeq, uerr)
			}
			track.lastSeq = info.State.LastSeq
			track.lastDigest = bytes.Clone(tailEnv.GetRef().GetEventDigest())
		}
	}

	cloned := proto.Clone(env).(*nervv1.CanonicalEnvelope)
	cloned.TargetStream = proto.Clone(stream).(*nervv1.StreamKey)
	if cloned.AuthorityId == "" {
		cloned.AuthorityId = stream.GetAuthorityId()
	}
	nextSeq := expectedLastSeq + 1
	cloned.Ref = &nervv1.EventRef{
		StreamKey: proto.Clone(stream).(*nervv1.StreamKey),
		Seq:       nextSeq,
	}
	digest, err := spi.ComputeEventDigest(track.lastDigest, cloned)
	if err != nil {
		return nil, err
	}
	cloned.Ref.EventDigest = digest

	rawBytes, err := proto.Marshal(cloned)
	if err != nil {
		return nil, err
	}

	subpath := strings.TrimPrefix(cloned.GetSubjectSubpath(), ".")
	if subpath == "" {
		subpath = "board.main"
	}
	pubSubj := track.subjectPrefix + "." + subpath

	ack, err := l.js.Publish(ctx, pubSubj, rawBytes, jetstream.WithExpectLastSequence(expectedLastSeq))
	if err != nil {
		return nil, mapJetStreamErr(err)
	}
	if ack.Sequence != nextSeq {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "定序器序号异常：预期 %d 实际 %d", nextSeq, ack.Sequence)
	}

	track.lastSeq = nextSeq
	track.lastDigest = bytes.Clone(digest)
	return proto.Clone(cloned.Ref).(*nervv1.EventRef), nil
}

// AppendBatch 利用 JetStream 2.12 原生 AllowAtomicPublish（Nats-Batch-Id/Sequence/Commit）
// 实现全有或全无原子批提交：任一校验/CAS/容量错误均整批中止，绝不留下半提交事件（P1-15）。
func (l *NATSAuthorityLog) AppendBatch(ctx context.Context, stream *nervv1.StreamKey, expectedLastSeq uint64, envs []*nervv1.CanonicalEnvelope) ([]*nervv1.EventRef, error) {
	if len(envs) == 0 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "批量追加事件列表不能为空")
	}
	if len(envs) == 1 {
		ref, err := l.Append(ctx, stream, expectedLastSeq, envs[0])
		if err != nil {
			return nil, err
		}
		return []*nervv1.EventRef{ref}, nil
	}
	if err := spi.ValidateStreamKey(stream); err != nil {
		return nil, err
	}

	st, track, err := l.resolveStream(ctx, stream)
	if err != nil {
		return nil, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if track.recoveryRequired {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "%s", track.recoveryReason)
	}

	// 若流建于旧配置尚未开启 AllowAtomicPublish，就地补开（不削弱防裁切不变量）
	info, err := st.Info(ctx)
	if err != nil {
		return nil, mapJetStreamErr(err)
	}
	if !info.Config.AllowAtomicPublish {
		upd := info.Config
		upd.AllowAtomicPublish = true
		if _, err := l.js.UpdateStream(ctx, upd); err != nil {
			return nil, mapJetStreamErr(err)
		}
	}

	if expectedLastSeq != track.lastSeq {
		if info.State.LastSeq != expectedLastSeq {
			return nil, spi.NewError(
				nervv1.ErrorCode_ERROR_CODE_EXPECTED_SEQ_MISMATCH,
				"批量条件追加期望流尾 %d 与实际流尾 %d 不一致", expectedLastSeq, info.State.LastSeq,
			)
		}
		if info.State.LastSeq == 0 {
			g, gerr := spi.GenesisDigest(stream)
			if gerr != nil {
				return nil, gerr
			}
			track.lastSeq = 0
			track.lastDigest = g
		} else {
			rawMsg, gerr := st.GetMsg(ctx, info.State.LastSeq)
			if gerr != nil {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "读取流尾 #%d 失败: %v", info.State.LastSeq, gerr)
			}
			var tailEnv nervv1.CanonicalEnvelope
			if uerr := proto.Unmarshal(rawMsg.Data, &tailEnv); uerr != nil {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "解析流尾 #%d 失败: %v", info.State.LastSeq, uerr)
			}
			track.lastSeq = info.State.LastSeq
			track.lastDigest = bytes.Clone(tailEnv.GetRef().GetEventDigest())
		}
	}

	// 预先完成整批链式 event_digest 计算与序列化，确保任何本地校验失败零发包
	type stagedMsg struct {
		subj string
		raw  []byte
		ref  *nervv1.EventRef
	}
	staged := make([]stagedMsg, 0, len(envs))
	prevDigest := bytes.Clone(track.lastDigest)
	for i, env := range envs {
		if env == nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "批量追加包含空信封 (index=%d)", i)
		}
		cloned := proto.Clone(env).(*nervv1.CanonicalEnvelope)
		cloned.TargetStream = proto.Clone(stream).(*nervv1.StreamKey)
		if cloned.AuthorityId == "" {
			cloned.AuthorityId = stream.GetAuthorityId()
		}
		seq := expectedLastSeq + uint64(i) + 1
		cloned.Ref = &nervv1.EventRef{
			StreamKey: proto.Clone(stream).(*nervv1.StreamKey),
			Seq:       seq,
		}
		digest, err := spi.ComputeEventDigest(prevDigest, cloned)
		if err != nil {
			return nil, err
		}
		cloned.Ref.EventDigest = digest
		rawBytes, err := proto.Marshal(cloned)
		if err != nil {
			return nil, err
		}
		subpath := strings.TrimPrefix(cloned.GetSubjectSubpath(), ".")
		if subpath == "" {
			subpath = "board.main"
		}
		staged = append(staged, stagedMsg{
			subj: track.subjectPrefix + "." + subpath,
			raw:  rawBytes,
			ref:  proto.Clone(cloned.Ref).(*nervv1.EventRef),
		})
		prevDigest = digest
	}

	batchID := fmt.Sprintf("nerv-b-%d-%d", expectedLastSeq, time.Now().UnixNano())
	nc := l.js.Conn()

	// 发送前 n-1 条暂存消息（带 Nats-Batch-Id/Sequence，首条携带 Nats-Expected-Last-Sequence）
	for i := 0; i < len(staged)-1; i++ {
		m := nats.NewMsg(staged[i].subj)
		m.Data = staged[i].raw
		m.Header.Set("Nats-Batch-Id", batchID)
		m.Header.Set("Nats-Batch-Sequence", strconv.Itoa(i+1))
		if i == 0 {
			m.Header.Set("Nats-Expected-Last-Sequence", strconv.FormatUint(expectedLastSeq, 10))
		}
		resp, err := nc.RequestMsgWithContext(ctx, m)
		if err != nil {
			return nil, mapJetStreamErr(err)
		}
		if len(resp.Data) > 0 {
			var pubResp struct {
				Error *jetstream.APIError `json:"error,omitempty"`
			}
			if json.Unmarshal(resp.Data, &pubResp) == nil && pubResp.Error != nil {
				return nil, mapJetStreamErr(pubResp.Error)
			}
		}
	}

	// 发送末条带 Nats-Batch-Commit: 1 的提交消息，触发服务端原子落盘
	lastIdx := len(staged) - 1
	commitMsg := nats.NewMsg(staged[lastIdx].subj)
	commitMsg.Data = staged[lastIdx].raw
	commitMsg.Header.Set("Nats-Batch-Id", batchID)
	commitMsg.Header.Set("Nats-Batch-Sequence", strconv.Itoa(len(staged)))
	commitMsg.Header.Set("Nats-Batch-Commit", "1")
	ack, err := l.js.PublishMsg(ctx, commitMsg)
	if err != nil {
		return nil, mapJetStreamErr(err)
	}
	wantLastSeq := expectedLastSeq + uint64(len(staged))
	if ack.Sequence != wantLastSeq {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "原子批提交尾序号异常：预期 %d 实际 %d", wantLastSeq, ack.Sequence)
	}

	track.lastSeq = wantLastSeq
	track.lastDigest = bytes.Clone(prevDigest)
	refs := make([]*nervv1.EventRef, len(staged))
	for i, s := range staged {
		refs[i] = s.ref
	}
	return refs, nil
}

// isPrivateEscrowStream 精准判定是否为 blind_round 私有托管流：
// 1) 优先以持久化 JetStream Metadata["nerv.private_escrow"] 为权威依据（严禁凭流名子串误伤普通流）；
// 2) 无元数据时仅按结构化权威 Subject（nerv.<auth>.escrow.room.<id>.e<epoch>.>）回退识别。
func isPrivateEscrowStream(info *jetstream.StreamInfo) bool {
	if info == nil {
		return false
	}
	if v, ok := info.Config.Metadata[metaPrivateEscrow]; ok {
		return v == "true"
	}
	for _, subj := range info.Config.Subjects {
		parts := strings.Split(subj, ".")
		if len(parts) >= 6 && parts[0] == "nerv" && parts[2] == "escrow" && parts[3] == "room" {
			return true
		}
	}
	return false
}

// ListAuthorityStreams 直接从磁盘 JetStream 枚举全部非私有托管权威流（跳过 KV_ / NERV_CTL_ / 私有托管流），
// 供 Hub / Standalone 重启开放服务前自动逐流调用 RecoverStream 重建 opLedger 与链式校验（NEW-P0-03）。
func (l *NATSAuthorityLog) ListAuthorityStreams(ctx context.Context) ([]*nervv1.StreamKey, error) {
	lister := l.js.ListStreams(ctx)
	seen := make(map[string]*nervv1.StreamKey)
	for info := range lister.Info() {
		if info == nil {
			continue
		}
		name := info.Config.Name
		if strings.HasPrefix(name, "KV_") {
			continue
		}
		// 仅跳过无权威流元数据的控制流（NERV_CTL_*）
		if strings.HasPrefix(name, "NERV_CTL_") && info.Config.Metadata[metaAuthorityID] == "" {
			continue
		}
		if isPrivateEscrowStream(info) {
			continue
		}
		sk := extractStreamKeyFromInfo(ctx, l.js, info)
		if sk == nil {
			continue
		}
		if err := spi.ValidateStreamKey(sk); err != nil {
			continue
		}
		seen[StreamKeyID(sk)] = sk
	}
	if err := lister.Err(); err != nil {
		return nil, mapJetStreamErr(err)
	}

	ids := make([]string, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	out := make([]*nervv1.StreamKey, 0, len(ids))
	for _, id := range ids {
		out = append(out, proto.Clone(seen[id]).(*nervv1.StreamKey))
	}
	return out, nil
}

func extractStreamKeyFromInfo(ctx context.Context, js jetstream.JetStream, info *jetstream.StreamInfo) *nervv1.StreamKey {
	// 1. 优先从持久化 StreamConfig.Metadata 精确还原
	md := info.Config.Metadata
	if auth := md[metaAuthorityID]; auth != "" {
		kindInt, kerr := strconv.Atoi(md[metaScopeKind])
		epoch, eerr := strconv.ParseUint(md[metaHomeEpoch], 10, 64)
		scopeID := md[metaScopeID]
		if kerr == nil && eerr == nil && epoch > 0 {
			return &nervv1.StreamKey{
				AuthorityId: auth,
				ScopeKind:   nervv1.ScopeKind(kindInt),
				ScopeId:     scopeID,
				HomeEpoch:   epoch,
			}
		}
	}
	// 2. 回退读取首条事件的 TargetStream（兼容旧流）
	if info.State.Msgs > 0 && info.State.FirstSeq > 0 {
		if st, err := js.Stream(ctx, info.Config.Name); err == nil {
			if msg, err := st.GetMsg(ctx, info.State.FirstSeq); err == nil {
				var env nervv1.CanonicalEnvelope
				if proto.Unmarshal(msg.Data, &env) == nil && env.GetTargetStream() != nil {
					return env.GetTargetStream()
				}
			}
		}
	}
	// 3. 回退解析权威 Subject 前缀：nerv.<authority>.{swarm|room|forum.project|forum.global}.<scope>.e<epoch>.>
	for _, subj := range info.Config.Subjects {
		if sk := parseSubjectToStreamKey(subj); sk != nil {
			return sk
		}
	}
	return nil
}

func parseSubjectToStreamKey(subj string) *nervv1.StreamKey {
	parts := strings.Split(subj, ".")
	if len(parts) < 5 || parts[0] != "nerv" {
		return nil
	}
	authID := parts[1]
	switch parts[2] {
	case "swarm":
		if len(parts) < 5 || !strings.HasPrefix(parts[4], "e") {
			return nil
		}
		ep, err := strconv.ParseUint(strings.TrimPrefix(parts[4], "e"), 10, 64)
		if err != nil || ep == 0 {
			return nil
		}
		return &nervv1.StreamKey{AuthorityId: authID, ScopeKind: nervv1.ScopeKind_SCOPE_KIND_SWARM, ScopeId: parts[3], HomeEpoch: ep}
	case "room":
		if len(parts) < 5 || !strings.HasPrefix(parts[4], "e") {
			return nil
		}
		ep, err := strconv.ParseUint(strings.TrimPrefix(parts[4], "e"), 10, 64)
		if err != nil || ep == 0 {
			return nil
		}
		return &nervv1.StreamKey{AuthorityId: authID, ScopeKind: nervv1.ScopeKind_SCOPE_KIND_ROOM, ScopeId: parts[3], HomeEpoch: ep}
	case "forum":
		if parts[3] == "global" && len(parts) >= 5 && strings.HasPrefix(parts[4], "e") {
			ep, err := strconv.ParseUint(strings.TrimPrefix(parts[4], "e"), 10, 64)
			if err != nil || ep == 0 {
				return nil
			}
			return &nervv1.StreamKey{AuthorityId: authID, ScopeKind: nervv1.ScopeKind_SCOPE_KIND_FORUM_GLOBAL, ScopeId: "global", HomeEpoch: ep}
		}
		if parts[3] == "project" && len(parts) >= 6 && strings.HasPrefix(parts[5], "e") {
			ep, err := strconv.ParseUint(strings.TrimPrefix(parts[5], "e"), 10, 64)
			if err != nil || ep == 0 {
				return nil
			}
			return &nervv1.StreamKey{AuthorityId: authID, ScopeKind: nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT, ScopeId: parts[4], HomeEpoch: ep}
		}
	}
	return nil
}

// Read 顺序读取 afterSeq 之后的已决事件，用于权威折叠恢复与只读投影。
func (l *NATSAuthorityLog) Read(ctx context.Context, stream *nervv1.StreamKey, afterSeq uint64, limit int) ([]*nervv1.CanonicalEnvelope, error) {
	if err := spi.ValidateStreamKey(stream); err != nil {
		return nil, err
	}
	st, _, err := l.resolveStream(ctx, stream)
	if err != nil {
		return nil, err
	}
	info, err := st.Info(ctx)
	if err != nil {
		return nil, mapJetStreamErr(err)
	}
	if info.State.LastSeq <= afterSeq {
		return nil, nil
	}
	start := afterSeq + 1
	end := info.State.LastSeq
	if limit > 0 && end-start+1 > uint64(limit) {
		end = start + uint64(limit) - 1
	}

	out := make([]*nervv1.CanonicalEnvelope, 0, end-start+1)
	for seq := start; seq <= end; seq++ {
		rawMsg, err := st.GetMsg(ctx, seq)
		if err != nil {
			if errors.Is(err, jetstream.ErrMsgNotFound) {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "权威流 #%d 缺失，疑似块损坏", seq)
			}
			return nil, mapJetStreamErr(err)
		}
		var env nervv1.CanonicalEnvelope
		if err := proto.Unmarshal(rawMsg.Data, &env); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "权威流 #%d 反序列化失败: %v", seq, err)
		}
		out = append(out, &env)
	}
	return out, nil
}

// ReadBySeqs 按精确序号集合随机拉取已决事件。
func (l *NATSAuthorityLog) ReadBySeqs(ctx context.Context, stream *nervv1.StreamKey, seqs []uint64) ([]*nervv1.CanonicalEnvelope, error) {
	if err := spi.ValidateStreamKey(stream); err != nil {
		return nil, err
	}
	if len(seqs) == 0 {
		return nil, nil
	}
	st, _, err := l.resolveStream(ctx, stream)
	if err != nil {
		return nil, err
	}
	out := make([]*nervv1.CanonicalEnvelope, 0, len(seqs))
	for _, seq := range seqs {
		rawMsg, err := st.GetMsg(ctx, seq)
		if err != nil {
			if errors.Is(err, jetstream.ErrMsgNotFound) {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "权威流不存在序号 #%d", seq)
			}
			return nil, mapJetStreamErr(err)
		}
		var env nervv1.CanonicalEnvelope
		if err := proto.Unmarshal(rawMsg.Data, &env); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "权威流 #%d 反序列化失败: %v", seq, err)
		}
		out = append(out, &env)
	}
	return out, nil
}

// Tail 返回权威流尾最新 (StreamKey, seq, event_digest)。空流时返回 seq=0 与创世前驱摘要。
func (l *NATSAuthorityLog) Tail(ctx context.Context, stream *nervv1.StreamKey) (*nervv1.EventRef, error) {
	if err := spi.ValidateStreamKey(stream); err != nil {
		return nil, err
	}
	st, _, err := l.resolveStream(ctx, stream)
	if err != nil {
		return nil, err
	}
	info, err := st.Info(ctx)
	if err != nil {
		return nil, mapJetStreamErr(err)
	}
	if info.State.LastSeq == 0 {
		g, err := spi.GenesisDigest(stream)
		if err != nil {
			return nil, err
		}
		return &nervv1.EventRef{
			StreamKey:   proto.Clone(stream).(*nervv1.StreamKey),
			Seq:         0,
			EventDigest: g,
		}, nil
	}
	rawMsg, err := st.GetMsg(ctx, info.State.LastSeq)
	if err != nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "读取流尾 #%d 失败: %v", info.State.LastSeq, err)
	}
	var env nervv1.CanonicalEnvelope
	if err := proto.Unmarshal(rawMsg.Data, &env); err != nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "解析流尾 #%d 失败: %v", info.State.LastSeq, err)
	}
	return &nervv1.EventRef{
		StreamKey:   proto.Clone(stream).(*nervv1.StreamKey),
		Seq:         info.State.LastSeq,
		EventDigest: bytes.Clone(env.GetRef().GetEventDigest()),
	}, nil
}

func (l *NATSAuthorityLog) resolveStream(ctx context.Context, stream *nervv1.StreamKey) (jetstream.Stream, *streamTrackState, error) {
	key := StreamKeyID(stream)
	l.mu.RLock()
	track := l.states[key]
	l.mu.RUnlock()

	var streamName string
	if track != nil {
		streamName = track.streamName
	} else {
		streamName = StreamNameForKey(stream, false)
	}

	st, err := l.js.Stream(ctx, streamName)
	if err != nil {
		if errors.Is(err, jetstream.ErrStreamNotFound) {
			return nil, nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "权威流 %s 不存在", streamName)
		}
		return nil, nil, mapJetStreamErr(err)
	}

	if track == nil {
		genesis, gerr := spi.GenesisDigest(stream)
		if gerr != nil {
			return nil, nil, gerr
		}
		info, ierr := st.Info(ctx)
		if ierr != nil {
			return nil, nil, mapJetStreamErr(ierr)
		}
		lastDigest := genesis
		if info.State.LastSeq > 0 {
			rawMsg, merr := st.GetMsg(ctx, info.State.LastSeq)
			if merr == nil {
				var tailEnv nervv1.CanonicalEnvelope
				if proto.Unmarshal(rawMsg.Data, &tailEnv) == nil && len(tailEnv.GetRef().GetEventDigest()) == 32 {
					lastDigest = tailEnv.GetRef().GetEventDigest()
				}
			}
		}
		l.mu.Lock()
		if l.states[key] == nil {
			l.states[key] = &streamTrackState{
				streamName:    streamName,
				subjectPrefix: SubjectPrefixForKey(stream, false),
				lastSeq:       info.State.LastSeq,
				lastDigest:    bytes.Clone(lastDigest),
			}
		}
		track = l.states[key]
		l.mu.Unlock()
	}

	return st, track, nil
}

// mapJetStreamErr 将 NATS JetStream 错误精准映射为附录 A 规范 ErrorCode。
func mapJetStreamErr(err error) error {
	if err == nil {
		return nil
	}
	var apiErr *jetstream.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode {
		case 10071: // wrong last sequence
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_SEQ_MISMATCH, "%s", apiErr.Error())
		case 10077, 10047: // max bytes / discard new reached
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_STORAGE_FULL_DISCARD_NEW, "%s", apiErr.Error())
		case 10109: // sealed stream
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_MOVED, "权威流已封存: %s", apiErr.Error())
		case 10059, 10037: // stream or message not found
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "%s", apiErr.Error())
		}
	}
	if errors.Is(err, jetstream.ErrStreamNotFound) || errors.Is(err, jetstream.ErrMsgNotFound) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "%v", err)
	}
	return err
}
