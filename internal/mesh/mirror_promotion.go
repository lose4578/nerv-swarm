package mesh

import (
	"bytes"
	"context"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
)

// MirrorPromotionResult 记录 Wave 2 合作式跨 domain Mirror 原位提升的权威封存与续号证据。
type MirrorPromotionResult struct {
	DataTailSeq     uint64
	SealSeq         uint64
	NextSeq         uint64
	PrefixDigest120 []byte
	SealDigest121   []byte
	PromotedStream  string
}

// SealLeafStreamForMigration 执行 Pre-Wave-0 实证锁定的三联封写前两步（Step 1 & 2）：
// 1) 在 Leaf 权威流尾追加占据 seal_seq = data_tail + 1 的 ctl.home_sealed 控制事件；
// 2) 摘除业务 subject 前缀并同步将旧 Leaf 流置为 Sealed=true（规避 JetStream 2.12 空 Subjects 回填 [StreamName] 陷阱，永久封死本地写入且不阻断 Hub Mirror 追齐）。
// 注：第三层防护（Hub LeafNode 发布 ACL 禁止旧 Leaf 向已迁移业务前缀透传）由 Hub 账户 ACL 强制保障。
func SealLeafStreamForMigration(
	ctx context.Context,
	leafLog *NATSAuthorityLog,
	streamKey *nervv1.StreamKey,
	sealPrincipal *nervv1.Principal,
	opID string,
	targetAuthorityID string,
) (*MirrorPromotionResult, error) {
	if leafLog == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "leafLog 不能为空")
	}
	tailRef, err := leafLog.Tail(ctx, streamKey)
	if err != nil {
		return nil, err
	}
	dataTail := tailRef.GetSeq()
	sealSeq := dataTail + 1

	sealPayload, err := proto.Marshal(&nervv1.HomeSealedEvent{
		HomeEpoch:      streamKey.GetHomeEpoch(),
		DataTail:       dataTail,
		SealSeq:        sealSeq,
		PrefixDigest:   bytes.Clone(tailRef.GetEventDigest()),
		NewAuthorityId: targetAuthorityID,
	})
	if err != nil {
		return nil, err
	}

	sealEnv := &nervv1.CanonicalEnvelope{
		ProtocolVersion: "1.0.0",
		TargetStream:    proto.Clone(streamKey).(*nervv1.StreamKey),
		OpId:            opID,
		Principal:       sealPrincipal,
		AuthorityId:     streamKey.GetAuthorityId(),
		SubjectSubpath:  "ctl.home_sealed",
		PayloadType:     "nerv.v1.HomeSealedEvent",
		Payload:         sealPayload,
	}
	intentDigest, err := spi.ComputeIntentDigest(sealEnv)
	if err != nil {
		return nil, err
	}
	sealEnv.IntentDigest = intentDigest

	sealRef, err := leafLog.Append(ctx, streamKey, dataTail, sealEnv)
	if err != nil {
		return nil, err
	}
	if sealRef.GetSeq() != sealSeq {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "封存事件序号异常：期望 %d 实际 %d", sealSeq, sealRef.GetSeq())
	}

	// Step 2：摘除业务 subject + 不可逆置 Sealed=true
	streamName := StreamNameForKey(streamKey, false)
	st, err := leafLog.js.Stream(ctx, streamName)
	if err != nil {
		return nil, mapJetStreamErr(err)
	}
	info, err := st.Info(ctx)
	if err != nil {
		return nil, mapJetStreamErr(err)
	}
	cfg := info.Config
	cfg.Subjects = []string{}
	cfg.Sealed = true
	if _, err := leafLog.js.UpdateStream(ctx, cfg); err != nil {
		return nil, mapJetStreamErr(err)
	}

	return &MirrorPromotionResult{
		DataTailSeq:     dataTail,
		SealSeq:         sealSeq,
		NextSeq:         sealSeq + 1,
		PrefixDigest120: bytes.Clone(tailRef.GetEventDigest()),
		SealDigest121:   bytes.Clone(sealRef.GetEventDigest()),
		PromotedStream:  streamName,
	}, nil
}

// CreateCrossDomainMirror 在 Hub 域内为远端 Leaf 权威流创建跨域 Mirror（遵循防裁切不变量）。
func CreateCrossDomainMirror(
	ctx context.Context,
	hubJS jetstream.JetStream,
	mirrorStreamName string,
	sourceStreamName string,
	leafDomain string,
) (jetstream.Stream, error) {
	if mirrorStreamName == "" || sourceStreamName == "" || leafDomain == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "创建跨域 Mirror 缺少流名或 leafDomain")
	}
	return hubJS.CreateStream(ctx, jetstream.StreamConfig{
		Name:        mirrorStreamName,
		Storage:     jetstream.FileStorage,
		DenyDelete:  true,
		DenyPurge:   true,
		AllowRollup: false,
		Discard:     jetstream.DiscardNew,
		Mirror: &jetstream.StreamSource{
			Name: sourceStreamName,
			External: &jetstream.ExternalStream{
				APIPrefix: fmt.Sprintf("$JS.%s.API", leafDomain),
			},
		},
	})
}

// WaitVerifyAndPromoteMirror 执行 Step 3：等待 Hub Mirror 追平至 sealSeq，全量校验 #1..#sealSeq 链式摘要，
// 验真通过后将 Mirror 置为 nil 并挂载业务 subjects 提升为可写主流（保证首条新消息严格续号 sealSeq+1）。
func WaitVerifyAndPromoteMirror(
	ctx context.Context,
	hubJS jetstream.JetStream,
	mirrorStreamName string,
	sourceStreamKey *nervv1.StreamKey,
	expectedSealSeq uint64,
	expectedSealDigest []byte,
	promotedSubjects []string,
	waitTimeout time.Duration,
) (jetstream.Stream, error) {
	if len(promotedSubjects) == 0 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "提升主流必须提供非空业务 subjects")
	}
	if waitTimeout <= 0 {
		waitTimeout = 15 * time.Second
	}

	st, err := hubJS.Stream(ctx, mirrorStreamName)
	if err != nil {
		return nil, mapJetStreamErr(err)
	}

	deadline := time.Now().Add(waitTimeout)
	for {
		info, err := st.Info(ctx)
		if err == nil && info.State.LastSeq >= expectedSealSeq {
			break
		}
		if time.Now().After(deadline) {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "Hub Mirror 追平 seal_seq=%d 超时", expectedSealSeq)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(30 * time.Millisecond):
		}
	}

	// 全量逐条核验 #1..#expectedSealSeq 链式 event_digest
	genesis, err := spi.GenesisDigest(sourceStreamKey)
	if err != nil {
		return nil, err
	}
	events := make([]*nervv1.CanonicalEnvelope, 0, expectedSealSeq)
	for seq := uint64(1); seq <= expectedSealSeq; seq++ {
		rawMsg, err := st.GetMsg(ctx, seq)
		if err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "Mirror 读取 #%d 失败: %v", seq, err)
		}
		var env nervv1.CanonicalEnvelope
		if err := proto.Unmarshal(rawMsg.Data, &env); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "Mirror 解析 #%d 失败: %v", seq, err)
		}
		events = append(events, &env)
	}
	gotDigest, err := spi.VerifyEventChain(genesis, 1, events)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(gotDigest, expectedSealDigest) {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "Hub Mirror 前缀链式摘要与 Leaf 封存摘要不一致，拒绝提升")
	}

	info, err := st.Info(ctx)
	if err != nil {
		return nil, mapJetStreamErr(err)
	}
	cfg := info.Config
	cfg.Mirror = nil
	cfg.Subjects = promotedSubjects
	promoted, err := hubJS.UpdateStream(ctx, cfg)
	if err != nil {
		return nil, mapJetStreamErr(err)
	}
	return promoted, nil
}
