package mesh

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
)

var _ spi.ControlBus = (*NATSControlBus)(nil)

// IngressHandler 是 Home 定序器挂载在无流 ingress subject 上的意图受理函数。
type IngressHandler func(ctx context.Context, intent *nervv1.SignedIntent) (*nervv1.OpResult, error)

// NATSControlBus 实现显式跨进程认证控制总线：
// 1) 无流 ingress Request-Reply（client -> Home Sequencer）；
// 2) 基于 JetStream 持久流的 per-node subject 过滤持久消费者（Hub <-> Node 控制事件）。
type NATSControlBus struct {
	seqConn        *nats.Conn
	clientConn     *nats.Conn
	js             jetstream.JetStream
	streamName     string
	controlPrefix  string
	requestTimeout time.Duration

	mu       sync.Mutex
	streamOK bool
	revoked  map[string]uint64 // peer_owner_id -> denied_auth_epoch
}

// NewNATSControlBus 创建控制总线（seqConn 拥有控制流发布权，clientConn 仅拥有无流 ingress 发布权）。
func NewNATSControlBus(seqConn, clientConn *nats.Conn, js jetstream.JetStream, authorityID, controlPrefix string, timeout time.Duration) *NATSControlBus {
	if controlPrefix == "" {
		controlPrefix = "nerv.ctl"
	}
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	return &NATSControlBus{
		seqConn:        seqConn,
		clientConn:     clientConn,
		js:             js,
		streamName:     sanitizeStreamName("NERV_CTL_" + authorityID),
		controlPrefix:  strings.TrimSuffix(controlPrefix, "."),
		requestTimeout: timeout,
		revoked:        make(map[string]uint64),
	}
}

// MarkOwnerRevoked 在控制总线侧记录跨主体撤权提交线，立即拦截旧代新准入意图。
func (b *NATSControlBus) MarkOwnerRevoked(peerOwnerID string, deniedAuthEpoch uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if cur, ok := b.revoked[peerOwnerID]; !ok || deniedAuthEpoch > cur {
		b.revoked[peerOwnerID] = deniedAuthEpoch
	}
}

func (b *NATSControlBus) checkOwnerNotRevoked(ownerID string, authEpoch uint64) error {
	if ownerID == "" {
		return nil
	}
	b.mu.Lock()
	deniedEpoch, revoked := b.revoked[ownerID]
	b.mu.Unlock()
	if revoked && authEpoch < deniedEpoch {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE, "主体 %q 的 auth_epoch=%d 已被撤权（当前拒绝代 %d）", ownerID, authEpoch, deniedEpoch)
	}
	return nil
}

func isTransientControlSetupErr(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, nats.ErrTimeout) ||
		errors.Is(err, nats.ErrNoResponders) ||
		errors.Is(err, jetstream.ErrNoStreamResponse)
}

// retryIdempotentControlSetup 仅用于 100% 幂等的控制面声明调用（CreateOrUpdateStream / CreateOrUpdateConsumer），
// 防止广域网 DERP LeafNode 瞬时抖动丢掉单次 API 应答导致节点启动卡死；
// 严禁用于 Submit 或 PublishControl（恪守副作用绝不盲重试红线）。
func retryIdempotentControlSetup[T any](ctx context.Context, fn func(attemptCtx context.Context) (T, error)) (T, error) {
	const (
		maxAttempts    = 4
		attemptTimeout = 5 * time.Second
		retryBackoff   = 200 * time.Millisecond
	)
	var zero T
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if ctx.Err() != nil {
			return zero, ctx.Err()
		}
		attemptCtx, cancel := context.WithTimeout(ctx, attemptTimeout)
		res, err := fn(attemptCtx)
		cancel()
		if err == nil {
			return res, nil
		}
		lastErr = err
		if ctx.Err() != nil || !isTransientControlSetupErr(err) {
			return zero, err
		}
		if attempt < maxAttempts-1 {
			select {
			case <-ctx.Done():
				return zero, ctx.Err()
			case <-time.After(retryBackoff):
			}
		}
	}
	return zero, lastErr
}

func (b *NATSControlBus) ensureControlStream(ctx context.Context) error {
	b.mu.Lock()
	if b.streamOK {
		b.mu.Unlock()
		return nil
	}
	b.mu.Unlock()

	subjects := []string{b.controlPrefix + ".>"}
	if b.controlPrefix != "ctl" {
		subjects = append(subjects, "ctl.>")
	}
	streamCfg := jetstream.StreamConfig{
		Name:        b.streamName,
		Subjects:    subjects,
		Storage:     jetstream.FileStorage,
		DenyDelete:  true,
		DenyPurge:   true,
		AllowRollup: false,
		Discard:     jetstream.DiscardNew,
	}
	_, err := retryIdempotentControlSetup(ctx, func(attemptCtx context.Context) (jetstream.Stream, error) {
		return b.js.CreateOrUpdateStream(attemptCtx, streamCfg)
	})
	if err != nil {
		return mapJetStreamErr(err)
	}
	b.mu.Lock()
	b.streamOK = true
	b.mu.Unlock()
	return nil
}

// RegisterIngressHandler 在不绑定任何 JetStream 流的 ingress subject 上注册定序器受理器。
func (b *NATSControlBus) RegisterIngressHandler(ingressSubject string, handler IngressHandler) (func() error, error) {
	if ingressSubject == "" || handler == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ingressSubject 与 handler 均不能为空")
	}
	sub, err := b.seqConn.Subscribe(ingressSubject, func(msg *nats.Msg) {
		var intent nervv1.SignedIntent
		if err := proto.Unmarshal(msg.Data, &intent); err != nil {
			b.respondOpResult(msg, &nervv1.OpResult{
				Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED,
				ErrorCode: nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF,
				Reason:    fmt.Sprintf("解析 SignedIntent 失败: %v", err),
			})
			return
		}
		if err := b.checkOwnerNotRevoked(intent.GetSigner().GetOwnerId(), intent.GetAuthEpoch()); err != nil {
			b.respondOpResult(msg, &nervv1.OpResult{
				Key:       intent.GetOpKey(),
				Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED,
				ErrorCode: spi.ErrorCodeOf(err),
				Reason:    err.Error(),
			})
			return
		}
		hCtx, cancel := context.WithTimeout(context.Background(), b.requestTimeout)
		defer cancel()
		res, err := handler(hCtx, &intent)
		if err != nil {
			code := spi.ErrorCodeOf(err)
			if code == nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
				code = nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN
			}
			status := nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED
			if code == nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN {
				status = nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN
			}
			b.respondOpResult(msg, &nervv1.OpResult{
				Key:       intent.GetOpKey(),
				Status:    status,
				ErrorCode: code,
				Reason:    err.Error(),
			})
			return
		}
		if res == nil {
			b.respondOpResult(msg, &nervv1.OpResult{
				Key:       intent.GetOpKey(),
				Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN,
				ErrorCode: nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
				Reason:    "ingress handler 返回空结果",
			})
			return
		}
		b.respondOpResult(msg, res)
	})
	if err != nil {
		return nil, err
	}
	if err := b.seqConn.Flush(); err != nil {
		_ = sub.Unsubscribe()
		return nil, err
	}
	return sub.Unsubscribe, nil
}

func (b *NATSControlBus) respondOpResult(msg *nats.Msg, res *nervv1.OpResult) {
	if msg.Reply == "" {
		return
	}
	raw, err := proto.Marshal(res)
	if err != nil {
		return
	}
	_ = msg.Respond(raw)
}

// Submit 向无流 ingress subject 提交不可变签名意图并等待权威 OpResult。
// 故障边界超时或断链时严禁静默盲重试，必须返回 OUTCOME_STATUS_UNKNOWN 交由调用方经 Lookup 查账。
func (b *NATSControlBus) Submit(ctx context.Context, ingressSubject string, intent *nervv1.SignedIntent) (*nervv1.OpResult, error) {
	if ingressSubject == "" || intent == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ingressSubject 与 SignedIntent 均不能为空")
	}
	if err := spi.ValidateOpKey(intent.GetOpKey()); err != nil {
		return nil, err
	}
	if err := b.checkOwnerNotRevoked(intent.GetSigner().GetOwnerId(), intent.GetAuthEpoch()); err != nil {
		return &nervv1.OpResult{
			Key:       intent.GetOpKey(),
			Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED,
			ErrorCode: spi.ErrorCodeOf(err),
			Reason:    err.Error(),
		}, nil
	}
	raw, err := proto.Marshal(intent)
	if err != nil {
		return nil, err
	}

	reqCtx := ctx
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		reqCtx, cancel = context.WithTimeout(ctx, b.requestTimeout)
		defer cancel()
	}

	conn := b.clientConn
	if conn == nil {
		conn = b.seqConn
	}
	respMsg, err := conn.RequestWithContext(reqCtx, ingressSubject, raw)
	if err != nil {
		if errors.Is(err, nats.ErrNoResponders) {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "无流 ingress %q 当前无定序器响应", ingressSubject)
		}
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, nats.ErrTimeout) {
			return &nervv1.OpResult{
				Key:       proto.Clone(intent.GetOpKey()).(*nervv1.OpKey),
				Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN,
				ErrorCode: nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
				Reason:    fmt.Sprintf("提交超时，结果未明（严禁静默盲重试，请调用 Lookup 核查）: %v", err),
			}, nil
		}
		return nil, err
	}

	var res nervv1.OpResult
	if err := proto.Unmarshal(respMsg.Data, &res); err != nil {
		return &nervv1.OpResult{
			Key:       proto.Clone(intent.GetOpKey()).(*nervv1.OpKey),
			Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_UNKNOWN,
			ErrorCode: nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN,
			Reason:    fmt.Sprintf("解析 OpResult 失败: %v", err),
		}, nil
	}
	return &res, nil
}

// PublishControl 将已决跨进程控制事件持久化发布到控制流。
func (b *NATSControlBus) PublishControl(ctx context.Context, subject string, env *nervv1.CanonicalEnvelope) error {
	if subject == "" || env == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "控制事件 subject 与 envelope 均不能为空")
	}
	if err := b.ensureControlStream(ctx); err != nil {
		return err
	}
	raw, err := proto.Marshal(env)
	if err != nil {
		return err
	}
	fullSubj := b.normalizeControlSubject(subject)
	_, err = b.js.Publish(ctx, fullSubj, raw)
	return mapJetStreamErr(err)
}

func (b *NATSControlBus) normalizeControlSubject(subject string) string {
	if strings.HasPrefix(subject, b.controlPrefix+".") || strings.HasPrefix(subject, "ctl.") {
		return subject
	}
	return b.controlPrefix + "." + strings.TrimPrefix(subject, ".")
}

// expandControlFilters 将逗号分隔或单节点过滤主题展开为 JetStream 2.12 FilterSubjects 列表：
// 1) 支持逗号分隔多过滤主题（如 "nerv.ctl.node.n1.>,nerv.ctl.node.all.>"）；
// 2) 当过滤主题为单节点定向主题 nerv.ctl.node.<nodeID>.>（非 all/*）时，自动合并广播主题 nerv.ctl.node.all.>，
//    防止 Hub 广播 emergency_stop / cancel_turn 时 Node 漏收（NEW-P0-01）。
func (b *NATSControlBus) expandControlFilters(rawFilters []string) []string {
	seen := make(map[string]struct{})
	var out []string
	add := func(f string) {
		f = strings.TrimSpace(f)
		if f == "" {
			return
		}
		norm := b.normalizeControlSubject(f)
		if _, ok := seen[norm]; !ok {
			seen[norm] = struct{}{}
			out = append(out, norm)
		}
	}

	nodePrefix := b.controlPrefix + ".node."
	for _, rf := range rawFilters {
		for _, part := range strings.Split(rf, ",") {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			add(part)
			norm := b.normalizeControlSubject(part)
			if rest, ok := strings.CutPrefix(norm, nodePrefix); ok {
				nodeSeg, _, _ := strings.Cut(rest, ".")
				if nodeSeg != "" && nodeSeg != "all" && nodeSeg != "*" && nodeSeg != ">" {
					add(nodePrefix + "all.>")
				}
			}
		}
	}
	return out
}

// SubscribeControl 创建 per-node subject 过滤持久消费者订阅定向控制事件（自动涵盖广播停止/取消主题）。
func (b *NATSControlBus) SubscribeControl(ctx context.Context, consumerName, subjectFilter string) (spi.ControlSubscription, error) {
	if consumerName == "" || subjectFilter == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "consumerName 与 subjectFilter 均不能为空")
	}
	return b.SubscribeControlMulti(ctx, consumerName, []string{subjectFilter})
}

// SubscribeControlMulti 创建多主题过滤持久消费者（使用 JetStream 2.12 FilterSubjects）。
func (b *NATSControlBus) SubscribeControlMulti(ctx context.Context, consumerName string, subjectFilters []string) (spi.ControlSubscription, error) {
	if consumerName == "" || len(subjectFilters) == 0 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "consumerName 与 subjectFilters 均不能为空")
	}
	if err := b.ensureControlStream(ctx); err != nil {
		return nil, err
	}
	filters := b.expandControlFilters(subjectFilters)
	if len(filters) == 0 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "过滤主题列表为空")
	}
	cfg := jetstream.ConsumerConfig{
		Durable:       sanitizeStreamName(consumerName),
		AckPolicy:     jetstream.AckExplicitPolicy,
		DeliverPolicy: jetstream.DeliverAllPolicy,
	}
	if len(filters) == 1 {
		cfg.FilterSubject = filters[0]
	} else {
		cfg.FilterSubjects = filters
	}
	cons, err := retryIdempotentControlSetup(ctx, func(attemptCtx context.Context) (jetstream.Consumer, error) {
		return b.js.CreateOrUpdateConsumer(attemptCtx, b.streamName, cfg)
	})
	if err != nil {
		return nil, mapJetStreamErr(err)
	}

	sub := &natsControlSubscription{
		events:  make(chan spi.ControlMessage, 64),
		pending: make(map[*nervv1.CanonicalEnvelope]jetstream.Msg),
		closed:  make(chan struct{}),
	}

	cc, err := cons.Consume(func(msg jetstream.Msg) {
		var env nervv1.CanonicalEnvelope
		if err := proto.Unmarshal(msg.Data(), &env); err != nil {
			_ = msg.Term()
			return
		}
		cm := spi.ControlMessage{
			Subject:    msg.Subject(),
			Envelope:   &env,
			ReceivedAt: time.Now().UTC(),
		}
		sub.mu.Lock()
		sub.pending[cm.Envelope] = msg
		sub.mu.Unlock()

		select {
		case sub.events <- cm:
		case <-sub.closed:
		}
	})
	if err != nil {
		return nil, mapJetStreamErr(err)
	}
	sub.cc = cc
	return sub, nil
}

type natsControlSubscription struct {
	cc     jetstream.ConsumeContext
	events chan spi.ControlMessage

	mu        sync.Mutex
	pending   map[*nervv1.CanonicalEnvelope]jetstream.Msg
	closeOnce sync.Once
	closed    chan struct{}
}

func (s *natsControlSubscription) Events() <-chan spi.ControlMessage {
	return s.events
}

func (s *natsControlSubscription) Ack(_ context.Context, msg spi.ControlMessage) error {
	if msg.Envelope == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "待确认控制消息缺少 Envelope")
	}
	s.mu.Lock()
	raw, ok := s.pending[msg.Envelope]
	if ok {
		delete(s.pending, msg.Envelope)
	}
	s.mu.Unlock()
	if !ok {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "未找到对应的待确认 JetStream 控制消息")
	}
	return raw.Ack()
}

func (s *natsControlSubscription) Close() error {
	s.closeOnce.Do(func() {
		close(s.closed)
		if s.cc != nil {
			s.cc.Stop()
		}
	})
	return nil
}
