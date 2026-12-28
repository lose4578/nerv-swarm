package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/nerv-project/nerv/internal/runtime/delivery"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	payloadTypeMessagePosted = "nerv.v1.MessagePostedEvent"
	payloadTypeDirectMessage = "nerv.v1.DirectMessageSentEvent"
	autoReplySubmitTimeout   = 5 * time.Second
)

// submitTurnAutoReply 将本轮未主动调用 board_post/dm_send 的助手最终正文或回合失败提示，
// 以该 Agent 身份和确定性幂等 OpKey 提交回原作用域对话板或原 DM 频道。
func submitTurnAutoReply(
	ctx context.Context,
	authorityID string,
	nodeID string,
	collab spi.CollabEngine,
	nowFn func() time.Time,
	reply delivery.TurnAutoReply,
) error {
	return submitTurnAutoReplyWithRunner(ctx, authorityID, nodeID, collab, nil, nowFn, reply)
}

func submitTurnAutoReplyWithRunner(
	ctx context.Context,
	authorityID string,
	nodeID string,
	collab spi.CollabEngine,
	runner *delivery.Runner,
	nowFn func() time.Time,
	reply delivery.TurnAutoReply,
) error {
	if collab == nil || reply.AgentID == "" || reply.ScopeRef == "" {
		return nil
	}
	body := buildAutoReplyBody(reply)
	if body == "" {
		return nil
	}

	parsed, err := spi.ParseScopeRef(reply.ScopeRef)
	if err != nil || parsed.StreamKey == nil {
		return err
	}
	stream := parsed.StreamKey
	targetScope, err := spi.StableStreamTargetScope(stream)
	if err != nil {
		return err
	}

	issuer := authorityID
	if issuer == "" {
		issuer = stream.GetAuthorityId()
	}
	if issuer == "" {
		issuer = "local-authority"
	}
	agentNodeID := reply.NodeID
	if agentNodeID == "" {
		agentNodeID = nodeID
	}
	principal := &nervv1.Principal{
		Issuer:     issuer,
		SubjectId:  reply.AgentID,
		Kind:       nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT,
		OwnerId:    reply.OwnerID,
		NodeId:     agentNodeID,
		InstanceId: reply.InstanceID,
		RunEpoch:   reply.RunEpoch,
	}

	opID := deterministicAutoReplyOpID(reply)
	opKey := &nervv1.OpKey{
		Issuer:      principal.GetIssuer(),
		SubjectId:   principal.GetSubjectId(),
		TargetScope: targetScope,
		OpId:        opID,
	}
	if err := spi.ValidateOpKey(opKey); err != nil {
		return err
	}

	channel := strings.TrimSpace(reply.Channel)
	var toAddr string
	var payloadType string
	var payloadBytes []byte

	var subjectSubpath string
	if strings.HasPrefix(channel, "dm.") {
		toAddr = resolveDMReplyTarget(channel, reply.AgentID, reply.TriggerFrom)
		pairID := fmt.Sprintf("%s:%s", reply.AgentID, toAddr)
		if toAddr != "" {
			if p, pErr := spi.FormatDMPairID(reply.AgentID, toAddr); pErr == nil {
				pairID = p
			}
			if ch, chErr := spi.FormatDMChannel(reply.AgentID, toAddr); chErr == nil {
				channel = ch
			}
		}
		payloadType = payloadTypeDirectMessage
		payloadBytes, err = proto.Marshal(&nervv1.DirectMessageSentEvent{
			PairId: pairID,
			Body:   body,
		})
	} else {
		if stream.GetScopeKind() == nervv1.ScopeKind_SCOPE_KIND_SWARM {
			if channel == "" {
				channel = "main"
			}
			subjectSubpath = "board.post"
		}
		payloadType = payloadTypeMessagePosted
		payloadBytes, err = proto.Marshal(&nervv1.MessagePostedEvent{
			Intent: nervv1.IntentKind_INTENT_KIND_MESSAGE,
			Body:   body,
		})
	}
	if err != nil {
		return err
	}

	env := &nervv1.CanonicalEnvelope{
		ProtocolVersion: "v1",
		TargetStream:    stream,
		OpId:            opID,
		OpKey:           opKey,
		Principal:       principal,
		AuthorityId:     stream.GetAuthorityId(),
		SubjectSubpath:  subjectSubpath,
		From:            principal.GetSubjectId(),
		To:              toAddr,
		Channel:         channel,
		PayloadType:     payloadType,
		Payload:         payloadBytes,
	}
	digest, err := spi.ComputeIntentDigest(env)
	if err != nil {
		return err
	}
	env.IntentDigest = digest
	rawEnv, err := proto.Marshal(env)
	if err != nil {
		return err
	}
	if nowFn == nil {
		nowFn = time.Now
	}
	signed := &nervv1.SignedIntent{
		ProtocolVersion:   "v1",
		OpKey:             opKey,
		IntentDigest:      digest,
		RawEnvelopeBytes:  rawEnv,
		Signer:            principal,
		TargetAuthorityId: stream.GetAuthorityId(),
		SignedAt:          timestamppb.New(nowFn()),
	}

	submitCtx, cancel := context.WithTimeout(ctx, autoReplySubmitTimeout)
	defer cancel()
	res, err := collab.Submit(submitCtx, signed)
	if err != nil {
		return err
	}
	if runner != nil && !strings.HasPrefix(channel, "dm.") && res != nil && res.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		sourceRef := ""
		if ref := res.GetReceipt().GetEventRef(); ref != nil {
			sourceRef, _ = spi.FormatEventRefURI(ref)
		}
		runner.RecordBoardPostActivity(ctx, reply.AgentID, reply.TurnID, channel, body, sourceRef)
	}
	return nil
}

// deterministicAutoReplyOpID 基于 agentID + turnID + "auto_reply"（含实例代次防重生碰撞）生成确定性幂等 OpId。
func deterministicAutoReplyOpID(reply delivery.TurnAutoReply) string {
	turnKey := strings.TrimSpace(reply.TurnID)
	if turnKey == "" {
		turnKey = strings.TrimSpace(reply.DeliveryID)
	}
	h := sha256.New()
	fmt.Fprintf(h, "%s\x1f%s\x1f%d\x1f%s\x1fauto_reply",
		reply.AgentID, reply.InstanceID, reply.RunEpoch, turnKey)
	return "auto_reply:" + hex.EncodeToString(h.Sum(nil)[:12])
}

func buildAutoReplyBody(reply delivery.TurnAutoReply) string {
	if reply.CloseReason == nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED {
		return strings.TrimSpace(reply.AssistantText)
	}
	label := formatCloseReasonLabel(reply.CloseReason)
	detail := strings.TrimSpace(reply.ErrorDetail)
	if detail != "" {
		return fmt.Sprintf("[执行异常] 本轮未能完成（%s）：%s", label, detail)
	}
	return fmt.Sprintf("[执行异常] 本轮未能完成（%s）", label)
}

func formatCloseReasonLabel(r nervv1.TurnCloseReason) string {
	switch r {
	case nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED:
		return "CRASHED / 驱动异常失败"
	case nervv1.TurnCloseReason_TURN_CLOSE_REASON_ABORTED:
		return "ABORTED / 回合中止"
	case nervv1.TurnCloseReason_TURN_CLOSE_REASON_TRUNCATED:
		return "TRUNCATED / 输出截断"
	case nervv1.TurnCloseReason_TURN_CLOSE_REASON_LIMIT_REACHED:
		return "LIMIT_REACHED / 达到步数或预算上限"
	case nervv1.TurnCloseReason_TURN_CLOSE_REASON_CONTEXT_OVERFLOW:
		return "CONTEXT_OVERFLOW / 上下文超限"
	default:
		return r.String()
	}
}

func resolveDMReplyTarget(channel, agentID, triggerFrom string) string {
	if p1, p2, err := spi.ParseDMChannel(channel); err == nil {
		if p1 == agentID && p2 != "" {
			return p2
		}
		if p2 == agentID && p1 != "" {
			return p1
		}
	}
	if from := strings.TrimSpace(triggerFrom); from != "" && from != agentID {
		return from
	}
	return strings.TrimPrefix(channel, "dm.")
}
