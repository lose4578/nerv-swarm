package collab

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// projectEnvelope 零副作用单事务投影器：仅折叠权威流中的已决事件，绝不触发任何 Hook/Trigger/Driver。
func (e *Engine) projectEnvelope(ctx context.Context, ev *nervv1.CanonicalEnvelope) error {
	if ev == nil || ev.GetRef() == nil || ev.GetRef().GetStreamKey() == nil {
		return nil
	}
	sk := ev.GetRef().GetStreamKey()
	skID := streamKeyID(sk)
	scopeRef, err := spi.FormatScopeRef(sk)
	if err != nil {
		return err
	}
	eventURI, err := spi.FormatEventRefURI(ev.GetRef())
	if err != nil {
		return err
	}
	nowNs := e.now().UnixNano()

	return e.cfg.Projection.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		switch ev.GetPayloadType() {
		case PayloadMessagePosted:
			msg := &nervv1.MessagePostedEvent{}
			if err := unmarshalPayload(ev.GetPayload(), msg); err != nil {
				return err
			}
			msgTs := committedAtNsOf(ev, nowNs)
			if err := insertVisibleMessage(ctx, tx, skID, scopeRef, eventURI, ev, msg.GetIntent(), msg.GetTitle(), msg.GetBody(), msg.GetRound(), msgTs); err != nil {
				return err
			}
			if err := tx.IndexDocument(ctx, skID, ev.GetRef().GetSeq(), msg.GetTitle(), msg.GetBody()); err != nil {
				return err
			}
			rec := swarmMessageFromEnvelope(skID, sk.GetScopeId(), scopeRef, eventURI, ev, msg, msgTs)
			if sk.GetScopeKind() == nervv1.ScopeKind_SCOPE_KIND_SWARM {
				if err := e.applySwarmMessageToTasksTx(ctx, tx, rec, false); err != nil {
					return err
				}
				if err := markTaskBackfillProgressTx(ctx, tx, skID, ev.GetRef().GetSeq()); err != nil {
					return err
				}
			} else if isDoneMessage(rec.intent, rec.body) {
				if err := applyCrossScopeDoneToTasksTx(ctx, tx, rec, "", false); err != nil {
					return err
				}
			}

		case PayloadTaskPublished:
			if err := projectTaskPublishedTx(ctx, tx, skID, ev, nowNs); err != nil {
				return err
			}

		case PayloadTaskUpdated:
			if err := projectTaskUpdatedTx(ctx, tx, skID, ev, nowNs); err != nil {
				return err
			}

		case PayloadDirectMessage:
			// 群内 DM 物理隔离在独立表，严禁写入 collab_messages 或 FTS5，彻底杜绝泄露至外部 ref_get。
			dm := &nervv1.DirectMessageSentEvent{}
			if err := proto.Unmarshal(ev.GetPayload(), dm); err != nil {
				return err
			}
			pairID := dm.GetPairId()
			if ev.GetFrom() != "" && ev.GetTo() != "" {
				if canonPair, pErr := spi.FormatDMPairID(ev.GetFrom(), ev.GetTo()); pErr == nil {
					pairID = canonPair
				}
			}
			if _, err := tx.Exec(ctx, `
INSERT OR REPLACE INTO collab_dm_messages
	(stream_key, seq, pair_id, sender, to_addr, body, created_at_ns)
VALUES (?, ?, ?, ?, ?, ?, ?)`,
				skID, ev.GetRef().GetSeq(), pairID, ev.GetFrom(), ev.GetTo(), dm.GetBody(), nowNs,
			); err != nil {
				return err
			}

		case PayloadRoomCreated:
			rc := &nervv1.RoomCreatedEvent{}
			if err := proto.Unmarshal(ev.GetPayload(), rc); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `
INSERT OR REPLACE INTO collab_rooms
	(scope_ref, rhythm, archived, active_round, round_phase, committed_count, deadline_ns)
VALUES (?, ?, 0, 0, 0, 0, 0)`,
				scopeRef, int(rc.GetConfig().GetRhythm()),
			); err != nil {
				return err
			}

		case PayloadRoomRoundOpened:
			ro := &nervv1.RoomRoundOpenedEvent{}
			if err := proto.Unmarshal(ev.GetPayload(), ro); err != nil {
				return err
			}
			var dlNs int64
			if ro.GetSpec().GetDeadline() != nil {
				dlNs = ro.GetSpec().GetDeadline().AsTime().UnixNano()
			}
			if _, err := tx.Exec(ctx, `
UPDATE collab_rooms SET active_round = ?, round_phase = ?, committed_count = 0, deadline_ns = ?
WHERE scope_ref = ?`,
				ro.GetSpec().GetRound(), int(nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_COMMITTING), dlNs, scopeRef,
			); err != nil {
				return err
			}

		case PayloadRoomCommit:
			if _, err := tx.Exec(ctx, `
UPDATE collab_rooms SET committed_count = committed_count + 1 WHERE scope_ref = ?`,
				scopeRef,
			); err != nil {
				return err
			}

		case PayloadRoomRevealBody:
			// 原子两步揭晓步骤 1：写入不可见暂存表，在 ctl.room_round_revealed 落盘前绝不进入 collab_messages 或 FTS5！
			rb := &nervv1.RoomRevealBodyEvent{}
			if err := proto.Unmarshal(ev.GetPayload(), rb); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `
INSERT OR REPLACE INTO collab_blind_pending
	(stream_key, round, seq, event_digest, event_uri, participant_id, body, artifact_uri, created_at_ns)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
				skID, rb.GetRound(), ev.GetRef().GetSeq(), ev.GetRef().GetEventDigest(), eventURI, rb.GetParticipantId(), rb.GetBody(), rb.GetArtifactUri(), nowNs,
			); err != nil {
				return err
			}

		case PayloadRoomRevealed:
			// 原子两步揭晓步骤 2：一次性按 included_refs[] 将暂存盲稿翻面为可见消息并建 FTS5 索引。
			rev := &nervv1.RoomRoundRevealedEvent{}
			if err := proto.Unmarshal(ev.GetPayload(), rev); err != nil {
				return err
			}
			for _, ref := range rev.GetIncludedRefs() {
				var evDigest []byte
				var pURI, pid, body, artURI string
				var ts int64
				err := tx.QueryRow(ctx, `
SELECT event_digest, event_uri, participant_id, body, artifact_uri, created_at_ns
FROM collab_blind_pending WHERE stream_key = ? AND round = ? AND seq = ?`,
					skID, rev.GetRound(), ref.GetSeq(),
				).Scan(&evDigest, &pURI, &pid, &body, &artURI, &ts)
				if errors.Is(err, sql.ErrNoRows) {
					continue
				}
				if err != nil {
					return err
				}
				synthEnv := &nervv1.CanonicalEnvelope{
					Ref: &nervv1.EventRef{
						StreamKey:   sk,
						Seq:         ref.GetSeq(),
						EventDigest: evDigest,
					},
					SubjectSubpath: fmt.Sprintf("room.revealed.r%d", rev.GetRound()),
					From:           pid,
					Principal: &nervv1.Principal{
						Issuer:    sk.GetAuthorityId(),
						SubjectId: pid,
					},
				}
				if err := insertVisibleMessage(ctx, tx, skID, scopeRef, pURI, synthEnv, nervv1.IntentKind_INTENT_KIND_ROUND_ENTRY, fmt.Sprintf("round-%d", rev.GetRound()), body, rev.GetRound(), ts); err != nil {
					return err
				}
				if err := tx.IndexDocument(ctx, skID, ref.GetSeq(), fmt.Sprintf("round-%d", rev.GetRound()), body); err != nil {
					return err
				}
			}
			if _, err := tx.Exec(ctx,
				"DELETE FROM collab_blind_pending WHERE stream_key = ? AND round = ?",
				skID, rev.GetRound(),
			); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx,
				"UPDATE collab_rooms SET round_phase = ? WHERE scope_ref = ?",
				int(nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_REVEALED), scopeRef,
			); err != nil {
				return err
			}

		case PayloadRoomVoided:
			vd := &nervv1.RoomRoundVoidedEvent{}
			if err := proto.Unmarshal(ev.GetPayload(), vd); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx,
				"DELETE FROM collab_blind_pending WHERE stream_key = ? AND round = ?",
				skID, vd.GetRound(),
			); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx,
				"UPDATE collab_rooms SET round_phase = ? WHERE scope_ref = ?",
				int(nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_VOIDED), scopeRef,
			); err != nil {
				return err
			}

		case PayloadRoomArchived:
			if _, err := tx.Exec(ctx,
				"UPDATE collab_rooms SET archived = 1 WHERE scope_ref = ?",
				scopeRef,
			); err != nil {
				return err
			}
		}

		// 同一事务按 StreamKey 更新分作用域投影水位（双流同号 #42 绝不覆盖）。
		return tx.SetCheckpoint(ctx, skID, ev.GetRef().GetSeq(), ev.GetRef().GetEventDigest())
	})
}

func marshalEventRefs(refs []*nervv1.EventRef) string {
	if len(refs) == 0 {
		return "[]"
	}
	raws := make([][]byte, 0, len(refs))
	for _, r := range refs {
		if r == nil {
			continue
		}
		if b, err := proto.Marshal(r); err == nil {
			raws = append(raws, b)
		}
	}
	out, _ := json.Marshal(raws)
	return string(out)
}

func unmarshalEventRefs(s string) []*nervv1.EventRef {
	if s == "" || s == "[]" || s == "null" {
		return nil
	}
	var raws [][]byte
	if err := json.Unmarshal([]byte(s), &raws); err != nil || len(raws) == 0 {
		return nil
	}
	out := make([]*nervv1.EventRef, 0, len(raws))
	for _, b := range raws {
		r := &nervv1.EventRef{}
		if err := proto.Unmarshal(b, r); err == nil {
			out = append(out, r)
		}
	}
	return out
}

func insertVisibleMessage(ctx context.Context, tx *localstore.ProjectionTx, skID, scopeRef, eventURI string, ev *nervv1.CanonicalEnvelope, intent nervv1.IntentKind, title, body string, round uint32, ts int64) error {
	expJSON, _ := json.Marshal(ev.GetExplicitMentions())
	resJSON, _ := json.Marshal(ev.GetResolvedMentions())
	parJSON := marshalEventRefs(ev.GetParents())
	basJSON := marshalEventRefs(ev.GetBasis())
	refJSON, _ := json.Marshal(ev.GetRefUris())

	_, err := tx.Exec(ctx, `
INSERT OR REPLACE INTO collab_messages (
	stream_key, seq, event_digest, scope_ref, event_uri, channel, subpath, sender,
	issuer, subject_id, owner_id, principal_kind, intent, title, body,
	explicit_mentions_json, resolved_mentions_json, parents_json, basis_json, ref_uris_json,
	round, trace_id, created_at_ns
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		skID, ev.GetRef().GetSeq(), ev.GetRef().GetEventDigest(), scopeRef, eventURI, ev.GetChannel(), ev.GetSubjectSubpath(), ev.GetFrom(),
		ev.GetPrincipal().GetIssuer(), ev.GetPrincipal().GetSubjectId(), ev.GetPrincipal().GetOwnerId(),
		int(ev.GetPrincipal().GetKind()),
		int(intent), title, body,
		string(expJSON), string(resJSON), parJSON, basJSON, string(refJSON),
		round, ev.GetTraceId(), ts,
	)
	return err
}

// RebuildProjection 一键删库重建 projection.db：仅从 AuthorityLog 重放已决事件，外部副作用增量严格为 0（T1）。
// 回放前按 SCOPE_KIND_SWARM 优先稳定排序（先回放 Swarm 看板流再回放 Room/Forum 流），确保跨作用域 DONE 绝不因流顺序漏闭环。
func (e *Engine) RebuildProjection(ctx context.Context, streams []*nervv1.StreamKey) error {
	if err := e.cfg.Projection.Reset(ctx); err != nil {
		return err
	}
	ordered := make([]*nervv1.StreamKey, 0, len(streams))
	for _, sk := range streams {
		if sk != nil && sk.GetScopeKind() == nervv1.ScopeKind_SCOPE_KIND_SWARM {
			ordered = append(ordered, sk)
		}
	}
	for _, sk := range streams {
		if sk == nil || sk.GetScopeKind() != nervv1.ScopeKind_SCOPE_KIND_SWARM {
			ordered = append(ordered, sk)
		}
	}
	for _, sk := range ordered {
		events, err := e.cfg.AuthorityLog.Read(ctx, sk, 0, 100000)
		if err != nil {
			return err
		}
		for _, ev := range events {
			if err := e.projectEnvelope(ctx, ev); err != nil {
				return err
			}
		}
	}
	return nil
}

// AppliedThrough 返回指定流在 projection.db 中的最新投影水位。
func (e *Engine) AppliedThrough(ctx context.Context, stream *nervv1.StreamKey) (*nervv1.EventRef, error) {
	if err := spi.ValidateStreamKey(stream); err != nil {
		return nil, err
	}
	cp, err := e.cfg.Projection.GetCheckpoint(ctx, streamKeyID(stream))
	if errors.Is(err, localstore.ErrNotFound) {
		return &nervv1.EventRef{StreamKey: proto.Clone(stream).(*nervv1.StreamKey), Seq: 0}, nil
	}
	if err != nil {
		return nil, err
	}
	return &nervv1.EventRef{
		StreamKey:   proto.Clone(stream).(*nervv1.StreamKey),
		Seq:         cp.LastSeq,
		EventDigest: cp.LastEventDigest,
	}, nil
}

// visibleAppliedThrough 仅基于指定流在 collab_messages 中公开可见的消息计算最新水位与摘要，
// 严禁读取包含群内私信（collab_dm_messages）或未揭晓盲稿的全局 _projection_checkpoints。
func (e *Engine) visibleAppliedThrough(ctx context.Context, stream *nervv1.StreamKey) (*nervv1.EventRef, error) {
	if err := spi.ValidateStreamKey(stream); err != nil {
		return nil, err
	}
	var seq uint64
	var digest []byte
	err := e.cfg.Projection.QueryRow(ctx, `
SELECT seq, event_digest
FROM collab_messages
WHERE stream_key = ?
ORDER BY seq DESC
LIMIT 1`, streamKeyID(stream)).Scan(&seq, &digest)
	if errors.Is(err, sql.ErrNoRows) {
		return &nervv1.EventRef{StreamKey: proto.Clone(stream).(*nervv1.StreamKey), Seq: 0}, nil
	}
	if err != nil {
		return nil, err
	}
	return &nervv1.EventRef{
		StreamKey:   proto.Clone(stream).(*nervv1.StreamKey),
		Seq:         seq,
		EventDigest: digest,
	}, nil
}

func (e *Engine) checkMinBarrier(ctx context.Context, minRef *nervv1.EventRef) error {
	if minRef == nil || minRef.GetSeq() == 0 {
		return nil
	}
	if err := spi.ValidateStreamKey(minRef.GetStreamKey()); err != nil {
		return err
	}
	err := e.cfg.Projection.CheckReadBarrier(ctx, streamKeyID(minRef.GetStreamKey()), minRef.GetSeq())
	if errors.Is(err, localstore.ErrProjectionLagging) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROJECTION_LAGGING, "projection.db 水位落后于 min_event_ref #%d", minRef.GetSeq())
	}
	return err
}

// ReadMessages 基于 projection.db 读消息并附带分作用域 applied_through 屏障与 RoomStateHeader。
func (e *Engine) ReadMessages(ctx context.Context, req *nervv1.ReadMessagesRequest) (*nervv1.ReadMessagesResponse, error) {
	if req == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ReadMessagesRequest 不能为空")
	}
	parsed, err := spi.ParseScopeRef(req.GetScopeRef())
	if err != nil {
		return nil, err
	}
	if err := e.checkMinBarrier(ctx, req.GetMinEventRef()); err != nil {
		return nil, err
	}

	skID := streamKeyID(parsed.StreamKey)
	limit := int(req.GetLimit())
	if limit <= 0 {
		limit = 100
	}

	// G-22：seqs / after_ref / before_ref / latest 四者至多填一项。
	hasSeqs := len(req.GetSeqs()) > 0
	hasAfter := req.GetAfterRef() != nil && req.GetAfterRef().GetSeq() > 0
	hasBefore := req.GetBeforeRef() != nil && req.GetBeforeRef().GetSeq() > 0
	hasLatest := req.GetLatest()
	selectorCount := 0
	for _, set := range []bool{hasSeqs, hasAfter, hasBefore, hasLatest} {
		if set {
			selectorCount++
		}
	}
	if selectorCount > 1 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ReadMessages 中 seqs / after_ref / before_ref / latest 四者至多填一项")
	}

	var args []any
	var conds []string
	conds = append(conds, "stream_key = ?")
	args = append(args, skID)

	if ch := req.GetChannel(); ch != "" {
		if ch == "main" && parsed.StreamKey.GetScopeKind() == nervv1.ScopeKind_SCOPE_KIND_SWARM {
			// 兼容历史未显式落盘频道的 Swarm 公开消息（channel="" 归属主频道 "main"）。
			conds = append(conds, "channel IN ('main', '')")
		} else {
			conds = append(conds, "channel = ?")
			args = append(args, ch)
		}
	}
	orderDir := "ASC"
	if hasAfter {
		conds = append(conds, "seq > ?")
		args = append(args, req.GetAfterRef().GetSeq())
	}
	if hasBefore {
		conds = append(conds, "seq < ?")
		args = append(args, req.GetBeforeRef().GetSeq())
		orderDir = "DESC"
	}
	if hasLatest {
		orderDir = "DESC"
	}
	if hasSeqs {
		placeholders := make([]string, len(req.GetSeqs()))
		for i, s := range req.GetSeqs() {
			placeholders[i] = "?"
			args = append(args, s)
		}
		conds = append(conds, "seq IN ("+strings.Join(placeholders, ",")+")")
	}

	query := fmt.Sprintf(`
SELECT seq, event_digest, scope_ref, event_uri, channel, sender, issuer, subject_id, owner_id,
       intent, title, body, explicit_mentions_json, resolved_mentions_json, parents_json, basis_json, ref_uris_json, round, created_at_ns
FROM collab_messages
WHERE %s
ORDER BY seq %s
LIMIT ?`, strings.Join(conds, " AND "), orderDir)
	args = append(args, limit)

	rows, err := e.cfg.Projection.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var msgs []*nervv1.BoardMessage
	for rows.Next() {
		m, err := scanBoardMessage(rows, parsed.StreamKey)
		if err != nil {
			return nil, err
		}
		msgs = append(msgs, m)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if orderDir == "DESC" {
		slices.Reverse(msgs)
	}

	at, err := e.visibleAppliedThrough(ctx, parsed.StreamKey)
	if err != nil {
		return nil, err
	}

	resp := &nervv1.ReadMessagesResponse{
		Messages:       msgs,
		AppliedThrough: []*nervv1.EventRef{at},
	}
	if parsed.StreamKey.GetScopeKind() == nervv1.ScopeKind_SCOPE_KIND_ROOM {
		resp.RoomState = e.loadRoomStateHeader(ctx, req.GetScopeRef())
	}
	return resp, nil
}

// ReadDirectMessages 实现 G-24 群内双人私信读取：仅从隔离的 collab_dm_messages 表查询，
// 强制以调用方身份派生 pair_id，确保调用方恒为 DM 双方之一，绝不泄露他人私信。
func (e *Engine) ReadDirectMessages(ctx context.Context, viewer *nervv1.Principal, req *nervv1.ReadDirectMessagesRequest) (*nervv1.ReadDirectMessagesResponse, error) {
	if req == nil || strings.TrimSpace(req.GetSwarmId()) == "" || strings.TrimSpace(req.GetPeer()) == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ReadDirectMessages 必须提供 swarm_id 与 peer")
	}
	if viewer == nil || strings.TrimSpace(viewer.GetSubjectId()) == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "ReadDirectMessages 必须提供已认证调用方主体")
	}
	if err := e.checkMinBarrier(ctx, req.GetMinEventRef()); err != nil {
		return nil, err
	}

	hasAfter := req.GetAfterRef() != nil && req.GetAfterRef().GetSeq() > 0
	hasBefore := req.GetBeforeRef() != nil && req.GetBeforeRef().GetSeq() > 0
	hasLatest := req.GetLatest()
	selectorCount := 0
	for _, set := range []bool{hasAfter, hasBefore, hasLatest} {
		if set {
			selectorCount++
		}
	}
	if selectorCount > 1 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ReadDirectMessages 中 after_ref / before_ref / latest 三者至多填一项")
	}

	sk := &nervv1.StreamKey{
		AuthorityId: e.cfg.AuthorityID,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     req.GetSwarmId(),
		HomeEpoch:   1,
	}
	scopeRef, err := spi.FormatScopeRef(sk)
	if err != nil {
		return nil, err
	}
	skID := streamKeyID(sk)

	self := viewer.GetSubjectId()
	peer := req.GetPeer()
	pairID, err := spi.FormatDMPairID(self, peer)
	if err != nil {
		return nil, err
	}
	dmChannel, err := spi.FormatDMChannel(self, peer)
	if err != nil {
		return nil, err
	}

	limit := int(req.GetLimit())
	if limit <= 0 {
		limit = 100
	}

	// S2-P1-09：以规范 pair_id 与精确双方 (sender, to_addr) 严格过滤，免疫含 "_"/"."/":"/Unicode 的合法主体。
	conds := []string{"stream_key = ?", "(pair_id = ? OR (sender = ? AND to_addr = ?) OR (sender = ? AND to_addr = ?))", "(sender = ? OR to_addr = ?)"}
	args := []any{skID, pairID, self, peer, peer, self, self, self}
	orderDir := "ASC"
	if hasAfter {
		conds = append(conds, "seq > ?")
		args = append(args, req.GetAfterRef().GetSeq())
	}
	if hasBefore {
		conds = append(conds, "seq < ?")
		args = append(args, req.GetBeforeRef().GetSeq())
		orderDir = "DESC"
	}
	if hasLatest {
		orderDir = "DESC"
	}

	query := fmt.Sprintf(`
SELECT seq, sender, to_addr, body, created_at_ns
FROM collab_dm_messages
WHERE %s
ORDER BY seq %s
LIMIT ?`, strings.Join(conds, " AND "), orderDir)
	args = append(args, limit)

	rows, err := e.cfg.Projection.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var msgs []*nervv1.BoardMessage
	for rows.Next() {
		var seq uint64
		var sender, toAddr, body string
		var ts int64
		if err := rows.Scan(&seq, &sender, &toAddr, &body, &ts); err != nil {
			return nil, err
		}
		ref := &nervv1.EventRef{
			StreamKey: proto.Clone(sk).(*nervv1.StreamKey),
			Seq:       seq,
		}
		evURI, _ := spi.FormatEventRefURI(ref)
		msgs = append(msgs, &nervv1.BoardMessage{
			Ref:              ref,
			ScopeRef:         scopeRef,
			EventUri:         evURI,
			Channel:          dmChannel,
			From:             sender,
			Intent:           nervv1.IntentKind_INTENT_KIND_MESSAGE,
			Body:             body,
			ExplicitMentions: []string{toAddr},
			CreatedAt:        timestamppb.New(time.Unix(0, ts)),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if orderDir == "DESC" {
		slices.Reverse(msgs)
	}

	at, err := e.AppliedThrough(ctx, sk)
	if err != nil {
		return nil, err
	}
	return &nervv1.ReadDirectMessagesResponse{
		Messages:       msgs,
		AppliedThrough: []*nervv1.EventRef{at},
	}, nil
}

func (e *Engine) loadRoomStateHeader(ctx context.Context, scopeRef string) *nervv1.RoomStateHeader {
	var rhythm, archived, activeRound, phase, committed int
	var dlNs int64
	err := e.cfg.Projection.QueryRow(ctx, `
SELECT rhythm, archived, active_round, round_phase, committed_count, deadline_ns
FROM collab_rooms WHERE scope_ref = ?`, scopeRef,
	).Scan(&rhythm, &archived, &activeRound, &phase, &committed, &dlNs)
	if err != nil {
		return nil
	}
	hdr := &nervv1.RoomStateHeader{
		Rhythm:         nervv1.RoomRhythm(rhythm),
		Round:          uint32(activeRound),
		Phase:          nervv1.BlindRoundPhase(phase),
		CommittedCount: uint32(committed),
	}
	if dlNs > 0 {
		hdr.Deadline = timestamppb.New(time.Unix(0, dlNs))
	}
	// 用 M3 权威内存折叠态补全当前轮次的法定人数、策略与投票人数（严禁被过时 KV 覆盖）。
	e.seqMu.Lock()
	if rr, ok := e.rooms[scopeRef]; ok && rr != nil {
		if rr.activeRound != nil && rr.activeRound.spec != nil && rr.activeRound.spec.GetRound() == uint32(activeRound) {
			hdr.MinQuorum = rr.activeRound.spec.GetMinQuorum()
			hdr.VoterCount = uint32(len(rr.activeRound.voters))
			hdr.PhaseRev = rr.activeRound.spec.GetPhaseRev()
			hdr.OnShortfall = rr.activeRound.spec.GetOnShortfall()
			hdr.EarlyReveal = rr.activeRound.spec.GetEarlyReveal()
		} else if rr.config != nil {
			var vc uint32
			for _, p := range rr.config.GetParticipants() {
				if p.GetRole() == nervv1.RoomRole_ROOM_ROLE_VOTER || p.GetRole() == nervv1.RoomRole_ROOM_ROLE_MODERATOR {
					vc++
				}
			}
			hdr.VoterCount = vc
		}
	}
	e.seqMu.Unlock()
	return hdr
}

// RoomStateForViewer 基于 M3 权威投影与内存折叠态计算面向指定观看者的个人视角 RoomStateHeader（供 S1-P1-03 / B-08 / S2-P1-11）。
// 返回值依次为：完整 RoomStateHeader、房间是否已归档关闭、以及错误。
func (e *Engine) RoomStateForViewer(ctx context.Context, scopeRef string, viewer *nervv1.Principal) (*nervv1.RoomStateHeader, bool, error) {
	if scopeRef == "" {
		return nil, false, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "room scope_ref 不能为空")
	}
	var rhythm, archivedInt, activeRound, phase, committed int
	var dlNs int64
	err := e.cfg.Projection.QueryRow(ctx, `
SELECT rhythm, archived, active_round, round_phase, committed_count, deadline_ns
FROM collab_rooms WHERE scope_ref = ?`, scopeRef,
	).Scan(&rhythm, &archivedInt, &activeRound, &phase, &committed, &dlNs)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "会议室不存在: %s", scopeRef)
	}
	if err != nil {
		return nil, false, err
	}
	archived := archivedInt != 0
	hdr := &nervv1.RoomStateHeader{
		Rhythm:         nervv1.RoomRhythm(rhythm),
		Round:          uint32(activeRound),
		Phase:          nervv1.BlindRoundPhase(phase),
		CommittedCount: uint32(committed),
	}
	if dlNs > 0 {
		hdr.Deadline = timestamppb.New(time.Unix(0, dlNs))
	}

	e.seqMu.Lock()
	defer e.seqMu.Unlock()
	rr, ok := e.rooms[scopeRef]
	if !ok || rr == nil {
		return hdr, archived, nil
	}
	if rr.archived {
		archived = true
	}
	if rr.activeRound != nil && rr.activeRound.spec != nil && rr.activeRound.spec.GetRound() == uint32(activeRound) {
		hdr.MinQuorum = rr.activeRound.spec.GetMinQuorum()
		hdr.VoterCount = uint32(len(rr.activeRound.voters))
		hdr.PhaseRev = rr.activeRound.spec.GetPhaseRev()
		hdr.OnShortfall = rr.activeRound.spec.GetOnShortfall()
		hdr.EarlyReveal = rr.activeRound.spec.GetEarlyReveal()
	} else if rr.config != nil {
		var vc uint32
		for _, p := range rr.config.GetParticipants() {
			if p.GetRole() == nervv1.RoomRole_ROOM_ROLE_VOTER || p.GetRole() == nervv1.RoomRole_ROOM_ROLE_MODERATOR {
				vc++
			}
		}
		hdr.VoterCount = vc
	}

	if viewer == nil {
		return hdr, archived, nil
	}
	matchedPID, matchedRole, allowed := rr.resolveViewerRole(viewer)
	if !allowed {
		return nil, false, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "无权访问私密会议室状态: %s", scopeRef)
	}
	hdr.MyRole = matchedRole
	if rr.activeRound != nil {
		if rec, hasCommit := rr.activeRound.commits[matchedPID]; hasCommit && rec != nil && rec.commitRef != nil {
			if uri, uErr := spi.FormatEventRefURI(rec.commitRef); uErr == nil {
				hdr.MyCommitRef = uri
			}
		}
	}
	if archived {
		return hdr, true, nil
	}
	var actions []string
	if hdr.GetRhythm() == nervv1.RoomRhythm_ROOM_RHYTHM_BLIND_ROUND {
		switch hdr.GetPhase() {
		case nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_COMMITTING:
			if rr.activeRound != nil && rr.activeRound.voters[matchedPID] && hdr.GetMyCommitRef() == "" {
				actions = append(actions, "commit_entry")
			}
			if matchedRole == nervv1.RoomRole_ROOM_ROLE_MODERATOR {
				if hdr.GetEarlyReveal() == nervv1.EarlyRevealPolicy_EARLY_REVEAL_POLICY_MODERATOR_AFTER_OWN_COMMIT &&
					(rr.activeRound == nil || !rr.activeRound.voters[matchedPID] || hdr.GetMyCommitRef() != "") &&
					hdr.GetCommittedCount() >= hdr.GetMinQuorum() {
					actions = append(actions, "reveal")
				}
				actions = append(actions, "void_round")
			}
		case nervv1.BlindRoundPhase_BLIND_ROUND_PHASE_REVEALED:
			if matchedRole == nervv1.RoomRole_ROOM_ROLE_MODERATOR {
				actions = append(actions, "open_round", "promote_to_board", "promote_to_forum", "close")
			}
		default:
			if matchedRole == nervv1.RoomRole_ROOM_ROLE_MODERATOR {
				actions = append(actions, "open_round", "close")
			}
		}
	} else {
		actions = append(actions, "post_message")
		if matchedRole == nervv1.RoomRole_ROOM_ROLE_MODERATOR {
			actions = append(actions, "promote_to_board", "promote_to_forum", "close")
		}
	}
	hdr.AllowedActions = actions
	return hdr, false, nil
}

// SearchForum 基于 SQLite CJK FTS5 trigram 检索论坛历史（绝不泄漏未揭晓盲稿或群内 DM）。
func (e *Engine) SearchForum(ctx context.Context, req *nervv1.SearchForumRequest) (*nervv1.SearchForumResponse, error) {
	if req == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "SearchForumRequest 不能为空")
	}
	parsed, err := spi.ParseScopeRef(req.GetScopeRef())
	if err != nil {
		return nil, err
	}
	if parsed.Scheme != spi.SchemeForum {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "SearchForum 仅接受 forum:// 作用域")
	}
	if err := e.checkMinBarrier(ctx, req.GetMinEventRef()); err != nil {
		return nil, err
	}

	skID := streamKeyID(parsed.StreamKey)
	limit := int(req.GetLimit())
	if limit <= 0 {
		limit = 20
	}

	hits, err := e.cfg.Projection.SearchFTS(ctx, req.GetQuery(), limit*2)
	if err != nil {
		return nil, err
	}

	var seqs []uint64
	for _, h := range hits {
		if h.StreamKey == skID {
			seqs = append(seqs, h.Seq)
			if len(seqs) >= limit {
				break
			}
		}
	}

	var matches []*nervv1.BoardMessage
	if len(seqs) > 0 {
		readResp, err := e.ReadMessages(ctx, &nervv1.ReadMessagesRequest{
			ScopeRef: req.GetScopeRef(),
			Seqs:     seqs,
			Limit:    uint32(limit),
		})
		if err != nil {
			return nil, err
		}
		matches = readResp.GetMessages()
	}

	at, err := e.AppliedThrough(ctx, parsed.StreamKey)
	if err != nil {
		return nil, err
	}
	return &nervv1.SearchForumResponse{
		Matches:        matches,
		AppliedThrough: []*nervv1.EventRef{at},
	}, nil
}

// QueryTrace 按当前观看者权限重新过滤并返回 trace_id 因果图。
// 严格先读完并关闭 SQLite Rows 释放连接，再调用 canViewRoom 获取 seqMu，根治 P1-06 锁序反转死锁。
func (e *Engine) QueryTrace(ctx context.Context, viewer *nervv1.Principal, req *nervv1.QueryTraceRequest) (*nervv1.QueryTraceResponse, error) {
	if req == nil || req.GetTraceId() == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "trace_id 不能为空")
	}
	if err := e.checkMinBarrier(ctx, req.GetMinEventRef()); err != nil {
		return nil, err
	}

	rows, err := e.cfg.Projection.Query(ctx, `
SELECT seq, event_digest, scope_ref, event_uri, channel, sender, issuer, subject_id, owner_id,
       intent, title, body, explicit_mentions_json, resolved_mentions_json, parents_json, basis_json, ref_uris_json, round, created_at_ns
FROM collab_messages
WHERE trace_id = ?
ORDER BY created_at_ns ASC, seq ASC`, req.GetTraceId())
	if err != nil {
		return nil, err
	}

	var raw []*nervv1.BoardMessage
	for rows.Next() {
		m, err := scanBoardMessage(rows, nil)
		if err != nil {
			_ = rows.Close()
			return nil, err
		}
		raw = append(raw, m)
	}
	rowsErr := rows.Err()
	_ = rows.Close()
	if rowsErr != nil {
		return nil, rowsErr
	}

	// Rows 已关闭并归还数据库连接，再安全获取 seqMu 过滤会议室权限。
	var out []*nervv1.BoardMessage
	for _, m := range raw {
		if strings.HasPrefix(m.GetScopeRef(), "room://") && !e.canViewRoom(m.GetScopeRef(), viewer) {
			continue
		}
		out = append(out, m)
	}
	return &nervv1.QueryTraceResponse{
		TraceId: req.GetTraceId(),
		Events:  out,
	}, nil
}

// ResolveRef 实现统一只读 ref_get(uri)：严禁 #seq / dm:// / 缺权威段短写 / 裸 scope_ref / 越权引用，且绝不推进消费游标。
func (e *Engine) ResolveRef(ctx context.Context, viewer *nervv1.Principal, uri string, minEventRef *nervv1.EventRef) (*nervv1.ResolveRefResponse, error) {
	parsed, err := spi.ParseRefGetURI(uri)
	if err != nil {
		return nil, err
	}
	if err := e.checkMinBarrier(ctx, minEventRef); err != nil {
		return nil, err
	}

	if parsed.IsArtifact() {
		desc, data, err := e.GetArtifact(ctx, viewer, uri)
		if err != nil {
			return nil, err
		}
		return &nervv1.ResolveRefResponse{
			Uri:            uri,
			AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_PEER,
			Artifact:       desc,
			ArtifactBytes:  data,
		}, nil
	}

	scopeRef, err := spi.FormatScopeRef(parsed.StreamKey)
	if err != nil {
		return nil, err
	}
	if parsed.Scheme == spi.SchemeRoom && !e.canViewRoom(scopeRef, viewer) {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "无权访问私密会议室引用: %s", uri)
	}

	readResp, err := e.ReadMessages(ctx, &nervv1.ReadMessagesRequest{
		ScopeRef: scopeRef,
		Seqs:     []uint64{parsed.Seq},
		Limit:    1,
	})
	if err != nil {
		return nil, err
	}
	if len(readResp.GetMessages()) == 0 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "引用事件不存在或尚未揭晓: %s", uri)
	}
	return &nervv1.ResolveRefResponse{
		Uri:            uri,
		AuthorityClass: nervv1.AuthorityClass_AUTHORITY_CLASS_PEER,
		Message:        readResp.GetMessages()[0],
		AppliedThrough: readResp.GetAppliedThrough(),
	}, nil
}

// isRoomOwnerHuman 判断观看者是否为本会议室创建者所属同 Owner 的人类主控者。
// 严格禁止跨 Owner 主体以及未受邀的同 Owner Agent 越权访问私密会议室。
func (rr *roomRuntime) isRoomOwnerHuman(viewer *nervv1.Principal) bool {
	if rr == nil || viewer == nil {
		return false
	}
	if viewer.GetKind() != nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN {
		return false
	}
	ownerID := strings.TrimSpace(viewer.GetOwnerId())
	return ownerID != "" && rr.createdByOwnerID != "" && ownerID == rr.createdByOwnerID
}

// resolveViewerRole 统一裁决主体在会议室内的有效参会身份与角色（供 canViewRoom、RoomStateForViewer 与定序器共享）：
// 1. 显式受邀参会者（精确匹配 subject_id）沿用其声明角色；
// 2. 人类主控者若以 owner_id 列入参会者名单沿用其声明角色，否则同 Owner 人类主控者享有主持人（MODERATOR）访问与主持权；
// 3. 房间创建者自身即使未列入参会者名单，在同 Owner 下仍保留主持人控制权；
// 4. 其余跨 Owner 主体与未受邀 Agent 一律拒绝。
func (rr *roomRuntime) resolveViewerRole(viewer *nervv1.Principal) (string, nervv1.RoomRole, bool) {
	if rr == nil || viewer == nil {
		return "", nervv1.RoomRole_ROOM_ROLE_UNSPECIFIED, false
	}
	if sub := viewer.GetSubjectId(); sub != "" {
		if p, exists := rr.participants[sub]; exists && p != nil {
			return p.GetParticipantId(), p.GetRole(), true
		}
	}
	if viewer.GetKind() == nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN {
		if ownerID := strings.TrimSpace(viewer.GetOwnerId()); ownerID != "" {
			if p, exists := rr.participants[ownerID]; exists && p != nil {
				return p.GetParticipantId(), p.GetRole(), true
			}
		}
		if rr.isRoomOwnerHuman(viewer) {
			return viewer.GetSubjectId(), nervv1.RoomRole_ROOM_ROLE_MODERATOR, true
		}
	}
	if sub := strings.TrimSpace(viewer.GetSubjectId()); sub != "" && rr.createdBySubjectID != "" && sub == rr.createdBySubjectID {
		if rr.createdByOwnerID == "" || strings.TrimSpace(viewer.GetOwnerId()) == rr.createdByOwnerID {
			return sub, nervv1.RoomRole_ROOM_ROLE_MODERATOR, true
		}
	}
	return "", nervv1.RoomRole_ROOM_ROLE_UNSPECIFIED, false
}

func (e *Engine) canViewRoom(scopeRef string, viewer *nervv1.Principal) bool {
	if viewer == nil {
		return false
	}
	e.seqMu.Lock()
	defer e.seqMu.Unlock()
	rr, ok := e.rooms[scopeRef]
	if !ok {
		return false
	}
	_, _, allowed := rr.resolveViewerRole(viewer)
	return allowed
}

func scanBoardMessage(rows *sql.Rows, sk *nervv1.StreamKey) (*nervv1.BoardMessage, error) {
	var seq uint64
	var eventDigest []byte
	var scopeRef, eventURI, channel, sender, issuer, subjectID, ownerID, title, body string
	var expJSON, resJSON, parJSON, basJSON, refJSON string
	var intent, round int
	var ts int64
	if err := rows.Scan(
		&seq, &eventDigest, &scopeRef, &eventURI, &channel, &sender, &issuer, &subjectID, &ownerID,
		&intent, &title, &body, &expJSON, &resJSON, &parJSON, &basJSON, &refJSON, &round, &ts,
	); err != nil {
		return nil, err
	}
	var expMentions, resMentions, refURIs []string
	_ = json.Unmarshal([]byte(expJSON), &expMentions)
	_ = json.Unmarshal([]byte(resJSON), &resMentions)
	_ = json.Unmarshal([]byte(refJSON), &refURIs)

	var streamKey *nervv1.StreamKey
	if sk != nil {
		streamKey = proto.Clone(sk).(*nervv1.StreamKey)
	} else if parsed, err := spi.ParseScopeRef(scopeRef); err == nil {
		streamKey = parsed.StreamKey
	}

	return &nervv1.BoardMessage{
		Ref: &nervv1.EventRef{
			StreamKey:   streamKey,
			Seq:         seq,
			EventDigest: eventDigest,
		},
		ScopeRef:         scopeRef,
		EventUri:         eventURI,
		Channel:          channel,
		From:             sender,
		Principal:        &nervv1.Principal{Issuer: issuer, SubjectId: subjectID, OwnerId: ownerID},
		Intent:           nervv1.IntentKind(intent),
		Title:            title,
		Body:             body,
		ExplicitMentions: expMentions,
		ResolvedMentions: resMentions,
		Parents:          unmarshalEventRefs(parJSON),
		Basis:            unmarshalEventRefs(basJSON),
		RefUris:          refURIs,
		Round:            uint32(round),
		CreatedAt:        timestamppb.New(time.Unix(0, ts)),
	}, nil
}
