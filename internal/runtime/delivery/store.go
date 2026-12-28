package delivery

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
)

// AgentRecord 表示持久化于 local-state.db runtime_agents 中的完整 Agent 运行态记录。
type AgentRecord struct {
	Agent               *nervv1.Agent
	Handle              spi.Handle
	DriverName          string
	CurrentTurnID       string
	LastClosedTurnID    string
	WaitGeneration      uint64
	LastTurnCloseReason nervv1.TurnCloseReason
	ActiveDeliveryID    string
	RedeliveryCount     int
	HolderVersion       string
	HolderDraining      bool
	HolderUDS           string
	WorkDir             string
	PermissionMode      nervv1alpha1.PermissionMode
	Effort              string
	PGID                int32
	LiveChildPIDs       []int32
	LastDriverOffset    uint64
	Watches             []spi.WatchScope
	MentionsOnly        bool
	McpEndpointPath     string
	ToolsListSHA256     string
	UpdatedAt           time.Time
}

type storedWatches struct {
	Watches      []spi.WatchScope `json:"watches,omitempty"`
	MentionsOnly bool             `json:"mentions_only"`
}

type inboxRow struct {
	ID            int64
	AgentID       string
	ScopeRef      string
	Seq           uint64
	EventURI      string
	DeliveryID    string
	Stage         DeliveryStage
	StagedAckTurn string
	IsControl     bool
	MentionsAgent bool
	Frame         *nervv1.DeliveryFrame
}

// WakeIntentRecord 描述一次与 (instance_id, run_epoch, wait_generation) 绑定的唯一唤醒意图。
type WakeIntentRecord struct {
	DeliveryID     string
	AgentID        string
	InstanceID     string
	RunEpoch       uint64
	WaitGeneration uint64
	OpKey          *nervv1.OpKey
	Status         string
}

func saveAgentTx(ctx context.Context, tx *localstore.ScopedTx, rec *AgentRecord, now time.Time) error {
	agentPB, err := proto.Marshal(rec.Agent)
	if err != nil {
		return err
	}
	handleJSON, err := json.Marshal(rec.Handle)
	if err != nil {
		return err
	}
	pidsJSON, err := json.Marshal(rec.LiveChildPIDs)
	if err != nil {
		return err
	}
	watchesJSON, err := json.Marshal(storedWatches{
		Watches:      rec.Watches,
		MentionsOnly: rec.MentionsOnly,
	})
	if err != nil {
		return err
	}

	turnOpenInt := 0
	if rec.Agent.GetTurnOpen() {
		turnOpenInt = 1
	}
	drainingInt := 0
	if rec.HolderDraining {
		drainingInt = 1
	}

	_, err = tx.Exec(ctx, `
INSERT INTO runtime_agents (
	agent_id, swarm_id, owner_id, node_id, instance_id, run_epoch, conn_epoch, control_rev,
	driver_name, ownership, trust_tier, mcp_role, role, prompt_mode, baseline_rev,
	runtime_state, turn_open, current_turn_id, last_closed_turn_id, quiesce_state,
	blocked_kind, blocked_reason, wait_generation, last_turn_close_reason,
	active_delivery_id, redelivery_count, holder_version, holder_draining, holder_uds,
	pgid, live_child_pids_json, last_driver_offset, agent_pb, handle_json, watches_json,
	mcp_endpoint_path, tools_list_sha256, work_dir, permission_mode, effort, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(agent_id) DO UPDATE SET
	swarm_id = excluded.swarm_id,
	owner_id = excluded.owner_id,
	node_id = excluded.node_id,
	instance_id = excluded.instance_id,
	run_epoch = excluded.run_epoch,
	conn_epoch = excluded.conn_epoch,
	control_rev = excluded.control_rev,
	driver_name = excluded.driver_name,
	ownership = excluded.ownership,
	trust_tier = excluded.trust_tier,
	mcp_role = excluded.mcp_role,
	role = excluded.role,
	prompt_mode = excluded.prompt_mode,
	baseline_rev = excluded.baseline_rev,
	runtime_state = excluded.runtime_state,
	turn_open = excluded.turn_open,
	current_turn_id = excluded.current_turn_id,
	last_closed_turn_id = excluded.last_closed_turn_id,
	quiesce_state = excluded.quiesce_state,
	blocked_kind = excluded.blocked_kind,
	blocked_reason = excluded.blocked_reason,
	wait_generation = excluded.wait_generation,
	last_turn_close_reason = excluded.last_turn_close_reason,
	active_delivery_id = excluded.active_delivery_id,
	redelivery_count = excluded.redelivery_count,
	holder_version = excluded.holder_version,
	holder_draining = excluded.holder_draining,
	holder_uds = excluded.holder_uds,
	pgid = excluded.pgid,
	live_child_pids_json = excluded.live_child_pids_json,
	last_driver_offset = excluded.last_driver_offset,
	agent_pb = excluded.agent_pb,
	handle_json = excluded.handle_json,
	watches_json = excluded.watches_json,
	mcp_endpoint_path = excluded.mcp_endpoint_path,
	tools_list_sha256 = excluded.tools_list_sha256,
	work_dir = excluded.work_dir,
	permission_mode = excluded.permission_mode,
	effort = excluded.effort,
	updated_at = excluded.updated_at`,
		rec.Agent.GetAgentId(), rec.Agent.GetSwarmId(), rec.Agent.GetOwnerId(), rec.Agent.GetNodeId(),
		rec.Agent.GetInstanceId(), rec.Agent.GetRunEpoch(), rec.Handle.ConnEpoch, rec.Handle.ControlRev,
		rec.DriverName, int32(rec.Agent.GetOwnership()), int32(rec.Agent.GetTrustTier()), int32(rec.Agent.GetMcpRole()),
		rec.Agent.GetRole(), int32(rec.Agent.GetPromptMode()), rec.Agent.GetBaselineRev(),
		int32(rec.Agent.GetRuntimeState()), turnOpenInt, rec.CurrentTurnID, rec.LastClosedTurnID,
		int32(rec.Agent.GetQuiesceState()), int32(rec.Agent.GetBlockedKind()), rec.Agent.GetBlockedReason(),
		rec.WaitGeneration, int32(rec.LastTurnCloseReason), rec.ActiveDeliveryID, rec.RedeliveryCount,
		rec.HolderVersion, drainingInt, rec.HolderUDS, rec.PGID, pidsJSON, rec.LastDriverOffset,
		agentPB, handleJSON, watchesJSON, rec.McpEndpointPath, rec.ToolsListSHA256,
		rec.WorkDir, int32(rec.PermissionMode), rec.Effort, now.UnixNano(),
	)
	return err
}

const selectAgentCols = `
SELECT driver_name, current_turn_id, last_closed_turn_id, wait_generation, last_turn_close_reason,
	active_delivery_id, redelivery_count, holder_version, holder_draining, holder_uds,
	pgid, live_child_pids_json, last_driver_offset, agent_pb, handle_json, watches_json,
	mcp_endpoint_path, tools_list_sha256, work_dir, permission_mode, effort, updated_at
FROM runtime_agents`

func scanAgentRecord(scan func(dest ...any) error) (*AgentRecord, error) {
	var rec AgentRecord
	var closeReason, permMode int32
	var drainingInt int
	var pidsJSON, agentPB, handleJSON, watchesJSON []byte
	var updatedNS int64
	if err := scan(
		&rec.DriverName, &rec.CurrentTurnID, &rec.LastClosedTurnID, &rec.WaitGeneration, &closeReason,
		&rec.ActiveDeliveryID, &rec.RedeliveryCount, &rec.HolderVersion, &drainingInt, &rec.HolderUDS,
		&rec.PGID, &pidsJSON, &rec.LastDriverOffset, &agentPB, &handleJSON, &watchesJSON,
		&rec.McpEndpointPath, &rec.ToolsListSHA256, &rec.WorkDir, &permMode, &rec.Effort, &updatedNS,
	); err != nil {
		return nil, err
	}
	rec.LastTurnCloseReason = nervv1.TurnCloseReason(closeReason)
	rec.PermissionMode = nervv1alpha1.PermissionMode(permMode)
	rec.HolderDraining = drainingInt != 0
	rec.UpdatedAt = time.Unix(0, updatedNS)
	rec.Agent = &nervv1.Agent{}
	if err := proto.Unmarshal(agentPB, rec.Agent); err != nil {
		return nil, err
	}
	if len(handleJSON) > 0 {
		if err := json.Unmarshal(handleJSON, &rec.Handle); err != nil {
			return nil, err
		}
	}
	if len(pidsJSON) > 0 {
		_ = json.Unmarshal(pidsJSON, &rec.LiveChildPIDs)
	}
	if len(watchesJSON) > 0 {
		var sw storedWatches
		if err := json.Unmarshal(watchesJSON, &sw); err == nil {
			rec.Watches = sw.Watches
			rec.MentionsOnly = sw.MentionsOnly
		}
	}
	return &rec, nil
}

func loadAgentTx(ctx context.Context, tx *localstore.ScopedTx, agentID string) (*AgentRecord, error) {
	row, err := tx.QueryRow(ctx, selectAgentCols+" WHERE agent_id = ?", agentID)
	if err != nil {
		return nil, err
	}
	rec, err := scanAgentRecord(row.Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "Agent 不存在：%q", agentID)
	}
	return rec, err
}

func loadAgentByInstanceTx(ctx context.Context, tx *localstore.ScopedTx, instanceID string, runEpoch uint64) (*AgentRecord, error) {
	row, err := tx.QueryRow(ctx, selectAgentCols+" WHERE instance_id = ? AND run_epoch = ?", instanceID, runEpoch)
	if err != nil {
		return nil, err
	}
	rec, err := scanAgentRecord(row.Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "实例不存在：%s@%d", instanceID, runEpoch)
	}
	return rec, err
}

func listAgentsTx(ctx context.Context, tx *localstore.ScopedTx) ([]*AgentRecord, error) {
	rows, err := tx.Query(ctx, selectAgentCols+" ORDER BY agent_id ASC")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*AgentRecord
	for rows.Next() {
		rec, err := scanAgentRecord(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

func enqueueInboxTx(ctx context.Context, tx *localstore.ScopedTx, agentID string, frame *nervv1.DeliveryFrame, mentionsAgent bool, now time.Time) (uint64, bool, error) {
	return enqueueInboxWithStageTx(ctx, tx, agentID, frame, mentionsAgent, StageOffered, now)
}

func enqueueInboxWithStageTx(ctx context.Context, tx *localstore.ScopedTx, agentID string, frame *nervv1.DeliveryFrame, mentionsAgent bool, stage DeliveryStage, now time.Time) (uint64, bool, error) {
	scopeRef := FrameScopeRef(frame)
	seq := uint64(0)
	if frame.GetEventRef() != nil && frame.GetEventRef().GetSeq() > 0 {
		seq = frame.GetEventRef().GetSeq()
	} else {
		// 控制事件等无流序号事件使用同作用域内单调合成序号，避免唯一键冲突。
		row, err := tx.QueryRow(ctx, "SELECT COALESCE(MAX(seq), 0) FROM runtime_inbox WHERE agent_id = ? AND scope_ref = ?", agentID, scopeRef)
		if err != nil {
			return 0, false, err
		}
		if err := row.Scan(&seq); err != nil {
			return 0, false, err
		}
		seq++
	}

	framePB, err := proto.Marshal(frame)
	if err != nil {
		return 0, false, err
	}
	ctrlInt := 0
	if IsControlFrame(frame) {
		ctrlInt = 1
	}
	mentionInt := 0
	if mentionsAgent || ctrlInt == 1 {
		mentionInt = 1
	}

	res, err := tx.Exec(ctx, `
INSERT OR IGNORE INTO runtime_inbox (
	agent_id, scope_ref, seq, event_uri, delivery_id, stage, staged_ack_turn,
	is_control, mentions_agent, frame_pb, created_at, updated_at
) VALUES (?, ?, ?, ?, '', ?, '', ?, ?, ?, ?, ?)`,
		agentID, scopeRef, seq, frame.GetEventUri(), string(stage),
		ctrlInt, mentionInt, framePB, now.UnixNano(), now.UnixNano(),
	)
	if err != nil {
		return 0, false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, false, err
	}
	if n > 0 {
		// 入箱仅刷新四级覆盖区间（last_offered_seq 等），严禁垫高模型可见读游标 read_cursor_seq。
		if err := rebuildScopeCursorTx(ctx, tx, agentID, scopeRef, now); err != nil {
			return 0, false, err
		}
	}
	return seq, n > 0, nil
}

func queryPendingInboxTx(ctx context.Context, tx *localstore.ScopedTx, agentID string, watches []spi.WatchScope, mentionsOnly bool, includeStaged bool, swarmID string) ([]inboxRow, error) {
	query := `
SELECT id, agent_id, scope_ref, seq, event_uri, delivery_id, stage, staged_ack_turn, is_control, mentions_agent, frame_pb
FROM runtime_inbox
WHERE agent_id = ? AND stage IN ('offered', 'driver_accepted')`
	if !includeStaged {
		query += " AND staged_ack_turn = ''"
	}
	query += " ORDER BY is_control DESC, id ASC"

	rows, err := tx.Query(ctx, query, agentID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var controls []inboxRow
	var bootstrap []inboxRow
	var business []inboxRow
	for rows.Next() {
		var r inboxRow
		var stageStr string
		var ctrlInt, mentionInt int
		var framePB []byte
		if err := rows.Scan(&r.ID, &r.AgentID, &r.ScopeRef, &r.Seq, &r.EventURI, &r.DeliveryID, &stageStr, &r.StagedAckTurn, &ctrlInt, &mentionInt, &framePB); err != nil {
			return nil, err
		}
		r.Stage = DeliveryStage(stageStr)
		r.IsControl = ctrlInt != 0
		r.MentionsAgent = mentionInt != 0
		r.Frame = &nervv1.DeliveryFrame{}
		if err := proto.Unmarshal(framePB, r.Frame); err != nil {
			return nil, err
		}
		// 控制事件（STOP/撤权/盲评揭晓/审批结果/cron）永远绕过可选 watches 与 mentions_only 过滤。
		if r.IsControl {
			controls = append(controls, r)
			continue
		}
		// 首轮附着上下文（turn0_role_card / handoff_snapshot）不独立触发唤醒，仅随真实业务/控制帧附着在批次前端。
		if IsBootstrapContextFrame(r.Frame) {
			bootstrap = append(bootstrap, r)
			continue
		}
		if !matchesWatchPolicyForAgent(r, watches, mentionsOnly, swarmID) {
			continue
		}
		business = append(business, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// 无任何真实业务或控制帧时，绝不因预入箱的 turn0_role_card / handoff_snapshot 触发空转唤醒。
	if len(controls) == 0 && len(business) == 0 {
		return nil, nil
	}
	out := make([]inboxRow, 0, len(controls)+len(bootstrap)+len(business))
	out = append(out, controls...)
	out = append(out, bootstrap...)
	out = append(out, business...)
	return out, nil
}

func matchesWatchPolicy(r inboxRow, watches []spi.WatchScope, defaultMentionsOnly bool) bool {
	return matchesWatchPolicyForAgent(r, watches, defaultMentionsOnly, "")
}

func matchesWatchPolicyForAgent(r inboxRow, watches []spi.WatchScope, defaultMentionsOnly bool, swarmID string) bool {
	// 发给该 Agent 的 DM 私信永远必须唤醒，不受可选 watches 过滤吞噬。
	if isDirectMessageRow(r) && r.MentionsAgent {
		return true
	}
	if len(watches) == 0 {
		if defaultMentionsOnly && !r.MentionsAgent {
			return false
		}
		return true
	}
	for _, w := range watches {
		if w.ScopeRef != "" && w.ScopeRef != r.ScopeRef {
			continue
		}
		mOnly := defaultMentionsOnly
		if w.MentionsOnly != nil {
			mOnly = *w.MentionsOnly
		}
		if mOnly && !r.MentionsAgent {
			continue
		}
		return true
	}
	// 即使配置了会议室等局部 watches，Agent 归属 Swarm 主板上的显式 @mention 仍必须唤醒，严禁吞掉主板点名。
	if r.MentionsAgent && isAgentHomeBoardScope(r.ScopeRef, swarmID) {
		return true
	}
	return false
}

func isDirectMessageRow(r inboxRow) bool {
	if r.Frame == nil {
		return false
	}
	if strings.HasPrefix(FrameChannel(r.Frame), "dm.") {
		return true
	}
	ck := strings.TrimSpace(r.Frame.GetContentKind())
	return ck == "dm" || ck == "direct_message" || strings.HasPrefix(ck, "dm.")
}

func isAgentHomeBoardScope(scopeRef, swarmID string) bool {
	if swarmID == "" || !strings.HasPrefix(scopeRef, "board://") {
		return false
	}
	if parsed, err := spi.ParseScopeRef(scopeRef); err == nil && parsed.StreamKey != nil {
		return parsed.StreamKey.GetScopeKind() == nervv1.ScopeKind_SCOPE_KIND_SWARM &&
			parsed.StreamKey.GetScopeId() == swarmID
	}
	// 兜底匹配 board://<authority>/<swarm_id>/...
	rest := strings.TrimPrefix(scopeRef, "board://")
	parts := strings.Split(rest, "/")
	return len(parts) >= 2 && parts[1] == swarmID
}

func stageTurnAcksTx(ctx context.Context, tx *localstore.ScopedTx, agentID, turnID string, now time.Time) error {
	if turnID == "" {
		turnID = "turn-staging"
	}
	_, err := tx.Exec(ctx, `
UPDATE runtime_inbox
SET staged_ack_turn = ?, updated_at = ?
WHERE agent_id = ? AND stage = 'driver_accepted' AND staged_ack_turn = ''`,
		turnID, now.UnixNano(), agentID,
	)
	return err
}

func promoteStagingTurnAcksTx(ctx context.Context, tx *localstore.ScopedTx, agentID, turnID string, now time.Time) error {
	if agentID == "" || turnID == "" {
		return nil
	}
	_, err := tx.Exec(ctx, `
UPDATE runtime_inbox
SET staged_ack_turn = ?, updated_at = ?
WHERE agent_id = ? AND staged_ack_turn = 'turn-staging'`,
		turnID, now.UnixNano(), agentID,
	)
	return err
}

// acceptImmediateParkBatchTx 在 swarm_park 返回 immediate_messages 前，于同一写事务内原子将已交模型的 matched 行
// 推进至 driver_accepted、绑定 delivery_id 与 staged_ack_turn，并同步推进可见读游标，杜绝同轮死循环与跨轮重投。
func acceptImmediateParkBatchTx(
	ctx context.Context,
	tx *localstore.ScopedTx,
	agentID string,
	matched []inboxRow,
	deliveryID string,
	stagedTurn string,
	now time.Time,
) error {
	if len(matched) == 0 {
		return nil
	}
	maxSeqByScope := make(map[string]uint64)
	for _, row := range matched {
		if _, err := tx.Exec(ctx, `
UPDATE runtime_inbox
SET stage = ?,
	delivery_id = CASE WHEN ? != '' THEN ? ELSE delivery_id END,
	staged_ack_turn = CASE WHEN ? != '' THEN ? ELSE staged_ack_turn END,
	updated_at = ?
WHERE id = ? AND agent_id = ? AND stage != ?`,
			string(StageDriverAccepted),
			deliveryID, deliveryID,
			stagedTurn, stagedTurn,
			now.UnixNano(),
			row.ID, agentID, string(StageDiscardedByAuthority),
		); err != nil {
			return err
		}
		if row.Seq > maxSeqByScope[row.ScopeRef] {
			maxSeqByScope[row.ScopeRef] = row.Seq
		} else if _, exists := maxSeqByScope[row.ScopeRef]; !exists {
			maxSeqByScope[row.ScopeRef] = row.Seq
		}
	}
	for sc, maxSeq := range maxSeqByScope {
		if err := rebuildScopeCursorTx(ctx, tx, agentID, sc, now); err != nil {
			return err
		}
		if !strings.HasPrefix(sc, "control://") && maxSeq > 0 {
			if err := advanceReadCursorTx(ctx, tx, agentID, sc, maxSeq, now); err != nil {
				return err
			}
		}
	}
	return nil
}

func commitCompletedTurnAcksTx(ctx context.Context, tx *localstore.ScopedTx, agentID, turnID, activeDeliveryID string, now time.Time) error {
	// 1. 找出本轮涉及的所有作用域及最大序号，以便重算四级游标区间并推进模型可见读游标。
	rows, err := tx.Query(ctx, `
SELECT scope_ref, COALESCE(MAX(seq), 0) FROM runtime_inbox
WHERE agent_id = ? AND stage != ? AND (
	(staged_ack_turn != '' AND (staged_ack_turn = ? OR staged_ack_turn = 'turn-staging' OR ? = ''))
	OR (stage = 'driver_accepted' AND (delivery_id = ? OR ? = ''))
)
GROUP BY scope_ref`, agentID, string(StageDiscardedByAuthority), turnID, turnID, activeDeliveryID, activeDeliveryID)
	if err != nil {
		return err
	}
	type scopeMax struct {
		scopeRef string
		maxSeq   uint64
	}
	var scopes []scopeMax
	for rows.Next() {
		var sm scopeMax
		if err := rows.Scan(&sm.scopeRef, &sm.maxSeq); err != nil {
			rows.Close()
			return err
		}
		scopes = append(scopes, sm)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}

	// 2. 仅将本轮合法暂存确认及具备可靠完成证明的 driver_accepted 批次推进至 acknowledged_coverage。
	_, err = tx.Exec(ctx, `
UPDATE runtime_inbox
SET stage = ?, staged_ack_turn = '', updated_at = ?
WHERE agent_id = ? AND stage != ? AND (
	(staged_ack_turn != '' AND (staged_ack_turn = ? OR staged_ack_turn = 'turn-staging' OR ? = ''))
	OR (stage = 'driver_accepted' AND (delivery_id = ? OR ? = ''))
)`, string(StageAcknowledgedCoverage), now.UnixNano(), agentID, string(StageDiscardedByAuthority), turnID, turnID, activeDeliveryID, activeDeliveryID)
	if err != nil {
		return err
	}

	for _, sm := range scopes {
		if err := rebuildScopeCursorTx(ctx, tx, agentID, sm.scopeRef, now); err != nil {
			return err
		}
		if !strings.HasPrefix(sm.scopeRef, "control://") && sm.maxSeq > 0 {
			if err := advanceReadCursorTx(ctx, tx, agentID, sm.scopeRef, sm.maxSeq, now); err != nil {
				return err
			}
		}
	}
	return nil
}

// discardActiveDeliveryTx 在主动 CancelTurn 导致的 ABORTED 回合关闭时，仅作废该被取消回合的已投递/暂存批次，
// 不误伤期间新入箱的 offered 待件，也不错误落 redelivery_pending。
func discardActiveDeliveryTx(ctx context.Context, tx *localstore.ScopedTx, agentID, turnID, activeDeliveryID string, now time.Time) error {
	if agentID == "" || (turnID == "" && activeDeliveryID == "") {
		return nil
	}
	rows, err := tx.Query(ctx, `
SELECT DISTINCT scope_ref FROM runtime_inbox
WHERE agent_id = ? AND stage IN ('offered', 'driver_accepted') AND (
	(staged_ack_turn != '' AND (staged_ack_turn = ? OR staged_ack_turn = 'turn-staging'))
	OR (? != '' AND delivery_id = ?)
)`, agentID, turnID, activeDeliveryID, activeDeliveryID)
	if err != nil {
		return err
	}
	var scopes []string
	for rows.Next() {
		var sc string
		if err := rows.Scan(&sc); err != nil {
			rows.Close()
			return err
		}
		scopes = append(scopes, sc)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	if len(scopes) == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `
UPDATE runtime_inbox
SET stage = ?, staged_ack_turn = '', updated_at = ?
WHERE agent_id = ? AND stage IN ('offered', 'driver_accepted') AND (
	(staged_ack_turn != '' AND (staged_ack_turn = ? OR staged_ack_turn = 'turn-staging'))
	OR (? != '' AND delivery_id = ?)
)`, string(StageDiscardedByAuthority), now.UnixNano(), agentID, turnID, activeDeliveryID, activeDeliveryID); err != nil {
		return err
	}
	for _, sc := range scopes {
		if err := rebuildScopeCursorTx(ctx, tx, agentID, sc, now); err != nil {
			return err
		}
	}
	return nil
}

func rollbackStagedAcksTx(ctx context.Context, tx *localstore.ScopedTx, agentID string, now time.Time) error {
	// 异常终结回合严禁推进 acknowledged_coverage，且立即撤销本轮暂存确认，整批保留为待重投态。
	_, err := tx.Exec(ctx, `
UPDATE runtime_inbox
SET staged_ack_turn = '', stage = ?, updated_at = ?
WHERE agent_id = ? AND stage IN ('offered', 'driver_accepted')`,
		string(StageOffered), now.UnixNano(), agentID,
	)
	return err
}

func markDeliveryBatchTx(ctx context.Context, tx *localstore.ScopedTx, agentID string, ids []int64, deliveryID string, stage DeliveryStage, now time.Time) error {
	if len(ids) == 0 {
		return nil
	}
	maxSeqByScope := make(map[string]uint64)
	for _, id := range ids {
		var scopeRef string
		var seq uint64
		row, err := tx.QueryRow(ctx, "SELECT scope_ref, seq FROM runtime_inbox WHERE id = ?", id)
		if err != nil {
			return err
		}
		if err := row.Scan(&scopeRef, &seq); err == nil {
			if seq > maxSeqByScope[scopeRef] {
				maxSeqByScope[scopeRef] = seq
			} else if _, exists := maxSeqByScope[scopeRef]; !exists {
				maxSeqByScope[scopeRef] = seq
			}
		}
		if _, err := tx.Exec(ctx,
			"UPDATE runtime_inbox SET delivery_id = ?, stage = ?, updated_at = ? WHERE id = ? AND agent_id = ? AND stage != ?",
			deliveryID, string(stage), now.UnixNano(), id, agentID, string(StageDiscardedByAuthority),
		); err != nil {
			return err
		}
	}
	for sc, maxSeq := range maxSeqByScope {
		if err := rebuildScopeCursorTx(ctx, tx, agentID, sc, now); err != nil {
			return err
		}
		if (stage == StageDriverAccepted || stage == StageAcknowledgedCoverage) && !strings.HasPrefix(sc, "control://") && maxSeq > 0 {
			if err := advanceReadCursorTx(ctx, tx, agentID, sc, maxSeq, now); err != nil {
				return err
			}
		}
	}
	return nil
}

// promoteDeliveryToDriverAcceptedTx 在真实子进程抢先发出 FactTurnOpened 或调用 swarm_park
// （早于 SubmitTurn 同步返回）时，原子将本轮 ActiveDeliveryID 对应的 offered 批次推进至 driver_accepted，
// 严格限定 stage = 'offered'，绝不触碰已被 STOP 作废的 discarded_by_authority 行。
func promoteDeliveryToDriverAcceptedTx(ctx context.Context, tx *localstore.ScopedTx, agentID, deliveryID string, now time.Time) error {
	if agentID == "" || deliveryID == "" {
		return nil
	}
	rows, err := tx.Query(ctx, `
SELECT scope_ref, COALESCE(MAX(seq), 0) FROM runtime_inbox
WHERE agent_id = ? AND delivery_id = ? AND stage = ?
GROUP BY scope_ref`,
		agentID, deliveryID, string(StageOffered),
	)
	if err != nil {
		return err
	}
	type scopeMax struct {
		scopeRef string
		maxSeq   uint64
	}
	var scopes []scopeMax
	for rows.Next() {
		var sm scopeMax
		if err := rows.Scan(&sm.scopeRef, &sm.maxSeq); err != nil {
			rows.Close()
			return err
		}
		scopes = append(scopes, sm)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	if len(scopes) == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `
UPDATE runtime_inbox
SET stage = ?, updated_at = ?
WHERE agent_id = ? AND delivery_id = ? AND stage = ?`,
		string(StageDriverAccepted), now.UnixNano(), agentID, deliveryID, string(StageOffered),
	); err != nil {
		return err
	}
	for _, sm := range scopes {
		if err := rebuildScopeCursorTx(ctx, tx, agentID, sm.scopeRef, now); err != nil {
			return err
		}
		if !strings.HasPrefix(sm.scopeRef, "control://") && sm.maxSeq > 0 {
			if err := advanceReadCursorTx(ctx, tx, agentID, sm.scopeRef, sm.maxSeq, now); err != nil {
				return err
			}
		}
	}
	return nil
}

func discardPendingInboxTx(ctx context.Context, tx *localstore.ScopedTx, agentID string, now time.Time) error {
	rows, err := tx.Query(ctx,
		"SELECT DISTINCT scope_ref FROM runtime_inbox WHERE agent_id = ? AND stage IN ('offered', 'driver_accepted')",
		agentID,
	)
	if err != nil {
		return err
	}
	var scopes []string
	for rows.Next() {
		var sc string
		if err := rows.Scan(&sc); err != nil {
			rows.Close()
			return err
		}
		scopes = append(scopes, sc)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}

	if _, err := tx.Exec(ctx, `
UPDATE runtime_inbox
SET stage = ?, staged_ack_turn = '', updated_at = ?
WHERE agent_id = ? AND stage IN ('offered', 'driver_accepted')`,
		string(StageDiscardedByAuthority), now.UnixNano(), agentID,
	); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
UPDATE runtime_wake_intents
SET status = 'DISCARDED', updated_at = ?
WHERE agent_id = ? AND status IN ('PENDING', 'SUBMITTING')`,
		now.UnixNano(), agentID,
	); err != nil {
		return err
	}
	for _, sc := range scopes {
		if err := rebuildScopeCursorTx(ctx, tx, agentID, sc, now); err != nil {
			return err
		}
	}
	return nil
}

func rebuildScopeCursorTx(ctx context.Context, tx *localstore.ScopedTx, agentID, scopeRef string, now time.Time) error {
	rows, err := tx.Query(ctx,
		"SELECT seq, stage FROM runtime_inbox WHERE agent_id = ? AND scope_ref = ? ORDER BY seq ASC",
		agentID, scopeRef,
	)
	if err != nil {
		return err
	}
	defer rows.Close()

	var offered, accepted, acked, discarded []uint64
	var maxOffered, maxAccepted, maxAcked uint64
	for rows.Next() {
		var seq uint64
		var st string
		if err := rows.Scan(&seq, &st); err != nil {
			return err
		}
		// 所有入箱事件至少属于 offered。
		offered = append(offered, seq)
		if seq > maxOffered {
			maxOffered = seq
		}
		switch DeliveryStage(st) {
		case StageDriverAccepted:
			accepted = append(accepted, seq)
			if seq > maxAccepted {
				maxAccepted = seq
			}
		case StageAcknowledgedCoverage:
			accepted = append(accepted, seq)
			acked = append(acked, seq)
			if seq > maxAccepted {
				maxAccepted = seq
			}
			if seq > maxAcked {
				maxAcked = seq
			}
		case StageDiscardedByAuthority:
			discarded = append(discarded, seq)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}

	_, err = tx.Exec(ctx, `
INSERT INTO runtime_cursors (
	agent_id, scope_ref, last_offered_seq, last_driver_accepted_seq, last_acked_seq,
	read_cursor_seq, offered_seqs, driver_accepted_seqs, acknowledged_seqs, discarded_seqs, updated_at
) VALUES (?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?)
ON CONFLICT(agent_id, scope_ref) DO UPDATE SET
	last_offered_seq = excluded.last_offered_seq,
	last_driver_accepted_seq = excluded.last_driver_accepted_seq,
	last_acked_seq = excluded.last_acked_seq,
	offered_seqs = excluded.offered_seqs,
	driver_accepted_seqs = excluded.driver_accepted_seqs,
	acknowledged_seqs = excluded.acknowledged_seqs,
	discarded_seqs = excluded.discarded_seqs,
	updated_at = excluded.updated_at`,
		agentID, scopeRef, maxOffered, maxAccepted, maxAcked,
		FormatSeqRanges(offered), FormatSeqRanges(accepted), FormatSeqRanges(acked), FormatSeqRanges(discarded),
		now.UnixNano(),
	)
	return err
}

func readCursorSeqTx(ctx context.Context, tx *localstore.ScopedTx, agentID, scopeRef string) (uint64, error) {
	row, err := tx.QueryRow(ctx,
		"SELECT read_cursor_seq FROM runtime_cursors WHERE agent_id = ? AND scope_ref = ?",
		agentID, scopeRef,
	)
	if err != nil {
		return 0, err
	}
	var seq uint64
	if err := row.Scan(&seq); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, nil
		}
		return 0, err
	}
	return seq, nil
}

func advanceReadCursorTx(ctx context.Context, tx *localstore.ScopedTx, agentID, scopeRef string, seq uint64, now time.Time) error {
	if agentID == "" || scopeRef == "" || seq == 0 {
		return nil
	}
	_, err := tx.Exec(ctx, `
INSERT INTO runtime_cursors (
	agent_id, scope_ref, last_offered_seq, last_driver_accepted_seq, last_acked_seq,
	read_cursor_seq, offered_seqs, driver_accepted_seqs, acknowledged_seqs, discarded_seqs, updated_at
) VALUES (?, ?, 0, 0, 0, ?, '', '', '', '', ?)
ON CONFLICT(agent_id, scope_ref) DO UPDATE SET
	read_cursor_seq = CASE WHEN excluded.read_cursor_seq > runtime_cursors.read_cursor_seq THEN excluded.read_cursor_seq ELSE runtime_cursors.read_cursor_seq END,
	updated_at = excluded.updated_at`,
		agentID, scopeRef, seq, now.UnixNano(),
	)
	return err
}

func resetReadCursorTx(ctx context.Context, tx *localstore.ScopedTx, agentID, scopeRef string, now time.Time) error {
	if agentID == "" {
		return nil
	}
	if scopeRef == "" {
		_, err := tx.Exec(ctx,
			"UPDATE runtime_cursors SET read_cursor_seq = 0, updated_at = ? WHERE agent_id = ?",
			now.UnixNano(), agentID,
		)
		return err
	}
	_, err := tx.Exec(ctx,
		"UPDATE runtime_cursors SET read_cursor_seq = 0, updated_at = ? WHERE agent_id = ? AND scope_ref = ?",
		now.UnixNano(), agentID, scopeRef,
	)
	return err
}

func advanceOfferedCursorTx(ctx context.Context, tx *localstore.ScopedTx, agentID, scopeRef string, seq uint64, now time.Time) error {
	return advanceReadCursorTx(ctx, tx, agentID, scopeRef, seq, now)
}

// convergeStaleInboxOnRespawnTx 在 RespawnFromHandoff 换代前收敛旧 run_epoch 残留的 offered/driver_accepted 行，
// 并将模型可见读游标归零，避免重生新上下文首次 board_read({}) 恒返空或旧未读倒灌。
func convergeStaleInboxOnRespawnTx(ctx context.Context, tx *localstore.ScopedTx, agentID string, now time.Time) error {
	if err := discardPendingInboxTx(ctx, tx, agentID, now); err != nil {
		return err
	}
	return resetReadCursorTx(ctx, tx, agentID, "", now)
}

func listCoveragesTx(ctx context.Context, tx *localstore.ScopedTx, agentID string) ([]*nervv1.CoverageView, error) {
	rows, err := tx.Query(ctx, `
SELECT scope_ref, offered_seqs, driver_accepted_seqs, acknowledged_seqs, discarded_seqs
FROM runtime_cursors WHERE agent_id = ? ORDER BY scope_ref ASC`, agentID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*nervv1.CoverageView
	for rows.Next() {
		var cv nervv1.CoverageView
		if err := rows.Scan(&cv.ScopeRef, &cv.OfferedRange, &cv.DriverAcceptedRange, &cv.AcknowledgedCoverageRange, &cv.DiscardedByAuthorityRange); err != nil {
			return nil, err
		}
		out = append(out, &cv)
	}
	return out, rows.Err()
}

func saveOpResultTx(ctx context.Context, tx *localstore.ScopedTx, key *nervv1.OpKey, agentID, opKind, deliveryID string, res *nervv1.OpResult, now time.Time) error {
	pb, err := proto.Marshal(res)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
INSERT INTO runtime_op_results (op_key, agent_id, op_kind, delivery_id, status, result_pb, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(op_key) DO UPDATE SET
	delivery_id = excluded.delivery_id,
	status = excluded.status,
	result_pb = excluded.result_pb,
	updated_at = excluded.updated_at`,
		CanonicalOpKey(key), agentID, opKind, deliveryID, int32(res.GetStatus()), pb, now.UnixNano(),
	)
	return err
}

func loadOpResultTx(ctx context.Context, tx *localstore.ScopedTx, key *nervv1.OpKey) (*nervv1.OpResult, bool, error) {
	res, _, _, _, found, err := loadOpResultEntryTx(ctx, tx, key)
	return res, found, err
}

func loadOpResultEntryTx(ctx context.Context, tx *localstore.ScopedTx, key *nervv1.OpKey) (*nervv1.OpResult, string, string, string, bool, error) {
	row, err := tx.QueryRow(ctx, "SELECT agent_id, op_kind, delivery_id, result_pb FROM runtime_op_results WHERE op_key = ?", CanonicalOpKey(key))
	if err != nil {
		return nil, "", "", "", false, err
	}
	var agentID, opKind, deliveryID string
	var pb []byte
	if err := row.Scan(&agentID, &opKind, &deliveryID, &pb); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, "", "", "", false, nil
		}
		return nil, "", "", "", false, err
	}
	res := &nervv1.OpResult{}
	if err := proto.Unmarshal(pb, res); err != nil {
		return nil, "", "", "", false, err
	}
	return res, agentID, opKind, deliveryID, true, nil
}

func insertWakeIntentTx(ctx context.Context, tx *localstore.ScopedTx, intent WakeIntentRecord, now time.Time) error {
	opKeyPB, err := proto.Marshal(intent.OpKey)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
INSERT INTO runtime_wake_intents (
	delivery_id, agent_id, instance_id, run_epoch, wait_generation, op_key_pb, status, created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		intent.DeliveryID, intent.AgentID, intent.InstanceID, intent.RunEpoch, intent.WaitGeneration,
		opKeyPB, intent.Status, now.UnixNano(), now.UnixNano(),
	)
	if err != nil && strings.Contains(err.Error(), "UNIQUE constraint failed") {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT, "wait_generation=%d 已存在唤醒意图，拒绝旧代或重复穿透", intent.WaitGeneration)
	}
	return err
}

func getWakeIntentStatusTx(ctx context.Context, tx *localstore.ScopedTx, deliveryID string) (string, bool, error) {
	row, err := tx.QueryRow(ctx, "SELECT status FROM runtime_wake_intents WHERE delivery_id = ?", deliveryID)
	if err != nil {
		return "", false, err
	}
	var st string
	if err := row.Scan(&st); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", false, nil
		}
		return "", false, err
	}
	return st, true, nil
}

func updateWakeIntentStatusTx(ctx context.Context, tx *localstore.ScopedTx, deliveryID, status string, now time.Time) error {
	_, err := tx.Exec(ctx,
		"UPDATE runtime_wake_intents SET status = ?, updated_at = ? WHERE delivery_id = ?",
		status, now.UnixNano(), deliveryID,
	)
	return err
}

func listPendingWakeIntentsTx(ctx context.Context, tx *localstore.ScopedTx, agentID string) ([]WakeIntentRecord, error) {
	rows, err := tx.Query(ctx, `
SELECT delivery_id, agent_id, instance_id, run_epoch, wait_generation, op_key_pb, status
FROM runtime_wake_intents WHERE agent_id = ? AND status IN ('PENDING', 'SUBMITTING', 'UNKNOWN') ORDER BY created_at ASC`,
		agentID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []WakeIntentRecord
	for rows.Next() {
		var w WakeIntentRecord
		var opPB []byte
		if err := rows.Scan(&w.DeliveryID, &w.AgentID, &w.InstanceID, &w.RunEpoch, &w.WaitGeneration, &opPB, &w.Status); err != nil {
			return nil, err
		}
		w.OpKey = &nervv1.OpKey{}
		if err := proto.Unmarshal(opPB, w.OpKey); err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

func pendingRequestPK(rk *nervv1.RequestKey) string {
	return fmt.Sprintf("%s\x1f%d\x1f%d\x1f%s\x1f%d",
		rk.GetInstanceId(), rk.GetRunEpoch(), rk.GetConnEpoch(), rk.GetNativeRequestId(), rk.GetRequestGeneration())
}

func savePendingRequestTx(ctx context.Context, tx *localstore.ScopedTx, agentID, cardID string, req spi.PendingNativeRequest) error {
	if req.RequestKey == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "PendingNativeRequest 缺少 RequestKey")
	}
	rkPB, err := proto.Marshal(req.RequestKey)
	if err != nil {
		return err
	}
	localOnly := 0
	if req.LocalOnly {
		localOnly = 1
	}
	var createdNS, expiresNS int64
	if !req.CreatedAt.IsZero() {
		createdNS = req.CreatedAt.UnixNano()
	}
	if !req.ExpiresAt.IsZero() {
		expiresNS = req.ExpiresAt.UnixNano()
	}
	_, err = tx.Exec(ctx, `
INSERT INTO runtime_pending_requests (
	request_id, agent_id, card_id, kind, request_key_pb, summary, local_only, created_at, expires_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(request_id) DO UPDATE SET
	card_id = CASE WHEN excluded.card_id != '' THEN excluded.card_id ELSE runtime_pending_requests.card_id END,
	kind = excluded.kind,
	request_key_pb = excluded.request_key_pb,
	summary = excluded.summary,
	local_only = excluded.local_only,
	expires_at = excluded.expires_at`,
		pendingRequestPK(req.RequestKey), agentID, cardID, int32(req.Kind), rkPB, req.Summary,
		localOnly, createdNS, expiresNS,
	)
	return err
}

func deletePendingRequestTx(ctx context.Context, tx *localstore.ScopedTx, rk *nervv1.RequestKey) error {
	_, err := tx.Exec(ctx, "DELETE FROM runtime_pending_requests WHERE request_id = ?", pendingRequestPK(rk))
	return err
}

func clearPendingRequestsForAgentTx(
	ctx context.Context,
	tx *localstore.ScopedTx,
	agentID string,
	finalState nervv1.CardState,
	reason string,
	now time.Time,
) ([]PendingRequestClosure, error) {
	if agentID == "" {
		return nil, nil
	}
	entries, err := listPendingRequestEntriesTx(ctx, tx, agentID)
	if err != nil || len(entries) == 0 {
		return nil, err
	}
	if _, err := tx.Exec(ctx, "DELETE FROM runtime_pending_requests WHERE agent_id = ?", agentID); err != nil {
		return nil, err
	}
	closures := make([]PendingRequestClosure, 0, len(entries))
	for _, ent := range entries {
		cid := ent.CardID
		if cid == "" && ent.RequestKey != nil {
			cid = DeterministicNativeCardID(ent.RequestKey)
		}
		st := finalState
		if !ent.ExpiresAt.IsZero() && !now.Before(ent.ExpiresAt) {
			st = nervv1.CardState_CARD_STATE_EXPIRED
		}
		closures = append(closures, PendingRequestClosure{
			AgentID:    agentID,
			CardID:     cid,
			RequestKey: ent.RequestKey,
			FinalState: st,
			Reason:     reason,
			ClosedAt:   now,
		})
	}
	return closures, nil
}

func clearExpiredPendingRequestsTx(
	ctx context.Context,
	tx *localstore.ScopedTx,
	agentID string,
	reason string,
	now time.Time,
) ([]PendingRequestClosure, error) {
	if agentID == "" {
		return nil, nil
	}
	rows, err := tx.Query(ctx,
		"SELECT request_id, request_key_pb, card_id FROM runtime_pending_requests WHERE agent_id = ? AND expires_at > 0 AND expires_at <= ? ORDER BY created_at ASC",
		agentID, now.UnixNano(),
	)
	if err != nil {
		return nil, err
	}
	type expiredRow struct {
		reqID  string
		rkPB   []byte
		cardID string
	}
	var expired []expiredRow
	for rows.Next() {
		var er expiredRow
		if err := rows.Scan(&er.reqID, &er.rkPB, &er.cardID); err != nil {
			rows.Close()
			return nil, err
		}
		expired = append(expired, er)
	}
	rows.Close()
	if err := rows.Err(); err != nil || len(expired) == 0 {
		return nil, err
	}

	closures := make([]PendingRequestClosure, 0, len(expired))
	for _, er := range expired {
		if _, err := tx.Exec(ctx, "DELETE FROM runtime_pending_requests WHERE request_id = ?", er.reqID); err != nil {
			return nil, err
		}
		rk := &nervv1.RequestKey{}
		if err := proto.Unmarshal(er.rkPB, rk); err != nil {
			return nil, err
		}
		cid := er.cardID
		if cid == "" {
			cid = DeterministicNativeCardID(rk)
		}
		closures = append(closures, PendingRequestClosure{
			AgentID:    agentID,
			CardID:     cid,
			RequestKey: rk,
			FinalState: nervv1.CardState_CARD_STATE_EXPIRED,
			Reason:     reason,
			ClosedAt:   now,
		})
	}
	return closures, nil
}

// PendingRequestEntry 表示持久化在本地的挂起原生请求及其原生过期时间。
type PendingRequestEntry struct {
	RequestKey *nervv1.RequestKey
	CardID     string
	ExpiresAt  time.Time
}

func listPendingRequestEntriesTx(ctx context.Context, tx *localstore.ScopedTx, agentID string) ([]PendingRequestEntry, error) {
	rows, err := tx.Query(ctx,
		"SELECT request_key_pb, card_id, expires_at FROM runtime_pending_requests WHERE agent_id = ? ORDER BY created_at ASC",
		agentID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []PendingRequestEntry
	for rows.Next() {
		var pb []byte
		var cid string
		var expNS int64
		if err := rows.Scan(&pb, &cid, &expNS); err != nil {
			return nil, err
		}
		rk := &nervv1.RequestKey{}
		if err := proto.Unmarshal(pb, rk); err != nil {
			return nil, err
		}
		var exp time.Time
		if expNS > 0 {
			exp = time.Unix(0, expNS)
		}
		out = append(out, PendingRequestEntry{
			RequestKey: rk,
			CardID:     cid,
			ExpiresAt:  exp,
		})
	}
	return out, rows.Err()
}

func listPendingRequestsTx(ctx context.Context, tx *localstore.ScopedTx, agentID string) ([]*nervv1.RequestKey, []string, error) {
	rows, err := tx.Query(ctx,
		"SELECT request_key_pb, card_id FROM runtime_pending_requests WHERE agent_id = ? ORDER BY created_at ASC",
		agentID,
	)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	var rks []*nervv1.RequestKey
	var cardIDs []string
	for rows.Next() {
		var pb []byte
		var cid string
		if err := rows.Scan(&pb, &cid); err != nil {
			return nil, nil, err
		}
		rk := &nervv1.RequestKey{}
		if err := proto.Unmarshal(pb, rk); err != nil {
			return nil, nil, err
		}
		rks = append(rks, rk)
		if cid != "" {
			cardIDs = append(cardIDs, cid)
		}
	}
	return rks, cardIDs, rows.Err()
}

func savePendingCardResultTx(ctx context.Context, tx *localstore.ScopedTx, ev *nervv1.CardResultReportedEvent, now time.Time) error {
	pb, err := proto.Marshal(ev)
	if err != nil {
		return err
	}
	// 终态一旦落盘不可被后来的迟到结果覆写（P1-07 终态保护）。
	_, err = tx.Exec(ctx, `
INSERT OR IGNORE INTO runtime_card_results (card_id, card_rev, event_pb, reported, updated_at)
VALUES (?, ?, ?, 0, ?)`,
		ev.GetCardId(), ev.GetCardRev(), pb, now.UnixNano(),
	)
	return err
}

func markCardResultReportedTx(ctx context.Context, tx *localstore.ScopedTx, cardID string, cardRev uint64, now time.Time) error {
	_, err := tx.Exec(ctx,
		"UPDATE runtime_card_results SET reported = 1, updated_at = ? WHERE card_id = ? AND card_rev = ?",
		now.UnixNano(), cardID, cardRev,
	)
	return err
}

func loadPendingCardResultTx(ctx context.Context, tx *localstore.ScopedTx, cardID string, cardRev uint64) (*nervv1.CardResultReportedEvent, bool, bool, error) {
	row, err := tx.QueryRow(ctx,
		"SELECT event_pb, reported FROM runtime_card_results WHERE card_id = ? AND card_rev = ?",
		cardID, cardRev,
	)
	if err != nil {
		return nil, false, false, err
	}
	var pb []byte
	var reported int
	if err := row.Scan(&pb, &reported); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, false, false, nil
		}
		return nil, false, false, err
	}
	ev := &nervv1.CardResultReportedEvent{}
	if err := proto.Unmarshal(pb, ev); err != nil {
		return nil, false, false, err
	}
	return ev, true, reported != 0, nil
}

func listUnreportedCardResultsTx(ctx context.Context, tx *localstore.ScopedTx) ([]*nervv1.CardResultReportedEvent, error) {
	rows, err := tx.Query(ctx,
		"SELECT event_pb FROM runtime_card_results WHERE reported = 0 ORDER BY updated_at ASC",
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*nervv1.CardResultReportedEvent
	for rows.Next() {
		var pb []byte
		if err := rows.Scan(&pb); err != nil {
			return nil, err
		}
		ev := &nervv1.CardResultReportedEvent{}
		if err := proto.Unmarshal(pb, ev); err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}
