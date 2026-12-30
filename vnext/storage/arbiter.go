package storage

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/lose4578/nerv-swarm/internal/platform/localstore"
	"github.com/lose4578/nerv-swarm/vnext/core"
)

// SaveArbiterRecord 幂等写入或更新单次 Fresh Arbiter 裁决记录。
func (s *SQLiteStore) SaveArbiterRecord(ctx context.Context, rec core.ArbiterRecord) error {
	rec.ID = strings.TrimSpace(rec.ID)
	if rec.ID == "" {
		return fmt.Errorf("%w: arbiter_record.id 不能为空", core.ErrInvalidArgument)
	}
	rec.SwarmID = strings.TrimSpace(rec.SwarmID)
	if rec.SwarmID == "" {
		return fmt.Errorf("%w: arbiter_record.swarm_id 不能为空", core.ErrInvalidArgument)
	}
	rec.TargetAgent = strings.TrimSpace(rec.TargetAgent)
	if rec.TargetAgent == "" {
		return fmt.Errorf("%w: arbiter_record.target_agent 不能为空", core.ErrInvalidArgument)
	}
	if rec.Decision != "" && !rec.Decision.Valid() {
		return fmt.Errorf("%w: 非法 arbiter_record.decision %q", core.ErrInvalidArgument, rec.Decision)
	}
	if rec.ReplaceBase != "" && !rec.ReplaceBase.Valid() {
		return fmt.Errorf("%w: 非法 arbiter_record.replace_base %q", core.ErrInvalidArgument, rec.ReplaceBase)
	}
	if rec.DurationMs < 0 {
		return fmt.Errorf("%w: arbiter_record.duration_ms 不能为负数 (%d)", core.ErrInvalidArgument, rec.DurationMs)
	}

	now := time.Now().UTC()
	return s.proj.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		createdNS, err := resolveEntityCreatedAt(ctx, tx,
			"SELECT created_at FROM vnext_arbiter_records WHERE id = ?",
			rec.CreatedAt, now, rec.ID,
		)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
INSERT INTO vnext_arbiter_records (
	id, swarm_id, slice_id, target_agent, arbiter_name, arbiter_harness,
	trigger_layer, trigger_kind, trigger_reason, decision, reason,
	replace_base, snapshot_commit, snapshot_artifact, replacement_agent,
	replacement_branch, escalated_to, duration_ms, error, created_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
	swarm_id = excluded.swarm_id,
	slice_id = excluded.slice_id,
	target_agent = excluded.target_agent,
	arbiter_name = excluded.arbiter_name,
	arbiter_harness = excluded.arbiter_harness,
	trigger_layer = excluded.trigger_layer,
	trigger_kind = excluded.trigger_kind,
	trigger_reason = excluded.trigger_reason,
	decision = excluded.decision,
	reason = excluded.reason,
	replace_base = excluded.replace_base,
	snapshot_commit = excluded.snapshot_commit,
	snapshot_artifact = excluded.snapshot_artifact,
	replacement_agent = excluded.replacement_agent,
	replacement_branch = excluded.replacement_branch,
	escalated_to = excluded.escalated_to,
	duration_ms = excluded.duration_ms,
	error = excluded.error,
	created_at = excluded.created_at`,
			rec.ID, rec.SwarmID, rec.SliceID, rec.TargetAgent, rec.ArbiterName, rec.ArbiterHarness,
			rec.TriggerLayer, rec.TriggerKind, rec.TriggerReason, string(rec.Decision), rec.Reason,
			string(rec.ReplaceBase), rec.SnapshotCommit, rec.SnapshotArtifact, rec.ReplacementAgent,
			rec.ReplacementBranch, rec.EscalatedTo, rec.DurationMs, rec.Error, createdNS,
		)
		return err
	})
}

// ListArbiterRecords 按创建时间升序返回指定蜂群的裁决历史；swarmID 为空时返回全部蜂群记录。
func (s *SQLiteStore) ListArbiterRecords(ctx context.Context, swarmID string) ([]core.ArbiterRecord, error) {
	swarmID = strings.TrimSpace(swarmID)

	var (
		query string
		args  []any
	)
	if swarmID == "" {
		query = `
SELECT id, swarm_id, slice_id, target_agent, arbiter_name, arbiter_harness,
       trigger_layer, trigger_kind, trigger_reason, decision, reason,
       replace_base, snapshot_commit, snapshot_artifact, replacement_agent,
       replacement_branch, escalated_to, duration_ms, error, created_at
FROM vnext_arbiter_records
ORDER BY created_at ASC, id ASC`
	} else {
		query = `
SELECT id, swarm_id, slice_id, target_agent, arbiter_name, arbiter_harness,
       trigger_layer, trigger_kind, trigger_reason, decision, reason,
       replace_base, snapshot_commit, snapshot_artifact, replacement_agent,
       replacement_branch, escalated_to, duration_ms, error, created_at
FROM vnext_arbiter_records
WHERE swarm_id = ?
ORDER BY created_at ASC, id ASC`
		args = []any{swarmID}
	}

	rows, err := s.proj.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []core.ArbiterRecord
	for rows.Next() {
		rec, err := scanArbiterRecordRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// SaveEscalation 幂等写入或更新一条 Fresh Arbiter 升级事项。
func (s *SQLiteStore) SaveEscalation(ctx context.Context, esc core.ArbiterEscalation) error {
	esc.ID = strings.TrimSpace(esc.ID)
	if esc.ID == "" {
		return fmt.Errorf("%w: escalation.id 不能为空", core.ErrInvalidArgument)
	}
	esc.SwarmID = strings.TrimSpace(esc.SwarmID)
	if esc.SwarmID == "" {
		return fmt.Errorf("%w: escalation.swarm_id 不能为空", core.ErrInvalidArgument)
	}
	esc.TargetAgent = strings.TrimSpace(esc.TargetAgent)
	if esc.TargetAgent == "" {
		return fmt.Errorf("%w: escalation.target_agent 不能为空", core.ErrInvalidArgument)
	}
	esc.Question = strings.TrimSpace(esc.Question)
	if esc.Question == "" {
		return fmt.Errorf("%w: escalation.question 不能为空", core.ErrInvalidArgument)
	}

	refsJSON, err := marshalStringSlice(cloneStrings(esc.ArtifactRefs))
	if err != nil {
		return fmt.Errorf("序列化 escalation.artifact_refs 失败: %w", err)
	}

	now := time.Now().UTC()
	resolvedFlag := 0
	var resolvedNS int64
	if esc.Resolved {
		resolvedFlag = 1
		if esc.ResolvedAt != nil && !esc.ResolvedAt.IsZero() {
			resolvedNS = esc.ResolvedAt.UTC().UnixNano()
		} else {
			resolvedNS = now.UnixNano()
		}
	}

	return s.proj.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		createdNS, err := resolveEntityCreatedAt(ctx, tx,
			"SELECT created_at FROM vnext_escalations WHERE id = ?",
			esc.CreatedAt, now, esc.ID,
		)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
INSERT INTO vnext_escalations (
	id, swarm_id, slice_id, target_agent, escalated_to, question, reason,
	artifact_refs_json, resolved, resolved_at, created_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
	swarm_id = excluded.swarm_id,
	slice_id = excluded.slice_id,
	target_agent = excluded.target_agent,
	escalated_to = excluded.escalated_to,
	question = excluded.question,
	reason = excluded.reason,
	artifact_refs_json = excluded.artifact_refs_json,
	resolved = excluded.resolved,
	resolved_at = excluded.resolved_at,
	created_at = excluded.created_at`,
			esc.ID, esc.SwarmID, esc.SliceID, esc.TargetAgent, esc.EscalatedTo,
			esc.Question, esc.Reason, refsJSON, resolvedFlag, resolvedNS, createdNS,
		)
		return err
	})
}

// ListEscalations 按创建时间升序返回升级事项列表；swarmID 为空时聚合全部蜂群，
// includeResolved=false 时仅返回未解决（resolved=0）的待处理事项。
func (s *SQLiteStore) ListEscalations(ctx context.Context, swarmID string, includeResolved bool) ([]core.ArbiterEscalation, error) {
	swarmID = strings.TrimSpace(swarmID)

	var sb strings.Builder
	args := make([]any, 0, 1)
	sb.WriteString(`
SELECT id, swarm_id, slice_id, target_agent, escalated_to, question, reason,
       artifact_refs_json, resolved, resolved_at, created_at
FROM vnext_escalations`)

	hasWhere := false
	if swarmID != "" {
		sb.WriteString(" WHERE swarm_id = ?")
		args = append(args, swarmID)
		hasWhere = true
	}
	if !includeResolved {
		if hasWhere {
			sb.WriteString(" AND resolved = 0")
		} else {
			sb.WriteString(" WHERE resolved = 0")
		}
	}
	sb.WriteString(" ORDER BY created_at ASC, id ASC")

	rows, err := s.proj.Query(ctx, sb.String(), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []core.ArbiterEscalation
	for rows.Next() {
		esc, err := scanEscalationRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, esc)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// ResolveEscalationsBefore 批量将指定蜂群中 created_at <= before 的未解决升级事项标记为已解决，
// 返回本次实际状态变更的条数（已解决的记录保持原 resolved_at 不重复计数）。
func (s *SQLiteStore) ResolveEscalationsBefore(ctx context.Context, swarmID string, before time.Time) (int, error) {
	swarmID = strings.TrimSpace(swarmID)
	if swarmID == "" {
		return 0, fmt.Errorf("%w: swarm_id 不能为空", core.ErrInvalidArgument)
	}
	if before.IsZero() {
		before = time.Now().UTC()
	} else {
		before = before.UTC()
	}
	beforeNS := before.UnixNano()

	var affected int
	err := s.proj.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		res, err := tx.Exec(ctx, `
UPDATE vnext_escalations
SET resolved = 1, resolved_at = ?
WHERE swarm_id = ? AND resolved = 0 AND created_at <= ?`,
			beforeNS, swarmID, beforeNS,
		)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		affected = int(n)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return affected, nil
}

// ResolveEscalationsByIDs 按指定升级项 ID 列表逐条消解该蜂群中尚未解决的升级事项，
// 返回本次实际状态变更的条数（已解决、重复 ID 或不属于该蜂群的 ID 均不重复计数）。
func (s *SQLiteStore) ResolveEscalationsByIDs(ctx context.Context, swarmID string, ids []string) (int, error) {
	swarmID = strings.TrimSpace(swarmID)
	if swarmID == "" {
		return 0, fmt.Errorf("%w: swarm_id 不能为空", core.ErrInvalidArgument)
	}
	cleanIDs := make([]string, 0, len(ids))
	seen := make(map[string]struct{}, len(ids))
	for _, raw := range ids {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		cleanIDs = append(cleanIDs, id)
	}
	if len(cleanIDs) == 0 {
		return 0, nil
	}

	nowNS := time.Now().UTC().UnixNano()
	placeholders := strings.Repeat("?,", len(cleanIDs))
	placeholders = placeholders[:len(placeholders)-1]
	args := make([]any, 0, 2+len(cleanIDs))
	args = append(args, nowNS, swarmID)
	for _, id := range cleanIDs {
		args = append(args, id)
	}
	query := fmt.Sprintf(`
UPDATE vnext_escalations
SET resolved = 1, resolved_at = ?
WHERE swarm_id = ? AND resolved = 0 AND id IN (%s)`, placeholders)

	var affected int
	err := s.proj.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		res, err := tx.Exec(ctx, query, args...)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		affected = int(n)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return affected, nil
}

func scanArbiterRecordRow(rows *sql.Rows) (core.ArbiterRecord, error) {
	var (
		rec         core.ArbiterRecord
		decision    string
		replaceBase string
		createdNS   int64
	)
	if err := rows.Scan(
		&rec.ID, &rec.SwarmID, &rec.SliceID, &rec.TargetAgent, &rec.ArbiterName, &rec.ArbiterHarness,
		&rec.TriggerLayer, &rec.TriggerKind, &rec.TriggerReason, &decision, &rec.Reason,
		&replaceBase, &rec.SnapshotCommit, &rec.SnapshotArtifact, &rec.ReplacementAgent,
		&rec.ReplacementBranch, &rec.EscalatedTo, &rec.DurationMs, &rec.Error, &createdNS,
	); err != nil {
		return core.ArbiterRecord{}, err
	}
	rec.Decision = core.ArbiterDecision(decision)
	rec.ReplaceBase = core.ReplaceBase(replaceBase)
	rec.CreatedAt = nanoToUTC(createdNS)
	return rec, nil
}

func scanEscalationRow(rows *sql.Rows) (core.ArbiterEscalation, error) {
	var (
		esc          core.ArbiterEscalation
		refsJSON     string
		resolvedFlag int
		resolvedNS   int64
		createdNS    int64
	)
	if err := rows.Scan(
		&esc.ID, &esc.SwarmID, &esc.SliceID, &esc.TargetAgent, &esc.EscalatedTo,
		&esc.Question, &esc.Reason, &refsJSON, &resolvedFlag, &resolvedNS, &createdNS,
	); err != nil {
		return core.ArbiterEscalation{}, err
	}
	refs, err := unmarshalStringSlice(refsJSON)
	if err != nil {
		return core.ArbiterEscalation{}, fmt.Errorf("解析 escalation.artifact_refs 失败 (id=%s): %w", esc.ID, err)
	}
	esc.ArtifactRefs = refs
	esc.Resolved = resolvedFlag != 0
	if resolvedNS > 0 {
		rt := nanoToUTC(resolvedNS)
		esc.ResolvedAt = &rt
	}
	esc.CreatedAt = nanoToUTC(createdNS)
	return esc, nil
}
