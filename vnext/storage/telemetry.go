package storage

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/lose4578/nerv-swarm/internal/platform/localstore"
	"github.com/lose4578/nerv-swarm/vnext/core"
)

var _ core.UsageStore = (*SQLiteStore)(nil)

// RecordUsage 按 (swarm_id, agent_name, turn_id) 幂等写入或合并单回合计费与耗时台账记录。
func (s *SQLiteStore) RecordUsage(ctx context.Context, rec core.UsageRecord) error {
	rec.SwarmID = strings.TrimSpace(rec.SwarmID)
	if rec.SwarmID == "" {
		return fmt.Errorf("%w: usage.swarm_id 不能为空", core.ErrInvalidArgument)
	}
	rec.AgentName = strings.TrimSpace(rec.AgentName)
	if rec.AgentName == "" {
		return fmt.Errorf("%w: usage.agent_name 不能为空", core.ErrInvalidArgument)
	}
	rec.TurnID = strings.TrimSpace(rec.TurnID)
	if rec.TurnID == "" {
		return fmt.Errorf("%w: usage.turn_id 不能为空", core.ErrInvalidArgument)
	}
	if rec.BillableInputTokens < 0 || rec.BillableOutputTokens < 0 ||
		rec.CacheReadTokens < 0 || rec.CacheWriteTokens < 0 || rec.DurationMs < 0 {
		return fmt.Errorf("%w: usage Token 数量与耗时不能为负数", core.ErrInvalidArgument)
	}

	costKnown := 0
	var costUSD float64
	if rec.CostUSD != nil {
		v := *rec.CostUSD
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return fmt.Errorf("%w: 非法 usage.cost_usd (%v)", core.ErrInvalidArgument, v)
		}
		costKnown = 1
		costUSD = v
	}

	usageReported := 0
	if rec.UsageReported {
		usageReported = 1
	}
	failedFlag := 0
	if rec.Failed {
		failedFlag = 1
	}

	now := time.Now().UTC()
	updatedAt := rec.UpdatedAt
	if updatedAt.IsZero() {
		updatedAt = now
	} else {
		updatedAt = updatedAt.UTC()
	}

	return s.proj.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		createdNS, err := resolveEntityCreatedAt(ctx, tx,
			"SELECT created_at FROM vnext_usage_ledger WHERE swarm_id = ? AND agent_name = ? AND turn_id = ?",
			rec.CreatedAt, now, rec.SwarmID, rec.AgentName, rec.TurnID,
		)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
INSERT INTO vnext_usage_ledger (
	swarm_id, agent_name, agent_id, turn_id, harness, model,
	usage_reported, billable_input_tokens, billable_output_tokens,
	cache_read_tokens, cache_write_tokens, cost_known, cost_usd,
	cost_source, duration_ms, failed, created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(swarm_id, agent_name, turn_id) DO UPDATE SET
	agent_id = CASE WHEN excluded.agent_id != '' THEN excluded.agent_id ELSE vnext_usage_ledger.agent_id END,
	harness = CASE WHEN excluded.harness != '' THEN excluded.harness ELSE vnext_usage_ledger.harness END,
	model = CASE WHEN excluded.model != '' THEN excluded.model ELSE vnext_usage_ledger.model END,
	usage_reported = CASE WHEN excluded.usage_reported = 1 THEN 1 ELSE vnext_usage_ledger.usage_reported END,
	billable_input_tokens = CASE WHEN excluded.usage_reported = 1 THEN excluded.billable_input_tokens ELSE vnext_usage_ledger.billable_input_tokens END,
	billable_output_tokens = CASE WHEN excluded.usage_reported = 1 THEN excluded.billable_output_tokens ELSE vnext_usage_ledger.billable_output_tokens END,
	cache_read_tokens = CASE WHEN excluded.usage_reported = 1 THEN excluded.cache_read_tokens ELSE vnext_usage_ledger.cache_read_tokens END,
	cache_write_tokens = CASE WHEN excluded.usage_reported = 1 THEN excluded.cache_write_tokens ELSE vnext_usage_ledger.cache_write_tokens END,
	cost_known = CASE WHEN excluded.cost_known = 1 THEN 1 ELSE vnext_usage_ledger.cost_known END,
	cost_usd = CASE WHEN excluded.cost_known = 1 THEN excluded.cost_usd ELSE vnext_usage_ledger.cost_usd END,
	cost_source = CASE WHEN excluded.cost_known = 1 THEN excluded.cost_source ELSE vnext_usage_ledger.cost_source END,
	duration_ms = CASE WHEN excluded.duration_ms > 0 THEN excluded.duration_ms ELSE vnext_usage_ledger.duration_ms END,
	failed = CASE WHEN excluded.failed = 1 THEN 1 ELSE vnext_usage_ledger.failed END,
	updated_at = excluded.updated_at`,
			rec.SwarmID, rec.AgentName, strings.TrimSpace(rec.AgentID), rec.TurnID,
			strings.TrimSpace(rec.Harness), strings.TrimSpace(rec.Model),
			usageReported, rec.BillableInputTokens, rec.BillableOutputTokens,
			rec.CacheReadTokens, rec.CacheWriteTokens, costKnown, costUSD,
			strings.TrimSpace(rec.CostSource), rec.DurationMs, failedFlag,
			createdNS, updatedAt.UnixNano(),
		)
		return err
	})
}

// GetSwarmUsage 按蜂群及成员维度聚合遥测台账，返回蜂群总汇总与按成员名映射的汇总表。
func (s *SQLiteStore) GetSwarmUsage(ctx context.Context, swarmID string) (core.UsageSummary, map[string]core.UsageSummary, error) {
	swarmID = strings.TrimSpace(swarmID)
	if swarmID == "" {
		return core.UsageSummary{}, nil, fmt.Errorf("%w: swarm_id 不能为空", core.ErrInvalidArgument)
	}

	rows, err := s.proj.Query(ctx, `
SELECT
	agent_name,
	COUNT(*),
	SUM(usage_reported),
	SUM(billable_input_tokens),
	SUM(billable_output_tokens),
	SUM(cache_read_tokens),
	SUM(cache_write_tokens),
	SUM(CASE WHEN cost_known = 1 THEN cost_usd ELSE 0 END),
	SUM(cost_known),
	SUM(CASE WHEN cost_known = 0 THEN 1 ELSE 0 END),
	SUM(duration_ms)
FROM vnext_usage_ledger
WHERE swarm_id = ?
GROUP BY agent_name
ORDER BY agent_name ASC`, swarmID)
	if err != nil {
		return core.UsageSummary{}, nil, err
	}
	defer rows.Close()

	byAgent := make(map[string]core.UsageSummary)
	var total core.UsageSummary
	for rows.Next() {
		var (
			agentName string
			sum       core.UsageSummary
		)
		if err := rows.Scan(
			&agentName,
			&sum.Turns,
			&sum.UsageReportedTurns,
			&sum.BillableInputTokens,
			&sum.BillableOutputTokens,
			&sum.CacheReadTokens,
			&sum.CacheWriteTokens,
			&sum.KnownCostUSD,
			&sum.CostKnownTurns,
			&sum.CostUnknownTurns,
			&sum.TotalDurationMs,
		); err != nil {
			return core.UsageSummary{}, nil, err
		}
		if sum.Turns > 0 {
			sum.AvgDurationMs = sum.TotalDurationMs / int64(sum.Turns)
		}
		sum.UsageCoverage = core.ComputeUsageCoverage(sum.Turns, sum.UsageReportedTurns)
		byAgent[agentName] = sum

		total.Turns += sum.Turns
		total.UsageReportedTurns += sum.UsageReportedTurns
		total.BillableInputTokens += sum.BillableInputTokens
		total.BillableOutputTokens += sum.BillableOutputTokens
		total.CacheReadTokens += sum.CacheReadTokens
		total.CacheWriteTokens += sum.CacheWriteTokens
		total.KnownCostUSD += sum.KnownCostUSD
		total.CostKnownTurns += sum.CostKnownTurns
		total.CostUnknownTurns += sum.CostUnknownTurns
		total.TotalDurationMs += sum.TotalDurationMs
	}
	if err := rows.Err(); err != nil {
		return core.UsageSummary{}, nil, err
	}
	if total.Turns > 0 {
		total.AvgDurationMs = total.TotalDurationMs / int64(total.Turns)
	}
	total.UsageCoverage = core.ComputeUsageCoverage(total.Turns, total.UsageReportedTurns)
	return total, byAgent, nil
}

// ListUsageRecords 返回指定蜂群（及可选成员）的逐回合遥测台账记录（按创建时间升序）。
func (s *SQLiteStore) ListUsageRecords(ctx context.Context, swarmID, agentName string) ([]core.UsageRecord, error) {
	swarmID = strings.TrimSpace(swarmID)
	if swarmID == "" {
		return nil, fmt.Errorf("%w: swarm_id 不能为空", core.ErrInvalidArgument)
	}
	agentName = strings.TrimSpace(agentName)

	var (
		query string
		args  []any
	)
	if agentName == "" {
		query = `
SELECT swarm_id, agent_name, agent_id, turn_id, harness, model,
       usage_reported, billable_input_tokens, billable_output_tokens,
       cache_read_tokens, cache_write_tokens, cost_known, cost_usd,
       cost_source, duration_ms, failed, created_at, updated_at
FROM vnext_usage_ledger
WHERE swarm_id = ?
ORDER BY created_at ASC, agent_name ASC, turn_id ASC`
		args = []any{swarmID}
	} else {
		query = `
SELECT swarm_id, agent_name, agent_id, turn_id, harness, model,
       usage_reported, billable_input_tokens, billable_output_tokens,
       cache_read_tokens, cache_write_tokens, cost_known, cost_usd,
       cost_source, duration_ms, failed, created_at, updated_at
FROM vnext_usage_ledger
WHERE swarm_id = ? AND agent_name = ?
ORDER BY created_at ASC, turn_id ASC`
		args = []any{swarmID, agentName}
	}

	rows, err := s.proj.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []core.UsageRecord
	for rows.Next() {
		rec, err := scanUsageRecordRow(rows)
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

func scanUsageRecordRow(rows *sql.Rows) (core.UsageRecord, error) {
	var (
		rec           core.UsageRecord
		usageReported int
		costKnown     int
		costUSD       float64
		failedFlag    int
		createdNS     int64
		updatedNS     int64
	)
	if err := rows.Scan(
		&rec.SwarmID, &rec.AgentName, &rec.AgentID, &rec.TurnID, &rec.Harness, &rec.Model,
		&usageReported, &rec.BillableInputTokens, &rec.BillableOutputTokens,
		&rec.CacheReadTokens, &rec.CacheWriteTokens, &costKnown, &costUSD,
		&rec.CostSource, &rec.DurationMs, &failedFlag, &createdNS, &updatedNS,
	); err != nil {
		return core.UsageRecord{}, err
	}
	rec.UsageReported = usageReported != 0
	if costKnown != 0 {
		v := costUSD
		rec.CostUSD = &v
	}
	rec.Failed = failedFlag != 0
	rec.CreatedAt = nanoToUTC(createdNS)
	rec.UpdatedAt = nanoToUTC(updatedNS)
	return rec, nil
}
