package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/lose4578/nerv-swarm/internal/platform/localstore"
	"github.com/lose4578/nerv-swarm/vnext/core"
)

// SaveSwarm 幂等写入或更新 SwarmInfo 元数据。
func (s *SQLiteStore) SaveSwarm(ctx context.Context, swarm core.SwarmInfo) error {
	swarm.ID = strings.TrimSpace(swarm.ID)
	if swarm.ID == "" {
		return fmt.Errorf("%w: swarm.id 不能为空", core.ErrInvalidArgument)
	}
	if swarm.Status != "" && swarm.Status != core.SwarmStatusActive && swarm.Status != core.SwarmStatusStopped {
		return fmt.Errorf("%w: 非法 swarm.status %q", core.ErrInvalidArgument, swarm.Status)
	}

	now := time.Now().UTC()
	if swarm.UpdatedAt.IsZero() {
		swarm.UpdatedAt = now
	} else {
		swarm.UpdatedAt = swarm.UpdatedAt.UTC()
	}

	return s.proj.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		createdNS, err := resolveEntityCreatedAt(ctx, tx, "SELECT created_at FROM vnext_swarms WHERE id = ?", swarm.CreatedAt, now, swarm.ID)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
INSERT INTO vnext_swarms (id, title, work_dir, owner_id, status, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
	title = excluded.title,
	work_dir = excluded.work_dir,
	owner_id = excluded.owner_id,
	status = excluded.status,
	created_at = excluded.created_at,
	updated_at = excluded.updated_at`,
			swarm.ID, swarm.Title, swarm.WorkDir, swarm.OwnerID, string(swarm.Status),
			createdNS, swarm.UpdatedAt.UnixNano(),
		)
		return err
	})
}

// GetSwarm 按 swarmID 读取 SwarmInfo，不存在时返回 core.ErrNotFound。
func (s *SQLiteStore) GetSwarm(ctx context.Context, swarmID string) (core.SwarmInfo, error) {
	swarmID = strings.TrimSpace(swarmID)
	if swarmID == "" {
		return core.SwarmInfo{}, fmt.Errorf("%w: swarm_id 不能为空", core.ErrInvalidArgument)
	}

	var swarm core.SwarmInfo
	found, err := s.queryOne(ctx, `
SELECT id, title, work_dir, owner_id, status, created_at, updated_at
FROM vnext_swarms
WHERE id = ?`,
		[]any{swarmID},
		func(rows *sql.Rows) error {
			var status string
			var createdNS, updatedNS int64
			if err := rows.Scan(&swarm.ID, &swarm.Title, &swarm.WorkDir, &swarm.OwnerID, &status, &createdNS, &updatedNS); err != nil {
				return err
			}
			swarm.Status = core.SwarmStatus(status)
			swarm.CreatedAt = nanoToUTC(createdNS)
			swarm.UpdatedAt = nanoToUTC(updatedNS)
			return nil
		},
	)
	if err != nil {
		return core.SwarmInfo{}, err
	}
	if !found {
		return core.SwarmInfo{}, fmt.Errorf("%w: swarm %s", core.ErrNotFound, swarmID)
	}
	return swarm, nil
}

// ListSwarms 返回全部已持久化的蜂群元数据列表（按更新时间倒序）。
func (s *SQLiteStore) ListSwarms(ctx context.Context) ([]core.SwarmInfo, error) {
	rows, err := s.proj.Query(ctx, `
SELECT id, title, work_dir, owner_id, status, created_at, updated_at
FROM vnext_swarms
ORDER BY updated_at DESC, id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []core.SwarmInfo
	for rows.Next() {
		var swarm core.SwarmInfo
		var status string
		var createdNS, updatedNS int64
		if err := rows.Scan(&swarm.ID, &swarm.Title, &swarm.WorkDir, &swarm.OwnerID, &status, &createdNS, &updatedNS); err != nil {
			return nil, err
		}
		swarm.Status = core.SwarmStatus(status)
		swarm.CreatedAt = nanoToUTC(createdNS)
		swarm.UpdatedAt = nanoToUTC(updatedNS)
		out = append(out, swarm)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// SaveAgent 幂等写入或更新指定蜂群下的 AgentInfo（完整保留 ContextFootprint 指针语义）。
func (s *SQLiteStore) SaveAgent(ctx context.Context, agent core.AgentInfo) error {
	agent.SwarmID = strings.TrimSpace(agent.SwarmID)
	if agent.SwarmID == "" {
		return fmt.Errorf("%w: agent.swarm_id 不能为空", core.ErrInvalidArgument)
	}
	agent.Name = strings.TrimSpace(agent.Name)
	if agent.Name == "" {
		return fmt.Errorf("%w: agent.name 不能为空", core.ErrInvalidArgument)
	}
	if agent.Role != "" && !agent.Role.Valid() {
		return fmt.Errorf("%w: 非法 agent.role %q", core.ErrInvalidArgument, agent.Role)
	}
	if agent.State != "" && !agent.State.Valid() {
		return fmt.Errorf("%w: 非法 agent.state %q", core.ErrInvalidArgument, agent.State)
	}
	if agent.Workspace != "" && !agent.Workspace.Valid() {
		return fmt.Errorf("%w: 非法 agent.workspace %q", core.ErrInvalidArgument, agent.Workspace)
	}
	if agent.ForkMode != "" && !agent.ForkMode.Valid() {
		return fmt.Errorf("%w: 非法 agent.fork_mode %q", core.ErrInvalidArgument, agent.ForkMode)
	}

	now := time.Now().UTC()
	if agent.UpdatedAt.IsZero() {
		agent.UpdatedAt = now
	} else {
		agent.UpdatedAt = agent.UpdatedAt.UTC()
	}

	return s.proj.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		createdNS, err := resolveEntityCreatedAt(ctx, tx, "SELECT created_at FROM vnext_agents WHERE swarm_id = ? AND name = ?", agent.CreatedAt, now, agent.SwarmID, agent.Name)
		if err != nil {
			return err
		}
		agent.CreatedAt = nanoToUTC(createdNS)

		raw, err := json.Marshal(agent)
		if err != nil {
			return fmt.Errorf("序列化 AgentInfo 失败: %w", err)
		}
		_, err = tx.Exec(ctx, `
INSERT INTO vnext_agents (swarm_id, name, id, role, state, owner_id, data_json, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(swarm_id, name) DO UPDATE SET
	id = excluded.id,
	role = excluded.role,
	state = excluded.state,
	owner_id = excluded.owner_id,
	data_json = excluded.data_json,
	created_at = excluded.created_at,
	updated_at = excluded.updated_at`,
			agent.SwarmID, agent.Name, agent.ID, string(agent.Role), string(agent.State),
			agent.OwnerID, string(raw), createdNS, agent.UpdatedAt.UnixNano(),
		)
		return err
	})
}

// GetAgent 按 (swarmID, name) 读取 AgentInfo，不存在时返回 core.ErrNotFound。
func (s *SQLiteStore) GetAgent(ctx context.Context, swarmID, name string) (core.AgentInfo, error) {
	swarmID = strings.TrimSpace(swarmID)
	name = strings.TrimSpace(name)
	if swarmID == "" || name == "" {
		return core.AgentInfo{}, fmt.Errorf("%w: swarm_id 与 agent name 均不能为空", core.ErrInvalidArgument)
	}

	var raw string
	found, err := s.queryOne(ctx,
		"SELECT data_json FROM vnext_agents WHERE swarm_id = ? AND name = ?",
		[]any{swarmID, name},
		func(rows *sql.Rows) error {
			return rows.Scan(&raw)
		},
	)
	if err != nil {
		return core.AgentInfo{}, err
	}
	if !found {
		return core.AgentInfo{}, fmt.Errorf("%w: agent %s/%s", core.ErrNotFound, swarmID, name)
	}

	var agent core.AgentInfo
	if err := json.Unmarshal([]byte(raw), &agent); err != nil {
		return core.AgentInfo{}, fmt.Errorf("反序列化 AgentInfo 失败 (%s/%s): %w", swarmID, name, err)
	}
	return agent, nil
}

// ListAgents 返回指定蜂群下的全部 AgentInfo（按创建时间升序）。
func (s *SQLiteStore) ListAgents(ctx context.Context, swarmID string) ([]core.AgentInfo, error) {
	swarmID = strings.TrimSpace(swarmID)
	if swarmID == "" {
		return nil, fmt.Errorf("%w: swarm_id 不能为空", core.ErrInvalidArgument)
	}

	rows, err := s.proj.Query(ctx,
		"SELECT data_json FROM vnext_agents WHERE swarm_id = ? ORDER BY created_at ASC, name ASC",
		swarmID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []core.AgentInfo
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var agent core.AgentInfo
		if err := json.Unmarshal([]byte(raw), &agent); err != nil {
			return nil, fmt.Errorf("反序列化 AgentInfo 失败: %w", err)
		}
		out = append(out, agent)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// SaveDebate 幂等写入或更新异步盲评/辩论任务状态。
func (s *SQLiteStore) SaveDebate(ctx context.Context, debate core.Debate) error {
	debate.ID = strings.TrimSpace(debate.ID)
	if debate.ID == "" {
		return fmt.Errorf("%w: debate.id 不能为空", core.ErrInvalidArgument)
	}
	debate.SwarmID = strings.TrimSpace(debate.SwarmID)
	if debate.SwarmID == "" {
		return fmt.Errorf("%w: debate.swarm_id 不能为空", core.ErrInvalidArgument)
	}
	if debate.Status != "" && !debate.Status.Valid() {
		return fmt.Errorf("%w: 非法 debate.status %q", core.ErrInvalidArgument, debate.Status)
	}

	now := time.Now().UTC()
	if debate.UpdatedAt.IsZero() {
		debate.UpdatedAt = now
	} else {
		debate.UpdatedAt = debate.UpdatedAt.UTC()
	}

	return s.proj.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		createdNS, err := resolveEntityCreatedAt(ctx, tx, "SELECT created_at FROM vnext_debates WHERE id = ?", debate.CreatedAt, now, debate.ID)
		if err != nil {
			return err
		}
		debate.CreatedAt = nanoToUTC(createdNS)

		raw, err := json.Marshal(debate)
		if err != nil {
			return fmt.Errorf("序列化 Debate 失败: %w", err)
		}
		_, err = tx.Exec(ctx, `
INSERT INTO vnext_debates (id, swarm_id, owner_id, status, data_json, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
	swarm_id = excluded.swarm_id,
	owner_id = excluded.owner_id,
	status = excluded.status,
	data_json = excluded.data_json,
	created_at = excluded.created_at,
	updated_at = excluded.updated_at`,
			debate.ID, debate.SwarmID, debate.OwnerID, string(debate.Status),
			string(raw), createdNS, debate.UpdatedAt.UnixNano(),
		)
		return err
	})
}

// GetDebate 按 debateID 读取 Debate，不存在时返回 core.ErrNotFound。
func (s *SQLiteStore) GetDebate(ctx context.Context, debateID string) (core.Debate, error) {
	debateID = strings.TrimSpace(debateID)
	if debateID == "" {
		return core.Debate{}, fmt.Errorf("%w: debate_id 不能为空", core.ErrInvalidArgument)
	}

	var raw string
	found, err := s.queryOne(ctx,
		"SELECT data_json FROM vnext_debates WHERE id = ?",
		[]any{debateID},
		func(rows *sql.Rows) error {
			return rows.Scan(&raw)
		},
	)
	if err != nil {
		return core.Debate{}, err
	}
	if !found {
		return core.Debate{}, fmt.Errorf("%w: debate %s", core.ErrNotFound, debateID)
	}

	var debate core.Debate
	if err := json.Unmarshal([]byte(raw), &debate); err != nil {
		return core.Debate{}, fmt.Errorf("反序列化 Debate 失败 (%s): %w", debateID, err)
	}
	return debate, nil
}

// ListDebates 返回指定蜂群下的全部 Debate（按创建时间倒序）。
func (s *SQLiteStore) ListDebates(ctx context.Context, swarmID string) ([]core.Debate, error) {
	swarmID = strings.TrimSpace(swarmID)
	if swarmID == "" {
		return nil, fmt.Errorf("%w: swarm_id 不能为空", core.ErrInvalidArgument)
	}

	rows, err := s.proj.Query(ctx,
		"SELECT data_json FROM vnext_debates WHERE swarm_id = ? ORDER BY created_at DESC, id ASC",
		swarmID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []core.Debate
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var debate core.Debate
		if err := json.Unmarshal([]byte(raw), &debate); err != nil {
			return nil, fmt.Errorf("反序列化 Debate 失败: %w", err)
		}
		out = append(out, debate)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func resolveEntityCreatedAt(ctx context.Context, tx *localstore.ProjectionTx, query string, provided, fallback time.Time, args ...any) (int64, error) {
	if !provided.IsZero() {
		return provided.UTC().UnixNano(), nil
	}
	var existing int64
	err := tx.QueryRow(ctx, query, args...).Scan(&existing)
	if err == nil && existing > 0 {
		return existing, nil
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	return fallback.UTC().UnixNano(), nil
}
