// Package delivery 实现 M4（runtime-mcp）双谓词投递状态机、swarm_park、60s draft_wait、
// DeliveryFrame 权威分级、HandoffSnapshot 交接与 ExplainAgent 白盒诊断。
package delivery

import (
	"fmt"
	"sort"
	"strings"

	"github.com/nerv-project/nerv/internal/platform/localstore"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
)

const runtimeStoreScope = "runtime"

// DeliveryStage 表示四级消费覆盖阶段（Doc 02 §4.4）。
type DeliveryStage string

const (
	StageOffered              DeliveryStage = "offered"
	StageDriverAccepted       DeliveryStage = "driver_accepted"
	StageAcknowledgedCoverage DeliveryStage = "acknowledged_coverage"
	StageDiscardedByAuthority DeliveryStage = "discarded_by_authority"
)

// Migrations 返回 M4 runtime 独占表的 Schema 迁移列表，供 internal/app 传入 localstore.OpenLocalState。
func Migrations() []localstore.Migration {
	return []localstore.Migration{
		{
			Scope:   runtimeStoreScope,
			Version: 1,
			SQL: `
CREATE TABLE IF NOT EXISTS runtime_agents (
	agent_id TEXT PRIMARY KEY,
	swarm_id TEXT NOT NULL,
	owner_id TEXT NOT NULL,
	node_id TEXT NOT NULL,
	instance_id TEXT NOT NULL,
	run_epoch INTEGER NOT NULL,
	conn_epoch INTEGER NOT NULL,
	control_rev INTEGER NOT NULL,
	driver_name TEXT NOT NULL,
	ownership INTEGER NOT NULL,
	trust_tier INTEGER NOT NULL,
	mcp_role INTEGER NOT NULL,
	role TEXT NOT NULL,
	prompt_mode INTEGER NOT NULL,
	baseline_rev INTEGER NOT NULL,
	runtime_state INTEGER NOT NULL,
	turn_open INTEGER NOT NULL,
	current_turn_id TEXT NOT NULL DEFAULT '',
	last_closed_turn_id TEXT NOT NULL DEFAULT '',
	quiesce_state INTEGER NOT NULL,
	blocked_kind INTEGER NOT NULL,
	blocked_reason TEXT NOT NULL DEFAULT '',
	wait_generation INTEGER NOT NULL DEFAULT 0,
	last_turn_close_reason INTEGER NOT NULL DEFAULT 0,
	active_delivery_id TEXT NOT NULL DEFAULT '',
	redelivery_count INTEGER NOT NULL DEFAULT 0,
	holder_version TEXT NOT NULL DEFAULT '',
	holder_draining INTEGER NOT NULL DEFAULT 0,
	holder_uds TEXT NOT NULL DEFAULT '',
	pgid INTEGER NOT NULL DEFAULT 0,
	live_child_pids_json BLOB,
	last_driver_offset INTEGER NOT NULL DEFAULT 0,
	agent_pb BLOB NOT NULL,
	handle_json BLOB NOT NULL,
	watches_json BLOB,
	mcp_endpoint_path TEXT NOT NULL DEFAULT '',
	tools_list_sha256 TEXT NOT NULL DEFAULT '',
	updated_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS runtime_idx_agents_instance
	ON runtime_agents (instance_id, run_epoch);

CREATE TABLE IF NOT EXISTS runtime_inbox (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	agent_id TEXT NOT NULL,
	scope_ref TEXT NOT NULL,
	seq INTEGER NOT NULL,
	event_uri TEXT NOT NULL DEFAULT '',
	delivery_id TEXT NOT NULL DEFAULT '',
	stage TEXT NOT NULL,
	staged_ack_turn TEXT NOT NULL DEFAULT '',
	is_control INTEGER NOT NULL DEFAULT 0,
	mentions_agent INTEGER NOT NULL DEFAULT 0,
	frame_pb BLOB NOT NULL,
	created_at INTEGER NOT NULL,
	updated_at INTEGER NOT NULL,
	UNIQUE (agent_id, scope_ref, seq)
);

CREATE INDEX IF NOT EXISTS runtime_idx_inbox_pending
	ON runtime_inbox (agent_id, stage, id);

CREATE TABLE IF NOT EXISTS runtime_cursors (
	agent_id TEXT NOT NULL,
	scope_ref TEXT NOT NULL,
	last_offered_seq INTEGER NOT NULL DEFAULT 0,
	last_driver_accepted_seq INTEGER NOT NULL DEFAULT 0,
	last_acked_seq INTEGER NOT NULL DEFAULT 0,
	offered_seqs TEXT NOT NULL DEFAULT '',
	driver_accepted_seqs TEXT NOT NULL DEFAULT '',
	acknowledged_seqs TEXT NOT NULL DEFAULT '',
	discarded_seqs TEXT NOT NULL DEFAULT '',
	updated_at INTEGER NOT NULL,
	PRIMARY KEY (agent_id, scope_ref)
);

CREATE TABLE IF NOT EXISTS runtime_op_results (
	op_key TEXT PRIMARY KEY,
	agent_id TEXT NOT NULL,
	op_kind TEXT NOT NULL,
	delivery_id TEXT NOT NULL DEFAULT '',
	status INTEGER NOT NULL,
	result_pb BLOB NOT NULL,
	updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS runtime_wake_intents (
	delivery_id TEXT PRIMARY KEY,
	agent_id TEXT NOT NULL,
	instance_id TEXT NOT NULL,
	run_epoch INTEGER NOT NULL,
	wait_generation INTEGER NOT NULL,
	op_key_pb BLOB NOT NULL,
	status TEXT NOT NULL,
	created_at INTEGER NOT NULL,
	updated_at INTEGER NOT NULL,
	UNIQUE (agent_id, instance_id, run_epoch, wait_generation)
);

CREATE TABLE IF NOT EXISTS runtime_pending_requests (
	request_id TEXT PRIMARY KEY,
	agent_id TEXT NOT NULL,
	card_id TEXT NOT NULL DEFAULT '',
	kind INTEGER NOT NULL,
	request_key_pb BLOB NOT NULL,
	summary TEXT NOT NULL,
	local_only INTEGER NOT NULL DEFAULT 0,
	created_at INTEGER NOT NULL,
	expires_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS runtime_tool_calls (
	call_key TEXT PRIMARY KEY,
	op_id TEXT NOT NULL,
	args_digest BLOB NOT NULL,
	created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS runtime_trigger_fires (
	fire_key TEXT PRIMARY KEY,
	derived_op_id TEXT NOT NULL,
	result_pb BLOB NOT NULL,
	created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS runtime_card_results (
	card_id TEXT NOT NULL,
	card_rev INTEGER NOT NULL,
	event_pb BLOB NOT NULL,
	reported INTEGER NOT NULL DEFAULT 0,
	updated_at INTEGER NOT NULL,
	PRIMARY KEY (card_id, card_rev)
);
`,
		},
		{
			Scope:   runtimeStoreScope,
			Version: 2,
			SQL: `
ALTER TABLE runtime_agents ADD COLUMN work_dir TEXT NOT NULL DEFAULT '';
ALTER TABLE runtime_agents ADD COLUMN permission_mode INTEGER NOT NULL DEFAULT 0;
ALTER TABLE runtime_agents ADD COLUMN effort TEXT NOT NULL DEFAULT '';
`,
		},
		{
			Scope:   runtimeStoreScope,
			Version: 3,
			SQL: `
CREATE TABLE IF NOT EXISTS runtime_agent_activities (
	agent_id TEXT NOT NULL,
	activity_seq INTEGER NOT NULL,
	turn_id TEXT NOT NULL DEFAULT '',
	kind INTEGER NOT NULL,
	title TEXT NOT NULL DEFAULT '',
	summary TEXT NOT NULL DEFAULT '',
	detail TEXT NOT NULL DEFAULT '',
	status TEXT NOT NULL DEFAULT '',
	source_ref TEXT NOT NULL DEFAULT '',
	created_at_unix_ns INTEGER NOT NULL,
	PRIMARY KEY (agent_id, activity_seq)
);

CREATE INDEX IF NOT EXISTS runtime_idx_activities_agent_turn
	ON runtime_agent_activities (agent_id, turn_id, activity_seq);
`,
		},
		{
			Scope:   runtimeStoreScope,
			Version: 4,
			SQL: `
ALTER TABLE runtime_cursors ADD COLUMN read_cursor_seq INTEGER NOT NULL DEFAULT 0;
UPDATE runtime_cursors SET read_cursor_seq = CASE
	WHEN last_driver_accepted_seq >= last_acked_seq THEN last_driver_accepted_seq
	ELSE last_acked_seq
END;
`,
		},
	}
}

// CanonicalOpKey 将四元组 OpKey 格式化为唯一持久化索引键。
func CanonicalOpKey(k *nervv1.OpKey) string {
	if k == nil {
		return ""
	}
	return fmt.Sprintf("%s\x1f%s\x1f%s\x1f%s", k.GetIssuer(), k.GetSubjectId(), k.GetTargetScope(), k.GetOpId())
}

// FormatSeqRanges 将离散或连续序号集合压缩为规范范围字符串（如 "1..5,8,10..12"）。
func FormatSeqRanges(seqs []uint64) string {
	if len(seqs) == 0 {
		return ""
	}
	cp := append([]uint64(nil), seqs...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })

	var parts []string
	start, prev := cp[0], cp[0]
	for _, s := range cp[1:] {
		if s == prev {
			continue
		}
		if s == prev+1 {
			prev = s
			continue
		}
		parts = append(parts, formatSingleRange(start, prev))
		start, prev = s, s
	}
	parts = append(parts, formatSingleRange(start, prev))
	return strings.Join(parts, ",")
}

func formatSingleRange(start, end uint64) string {
	if start == end {
		return fmt.Sprintf("%d", start)
	}
	return fmt.Sprintf("%d..%d", start, end)
}
