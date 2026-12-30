// NERV vNext 纯 HTTP/JSON + SSE 契约类型定义。
// 与 Go 后端 vnext/core/types.go、vnext/core/collab.go、vnext/core/interfaces.go、
// vnext/api/server.go、vnext/api/collab.go、vnext/api/sse.go 逐字段对齐。

// ---------- 核心领域枚举 ----------

export type AgentState = "working" | "waiting" | "stopped" | "killed";

export type AgentRole = "coordinator" | "worker" | "verifier" | "arbiter";

export type ForkMode = "native_session" | "ground_truth_handoff";

export type WorkspaceMode = "worktree" | "inherit";

export type HealthBadge = "FRESH" | "WARM" | "AGING" | "STALE";

export type UsageCoverage = "full" | "partial" | "none";

export type SwarmStatus = "active" | "stopped";

export type DebateStatus = "running" | "done" | "failed" | "timed_out";

export type ArbiterDecision =
  | "continue"
  | "nudge"
  | "replace_with_ground_truth"
  | "escalate_human";

export type ReplaceBase = "snapshot" | "base_commit";

export type AuthorType = "human" | "agent";

export type RoomMode = "open" | "blind";

export type RoomStatus = "open" | "closed";

export type ForumThreadStatus = "open" | "pinned" | "resolved";

export type ForumCategory = "discussion" | "proposal" | "adr" | "pitfall" | "question";

export type BusEventKind = "message" | "agent_state" | "debate" | "arbiter" | "room" | "forum";

export type SSEEventKind = BusEventKind | "snapshot";

// ---------- 核心领域实体 ----------

export interface ContextFootprint {
  readonly owned_scope?: string;
  readonly touched_paths?: readonly string[];
  readonly active_channels?: readonly string[];
  readonly age_turns: number;
  readonly error_streak: number;
  readonly last_error_fingerprint?: string;
  readonly last_progress_at?: string;
  readonly compact_count?: number;
  readonly fill_ratio?: number;
  readonly badge: HealthBadge;
}

export interface UsageSummary {
  readonly turns: number;
  readonly usage_reported_turns: number;
  readonly billable_input_tokens: number;
  readonly billable_output_tokens: number;
  readonly cache_read_tokens: number;
  readonly cache_write_tokens: number;
  readonly known_cost_usd: number;
  readonly cost_known_turns: number;
  readonly cost_unknown_turns: number;
  readonly total_duration_ms: number;
  readonly avg_duration_ms: number;
  readonly usage_coverage: UsageCoverage;
}

export interface SwarmInfo {
  readonly id: string;
  readonly title?: string;
  readonly work_dir: string;
  readonly owner_id: string;
  readonly status: SwarmStatus;
  readonly created_at: string;
  readonly updated_at: string;
}

export interface SwarmSummary {
  readonly id: string;
  readonly title?: string;
  readonly work_dir: string;
  readonly project_id: string;
  readonly owner_id: string;
  readonly status: SwarmStatus;
  readonly head: number;
  readonly agent_count: number;
  readonly active_agents: number;
  readonly working_agents: number;
  readonly waiting_agents: number;
  readonly pending_escalations: number;
  readonly debate_count: number;
  readonly usage?: UsageSummary;
  readonly created_at: string;
  readonly updated_at: string;
}

export interface AgentInfo {
  readonly id: string;
  readonly swarm_id: string;
  readonly name: string;
  readonly role: AgentRole;
  readonly state: AgentState;
  readonly parent_name?: string;
  readonly depth: number;
  readonly owner_id: string;
  readonly node_id?: string;
  readonly harness: string;
  readonly model?: string;
  readonly effort?: string;
  readonly workspace: WorkspaceMode;
  readonly work_dir: string;
  readonly worktree_branch?: string;
  readonly session_id?: string;
  readonly holder_uds?: string;
  readonly fork_from?: string;
  readonly fork_mode?: ForkMode;
  readonly brief?: string;
  readonly footprint?: ContextFootprint;
  readonly usage?: UsageSummary;
  readonly last_seq?: number;
  readonly created_at: string;
  readonly updated_at: string;
}

export interface WorktreeDiff {
  readonly changed_files?: readonly string[];
  readonly insertions: number;
  readonly deletions: number;
  readonly dirty: boolean;
}

export interface AgentView extends AgentInfo {
  readonly worktree_diff?: WorktreeDiff;
  readonly worktree_diff_error?: string;
}

export interface Message {
  readonly seq: number;
  readonly swarm_id: string;
  readonly channel?: string;
  readonly sender_name: string;
  readonly actor_id: string;
  readonly owner_id: string;
  readonly mentions?: readonly string[];
  readonly text: string;
  readonly summary?: string;
  readonly spilled_uri?: string;
  readonly links?: readonly string[];
  readonly refs?: readonly string[];
  readonly done?: boolean;
  readonly memory_note?: string;
  readonly created_at: string;
}

export interface ArtifactMeta {
  readonly sha256: string;
  readonly uri: string;
  readonly swarm_id?: string;
  readonly owner_id?: string;
  readonly content_type?: string;
  readonly filename?: string;
  readonly size: number;
  readonly created_at: string;
}

export interface ArtifactPayload {
  readonly sha256: string;
  readonly uri: string;
  readonly content_type: string;
  readonly filename?: string;
  readonly size: number;
  readonly encoding: "utf-8" | "base64";
  readonly content: string;
  readonly text?: string;
  readonly base64?: string;
  readonly bytes: Uint8Array;
}

export interface MemoryEntry {
  readonly id: string;
  readonly uri?: string;
  readonly project_id: string;
  readonly swarm_id?: string;
  readonly owner_id?: string;
  readonly author?: string;
  readonly note: string;
  readonly source_refs?: readonly string[];
  readonly created_at: string;
}

export interface DebateParticipant {
  readonly name: string;
  readonly harness?: string;
  readonly model?: string;
  readonly effort?: string;
  readonly node_id?: string;
  readonly round?: number;
  readonly position?: string;
  readonly artifact_uri?: string;
  readonly duration_ms?: number;
  readonly submitted_at?: string;
  readonly error?: string;
}

export interface Debate {
  readonly id: string;
  readonly swarm_id: string;
  readonly owner_id: string;
  readonly topic: string;
  readonly channel: string;
  readonly blind: boolean;
  readonly rounds: number;
  readonly context_refs?: readonly string[];
  readonly participants: readonly DebateParticipant[];
  readonly status: DebateStatus;
  readonly summary?: string;
  readonly result_uri?: string;
  readonly created_at: string;
  readonly updated_at: string;
  readonly completed_at?: string;
}

export interface ArbiterVerdict {
  readonly decision: ArbiterDecision;
  readonly reason: string;
  readonly replace_base?: ReplaceBase;
  readonly nudge_text?: string;
  readonly ground_truth_brief?: string;
  readonly human_question?: string;
  readonly issued_at?: string;
}

export interface ArbiterRecord {
  readonly id: string;
  readonly swarm_id: string;
  readonly slice_id?: string;
  readonly target_agent: string;
  readonly arbiter_name?: string;
  readonly arbiter_harness?: string;
  readonly trigger_layer?: string;
  readonly trigger_kind?: string;
  readonly trigger_reason?: string;
  readonly decision?: ArbiterDecision;
  readonly reason?: string;
  readonly replace_base?: ReplaceBase;
  readonly snapshot_commit?: string;
  readonly snapshot_artifact?: string;
  readonly replacement_agent?: string;
  readonly replacement_branch?: string;
  readonly escalated_to?: string;
  readonly duration_ms?: number;
  readonly error?: string;
  readonly created_at: string;
}

export interface ArbiterEscalation {
  readonly id: string;
  readonly swarm_id: string;
  readonly slice_id?: string;
  readonly target_agent: string;
  readonly escalated_to?: string;
  readonly question: string;
  readonly reason?: string;
  readonly artifact_refs?: readonly string[];
  readonly resolved: boolean;
  readonly resolved_at?: string;
  readonly created_at: string;
}

export interface ArbiterEventPayload {
  readonly record_id?: string;
  readonly target_agent?: string;
  readonly arbiter_name?: string;
  readonly decision?: ArbiterDecision;
  readonly reason?: string;
  readonly replace_base?: ReplaceBase;
  readonly snapshot_artifact?: string;
  readonly replacement_agent?: string;
}

export interface HarnessCapability {
  readonly name: string;
  readonly available: boolean;
  readonly unavailable_reason?: string;
  readonly binary?: string;
  readonly version?: string;
  readonly models?: readonly string[];
  readonly native_fork: boolean;
  readonly native_steer: boolean;
}

export interface PoolNode {
  readonly node_id: string;
  readonly name?: string;
  readonly local: boolean;
  readonly online: boolean;
  readonly os?: string;
  readonly arch?: string;
  readonly harnesses?: readonly HarnessCapability[];
  readonly active_agents: number;
  readonly max_agents?: number;
  readonly last_seen_at?: string;
}

export interface Room {
  readonly id: string;
  readonly swarm_id: string;
  readonly owner_id?: string;
  readonly topic: string;
  readonly mode: RoomMode;
  readonly status: RoomStatus;
  readonly created_by?: string;
  readonly author_type?: AuthorType;
  readonly debate_id?: string;
  readonly summary?: string;
  readonly result_uri?: string;
  readonly message_count: number;
  readonly created_at: string;
  readonly updated_at: string;
  readonly closed_at?: string;
}

export interface RoomMessage {
  readonly id: string;
  readonly room_id: string;
  readonly swarm_id: string;
  readonly seq: number;
  readonly author: string;
  readonly author_type?: AuthorType;
  readonly harness?: string;
  readonly model?: string;
  readonly round?: number;
  readonly body: string;
  readonly artifact_uri?: string;
  readonly refs?: readonly string[];
  readonly mentions?: readonly string[];
  readonly reply_to_seq?: number;
  readonly created_at: string;
}

export interface ForumThread {
  readonly id: string;
  readonly project_id: string;
  readonly swarm_id?: string;
  readonly owner_id?: string;
  readonly category: ForumCategory | string;
  readonly title: string;
  readonly body: string;
  readonly artifact_uri?: string;
  readonly author: string;
  readonly author_type?: AuthorType;
  readonly status: ForumThreadStatus;
  readonly tags?: readonly string[];
  readonly refs?: readonly string[];
  readonly reply_count: number;
  readonly created_at: string;
  readonly updated_at: string;
}

export interface ForumReply {
  readonly id: string;
  readonly thread_id: string;
  readonly seq: number;
  readonly author: string;
  readonly author_type?: AuthorType;
  readonly body: string;
  readonly artifact_uri?: string;
  readonly refs?: readonly string[];
  readonly mentions?: readonly string[];
  readonly created_at: string;
}

// ---------- REST API 请求与响应 ----------

export interface ErrorResponse {
  readonly code: string;
  readonly error: string;
}

export interface HealthzResponse {
  readonly ok: boolean;
  readonly time: string;
  readonly node_id?: string;
  readonly version?: string;
}

export interface StatusResponse {
  readonly node_id?: string;
  readonly version?: string;
  readonly nodes: readonly PoolNode[];
  readonly swarms: readonly SwarmSummary[];
  readonly active_swarms: number;
  readonly total_swarms: number;
  readonly updated_at: string;
}

export interface ListSwarmsParams {
  readonly status?: SwarmStatus;
  readonly include?: "agents";
  readonly includeAgents?: boolean;
}

export interface ListSwarmsResponse {
  readonly swarms: readonly SwarmSummary[];
  readonly agents?: readonly AgentInfo[];
}

export interface StartSwarmRequest {
  readonly title?: string;
  readonly work_dir?: string;
}

export interface SwarmResponse {
  readonly swarm: SwarmInfo;
}

export interface GetSwarmParams {
  readonly include_resolved?: boolean;
}

export interface SwarmDetailResponse {
  readonly swarm: SwarmInfo;
  readonly agents: readonly AgentView[];
  readonly debates: readonly Debate[];
  readonly rooms: readonly Room[];
  readonly arbiter_records: readonly ArbiterRecord[];
  readonly escalations: readonly ArbiterEscalation[];
  readonly usage?: UsageSummary;
  readonly head: number;
}

export interface GetMessagesParams {
  readonly since?: number;
  readonly seqs?: readonly number[];
  readonly tail?: number;
  readonly channel?: string;
  readonly limit?: number;
}

export interface MessagesResponse {
  readonly messages: readonly Message[];
  readonly head: number;
  readonly truncated: boolean;
}

export interface ChatRequest {
  readonly text: string;
  readonly refs?: readonly string[];
  readonly resolve_escalation_ids?: readonly string[];
}

export interface ChatResponse {
  readonly message: Message;
  readonly head: number;
}

export interface ResolveEscalationResponse {
  readonly swarm_id: string;
  readonly escalation_id: string;
  readonly resolved_count: number;
  readonly escalation: ArbiterEscalation;
}

export interface GetAgentDiffParams {
  readonly base?: string;
  readonly file?: string;
  readonly max_bytes?: number;
}

export interface AgentDiffResponse {
  readonly base_commit: string;
  readonly file: string;
  readonly patch: string;
  readonly truncated: boolean;
  readonly dirty: boolean;
}

export interface SearchMemoryParams {
  readonly project_id?: string;
  readonly q?: string;
  readonly limit?: number;
}

export interface MemorySearchResponse {
  readonly project_id: string;
  readonly query?: string;
  readonly entries: readonly MemoryEntry[];
}

export interface ListRoomsParams {
  readonly swarm_id?: string;
}

export interface ListRoomsResponse {
  readonly rooms: readonly Room[];
}

export interface CreateRoomRequest {
  readonly swarm_id: string;
  readonly topic: string;
  readonly mode?: RoomMode;
  readonly author?: string;
  readonly author_type?: AuthorType;
  readonly participants?: readonly string[];
  readonly rounds?: number;
  readonly context_refs?: readonly string[];
  readonly refs?: readonly string[];
}

export interface RoomResponse {
  readonly room: Room;
}

export interface GetRoomParams {
  readonly since?: number;
  readonly limit?: number;
}

export interface RoomDetailResponse {
  readonly room: Room;
  readonly messages: readonly RoomMessage[];
  readonly head: number;
  readonly debate?: Debate;
}

export interface PostRoomMessageRequest {
  readonly text: string;
  readonly author?: string;
  readonly author_type?: AuthorType;
  readonly reply_to_seq?: number;
  readonly refs?: readonly string[];
}

export interface PostRoomMessageResponse {
  readonly message: RoomMessage;
  readonly head: number;
}

export interface CloseRoomRequest {
  readonly summary?: string;
}

export interface ListForumThreadsParams {
  readonly project_id?: string;
  readonly q?: string;
  readonly category?: ForumCategory | string;
  readonly status?: ForumThreadStatus;
  readonly limit?: number;
}

export interface ListForumThreadsResponse {
  readonly project_id: string;
  readonly threads: readonly ForumThread[];
}

export interface CreateForumThreadRequest {
  readonly project_id?: string;
  readonly swarm_id?: string;
  readonly category?: ForumCategory | string;
  readonly title: string;
  readonly body: string;
  readonly author?: string;
  readonly author_type?: AuthorType;
  readonly tags?: readonly string[];
  readonly refs?: readonly string[];
}

export interface ForumThreadResponse {
  readonly thread: ForumThread;
}

export interface GetForumThreadParams {
  readonly since?: number;
  readonly limit?: number;
}

export interface ForumThreadDetailResponse {
  readonly thread: ForumThread;
  readonly replies: readonly ForumReply[];
  readonly head: number;
}

export interface PostForumReplyRequest {
  readonly text: string;
  readonly author?: string;
  readonly author_type?: AuthorType;
  readonly refs?: readonly string[];
}

export interface PostForumReplyResponse {
  readonly reply: ForumReply;
  readonly head: number;
}

export interface UpdateForumThreadRequest {
  readonly status: ForumThreadStatus;
}

// ---------- SSE 实时事件 ----------

export interface BusEvent {
  readonly kind: BusEventKind;
  readonly swarm_id: string;
  readonly seq?: number;
  readonly channel?: string;
  readonly sender?: string;
  readonly mentions?: readonly string[];
  readonly message?: Message;
  readonly agent?: AgentInfo;
  readonly debate?: Debate;
  readonly arbiter?: ArbiterEventPayload;
  readonly room?: Room;
  readonly room_message?: RoomMessage;
  readonly forum_thread?: ForumThread;
  readonly forum_reply?: ForumReply;
  readonly published_at: string;
}

export interface SSESnapshotPayload {
  readonly swarm_id: string;
  readonly agents: readonly AgentInfo[];
  readonly debates: readonly Debate[];
  readonly rooms: readonly Room[];
  readonly head: number;
}

export type NervSSEEvent =
  | { readonly event: "message"; readonly id?: string; readonly data: BusEvent }
  | { readonly event: "agent_state"; readonly id?: string; readonly data: BusEvent }
  | { readonly event: "debate"; readonly id?: string; readonly data: BusEvent }
  | { readonly event: "arbiter"; readonly id?: string; readonly data: BusEvent }
  | { readonly event: "room"; readonly id?: string; readonly data: BusEvent }
  | { readonly event: "forum"; readonly id?: string; readonly data: BusEvent }
  | { readonly event: "snapshot"; readonly id?: string; readonly data: SSESnapshotPayload };
