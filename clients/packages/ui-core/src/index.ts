export {
  decodeDmChannel,
  encodeDmChannel,
  formatChannelLabel,
  isDmChannel,
  peerFromDmChannel,
} from "./dm";

export {
  formatBytes,
  formatClockTime,
  formatDigestGroups,
  formatDurationMs,
  formatId,
  formatPercent,
  formatRelativeTime,
  formatWorktreeDiff,
  timestampToMs,
  type TimestampInput,
} from "./format";

export {
  isAllowedMarkdownHref,
  isNervRefHref,
  parseMarkdownInlines,
  parseSafeMarkdown,
  splitHighlightSegments,
  stripTrailingRefPunctuation,
  type MarkdownHrefOptions,
  type MdBlock,
  type MdInline,
} from "./markdown";

export {
  deriveProjectNameFromWorkDir,
  resolveAgentDisplayName,
  resolveProjectNameForSwarm,
  resolveSwarmDisplayName,
  resolveSwarmSubtitle,
  type SwarmNameLookupState,
} from "./naming";

export {
  extractSeqFromRefUri,
  parsePositiveSeq,
  resolveRefRoute,
  type RefRouteKind,
  type ResolvedRefRoute,
} from "./refs";

export {
  AGENT_ROLE_LABELS,
  AGENT_STATE_SEMANTICS,
  API_ERROR_CODE_MESSAGES,
  ARBITER_DECISION_SEMANTICS,
  DEBATE_STATUS_SEMANTICS,
  describeAgentRole,
  describeAgentState,
  describeApiErrorCode,
  describeArbiterDecision,
  describeDebateStatus,
  describeForumCategory,
  describeForumThreadStatus,
  describeHealthBadge,
  describeRoomMode,
  describeRoomStatus,
  describeSwarmSummary,
  FORUM_CATEGORY_SEMANTICS,
  FORUM_THREAD_STATUS_SEMANTICS,
  HEALTH_BADGE_SEMANTICS,
  ROOM_MODE_SEMANTICS,
  ROOM_STATUS_SEMANTICS,
  SWARM_STATUS_SEMANTICS,
  type SemanticBadge,
  type SemanticTone,
} from "./semantics";

export {
  applyMessagesPage,
  applySSEEvent,
  applyStatusSnapshot,
  applySwarmDetail,
  applySwarmsList,
  createInitialConsoleState,
  createStore,
  mergeMessages,
  type ConnectionHealth,
  type ConsoleState,
  type InitialConsoleOptions,
  type Store,
  type ThemeMode,
} from "./store";

export {
  buildClusterTopologyFromState,
  buildClusterTopologyGraph,
  buildSwarmAgentGraph,
  type ClusterTopologyEdge,
  type ClusterTopologyEdgeKind,
  type ClusterTopologyGraph,
  type ClusterTopologyGraphOptions,
  type ClusterTopologyGraphStats,
  type ClusterTopologyInput,
  type ClusterTopologyNode,
  type ClusterTopologyNodeType,
  type GraphCluster,
  type GraphViewBox,
  type SwarmAgentEdge,
  type SwarmAgentEdgeKind,
  type SwarmAgentGraph,
  type SwarmAgentGraphOptions,
  type SwarmAgentGraphStats,
  type SwarmAgentNode,
  type SwarmAgentNodeType,
  type SwarmAgentLayoutMode,
  type SwarmMicroDot,
} from "./topology-graph";
