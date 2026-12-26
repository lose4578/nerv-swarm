// @nerv/sdk-ts 主入口：导出 ConnectRPC 客户端工厂、规范哈希工具、路径段 URI 解析器与 v1 契约。

export {
  createNervClients,
  createNervTransport,
  createTcbInboxClient,
  type NervClients,
  type NervTransportOptions,
} from "./client";

export {
  bytesEqual,
  bytesToHex,
  computeActionDigest,
  computeBlindCommitment,
  computeEventDigest,
  computeIntentDigest,
  genesisDigest,
  hexToBytes,
  validateEventRef,
  verifyEventChain,
} from "./digest";

export {
  expandLocalScopeRef,
  formatArtifactURI,
  formatEventRefURI,
  formatScopeRef,
  isArtifact,
  isEventRef,
  isLowerHex64,
  isScopeRef,
  isValidSegment,
  NervURIError,
  parseArtifactURI,
  parseEventRefURI,
  parseNervURI,
  parseRefURI,
  parseScopeRef,
  validateStreamKey,
  type ParsedURI,
  type URIScheme,
} from "./uri";

// 仅导出 Wave 1 v1 正式契约（v1alpha1 含 PreferenceService 不经主入口默认暴露，防 TCB 误消费）。
export * from "./gen/nerv/v1/collab_events_pb";
export * from "./gen/nerv/v1/collab_pb";
export * from "./gen/nerv/v1/diagnostic_pb";
export * from "./gen/nerv/v1/envelope_pb";
export * from "./gen/nerv/v1/federation_pb";
export * from "./gen/nerv/v1/inbox_pb";
export * from "./gen/nerv/v1/mesh_pb";
export * from "./gen/nerv/v1/policy_events_pb";
export * from "./gen/nerv/v1/stream_pb";
export * from "./gen/nerv/v1/swarm_pb";
