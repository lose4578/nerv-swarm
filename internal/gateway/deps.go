// Package gateway 实现 nerv M6（api-gateway）零存储 Headless ConnectRPC 网关的依赖契约、上下文鉴权与错误映射。
// 严格遵守架构红线：零本地存储（禁导 localstore/SQLite/NATS），零横向导入 M1–M5。
package gateway

import (
	"context"
	"errors"
	"io/fs"
	"net/http"
	"strings"

	"connectrpc.com/connect"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
)

const (
	// DefaultProtocolVersion 是 Wave 1 网关协商的默认协议版本。
	DefaultProtocolVersion = "nerv/1"

	// FeatureConsoleDirectApproval 宣告主控台已登录人类会话直批能力已开启（require_tcb_approval=false）。
	FeatureConsoleDirectApproval = "console_direct_approval"

	// HeaderRequiredFeatures 携带客户端声明的必选前向特性列表（逗号分隔）。
	HeaderRequiredFeatures = "X-Nerv-Required-Features"
	// HeaderPrincipalIssuer 携带调用主体签发权威域（开发/测试或可信代理透传）。
	HeaderPrincipalIssuer = "X-Nerv-Issuer"
	// HeaderPrincipalSubject 携带调用主体不可变 subject_id。
	HeaderPrincipalSubject = "X-Nerv-Subject"
	// HeaderPrincipalOwner 携带调用主体归属 owner_id。
	HeaderPrincipalOwner = "X-Nerv-Owner"
	// HeaderPrincipalKind 携带调用主体类型（human|agent|node|service）。
	HeaderPrincipalKind = "X-Nerv-Principal-Kind"
	// HeaderPrincipalNode 携带调用主体来源节点 ID。
	HeaderPrincipalNode = "X-Nerv-Node-Id"
	// HeaderRoute 标识前端调用来源路由（用于纵深防御阻断 TCB 页访问偏好服务）。
	HeaderRoute = "X-Nerv-Route"
)

// AuthContext 保存经网关认证中间件解析后的不可变调用上下文。
type AuthContext struct {
	Principal        *nervv1.Principal
	ViaUDS           bool
	ViaTCBListener   bool // S-04/S-05：标记是否来自独立 TCB origin 监听器
	BrowserOrigin    string
	SecFetchSite     string
	Localhost        bool
	LocalTrustOnly   bool
	ClientRoute      string
	RequiredFeatures []string // P1-14：自网关透传至后端 CanonicalEnvelope / ComputeIntentDigest 的必选特性集合
}

type authContextKey struct{}

// WithAuthContext 将认证上下文写入 context。
func WithAuthContext(ctx context.Context, ac AuthContext) context.Context {
	return context.WithValue(ctx, authContextKey{}, ac)
}

// AuthFromContext 读取当前请求的认证上下文。
func AuthFromContext(ctx context.Context) (AuthContext, bool) {
	ac, ok := ctx.Value(authContextKey{}).(AuthContext)
	return ac, ok
}

// Config 定义 M6 网关运行配置。
type Config struct {
	AuthorityID          string
	AuthorityName        string
	ProtocolVersion      string
	SupportedFeatures    []string
	LocalTrustOnly       bool
	RequireTCBApproval   bool // 默认 false（登录后主控台直批）；设为 true 时强制经独立 /tcb/confirm 二次认证
	TrustIdentityHeaders bool // 仅受控反向代理/本地测试可设为 true；生产非 LocalTrustOnly 网络入口默认 false 拒信伪造头
	AuthResolver         func(r *http.Request) (*nervv1.Principal, error)
	AllowUDSNativeReply  bool // FA-6：默认 false，仅显式 SESSION_ONLY 时放开本机 UDS 应答原生弹窗
	WebDistDir           string
	TCBDistDir           string
	WebDistFS            fs.FS    // 可选内嵌主控台只读文件系统（当 WebDistDir 为空时启用）
	TCBDistFS            fs.FS    // 可选物理隔离内嵌 TCB 只读文件系统（当 TCBDistDir 为空时启用）
	TCBOrigin            string   // S-04：独立 TCB 监听器的公开 origin（如 http://127.0.0.1:7421 或 https://tcb.example.com）
	ConsoleOrigin        string   // S-04：主控台公开 origin（供 TCB 监听器根路径重定向回主控台）
	AllowedHosts         []string // S2-P1-14：显式允许的服务端 Host 白名单（与 AllowedOrigins 独立校验）
	AllowedOrigins       []string // S-01 / S2-P1-14：显式允许的浏览器 CORS Origin 白名单（严禁反射任意 Origin）
}

// MeshBackend 定义 MeshService 注入的后端端口。
type MeshBackend interface {
	ListNodes(ctx context.Context, req *nervv1.ListNodesRequest) (*nervv1.ListNodesResponse, error)
	GetNode(ctx context.Context, req *nervv1.GetNodeRequest) (*nervv1.GetNodeResponse, error)
	ReportNodeBeacon(ctx context.Context, req *nervv1.ReportNodeBeaconRequest) (*nervv1.ReportNodeBeaconResponse, error)
	WatchNodeBeacons(ctx context.Context, req *nervv1.WatchNodeBeaconsRequest) (<-chan *nervv1.WatchNodeBeaconsResponse, error)
	UpdateNodeState(ctx context.Context, req *nervv1.UpdateNodeStateRequest) (*nervv1.UpdateNodeStateResponse, error)
	GetTopology(ctx context.Context, req *nervv1.GetTopologyRequest) (*nervv1.GetTopologyResponse, error)
}

// SwarmBackend 定义 SwarmService 注入的后端端口。
type SwarmBackend interface {
	CreateProject(ctx context.Context, req *nervv1.CreateProjectRequest) (*nervv1.CreateProjectResponse, error)
	ListProjects(ctx context.Context, req *nervv1.ListProjectsRequest) (*nervv1.ListProjectsResponse, error)
	StartSwarm(ctx context.Context, req *nervv1.StartSwarmRequest) (*nervv1.StartSwarmResponse, error)
	PromoteSession(ctx context.Context, req *nervv1.PromoteSessionRequest) (*nervv1.PromoteSessionResponse, error)
	ControlAgent(ctx context.Context, req *nervv1.ControlAgentRequest) (*nervv1.ControlAgentResponse, error)
	CancelTurn(ctx context.Context, req *nervv1.CancelTurnRequest) (*nervv1.CancelTurnResponse, error)
	EmergencyStop(ctx context.Context, req *nervv1.EmergencyStopRequest) (*nervv1.EmergencyStopResponse, error)
	GetMeshOverview(ctx context.Context, req *nervv1.GetMeshOverviewRequest) (*nervv1.GetMeshOverviewResponse, error)
	GetSwarmSnapshot(ctx context.Context, req *nervv1.GetSwarmSnapshotRequest) (*nervv1.GetSwarmSnapshotResponse, error)
	NotifySelf(ctx context.Context, req *nervv1.NotifySelfRequest) (*nervv1.NotifySelfResponse, error)
	ListAgents(ctx context.Context, viewer *nervv1.Principal, req *nervv1.ListAgentsRequest) (*nervv1.ListAgentsResponse, error)
	ListSwarms(ctx context.Context, req *nervv1.ListSwarmsRequest) (*nervv1.ListSwarmsResponse, error)
	ResumeAfterStop(ctx context.Context, req *nervv1.ResumeAfterStopRequest) (*nervv1.ResumeAfterStopResponse, error)
}

// CollabBackend 定义 CollabService 注入的后端端口。
type CollabBackend interface {
	PostMessage(ctx context.Context, req *nervv1.PostMessageRequest) (*nervv1.PostMessageResponse, error)
	ReadMessages(ctx context.Context, req *nervv1.ReadMessagesRequest) (*nervv1.ReadMessagesResponse, error)
	SendDirectMessage(ctx context.Context, req *nervv1.SendDirectMessageRequest) (*nervv1.SendDirectMessageResponse, error)
	ManageChannel(ctx context.Context, req *nervv1.ManageChannelRequest) (*nervv1.ManageChannelResponse, error)
	CreateRoom(ctx context.Context, req *nervv1.CreateRoomRequest) (*nervv1.CreateRoomResponse, error)
	ControlRoom(ctx context.Context, req *nervv1.ControlRoomRequest) (*nervv1.ControlRoomResponse, error)
	BrowseForum(ctx context.Context, req *nervv1.BrowseForumRequest) (*nervv1.BrowseForumResponse, error)
	SearchForum(ctx context.Context, req *nervv1.SearchForumRequest) (*nervv1.SearchForumResponse, error)
	ResolveRef(ctx context.Context, viewer *nervv1.Principal, req *nervv1.ResolveRefRequest) (*nervv1.ResolveRefResponse, error)
	PutArtifact(ctx context.Context, req *nervv1.PutArtifactRequest) (*nervv1.PutArtifactResponse, error)
	GetArtifact(ctx context.Context, viewer *nervv1.Principal, req *nervv1.GetArtifactRequest) (*nervv1.GetArtifactResponse, error)
	OperateLease(ctx context.Context, req *nervv1.OperateLeaseRequest) (*nervv1.OperateLeaseResponse, error)
	PublishRef(ctx context.Context, req *nervv1.PublishRefRequest) (*nervv1.PublishRefResponse, error)
	QueryTrace(ctx context.Context, viewer *nervv1.Principal, req *nervv1.QueryTraceRequest) (*nervv1.QueryTraceResponse, error)
	UpsertTrigger(ctx context.Context, req *nervv1.UpsertTriggerRequest) (*nervv1.UpsertTriggerResponse, error)
	ListRooms(ctx context.Context, viewer *nervv1.Principal, req *nervv1.ListRoomsRequest) (*nervv1.ListRoomsResponse, error)
	GetRoom(ctx context.Context, viewer *nervv1.Principal, req *nervv1.GetRoomRequest) (*nervv1.GetRoomResponse, error)
	ListChannels(ctx context.Context, viewer *nervv1.Principal, req *nervv1.ListChannelsRequest) (*nervv1.ListChannelsResponse, error)
	GetThread(ctx context.Context, viewer *nervv1.Principal, req *nervv1.GetThreadRequest) (*nervv1.GetThreadResponse, error)
	ReadDirectMessages(ctx context.Context, viewer *nervv1.Principal, req *nervv1.ReadDirectMessagesRequest) (*nervv1.ReadDirectMessagesResponse, error)
}

// InboxBackend 定义 InboxService 注入的后端端口（领域权威归属 M2，经 Home 流落地）。
type InboxBackend interface {
	ListInbox(ctx context.Context, req *nervv1.ListInboxRequest) (*nervv1.ListInboxResponse, error)
	GetCard(ctx context.Context, req *nervv1.GetCardRequest) (*nervv1.GetCardResponse, error)
	PrepareSignRequest(ctx context.Context, req *nervv1.PrepareSignRequestRequest) (*nervv1.PrepareSignRequestResponse, error)
	DecideCard(ctx context.Context, req *nervv1.DecideCardRequest) (*nervv1.DecideCardResponse, error)
	AnswerQuestion(ctx context.Context, req *nervv1.AnswerQuestionRequest) (*nervv1.AnswerQuestionResponse, error)
	GetNativePayload(ctx context.Context, req *nervv1.GetNativePayloadRequest) (*nervv1.GetNativePayloadResponse, error)
}

// DiagnosticBackend 定义 DiagnosticService 注入的后端端口。
type DiagnosticBackend interface {
	LookupOperation(ctx context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error)
	ExplainAgent(ctx context.Context, agentID string) (*nervv1.AgentExplanation, error)
	GetCacheMetrics(ctx context.Context, req *nervv1.GetCacheMetricsRequest) (*nervv1.GetCacheMetricsResponse, error)
	ListCapabilityEvidence(ctx context.Context, req *nervv1.ListCapabilityEvidenceRequest) (*nervv1.ListCapabilityEvidenceResponse, error)
	ListOperations(ctx context.Context, viewer *nervv1.Principal, req *nervv1.ListOperationsRequest) (*nervv1.ListOperationsResponse, error)
}

// FederationBackend 定义 FederationService 注入的后端端口。
type FederationBackend interface {
	Propose(ctx context.Context, req *nervv1.ProposeRequest) (*nervv1.ProposeResponse, error)
	SignProposal(ctx context.Context, req *nervv1.SignProposalRequest) (*nervv1.SignProposalResponse, error)
	GetProposal(ctx context.Context, req *nervv1.GetProposalRequest) (*nervv1.GetProposalResponse, error)
	ListProposals(ctx context.Context, viewer *nervv1.Principal, req *nervv1.ListProposalsRequest) (*nervv1.ListProposalsResponse, error)
	WithdrawProposal(ctx context.Context, req *nervv1.WithdrawProposalRequest) (*nervv1.WithdrawProposalResponse, error)
	GrantDelegation(ctx context.Context, req *nervv1.GrantDelegationRequest) (*nervv1.GrantDelegationResponse, error)
	RevokeDelegation(ctx context.Context, req *nervv1.RevokeDelegationRequest) (*nervv1.RevokeDelegationResponse, error)
	ListDelegations(ctx context.Context, req *nervv1.ListDelegationsRequest) (*nervv1.ListDelegationsResponse, error)
	RevokePeer(ctx context.Context, req *nervv1.RevokePeerRequest) (*nervv1.RevokePeerResponse, error)
	GetRevocationStatus(ctx context.Context, req *nervv1.GetRevocationStatusRequest) (*nervv1.GetRevocationStatusResponse, error)
}

// DraftBackend 定义 60s draft_wait 避让状态端口（可选注入 M4 AgentRunner，未注入时由网关内置追踪器处理）。
type DraftBackend interface {
	UpdateDraft(ctx context.Context, ownerID string, req *nervv1.UpdateDraftRequest) (*nervv1.DraftState, error)
}

// ScopeReplayer 为 TailScope 提供基于 after_ref 的增量重放能力（B-02）。
type ScopeReplayer interface {
	ReplayScopeAfter(ctx context.Context, viewer *nervv1.Principal, scopeRef, channel string, afterRef *nervv1.EventRef) ([]*nervv1.BoardMessage, error)
}

// GlobalForumBackend 定义 Wave 2 跨项目公共广场论坛后端端口（严禁 blind_commit，复用 M3 forum:// 权威流与 FTS5 索引）。
type GlobalForumBackend interface {
	BrowseGlobalForum(ctx context.Context, req *nervv1alpha1.BrowseGlobalForumRequest) (*nervv1alpha1.BrowseGlobalForumResponse, error)
	SearchGlobalForum(ctx context.Context, req *nervv1alpha1.SearchGlobalForumRequest) (*nervv1alpha1.SearchGlobalForumResponse, error)
	PostGlobalForum(ctx context.Context, req *nervv1alpha1.PostGlobalForumRequest) (*nervv1alpha1.PostGlobalForumResponse, error)
}

// SurfaceDetailBackend 定义 Wave 2 L2 按需聚焦详细流后端端口（严格跨 Owner 隔离与单调 interest_rev）。
type SurfaceDetailBackend interface {
	WatchSurfaceDetail(ctx context.Context, viewer *nervv1.Principal, req *nervv1alpha1.WatchSurfaceDetailRequest) (<-chan *nervv1alpha1.WatchSurfaceDetailResponse, func(), error)
	UpdateSurfaceInterest(ctx context.Context, viewer *nervv1.Principal, req *nervv1alpha1.UpdateSurfaceInterestRequest) (*nervv1alpha1.UpdateSurfaceInterestResponse, error)
}

// FederationMtlsBackend 定义 Wave 3 跨 Operator mTLS 应用网关后端端口（复用 v1 SignedIntent 与 Receipt）。
type FederationMtlsBackend interface {
	SubmitSignedIntent(ctx context.Context, peer *nervv1.Principal, req *nervv1alpha1.SubmitSignedIntentRequest) (*nervv1alpha1.SubmitSignedIntentResponse, error)
	SyncAuthorizedStream(ctx context.Context, peer *nervv1.Principal, req *nervv1alpha1.SyncAuthorizedStreamRequest) (<-chan *nervv1alpha1.SyncAuthorizedStreamResponse, error)
}

// FederationAdminBackend 定义面向本机管理面的跨 Operator 对端与 mTLS 状态查询端口（G-15）。
type FederationAdminBackend interface {
	ListPeers(ctx context.Context, req *nervv1alpha1.ListPeersRequest) (*nervv1alpha1.ListPeersResponse, error)
}

// OperatorBackend 定义 Personal Operator 会话发现端口（G-16）。
type OperatorBackend interface {
	GetOperatorSession(ctx context.Context, viewer *nervv1.Principal, req *nervv1alpha1.GetOperatorSessionRequest) (*nervv1alpha1.GetOperatorSessionResponse, error)
}

// HomePlacementBackend 定义合作式 Mirror Promotion Home 状态只读查询端口（G-17）。
type HomePlacementBackend interface {
	ListSwarmHomes(ctx context.Context, req *nervv1alpha1.ListSwarmHomesRequest) (*nervv1alpha1.ListSwarmHomesResponse, error)
}

// AgentLifecycleBackend 定义演进期 Agent 出生计划展开、Profile 查询、远端目录浏览/新建与节点模型探测端口（G-29）。
type AgentLifecycleBackend interface {
	StartAgent(ctx context.Context, req *nervv1alpha1.StartAgentRequest) (*nervv1alpha1.StartAgentResponse, error)
	ListProfiles(ctx context.Context, req *nervv1alpha1.ListProfilesRequest) (*nervv1alpha1.ListProfilesResponse, error)
	BrowseNodeDirectories(ctx context.Context, viewer *nervv1.Principal, req *nervv1alpha1.BrowseNodeDirectoriesRequest) (*nervv1alpha1.BrowseNodeDirectoriesResponse, error)
	CreateNodeDirectory(ctx context.Context, viewer *nervv1.Principal, req *nervv1alpha1.CreateNodeDirectoryRequest) (*nervv1alpha1.CreateNodeDirectoryResponse, error)
	ListNodeHarnessModels(ctx context.Context, viewer *nervv1.Principal, req *nervv1alpha1.ListNodeHarnessModelsRequest) (*nervv1alpha1.ListNodeHarnessModelsResponse, error)
}

// DeviceAuthBackend 定义在线独立设备（DEVICE_BOUND）与 WebAuthn（VERIFIED）热登记后端端口。
type DeviceAuthBackend interface {
	EnrollDevice(ctx context.Context, req *nervv1alpha1.EnrollDeviceRequest) (*nervv1alpha1.EnrollDeviceResponse, error)
	ListDevices(ctx context.Context, req *nervv1alpha1.ListDevicesRequest) (*nervv1alpha1.ListDevicesResponse, error)
	RevokeDevice(ctx context.Context, req *nervv1alpha1.RevokeDeviceRequest) (*nervv1alpha1.RevokeDeviceResponse, error)
	BeginWebAuthnRegister(ctx context.Context, req *nervv1alpha1.BeginWebAuthnRegisterRequest) (*nervv1alpha1.BeginWebAuthnRegisterResponse, error)
	FinishWebAuthnRegister(ctx context.Context, req *nervv1alpha1.FinishWebAuthnRegisterRequest) (*nervv1alpha1.FinishWebAuthnRegisterResponse, error)
	ListWebAuthnCredentials(ctx context.Context, req *nervv1alpha1.ListWebAuthnCredentialsRequest) (*nervv1alpha1.ListWebAuthnCredentialsResponse, error)
	RevokeWebAuthnCredential(ctx context.Context, req *nervv1alpha1.RevokeWebAuthnCredentialRequest) (*nervv1alpha1.RevokeWebAuthnCredentialResponse, error)
}

// NodeJoinBackend 定义节点一键入网与 Join Token 生命周期管理端口（严禁挂载至 TCB 监听器）。
type NodeJoinBackend interface {
	CreateJoinToken(ctx context.Context, req *nervv1alpha1.CreateJoinTokenRequest) (*nervv1alpha1.CreateJoinTokenResponse, error)
	ListJoinTokens(ctx context.Context, req *nervv1alpha1.ListJoinTokensRequest) (*nervv1alpha1.ListJoinTokensResponse, error)
	RevokeJoinToken(ctx context.Context, req *nervv1alpha1.RevokeJoinTokenRequest) (*nervv1alpha1.RevokeJoinTokenResponse, error)
	ExchangeJoinToken(ctx context.Context, req *nervv1alpha1.ExchangeJoinTokenRequest) (*nervv1alpha1.ExchangeJoinTokenResponse, error)
}

// AgentActivityBackend 定义跨节点同 Owner Agent 结构化活动历史回放端口（严禁挂载至 TCB 监听器）。
type AgentActivityBackend interface {
	ListAgentActivity(ctx context.Context, viewer *nervv1.Principal, req *nervv1alpha1.ListAgentActivityRequest) (*nervv1alpha1.ListAgentActivityResponse, error)
}

// TaskBoardBackend 定义 Swarm 结构化任务发布与状态看板端口（严禁挂载至 TCB 监听器）。
type TaskBoardBackend interface {
	ListTasks(ctx context.Context, viewer *nervv1.Principal, req *nervv1alpha1.ListTasksRequest) (*nervv1alpha1.ListTasksResponse, error)
	PublishTask(ctx context.Context, viewer *nervv1.Principal, req *nervv1alpha1.PublishTaskRequest) (*nervv1alpha1.PublishTaskResponse, error)
	UpdateTask(ctx context.Context, viewer *nervv1.Principal, req *nervv1alpha1.UpdateTaskRequest) (*nervv1alpha1.UpdateTaskResponse, error)
}

// ConsoleApprovalBackend 定义主控台已登录人类会话直批端口（仅挂载主网关，严禁挂载至 TCB 监听器）。
type ConsoleApprovalBackend interface {
	SubmitCardDecision(ctx context.Context, req *nervv1alpha1.SubmitCardDecisionRequest) (*nervv1alpha1.SubmitCardDecisionResponse, error)
}

// ToConnectError 将规范 spi.SPIError 或普通错误映射为标准 ConnectRPC 错误码，
// 并在错误消息前缀保留规范 ErrorCode 名称供客户端做确定性退出码映射。
func ToConnectError(err error) error {
	if err == nil {
		return nil
	}
	var ce *connect.Error
	if errors.As(err, &ce) {
		return ce
	}
	code := spi.ErrorCodeOf(err)
	if code == nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
		return connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewError(mapSPIErrorCode(code), err)
}

func mapSPIErrorCode(code nervv1.ErrorCode) connect.Code {
	switch code {
	case nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF,
		nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF,
		nervv1.ErrorCode_ERROR_CODE_ROUND_MISMATCH,
		nervv1.ErrorCode_ERROR_CODE_FRAME_TOO_LARGE:
		return connect.CodeInvalidArgument
	case nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE,
		nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_REQUIRED_FEATURE:
		return connect.CodeUnimplemented
	case nervv1.ErrorCode_ERROR_CODE_NOT_FOUND:
		return connect.CodeNotFound
	case nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
		nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE,
		nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION,
		nervv1.ErrorCode_ERROR_CODE_DLP_BLOCKED,
		nervv1.ErrorCode_ERROR_CODE_EARLY_REVEAL_DENIED,
		nervv1.ErrorCode_ERROR_CODE_SOVEREIGN_SIGNOFF_REQUIRED:
		return connect.CodePermissionDenied
	case nervv1.ErrorCode_ERROR_CODE_QUOTA_EXCEEDED,
		nervv1.ErrorCode_ERROR_CODE_STORAGE_FULL_DISCARD_NEW:
		return connect.CodeResourceExhausted
	case nervv1.ErrorCode_ERROR_CODE_IDEMPOTENCY_CONFLICT,
		nervv1.ErrorCode_ERROR_CODE_ALREADY_COMMITTED:
		return connect.CodeAlreadyExists
	case nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
		nervv1.ErrorCode_ERROR_CODE_EXPECTED_SEQ_MISMATCH,
		nervv1.ErrorCode_ERROR_CODE_PROJECTION_LAGGING,
		nervv1.ErrorCode_ERROR_CODE_ROUND_CLOSED,
		nervv1.ErrorCode_ERROR_CODE_QUORUM_SHORTFALL,
		nervv1.ErrorCode_ERROR_CODE_FLOOR_NOT_HELD,
		nervv1.ErrorCode_ERROR_CODE_GRANT_EPOCH_STALE,
		nervv1.ErrorCode_ERROR_CODE_STOP_EPOCH_ACTIVE,
		nervv1.ErrorCode_ERROR_CODE_LOCAL_STATE_LOST,
		nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED,
		nervv1.ErrorCode_ERROR_CODE_LOCAL_ADMISSION_CLOSED,
		nervv1.ErrorCode_ERROR_CODE_ARTIFACT_UNREACHABLE,
		nervv1.ErrorCode_ERROR_CODE_HOME_MOVED:
		return connect.CodeFailedPrecondition
	case nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE,
		nervv1.ErrorCode_ERROR_CODE_LOCAL_QUEUED:
		return connect.CodeUnavailable
	case nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN:
		return connect.CodeUnknown
	default:
		return connect.CodeInternal
	}
}

// ParsePrincipalKind 将请求头中的主体类别文本解析为规范枚举。
func ParsePrincipalKind(raw string) nervv1.PrincipalKind {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "human":
		return nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN
	case "agent":
		return nervv1.PrincipalKind_PRINCIPAL_KIND_AGENT
	case "node":
		return nervv1.PrincipalKind_PRINCIPAL_KIND_NODE
	case "service":
		return nervv1.PrincipalKind_PRINCIPAL_KIND_SERVICE
	default:
		return nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN
	}
}
