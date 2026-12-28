package app

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/google/uuid"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/mesh"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	payloadTypeBrowseDirs      = "nerv.v1alpha1.BrowseNodeDirectoriesRequest"
	effectDetailTypeBrowseDirs = "nerv.v1alpha1.BrowseNodeDirectoriesResponse"
	maxBrowseDirEntries        = 200
)

var recommendedCodeDirNames = []string{"code", "projects", "workspace", "work", "dev", "src"}

// expandLocalHomePath 在当前节点展开 ~ 并校验绝对路径，禁止相对路径或 ~other 形式。
func expandLocalHomePath(raw string) (homeDir, resolved string, err error) {
	homeDir, err = os.UserHomeDir()
	if err != nil || strings.TrimSpace(homeDir) == "" {
		return "", "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "无法获取当前节点用户主目录: %v", err)
	}
	homeDir = filepath.Clean(homeDir)

	trimmed := strings.TrimSpace(raw)
	if strings.ContainsRune(trimmed, 0) {
		return "", "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "目录路径禁止包含空字符")
	}
	switch {
	case trimmed == "" || trimmed == "~":
		resolved = homeDir
	case strings.HasPrefix(trimmed, "~/") || (filepath.Separator != '/' && strings.HasPrefix(trimmed, "~"+string(filepath.Separator))):
		resolved = filepath.Join(homeDir, trimmed[2:])
	case strings.HasPrefix(trimmed, "~"):
		return "", "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "不支持 ~user 形式的跨用户目录路径: %q", trimmed)
	default:
		resolved = filepath.Clean(trimmed)
	}
	if !filepath.IsAbs(resolved) {
		return "", "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "目录路径必须为绝对路径或以 ~ 开头: %q", raw)
	}
	return homeDir, resolved, nil
}

// resolveDefaultSafeWorkDir 为未显式指定 work_dir 的 Agent 生成安全隔离的默认工作目录：
// 优先落在 <data_dir>/workspaces/<swarm_id>（自动创建目录），无 data_dir 或 swarm_id 时回落至用户主目录，
// 严禁留空直接继承 nervd-node.service 的 WorkingDirectory=data_dir（内含 local-state.db/state.anchor/mcp-tokens.json）。
func resolveDefaultSafeWorkDir(dataDir, swarmID string) (string, error) {
	cleanData := strings.TrimSpace(dataDir)
	cleanSwarm := strings.TrimSpace(swarmID)
	if cleanData != "" && cleanSwarm != "" {
		absData, err := filepath.Abs(cleanData)
		if err != nil {
			return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析数据目录绝对路径失败 %s: %v", cleanData, err)
		}
		wsDir := filepath.Join(absData, "workspaces", sanitizeSegment(cleanSwarm))
		if err := os.MkdirAll(wsDir, 0o700); err != nil {
			return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "创建默认隔离工作目录失败 %s: %v", wsDir, err)
		}
		return wsDir, nil
	}
	homeDir, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(homeDir) == "" {
		return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "未指定 work_dir 且无法获取用户主目录: %v", err)
	}
	homeDir = filepath.Clean(homeDir)
	if err := os.MkdirAll(homeDir, 0o700); err != nil {
		return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "准备默认用户主目录失败 %s: %v", homeDir, err)
	}
	return homeDir, nil
}

// resolveLocalWorkDir 在目标执行节点展开 ~ 并校验工作目录真实存在且为目录；
// 调用方未指定 work_dir（""）时显式回落至安全隔离工作目录，严禁留空落入 nervd 的 data_dir。
func resolveLocalWorkDir(raw, dataDir, swarmID string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return resolveDefaultSafeWorkDir(dataDir, swarmID)
	}
	_, resolved, err := expandLocalHomePath(raw)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(resolved)
	if err != nil {
		if os.IsNotExist(err) {
			return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "工作目录不存在: %s", resolved)
		}
		return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "访问工作目录失败 %s: %v", resolved, err)
	}
	if !info.IsDir() {
		return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "工作目录路径不是目录: %s", resolved)
	}
	return resolved, nil
}

func isGitRepoDir(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, ".git"))
	return err == nil
}

func isDirStat(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}

// browseLocalDirectories 在当前节点安全浏览目录（仅调用 os.UserHomeDir/os.Stat/os.ReadDir，绝不读取文件内容）。
func browseLocalDirectories(req *nervv1alpha1.BrowseNodeDirectoriesRequest) (*nervv1alpha1.BrowseNodeDirectoriesResponse, error) {
	homeDir, resolved, err := expandLocalHomePath(req.GetPath())
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(resolved)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "目标目录不存在: %s", resolved)
		}
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "无法访问目录 %s: %v", resolved, err)
	}
	if !info.IsDir() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "目标路径不是目录: %s", resolved)
	}

	parent := filepath.Dir(resolved)
	if parent == resolved {
		parent = ""
	}

	var recommended []*nervv1alpha1.DirectoryEntry
	for _, name := range recommendedCodeDirNames {
		full := filepath.Join(homeDir, name)
		if isDirStat(full) {
			recommended = append(recommended, &nervv1alpha1.DirectoryEntry{
				Name:      name,
				Path:      full,
				IsGitRepo: isGitRepoDir(full),
			})
		}
	}

	dirEntries, err := os.ReadDir(resolved)
	if err != nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "读取目录失败 %s: %v", resolved, err)
	}

	showHidden := req.GetShowHidden()
	var dirs []*nervv1alpha1.DirectoryEntry
	truncated := false
	for _, ent := range dirEntries {
		name := ent.Name()
		if !showHidden && strings.HasPrefix(name, ".") {
			continue
		}
		full := filepath.Join(resolved, name)
		if !ent.IsDir() {
			if ent.Type()&os.ModeSymlink == 0 || !isDirStat(full) {
				continue
			}
		}
		if len(dirs) >= maxBrowseDirEntries {
			truncated = true
			break
		}
		dirs = append(dirs, &nervv1alpha1.DirectoryEntry{
			Name:      name,
			Path:      full,
			IsGitRepo: isGitRepoDir(full),
		})
	}
	slices.SortFunc(dirs, func(a, b *nervv1alpha1.DirectoryEntry) int {
		return strings.Compare(a.GetName(), b.GetName())
	})

	return &nervv1alpha1.BrowseNodeDirectoriesResponse{
		NodeId:       req.GetNodeId(),
		HomeDir:      homeDir,
		ResolvedPath: resolved,
		ParentPath:   parent,
		Recommended:  recommended,
		Entries:      dirs,
		Truncated:    truncated,
	}, nil
}

// registerNodeBrowseDirsIngress 在 Node 侧注册 nerv.<auth>.ingress.browse_dirs.<nodeID> 无流请求受理器。
func registerNodeBrowseDirsIngress(cb *mesh.NATSControlBus, authorityID, nodeID string) (func() error, error) {
	if cb == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "注册目录浏览入口缺少 ControlBus")
	}
	subj := fmt.Sprintf("nerv.%s.ingress.browse_dirs.%s", authorityID, nodeID)
	return cb.RegisterIngressHandler(subj, func(_ context.Context, in *nervv1.SignedIntent) (*nervv1.OpResult, error) {
		var env nervv1.CanonicalEnvelope
		if err := proto.Unmarshal(in.GetRawEnvelopeBytes(), &env); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 BrowseNodeDirectories 信封失败: %v", err)
		}
		if env.GetPayloadType() != payloadTypeBrowseDirs {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "BrowseNodeDirectories 信封类型不匹配: %q", env.GetPayloadType())
		}
		var req nervv1alpha1.BrowseNodeDirectoriesRequest
		if err := proto.Unmarshal(env.GetPayload(), &req); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 BrowseNodeDirectoriesRequest 失败: %v", err)
		}
		req.NodeId = nodeID
		resp, err := browseLocalDirectories(&req)
		if err != nil {
			return nil, err
		}
		return wrapEffectEvidenceOpResult(in.GetOpKey(), authorityID, effectDetailTypeBrowseDirs, resp)
	})
}

// BrowseNodeDirectories 校验同 Owner 与目标节点 ACTIVE && Online，严守 Hub rt=nil 不触碰 Hub 磁盘，经 ControlBus 派发至目标节点。
func (b *appBackend) BrowseNodeDirectories(
	ctx context.Context,
	viewer *nervv1.Principal,
	req *nervv1alpha1.BrowseNodeDirectoriesRequest,
) (*nervv1alpha1.BrowseNodeDirectoriesResponse, error) {
	nodeID := strings.TrimSpace(req.GetNodeId())
	if nodeID == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "BrowseNodeDirectories 必须指定 node_id")
	}

	// 本机节点直查（Hub 侧 b.rt 恒为 nil，绝不触碰 Hub 本地文件系统）。
	if b.rt != nil && nodeID == b.cfg.NodeID {
		if viewer != nil && viewer.GetOwnerId() != "" && b.cfg.OwnerID != "" && viewer.GetOwnerId() != b.cfg.OwnerID {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 浏览节点 %q 目录", nodeID)
		}
		cp := proto.Clone(req).(*nervv1alpha1.BrowseNodeDirectoriesRequest)
		cp.NodeId = nodeID
		return browseLocalDirectories(cp)
	}

	if b.kvStore() == nil || b.transport == nil || b.transport.ControlBus() == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "控制总线或 KVStore 未就绪，无法浏览远端节点目录")
	}
	targetNode, err := b.verifyNodeOwnerActiveOnline(ctx, viewer, nodeID, "浏览目录")
	if err != nil {
		return nil, err
	}
	_ = targetNode

	caller := viewer
	if caller == nil {
		caller = b.principalFor(ctx, nil)
	}
	opKey := &nervv1.OpKey{
		Issuer:      b.cfg.AuthorityID,
		SubjectId:   caller.GetSubjectId(),
		TargetScope: b.cfg.AuthorityID + "/node/" + nodeID + "/browse_dirs",
		OpId:        "browse-" + uuid.NewString(),
	}
	subj := fmt.Sprintf("nerv.%s.ingress.browse_dirs.%s", b.cfg.AuthorityID, nodeID)
	var resp nervv1alpha1.BrowseNodeDirectoriesResponse
	if err := b.submitControlRPC(ctx, subj, opKey, caller, payloadTypeBrowseDirs, req, effectDetailTypeBrowseDirs, &resp); err != nil {
		return nil, err
	}
	resp.NodeId = nodeID
	return &resp, nil
}

func (b *appBackend) verifyNodeOwnerActiveOnline(
	ctx context.Context,
	viewer *nervv1.Principal,
	nodeID string,
	actionDesc string,
) (*nervv1.Node, error) {
	var targetNode nervv1.Node
	if err := b.getProtoKV(ctx, kvBucketNodes, nodeID, &targetNode); err != nil {
		if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "目标节点 %q 不存在", nodeID)
		}
		return nil, err
	}
	if viewer != nil && viewer.GetOwnerId() != "" && targetNode.GetOwnerId() != "" && viewer.GetOwnerId() != targetNode.GetOwnerId() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 对节点 %q 执行%s", nodeID, actionDesc)
	}
	if targetNode.GetState() != nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED,
			"目标节点 %q 当前状态为 %s（非 ACTIVE），拒绝%s", nodeID, targetNode.GetState().String(), actionDesc)
	}
	if !targetNode.GetOnline() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "目标节点 %q 当前离线，无法%s", nodeID, actionDesc)
	}
	return &targetNode, nil
}

func wrapEffectEvidenceOpResult(key *nervv1.OpKey, authorityID, detailType string, msg proto.Message) (*nervv1.OpResult, error) {
	raw, err := proto.Marshal(msg)
	if err != nil {
		return nil, err
	}
	var opKeyCopy *nervv1.OpKey
	if key != nil {
		opKeyCopy = proto.Clone(key).(*nervv1.OpKey)
	}
	return &nervv1.OpResult{
		Key:    opKeyCopy,
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Receipt: &nervv1.Receipt{
			OpKey:         opKeyCopy,
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
			AuthorityId:   authorityID,
			IssuedAt:      timestamppb.Now(),
			EffectEvidence: &nervv1.EffectEvidence{
				EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_DELIVERED,
				DetailType:    detailType,
				DetailBytes:   raw,
			},
		},
	}, nil
}

func (b *appBackend) submitControlRPC(
	ctx context.Context,
	subject string,
	opKey *nervv1.OpKey,
	caller *nervv1.Principal,
	payloadType string,
	reqMsg proto.Message,
	expectDetailType string,
	outMsg proto.Message,
) error {
	rawReq, err := proto.Marshal(reqMsg)
	if err != nil {
		return err
	}
	env := &nervv1.CanonicalEnvelope{
		ProtocolVersion: gateway.DefaultProtocolVersion,
		OpId:            opKey.GetOpId(),
		OpKey:           proto.Clone(opKey).(*nervv1.OpKey),
		AuthorityId:     b.cfg.AuthorityID,
		Principal:       caller,
		PayloadType:     payloadType,
		Payload:         rawReq,
	}
	rawEnv, err := proto.Marshal(env)
	if err != nil {
		return err
	}
	intent := &nervv1.SignedIntent{
		ProtocolVersion:   gateway.DefaultProtocolVersion,
		OpKey:             proto.Clone(opKey).(*nervv1.OpKey),
		RawEnvelopeBytes:  rawEnv,
		Signer:            caller,
		TargetAuthorityId: b.cfg.AuthorityID,
		SignedAt:          timestamppb.Now(),
	}
	opRes, err := b.transport.ControlBus().Submit(ctx, subject, intent)
	if err != nil {
		return err
	}
	if opRes == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN, "控制总线入口 %q 未返回响应", subject)
	}
	if opRes.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		code := opRes.GetErrorCode()
		if code == nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
			code = nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN
		}
		return spi.NewError(code, "%s", opRes.GetReason())
	}
	ee := opRes.GetReceipt().GetEffectEvidence()
	if ee == nil || ee.GetDetailType() != expectDetailType || len(ee.GetDetailBytes()) == 0 {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_OUTCOME_UNKNOWN, "控制总线响应缺少期望载荷 %s", expectDetailType)
	}
	return proto.Unmarshal(ee.GetDetailBytes(), outMsg)
}
