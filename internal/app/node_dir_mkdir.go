package app

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"
	"github.com/nerv-project/nerv/internal/mesh"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
)

const (
	payloadTypeCreateDir      = "nerv.v1alpha1.CreateNodeDirectoryRequest"
	effectDetailTypeCreateDir = "nerv.v1alpha1.CreateNodeDirectoryResponse"
)

// validateNewDirName 校验新建单层子目录名，禁止空名、. / ..、路径分隔符与 NUL 字节，防路径穿越。
func validateNewDirName(raw string) (string, error) {
	name := strings.TrimSpace(raw)
	if name == "" {
		return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "新文件夹名称不能为空")
	}
	if name == "." || name == ".." {
		return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "新文件夹名称不能为 . 或 ..")
	}
	if strings.ContainsAny(name, `/\`) || strings.ContainsRune(name, 0) {
		return "", spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "新文件夹名称禁止包含路径分隔符或空字符: %q", name)
	}
	return name, nil
}

// createLocalDirectory 在当前节点指定父目录下新建单层子目录（严格校验父目录存在且为目录，仅允许 os.Mkdir）。
func createLocalDirectory(req *nervv1alpha1.CreateNodeDirectoryRequest) (*nervv1alpha1.CreateNodeDirectoryResponse, error) {
	name, err := validateNewDirName(req.GetName())
	if err != nil {
		return nil, err
	}
	_, parentResolved, err := expandLocalHomePath(req.GetParentPath())
	if err != nil {
		return nil, err
	}
	parentInfo, err := os.Stat(parentResolved)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "父目录不存在: %s", parentResolved)
		}
		if errors.Is(err, os.ErrPermission) {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "无权限访问父目录 %s: %v", parentResolved, err)
		}
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "无法访问父目录 %s: %v", parentResolved, err)
	}
	if !parentInfo.IsDir() {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "父路径不是目录: %s", parentResolved)
	}

	targetPath := filepath.Join(parentResolved, name)
	if err := os.Mkdir(targetPath, 0o755); err != nil {
		if errors.Is(err, os.ErrExist) {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_ALREADY_COMMITTED, "同名目录或文件已存在: %s", targetPath)
		}
		if errors.Is(err, os.ErrPermission) {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "无权限在 %s 下创建目录 %q: %v", parentResolved, name, err)
		}
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "创建目录失败 %s: %v", targetPath, err)
	}

	return &nervv1alpha1.CreateNodeDirectoryResponse{
		CreatedPath: targetPath,
		Entry: &nervv1alpha1.DirectoryEntry{
			Name:      name,
			Path:      targetPath,
			IsGitRepo: false,
		},
	}, nil
}

// registerNodeCreateDirIngress 在 Node 侧注册 nerv.<auth>.ingress.node_mkdir.<nodeID> 无流请求受理器。
func registerNodeCreateDirIngress(cb *mesh.NATSControlBus, authorityID, nodeID string) (func() error, error) {
	if cb == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "注册新建目录入口缺少 ControlBus")
	}
	subj := fmt.Sprintf("nerv.%s.ingress.node_mkdir.%s", authorityID, nodeID)
	return cb.RegisterIngressHandler(subj, func(_ context.Context, in *nervv1.SignedIntent) (*nervv1.OpResult, error) {
		var env nervv1.CanonicalEnvelope
		if err := proto.Unmarshal(in.GetRawEnvelopeBytes(), &env); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 CreateNodeDirectory 信封失败: %v", err)
		}
		if env.GetPayloadType() != payloadTypeCreateDir {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "CreateNodeDirectory 信封类型不匹配: %q", env.GetPayloadType())
		}
		var req nervv1alpha1.CreateNodeDirectoryRequest
		if err := proto.Unmarshal(env.GetPayload(), &req); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 CreateNodeDirectoryRequest 失败: %v", err)
		}
		req.NodeId = nodeID
		resp, err := createLocalDirectory(&req)
		if err != nil {
			return nil, err
		}
		return wrapEffectEvidenceOpResult(in.GetOpKey(), authorityID, effectDetailTypeCreateDir, resp)
	})
}

// registerNodeDirIngressHandlers 在 Node 侧统一注册目录浏览（browse_dirs）与新建目录（node_mkdir）入口。
func registerNodeDirIngressHandlers(cb *mesh.NATSControlBus, authorityID, nodeID string) (func() error, error) {
	unsubBrowse, err := registerNodeBrowseDirsIngress(cb, authorityID, nodeID)
	if err != nil {
		return nil, err
	}
	unsubMkdir, err := registerNodeCreateDirIngress(cb, authorityID, nodeID)
	if err != nil {
		_ = unsubBrowse()
		return nil, err
	}
	return func() error {
		return errors.Join(unsubMkdir(), unsubBrowse())
	}, nil
}

// CreateNodeDirectory 校验同 Owner 与目标节点 ACTIVE && Online，严守 Hub rt=nil 不触碰 Hub 磁盘，经 ControlBus 派发至目标节点。
func (b *appBackend) CreateNodeDirectory(
	ctx context.Context,
	viewer *nervv1.Principal,
	req *nervv1alpha1.CreateNodeDirectoryRequest,
) (*nervv1alpha1.CreateNodeDirectoryResponse, error) {
	nodeID := strings.TrimSpace(req.GetNodeId())
	if nodeID == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "CreateNodeDirectory 必须指定 node_id")
	}

	// 本机节点直建（Hub 侧 b.rt 恒为 nil，绝不触碰 Hub 本地文件系统）。
	if b.rt != nil && nodeID == b.cfg.NodeID {
		if viewer != nil && viewer.GetOwnerId() != "" && b.cfg.OwnerID != "" && viewer.GetOwnerId() != b.cfg.OwnerID {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "禁止跨 Owner 在节点 %q 创建目录", nodeID)
		}
		cp := proto.Clone(req).(*nervv1alpha1.CreateNodeDirectoryRequest)
		cp.NodeId = nodeID
		return createLocalDirectory(cp)
	}

	if b.kvStore() == nil || b.transport == nil || b.transport.ControlBus() == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "控制总线或 KVStore 未就绪，无法在远端节点创建目录")
	}
	if _, err := b.verifyNodeOwnerActiveOnline(ctx, viewer, nodeID, "创建目录"); err != nil {
		return nil, err
	}
	if _, err := validateNewDirName(req.GetName()); err != nil {
		return nil, err
	}

	caller := viewer
	if caller == nil {
		caller = b.principalFor(ctx, nil)
	}
	opKey := &nervv1.OpKey{
		Issuer:      b.cfg.AuthorityID,
		SubjectId:   caller.GetSubjectId(),
		TargetScope: b.cfg.AuthorityID + "/node/" + nodeID + "/node_mkdir",
		OpId:        "mkdir-" + uuid.NewString(),
	}
	subj := fmt.Sprintf("nerv.%s.ingress.node_mkdir.%s", b.cfg.AuthorityID, nodeID)
	var resp nervv1alpha1.CreateNodeDirectoryResponse
	if err := b.submitControlRPC(ctx, subj, opKey, caller, payloadTypeCreateDir, req, effectDetailTypeCreateDir, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}
