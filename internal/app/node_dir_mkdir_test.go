package app

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/drivers/shared"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
	fakedriver "github.com/nerv-project/nerv/testkit/fakes/driver"
)

func TestCreateLocalDirectory_ValidationAndErrors(t *testing.T) {
	tempHome := t.TempDir()
	t.Setenv("HOME", tempHome)

	parentDir := t.TempDir()

	// 1. 正常创建单层目录（含首尾空白自动裁剪）
	resp, err := createLocalDirectory(&nervv1alpha1.CreateNodeDirectoryRequest{
		NodeId:     "local-node",
		ParentPath: parentDir,
		Name:       "  new-project  ",
	})
	if err != nil {
		t.Fatalf("正常创建目录失败: %v", err)
	}
	wantPath := filepath.Join(parentDir, "new-project")
	if resp.GetCreatedPath() != wantPath {
		t.Fatalf("created_path 异常: got=%q want=%q", resp.GetCreatedPath(), wantPath)
	}
	if resp.GetEntry().GetName() != "new-project" || resp.GetEntry().GetPath() != wantPath || resp.GetEntry().GetIsGitRepo() {
		t.Fatalf("entry 字段异常: %+v", resp.GetEntry())
	}
	info, err := os.Stat(wantPath)
	if err != nil || !info.IsDir() {
		t.Fatalf("磁盘目录未真实创建: path=%s err=%v", wantPath, err)
	}

	// 2. 空 parent_path 与 ~ 展开至用户主目录
	homeResp, err := createLocalDirectory(&nervv1alpha1.CreateNodeDirectoryRequest{
		NodeId:     "local-node",
		ParentPath: "~",
		Name:       "from-home",
	})
	if err != nil {
		t.Fatalf("~ 展开创建目录失败: %v", err)
	}
	if homeResp.GetCreatedPath() != filepath.Join(tempHome, "from-home") {
		t.Fatalf("~ 展开路径异常: %+v", homeResp)
	}

	// 3. 重名目录报错
	_, err = createLocalDirectory(&nervv1alpha1.CreateNodeDirectoryRequest{
		NodeId:     "local-node",
		ParentPath: parentDir,
		Name:       "new-project",
	})
	if spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_ALREADY_COMMITTED || !strings.Contains(err.Error(), "已存在") {
		t.Fatalf("重名目录应返 ALREADY_COMMITTED 且含中文原因，实际: code=%v err=%v", spi.ErrorCodeOf(err), err)
	}

	// 4. 非法名称与路径穿越全部拦截
	badNames := []string{"", "   ", ".", "..", "../a", "a/b", `a\b`, "bad\x00dir"}
	for _, bad := range badNames {
		_, err := createLocalDirectory(&nervv1alpha1.CreateNodeDirectoryRequest{
			NodeId:     "local-node",
			ParentPath: parentDir,
			Name:       bad,
		})
		if spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF {
			t.Fatalf("非法目录名 %q 应返 INVALID_SCOPE_REF，实际: code=%v err=%v", bad, spi.ErrorCodeOf(err), err)
		}
	}

	// 5. 父目录不存在 / 父路径为普通文件
	_, err = createLocalDirectory(&nervv1alpha1.CreateNodeDirectoryRequest{
		NodeId:     "local-node",
		ParentPath: filepath.Join(parentDir, "missing-parent"),
		Name:       "child",
	})
	if spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
		t.Fatalf("不存在父目录应返 NOT_FOUND，实际: %v", err)
	}
	plainFile := filepath.Join(parentDir, "regular.txt")
	if err := os.WriteFile(plainFile, []byte("x"), 0o644); err != nil {
		t.Fatalf("写测试文件失败: %v", err)
	}
	_, err = createLocalDirectory(&nervv1alpha1.CreateNodeDirectoryRequest{
		NodeId:     "local-node",
		ParentPath: plainFile,
		Name:       "child",
	})
	if spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF {
		t.Fatalf("父路径为文件时应返 INVALID_SCOPE_REF，实际: %v", err)
	}

	// 6. 无权限父目录（非 root 且非 Windows 时验证）
	if runtime.GOOS != "windows" && os.Geteuid() != 0 {
		roDir := filepath.Join(parentDir, "readonly-dir")
		if err := os.Mkdir(roDir, 0o555); err != nil {
			t.Fatalf("创建只读目录失败: %v", err)
		}
		defer os.Chmod(roDir, 0o755)

		_, err = createLocalDirectory(&nervv1alpha1.CreateNodeDirectoryRequest{
			NodeId:     "local-node",
			ParentPath: roDir,
			Name:       "denied-child",
		})
		if spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED || !strings.Contains(err.Error(), "无权限") {
			t.Fatalf("只读父目录应返 AUTH_DENIED 且含中文原因，实际: code=%v err=%v", spi.ErrorCodeOf(err), err)
		}
	}
}

func TestCreateNodeDirectory_StandaloneLocal(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		authorityID = "hub-solo-mkdir"
		ownerID     = "owner_alice"
		subjectID   = "human:alice"
		nodeID      = "solo-node-1"
	)

	solo, err := StartStandalone(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		TCBListenAddr:        "127.0.0.1:0",
		MCPListenAddr:        "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		AuthorityID:          authorityID,
		AuthorityName:        "Solo Mkdir Hub",
		NodeID:               nodeID,
		OwnerID:              ownerID,
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	}, nil)
	if err != nil {
		t.Fatalf("StartStandalone 失败: %v", err)
	}
	defer solo.Close(context.Background())

	httpCli := &http.Client{Timeout: 10 * time.Second}
	lifeCli := nervv1alpha1connect.NewAgentLifecycleServiceClient(httpCli, solo.ListenURL)
	tcbLifeCli := nervv1alpha1connect.NewAgentLifecycleServiceClient(httpCli, solo.TCBListenURL)

	workRoot := t.TempDir()

	// 1. 本机创建成功并可被 BrowseNodeDirectories 立即看到
	mkResp, err := lifeCli.CreateNodeDirectory(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.CreateNodeDirectoryRequest{
		NodeId:     nodeID,
		ParentPath: workRoot,
		Name:       "alpha-workspace",
	}), authorityID, subjectID, ownerID))
	if err != nil {
		t.Fatalf("本机 CreateNodeDirectory 失败: %v", err)
	}
	wantPath := filepath.Join(workRoot, "alpha-workspace")
	if mkResp.Msg.GetCreatedPath() != wantPath || mkResp.Msg.GetEntry().GetName() != "alpha-workspace" {
		t.Fatalf("本机 CreateNodeDirectory 返回异常: %+v", mkResp.Msg)
	}
	browseResp, err := lifeCli.BrowseNodeDirectories(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.BrowseNodeDirectoriesRequest{
		NodeId: nodeID,
		Path:   workRoot,
	}), authorityID, subjectID, ownerID))
	if err != nil {
		t.Fatalf("创建后 BrowseNodeDirectories 失败: %v", err)
	}
	if len(browseResp.Msg.GetEntries()) != 1 || browseResp.Msg.GetEntries()[0].GetPath() != wantPath {
		t.Fatalf("BrowseNodeDirectories 未返回新建目录: %+v", browseResp.Msg.GetEntries())
	}

	// 2. 重名报错
	if _, err := lifeCli.CreateNodeDirectory(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.CreateNodeDirectoryRequest{
		NodeId:     nodeID,
		ParentPath: workRoot,
		Name:       "alpha-workspace",
	}), authorityID, subjectID, ownerID)); connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatalf("重名应返 CodeAlreadyExists，实际: %v", err)
	}

	// 3. 路径穿越拦截
	if _, err := lifeCli.CreateNodeDirectory(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.CreateNodeDirectoryRequest{
		NodeId:     nodeID,
		ParentPath: workRoot,
		Name:       "../a",
	}), authorityID, subjectID, ownerID)); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("路径穿越 ../a 应返 CodeInvalidArgument，实际: %v", err)
	}

	// 4. 跨 Owner、非人类主体与 TCB 监听器均严格阻断
	if _, err := lifeCli.CreateNodeDirectory(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.CreateNodeDirectoryRequest{
		NodeId:     nodeID,
		ParentPath: workRoot,
		Name:       "cross-owner",
	}), authorityID, "human:bob", "owner_bob")); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("跨 Owner CreateNodeDirectory 应返 CodePermissionDenied，实际: %v", err)
	}
	agentReq := connect.NewRequest(&nervv1alpha1.CreateNodeDirectoryRequest{
		NodeId:     nodeID,
		ParentPath: workRoot,
		Name:       "agent-dir",
	})
	agentReq.Header().Set("X-Nerv-Issuer", authorityID)
	agentReq.Header().Set("X-Nerv-Subject", "agent_evil")
	agentReq.Header().Set("X-Nerv-Owner", ownerID)
	agentReq.Header().Set("X-Nerv-Principal-Kind", "agent")
	if _, err := lifeCli.CreateNodeDirectory(ctx, agentReq); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("非人类主体 CreateNodeDirectory 应返 CodePermissionDenied，实际: %v", err)
	}
	if _, err := tcbLifeCli.CreateNodeDirectory(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.CreateNodeDirectoryRequest{
		NodeId:     nodeID,
		ParentPath: workRoot,
		Name:       "tcb-dir",
	}), authorityID, subjectID, ownerID)); err == nil {
		t.Fatal("TCB 监听器严禁暴露 CreateNodeDirectory")
	}
}

func TestCreateNodeDirectory_HubToRemoteNode(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	const (
		authorityID = "hub-remote-mkdir"
		ownerID     = "owner_alice"
		subjectID   = "human:alice"
		remoteNode  = "cs8000d"
	)

	hub, err := StartHub(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		TCBListenAddr:        "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		LeafListenAddr:       "127.0.0.1:0",
		AuthorityID:          authorityID,
		AuthorityName:        "Remote Mkdir Hub",
		NodeID:               "hub-main",
		OwnerID:              ownerID,
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	})
	if err != nil {
		t.Fatalf("StartHub 失败: %v", err)
	}
	defer hub.Close(context.Background())

	reg := shared.NewRegistry()
	if err := reg.Register("sdk", fakedriver.NewFakeDriver(fakedriver.Config{
		DriverName: "sdk",
		OwnerID:    ownerID,
		NodeID:     remoteNode,
	})); err != nil {
		t.Fatalf("注册 FakeDriver 失败: %v", err)
	}

	worker, err := StartNode(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		MCPListenAddr:        "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		HubNATSURL:           hub.LeafURL,
		AuthorityID:          authorityID,
		NodeID:               remoteNode,
		OwnerID:              ownerID,
		BeaconInterval:       150 * time.Millisecond,
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	}, reg)
	if err != nil {
		t.Fatalf("StartNode(%s) 失败: %v", remoteNode, err)
	}
	defer worker.Close(context.Background())

	httpCli := &http.Client{Timeout: 10 * time.Second}
	hubMesh := nervv1connect.NewMeshServiceClient(httpCli, hub.ListenURL)
	hubLife := nervv1alpha1connect.NewAgentLifecycleServiceClient(httpCli, hub.ListenURL)
	tcbInbox := nervv1connect.NewInboxServiceClient(httpCli, hub.TCBListenURL)
	tcbLife := nervv1alpha1connect.NewAgentLifecycleServiceClient(httpCli, hub.TCBListenURL)

	deadline := time.Now().Add(15 * time.Second)
	for {
		resp, gErr := hubMesh.GetNode(ctx, withIdentity(connect.NewRequest(&nervv1.GetNodeRequest{NodeId: remoteNode}), authorityID, subjectID, ownerID))
		if gErr == nil && resp.Msg.GetNode().GetOnline() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("等待远端节点 %s 上线超时", remoteNode)
		}
		time.Sleep(40 * time.Millisecond)
	}

	workRoot := t.TempDir()

	// PENDING 节点未审批前拒绝 CreateNodeDirectory
	if _, err := hubLife.CreateNodeDirectory(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.CreateNodeDirectoryRequest{
		NodeId:     remoteNode,
		ParentPath: workRoot,
		Name:       "before-approve",
	}), authorityID, subjectID, ownerID)); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("PENDING 节点 CreateNodeDirectory 应返 PermissionDenied，实际: %v", err)
	}

	// 审批远端节点为 ACTIVE
	upd, err := hubMesh.UpdateNodeState(ctx, withIdentity(connect.NewRequest(&nervv1.UpdateNodeStateRequest{
		OpKey: &nervv1.OpKey{
			Issuer:      authorityID,
			SubjectId:   subjectID,
			TargetScope: authorityID + "/node/" + remoteNode,
			OpId:        "op-act-mkdir-1",
		},
		NodeId:      remoteNode,
		TargetState: nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE,
	}), authorityID, subjectID, ownerID))
	if err != nil || upd.Msg.GetPendingCardId() == "" {
		t.Fatalf("UpdateNodeState(%s) 失败: resp=%+v err=%v", remoteNode, upd, err)
	}
	if _, err := tcbInbox.DecideCard(ctx, withIdentity(connect.NewRequest(&nervv1.DecideCardRequest{
		OpKey: &nervv1.OpKey{
			Issuer:      authorityID,
			SubjectId:   subjectID,
			TargetScope: authorityID + "/card/" + upd.Msg.GetPendingCardId(),
			OpId:        "op-card-mkdir-1",
		},
		CardId:           upd.Msg.GetPendingCardId(),
		ExpectedCardRev:  1,
		DecisionOptionId: "approve",
	}), authorityID, subjectID, ownerID)); err != nil {
		t.Fatalf("审批远端节点失败: %v", err)
	}

	// TCB 监听器严禁暴露 CreateNodeDirectory
	if _, err := tcbLife.CreateNodeDirectory(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.CreateNodeDirectoryRequest{
		NodeId:     remoteNode,
		ParentPath: workRoot,
		Name:       "tcb-forbidden",
	}), authorityID, subjectID, ownerID)); err == nil {
		t.Fatal("Hub TCB 监听器严禁暴露 CreateNodeDirectory")
	}

	// 跨 Owner 必须拒收
	if _, err := hubLife.CreateNodeDirectory(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.CreateNodeDirectoryRequest{
		NodeId:     remoteNode,
		ParentPath: workRoot,
		Name:       "other-owner",
	}), authorityID, "human:bob", "owner_bob")); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("跨 Owner CreateNodeDirectory 应返 PermissionDenied，实际: %v", err)
	}

	// 1. 跨节点 ControlBus 正常创建目录
	mkResp, err := hubLife.CreateNodeDirectory(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.CreateNodeDirectoryRequest{
		NodeId:     remoteNode,
		ParentPath: workRoot,
		Name:       "gpu-exp-01",
	}), authorityID, subjectID, ownerID))
	if err != nil {
		t.Fatalf("跨节点 CreateNodeDirectory 失败: %v", err)
	}
	wantPath := filepath.Join(workRoot, "gpu-exp-01")
	if mkResp.Msg.GetCreatedPath() != wantPath || mkResp.Msg.GetEntry().GetPath() != wantPath || mkResp.Msg.GetEntry().GetName() != "gpu-exp-01" {
		t.Fatalf("跨节点 CreateNodeDirectory 响应异常: %+v", mkResp.Msg)
	}
	if st, sErr := os.Stat(wantPath); sErr != nil || !st.IsDir() {
		t.Fatalf("远端节点目录未真实落地: path=%s err=%v", wantPath, sErr)
	}

	// 2. 跨节点重名报错
	if _, err := hubLife.CreateNodeDirectory(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.CreateNodeDirectoryRequest{
		NodeId:     remoteNode,
		ParentPath: workRoot,
		Name:       "gpu-exp-01",
	}), authorityID, subjectID, ownerID)); connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatalf("跨节点重名应返 CodeAlreadyExists，实际: %v", err)
	}

	// 3. 跨节点路径穿越 ../a 拦截
	if _, err := hubLife.CreateNodeDirectory(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.CreateNodeDirectoryRequest{
		NodeId:     remoteNode,
		ParentPath: workRoot,
		Name:       "../a",
	}), authorityID, subjectID, ownerID)); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("跨节点路径穿越 ../a 应返 CodeInvalidArgument，实际: %v", err)
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(workRoot), fmt.Sprintf("%s", "a"))); err == nil {
		t.Fatal("路径穿越 ../a 不得在父目录外创建任何目录")
	}
}
