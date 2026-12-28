package app

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/drivers/shared"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/runtime/mcp"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
	fakedriver "github.com/nerv-project/nerv/testkit/fakes/driver"
)

func initTempGitRepo(t *testing.T, dir string) string {
	t.Helper()
	ctx := context.Background()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("创建临时目录失败: %v", err)
	}
	if _, err := runGitCommand(ctx, "-C", dir, "init"); err != nil {
		t.Fatalf("git init 失败: %v", err)
	}
	if _, err := runGitCommand(ctx, "-C", dir, "config", "user.email", "test@nerv.local"); err != nil {
		t.Fatalf("git config user.email 失败: %v", err)
	}
	if _, err := runGitCommand(ctx, "-C", dir, "config", "user.name", "Nerv Test"); err != nil {
		t.Fatalf("git config user.name 失败: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("# demo\n"), 0o644); err != nil {
		t.Fatalf("写入 README.md 失败: %v", err)
	}
	if _, err := runGitCommand(ctx, "-C", dir, "add", "README.md"); err != nil {
		t.Fatalf("git add 失败: %v", err)
	}
	if _, err := runGitCommand(ctx, "-C", dir, "commit", "-m", "initial commit"); err != nil {
		t.Fatalf("git commit 失败: %v", err)
	}
	root, err := detectGitRepoRoot(ctx, dir)
	if err != nil {
		t.Fatalf("detectGitRepoRoot 失败: %v", err)
	}
	return root
}

func TestWorktree_PrepareAndRemoveLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	tmp := t.TempDir()
	repoDir := initTempGitRepo(t, filepath.Join(tmp, "demo-repo"))
	subDir := filepath.Join(repoDir, "pkg", "sub")
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatal(err)
	}
	dataDir := filepath.Join(tmp, "data")

	// 1. 从仓库子目录创建 worktree：校验路径、分支命名与干净态。
	wtPath, branch, err := PrepareAgentWorktreeInDir(ctx, dataDir, subDir, "swarm_wt1", "Backend Author")
	if err != nil {
		t.Fatalf("PrepareAgentWorktreeInDir 失败: %v", err)
	}
	if !strings.HasPrefix(wtPath, filepath.Join(dataDir, "worktrees", "swarm_wt1", "backend-author-")) {
		t.Fatalf("worktree 路径不符预期: %s", wtPath)
	}
	if !strings.HasPrefix(branch, "nerv/swarm_wt1/backend-author-") {
		t.Fatalf("branch 命名不符预期: %s", branch)
	}
	clean, err := IsAgentWorktreeClean(ctx, wtPath)
	if err != nil || !clean {
		t.Fatalf("新建 worktree 应为干净态: clean=%v err=%v", clean, err)
	}

	// 2. 存在未提交改动时 RemoveAgentWorktree 必须自然报错拒绝。
	dirtyFile := filepath.Join(wtPath, "dirty.txt")
	if err := os.WriteFile(dirtyFile, []byte("wip"), 0o644); err != nil {
		t.Fatal(err)
	}
	clean, err = IsAgentWorktreeClean(ctx, wtPath)
	if err != nil || clean {
		t.Fatalf("含未追踪文件时应判定非干净: clean=%v err=%v", clean, err)
	}
	if err := RemoveAgentWorktree(ctx, wtPath); err == nil {
		t.Fatal("脏 worktree 不应被 RemoveAgentWorktree 静默删除")
	}

	// 3. 清理改动后移除 worktree 并回收无新增提交的 nerv/* 分支。
	if err := os.Remove(dirtyFile); err != nil {
		t.Fatal(err)
	}
	if err := RemoveAgentWorktree(ctx, wtPath); err != nil {
		t.Fatalf("RemoveAgentWorktree 失败: %v", err)
	}
	if _, err := os.Stat(wtPath); !os.IsNotExist(err) {
		t.Fatalf("移除后 worktree 目录仍存在: %s", wtPath)
	}
	if _, err := runGitCommand(ctx, "-C", repoDir, "show-ref", "--verify", "refs/heads/"+branch); err == nil {
		t.Fatalf("无未合并提交的临时分支 %s 应被自动清理", branch)
	}

	// 4. 严禁误删主仓库目录；非 Git 目录必须返回清晰错误。
	if err := RemoveAgentWorktree(ctx, repoDir); err == nil {
		t.Fatal("RemoveAgentWorktree 严禁删除主仓库目录")
	}
	nonGitDir := filepath.Join(tmp, "not-a-repo")
	if err := os.MkdirAll(nonGitDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, _, err := PrepareAgentWorktreeInDir(ctx, dataDir, nonGitDir, "swarm_wt1", "w1"); err == nil {
		t.Fatal("非 Git 目录调用 PrepareAgentWorktreeInDir 必须返回清晰错误")
	}

	// 5. 校验 4 参默认入口 PrepareAgentWorktree 在默认数据目录下创建并清理。
	t.Setenv("HOME", tmp)
	defWT, defBranch, err := PrepareAgentWorktree(ctx, repoDir, "swarm_def", "worker_a")
	if err != nil {
		t.Fatalf("PrepareAgentWorktree 失败: %v", err)
	}
	if !strings.HasPrefix(defBranch, "nerv/swarm_def/worker_a-") {
		t.Fatalf("PrepareAgentWorktree 分支名不符: %s", defBranch)
	}
	if err := RemoveAgentWorktree(ctx, defWT); err != nil {
		t.Fatalf("RemoveAgentWorktree(默认目录) 失败: %v", err)
	}
}

func TestWorktree_StartAgentWorkspaceFallbackAndCleanupOnKill(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	tmp := t.TempDir()
	repoDir := initTempGitRepo(t, filepath.Join(tmp, "app-repo"))
	nonGitDir := filepath.Join(tmp, "plain-dir")
	if err := os.MkdirAll(nonGitDir, 0o755); err != nil {
		t.Fatal(err)
	}

	drv := newScenarioDriver("sdk", nil)
	reg := shared.NewRegistry()
	if err := reg.Register("sdk", drv); err != nil {
		t.Fatal(err)
	}

	solo, err := StartStandalone(ctx, CommonFlags{
		DataDir:              filepath.Join(tmp, "solo-data"),
		ListenAddr:           "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		AuthorityID:          "solo-wt",
		NodeID:               "node-wt-1",
		OwnerID:              "owner_alice",
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	}, reg)
	if err != nil {
		t.Fatalf("StartStandalone 失败: %v", err)
	}
	defer solo.Close(context.Background())

	authCtx := gateway.WithAuthContext(ctx, gateway.AuthContext{
		Principal: &nervv1.Principal{
			Issuer:    "solo-wt",
			SubjectId: "human:alice",
			Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN,
			OwnerId:   "owner_alice",
			NodeId:    "node-wt-1",
		},
	})

	proj, err := solo.EnsureProjectForWorkDir(ctx, "owner_alice", repoDir)
	if err != nil {
		t.Fatalf("EnsureProjectForWorkDir 失败: %v", err)
	}
	swResp, err := solo.backend.StartSwarm(authCtx, &nervv1.StartSwarmRequest{
		OpKey:             &nervv1.OpKey{Issuer: "solo-wt", SubjectId: "human:alice", TargetScope: "solo-wt/swarm/init", OpId: "op-sw-wt"},
		ProjectId:         proj.GetProjectId(),
		InitialBriefTitle: "Worktree Test Swarm",
	})
	if err != nil {
		t.Fatalf("StartSwarm 失败: %v", err)
	}
	swarmID := swResp.GetSwarm().GetSwarmId()

	// 1. workspace="worktree" 在 Git 仓库上成功隔离，并写入 project_id / node_id / worktree 元数据。
	startClean, err := solo.backend.StartAgent(authCtx, &nervv1alpha1.StartAgentRequest{
		OpKey:            &nervv1.OpKey{Issuer: "solo-wt", SubjectId: "human:alice", TargetScope: "solo-wt/swarm/" + swarmID, OpId: "op-wt-clean"},
		SwarmId:          swarmID,
		Name:             "wt-clean",
		Role:             "worker",
		WorkDir:          repoDir,
		WorkspaceBinding: &nervv1.WorkspaceBinding{WorktreeId: "worktree"},
	})
	if err != nil {
		t.Fatalf("StartAgent(worktree) 失败: %v", err)
	}
	agClean := startClean.GetAgent()
	cleanTokens := agClean.GetDisplayMeta().GetTokens()
	wtCleanPath := cleanTokens[metaKeyWorktreePath]
	if wtCleanPath == "" || wtCleanPath == repoDir {
		t.Fatalf("应派生独立 worktree 目录而非复用主仓库: tokens=%+v", cleanTokens)
	}
	if cleanTokens[metaKeyWorkspaceMode] != WorkspaceModeWorktree || cleanTokens[metaKeyWorktreeManaged] != "true" {
		t.Fatalf("worktree 元数据缺失: %+v", cleanTokens)
	}
	if cleanTokens[metaKeyProjectID] != proj.GetProjectId() || agClean.GetNodeId() != "node-wt-1" {
		t.Fatalf("Turn-0 ProjectID/NodeID 透传缺失: project_id=%q node_id=%q", cleanTokens[metaKeyProjectID], agClean.GetNodeId())
	}
	if sp, ok := drv.SpawnSpecFor(agClean.GetInstanceId()); !ok || sp.WorkDir != wtCleanPath {
		t.Fatalf("驱动收到的 SpawnSpec.WorkDir 应为 worktree 路径 %q，实际: %+v", wtCleanPath, sp)
	}
	// 校验 Runner 持久化的 AgentRecord 同样带有 ProjectID 与 NodeID。
	recClean, err := solo.Runtime.Runner.GetAgent(ctx, agClean.GetAgentId())
	if err != nil || recClean.Agent.GetDisplayMeta().GetTokens()[metaKeyProjectID] != proj.GetProjectId() || recClean.Agent.GetNodeId() != "node-wt-1" {
		t.Fatalf("AgentRecord 必须持久保存 project_id 与 node_id: rec=%+v err=%v", recClean, err)
	}

	// Kill 干净托管 worktree -> 自动清理目录并标注 removed。
	killResp, err := solo.backend.ControlAgent(authCtx, &nervv1.ControlAgentRequest{
		OpKey:   &nervv1.OpKey{Issuer: "solo-wt", SubjectId: "human:alice", TargetScope: "solo-wt/agent/" + agClean.GetAgentId(), OpId: "op-kill-clean"},
		AgentId: agClean.GetAgentId(),
		Action:  nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL,
	})
	if err != nil {
		t.Fatalf("ControlAgent(KILL) 失败: %v", err)
	}
	if killResp.GetAgent().GetDisplayMeta().GetTokens()[metaKeyWorktreeCleanup] != "removed" {
		t.Fatalf("Kill 干净 worktree 应记录 worktree_cleanup=removed，实际: %+v", killResp.GetAgent().GetDisplayMeta().GetTokens())
	}
	if _, statErr := os.Stat(wtCleanPath); !os.IsNotExist(statErr) {
		t.Fatalf("Kill 后干净 worktree 目录应已被自动删除: %s", wtCleanPath)
	}

	// 2. "share" 别名创建 worktree；存在未提交改动时 Retire 保留现场并标注 retained_dirty。
	startDirty, err := solo.backend.StartAgent(WithWorkspaceMode(authCtx, WorkspaceModeShare), &nervv1alpha1.StartAgentRequest{
		OpKey:   &nervv1.OpKey{Issuer: "solo-wt", SubjectId: "human:alice", TargetScope: "solo-wt/swarm/" + swarmID, OpId: "op-wt-dirty"},
		SwarmId: swarmID,
		Name:    "wt-dirty",
		Role:    "worker",
		WorkDir: repoDir,
	})
	if err != nil {
		t.Fatalf("StartAgent(share) 失败: %v", err)
	}
	wtDirtyPath := startDirty.GetAgent().GetDisplayMeta().GetTokens()[metaKeyWorktreePath]
	if wtDirtyPath == "" {
		t.Fatalf("share 别名应派生托管 worktree: %+v", startDirty.GetAgent().GetDisplayMeta().GetTokens())
	}
	dirtyFile := filepath.Join(wtDirtyPath, "uncommitted.txt")
	if err := os.WriteFile(dirtyFile, []byte("keep me"), 0o644); err != nil {
		t.Fatal(err)
	}
	retireResp, err := solo.backend.ControlAgent(authCtx, &nervv1.ControlAgentRequest{
		OpKey:   &nervv1.OpKey{Issuer: "solo-wt", SubjectId: "human:alice", TargetScope: "solo-wt/agent/" + startDirty.GetAgent().GetAgentId(), OpId: "op-retire-dirty"},
		AgentId: startDirty.GetAgent().GetAgentId(),
		Action:  nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RETIRE,
	})
	if err != nil {
		t.Fatalf("ControlAgent(RETIRE) 失败: %v", err)
	}
	if retireResp.GetAgent().GetDisplayMeta().GetTokens()[metaKeyWorktreeCleanup] != "retained_dirty" {
		t.Fatalf("脏 worktree 应保留并记录 retained_dirty，实际: %+v", retireResp.GetAgent().GetDisplayMeta().GetTokens())
	}
	if _, statErr := os.Stat(dirtyFile); statErr != nil {
		t.Fatalf("脏 worktree 中的未提交文件绝不可丢失: %v", statErr)
	}
	// 测试收尾手动清理。
	_ = os.Remove(dirtyFile)
	_ = RemoveAgentWorktree(ctx, wtDirtyPath)

	// 3. 非 Git 目录请求 workspace="worktree" -> 快速降级回 inherit 并在元数据注明降级原因。
	startFallback, err := solo.backend.StartAgent(authCtx, &nervv1alpha1.StartAgentRequest{
		OpKey:            &nervv1.OpKey{Issuer: "solo-wt", SubjectId: "human:alice", TargetScope: "solo-wt/swarm/" + swarmID, OpId: "op-wt-fallback"},
		SwarmId:          swarmID,
		Name:             "wt-fallback",
		Role:             "worker",
		WorkDir:          nonGitDir,
		WorkspaceBinding: &nervv1.WorkspaceBinding{WorktreeId: "worktree"},
	})
	if err != nil {
		t.Fatalf("非 Git 目录 worktree 降级应成功启动: %v", err)
	}
	fbAg := startFallback.GetAgent()
	fbTokens := fbAg.GetDisplayMeta().GetTokens()
	if fbTokens[metaKeyWorkspaceMode] != WorkspaceModeInherit ||
		fbTokens[metaKeyWorkspaceRequested] != WorkspaceModeWorktree ||
		strings.TrimSpace(fbTokens[metaKeyWorkspaceFallbackReason]) == "" {
		t.Fatalf("降级元数据不完整: %+v", fbTokens)
	}
	if fbAg.GetWorkspaceBinding() != nil {
		t.Fatalf("降级后应清除占位 WorkspaceBinding，实际: %+v", fbAg.GetWorkspaceBinding())
	}
	if sp, ok := drv.SpawnSpecFor(fbAg.GetInstanceId()); !ok || sp.WorkDir != nonGitDir {
		t.Fatalf("降级后驱动应使用原始目录 %q，实际: %+v", nonGitDir, sp)
	}
}

func TestPickPreferredCodingHarness(t *testing.T) {
	cases := []struct {
		name  string
		avail []string
		want  string
	}{
		{"空列表兜底sdk", nil, "sdk"},
		{"纯sdk节点保持sdk", []string{"sdk"}, "sdk"},
		{"全量列表优先codex", []string{"sdk", "pi", "opencode", "antigravity", "claude", "codex"}, "codex"},
		{"无codex选claude", []string{"sdk", "pi", "opencode", "antigravity", "claude"}, "claude"},
		{"无codex与claude选antigravity", []string{"sdk", "pi", "opencode", "antigravity"}, "antigravity"},
		{"无前三选opencode", []string{"sdk", "pi", "opencode"}, "opencode"},
		{"仅有pi选pi", []string{"sdk", "pi"}, "pi"},
	}
	for _, tc := range cases {
		if got := PickPreferredCodingHarness(tc.avail); got != tc.want {
			t.Errorf("%s: PickPreferredCodingHarness(%v) = %q, want %q", tc.name, tc.avail, got, tc.want)
		}
	}
}

func TestStartAgent_SmartDefaultsInheritanceAndMultiNode(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	const (
		authID    = "hub-defaults"
		ownerID   = "owner_alice"
		subjectID = "human:alice"
		nodeAID   = "node-def-a"
		nodeBID   = "node-def-b"
	)

	tmp := t.TempDir()
	workDirA := initTempGitRepo(t, filepath.Join(tmp, "repo-a"))

	hub, err := StartHub(ctx, CommonFlags{
		DataDir:              filepath.Join(tmp, "hub"),
		ListenAddr:           "127.0.0.1:0",
		TCBListenAddr:        "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		LeafListenAddr:       "127.0.0.1:0",
		AuthorityID:          authID,
		NodeID:               "hub-def-main",
		OwnerID:              ownerID,
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	})
	if err != nil {
		t.Fatalf("StartHub 失败: %v", err)
	}
	defer hub.Close(context.Background())

	drvACodex := newScenarioDriver("codex", nil)
	drvAClaude := newScenarioDriver("claude", nil)
	drvASDK := newScenarioDriver("sdk", nil)
	regA := shared.NewRegistry()
	for name, d := range map[string]spi.HarnessDriver{"codex": drvACodex, "claude": drvAClaude, "sdk": drvASDK} {
		if err := regA.Register(name, d); err != nil {
			t.Fatal(err)
		}
	}
	nodeA, err := StartNode(ctx, CommonFlags{
		DataDir:              filepath.Join(tmp, "node-a"),
		ListenAddr:           "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		HubNATSURL:           hub.LeafURL,
		AuthorityID:          authID,
		NodeID:               nodeAID,
		OwnerID:              ownerID,
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
		BeaconInterval:       150 * time.Millisecond,
	}, regA)
	if err != nil {
		t.Fatalf("StartNode(A) 失败: %v", err)
	}
	defer nodeA.Close(context.Background())

	drvBClaude := newScenarioDriver("claude", nil)
	drvBSDK := newScenarioDriver("sdk", nil)
	regB := shared.NewRegistry()
	for name, d := range map[string]spi.HarnessDriver{"claude": drvBClaude, "sdk": drvBSDK} {
		if err := regB.Register(name, d); err != nil {
			t.Fatal(err)
		}
	}
	nodeB, err := StartNode(ctx, CommonFlags{
		DataDir:              filepath.Join(tmp, "node-b"),
		ListenAddr:           "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		HubNATSURL:           hub.LeafURL,
		AuthorityID:          authID,
		NodeID:               nodeBID,
		OwnerID:              ownerID,
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
		BeaconInterval:       150 * time.Millisecond,
	}, regB)
	if err != nil {
		t.Fatalf("StartNode(B) 失败: %v", err)
	}
	defer nodeB.Close(context.Background())

	httpCli := &http.Client{Timeout: 10 * time.Second}
	hubMesh := nervv1connect.NewMeshServiceClient(httpCli, hub.ListenURL)
	hubSwarm := nervv1connect.NewSwarmServiceClient(httpCli, hub.ListenURL)
	hubLife := nervv1alpha1connect.NewAgentLifecycleServiceClient(httpCli, hub.ListenURL)
	tcbInbox := nervv1connect.NewInboxServiceClient(httpCli, hub.TCBListenURL)

	// 等待两节点上报各自可用 Harness 并将两节点审批为 ACTIVE。
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var na, nb nervv1.Node
		if hub.backend.getProtoKV(ctx, kvBucketNodes, nodeAID, &na) == nil &&
			hub.backend.getProtoKV(ctx, kvBucketNodes, nodeBID, &nb) == nil &&
			len(na.GetBeacon().GetHarnesses()) >= 3 &&
			len(nb.GetBeacon().GetHarnesses()) >= 2 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	for _, nid := range []string{nodeAID, nodeBID} {
		upd, err := hubMesh.UpdateNodeState(ctx, withIdentity(connect.NewRequest(&nervv1.UpdateNodeStateRequest{
			OpKey:       &nervv1.OpKey{Issuer: authID, SubjectId: subjectID, TargetScope: authID + "/node/" + nid, OpId: "act-" + nid},
			NodeId:      nid,
			TargetState: nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE,
		}), authID, subjectID, ownerID))
		if err != nil || upd.Msg.GetPendingCardId() == "" {
			t.Fatalf("UpdateNodeState(%s) 失败: resp=%+v err=%v", nid, upd, err)
		}
		if _, err := tcbInbox.DecideCard(ctx, withIdentity(connect.NewRequest(&nervv1.DecideCardRequest{
			OpKey:            &nervv1.OpKey{Issuer: authID, SubjectId: subjectID, TargetScope: authID + "/card/" + upd.Msg.GetPendingCardId(), OpId: "dec-" + nid},
			CardId:           upd.Msg.GetPendingCardId(),
			ExpectedCardRev:  1,
			DecisionOptionId: "approve",
		}), authID, subjectID, ownerID)); err != nil {
			t.Fatalf("DecideCard(%s) 失败: %v", nid, err)
		}
	}

	proj, err := hub.EnsureProjectForWorkDir(ctx, ownerID, workDirA)
	if err != nil {
		t.Fatalf("EnsureProjectForWorkDir 失败: %v", err)
	}
	swResp, err := hubSwarm.StartSwarm(ctx, withIdentity(connect.NewRequest(&nervv1.StartSwarmRequest{
		OpKey:             &nervv1.OpKey{Issuer: authID, SubjectId: subjectID, TargetScope: authID + "/swarm/init", OpId: "op-sw-def"},
		ProjectId:         proj.GetProjectId(),
		InitialBriefTitle: "Smart Defaults Swarm",
	}), authID, subjectID, ownerID))
	if err != nil {
		t.Fatalf("StartSwarm 失败: %v", err)
	}
	swarmID := swResp.Msg.GetSwarm().GetSwarmId()

	// 1. 人类未指定 harness/permission_mode：
	//    - Node A（codex+claude+sdk）worker 自动择优 codex + AUTO_WORKSPACE；
	//    - Node B（claude+sdk）verifier 自动择优 claude + READ_ONLY；
	//    - 两者跨节点均自动透传 project_id 与 node_id。
	autoA, err := hubLife.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:   &nervv1.OpKey{Issuer: authID, SubjectId: subjectID, TargetScope: authID + "/swarm/" + swarmID, OpId: "op-auto-a"},
		SwarmId: swarmID,
		NodeId:  nodeAID,
		Name:    "auto-worker-a",
		Role:    "worker",
	}), authID, subjectID, ownerID))
	if err != nil {
		t.Fatalf("StartAgent(auto-worker-a) 失败: %v", err)
	}
	if autoA.Msg.GetAgent().GetHarness() != "codex" {
		t.Fatalf("Node A 未传 harness 应按优先级自动选 codex，实际 %q", autoA.Msg.GetAgent().GetHarness())
	}
	if sp, ok := drvACodex.SpawnSpecFor(autoA.Msg.GetAgent().GetInstanceId()); !ok || sp.PermissionMode != nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE {
		t.Fatalf("worker 未传 permission_mode 应默认 AUTO_WORKSPACE，实际: %+v", sp)
	}
	if recA, err := nodeA.Runtime.Runner.GetAgent(ctx, autoA.Msg.GetAgent().GetAgentId()); err != nil ||
		recA.Agent.GetDisplayMeta().GetTokens()[metaKeyProjectID] != proj.GetProjectId() ||
		recA.Agent.GetNodeId() != nodeAID {
		t.Fatalf("跨节点 Node A AgentRecord 必须透传 project_id 与 node_id: rec=%+v err=%v", recA, err)
	}

	autoB, err := hubLife.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:   &nervv1.OpKey{Issuer: authID, SubjectId: subjectID, TargetScope: authID + "/swarm/" + swarmID, OpId: "op-auto-b"},
		SwarmId: swarmID,
		NodeId:  nodeBID,
		Name:    "auto-verifier-b",
		Role:    "verifier",
	}), authID, subjectID, ownerID))
	if err != nil {
		t.Fatalf("StartAgent(auto-verifier-b) 失败: %v", err)
	}
	if autoB.Msg.GetAgent().GetHarness() != "claude" {
		t.Fatalf("Node B（无 codex）未传 harness 应自动选 claude，实际 %q", autoB.Msg.GetAgent().GetHarness())
	}
	if sp, ok := drvBClaude.SpawnSpecFor(autoB.Msg.GetAgent().GetInstanceId()); !ok || sp.PermissionMode != nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY {
		t.Fatalf("verifier 未传 permission_mode 应默认 READ_ONLY，实际: %+v", sp)
	}
	if recB, err := nodeB.Runtime.Runner.GetAgent(ctx, autoB.Msg.GetAgent().GetAgentId()); err != nil ||
		recB.Agent.GetDisplayMeta().GetTokens()[metaKeyProjectID] != proj.GetProjectId() ||
		recB.Agent.GetNodeId() != nodeBID {
		t.Fatalf("跨节点 Node B AgentRecord 必须透传 project_id 与 node_id: rec=%+v err=%v", recB, err)
	}

	// 2. 启动 Node A 领路 Coordinator（claude + claude-opus-4-6 + high + workDirA + FULL_AUTO），
	//    通过 MCP swarm_ctl(add) 零参数继承派生子 Worker / Verifier / 跨 Harness Worker / 跨节点 Worker。
	coordResp, err := hubLife.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:          &nervv1.OpKey{Issuer: authID, SubjectId: subjectID, TargetScope: authID + "/swarm/" + swarmID, OpId: "op-coord-a"},
		SwarmId:        swarmID,
		NodeId:         nodeAID,
		Name:           "lead-coord",
		Role:           "coordinator",
		Harness:        "claude",
		Model:          "claude-opus-4-6",
		Effort:         "high",
		WorkDir:        workDirA,
		PermissionMode: nervv1alpha1.PermissionMode_PERMISSION_MODE_FULL_AUTO,
	}), authID, subjectID, ownerID))
	if err != nil {
		t.Fatalf("StartAgent(lead-coord) 失败: %v", err)
	}
	coordSp, ok := drvAClaude.SpawnSpecFor(coordResp.Msg.GetAgent().GetInstanceId())
	if !ok || coordSp.McpEndpointURL == "" {
		t.Fatalf("未捕获 Coordinator MCP URL: %+v", coordSp)
	}

	// 2a. 同 Swarm 零参数 swarm_ctl(add) -> 完整继承 node_id/harness/model/effort/work_dir/permission_mode。
	code, addWorker, raw, err := callMCPTool(ctx, httpCli, coordSp.McpEndpointURL, "swarm_ctl", map[string]any{
		"action": "add",
		"name":   "inherited-worker",
		"brief":  "继承 Coordinator 全部默认参数",
	})
	if err != nil || code != http.StatusOK {
		t.Fatalf("swarm_ctl(add inherited-worker) 失败: code=%d err=%v raw=%s", code, err, raw)
	}
	w1ID, _ := addWorker["agent_id"].(string)
	w1Rec, err := nodeA.Runtime.Runner.GetAgent(ctx, w1ID)
	if err != nil {
		t.Fatalf("未找到 inherited-worker: %v", err)
	}
	if w1Rec.Agent.GetNodeId() != nodeAID ||
		w1Rec.Agent.GetHarness() != "claude" ||
		w1Rec.Agent.GetModel() != "claude-opus-4-6" ||
		w1Rec.Effort != "high" ||
		w1Rec.WorkDir != workDirA ||
		w1Rec.PermissionMode != nervv1alpha1.PermissionMode_PERMISSION_MODE_FULL_AUTO ||
		w1Rec.Agent.GetDisplayMeta().GetTokens()[metaKeyProjectID] != proj.GetProjectId() {
		t.Fatalf("inherited-worker 继承结果不符: agent=%+v rec={wd=%q eff=%q perm=%v}", w1Rec.Agent, w1Rec.WorkDir, w1Rec.Effort, w1Rec.PermissionMode)
	}

	// 2b. role=verifier 不传 permission_mode -> 默认 READ_ONLY（不继承 Coordinator 的 FULL_AUTO）。
	code, addVer, raw, err := callMCPTool(ctx, httpCli, coordSp.McpEndpointURL, "swarm_ctl", map[string]any{
		"action": "add",
		"name":   "inherited-verifier",
		"role":   "verifier",
		"brief":  "仅读审查",
	})
	if err != nil || code != http.StatusOK {
		t.Fatalf("swarm_ctl(add inherited-verifier) 失败: code=%d err=%v raw=%s", code, err, raw)
	}
	verRec, err := nodeA.Runtime.Runner.GetAgent(ctx, addVer["agent_id"].(string))
	if err != nil {
		t.Fatalf("未找到 inherited-verifier: %v", err)
	}
	if verRec.PermissionMode != nervv1alpha1.PermissionMode_PERMISSION_MODE_READ_ONLY ||
		verRec.Agent.GetHarness() != "claude" ||
		verRec.Agent.GetModel() != "claude-opus-4-6" ||
		verRec.WorkDir != workDirA {
		t.Fatalf("verifier 权限/继承结果不符: agent=%+v perm=%v wd=%q", verRec.Agent, verRec.PermissionMode, verRec.WorkDir)
	}

	// 2c. 显式切换 harness=codex 且不传 model/effort -> 不误继承 claude 的 model/effort。
	code, addCodex, raw, err := callMCPTool(ctx, httpCli, coordSp.McpEndpointURL, "swarm_ctl", map[string]any{
		"action":  "add",
		"name":    "cross-harness-worker",
		"harness": "codex",
		"brief":   "异构 Harness 任务",
	})
	if err != nil || code != http.StatusOK {
		t.Fatalf("swarm_ctl(add cross-harness-worker) 失败: code=%d err=%v raw=%s", code, err, raw)
	}
	codexRec, err := nodeA.Runtime.Runner.GetAgent(ctx, addCodex["agent_id"].(string))
	if err != nil {
		t.Fatalf("未找到 cross-harness-worker: %v", err)
	}
	if codexRec.Agent.GetHarness() != "codex" || codexRec.Agent.GetModel() != "" || codexRec.Effort != "" {
		t.Fatalf("跨 Harness 不应错误继承调用方 model/effort: harness=%q model=%q effort=%q",
			codexRec.Agent.GetHarness(), codexRec.Agent.GetModel(), codexRec.Effort)
	}

	// 2d. 跨节点显式指定 node_id=nodeBID 且省略 work_dir -> 不把 Node A 本地目录强塞给 Node B，并继承 Node B 支持的 claude。
	code, addRemoteB, raw, err := callMCPTool(ctx, httpCli, coordSp.McpEndpointURL, "swarm_ctl", map[string]any{
		"action":  "add",
		"node_id": nodeBID,
		"name":    "remote-b-worker",
		"brief":   "在 Node B 执行",
	})
	if err != nil || code != http.StatusOK {
		t.Fatalf("swarm_ctl(add remote-b-worker) 失败: code=%d err=%v raw=%s", code, err, raw)
	}
	remRec, err := nodeB.Runtime.Runner.GetAgent(ctx, addRemoteB["agent_id"].(string))
	if err != nil {
		t.Fatalf("未找到 Node B 上的 remote-b-worker: %v", err)
	}
	if remRec.Agent.GetNodeId() != nodeBID || remRec.Agent.GetHarness() != "claude" || remRec.WorkDir == workDirA {
		t.Fatalf("跨节点继承不符预期: node=%q harness=%q workDir=%q (不应等于 Node A %q)",
			remRec.Agent.GetNodeId(), remRec.Agent.GetHarness(), remRec.WorkDir, workDirA)
	}
}

func TestBuildSwarmConsoleURL(t *testing.T) {
	if got := BuildSwarmConsoleURL("http://127.0.0.1:7420/", "swarm_abc"); got != "http://127.0.0.1:7420/chat/swarm_abc" {
		t.Fatalf("BuildSwarmConsoleURL 不符: %q", got)
	}
	if got := BuildSwarmConsoleURL("", "swarm_abc"); got != "" {
		t.Fatalf("空 webBase 应返回空字符串: %q", got)
	}
	if got := BuildSwarmConsoleURL("https://nerv.example.com", ""); got != "https://nerv.example.com" {
		t.Fatalf("空 swarmID 应返回规范根地址: %q", got)
	}
}

func TestEnsureProjectForWorkDir_IdempotentAndGitRoot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	tmp := t.TempDir()
	repoRoot := initTempGitRepo(t, filepath.Join(tmp, "alpha-service"))
	subDir := filepath.Join(repoRoot, "cmd", "server")
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatal(err)
	}
	plainDir := filepath.Join(tmp, "notes-dir")
	if err := os.MkdirAll(plainDir, 0o755); err != nil {
		t.Fatal(err)
	}

	reg := shared.NewRegistry()
	_ = reg.Register("sdk", fakedriver.NewFakeDriver(fakedriver.Config{DriverName: "sdk"}))
	solo, err := StartStandalone(ctx, CommonFlags{
		DataDir:              filepath.Join(tmp, "data"),
		ListenAddr:           "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		AuthorityID:          "solo-proj",
		NodeID:               "node-proj-1",
		OwnerID:              "owner_alice",
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	}, reg)
	if err != nil {
		t.Fatalf("StartStandalone 失败: %v", err)
	}
	defer solo.Close(context.Background())

	// 1. 并发从 repoRoot 与 subDir 调用：必须幂等收敛到同一个 Project。
	var wg sync.WaitGroup
	ids := make([]string, 4)
	dirs := []string{repoRoot, subDir, repoRoot, subDir}
	for i := range dirs {
		wg.Add(1)
		go func(idx int, dir string) {
			defer wg.Done()
			p, pErr := solo.EnsureProjectForWorkDir(ctx, "owner_alice", dir)
			if pErr != nil {
				t.Errorf("并发 EnsureProjectForWorkDir[%d] 失败: %v", idx, pErr)
				return
			}
			ids[idx] = p.GetProjectId()
		}(i, dirs[i])
	}
	wg.Wait()
	for i := 1; i < len(ids); i++ {
		if ids[0] == "" || ids[i] != ids[0] {
			t.Fatalf("并发 EnsureProjectForWorkDir 未保持幂等: %v", ids)
		}
	}

	pGit, err := solo.EnsureProjectForWorkDir(ctx, "owner_alice", subDir)
	if err != nil {
		t.Fatal(err)
	}
	if pGit.GetName() != "alpha-service" || pGit.GetProjectId() != ids[0] || !strings.Contains(pGit.GetForumScopeRef(), pGit.GetProjectId()) {
		t.Fatalf("Git 项目元信息不符: %+v", pGit)
	}

	// 2. 非 Git 目录同样按目录名归一化并幂等复用。
	pPlain1, err := solo.EnsureProjectForWorkDir(ctx, "owner_alice", plainDir)
	if err != nil {
		t.Fatal(err)
	}
	pPlain2, err := solo.EnsureProjectForWorkDir(ctx, "owner_alice", plainDir)
	if err != nil {
		t.Fatal(err)
	}
	if pPlain1.GetProjectId() != pPlain2.GetProjectId() || pPlain1.GetName() != "notes-dir" {
		t.Fatalf("非 Git 目录项目未幂等复用: p1=%+v p2=%+v", pPlain1, pPlain2)
	}

	// 3. 手动创建的同名无路径项目（如 Web Console CreateProject）可按名称归一化复用。
	authCtx := gateway.WithAuthContext(ctx, gateway.AuthContext{
		Principal: &nervv1.Principal{Issuer: "solo-proj", SubjectId: "human:alice", OwnerId: "owner_alice"},
	})
	manualResp, err := solo.backend.CreateProject(authCtx, &nervv1.CreateProjectRequest{
		OpKey: &nervv1.OpKey{Issuer: "solo-proj", SubjectId: "human:alice", TargetScope: "solo-proj/project", OpId: "op-manual-proj"},
		Name:  "Manual-App",
	})
	if err != nil {
		t.Fatal(err)
	}
	manualDir := filepath.Join(tmp, "manual-app")
	if err := os.MkdirAll(manualDir, 0o755); err != nil {
		t.Fatal(err)
	}
	pMatched, err := solo.EnsureProjectForWorkDir(ctx, "owner_alice", manualDir)
	if err != nil {
		t.Fatal(err)
	}
	if pMatched.GetProjectId() != manualResp.GetProject().GetProjectId() {
		t.Fatalf("同名无路径项目应被自动复用: got=%s want=%s", pMatched.GetProjectId(), manualResp.GetProject().GetProjectId())
	}
}

func TestAttachExternalCoordinator_AndPromoteSessionHonesty(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	tmp := t.TempDir()
	repoDir := initTempGitRepo(t, filepath.Join(tmp, "ext-repo"))

	drvClaude := newScenarioDriver("claude", nil)
	drvSDK := newScenarioDriver("sdk", nil)
	reg := shared.NewRegistry()
	if err := reg.Register("claude", drvClaude); err != nil {
		t.Fatal(err)
	}
	if err := reg.Register("sdk", drvSDK); err != nil {
		t.Fatal(err)
	}

	solo, err := StartStandalone(ctx, CommonFlags{
		DataDir:              filepath.Join(tmp, "solo"),
		ListenAddr:           "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		AuthorityID:          "solo-ext",
		NodeID:               "node-ext-1",
		OwnerID:              "owner_alice",
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	}, reg)
	if err != nil {
		t.Fatalf("StartStandalone 失败: %v", err)
	}
	defer solo.Close(context.Background())

	// 1. 外部活 Agent 一键原地绑定为真实 Coordinator（自动创建 Project + Swarm + kvBucketAgents 记录 + MCP 令牌 + ConsoleURL）。
	sess, err := solo.AttachExternalCoordinator(ctx, ExternalCoordinatorRequest{
		OwnerID:        "owner_alice",
		WorkDir:        repoDir,
		Harness:        "claude",
		Model:          "claude-sonnet-4-6",
		Effort:         "medium",
		PermissionMode: nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE,
	})
	if err != nil {
		t.Fatalf("AttachExternalCoordinator 失败: %v", err)
	}
	if sess.ProjectID == "" || sess.SwarmID == "" || sess.AgentID == "" || sess.NodeID != "node-ext-1" {
		t.Fatalf("ExternalCoordinatorSession 关键字段缺失: %+v", sess)
	}
	wantURL := BuildSwarmConsoleURL(solo.ListenURL, sess.SwarmID)
	if sess.ConsoleURL != wantURL {
		t.Fatalf("ConsoleURL 不符: got=%q want=%q", sess.ConsoleURL, wantURL)
	}
	if sess.Coordinator.GetOwnership() != nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED ||
		sess.Coordinator.GetDisplayMeta().GetTokens()[metaKeyExternalHost] != "true" ||
		sess.Coordinator.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING {
		t.Fatalf("外部 Coordinator 语义标注不符: %+v", sess.Coordinator)
	}
	if sess.MCPBaseURL == "" {
		t.Fatal("本地 Standalone 应为外部 Coordinator 签发真实 MCP 能力前缀")
	}

	// 2. 通过外部 Coordinator 的 MCP 能力路径直接调用 swarm_ctl(add)，零参数继承其 work_dir/harness/model/effort/permission_mode/project_id！
	httpCli := &http.Client{Timeout: 10 * time.Second}
	gatekeeperURL := strings.TrimRight(sess.MCPBaseURL, "/") + mcp.PathGatekeeper
	code, addRes, raw, err := callMCPTool(ctx, httpCli, gatekeeperURL, "swarm_ctl", map[string]any{
		"action": "add",
		"name":   "ext-spawned-worker",
		"brief":  "由外部 Coordinator 原地拉起的 Worker",
	})
	if err != nil || code != http.StatusOK {
		t.Fatalf("外部 Coordinator 调 swarm_ctl(add) 失败: code=%d err=%v raw=%s", code, err, raw)
	}
	workerID, _ := addRes["agent_id"].(string)
	wRec, err := solo.Runtime.Runner.GetAgent(ctx, workerID)
	if err != nil {
		t.Fatalf("未找到外部 Coordinator 拉起的 Worker: %v", err)
	}
	if wRec.Agent.GetSwarmId() != sess.SwarmID ||
		wRec.Agent.GetHarness() != "claude" ||
		wRec.Agent.GetModel() != "claude-sonnet-4-6" ||
		wRec.Effort != "medium" ||
		wRec.WorkDir != repoDir ||
		wRec.PermissionMode != nervv1alpha1.PermissionMode_PERMISSION_MODE_AUTO_WORKSPACE ||
		wRec.Agent.GetDisplayMeta().GetTokens()[metaKeyProjectID] != sess.ProjectID {
		t.Fatalf("外部 Coordinator 拉起的 Worker 未完整继承默认参数: agent=%+v rec={wd=%q eff=%q perm=%v}",
			wRec.Agent, wRec.WorkDir, wRec.Effort, wRec.PermissionMode)
	}

	// 3. 对外部宿主 Coordinator 调用 STEER 必须诚实报 UNSUPPORTED_FEATURE；调用 RETIRE 必须正常置 DEAD 并吊销 MCP 令牌。
	authCtx := gateway.WithAuthContext(ctx, gateway.AuthContext{
		Principal: &nervv1.Principal{Issuer: "solo-ext", SubjectId: "human:alice", OwnerId: "owner_alice"},
	})
	if _, err := solo.backend.ControlAgent(authCtx, &nervv1.ControlAgentRequest{
		OpKey:     &nervv1.OpKey{Issuer: "solo-ext", SubjectId: "human:alice", TargetScope: "solo-ext/agent/" + sess.AgentID, OpId: "op-ext-steer"},
		AgentId:   sess.AgentID,
		Action:    nervv1.AgentControlAction_AGENT_CONTROL_ACTION_STEER,
		SteerBody: "ping",
	}); spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_FEATURE {
		t.Fatalf("外部宿主 Coordinator 调 STEER 必须返回 UNSUPPORTED_FEATURE，实际: %v", err)
	}
	retResp, err := solo.backend.ControlAgent(authCtx, &nervv1.ControlAgentRequest{
		OpKey:   &nervv1.OpKey{Issuer: "solo-ext", SubjectId: "human:alice", TargetScope: "solo-ext/agent/" + sess.AgentID, OpId: "op-ext-retire"},
		AgentId: sess.AgentID,
		Action:  nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RETIRE,
	})
	if err != nil || retResp.GetAgent().GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_DEAD {
		t.Fatalf("外部宿主 Coordinator 调 RETIRE 失败: resp=%+v err=%v", retResp, err)
	}
	if solo.backend.mcpProxy.HasAgent(sess.AgentID) {
		t.Fatal("外部宿主 Coordinator 退役后必须吊销 MCP 令牌")
	}

	// 4. PromoteSession 修正验证：诚实标注 external_host=true / OWNERSHIP_MODE_BRIDGED / ConsoleURL，不再塞不可操作假记录。
	promResp, err := solo.backend.PromoteSession(authCtx, &nervv1.PromoteSessionRequest{
		OpKey:         &nervv1.OpKey{Issuer: "solo-ext", SubjectId: "human:alice", TargetScope: "solo-ext/promote", OpId: "op-prom-honest"},
		ProjectId:     sess.ProjectID,
		SourceAgentId: workerID,
	})
	if err != nil {
		t.Fatalf("PromoteSession 失败: %v", err)
	}
	pCoord := promResp.GetCoordinator()
	if pCoord.GetOwnership() != nervv1.OwnershipMode_OWNERSHIP_MODE_BRIDGED ||
		pCoord.GetDisplayMeta().GetTokens()[metaKeyExternalHost] != "true" ||
		pCoord.GetHarness() != "claude" ||
		pCoord.GetDisplayMeta().GetTokens()[metaKeyConsoleURL] == "" ||
		promResp.GetOriginalSessionLinked() {
		t.Fatalf("PromoteSession 应诚实复用外部宿主绑定语义: resp=%+v", promResp)
	}
}

func TestWorktree_CrossNodeAndHubExternalCoordinator(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	tmp := t.TempDir()
	repoDir := initTempGitRepo(t, filepath.Join(tmp, "remote-repo"))

	// 纯 sdk 节点保持自然回落 sdk，且支持跨节点 worktree 隔离、Kill 清理与 Hub 外部 Coordinator 绑定。
	drvB := newScenarioDriver("sdk", nil)
	regB := shared.NewRegistry()
	if err := regB.Register("sdk", drvB); err != nil {
		t.Fatal(err)
	}
	c := startScenarioCluster(t, ctx, scenarioClusterOpts{
		authID:       "hub-wt-remote",
		nodeBDrivers: regB,
	})

	// 1. Hub 侧原地绑定外部 Coordinator（省略 node_id / project_id / swarm_id）：自动选首个在线 ACTIVE 节点并创建项目与 Swarm。
	sess, err := c.hub.AttachExternalCoordinator(ctx, ExternalCoordinatorRequest{
		OwnerID: c.ownerID,
		WorkDir: repoDir,
		Harness: "sdk",
	})
	if err != nil {
		t.Fatalf("Hub AttachExternalCoordinator 失败: %v", err)
	}
	if sess.NodeID == "" || sess.NodeID == c.hub.Config.NodeID {
		t.Fatalf("Hub 外部 Coordinator 应回退至在线工作节点而非 Hub 自身: %+v", sess)
	}
	if sess.ConsoleURL != BuildSwarmConsoleURL(c.hub.ListenURL, sess.SwarmID) {
		t.Fatalf("Hub ConsoleURL 不符: %q", sess.ConsoleURL)
	}

	// 2. 跨节点 StartAgent（省略 harness -> 纯 sdk 节点自然落 sdk；workspace="worktree" -> 在目标节点派生独立工作树）。
	startResp, err := c.lifeCli.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:            c.nextOpKey(c.authorityID+"/swarm/"+sess.SwarmID, "op-remote-wt"),
		SwarmId:          sess.SwarmID,
		NodeId:           c.nodeBID,
		Name:             "remote-wt-worker",
		Role:             "worker",
		WorkDir:          repoDir,
		WorkspaceBinding: &nervv1.WorkspaceBinding{WorktreeId: "worktree"},
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("跨节点 StartAgent(worktree) 失败: %v", err)
	}
	ag := startResp.Msg.GetAgent()
	if ag.GetHarness() != "sdk" {
		t.Fatalf("纯 sdk 节点未传 harness 应自然兜底 sdk，实际 %q", ag.GetHarness())
	}
	tokens := ag.GetDisplayMeta().GetTokens()
	wtPath := tokens[metaKeyWorktreePath]
	if wtPath == "" || tokens[metaKeyWorkspaceMode] != WorkspaceModeWorktree || tokens[metaKeyProjectID] != sess.ProjectID {
		t.Fatalf("跨节点 worktree/project_id 元数据异常: %+v", tokens)
	}

	// 3. 跨节点 Kill 自动在目标 Node B 清理干净的托管 worktree，并将 removed 状态回写至 Hub KV。
	killResp, err := c.swarmCli.ControlAgent(ctx, withIdentity(connect.NewRequest(&nervv1.ControlAgentRequest{
		OpKey:   c.nextOpKey(c.authorityID+"/agent/"+ag.GetAgentId(), "op-remote-wt-kill"),
		AgentId: ag.GetAgentId(),
		Action:  nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("跨节点 ControlAgent(KILL) 失败: %v", err)
	}
	if killResp.Msg.GetAgent().GetDisplayMeta().GetTokens()[metaKeyWorktreeCleanup] != "removed" {
		t.Fatalf("跨节点 Kill 干净 worktree 应回报 removed，实际: %+v", killResp.Msg.GetAgent().GetDisplayMeta().GetTokens())
	}
	if _, statErr := os.Stat(wtPath); !os.IsNotExist(statErr) {
		t.Fatalf("跨节点 Kill 后目标节点 worktree 目录应已被移除: %s", wtPath)
	}
}
