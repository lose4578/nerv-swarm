// Package archtest 实现 nerv-swarm 静态架构守卫测试（仅含 *_test.go，零生产二进制依赖）。
// 强制执行：
//  1. vnext/core、vnext/worktree、vnext/skills、vnext/launcher 100% 纯 Go 标准库（零第三方依赖、零 internal/pkg 耦合）；
//  2. 两条严格窄桥（storage -> localstore；transport -> nats）；
//  3. vnext/launcher 协议读路径禁用 bufio.Scanner；
//  4. cmd/nerv-swarm 发行二进制传递闭包严禁 charm.land / bubbletea / connectrpc / google.golang.org/protobuf / clients/** / testing；
//  5. clients/cli-tui 与 cmd/nerv-board 严格无头隔离；
//  6. 内层包 vnext/{mcp,arbiter,api} 禁止反向导入组合根 vnext/app，且 vnext/mcp 与 vnext/arbiter 零直接互导；
//  7. 未归类生产包硬报错、全部生产包严格无环 DAG 与反僵尸目录守卫。
package archtest

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const modulePath = "github.com/lose4578/nerv-swarm"

// violation 描述一条静态架构违规记录。
type violation struct {
	Rule   string
	File   string
	Detail string
}

func (v violation) String() string {
	return fmt.Sprintf("[%s] %s: %s", v.Rule, v.File, v.Detail)
}

// inDir 执行严格路径段匹配，消除前缀相似目录漏报。
func inDir(pkgDir, dir string) bool {
	return pkgDir == dir || strings.HasPrefix(pkgDir, dir+"/")
}

// pkgRole 表示严格归类后的仓内模块角色（未归类包一律硬报错，绝不静默放行）。
type pkgRole struct {
	Kind      string
	DAGBucket string // 模块级无环 DAG 节点名
}

func classifyPkgDir(pkgDir string) pkgRole {
	switch {
	case inDir(pkgDir, "internal/platform/localstore"):
		return pkgRole{Kind: "LOCALSTORE", DAGBucket: "localstore"}
	case inDir(pkgDir, "vnext/core"):
		return pkgRole{Kind: "VNEXT_CORE", DAGBucket: "vnext/core"}
	case inDir(pkgDir, "vnext/worktree"):
		return pkgRole{Kind: "VNEXT_WORKTREE", DAGBucket: "vnext/worktree"}
	case inDir(pkgDir, "vnext/skills"):
		return pkgRole{Kind: "VNEXT_SKILLS", DAGBucket: "vnext/skills"}
	case inDir(pkgDir, "vnext/launcher"):
		return pkgRole{Kind: "VNEXT_LAUNCHER", DAGBucket: "vnext/launcher"}
	case inDir(pkgDir, "vnext/storage"):
		return pkgRole{Kind: "VNEXT_STORAGE", DAGBucket: "vnext/storage"}
	case inDir(pkgDir, "vnext/transport"):
		return pkgRole{Kind: "VNEXT_TRANSPORT", DAGBucket: "vnext/transport"}
	case inDir(pkgDir, "vnext/mcp"):
		return pkgRole{Kind: "VNEXT_MCP", DAGBucket: "vnext/mcp"}
	case inDir(pkgDir, "vnext/arbiter"):
		return pkgRole{Kind: "VNEXT_ARBITER", DAGBucket: "vnext/arbiter"}
	case inDir(pkgDir, "vnext/api"):
		return pkgRole{Kind: "VNEXT_API", DAGBucket: "vnext/api"}
	case inDir(pkgDir, "vnext/app"):
		return pkgRole{Kind: "VNEXT_APP", DAGBucket: "vnext/app"}
	case inDir(pkgDir, "cmd/nerv-swarm"):
		return pkgRole{Kind: "CMD_NERV_SWARM", DAGBucket: "cmd/nerv-swarm"}
	case inDir(pkgDir, "clients/cli-tui"):
		return pkgRole{Kind: "CLI_TUI", DAGBucket: "clients/cli-tui"}
	case inDir(pkgDir, "cmd/nerv-board"):
		return pkgRole{Kind: "CMD_NERV_BOARD", DAGBucket: "cmd/nerv-board"}
	default:
		return pkgRole{Kind: "UNKNOWN", DAGBucket: "unknown:" + pkgDir}
	}
}

// inspectRepo 扫描指定仓库根目录下的全部 Go 源文件与目录，返回所有架构违规项。
func inspectRepo(root string) ([]violation, error) {
	var violations []violation

	// 1. 反僵尸守卫：禁止已清除的历史重型目录或废弃空壳文件死灰复燃
	zombies := []string{
		"internal/app",
		"internal/collab",
		"internal/drivers",
		"internal/gateway",
		"internal/mesh",
		"internal/policy",
		"internal/runtime",
		"vnext/driverbridge",
		"cmd/nervd",
		"cmd/nervhub",
		"cmd/nervctl",
		"cmd/probe",
		"cmd/nerv-next",
		"pkg/spi",
		"pkg/nervpb",
		"proto",
		"sdk",
		"testkit",
	}
	for _, z := range zombies {
		if _, err := os.Stat(filepath.Join(root, z)); err == nil {
			violations = append(violations, violation{
				Rule:   "ANTI_ZOMBIE",
				File:   z,
				Detail: "检测到已废弃的旧目录或空壳文件重新出现",
			})
		}
	}

	// 模块级有向依赖图（仅统计非测试代码，用于无环 DAG 校验）
	dagEdges := make(map[string]map[string]bool)
	addEdge := func(from, to string) {
		if from == "" || to == "" || from == to {
			return
		}
		if dagEdges[from] == nil {
			dagEdges[from] = make(map[string]bool)
		}
		dagEdges[from][to] = true
	}

	fset := token.NewFileSet()
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			name := d.Name()
			if name == ".git" || name == "testdata" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(d.Name(), ".go") {
			return nil
		}

		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		isTest := strings.HasSuffix(rel, "_test.go")

		pkgDir := filepath.ToSlash(filepath.Dir(rel))
		if inDir(pkgDir, "internal/archtest") {
			return nil
		}

		fileAST, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return fmt.Errorf("解析 Go 文件失败 %s: %w", rel, err)
		}

		fromRole := classifyPkgDir(pkgDir)
		if fromRole.Kind == "UNKNOWN" {
			violations = append(violations, violation{
				Rule:   "UNCLASSIFIED_PACKAGE",
				File:   rel,
				Detail: fmt.Sprintf("目录 %q 未归入 nerv-swarm 架构许可矩阵", pkgDir),
			})
		}

		bufioAliases := make(map[string]bool)
		bufioDotImport := false
		for _, impSpec := range fileAST.Imports {
			imp, uerr := strconv.Unquote(impSpec.Path.Value)
			if uerr != nil {
				return fmt.Errorf("解析 import 字面量失败 %s (%s): %w", rel, impSpec.Path.Value, uerr)
			}
			violations = append(violations, checkImportRules(rel, pkgDir, fromRole, imp)...)
			if !isTest {
				if localSub, ok := strings.CutPrefix(imp, modulePath+"/"); ok {
					toRole := classifyPkgDir(localSub)
					addEdge(fromRole.DAGBucket, toRole.DAGBucket)
				}
			}
			if imp == "bufio" {
				if impSpec.Name == nil {
					bufioAliases["bufio"] = true
				} else if impSpec.Name.Name == "." {
					bufioDotImport = true
				} else if impSpec.Name.Name != "_" {
					bufioAliases[impSpec.Name.Name] = true
				}
			}
		}

		// vnext/launcher 协议读路径严禁使用存在 64KB 单行截断陷阱的 bufio.Scanner
		if !isTest && inDir(pkgDir, "vnext/launcher") && (len(bufioAliases) > 0 || bufioDotImport) {
			ast.Inspect(fileAST, func(n ast.Node) bool {
				switch node := n.(type) {
				case *ast.SelectorExpr:
					ident, ok := node.X.(*ast.Ident)
					if ok && bufioAliases[ident.Name] && (node.Sel.Name == "Scanner" || node.Sel.Name == "NewScanner") {
						violations = append(violations, violation{
							Rule:   "LAUNCHER_NO_BUFIO_SCANNER",
							File:   rel,
							Detail: fmt.Sprintf("执行器协议读路径严禁使用 %s.%s（64KB 单行上限地雷），须改用有界流式读取器", ident.Name, node.Sel.Name),
						})
					}
				case *ast.Ident:
					if bufioDotImport && (node.Name == "Scanner" || node.Name == "NewScanner") {
						violations = append(violations, violation{
							Rule:   "LAUNCHER_NO_BUFIO_SCANNER",
							File:   rel,
							Detail: fmt.Sprintf("执行器协议读路径严禁经点导入使用 bufio.%s（64KB 单行上限地雷）", node.Name),
						})
					}
				}
				return true
			})
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	if cycle := findCycle(dagEdges); len(cycle) > 0 {
		violations = append(violations, violation{
			Rule:   "MODULE_DAG_CYCLE",
			File:   "module-graph",
			Detail: fmt.Sprintf("检测到模块循环依赖: %s", strings.Join(cycle, " -> ")),
		})
	}

	return violations, nil
}

// checkImportRules 对单条 import 语句执行正面许可矩阵与第三方依赖边界校验。
func checkImportRules(relFile, pkgDir string, fromRole pkgRole, imp string) []violation {
	var out []violation
	localSub, isLocal := strings.CutPrefix(imp, modulePath+"/")
	if imp == modulePath {
		isLocal = true
		localSub = ""
	}

	// ---------- 1. 仓内依赖正面许可矩阵 ----------
	if isLocal {
		toRole := classifyPkgDir(localSub)
		if rule, ok := checkLocalAllowMatrix(fromRole, toRole); !ok {
			out = append(out, violation{
				Rule:   rule,
				File:   relFile,
				Detail: fmt.Sprintf("越层依赖拦截：%s(%s) 不允许导入 %s(%s)", pkgDir, fromRole.Kind, imp, toRole.Kind),
			})
		}
		return out
	}

	// ---------- 2. 第三方 / 标准库依赖约束 ----------
	// vnext/core、vnext/worktree、vnext/skills、vnext/launcher：100% 纯 Go 标准库（禁一切外部依赖）
	if fromRole.Kind == "VNEXT_CORE" {
		if isExternalImport(imp) {
			out = append(out, violation{
				Rule:   "VNEXT_CORE_PURE",
				File:   relFile,
				Detail: fmt.Sprintf("vnext/core 仅允许 Go 标准库，禁止导入外部依赖 %s", imp),
			})
		}
		return out
	}
	if fromRole.Kind == "VNEXT_WORKTREE" || fromRole.Kind == "VNEXT_SKILLS" || fromRole.Kind == "VNEXT_LAUNCHER" {
		if isExternalImport(imp) {
			out = append(out, violation{
				Rule:   "VNEXT_PURE_STDLIB",
				File:   relFile,
				Detail: fmt.Sprintf("%s 仅允许 Go 标准库与 vnext/core，禁止导入外部依赖 %s", pkgDir, imp),
			})
		}
		return out
	}

	// vnext/** 与 cmd/nerv-swarm 严禁引入 TUI 框架、ConnectRPC 与 protobuf
	if isSwarmRole(fromRole) && isSwarmForbiddenThirdParty(imp) {
		out = append(out, violation{
			Rule:   "SWARM_FORBIDDEN_THIRD_PARTY",
			File:   relFile,
			Detail: fmt.Sprintf("核心包 %s 严禁导入 %s", pkgDir, imp),
		})
	}

	// NATS 仅允许在 vnext/transport 窄桥内导入
	if isSwarmRole(fromRole) && fromRole.Kind != "VNEXT_TRANSPORT" && isNATSImport(imp) {
		out = append(out, violation{
			Rule:   "BRIDGE_NATS_CONFINED",
			File:   relFile,
			Detail: fmt.Sprintf("仅允许 vnext/transport 桥接 NATS，%s 禁止导入 %s", pkgDir, imp),
		})
	}

	// SQLite 驱动仅允许封装在 internal/platform/localstore 内
	if isSQLiteImport(imp) && fromRole.Kind != "LOCALSTORE" {
		out = append(out, violation{
			Rule:   "SQLITE_CONFINED",
			File:   relFile,
			Detail: fmt.Sprintf("仅允许 internal/platform/localstore 导入 SQLite 驱动，%s 禁止导入 %s", pkgDir, imp),
		})
	}

	// internal/platform/localstore 严禁导入 NATS、ConnectRPC 或 protobuf
	if fromRole.Kind == "LOCALSTORE" && (isNATSImport(imp) || isConnectImport(imp) || isProtobufImport(imp)) {
		out = append(out, violation{
			Rule:   "LOCALSTORE_PURE_BASE",
			File:   relFile,
			Detail: fmt.Sprintf("localstore 底座严禁导入 %s", imp),
		})
	}

	// clients/cli-tui 与 cmd/nerv-board 严格零 ConnectRPC 与 protobuf
	if isClientRole(fromRole) && (isConnectImport(imp) || isProtobufImport(imp)) {
		out = append(out, violation{
			Rule:   "HEADLESS_CLIENT_ISOLATION",
			File:   relFile,
			Detail: fmt.Sprintf("%s 严禁导入 %s", pkgDir, imp),
		})
	}

	return out
}

// checkLocalAllowMatrix 执行仓内模块正面许可矩阵，返回 (违规规则名, 是否放行)。
func checkLocalAllowMatrix(from, to pkgRole) (string, bool) {
	// 单向分层隔离：底层持久化底座（internal/**）严禁反向导入 vnext/**、cmd/** 或 clients/**
	if !isSwarmRole(from) && !isClientRole(from) && (isSwarmRole(to) || isClientRole(to)) {
		return "ONE_WAY_ISOLATION", false
	}

	switch from.Kind {
	case "LOCALSTORE":
		if to.Kind == "LOCALSTORE" {
			return "", true
		}
		return "LOCALSTORE_ZERO_BUSINESS", false

	case "VNEXT_CORE":
		if to.Kind == "VNEXT_CORE" {
			return "", true
		}
		return "VNEXT_CORE_PURE", false

	case "VNEXT_WORKTREE", "VNEXT_SKILLS", "VNEXT_LAUNCHER":
		if to.Kind == from.Kind || to.Kind == "VNEXT_CORE" {
			return "", true
		}
		return "VNEXT_PURE_STDLIB", false

	case "VNEXT_STORAGE":
		if to.Kind == "VNEXT_STORAGE" || to.Kind == "VNEXT_CORE" || to.Kind == "LOCALSTORE" {
			return "", true
		}
		return "VNEXT_BRIDGE_BOUNDARY", false

	case "VNEXT_TRANSPORT":
		if to.Kind == "VNEXT_TRANSPORT" || to.Kind == "VNEXT_CORE" {
			return "", true
		}
		return "VNEXT_BRIDGE_BOUNDARY", false

	case "VNEXT_MCP", "VNEXT_ARBITER", "VNEXT_API":
		if to.Kind == "VNEXT_APP" {
			return "VNEXT_NO_IMPORT_APP", false
		}
		if (from.Kind == "VNEXT_MCP" && to.Kind == "VNEXT_ARBITER") ||
			(from.Kind == "VNEXT_ARBITER" && to.Kind == "VNEXT_MCP") {
			return "VNEXT_MCP_ARBITER_ISOLATION", false
		}
		if isVNextInnerRole(to) {
			return "", true
		}
		return "VNEXT_INNER_BOUNDARY", false

	case "VNEXT_APP":
		if isVNextInnerRole(to) {
			return "", true
		}
		return "VNEXT_INNER_BOUNDARY", false

	case "CMD_NERV_SWARM":
		if to.Kind == "CMD_NERV_SWARM" || isVNextInnerRole(to) {
			return "", true
		}
		return "CMD_SWARM_BOUNDARY", false

	case "CLI_TUI":
		// clients/cli-tui 严格 Headless：仅允许导入自身，严禁 vnext/**、internal/**、pkg/**
		if to.Kind == "CLI_TUI" {
			return "", true
		}
		return "HEADLESS_CLIENT_ISOLATION", false

	case "CMD_NERV_BOARD":
		// cmd/nerv-board 严格 Headless：仅允许导入自身与 clients/cli-tui，严禁 vnext/**、internal/**、pkg/**
		if to.Kind == "CMD_NERV_BOARD" || to.Kind == "CLI_TUI" {
			return "", true
		}
		return "HEADLESS_CLIENT_ISOLATION", false

	default:
		return "UNCLASSIFIED_PACKAGE", false
	}
}

func isVNextInnerRole(r pkgRole) bool {
	switch r.Kind {
	case "VNEXT_CORE", "VNEXT_WORKTREE", "VNEXT_SKILLS", "VNEXT_LAUNCHER",
		"VNEXT_STORAGE", "VNEXT_TRANSPORT",
		"VNEXT_MCP", "VNEXT_ARBITER", "VNEXT_API", "VNEXT_APP":
		return true
	default:
		return false
	}
}

func isSwarmRole(r pkgRole) bool {
	return isVNextInnerRole(r) || r.Kind == "CMD_NERV_SWARM"
}

func isClientRole(r pkgRole) bool {
	return r.Kind == "CLI_TUI" || r.Kind == "CMD_NERV_BOARD"
}

func isExternalImport(imp string) bool {
	first, _, _ := strings.Cut(imp, "/")
	return strings.Contains(first, ".")
}

func isProtobufImport(imp string) bool {
	return imp == "google.golang.org/protobuf" || strings.HasPrefix(imp, "google.golang.org/protobuf/")
}

func isConnectImport(imp string) bool {
	return imp == "connectrpc.com" || strings.HasPrefix(imp, "connectrpc.com/")
}

func isNATSImport(imp string) bool {
	return strings.HasPrefix(imp, "github.com/nats-io/")
}

func isSQLiteImport(imp string) bool {
	return strings.Contains(strings.ToLower(imp), "sqlite")
}

func isSwarmForbiddenThirdParty(imp string) bool {
	return imp == "charm.land" || strings.HasPrefix(imp, "charm.land/") ||
		imp == "github.com/charmbracelet" || strings.HasPrefix(imp, "github.com/charmbracelet/") ||
		isConnectImport(imp) ||
		isProtobufImport(imp)
}

func isSwarmForbiddenTransitiveDep(dep string) bool {
	if isSwarmForbiddenThirdParty(dep) || dep == "testing" {
		return true
	}
	for _, prefix := range []string{
		modulePath + "/clients",
		modulePath + "/cmd/nerv-board",
		modulePath + "/internal/drivers",
		modulePath + "/pkg",
	} {
		if dep == prefix || strings.HasPrefix(dep, prefix+"/") {
			return true
		}
	}
	return false
}

func findCycle(edges map[string]map[string]bool) []string {
	const (
		unvisited = 0
		visiting  = 1
		visited   = 2
	)
	state := make(map[string]int)
	var nodes []string
	for n := range edges {
		nodes = append(nodes, n)
	}
	slices.Sort(nodes)

	var path []string
	var dfs func(u string) []string
	dfs = func(u string) []string {
		state[u] = visiting
		path = append(path, u)
		var nexts []string
		for v := range edges[u] {
			nexts = append(nexts, v)
		}
		slices.Sort(nexts)
		for _, v := range nexts {
			if state[v] == visiting {
				idx := slices.Index(path, v)
				return append(slices.Clone(path[idx:]), v)
			}
			if state[v] == unvisited {
				if c := dfs(v); len(c) > 0 {
					return c
				}
			}
		}
		path = path[:len(path)-1]
		state[u] = visited
		return nil
	}

	for _, n := range nodes {
		if state[n] == unvisited {
			if c := dfs(n); len(c) > 0 {
				return c
			}
		}
	}
	return nil
}

func findRepoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("获取工作目录失败: %v", err)
	}
	repoRoot := filepath.Clean(filepath.Join(wd, "..", ".."))
	if _, err := os.Stat(filepath.Join(repoRoot, "go.mod")); err != nil {
		t.Fatalf("未能定位仓库根目录 go.mod（检查路径 %s）: %v", repoRoot, err)
	}
	return repoRoot
}

// TestRepositoryArchitectureGuard 对真实仓库运行全部静态架构守卫规则（分层矩阵、DAG 无环、零僵尸目录）。
func TestRepositoryArchitectureGuard(t *testing.T) {
	repoRoot := findRepoRoot(t)
	violations, err := inspectRepo(repoRoot)
	if err != nil {
		t.Fatalf("架构扫描异常: %v", err)
	}
	if len(violations) > 0 {
		var lines []string
		for _, v := range violations {
			lines = append(lines, v.String())
		}
		t.Fatalf("仓库存在 %d 处静态架构违规:\n%s", len(violations), strings.Join(lines, "\n"))
	}
}

// TestReleaseBinaryTransitiveClosure 通过 go list -deps 校验纯标准库包与发行二进制的真实传递依赖闭包。
func TestReleaseBinaryTransitiveClosure(t *testing.T) {
	repoRoot := findRepoRoot(t)

	// 1. vnext/core、vnext/worktree、vnext/skills、vnext/launcher 传递依赖闭包必须 100% 纯 Go 标准库（仅允许依赖自身与 vnext/core）
	for _, tc := range []struct {
		pattern string
		self    string
	}{
		{"./vnext/core/...", modulePath + "/vnext/core"},
		{"./vnext/worktree/...", modulePath + "/vnext/worktree"},
		{"./vnext/skills/...", modulePath + "/vnext/skills"},
		{"./vnext/launcher/...", modulePath + "/vnext/launcher"},
	} {
		cmd := exec.Command("go", "list", "-deps", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", tc.pattern)
		cmd.Dir = repoRoot
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("go list -deps %s 失败: %v\n%s", tc.pattern, err, out)
		}
		for _, dep := range strings.Split(strings.TrimSpace(string(out)), "\n") {
			dep = strings.TrimSpace(dep)
			if dep == "" {
				continue
			}
			if dep == tc.self || strings.HasPrefix(dep, tc.self+"/") ||
				dep == modulePath+"/vnext/core" || strings.HasPrefix(dep, modulePath+"/vnext/core/") {
				continue
			}
			t.Fatalf("纯标准库违规：%s 传递依赖闭包禁止引入外部或非纯包 %s", tc.pattern, dep)
		}
	}

	// 2. cmd/nerv-swarm 发行二进制传递闭包：严禁 charm.land / bubbletea / connectrpc / protobuf / clients/** / testing
	cmd := exec.Command("go", "list", "-deps", "./cmd/nerv-swarm")
	cmd.Dir = repoRoot
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list -deps ./cmd/nerv-swarm 失败: %v\n%s", err, out)
	}
	for _, dep := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		dep = strings.TrimSpace(dep)
		if dep == "" {
			continue
		}
		if isSwarmForbiddenTransitiveDep(dep) {
			t.Fatalf("发行入口 cmd/nerv-swarm 传递依赖闭包禁止引入 %s", dep)
		}
	}

	// 3. clients/cli-tui 与 cmd/nerv-board 传递依赖闭包严格 Headless（零 vnext/**、internal/**、pkg/**、connectrpc、protobuf）
	for _, clientPkg := range []string{"./clients/cli-tui/...", "./cmd/nerv-board"} {
		bcmd := exec.Command("go", "list", "-deps", clientPkg)
		bcmd.Dir = repoRoot
		bout, berr := bcmd.CombinedOutput()
		if berr != nil {
			t.Fatalf("go list -deps %s 失败: %v\n%s", clientPkg, berr, bout)
		}
		for _, dep := range strings.Split(strings.TrimSpace(string(bout)), "\n") {
			dep = strings.TrimSpace(dep)
			if dep == "" {
				continue
			}
			if isConnectImport(dep) || isProtobufImport(dep) ||
				strings.HasPrefix(dep, modulePath+"/vnext/") ||
				strings.HasPrefix(dep, modulePath+"/internal/") ||
				strings.HasPrefix(dep, modulePath+"/pkg/") {
				t.Fatalf("Headless 观察窗 %s 传递依赖闭包禁止引入 %s", clientPkg, dep)
			}
		}
	}
}

// TestArchGuardNegativeCounterExamples 通过全量反例验证每条静态架构守卫真实生效。
func TestArchGuardNegativeCounterExamples(t *testing.T) {
	cases := []struct {
		name     string
		relFile  string
		content  string
		wantRule string
	}{
		{
			name:     "vnext/core 禁止导入第三方依赖",
			relFile:  "vnext/core/bad_ext.go",
			content:  "package core\nimport _ \"github.com/google/uuid\"\n",
			wantRule: "VNEXT_CORE_PURE",
		},
		{
			name:     "vnext/core 禁止导入 vnext/launcher",
			relFile:  "vnext/core/bad_launcher.go",
			content:  "package core\nimport _ \"github.com/lose4578/nerv-swarm/vnext/launcher\"\n",
			wantRule: "VNEXT_CORE_PURE",
		},
		{
			name:     "vnext/worktree 禁止导入第三方依赖",
			relFile:  "vnext/worktree/bad_ext.go",
			content:  "package worktree\nimport _ \"github.com/google/uuid\"\n",
			wantRule: "VNEXT_PURE_STDLIB",
		},
		{
			name:     "vnext/skills 禁止导入第三方依赖",
			relFile:  "vnext/skills/bad_ext.go",
			content:  "package skills\nimport _ \"github.com/BurntSushi/toml\"\n",
			wantRule: "VNEXT_PURE_STDLIB",
		},
		{
			name:     "vnext/launcher 禁止导入第三方依赖",
			relFile:  "vnext/launcher/bad_ext.go",
			content:  "package launcher\nimport _ \"github.com/google/uuid\"\n",
			wantRule: "VNEXT_PURE_STDLIB",
		},
		{
			name:     "vnext/launcher 禁止导入 localstore",
			relFile:  "vnext/launcher/bad_ls.go",
			content:  "package launcher\nimport _ \"github.com/lose4578/nerv-swarm/internal/platform/localstore\"\n",
			wantRule: "VNEXT_PURE_STDLIB",
		},
		{
			name:     "vnext/launcher 禁止导入 vnext/storage",
			relFile:  "vnext/launcher/bad_storage.go",
			content:  "package launcher\nimport _ \"github.com/lose4578/nerv-swarm/vnext/storage\"\n",
			wantRule: "VNEXT_PURE_STDLIB",
		},
		{
			name:     "vnext/launcher 禁 bufio.Scanner（含反引号与别名导入）",
			relFile:  "vnext/launcher/bad_scan.go",
			content:  "package launcher\nimport (b `bufio`; \"io\")\nfunc f(r io.Reader){ _ = b.NewScanner(r) }\n",
			wantRule: "LAUNCHER_NO_BUFIO_SCANNER",
		},
		{
			name:     "窄桥越界：vnext/storage 禁止导入 NATS",
			relFile:  "vnext/storage/bad_nats.go",
			content:  "package storage\nimport _ \"github.com/nats-io/nats.go\"\n",
			wantRule: "BRIDGE_NATS_CONFINED",
		},
		{
			name:     "窄桥越界：vnext/storage 禁止导入 vnext/transport",
			relFile:  "vnext/storage/bad_tr.go",
			content:  "package storage\nimport _ \"github.com/lose4578/nerv-swarm/vnext/transport\"\n",
			wantRule: "VNEXT_BRIDGE_BOUNDARY",
		},
		{
			name:     "窄桥越界：vnext/transport 禁止导入 localstore",
			relFile:  "vnext/transport/bad_ls.go",
			content:  "package transport\nimport _ \"github.com/lose4578/nerv-swarm/internal/platform/localstore\"\n",
			wantRule: "VNEXT_BRIDGE_BOUNDARY",
		},
		{
			name:     "vnext/mcp 禁止直接导入 localstore",
			relFile:  "vnext/mcp/bad_ls.go",
			content:  "package mcp\nimport _ \"github.com/lose4578/nerv-swarm/internal/platform/localstore\"\n",
			wantRule: "VNEXT_INNER_BOUNDARY",
		},
		{
			name:     "组合根隔离：vnext/mcp 禁止反向导入 vnext/app",
			relFile:  "vnext/mcp/bad_app.go",
			content:  "package mcp\nimport _ \"github.com/lose4578/nerv-swarm/vnext/app\"\n",
			wantRule: "VNEXT_NO_IMPORT_APP",
		},
		{
			name:     "组合根隔离：vnext/arbiter 禁止反向导入 vnext/app",
			relFile:  "vnext/arbiter/bad_app.go",
			content:  "package arbiter\nimport _ \"github.com/lose4578/nerv-swarm/vnext/app\"\n",
			wantRule: "VNEXT_NO_IMPORT_APP",
		},
		{
			name:     "组合根隔离：vnext/api 禁止反向导入 vnext/app",
			relFile:  "vnext/api/bad_app.go",
			content:  "package api\nimport _ \"github.com/lose4578/nerv-swarm/vnext/app\"\n",
			wantRule: "VNEXT_NO_IMPORT_APP",
		},
		{
			name:     "内层隔离：vnext/mcp 禁止直接导入 vnext/arbiter",
			relFile:  "vnext/mcp/bad_arbiter.go",
			content:  "package mcp\nimport _ \"github.com/lose4578/nerv-swarm/vnext/arbiter\"\n",
			wantRule: "VNEXT_MCP_ARBITER_ISOLATION",
		},
		{
			name:     "内层隔离：vnext/arbiter 禁止直接导入 vnext/mcp",
			relFile:  "vnext/arbiter/bad_mcp.go",
			content:  "package arbiter\nimport _ \"github.com/lose4578/nerv-swarm/vnext/mcp\"\n",
			wantRule: "VNEXT_MCP_ARBITER_ISOLATION",
		},
		{
			name:     "vnext/api 禁止导入 connectrpc",
			relFile:  "vnext/api/bad_connect.go",
			content:  "package api\nimport _ \"connectrpc.com/connect\"\n",
			wantRule: "SWARM_FORBIDDEN_THIRD_PARTY",
		},
		{
			name:     "vnext/arbiter 禁止导入 charm.land",
			relFile:  "vnext/arbiter/bad_charm.go",
			content:  "package arbiter\nimport _ \"charm.land/bubbletea/v2\"\n",
			wantRule: "SWARM_FORBIDDEN_THIRD_PARTY",
		},
		{
			name:     "cmd/nerv-swarm 禁止导入 google.golang.org/protobuf",
			relFile:  "cmd/nerv-swarm/bad_pb.go",
			content:  "package main\nimport _ \"google.golang.org/protobuf/proto\"\n",
			wantRule: "SWARM_FORBIDDEN_THIRD_PARTY",
		},
		{
			name:     "cmd/nerv-swarm 禁止导入 clients/cli-tui",
			relFile:  "cmd/nerv-swarm/bad_tui.go",
			content:  "package main\nimport _ \"github.com/lose4578/nerv-swarm/clients/cli-tui\"\n",
			wantRule: "CMD_SWARM_BOUNDARY",
		},
		{
			name:     "单向隔离：internal/platform/localstore 禁止反向导入 vnext/core",
			relFile:  "internal/platform/localstore/bad_vnext.go",
			content:  "package localstore\nimport _ \"github.com/lose4578/nerv-swarm/vnext/core\"\n",
			wantRule: "ONE_WAY_ISOLATION",
		},
		{
			name:     "localstore 禁止导入 protobuf",
			relFile:  "internal/platform/localstore/bad_pb.go",
			content:  "package localstore\nimport _ \"google.golang.org/protobuf/proto\"\n",
			wantRule: "LOCALSTORE_PURE_BASE",
		},
		{
			name:     "Headless 隔离：clients/cli-tui 禁止导入 vnext/core",
			relFile:  "clients/cli-tui/bad_vnext.go",
			content:  "package clitui\nimport _ \"github.com/lose4578/nerv-swarm/vnext/core\"\n",
			wantRule: "HEADLESS_CLIENT_ISOLATION",
		},
		{
			name:     "Headless 隔离：clients/cli-tui 禁止导入 localstore",
			relFile:  "clients/cli-tui/bad_ls.go",
			content:  "package clitui\nimport _ \"github.com/lose4578/nerv-swarm/internal/platform/localstore\"\n",
			wantRule: "HEADLESS_CLIENT_ISOLATION",
		},
		{
			name:     "Headless 隔离：clients/cli-tui 禁止导入 connectrpc",
			relFile:  "clients/cli-tui/bad_connect.go",
			content:  "package clitui\nimport _ \"connectrpc.com/connect\"\n",
			wantRule: "HEADLESS_CLIENT_ISOLATION",
		},
		{
			name:     "Headless 隔离：cmd/nerv-board 禁止导入 connectrpc",
			relFile:  "cmd/nerv-board/bad_connect.go",
			content:  "package main\nimport _ \"connectrpc.com/connect\"\n",
			wantRule: "HEADLESS_CLIENT_ISOLATION",
		},
		{
			name:     "未归类生产包硬报错",
			relFile:  "vnext/rogue/sneak.go",
			content:  "package rogue\n",
			wantRule: "UNCLASSIFIED_PACKAGE",
		},
		{
			name:     "反僵尸守卫：禁止恢复 internal/drivers",
			relFile:  "internal/drivers/codex/driver.go",
			content:  "package codex\n",
			wantRule: "ANTI_ZOMBIE",
		},
		{
			name:     "反僵尸守卫：禁止恢复 vnext/driverbridge",
			relFile:  "vnext/driverbridge/bridge.go",
			content:  "package driverbridge\n",
			wantRule: "ANTI_ZOMBIE",
		},
		{
			name:     "反僵尸守卫：禁止恢复 pkg/spi",
			relFile:  "pkg/spi/driver.go",
			content:  "package spi\n",
			wantRule: "ANTI_ZOMBIE",
		},
		{
			name:     "反僵尸守卫：禁止恢复 pkg/nervpb",
			relFile:  "pkg/nervpb/nerv/v1/swarm.pb.go",
			content:  "package v1\n",
			wantRule: "ANTI_ZOMBIE",
		},
		{
			name:     "反僵尸守卫：禁止恢复 cmd/nerv-next",
			relFile:  "cmd/nerv-next/main.go",
			content:  "package main\n",
			wantRule: "ANTI_ZOMBIE",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			full := filepath.Join(tmp, filepath.FromSlash(tc.relFile))
			if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
				t.Fatalf("创建临时目录失败: %v", err)
			}
			if err := os.WriteFile(full, []byte(tc.content), 0o644); err != nil {
				t.Fatalf("写入反例文件失败: %v", err)
			}

			violations, err := inspectRepo(tmp)
			if err != nil {
				t.Fatalf("扫描反例仓库异常: %v", err)
			}
			matched := false
			for _, v := range violations {
				if v.Rule == tc.wantRule {
					matched = true
					break
				}
			}
			if !matched {
				t.Fatalf("反例未触发预期规则 %s，实际违规集合: %v", tc.wantRule, violations)
			}
		})
	}

	// 正向白名单校验：合法纯标准库核心 + 两窄桥 + cmd/nerv-swarm 与 cmd/nerv-board 组装零违规
	t.Run("ValidTopologyZeroViolations", func(t *testing.T) {
		tmp := t.TempDir()
		files := map[string]string{
			"vnext/core/a.go":      "package core\nimport _ \"context\"\n",
			"vnext/worktree/a.go":  "package worktree\nimport _ \"github.com/lose4578/nerv-swarm/vnext/core\"\n",
			"vnext/skills/a.go":    "package skills\nimport _ \"embed\"\n",
			"vnext/launcher/a.go":  "package launcher\nimport _ \"github.com/lose4578/nerv-swarm/vnext/core\"\n",
			"vnext/storage/a.go":   "package storage\nimport (\n\t_ \"github.com/lose4578/nerv-swarm/vnext/core\"\n\t_ \"github.com/lose4578/nerv-swarm/internal/platform/localstore\"\n)\n",
			"vnext/transport/a.go": "package transport\nimport (\n\t_ \"github.com/lose4578/nerv-swarm/vnext/core\"\n\t_ \"github.com/nats-io/nats.go\"\n)\n",
			"vnext/mcp/a.go":       "package mcp\nimport _ \"github.com/lose4578/nerv-swarm/vnext/core\"\n",
			"vnext/arbiter/a.go":   "package arbiter\nimport _ \"github.com/lose4578/nerv-swarm/vnext/core\"\n",
			"vnext/api/a.go":       "package api\nimport _ \"github.com/lose4578/nerv-swarm/vnext/core\"\n",
			"vnext/app/a.go":       "package app\nimport (\n\t_ \"github.com/lose4578/nerv-swarm/vnext/core\"\n\t_ \"github.com/lose4578/nerv-swarm/vnext/launcher\"\n\t_ \"github.com/lose4578/nerv-swarm/vnext/storage\"\n\t_ \"github.com/lose4578/nerv-swarm/vnext/transport\"\n\t_ \"github.com/lose4578/nerv-swarm/vnext/worktree\"\n\t_ \"github.com/lose4578/nerv-swarm/vnext/skills\"\n\t_ \"github.com/lose4578/nerv-swarm/vnext/mcp\"\n\t_ \"github.com/lose4578/nerv-swarm/vnext/arbiter\"\n\t_ \"github.com/lose4578/nerv-swarm/vnext/api\"\n)\n",
			"cmd/nerv-swarm/main.go": "package main\nimport _ \"github.com/lose4578/nerv-swarm/vnext/app\"\n",
			"clients/cli-tui/tui.go": "package clitui\nimport _ \"net/http\"\n",
			"cmd/nerv-board/main.go": "package main\nimport _ \"github.com/lose4578/nerv-swarm/clients/cli-tui\"\n",
		}
		for rel, content := range files {
			full := filepath.Join(tmp, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
				t.Fatalf("创建目录失败: %v", err)
			}
			if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
				t.Fatalf("写入文件失败: %v", err)
			}
		}
		violations, err := inspectRepo(tmp)
		if err != nil {
			t.Fatalf("扫描正向拓扑异常: %v", err)
		}
		if len(violations) != 0 {
			t.Fatalf("合法 nerv-swarm 拓扑不应产生任何违规，实际: %v", violations)
		}
	})

	// 无环 DAG 检测：vnext/mcp -> vnext/arbiter -> vnext/mcp 必须触发 MODULE_DAG_CYCLE
	t.Run("DAG_Cycle_Detection", func(t *testing.T) {
		tmp := t.TempDir()
		files := map[string]string{
			"vnext/mcp/a.go":     "package mcp\nimport _ \"github.com/lose4578/nerv-swarm/vnext/arbiter\"\n",
			"vnext/arbiter/b.go": "package arbiter\nimport _ \"github.com/lose4578/nerv-swarm/vnext/mcp\"\n",
		}
		for rel, content := range files {
			full := filepath.Join(tmp, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
				t.Fatalf("创建目录失败: %v", err)
			}
			if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
				t.Fatalf("写入文件失败: %v", err)
			}
		}
		violations, err := inspectRepo(tmp)
		if err != nil {
			t.Fatalf("扫描环路反例异常: %v", err)
		}
		foundCycle := false
		for _, v := range violations {
			if v.Rule == "MODULE_DAG_CYCLE" {
				foundCycle = true
				break
			}
		}
		if !foundCycle {
			t.Fatalf("循环依赖反例未触发 MODULE_DAG_CYCLE，实际: %v", violations)
		}
	})
}
