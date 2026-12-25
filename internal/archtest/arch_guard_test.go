// Package archtest 实现 nerv v3.2.1 静态架构守卫测试（仅含 *_test.go，零生产二进制依赖）。
// 强制验证 Rule G1–G6、pkg/nervpb 零 Connect 依赖、M0–M7 严格无环 DAG、
// M2/M6 零直接存储依赖、反僵尸目录及越层 import 反例有效性。
package archtest

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const modulePath = "github.com/nerv-project/nerv"

// violation 描述一条静态架构违规记录。
type violation struct {
	Rule   string
	File   string
	Detail string
}

func (v violation) String() string {
	return fmt.Sprintf("[%s] %s: %s", v.Rule, v.File, v.Detail)
}

// inspectRepo 扫描指定仓库根目录下的全部 Go 源文件与目录，返回所有架构违规项。
func inspectRepo(root string) ([]violation, error) {
	var violations []violation

	// 1. 禁止 Day-1 僵尸目录或空壳文件
	zombies := []string{
		"internal/mesh/via",
		"internal/mesh/mtls",
		"internal/drivers/herdr",
		"internal/drivers/shared/osc7501",
		"clients/plugin-herdr-app",
		"pkg/spi/hooks.go",
		"proto/nerv/v1alpha1/biscuit.proto",
		"internal/policy/hooks",
	}
	for _, z := range zombies {
		if _, err := os.Stat(filepath.Join(root, z)); err == nil {
			violations = append(violations, violation{
				Rule:   "ANTI_ZOMBIE",
				File:   z,
				Detail: "检测到禁止存在的 Day-1 僵尸目录或空壳文件",
			})
		}
	}

	// 记录模块级有向依赖边用于 DAG 无环校验（仅统计非测试生产代码）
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
			if name == ".git" || name == "node_modules" || name == "docs" || name == "testdata" {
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

		// 跳过架构测试文件本身，避免自检误报
		if strings.HasPrefix(rel, "internal/archtest/") {
			return nil
		}

		fileAST, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return fmt.Errorf("解析 Go 文件失败 %s: %w", rel, err)
		}

		pkgDir := filepath.ToSlash(filepath.Dir(rel))
		fromMod := classifyModule(pkgDir)

		// 禁止在 pkg/spi 中重新声明已废除的符号
		if pkgDir == "pkg/spi" && !isTest {
			for _, decl := range fileAST.Decls {
				gd, ok := decl.(*ast.GenDecl)
				if !ok {
					continue
				}
				for _, spec := range gd.Specs {
					ts, ok := spec.(*ast.TypeSpec)
					if !ok {
						continue
					}
					if ts.Name.Name == "ApprovalRouter" || ts.Name.Name == "EventStream" || ts.Name.Name == "AttachExisting" {
						violations = append(violations, violation{
							Rule:   "SPI_BANNED_SYMBOL",
							File:   rel,
							Detail: fmt.Sprintf("禁止声明已废除的 SPI 符号 %s", ts.Name.Name),
						})
					}
				}
			}
		}

		// 检查全部 import 边界（Rule G1–G6）
		for _, impSpec := range fileAST.Imports {
			imp := strings.Trim(impSpec.Path.Value, `"`)
			violations = append(violations, checkImportRules(rel, pkgDir, imp, isTest)...)
			if !isTest {
				if localSub, ok := strings.CutPrefix(imp, modulePath+"/"); ok {
					addEdge(fromMod, classifyModule(localSub))
				}
			}
		}

		// Rule G5：internal/drivers/** 与 internal/mesh/** 严禁使用存在 64KB 截断陷阱的 bufio.Scanner（含别名与点导入）
		if !isTest && (strings.HasPrefix(pkgDir, "internal/drivers") || strings.HasPrefix(pkgDir, "internal/mesh")) {
			bufioAliases := make(map[string]bool)
			bufioDotImport := false
			for _, impSpec := range fileAST.Imports {
				if strings.Trim(impSpec.Path.Value, `"`) != "bufio" {
					continue
				}
				if impSpec.Name == nil {
					bufioAliases["bufio"] = true
				} else if impSpec.Name.Name == "." {
					bufioDotImport = true
				} else if impSpec.Name.Name != "_" {
					bufioAliases[impSpec.Name.Name] = true
				}
			}
			if len(bufioAliases) > 0 || bufioDotImport {
				ast.Inspect(fileAST, func(n ast.Node) bool {
					switch node := n.(type) {
					case *ast.SelectorExpr:
						ident, ok := node.X.(*ast.Ident)
						if ok && bufioAliases[ident.Name] && (node.Sel.Name == "Scanner" || node.Sel.Name == "NewScanner") {
							violations = append(violations, violation{
								Rule:   "G5_NO_BUFIO_SCANNER",
								File:   rel,
								Detail: fmt.Sprintf("协议读路径严禁使用 %s.%s（64KB 单行上限地雷），须改用有界流式读取器", ident.Name, node.Sel.Name),
							})
						}
					case *ast.Ident:
						if bufioDotImport && (node.Name == "Scanner" || node.Name == "NewScanner") {
							violations = append(violations, violation{
								Rule:   "G5_NO_BUFIO_SCANNER",
								File:   rel,
								Detail: fmt.Sprintf("协议读路径严禁经点导入使用 bufio.%s（64KB 单行上限地雷）", node.Name),
							})
						}
					}
					return true
				})
			}
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	// 校验模块级依赖图严格无环（DAG）
	if cycle := findCycle(dagEdges); len(cycle) > 0 {
		violations = append(violations, violation{
			Rule:   "MODULE_DAG_CYCLE",
			File:   "module-graph",
			Detail: fmt.Sprintf("检测到模块循环依赖: %s", strings.Join(cycle, " -> ")),
		})
	}

	return violations, nil
}

// checkImportRules 对单条 import 语句执行 Rule G1–G6 静态校验。
func checkImportRules(relFile, pkgDir, imp string, isTest bool) []violation {
	var out []violation
	localSub, isLocal := strings.CutPrefix(imp, modulePath+"/")

	// Rule G2 补充：testkit/** 仅允许在 *_test.go 中导入
	if !isTest && isLocal && (localSub == "testkit" || strings.HasPrefix(localSub, "testkit/")) {
		out = append(out, violation{
			Rule:   "G2_NO_TESTKIT_IN_PROD",
			File:   relFile,
			Detail: fmt.Sprintf("生产代码严禁导入 testkit 包: %s", imp),
		})
	}

	// Rule G4 补充：cmd/probe/** 严禁被任何非自身包导入
	if isLocal && (localSub == "cmd/probe" || strings.HasPrefix(localSub, "cmd/probe/")) && !strings.HasPrefix(pkgDir, "cmd/probe") {
		out = append(out, violation{
			Rule:   "G4_NO_IMPORT_PROBE",
			File:   relFile,
			Detail: fmt.Sprintf("严禁导入非发行探针包: %s", imp),
		})
	}

	// Rule G1：pkg/nervpb/** 纯 Protobuf 消息（零 ConnectRPC / internal / sdk / testkit / NATS / SQLite）
	if pkgDir == "pkg/nervpb" || strings.HasPrefix(pkgDir, "pkg/nervpb/") {
		if strings.Contains(imp, "connectrpc.com/") ||
			isStorageOrNatsImport(imp) ||
			(isLocal && !strings.HasPrefix(localSub, "pkg/nervpb")) {
			out = append(out, violation{
				Rule:   "G1_NERVPB_PURE",
				File:   relFile,
				Detail: fmt.Sprintf("pkg/nervpb 违反 Rule G1，禁止导入 %s", imp),
			})
		}
		if !isLocal && strings.Contains(imp, ".") && imp != "google.golang.org/protobuf" && !strings.HasPrefix(imp, "google.golang.org/protobuf/") {
			out = append(out, violation{
				Rule:   "G1_NERVPB_PURE",
				File:   relFile,
				Detail: fmt.Sprintf("pkg/nervpb 仅允许依赖标准库与 google.golang.org/protobuf，禁止导入 %s", imp),
			})
		}
	}

	// Rule G1：pkg/spi/** 仅允许标准库、google.golang.org/protobuf 与 pkg/nervpb/**
	if pkgDir == "pkg/spi" || strings.HasPrefix(pkgDir, "pkg/spi/") {
		if strings.Contains(imp, "connectrpc.com/") ||
			isStorageOrNatsImport(imp) ||
			(isLocal && !strings.HasPrefix(localSub, "pkg/nervpb") && !strings.HasPrefix(localSub, "pkg/spi")) {
			out = append(out, violation{
				Rule:   "G1_SPI_PURE",
				File:   relFile,
				Detail: fmt.Sprintf("pkg/spi 违反 Rule G1，禁止导入 %s", imp),
			})
		}
		if !isLocal && strings.Contains(imp, ".") && imp != "google.golang.org/protobuf" && !strings.HasPrefix(imp, "google.golang.org/protobuf/") {
			out = append(out, violation{
				Rule:   "G1_SPI_PURE",
				File:   relFile,
				Detail: fmt.Sprintf("pkg/spi 仅允许依赖标准库、google.golang.org/protobuf 与 pkg/nervpb，禁止导入 %s", imp),
			})
		}
	}

	// sdk/go 严禁依赖 internal/** 或 testkit/**
	if (pkgDir == "sdk/go" || strings.HasPrefix(pkgDir, "sdk/go/")) && isLocal {
		if strings.HasPrefix(localSub, "internal/") || strings.HasPrefix(localSub, "testkit/") {
			out = append(out, violation{
				Rule:   "G1_SDK_NO_INTERNAL",
				File:   relFile,
				Detail: fmt.Sprintf("sdk/go 严禁依赖仓内实现或测试包: %s", imp),
			})
		}
	}

	// Rule G2：M1–M6 之间严禁任何仓内横向导入（仅校验非测试或跨内部模块导入）
	coreDomains := []string{"internal/mesh", "internal/policy", "internal/collab", "internal/runtime", "internal/drivers", "internal/gateway"}
	if myDomain := matchPrefix(pkgDir, coreDomains); myDomain != "" && isLocal {
		if otherDomain := matchPrefix(localSub, coreDomains); otherDomain != "" && otherDomain != myDomain {
			out = append(out, violation{
				Rule:   "G2_NO_LATERAL_IMPORTS",
				File:   relFile,
				Detail: fmt.Sprintf("%s 严禁横向导入 %s（违反 Rule G2）", myDomain, imp),
			})
		}
		// 除 internal/gateway 外，其他 M1–M5 严禁导入 sdk/go
		if myDomain != "internal/gateway" && (localSub == "sdk/go" || strings.HasPrefix(localSub, "sdk/go/")) {
			out = append(out, violation{
				Rule:   "G2_SDK_GATEWAY_ONLY",
				File:   relFile,
				Detail: fmt.Sprintf("%s 严禁导入 Connect 桩 %s（仅 M6 与 cli-tui 可用）", myDomain, imp),
			})
		}
	}

	// Rule G3：M5 子驱动零串扰且禁 localstore/NATS/SQLite
	if strings.HasPrefix(pkgDir, "internal/drivers/") {
		subDriver := driverSubpackage(pkgDir)
		if subDriver != "" && subDriver != "shared" {
			if isLocal && strings.HasPrefix(localSub, "internal/drivers/") {
				targetDriver := driverSubpackage(localSub)
				if targetDriver != "" && targetDriver != "shared" && targetDriver != subDriver {
					out = append(out, violation{
						Rule:   "G3_DRIVER_ISOLATION",
						File:   relFile,
						Detail: fmt.Sprintf("驱动 %s 严禁导入兄弟驱动 %s", subDriver, imp),
					})
				}
			}
		}
		if isLocal && strings.HasPrefix(localSub, "internal/platform/localstore") {
			out = append(out, violation{
				Rule:   "G3_DRIVER_NO_STORAGE",
				File:   relFile,
				Detail: fmt.Sprintf("M5 驱动严禁导入 localstore: %s", imp),
			})
		}
		if isStorageOrNatsImport(imp) {
			out = append(out, violation{
				Rule:   "G3_DRIVER_NO_STORAGE",
				File:   relFile,
				Detail: fmt.Sprintf("M5 驱动严禁导入 NATS 或 SQLite: %s", imp),
			})
		}
	}

	// Rule G4：Headless 铁律（clients/cli-tui 与 cmd/nervctl 严禁导入 internal/**；cmd/nervd 与 cmd/nervhub 仅可导入 internal/app）
	if strings.HasPrefix(pkgDir, "clients/cli-tui") || strings.HasPrefix(pkgDir, "cmd/nervctl") {
		if isLocal && (localSub == "internal" || strings.HasPrefix(localSub, "internal/")) {
			out = append(out, violation{
				Rule:   "G4_HEADLESS_CLIENT",
				File:   relFile,
				Detail: fmt.Sprintf("Headless 客户端严禁导入 internal 实现: %s", imp),
			})
		}
	}
	if strings.HasPrefix(pkgDir, "cmd/nervd") || strings.HasPrefix(pkgDir, "cmd/nervhub") {
		if isLocal && strings.HasPrefix(localSub, "internal/") && !strings.HasPrefix(localSub, "internal/app") {
			out = append(out, violation{
				Rule:   "G4_THIN_CMD",
				File:   relFile,
				Detail: fmt.Sprintf("极薄入口 %s 仅允许导入 internal/app，禁止直接导入 %s", pkgDir, imp),
			})
		}
	}

	// Rule G5：SQLite 驱动仅允许在 internal/platform/localstore、internal/collab/store、cmd/probe、testkit 导入
	if isSQLiteDriver(imp) {
		allowed := strings.HasPrefix(pkgDir, "internal/platform/localstore") ||
			strings.HasPrefix(pkgDir, "internal/collab/store") ||
			strings.HasPrefix(pkgDir, "cmd/probe") ||
			strings.HasPrefix(pkgDir, "testkit")
		if !allowed {
			out = append(out, violation{
				Rule:   "G5_SQLITE_CONFINED",
				File:   relFile,
				Detail: fmt.Sprintf("包 %s 禁止直接导入 SQLite 驱动 %s", pkgDir, imp),
			})
		}
	}

	// Rule G6：仅放行 M3/M4/app/testkit/probe 导入 localstore；localstore 零业务逻辑；M2 与 M6 零直接存储依赖
	if isLocal && (localSub == "internal/platform/localstore" || strings.HasPrefix(localSub, "internal/platform/localstore/")) {
		allowedCaller := strings.HasPrefix(pkgDir, "internal/collab") ||
			strings.HasPrefix(pkgDir, "internal/runtime") ||
			strings.HasPrefix(pkgDir, "internal/app") ||
			strings.HasPrefix(pkgDir, "internal/platform/localstore") ||
			strings.HasPrefix(pkgDir, "testkit") ||
			strings.HasPrefix(pkgDir, "cmd/probe")
		if !allowedCaller && !strings.HasPrefix(pkgDir, "internal/policy") && !strings.HasPrefix(pkgDir, "internal/gateway") && !strings.HasPrefix(pkgDir, "internal/drivers") {
			out = append(out, violation{
				Rule:   "G6_LOCALSTORE_CALLERS_ONLY",
				File:   relFile,
				Detail: fmt.Sprintf("仅允许 M3/M4/app 导入 localstore，%s 禁止导入 %s", pkgDir, imp),
			})
		}
	}
	if strings.HasPrefix(pkgDir, "internal/platform/localstore") && isLocal {
		if strings.HasPrefix(localSub, "internal/") && !strings.HasPrefix(localSub, "internal/platform/localstore") {
			out = append(out, violation{
				Rule:   "G6_LOCALSTORE_ZERO_BUSINESS",
				File:   relFile,
				Detail: fmt.Sprintf("localstore 严禁导入任何业务或应用模块: %s", imp),
			})
		}
	}
	if strings.HasPrefix(pkgDir, "internal/policy") || strings.HasPrefix(pkgDir, "internal/gateway") {
		if (isLocal && strings.HasPrefix(localSub, "internal/platform/localstore")) || isSQLiteDriver(imp) || imp == "database/sql" {
			out = append(out, violation{
				Rule:   "G6_M2_M6_ZERO_STORAGE",
				File:   relFile,
				Detail: fmt.Sprintf("%s 必须保持零本地存储，禁止导入 %s", pkgDir, imp),
			})
		}
	}

	return out
}

func isSQLiteDriver(imp string) bool {
	return strings.Contains(strings.ToLower(imp), "sqlite")
}

func isStorageOrNatsImport(imp string) bool {
	return isSQLiteDriver(imp) || imp == "database/sql" || strings.Contains(imp, "github.com/nats-io/")
}

func matchPrefix(dir string, prefixes []string) string {
	for _, p := range prefixes {
		if dir == p || strings.HasPrefix(dir, p+"/") {
			return p
		}
	}
	return ""
}

func driverSubpackage(dir string) string {
	rest, ok := strings.CutPrefix(dir, "internal/drivers/")
	if !ok || rest == "" {
		return ""
	}
	sub, _, _ := strings.Cut(rest, "/")
	return sub
}

func classifyModule(pkgDir string) string {
	switch {
	case pkgDir == "pkg/nervpb" || strings.HasPrefix(pkgDir, "pkg/nervpb/") || pkgDir == "pkg/spi" || strings.HasPrefix(pkgDir, "pkg/spi/"):
		return "M0"
	case strings.HasPrefix(pkgDir, "internal/platform/localstore"):
		return "localstore"
	case strings.HasPrefix(pkgDir, "internal/mesh"):
		return "M1"
	case strings.HasPrefix(pkgDir, "internal/policy"):
		return "M2"
	case strings.HasPrefix(pkgDir, "internal/collab"):
		return "M3"
	case strings.HasPrefix(pkgDir, "internal/runtime"):
		return "M4"
	case strings.HasPrefix(pkgDir, "internal/drivers"):
		return "M5"
	case strings.HasPrefix(pkgDir, "internal/gateway"):
		return "M6"
	case strings.HasPrefix(pkgDir, "internal/app"):
		return "app"
	case strings.HasPrefix(pkgDir, "clients/") || strings.HasPrefix(pkgDir, "cmd/nervctl"):
		return "M7"
	case strings.HasPrefix(pkgDir, "sdk/go"):
		return "sdk/go"
	default:
		return ""
	}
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
				cycle := append(slices.Clone(path[idx:]), v)
				return cycle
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

// TestRepositoryArchitectureGuard 对真实仓库运行全部静态架构守卫规则（Rule G1–G6、DAG 无环、零僵尸目录）。
func TestRepositoryArchitectureGuard(t *testing.T) {
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("获取工作目录失败: %v", err)
	}
	repoRoot := filepath.Clean(filepath.Join(wd, "..", ".."))
	if _, err := os.Stat(filepath.Join(repoRoot, "go.mod")); err != nil {
		t.Fatalf("未能定位仓库根目录 go.mod（检查路径 %s）: %v", repoRoot, err)
	}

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

// TestArchGuardNegativeCounterExamples 通过构造越层 import 反例单测验证守卫测试真实有效（绝不空过）。
func TestArchGuardNegativeCounterExamples(t *testing.T) {
	cases := []struct {
		name     string
		relFile  string
		content  string
		wantRule string
	}{
		{
			name:     "G1: pkg/nervpb 违规导入 connectrpc",
			relFile:  "pkg/nervpb/nerv/v1/bad.go",
			content:  "package v1\nimport _ \"connectrpc.com/connect\"\n",
			wantRule: "G1_NERVPB_PURE",
		},
		{
			name:     "G1: pkg/spi 违规导入 internal/collab",
			relFile:  "pkg/spi/bad.go",
			content:  "package spi\nimport _ \"github.com/nerv-project/nerv/internal/collab\"\n",
			wantRule: "G1_SPI_PURE",
		},
		{
			name:     "G2: M3 横向导入 M4",
			relFile:  "internal/collab/bad.go",
			content:  "package collab\nimport _ \"github.com/nerv-project/nerv/internal/runtime\"\n",
			wantRule: "G2_NO_LATERAL_IMPORTS",
		},
		{
			name:     "G2: 生产代码违规导入 testkit",
			relFile:  "internal/mesh/bad.go",
			content:  "package mesh\nimport _ \"github.com/nerv-project/nerv/testkit/fakes/transport\"\n",
			wantRule: "G2_NO_TESTKIT_IN_PROD",
		},
		{
			name:     "G3: M5 驱动互导兄弟驱动",
			relFile:  "internal/drivers/codex/bad.go",
			content:  "package codex\nimport _ \"github.com/nerv-project/nerv/internal/drivers/opencode\"\n",
			wantRule: "G3_DRIVER_ISOLATION",
		},
		{
			name:     "G4: Headless CLI 违规导入 internal/gateway",
			relFile:  "clients/cli-tui/bad.go",
			content:  "package clitui\nimport _ \"github.com/nerv-project/nerv/internal/gateway\"\n",
			wantRule: "G4_HEADLESS_CLIENT",
		},
		{
			name:     "G5: M5 驱动协议读路径违规使用别名 bufio.NewScanner",
			relFile:  "internal/drivers/codex/bad_scan.go",
			content:  "package codex\nimport (b \"bufio\"; \"io\")\nfunc f(r io.Reader){ _ = b.NewScanner(r) }\n",
			wantRule: "G5_NO_BUFIO_SCANNER",
		},
		{
			name:     "G6: M1(internal/mesh) 违规导入 localstore",
			relFile:  "internal/mesh/bad_ls.go",
			content:  "package mesh\nimport _ \"github.com/nerv-project/nerv/internal/platform/localstore\"\n",
			wantRule: "G6_LOCALSTORE_CALLERS_ONLY",
		},
		{
			name:     "G6: M2(internal/policy) 违规导入 localstore",
			relFile:  "internal/policy/bad.go",
			content:  "package policy\nimport _ \"github.com/nerv-project/nerv/internal/platform/localstore\"\n",
			wantRule: "G6_M2_M6_ZERO_STORAGE",
		},
		{
			name:     "G6: M6(internal/gateway) 违规导入 SQLite 驱动",
			relFile:  "internal/gateway/bad.go",
			content:  "package gateway\nimport _ \"modernc.org/sqlite\"\n",
			wantRule: "G6_M2_M6_ZERO_STORAGE",
		},
		{
			name:     "G6: localstore 违规导入业务模块 internal/policy",
			relFile:  "internal/platform/localstore/bad.go",
			content:  "package localstore\nimport _ \"github.com/nerv-project/nerv/internal/policy\"\n",
			wantRule: "G6_LOCALSTORE_ZERO_BUSINESS",
		},
		{
			name:     "SPI 禁止重引已废除的 ApprovalRouter",
			relFile:  "pkg/spi/banned.go",
			content:  "package spi\ntype ApprovalRouter interface{}\n",
			wantRule: "SPI_BANNED_SYMBOL",
		},
		{
			name:     "反僵尸空壳文件检查：pkg/spi/hooks.go",
			relFile:  "pkg/spi/hooks.go",
			content:  "package spi\n",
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

	// 验证 DAG 环路检测反例：M1 -> M2 -> M1 必须被 findCycle 捕获
	t.Run("DAG_Cycle_Detection", func(t *testing.T) {
		tmp := t.TempDir()
		files := map[string]string{
			"internal/mesh/a.go":   "package mesh\nimport _ \"github.com/nerv-project/nerv/internal/policy\"\n",
			"internal/policy/b.go": "package policy\nimport _ \"github.com/nerv-project/nerv/internal/mesh\"\n",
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
