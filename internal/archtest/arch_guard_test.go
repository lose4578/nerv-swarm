// Package archtest 实现 nerv v3.2.1 静态架构守卫测试（仅含 *_test.go，零生产二进制依赖）。
// 强制执行基于完整路径段许可矩阵的 Rule G1–G6、未归类生产包硬报错、pkg/nervpb 零 Connect 依赖、
// M0–M7 严格无环 DAG、M2/M6 零直接存储依赖、发行二进制真实依赖闭包校验与反僵尸目录守卫。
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

// inDir 执行严格路径段匹配（消除前缀相似包如 pkg/nervpb2 与目录根漏报）。
func inDir(pkgDir, dir string) bool {
	return pkgDir == dir || strings.HasPrefix(pkgDir, dir+"/")
}

// pkgRole 表示严格划分后的仓内模块角色（未匹配目录绝不静默放行）。
type pkgRole struct {
	Kind      string // M0_NERVPB | M0_SPI | SDK_GO | LOCALSTORE | M1_MESH | M2_POLICY | M3_COLLAB | M4_RUNTIME | M5_DRIVERS_ROOT | M5_DRIVERS_SHARED | M5_DRIVER | M6_GATEWAY | APP | CMD_NERVD | CMD_NERVHUB | CMD_NERVCTL | CMD_PROBE | M7_CLITUI | TESTKIT_CORE | TESTKIT_CHAOS | TESTKIT_FAKE | UNKNOWN
	SubName   string // 对 M5_DRIVER 为具体驱动名，对 TESTKIT_FAKE 为具体 fake 泳道名
	DAGBucket string // 用于模块级无环 DAG 检验的粗粒度模块节点名
}

func classifyPkgDir(pkgDir string) pkgRole {
	switch {
	case inDir(pkgDir, "pkg/nervpb"):
		return pkgRole{Kind: "M0_NERVPB", DAGBucket: "M0"}
	case inDir(pkgDir, "pkg/spi"):
		return pkgRole{Kind: "M0_SPI", DAGBucket: "M0"}
	case inDir(pkgDir, "sdk/go"):
		return pkgRole{Kind: "SDK_GO", DAGBucket: "sdk/go"}
	case inDir(pkgDir, "internal/platform/localstore"):
		return pkgRole{Kind: "LOCALSTORE", DAGBucket: "localstore"}
	case inDir(pkgDir, "internal/mesh"):
		return pkgRole{Kind: "M1_MESH", DAGBucket: "M1"}
	case inDir(pkgDir, "internal/policy"):
		return pkgRole{Kind: "M2_POLICY", DAGBucket: "M2"}
	case inDir(pkgDir, "internal/collab"):
		return pkgRole{Kind: "M3_COLLAB", DAGBucket: "M3"}
	case inDir(pkgDir, "internal/runtime"):
		return pkgRole{Kind: "M4_RUNTIME", DAGBucket: "M4"}
	case pkgDir == "internal/drivers":
		return pkgRole{Kind: "M5_DRIVERS_ROOT", DAGBucket: "M5"}
	case inDir(pkgDir, "internal/drivers/shared"):
		return pkgRole{Kind: "M5_DRIVERS_SHARED", DAGBucket: "M5"}
	case strings.HasPrefix(pkgDir, "internal/drivers/"):
		rest := strings.TrimPrefix(pkgDir, "internal/drivers/")
		sub, _, _ := strings.Cut(rest, "/")
		return pkgRole{Kind: "M5_DRIVER", SubName: sub, DAGBucket: "M5"}
	case inDir(pkgDir, "internal/gateway"):
		return pkgRole{Kind: "M6_GATEWAY", DAGBucket: "M6"}
	case inDir(pkgDir, "internal/app"):
		return pkgRole{Kind: "APP", DAGBucket: "app"}
	case inDir(pkgDir, "cmd/nervd"):
		return pkgRole{Kind: "CMD_NERVD", DAGBucket: "cmd/nervd"}
	case inDir(pkgDir, "cmd/nervhub"):
		return pkgRole{Kind: "CMD_NERVHUB", DAGBucket: "cmd/nervhub"}
	case inDir(pkgDir, "cmd/nervctl"):
		return pkgRole{Kind: "CMD_NERVCTL", DAGBucket: "M7"}
	case inDir(pkgDir, "cmd/probe"):
		return pkgRole{Kind: "CMD_PROBE", DAGBucket: "cmd/probe"}
	case inDir(pkgDir, "clients/cli-tui"):
		return pkgRole{Kind: "M7_CLITUI", DAGBucket: "M7"}
	case strings.HasPrefix(pkgDir, "testkit/fakes/"):
		rest := strings.TrimPrefix(pkgDir, "testkit/fakes/")
		lane, _, _ := strings.Cut(rest, "/")
		return pkgRole{Kind: "TESTKIT_FAKE", SubName: lane, DAGBucket: "testkit/fakes/" + lane}
	case inDir(pkgDir, "testkit/chaos"):
		return pkgRole{Kind: "TESTKIT_CHAOS", DAGBucket: "testkit"}
	case inDir(pkgDir, "testkit"):
		return pkgRole{Kind: "TESTKIT_CORE", DAGBucket: "testkit"}
	case inDir(pkgDir, "vnext/core"):
		return pkgRole{Kind: "VNEXT_CORE", DAGBucket: "vnext/core"}
	case inDir(pkgDir, "vnext/worktree"):
		return pkgRole{Kind: "VNEXT_WORKTREE", DAGBucket: "vnext/worktree"}
	case inDir(pkgDir, "vnext/skills"):
		return pkgRole{Kind: "VNEXT_SKILLS", DAGBucket: "vnext/skills"}
	case inDir(pkgDir, "vnext/driverbridge"):
		return pkgRole{Kind: "VNEXT_DRIVERBRIDGE", DAGBucket: "vnext/driverbridge"}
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
	case inDir(pkgDir, "cmd/nerv-next"):
		return pkgRole{Kind: "CMD_NERV_NEXT", DAGBucket: "cmd/nerv-next"}
	default:
		return pkgRole{Kind: "UNKNOWN", DAGBucket: "unknown:" + pkgDir}
	}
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

	// 模块级有向依赖图（仅统计非测试代码，用于无环 DAG 检验；未归类包同样纳入图并报警）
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

		// 跳过架构守卫测试自身目录
		if inDir(filepath.ToSlash(filepath.Dir(rel)), "internal/archtest") {
			return nil
		}

		fileAST, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return fmt.Errorf("解析 Go 文件失败 %s: %w", rel, err)
		}

		pkgDir := filepath.ToSlash(filepath.Dir(rel))
		fromRole := classifyPkgDir(pkgDir)

		// 未归类 Go 包一律显式报错，严禁逃逸模块矩阵与 DAG 检查
		if fromRole.Kind == "UNKNOWN" {
			violations = append(violations, violation{
				Rule:   "UNCLASSIFIED_PACKAGE",
				File:   rel,
				Detail: fmt.Sprintf("目录 %q 未归入 M0–M7/localstore/app/cmd/testkit 架构许可矩阵", pkgDir),
			})
		}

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

		// 统一使用 strconv.Unquote 解析全部 import 字面量（兼容原始反引号字符串）
		bufioAliases := make(map[string]bool)
		bufioDotImport := false
		for _, impSpec := range fileAST.Imports {
			imp, uerr := strconv.Unquote(impSpec.Path.Value)
			if uerr != nil {
				return fmt.Errorf("解析 import 字面量失败 %s (%s): %w", rel, impSpec.Path.Value, uerr)
			}
			violations = append(violations, checkImportRules(rel, pkgDir, fromRole, imp, isTest)...)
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

		// Rule G5：internal/drivers（含根包及全部子包）与 internal/mesh 严禁使用存在 64KB 截断陷阱的 bufio.Scanner
		if !isTest && (inDir(pkgDir, "internal/drivers") || inDir(pkgDir, "internal/mesh")) && (len(bufioAliases) > 0 || bufioDotImport) {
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

// checkImportRules 对单条 import 语句执行「正面许可矩阵 + 按域禁用」静态校验（Rule G1–G6）。
func checkImportRules(relFile, pkgDir string, fromRole pkgRole, imp string, isTest bool) []violation {
	var out []violation
	localSub, isLocal := strings.CutPrefix(imp, modulePath+"/")
	if imp == modulePath {
		isLocal = true
		localSub = ""
	}

	// ---------- 1. 仓内依赖正面许可矩阵 ----------
	if isLocal {
		toRole := classifyPkgDir(localSub)

		// 非测试代码严禁导入 testkit/**
		if !isTest && isTestkitRole(toRole) && !isTestkitRole(fromRole) {
			out = append(out, violation{
				Rule:   "G2_NO_TESTKIT_IN_PROD",
				File:   relFile,
				Detail: fmt.Sprintf("生产代码严禁导入 testkit 包: %s", imp),
			})
			return out
		}

		// 任何非 probe 包严禁导入 cmd/probe/**
		if toRole.Kind == "CMD_PROBE" && fromRole.Kind != "CMD_PROBE" {
			out = append(out, violation{
				Rule:   "G4_NO_IMPORT_PROBE",
				File:   relFile,
				Detail: fmt.Sprintf("严禁导入非发行探针包: %s", imp),
			})
			return out
		}

		if rule, ok := checkLocalAllowMatrix(fromRole, toRole, isTest); !ok {
			out = append(out, violation{
				Rule:   rule,
				File:   relFile,
				Detail: fmt.Sprintf("越层依赖拦截：%s(%s) 不允许导入 %s(%s)", pkgDir, fromRole.Kind, imp, toRole.Kind),
			})
		}
		return out
	}

	// ---------- 2. 第三方 / 标准库约束 ----------
	// Rule G1：pkg/nervpb 与 pkg/spi 仅允许标准库与 google.golang.org/protobuf
	if fromRole.Kind == "M0_NERVPB" {
		if strings.Contains(imp, ".") && !isProtobufImport(imp) {
			out = append(out, violation{
				Rule:   "G1_NERVPB_PURE",
				File:   relFile,
				Detail: fmt.Sprintf("pkg/nervpb 仅允许依赖标准库与 google.golang.org/protobuf，禁止导入 %s", imp),
			})
		}
		return out
	}
	if fromRole.Kind == "M0_SPI" {
		if strings.Contains(imp, ".") && !isProtobufImport(imp) {
			out = append(out, violation{
				Rule:   "G1_SPI_PURE",
				File:   relFile,
				Detail: fmt.Sprintf("pkg/spi 仅允许依赖标准库、google.golang.org/protobuf 与 pkg/nervpb，禁止导入 %s", imp),
			})
		}
		return out
	}
	if fromRole.Kind == "SDK_GO" {
		if strings.Contains(imp, ".") && !isProtobufImport(imp) && !isConnectImport(imp) {
			out = append(out, violation{
				Rule:   "G1_SDK_PURE",
				File:   relFile,
				Detail: fmt.Sprintf("sdk/go 仅允许依赖标准库、protobuf 与 connectrpc，禁止导入 %s", imp),
			})
		}
		return out
	}

	// vNext 静态防火墙：vnext/core 强制纯标准库；worktree/skills 同样禁第三方依赖；vnext 全域禁历史重负第三方包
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
	if fromRole.Kind == "VNEXT_WORKTREE" || fromRole.Kind == "VNEXT_SKILLS" {
		if isExternalImport(imp) {
			out = append(out, violation{
				Rule:   "VNEXT_PURE_PKG_BOUNDARY",
				File:   relFile,
				Detail: fmt.Sprintf("%s 仅允许 Go 标准库与 vnext/core，禁止导入外部依赖 %s", pkgDir, imp),
			})
		}
		return out
	}
	if isVNextRole(fromRole) && isVNextForbiddenThirdParty(imp) {
		out = append(out, violation{
			Rule:   "VNEXT_FORBIDDEN_THIRD_PARTY",
			File:   relFile,
			Detail: fmt.Sprintf("vNext 包 %s 严禁导入历史重负依赖 %s", pkgDir, imp),
		})
	}
	if isVNextRole(fromRole) && fromRole.Kind != "VNEXT_TRANSPORT" && isNATSImport(imp) {
		out = append(out, violation{
			Rule:   "VNEXT_FORBIDDEN_THIRD_PARTY",
			File:   relFile,
			Detail: fmt.Sprintf("vNext 仅允许 vnext/transport 桥接 NATS，%s 禁止导入 %s", pkgDir, imp),
		})
	}

	// Rule G5：SQLite 驱动仅允许在 localstore、internal/collab/store、cmd/probe、testkit 导入
	if isSQLiteImport(imp) {
		allowed := fromRole.Kind == "LOCALSTORE" ||
			inDir(pkgDir, "internal/collab/store") ||
			fromRole.Kind == "CMD_PROBE" ||
			isTestkitRole(fromRole)
		if !allowed {
			rule := "G5_SQLITE_CONFINED"
			if fromRole.Kind == "M2_POLICY" || fromRole.Kind == "M6_GATEWAY" {
				rule = "G6_M2_M6_ZERO_STORAGE"
			} else if isDriverRole(fromRole) {
				rule = "G3_DRIVER_NO_STORAGE"
			}
			out = append(out, violation{
				Rule:   rule,
				File:   relFile,
				Detail: fmt.Sprintf("包 %s 禁止导入 SQLite 驱动 %s", pkgDir, imp),
			})
		}
	}

	// Rule G6：M2(policy) 与 M6(gateway) 零直接存储（含 database/sql）
	if (fromRole.Kind == "M2_POLICY" || fromRole.Kind == "M6_GATEWAY") && imp == "database/sql" {
		out = append(out, violation{
			Rule:   "G6_M2_M6_ZERO_STORAGE",
			File:   relFile,
			Detail: fmt.Sprintf("%s 必须保持零本地存储，禁止导入 %s", pkgDir, imp),
		})
	}

	// Rule G3：M5 驱动（含根包、shared 与各子驱动）严禁导入 NATS / SQLite / database/sql / ConnectRPC
	if isDriverRole(fromRole) {
		if imp == "database/sql" || isNATSImport(imp) || isConnectImport(imp) {
			out = append(out, violation{
				Rule:   "G3_DRIVER_NO_STORAGE",
				File:   relFile,
				Detail: fmt.Sprintf("M5 驱动 %s 严禁导入 %s", pkgDir, imp),
			})
		}
	}

	// M2 / M3 / M4 / LOCALSTORE 严禁直接导入 NATS 或 ConnectRPC
	if (fromRole.Kind == "M2_POLICY" || fromRole.Kind == "M3_COLLAB" || fromRole.Kind == "M4_RUNTIME" || fromRole.Kind == "LOCALSTORE") &&
		(isNATSImport(imp) || isConnectImport(imp)) {
		out = append(out, violation{
			Rule:   "G2_FORBIDDEN_RUNTIME_DEP",
			File:   relFile,
			Detail: fmt.Sprintf("%s 禁止直接导入 %s", pkgDir, imp),
		})
	}

	return out
}

// checkLocalAllowMatrix 执行仓内模块正面许可矩阵，返回 (违规规则名, 是否放行)。
func checkLocalAllowMatrix(from, to pkgRole, isTest bool) (string, bool) {
	// vNext 单向零污染：原仓任意旧包严禁反向导入 vnext/** 或 cmd/nerv-next
	if !isVNextRole(from) && isVNextRole(to) {
		return "VNEXT_ONE_WAY_ISOLATION", false
	}

	// 测试文件放行 testkit（具体约束：pkg/nervpb、pkg/spi、sdk/go 与 vnext/** 即使测试也不依赖旧 testkit）
	if isTest && isTestkitRole(to) && from.Kind != "M0_NERVPB" && from.Kind != "M0_SPI" && from.Kind != "SDK_GO" && !isVNextRole(from) {
		return "", true
	}

	switch from.Kind {
	case "M0_NERVPB":
		if to.Kind == "M0_NERVPB" {
			return "", true
		}
		return "G1_NERVPB_PURE", false

	case "M0_SPI":
		if to.Kind == "M0_SPI" || to.Kind == "M0_NERVPB" {
			return "", true
		}
		return "G1_SPI_PURE", false

	case "SDK_GO":
		if to.Kind == "SDK_GO" || to.Kind == "M0_NERVPB" {
			return "", true
		}
		return "G1_SDK_NO_INTERNAL", false

	case "LOCALSTORE":
		if to.Kind == "LOCALSTORE" || to.Kind == "M0_SPI" || to.Kind == "M0_NERVPB" {
			return "", true
		}
		return "G6_LOCALSTORE_ZERO_BUSINESS", false

	case "M1_MESH":
		if to.Kind == "M1_MESH" || to.Kind == "M0_SPI" || to.Kind == "M0_NERVPB" {
			return "", true
		}
		if to.Kind == "LOCALSTORE" {
			return "G6_LOCALSTORE_CALLERS_ONLY", false
		}
		return "G2_NO_LATERAL_IMPORTS", false

	case "M2_POLICY":
		if to.Kind == "M2_POLICY" || to.Kind == "M0_SPI" || to.Kind == "M0_NERVPB" {
			return "", true
		}
		if to.Kind == "LOCALSTORE" {
			return "G6_M2_M6_ZERO_STORAGE", false
		}
		return "G2_NO_LATERAL_IMPORTS", false

	case "M3_COLLAB":
		if to.Kind == "M3_COLLAB" || to.Kind == "LOCALSTORE" || to.Kind == "M0_SPI" || to.Kind == "M0_NERVPB" {
			return "", true
		}
		return "G2_NO_LATERAL_IMPORTS", false

	case "M4_RUNTIME":
		if to.Kind == "M4_RUNTIME" || to.Kind == "LOCALSTORE" || to.Kind == "M0_SPI" || to.Kind == "M0_NERVPB" {
			return "", true
		}
		return "G2_NO_LATERAL_IMPORTS", false

	case "M5_DRIVERS_ROOT":
		if to.Kind == "M5_DRIVERS_ROOT" || to.Kind == "M5_DRIVERS_SHARED" || to.Kind == "M0_SPI" || to.Kind == "M0_NERVPB" {
			return "", true
		}
		if to.Kind == "LOCALSTORE" {
			return "G3_DRIVER_NO_STORAGE", false
		}
		return "G3_DRIVER_ISOLATION", false

	case "M5_DRIVERS_SHARED":
		if to.Kind == "M5_DRIVERS_SHARED" || to.Kind == "M0_SPI" || to.Kind == "M0_NERVPB" {
			return "", true
		}
		if to.Kind == "LOCALSTORE" {
			return "G3_DRIVER_NO_STORAGE", false
		}
		return "G3_DRIVER_ISOLATION", false

	case "M5_DRIVER":
		if (to.Kind == "M5_DRIVER" && to.SubName == from.SubName) ||
			to.Kind == "M5_DRIVERS_SHARED" || to.Kind == "M0_SPI" || to.Kind == "M0_NERVPB" {
			return "", true
		}
		if to.Kind == "LOCALSTORE" {
			return "G3_DRIVER_NO_STORAGE", false
		}
		return "G3_DRIVER_ISOLATION", false

	case "M6_GATEWAY":
		if to.Kind == "M6_GATEWAY" || to.Kind == "SDK_GO" || to.Kind == "M0_SPI" || to.Kind == "M0_NERVPB" {
			return "", true
		}
		if to.Kind == "LOCALSTORE" {
			return "G6_M2_M6_ZERO_STORAGE", false
		}
		return "G2_NO_LATERAL_IMPORTS", false

	case "APP":
		// 唯有组合根 internal/app 允许装配 M1–M6、localstore 与 sdk/go
		switch to.Kind {
		case "APP", "LOCALSTORE", "M1_MESH", "M2_POLICY", "M3_COLLAB", "M4_RUNTIME",
			"M5_DRIVERS_ROOT", "M5_DRIVERS_SHARED", "M5_DRIVER", "M6_GATEWAY",
			"SDK_GO", "M0_SPI", "M0_NERVPB":
			return "", true
		}
		return "G4_APP_BOUNDARY", false

	case "CMD_NERVD", "CMD_NERVHUB":
		// 极薄入口仅允许导入自身包与 internal/app（禁止直接绕过 app 导入 spi / M1–M6）
		if to.Kind == from.Kind || to.Kind == "APP" {
			return "", true
		}
		return "G4_THIN_CMD", false

	case "CMD_NERVCTL", "M7_CLITUI":
		// Headless 铁律（Doc 04:464 / P1-16）：clients/cli-tui 与 cmd/nervctl 严禁导入任何 internal/** 或 pkg/spi，
		// 强制 100% 仅经 pkg/nervpb/** + sdk/go/** 走北向契约。
		if to.Kind == from.Kind || to.Kind == "M7_CLITUI" || to.Kind == "SDK_GO" || to.Kind == "M0_NERVPB" {
			return "", true
		}
		return "G4_HEADLESS_CLIENT", false

	case "CMD_PROBE":
		if to.Kind == "CMD_PROBE" || to.Kind == "LOCALSTORE" || to.Kind == "M0_SPI" || to.Kind == "M0_NERVPB" {
			return "", true
		}
		return "G4_PROBE_BOUNDARY", false

	case "TESTKIT_CORE":
		if to.Kind == "TESTKIT_CORE" || to.Kind == "TESTKIT_FAKE" || to.Kind == "SDK_GO" || to.Kind == "M0_SPI" || to.Kind == "M0_NERVPB" {
			return "", true
		}
		return "G2_TESTKIT_BOUNDARY", false

	case "TESTKIT_CHAOS":
		if to.Kind == "TESTKIT_CHAOS" || to.Kind == "TESTKIT_CORE" || to.Kind == "TESTKIT_FAKE" ||
			to.Kind == "SDK_GO" || to.Kind == "M0_SPI" || to.Kind == "M0_NERVPB" ||
			(isTest && (to.Kind == "APP" || to.Kind == "LOCALSTORE" || to.Kind == "M1_MESH" || to.Kind == "M2_POLICY" || to.Kind == "M3_COLLAB" || to.Kind == "M4_RUNTIME" || isDriverRole(to) || to.Kind == "M6_GATEWAY")) {
			return "", true
		}
		return "G2_TESTKIT_BOUNDARY", false

	case "TESTKIT_FAKE":
		if (to.Kind == "TESTKIT_FAKE" && to.SubName == from.SubName) ||
			to.Kind == "TESTKIT_CORE" || to.Kind == "M0_SPI" || to.Kind == "M0_NERVPB" {
			return "", true
		}
		// 允许某泳道的 Fake 引用其所属同一实现泳道（如 testkit/fakes/policy -> internal/policy）
		switch from.SubName {
		case "transport":
			if to.Kind == "M1_MESH" {
				return "", true
			}
		case "policy":
			if to.Kind == "M2_POLICY" {
				return "", true
			}
		case "collab":
			if to.Kind == "M3_COLLAB" {
				return "", true
			}
		case "runtime":
			if to.Kind == "M4_RUNTIME" {
				return "", true
			}
		case "driver":
			if isDriverRole(to) {
				return "", true
			}
		}
		return "G2_TESTKIT_BOUNDARY", false

	case "VNEXT_CORE":
		if to.Kind == "VNEXT_CORE" {
			return "", true
		}
		return "VNEXT_CORE_PURE", false

	case "VNEXT_WORKTREE", "VNEXT_SKILLS":
		if to.Kind == from.Kind || to.Kind == "VNEXT_CORE" {
			return "", true
		}
		return "VNEXT_PURE_PKG_BOUNDARY", false

	case "VNEXT_DRIVERBRIDGE":
		if to.Kind == "VNEXT_DRIVERBRIDGE" || to.Kind == "VNEXT_CORE" ||
			isDriverRole(to) || to.Kind == "M0_SPI" || to.Kind == "M0_NERVPB" {
			return "", true
		}
		return "VNEXT_BRIDGE_BOUNDARY", false

	case "VNEXT_STORAGE":
		if to.Kind == "VNEXT_STORAGE" || to.Kind == "VNEXT_CORE" || to.Kind == "LOCALSTORE" {
			return "", true
		}
		return "VNEXT_BRIDGE_BOUNDARY", false

	case "VNEXT_TRANSPORT":
		if to.Kind == "VNEXT_TRANSPORT" || to.Kind == "VNEXT_CORE" || to.Kind == "M1_MESH" {
			return "", true
		}
		return "VNEXT_BRIDGE_BOUNDARY", false

	case "VNEXT_MCP", "VNEXT_ARBITER", "VNEXT_API", "VNEXT_APP":
		if isVNextInnerRole(to) {
			return "", true
		}
		return "VNEXT_NO_LEGACY_IMPORT", false

	case "CMD_NERV_NEXT":
		if to.Kind == "CMD_NERV_NEXT" || isVNextInnerRole(to) {
			return "", true
		}
		return "VNEXT_CMD_BOUNDARY", false

	default:
		return "UNCLASSIFIED_PACKAGE", false
	}
}

func isDriverRole(r pkgRole) bool {
	return r.Kind == "M5_DRIVERS_ROOT" || r.Kind == "M5_DRIVERS_SHARED" || r.Kind == "M5_DRIVER"
}

func isTestkitRole(r pkgRole) bool {
	return r.Kind == "TESTKIT_CORE" || r.Kind == "TESTKIT_CHAOS" || r.Kind == "TESTKIT_FAKE"
}

func isProtobufImport(imp string) bool {
	return imp == "google.golang.org/protobuf" || strings.HasPrefix(imp, "google.golang.org/protobuf/")
}

func isConnectImport(imp string) bool {
	return imp == "connectrpc.com/connect" || strings.HasPrefix(imp, "connectrpc.com/connect/")
}

func isNATSImport(imp string) bool {
	return strings.HasPrefix(imp, "github.com/nats-io/")
}

func isSQLiteImport(imp string) bool {
	return strings.Contains(strings.ToLower(imp), "sqlite")
}

// isExternalImport 依据 Go 模块规范判定导入路径首段是否包含域名点号（精准区分第三方包与标准库内部如 v1.0.0 子路径）。
func isExternalImport(imp string) bool {
	first, _, _ := strings.Cut(imp, "/")
	return strings.Contains(first, ".")
}

func isVNextInnerRole(r pkgRole) bool {
	switch r.Kind {
	case "VNEXT_CORE", "VNEXT_WORKTREE", "VNEXT_SKILLS",
		"VNEXT_DRIVERBRIDGE", "VNEXT_STORAGE", "VNEXT_TRANSPORT",
		"VNEXT_MCP", "VNEXT_ARBITER", "VNEXT_API", "VNEXT_APP":
		return true
	default:
		return false
	}
}

func isVNextRole(r pkgRole) bool {
	return isVNextInnerRole(r) || r.Kind == "CMD_NERV_NEXT"
}

func isVNextForbiddenThirdParty(imp string) bool {
	return imp == "charm.land" || strings.HasPrefix(imp, "charm.land/") ||
		imp == "github.com/charmbracelet" || strings.HasPrefix(imp, "github.com/charmbracelet/") ||
		imp == "connectrpc.com" || strings.HasPrefix(imp, "connectrpc.com/")
}

func isVNextForbiddenTransitiveDep(dep string) bool {
	if isVNextForbiddenThirdParty(dep) {
		return true
	}
	for _, prefix := range []string{
		modulePath + "/internal/policy",
		modulePath + "/internal/collab",
		modulePath + "/internal/runtime",
		modulePath + "/internal/gateway",
		modulePath + "/internal/app",
		modulePath + "/clients",
		modulePath + "/sdk",
		modulePath + "/testkit",
		modulePath + "/cmd/probe",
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

// TestRepositoryArchitectureGuard 对真实仓库运行全部静态架构守卫规则（正面许可矩阵 G1–G6、DAG 无环、零僵尸目录）。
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

// TestReleaseBinaryTransitiveClosure 通过 go list -deps 校验发行二进制与 M0 实际传递依赖闭包绝不含 testkit 或 cmd/probe。
func TestReleaseBinaryTransitiveClosure(t *testing.T) {
	repoRoot := findRepoRoot(t)

	// 1. M0 传递依赖闭包严禁出现 connectrpc、仓内 internal、NATS 或 SQLite
	for _, pkg := range []string{"./pkg/nervpb/...", "./pkg/spi/..."} {
		cmd := exec.Command("go", "list", "-deps", pkg)
		cmd.Dir = repoRoot
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("go list -deps %s 失败: %v\n%s", pkg, err, out)
		}
		for _, dep := range strings.Split(strings.TrimSpace(string(out)), "\n") {
			dep = strings.TrimSpace(dep)
			if dep == "" {
				continue
			}
			if isConnectImport(dep) || isNATSImport(dep) || isSQLiteImport(dep) ||
				strings.HasPrefix(dep, modulePath+"/internal/") ||
				strings.HasPrefix(dep, modulePath+"/sdk/") ||
				strings.HasPrefix(dep, modulePath+"/testkit/") ||
				strings.HasPrefix(dep, modulePath+"/cmd/") {
				t.Fatalf("M0 包 %s 存在违规传递依赖: %s", pkg, dep)
			}
		}
	}

	// 2. 发行二进制（cmd/nervd、cmd/nervhub、cmd/nervctl、cmd/nerv-next）存在源码时，其传递依赖闭包严禁违规引入
	for _, binDir := range []string{"cmd/nervd", "cmd/nervhub", "cmd/nervctl", "cmd/nerv-next"} {
		matches, _ := filepath.Glob(filepath.Join(repoRoot, binDir, "*.go"))
		if len(matches) == 0 {
			continue
		}
		cmd := exec.Command("go", "list", "-deps", "./"+binDir)
		cmd.Dir = repoRoot
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("go list -deps ./%s 失败: %v\n%s", binDir, err, out)
		}
		for _, dep := range strings.Split(strings.TrimSpace(string(out)), "\n") {
			dep = strings.TrimSpace(dep)
			if dep == "" {
				continue
			}
			if strings.HasPrefix(dep, modulePath+"/testkit") || strings.HasPrefix(dep, modulePath+"/cmd/probe") {
				t.Fatalf("发行入口 %s 传递依赖闭包违规引入 %s", binDir, dep)
			}
			if binDir == "cmd/nervctl" && (strings.HasPrefix(dep, modulePath+"/internal/") || dep == modulePath+"/pkg/spi" || strings.HasPrefix(dep, modulePath+"/pkg/spi/")) {
				t.Fatalf("G4 违规：Headless 入口 cmd/nervctl 传递依赖闭包不得引入 %s", dep)
			}
			if binDir == "cmd/nerv-next" && isVNextForbiddenTransitiveDep(dep) {
				t.Fatalf("vNext 违规：发行入口 cmd/nerv-next 传递依赖闭包不得引入 %s", dep)
			}
		}
	}

	// 3. vnext/core 存在源码时，其传递依赖闭包必须保持 100% 纯 Go 标准库（零第三方依赖、零旧包）
	if coreFiles, _ := filepath.Glob(filepath.Join(repoRoot, "vnext/core", "*.go")); len(coreFiles) > 0 {
		cmd := exec.Command("go", "list", "-deps", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", "./vnext/core/...")
		cmd.Dir = repoRoot
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("go list -deps ./vnext/core/... 失败: %v\n%s", err, out)
		}
		for _, dep := range strings.Split(strings.TrimSpace(string(out)), "\n") {
			dep = strings.TrimSpace(dep)
			if dep == "" || dep == modulePath+"/vnext/core" || strings.HasPrefix(dep, modulePath+"/vnext/core/") {
				continue
			}
			t.Fatalf("vNext 违规：vnext/core 传递依赖闭包必须纯标准库，禁止引入 %s", dep)
		}
	}
}

// TestArchGuardNegativeCounterExamples 通过 22 组越层 import / 漏报修复 / 环路反例单测验证守卫真实有效。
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
			name:     "G1: pkg/nervpb 违规导入前缀相似仓内包 pkg/nervpb2",
			relFile:  "pkg/nervpb/nerv/v1/bad_prefix.go",
			content:  "package v1\nimport _ \"github.com/nerv-project/nerv/pkg/nervpb2\"\n",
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
			name:     "G2: M2(policy) 违规反向导入组合根 internal/app",
			relFile:  "internal/policy/bad_app.go",
			content:  "package policy\nimport _ \"github.com/nerv-project/nerv/internal/app\"\n",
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
			name:     "G4: clients/cli-tui 违规导入 pkg/spi（P1-16 收紧）",
			relFile:  "clients/cli-tui/bad_spi.go",
			content:  "package clitui\nimport _ \"github.com/nerv-project/nerv/pkg/spi\"\n",
			wantRule: "G4_HEADLESS_CLIENT",
		},
		{
			name:     "G3: M5 驱动根包违规导入 localstore",
			relFile:  "internal/drivers/bad_root_ls.go",
			content:  "package drivers\nimport _ \"github.com/nerv-project/nerv/internal/platform/localstore\"\n",
			wantRule: "G3_DRIVER_NO_STORAGE",
		},
		{
			name:     "G3: M5 驱动根包违规导入 NATS",
			relFile:  "internal/drivers/bad_root_nats.go",
			content:  "package drivers\nimport _ \"github.com/nats-io/nats.go\"\n",
			wantRule: "G3_DRIVER_NO_STORAGE",
		},
		{
			name:     "G3: M5 drivers/shared 违规反向导入具体驱动 codex",
			relFile:  "internal/drivers/shared/bad_rev.go",
			content:  "package shared\nimport _ \"github.com/nerv-project/nerv/internal/drivers/codex\"\n",
			wantRule: "G3_DRIVER_ISOLATION",
		},
		{
			name:     "G4: Headless CLI 违规导入 internal/gateway",
			relFile:  "clients/cli-tui/bad.go",
			content:  "package clitui\nimport _ \"github.com/nerv-project/nerv/internal/gateway\"\n",
			wantRule: "G4_HEADLESS_CLIENT",
		},
		{
			name:     "G4: cmd/nervd 极薄入口违规绕过 app 直导 pkg/spi",
			relFile:  "cmd/nervd/bad_spi.go",
			content:  "package main\nimport _ \"github.com/nerv-project/nerv/pkg/spi\"\n",
			wantRule: "G4_THIN_CMD",
		},
		{
			name:     "G5: M5 驱动协议读路径违规使用原始反引号别名 bufio.NewScanner",
			relFile:  "internal/drivers/codex/bad_scan.go",
			content:  "package codex\nimport (b `bufio`; \"io\")\nfunc f(r io.Reader){ _ = b.NewScanner(r) }\n",
			wantRule: "G5_NO_BUFIO_SCANNER",
		},
		{
			name:     "G5: internal/collab 非 store 子目录违规导入 SQLite",
			relFile:  "internal/collab/spaces/bad_sqlite.go",
			content:  "package spaces\nimport _ \"modernc.org/sqlite\"\n",
			wantRule: "G5_SQLITE_CONFINED",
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
			name:     "未归类生产包硬报错（防逃逸矩阵与 DAG）",
			relFile:  "internal/rogue/sneak.go",
			content:  "package rogue\n",
			wantRule: "UNCLASSIFIED_PACKAGE",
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

// TestVNextArchGuardRules 校验 vNext 四条防火墙（纯 stdlib 核心、单向零污染、三窄桥白名单、禁旧重负与无环 DAG）。
func TestVNextArchGuardRules(t *testing.T) {
	negCases := []struct {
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
			name:     "vnext/core 禁止导入旧 pkg/spi",
			relFile:  "vnext/core/bad_spi.go",
			content:  "package core\nimport _ \"github.com/nerv-project/nerv/pkg/spi\"\n",
			wantRule: "VNEXT_CORE_PURE",
		},
		{
			name:     "vnext/worktree 禁止导入旧 pkg/nervpb",
			relFile:  "vnext/worktree/bad_pb.go",
			content:  "package worktree\nimport _ \"github.com/nerv-project/nerv/pkg/nervpb/nerv/v1\"\n",
			wantRule: "VNEXT_PURE_PKG_BOUNDARY",
		},
		{
			name:     "vnext/skills 禁止导入第三方依赖",
			relFile:  "vnext/skills/bad_ext.go",
			content:  "package skills\nimport _ \"github.com/BurntSushi/toml\"\n",
			wantRule: "VNEXT_PURE_PKG_BOUNDARY",
		},
		{
			name:     "单向零污染：原仓 internal/app 严禁反向导入 vnext/core",
			relFile:  "internal/app/bad_vnext.go",
			content:  "package app\nimport _ \"github.com/nerv-project/nerv/vnext/core\"\n",
			wantRule: "VNEXT_ONE_WAY_ISOLATION",
		},
		{
			name:     "单向零污染：原仓 internal/runtime 严禁反向导入 vnext/mcp",
			relFile:  "internal/runtime/bad_vnext.go",
			content:  "package runtime\nimport _ \"github.com/nerv-project/nerv/vnext/mcp\"\n",
			wantRule: "VNEXT_ONE_WAY_ISOLATION",
		},
		{
			name:     "窄桥越界：vnext/driverbridge 禁止导入 localstore",
			relFile:  "vnext/driverbridge/bad_ls.go",
			content:  "package driverbridge\nimport _ \"github.com/nerv-project/nerv/internal/platform/localstore\"\n",
			wantRule: "VNEXT_BRIDGE_BOUNDARY",
		},
		{
			name:     "窄桥越界：vnext/storage 禁止导入 internal/drivers",
			relFile:  "vnext/storage/bad_drv.go",
			content:  "package storage\nimport _ \"github.com/nerv-project/nerv/internal/drivers/codex\"\n",
			wantRule: "VNEXT_BRIDGE_BOUNDARY",
		},
		{
			name:     "窄桥越界：vnext/transport 禁止导入 internal/policy",
			relFile:  "vnext/transport/bad_pol.go",
			content:  "package transport\nimport _ \"github.com/nerv-project/nerv/internal/policy\"\n",
			wantRule: "VNEXT_BRIDGE_BOUNDARY",
		},
		{
			name:     "vnext/mcp 禁止导入旧 internal/runtime",
			relFile:  "vnext/mcp/bad_rt.go",
			content:  "package mcp\nimport _ \"github.com/nerv-project/nerv/internal/runtime\"\n",
			wantRule: "VNEXT_NO_LEGACY_IMPORT",
		},
		{
			name:     "vnext/app 禁止导入旧 internal/app",
			relFile:  "vnext/app/bad_oldapp.go",
			content:  "package app\nimport _ \"github.com/nerv-project/nerv/internal/app\"\n",
			wantRule: "VNEXT_NO_LEGACY_IMPORT",
		},
		{
			name:     "vnext/api 禁止导入 connectrpc",
			relFile:  "vnext/api/bad_connect.go",
			content:  "package api\nimport _ \"connectrpc.com/connect\"\n",
			wantRule: "VNEXT_FORBIDDEN_THIRD_PARTY",
		},
		{
			name:     "vnext/arbiter 禁止导入 charm.land",
			relFile:  "vnext/arbiter/bad_charm.go",
			content:  "package arbiter\nimport _ \"charm.land/bubbletea/v2\"\n",
			wantRule: "VNEXT_FORBIDDEN_THIRD_PARTY",
		},
		{
			name:     "cmd/nerv-next 禁止导入旧 internal/app",
			relFile:  "cmd/nerv-next/bad_legacy.go",
			content:  "package main\nimport _ \"github.com/nerv-project/nerv/internal/app\"\n",
			wantRule: "VNEXT_CMD_BOUNDARY",
		},
		{
			name:     "未归类 vnext 子目录硬报错",
			relFile:  "vnext/rogue/sneak.go",
			content:  "package rogue\n",
			wantRule: "UNCLASSIFIED_PACKAGE",
		},
	}

	for _, tc := range negCases {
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

	// 正向白名单校验：合法三窄桥与 cmd/nerv-next 组装零违规
	t.Run("ValidVNextBridgeAndApp", func(t *testing.T) {
		tmp := t.TempDir()
		files := map[string]string{
			"vnext/core/a.go":         "package core\nimport _ \"context\"\n",
			"vnext/worktree/a.go":     "package worktree\nimport _ \"github.com/nerv-project/nerv/vnext/core\"\n",
			"vnext/skills/a.go":       "package skills\nimport _ \"embed\"\n",
			"vnext/driverbridge/a.go": "package driverbridge\nimport (\n\t_ \"github.com/nerv-project/nerv/vnext/core\"\n\t_ \"github.com/nerv-project/nerv/internal/drivers/codex\"\n\t_ \"github.com/nerv-project/nerv/pkg/spi\"\n\t_ \"github.com/nerv-project/nerv/pkg/nervpb/nerv/v1\"\n)\n",
			"vnext/storage/a.go":      "package storage\nimport (\n\t_ \"github.com/nerv-project/nerv/vnext/core\"\n\t_ \"github.com/nerv-project/nerv/internal/platform/localstore\"\n)\n",
			"vnext/transport/a.go":    "package transport\nimport (\n\t_ \"github.com/nerv-project/nerv/vnext/core\"\n\t_ \"github.com/nerv-project/nerv/internal/mesh\"\n)\n",
			"vnext/mcp/a.go":          "package mcp\nimport _ \"github.com/nerv-project/nerv/vnext/core\"\n",
			"vnext/arbiter/a.go":      "package arbiter\nimport _ \"github.com/nerv-project/nerv/vnext/core\"\n",
			"vnext/api/a.go":          "package api\nimport _ \"github.com/nerv-project/nerv/vnext/core\"\n",
			"vnext/app/a.go":          "package app\nimport (\n\t_ \"github.com/nerv-project/nerv/vnext/core\"\n\t_ \"github.com/nerv-project/nerv/vnext/driverbridge\"\n\t_ \"github.com/nerv-project/nerv/vnext/storage\"\n\t_ \"github.com/nerv-project/nerv/vnext/transport\"\n\t_ \"github.com/nerv-project/nerv/vnext/worktree\"\n\t_ \"github.com/nerv-project/nerv/vnext/skills\"\n\t_ \"github.com/nerv-project/nerv/vnext/mcp\"\n\t_ \"github.com/nerv-project/nerv/vnext/arbiter\"\n\t_ \"github.com/nerv-project/nerv/vnext/api\"\n)\n",
			"cmd/nerv-next/main.go":   "package main\nimport _ \"github.com/nerv-project/nerv/vnext/app\"\n",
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
			t.Fatalf("扫描正向 vNext 仓库异常: %v", err)
		}
		if len(violations) != 0 {
			t.Fatalf("合法 vNext 依赖拓扑不应产生任何违规，实际: %v", violations)
		}
	})

	// vNext 内部环路检测：vnext/mcp -> vnext/arbiter -> vnext/mcp 必须触发 MODULE_DAG_CYCLE
	t.Run("VNext_DAG_Cycle_Detection", func(t *testing.T) {
		tmp := t.TempDir()
		files := map[string]string{
			"vnext/mcp/a.go":     "package mcp\nimport _ \"github.com/nerv-project/nerv/vnext/arbiter\"\n",
			"vnext/arbiter/b.go": "package arbiter\nimport _ \"github.com/nerv-project/nerv/vnext/mcp\"\n",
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
			t.Fatalf("扫描 vNext 环路反例异常: %v", err)
		}
		foundCycle := false
		for _, v := range violations {
			if v.Rule == "MODULE_DAG_CYCLE" {
				foundCycle = true
				break
			}
		}
		if !foundCycle {
			t.Fatalf("vNext 循环依赖反例未触发 MODULE_DAG_CYCLE，实际: %v", violations)
		}
	})
}
