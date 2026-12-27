//go:build darwin

package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

func launchdDomain(scope serviceScope) string {
	if scope == serviceScopeSystem {
		return "system"
	}
	return fmt.Sprintf("gui/%d", os.Getuid())
}

func runPlatformService(ctx context.Context, spec serviceSpec, out io.Writer, runner serviceCmdRunner) error {
	label := launchdLabel(spec.Role)
	domain := launchdDomain(spec.Scope)
	target := domain + "/" + label
	plistPath, err := launchdPlistPath(spec)
	if err != nil {
		return err
	}

	execLaunchctl := func(args ...string) ([]byte, error) {
		raw, runErr := runner(ctx, "launchctl", args...)
		if runErr != nil {
			msg := strings.TrimSpace(string(raw))
			if msg != "" {
				return raw, fmt.Errorf("执行 launchctl %s 失败: %w\n%s", strings.Join(args, " "), runErr, msg)
			}
			return raw, fmt.Errorf("执行 launchctl %s 失败: %w", strings.Join(args, " "), runErr)
		}
		return raw, nil
	}

	switch spec.Action {
	case serviceActionInstall:
		content := renderLaunchdPlist(spec)
		if spec.DryRun {
			fmt.Fprintf(out, "# 目标文件: %s\n", plistPath)
			fmt.Fprint(out, content)
			fmt.Fprintf(out, "# 待执行命令:\n#   launchctl bootstrap %s %s\n", domain, plistPath)
			return nil
		}
		if err := os.MkdirAll(filepath.Dir(plistPath), 0o755); err != nil {
			return fmt.Errorf("创建 launchd plist 目录失败: %w", err)
		}
		if err := os.MkdirAll(launchdLogDir(spec), 0o755); err != nil {
			return fmt.Errorf("创建日志目录失败: %w", err)
		}
		if spec.DataDir != "" {
			if err := os.MkdirAll(spec.DataDir, 0o700); err != nil {
				return fmt.Errorf("创建数据目录 %s 失败: %w", spec.DataDir, err)
			}
		}
		if err := os.WriteFile(plistPath, []byte(content), 0o644); err != nil {
			return fmt.Errorf("写入 launchd plist %s 失败: %w", plistPath, err)
		}
		if _, err := execLaunchctl("bootstrap", domain, plistPath); err != nil {
			return err
		}
		fmt.Fprintf(out, "已安装并加载 launchd 服务 %s（%s）\n", label, plistPath)
		return nil

	case serviceActionUninstall:
		if spec.DryRun {
			fmt.Fprintf(out, "# 将移除文件: %s\n# 待执行命令:\n#   launchctl bootout %s\n", plistPath, target)
			return nil
		}
		if _, err := execLaunchctl("bootout", target); err != nil {
			return err
		}
		if err := os.Remove(plistPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("删除 launchd plist %s 失败: %w", plistPath, err)
		}
		fmt.Fprintf(out, "已卸载 launchd 服务 %s（%s）\n", label, plistPath)
		return nil

	case serviceActionStatus:
		if spec.DryRun {
			fmt.Fprintf(out, "# 待执行命令:\n#   launchctl print %s\n", target)
			return nil
		}
		raw, err := execLaunchctl("print", target)
		if len(raw) > 0 {
			_, _ = out.Write(raw)
		}
		return err

	default:
		return fmt.Errorf("不支持的操作: %s", spec.Action)
	}
}
