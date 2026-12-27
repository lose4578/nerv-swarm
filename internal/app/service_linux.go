//go:build linux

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

func systemctlArgs(scope serviceScope, sub ...string) []string {
	if scope == serviceScopeUser {
		return append([]string{"--user"}, sub...)
	}
	return sub
}

func runPlatformService(ctx context.Context, spec serviceSpec, out io.Writer, runner serviceCmdRunner) error {
	unitName := systemdUnitName(spec.Role)
	unitPath, err := systemdUnitPath(spec)
	if err != nil {
		return err
	}

	execSystemctl := func(sub ...string) ([]byte, error) {
		args := systemctlArgs(spec.Scope, sub...)
		raw, runErr := runner(ctx, "systemctl", args...)
		if runErr != nil {
			msg := strings.TrimSpace(string(raw))
			if msg != "" {
				return raw, fmt.Errorf("执行 systemctl %s 失败: %w\n%s", strings.Join(args, " "), runErr, msg)
			}
			return raw, fmt.Errorf("执行 systemctl %s 失败: %w", strings.Join(args, " "), runErr)
		}
		return raw, nil
	}

	switch spec.Action {
	case serviceActionInstall:
		content := renderSystemdUnit(spec)
		if spec.DryRun {
			fmt.Fprintf(out, "# 目标文件: %s\n", unitPath)
			fmt.Fprint(out, content)
			fmt.Fprintf(out, "# 待执行命令:\n#   systemctl %s\n#   systemctl %s\n",
				strings.Join(systemctlArgs(spec.Scope, "daemon-reload"), " "),
				strings.Join(systemctlArgs(spec.Scope, "enable", "--now", unitName), " "),
			)
			return nil
		}
		if err := os.MkdirAll(filepath.Dir(unitPath), 0o755); err != nil {
			return fmt.Errorf("创建 systemd unit 目录失败: %w", err)
		}
		if spec.DataDir != "" {
			if err := os.MkdirAll(spec.DataDir, 0o700); err != nil {
				return fmt.Errorf("创建数据目录 %s 失败: %w", spec.DataDir, err)
			}
		}
		if err := os.WriteFile(unitPath, []byte(content), 0o644); err != nil {
			return fmt.Errorf("写入 systemd unit %s 失败: %w", unitPath, err)
		}
		if _, err := execSystemctl("daemon-reload"); err != nil {
			return err
		}
		if _, err := execSystemctl("enable", "--now", unitName); err != nil {
			return err
		}
		fmt.Fprintf(out, "已安装并启动 systemd 服务 %s（%s）\n", unitName, unitPath)
		return nil

	case serviceActionUninstall:
		if spec.DryRun {
			fmt.Fprintf(out, "# 将移除文件: %s\n# 待执行命令:\n#   systemctl %s\n#   systemctl %s\n",
				unitPath,
				strings.Join(systemctlArgs(spec.Scope, "disable", "--now", unitName), " "),
				strings.Join(systemctlArgs(spec.Scope, "daemon-reload"), " "),
			)
			return nil
		}
		if _, err := execSystemctl("disable", "--now", unitName); err != nil {
			return err
		}
		if err := os.Remove(unitPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("删除 systemd unit %s 失败: %w", unitPath, err)
		}
		if _, err := execSystemctl("daemon-reload"); err != nil {
			return err
		}
		fmt.Fprintf(out, "已停止并卸载 systemd 服务 %s（%s）\n", unitName, unitPath)
		return nil

	case serviceActionStatus:
		if spec.DryRun {
			fmt.Fprintf(out, "# 待执行命令:\n#   systemctl %s\n",
				strings.Join(systemctlArgs(spec.Scope, "status", unitName, "--no-pager"), " "),
			)
			return nil
		}
		raw, err := execSystemctl("status", unitName, "--no-pager")
		if len(raw) > 0 {
			_, _ = out.Write(raw)
		}
		return err

	default:
		return fmt.Errorf("不支持的操作: %s", spec.Action)
	}
}
