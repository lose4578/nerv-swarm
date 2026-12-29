package holder

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
	"google.golang.org/protobuf/proto"
)

// RunCLI 是单二进制多角色 `nervd holder` 的最先分流入口。
// 在 daemon 配置、网络与 SQLite 初始化前直接进入此受限入口，仅承担 5 项极窄职责。
func RunCLI(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("nervd holder", flag.ContinueOnError)
	udsPath := fs.String("uds", "", "holder 监听 UDS 路径")
	stateDir := fs.String("state-dir", "", "holder 状态目录（环形日志与上行写日志）")
	specPath := fs.String("spec", "", "不可变 HolderSpawnSpec protobuf 文件路径")
	redirectStdio := fs.Bool("redirect-stdio", false, "启动时重定向进程 stdio 至独立日志")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *stateDir == "" || *specPath == "" {
		return fmt.Errorf("nervd holder 必须提供 --state-dir 与 --spec")
	}

	logPath := filepath.Join(*stateDir, "holder.log")
	selfCheck, err := ApplySelfKeepalive(logPath, *redirectStdio)
	if err != nil {
		return err
	}

	rawSpec, err := os.ReadFile(*specPath)
	if err != nil {
		return fmt.Errorf("读取 HolderSpawnSpec 失败: %w", err)
	}
	spec := new(holderv1.HolderSpawnSpec)
	if err := proto.Unmarshal(rawSpec, spec); err != nil {
		return fmt.Errorf("解析 HolderSpawnSpec 失败: %w", err)
	}

	srv, err := StartServer(ServerConfig{
		UDSPath:   *udsPath,
		StateDir:  *stateDir,
		Spec:      spec,
		SelfCheck: selfCheck,
	})
	if err != nil {
		return err
	}

	// 受管子进程运行期间 holder 永保活；子进程退出后等待控制端读完 ProcessExitedNotice 并断开（上限 5s）后自动退出，零残留
	go func() {
		select {
		case <-ctx.Done():
			_ = srv.Close()
		case <-srv.ChildExited():
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				if !srv.HasActiveController() {
					time.Sleep(100 * time.Millisecond)
					break
				}
				select {
				case <-ctx.Done():
					_ = srv.Close()
					return
				case <-time.After(50 * time.Millisecond):
				}
			}
			_ = srv.Close()
		}
	}()
	srv.Wait()
	cleanupSelfKeepalive()
	return nil
}
