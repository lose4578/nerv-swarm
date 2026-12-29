package holder

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	holderv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/holder/v1"
)

func TestRuntimeUDSPathAndLegacyFallback(t *testing.T) {
	// 1. 优先使用 $XDG_RUNTIME_DIR/nerv
	xdg := t.TempDir()
	t.Setenv("XDG_RUNTIME_DIR", xdg)

	wantDir := filepath.Join(xdg, "nerv")
	if got := RuntimeUDSDir(); got != wantDir {
		t.Fatalf("设置 XDG_RUNTIME_DIR 时 RuntimeUDSDir 应为 %q，实际 %q", wantDir, got)
	}

	// 短于 100 字节且位于模拟 FUSE /data 路径的 stateDir 也必须迁移至本地运行期目录，绝不落盘在 data_dir 内
	fuseStateDir := "/data/work/demo/.local/state/nerv-swarm/node-1/drivers/claude/inst-1"
	gotUDS := HolderUDSPath(fuseStateDir)
	if filepath.Dir(gotUDS) != wantDir {
		t.Fatalf("HolderUDSPath 必须落在运行期目录 %q，实际 %q", wantDir, gotUDS)
	}
	base := filepath.Base(gotUDS)
	if !strings.HasPrefix(base, "nh-") || !strings.HasSuffix(base, ".sock") || len(base) != len("nh-")+16+len(".sock") {
		t.Fatalf("HolderUDSPath 文件名格式应为 nh-<16hex>.sock，实际 %q", base)
	}

	// NormalizeUDSPath 对 <stateDir>/holder.sock 与 HolderUDSPath(stateDir) 严格一致且幂等
	fromLegacy := NormalizeUDSPath(filepath.Join(fuseStateDir, "holder.sock"))
	if fromLegacy != gotUDS {
		t.Fatalf("NormalizeUDSPath(stateDir/holder.sock) 应与 HolderUDSPath 一致: got=%q want=%q", fromLegacy, gotUDS)
	}
	if idem := NormalizeUDSPath(gotUDS); idem != gotUDS {
		t.Fatalf("NormalizeUDSPath 必须幂等: got=%q want=%q", idem, gotUDS)
	}

	// 2. XDG_RUNTIME_DIR 为空时回退 <TempDir>/nerv-<uid>
	t.Setenv("XDG_RUNTIME_DIR", "")
	fallbackDir := RuntimeUDSDir()
	if filepath.Base(fallbackDir) != "nerv-"+strconv.Itoa(os.Getuid()) {
		t.Fatalf("无 XDG_RUNTIME_DIR 时应回退 nerv-<uid>，实际 %q", fallbackDir)
	}

	// 3. 兼容老 reattach 指向仍在旧路径存活的 socket（resolveDialUDSPath 自动回退已存在的原路径）
	t.Setenv("XDG_RUNTIME_DIR", xdg)
	legacyDir := t.TempDir()
	legacySock := filepath.Join(legacyDir, "holder.sock")
	ln, err := net.Listen("unix", legacySock)
	if err != nil {
		t.Fatalf("创建模拟旧路径 unix socket 失败: %v", err)
	}
	defer ln.Close()

	if resolved := resolveDialUDSPath(legacySock); resolved != legacySock {
		t.Fatalf("旧路径 socket 仍存在时 resolveDialUDSPath 应兼容回退原路径 %q，实际 %q", legacySock, resolved)
	}

	// 若新运行期路径已就绪，优先连接新路径
	srv, err := StartServer(ServerConfig{
		UDSPath:  legacySock,
		StateDir: legacyDir,
		Spec: &holderv1.HolderSpawnSpec{
			InstanceId:  "inst-uds-perm",
			RunEpoch:    1,
			ConnEpoch:   1,
			FramingMode: holderv1.FramingMode_FRAMING_MODE_NDJSON,
			Command:     "cat",
		},
	})
	if err != nil {
		t.Fatalf("StartServer 失败: %v", err)
	}
	defer func() {
		_, _, _ = SignalTree(srv.ChildPID(), srv.ChildPGID(), holderv1.SignalKind_SIGNAL_KIND_SIGKILL, time.Second)
		_ = srv.Close()
	}()

	if filepath.Dir(srv.UDSPath()) != wantDir {
		t.Fatalf("StartServer 实际绑定 UDS 必须位于运行期目录 %q，实际 %q", wantDir, srv.UDSPath())
	}
	fi, err := os.Stat(wantDir)
	if err != nil {
		t.Fatalf("检查运行期目录失败: %v", err)
	}
	if fi.Mode().Perm() != 0o700 {
		t.Fatalf("运行期目录权限必须为 0700，实际 %o", fi.Mode().Perm())
	}
	if resolved := resolveDialUDSPath(legacySock); resolved != srv.UDSPath() {
		t.Fatalf("新路径就绪后 resolveDialUDSPath 应优先命中新路径 %q，实际 %q", srv.UDSPath(), resolved)
	}
}

func TestLaunchDetachedHolder_DisableSystemdEnv(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("仅 Linux 验证 NERV_HOLDER_DISABLE_SYSTEMD 跳过 systemd-run")
	}
	fakeBinDir := t.TempDir()
	trapMarker := filepath.Join(t.TempDir(), "systemd-run-called")

	// 伪造可用的 systemctl 与带陷阱标记的 systemd-run：若被误调必留下标记文件并报错
	if err := os.WriteFile(filepath.Join(fakeBinDir, "systemctl"), []byte("#!/bin/sh\necho running\nexit 0\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(fakeBinDir, "systemd-run"), []byte("#!/bin/sh\ntouch "+trapMarker+"\nexit 9\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", fakeBinDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("DBUS_SESSION_BUS_ADDRESS", "unix:path=/tmp/fake-dbus")
	t.Setenv("NERV_HOLDER_DISABLE_SYSTEMD", "1")
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())

	// 假 holder 进程：收到 --uds 后立刻创建监听 socket 并写回 PID 供清理
	pidFile := filepath.Join(t.TempDir(), "fake-holder.pid")
	fakeHolder := filepath.Join(t.TempDir(), "fake-holder")
	script := `#!/bin/sh
echo $$ > "` + pidFile + `"
UDS=""
while [ $# -gt 0 ]; do
  if [ "$1" = "--uds" ]; then
    UDS="$2"
    shift 2
  else
    shift
  fi
done
exec python3 -u -c '
import socket, sys, time
s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
s.bind(sys.argv[1])
s.listen(1)
time.sleep(30)
' "$UDS"
`
	if err := os.WriteFile(fakeHolder, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stateDir := t.TempDir()
	res, err := LaunchDetachedHolder(ctx, LaunchOptions{
		HolderBinary:   fakeHolder,
		StateDir:       stateDir,
		DisableSystemd: false,
		ReadyTimeout:   3 * time.Second,
		Spec: &holderv1.HolderSpawnSpec{
			InstanceId: "env-disable-systemd-1",
			Command:    "/bin/true",
		},
	})
	if err != nil {
		t.Fatalf("NERV_HOLDER_DISABLE_SYSTEMD=1 下启动独立 holder 失败: %v", err)
	}
	t.Cleanup(func() {
		if raw, rErr := os.ReadFile(pidFile); rErr == nil {
			if pid, pErr := strconv.Atoi(strings.TrimSpace(string(raw))); pErr == nil && pid > 0 {
				_, _, _ = SignalTree(pid, pid, holderv1.SignalKind_SIGNAL_KIND_SIGKILL, time.Second)
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		}
		_ = os.Remove(res.UDSPath)
	})

	if res.UsedSystemdRun {
		t.Fatal("NERV_HOLDER_DISABLE_SYSTEMD=1 时 UsedSystemdRun 必须为 false")
	}
	if _, statErr := os.Stat(trapMarker); !os.IsNotExist(statErr) {
		t.Fatal("NERV_HOLDER_DISABLE_SYSTEMD=1 时严禁调用 systemd-run")
	}
	if filepath.Dir(res.UDSPath) != RuntimeUDSDir() {
		t.Fatalf("LaunchDetachedHolder UDS 必须落在运行期目录 %q，实际 %q", RuntimeUDSDir(), res.UDSPath)
	}
}
