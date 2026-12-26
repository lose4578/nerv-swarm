// Package harness 提供 Wave 0 双形态（standalone 单进程与真实双进程 Hub+Node 回环 OS 进程）
// skeleton-e2e 编排底座与受管进程夹具。本包仅允许在 *_test.go 中导入。
package harness

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"
)

// ReserveLoopbackPort 分配一个当前可用的本机回环 TCP 端口地址（如 127.0.0.1:43210）。
func ReserveLoopbackPort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("分配回环端口失败: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

// WaitTCPReady 在超时窗口内等待目标 TCP 监听端口就绪。
func WaitTCPReady(ctx context.Context, addr string) error {
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("等待端口 %s 就绪超时: %w", addr, ctx.Err())
		case <-ticker.C:
		}
	}
}

// ManagedProcessSpec 描述受管测试 OS 进程（如 nervd hub / nervd node / nervd standalone）。
type ManagedProcessSpec struct {
	Name       string
	Binary     string
	Args       []string
	WorkDir    string
	Env        []string
	ReadyAddr  string // 可选：非空时启动后轮询该 TCP 端口直至连通
	ReadyDelay time.Duration
}

// ManagedProcess 封装独立进程组运行的测试子进程，确保测试退出时零残留并支持故障重启。
type ManagedProcess struct {
	spec ManagedProcessSpec

	mu     sync.Mutex
	cmd    *exec.Cmd
	stdout bytes.Buffer
	stderr bytes.Buffer
	doneCh chan struct{}
	err    error
}

// StartManagedProcess 在独立进程组中拉起测试 OS 子进程并自动注册 t.Cleanup 清理。
func StartManagedProcess(t *testing.T, spec ManagedProcessSpec) *ManagedProcess {
	t.Helper()
	p := &ManagedProcess{spec: spec}
	if err := p.Start(); err != nil {
		t.Fatalf("拉起受管进程 %s 失败: %v", spec.Name, err)
	}
	t.Cleanup(func() {
		_ = p.Stop(3 * time.Second)
	})
	return p
}

// Start 启动受管子进程并按配置等待就绪。
func (p *ManagedProcess) Start() error {
	p.mu.Lock()
	if p.cmd != nil && p.cmd.Process != nil {
		p.mu.Unlock()
		return fmt.Errorf("进程 %s 已处于运行态", p.spec.Name)
	}
	p.stdout.Reset()
	p.stderr.Reset()
	cmd := exec.Command(p.spec.Binary, p.spec.Args...)
	cmd.Dir = p.spec.WorkDir
	if len(p.spec.Env) > 0 {
		cmd.Env = append(os.Environ(), p.spec.Env...)
	}
	// 独立进程组，便于测试清理或模拟进程崩溃时彻底回收。
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Stdout = &lockedBuffer{mu: &p.mu, buf: &p.stdout}
	cmd.Stderr = &lockedBuffer{mu: &p.mu, buf: &p.stderr}

	if err := cmd.Start(); err != nil {
		p.mu.Unlock()
		return err
	}
	doneCh := make(chan struct{})
	p.cmd = cmd
	p.doneCh = doneCh
	p.err = nil
	p.mu.Unlock()

	go func() {
		err := cmd.Wait()
		p.mu.Lock()
		p.err = err
		p.mu.Unlock()
		close(doneCh)
	}()

	if p.spec.ReadyAddr != "" {
		timeout := p.spec.ReadyDelay
		if timeout <= 0 {
			timeout = 10 * time.Second
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		if err := WaitTCPReady(ctx, p.spec.ReadyAddr); err != nil {
			_ = p.Stop(2 * time.Second)
			return fmt.Errorf("%w\nstdout:\n%s\nstderr:\n%s", err, p.Stdout(), p.Stderr())
		}
	}
	return nil
}

// PID 返回当前受管进程 PID（未运行返回 0）。
func (p *ManagedProcess) PID() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cmd == nil || p.cmd.Process == nil {
		return 0
	}
	return p.cmd.Process.Pid
}

// KillHard 仅向主进程发送 SIGKILL（模拟 nervd 异常崩溃，不杀已逃逸独立 scope 的 nerv-holder）。
func (p *ManagedProcess) KillHard() error {
	p.mu.Lock()
	cmd := p.cmd
	doneCh := p.doneCh
	p.mu.Unlock()
	if cmd == nil || cmd.Process == nil {
		return nil
	}
	if err := cmd.Process.Signal(syscall.SIGKILL); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return err
	}
	if doneCh != nil {
		<-doneCh
	}
	p.mu.Lock()
	p.cmd = nil
	p.mu.Unlock()
	return nil
}

// Stop 优雅停止整个受管测试进程组，超时后强杀，保证零残留。
func (p *ManagedProcess) Stop(grace time.Duration) error {
	p.mu.Lock()
	cmd := p.cmd
	doneCh := p.doneCh
	p.mu.Unlock()
	if cmd == nil || cmd.Process == nil {
		return nil
	}
	pgid := cmd.Process.Pid
	_ = syscall.Kill(-pgid, syscall.SIGTERM)
	if doneCh != nil {
		select {
		case <-doneCh:
		case <-time.After(grace):
			_ = syscall.Kill(-pgid, syscall.SIGKILL)
			<-doneCh
		}
	}
	p.mu.Lock()
	p.cmd = nil
	p.mu.Unlock()
	return nil
}

// Restart 重启受管进程（用于验证跨重启保活、STOP 不复活与启动对账）。
func (p *ManagedProcess) Restart() error {
	if err := p.Stop(3 * time.Second); err != nil {
		return err
	}
	return p.Start()
}

// Stdout 返回已捕获的标准输出快照。
func (p *ManagedProcess) Stdout() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stdout.String()
}

// Stderr 返回已捕获的标准错误快照。
func (p *ManagedProcess) Stderr() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stderr.String()
}

// DualProcessLayout 描述真实双进程（Hub + Node）回环 OS 集群的目录与端口布局。
type DualProcessLayout struct {
	RootDir        string
	HubDataDir     string
	NodeDataDir    string
	HubNATSAddr    string
	HubGatewayAddr string
	NodeGatewayAddr string
	NodeMCPAddr    string
}

// NewDualProcessLayout 在 t.TempDir() 下分配互不冲突的双进程目录与回环端口。
func NewDualProcessLayout(t *testing.T) DualProcessLayout {
	t.Helper()
	root := t.TempDir()
	hubDir := filepath.Join(root, "hub")
	nodeDir := filepath.Join(root, "node")
	for _, dir := range []string{hubDir, nodeDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("创建双进程数据目录 %s 失败: %v", dir, err)
		}
	}
	return DualProcessLayout{
		RootDir:         root,
		HubDataDir:      hubDir,
		NodeDataDir:     nodeDir,
		HubNATSAddr:     ReserveLoopbackPort(t),
		HubGatewayAddr:  ReserveLoopbackPort(t),
		NodeGatewayAddr: ReserveLoopbackPort(t),
		NodeMCPAddr:     ReserveLoopbackPort(t),
	}
}

type lockedBuffer struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (w *lockedBuffer) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}
