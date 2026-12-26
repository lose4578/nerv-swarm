package mesh

import (
	"context"
	"io"
	"net"
	"sync"
	"time"
)

// leafProxyBridge 在本机 127.0.0.1:0 暴露轻量 TCP 转发监听端，将嵌入式 nats-server
// 外拨的 LeafNode TCP 流量经 SOCKS5 代理透明转往远端 Hub（解决 l20x-2 userspace-networking
// 下 nats-server 原生 net.Dial 无法直连 Tailscale 100.x 地址的问题）。
type leafProxyBridge struct {
	ln         net.Listener
	targetAddr string
	dialCtx    func(ctx context.Context, network, addr string) (net.Conn, error)

	ctx    context.Context
	cancel context.CancelFunc

	mu    sync.Mutex
	conns map[net.Conn]struct{}
	wg    sync.WaitGroup
}

func startLeafProxyBridge(targetAddr string, dialCtx func(ctx context.Context, network, addr string) (net.Conn, error)) (*leafProxyBridge, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	b := &leafProxyBridge{
		ln:         ln,
		targetAddr: targetAddr,
		dialCtx:    dialCtx,
		ctx:        ctx,
		cancel:     cancel,
		conns:      make(map[net.Conn]struct{}),
	}
	b.wg.Add(1)
	go b.acceptLoop()
	return b, nil
}

func (b *leafProxyBridge) Addr() string {
	return b.ln.Addr().String()
}

func (b *leafProxyBridge) trackConn(c net.Conn) {
	b.mu.Lock()
	b.conns[c] = struct{}{}
	b.mu.Unlock()
}

func (b *leafProxyBridge) untrackConn(c net.Conn) {
	b.mu.Lock()
	delete(b.conns, c)
	b.mu.Unlock()
}

func (b *leafProxyBridge) acceptLoop() {
	defer b.wg.Done()
	for {
		localConn, err := b.ln.Accept()
		if err != nil {
			return
		}
		b.wg.Add(1)
		go b.handleConn(localConn)
	}
}

func (b *leafProxyBridge) handleConn(localConn net.Conn) {
	defer b.wg.Done()
	b.trackConn(localConn)
	defer func() {
		b.untrackConn(localConn)
		_ = localConn.Close()
	}()

	dialCtx, cancel := context.WithTimeout(b.ctx, 10*time.Second)
	remoteConn, err := b.dialCtx(dialCtx, "tcp", b.targetAddr)
	cancel()
	if err != nil {
		return
	}
	b.trackConn(remoteConn)
	defer func() {
		b.untrackConn(remoteConn)
		_ = remoteConn.Close()
	}()

	done := make(chan struct{}, 2)
	copySide := func(dst, src net.Conn) {
		_, _ = io.Copy(dst, src)
		if cw, ok := dst.(interface{ CloseWrite() error }); ok {
			_ = cw.CloseWrite()
		}
		done <- struct{}{}
	}
	go copySide(remoteConn, localConn)
	go copySide(localConn, remoteConn)

	select {
	case <-done:
		// 任一方向结束或出错后关闭双向连接，避免半开连接悬挂
		_ = localConn.Close()
		_ = remoteConn.Close()
		<-done
	case <-b.ctx.Done():
		_ = localConn.Close()
		_ = remoteConn.Close()
		<-done
		<-done
	}
}

func (b *leafProxyBridge) Close() error {
	b.cancel()
	err := b.ln.Close()
	b.mu.Lock()
	for c := range b.conns {
		_ = c.Close()
	}
	b.mu.Unlock()
	b.wg.Wait()
	return err
}

func isLoopbackHost(host string) bool {
	if host == "localhost" || host == "127.0.0.1" || host == "::1" {
		return true
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return true
	}
	return false
}
