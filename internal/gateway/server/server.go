// Package server 实现 M6 单端口 HTTP/1.1 + h2c ConnectRPC 网关、UDS 监听、
// 认证与前向特性协商中间件、以及静态 Web Console 与独立 TCB 路由 CSP 安全托管。
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/gateway"
	"github.com/nerv-project/nerv/internal/gateway/handlers"
	"github.com/nerv-project/nerv/internal/gateway/prefs"
	"github.com/nerv-project/nerv/internal/gateway/streaming"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
)

// TCBStrictCSP 是 /tcb/confirm 独立可信路由强制下发的严格 CSP（零 unsafe-inline / unsafe-eval）。
const TCBStrictCSP = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; object-src 'none'; base-uri 'none'; form-action 'self'"

// WebConsoleCSP 是常规 Web Console 主控台静态路由响应头（S-02：去 'unsafe-inline'、img-src 增 blob:、含 frame-ancestors 'none'）。
const WebConsoleCSP = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data: blob:; connect-src 'self'; frame-ancestors 'none'; object-src 'none'; base-uri 'self'; form-action 'self'"

// DefaultSupportedFeatures 声明 Wave 1 网关支持的标准协议特性集合。
var DefaultSupportedFeatures = []string{
	"event_ref_barriers",
	"blind_round_escrow",
	"device_bound_sign",
	"draft_wait_60s",
	"op_key_lookup",
	"tcb_csp_isolation",
	"emergency_stop_all_owned",
}

// Deps 汇集网关全部注入依赖（均通过接口注入，严禁直接依赖存储或横向模块）。
type Deps struct {
	KV               spi.KVStore
	Mesh             gateway.MeshBackend
	Swarm            gateway.SwarmBackend
	Collab           gateway.CollabBackend
	Inbox            gateway.InboxBackend
	Diagnostic       gateway.DiagnosticBackend
	Federation       gateway.FederationBackend
	Draft            gateway.DraftBackend
	GlobalForum      gateway.GlobalForumBackend
	SurfaceDetail    gateway.SurfaceDetailBackend
	FederationAdmin  gateway.FederationAdminBackend
	Operator         gateway.OperatorBackend
	HomePlacement    gateway.HomePlacementBackend
	AgentLifecycle   gateway.AgentLifecycleBackend
	DeviceAuth       gateway.DeviceAuthBackend
	AuthStore        *gateway.TokenAuthStore
	NodeJoin         gateway.NodeJoinBackend
	AgentActivity    gateway.AgentActivityBackend
	TaskBoard        gateway.TaskBoardBackend
	ConsoleApproval  gateway.ConsoleApprovalBackend
	ScopeReplayer    gateway.ScopeReplayer
	Barriers         streaming.BarrierProvider
	Streams          *streaming.Hub
	DefaultPrincipal *nervv1.Principal
}

// Server 承载单端口 HTTP/h2c 与可选 UDS 的 Headless ConnectRPC 网关。
type Server struct {
	cfg               gateway.Config
	deps              Deps
	hub               *streaming.Hub
	mux               *http.ServeMux
	tcbMux            *http.ServeMux
	loginLimiter      *loginRateLimiter
	supportedFeatures map[string]struct{}
	services          []string
	shutdownCtx       context.Context
	shutdownCancel    context.CancelFunc
	mu                sync.Mutex
	httpServer        *http.Server
	tcbServer         *http.Server
	udsServer         *http.Server
}

// New 构造并挂载全部 7 个 nerv.v1 服务、v1alpha1.PreferenceService 及静态/TCB 路由。
func New(cfg gateway.Config, deps Deps) *Server {
	if cfg.ProtocolVersion == "" {
		cfg.ProtocolVersion = gateway.DefaultProtocolVersion
	}
	if len(cfg.SupportedFeatures) == 0 {
		cfg.SupportedFeatures = append([]string(nil), DefaultSupportedFeatures...)
	} else {
		cfg.SupportedFeatures = append([]string(nil), cfg.SupportedFeatures...)
	}
	featSet := make(map[string]struct{}, len(cfg.SupportedFeatures)+1)
	for _, f := range cfg.SupportedFeatures {
		featSet[f] = struct{}{}
	}
	// 默认关闭二次认证且注入了 ConsoleApprovalBackend 时，仅在当前实例副本宣告直批特性位（不改全局 DefaultSupportedFeatures）。
	if !cfg.RequireTCBApproval && deps.ConsoleApproval != nil {
		if _, exists := featSet[gateway.FeatureConsoleDirectApproval]; !exists {
			cfg.SupportedFeatures = append(cfg.SupportedFeatures, gateway.FeatureConsoleDirectApproval)
			featSet[gateway.FeatureConsoleDirectApproval] = struct{}{}
		}
	}

	hub := deps.Streams
	if hub == nil {
		hub = streaming.NewHub(streaming.DefaultBufferSize, deps.Barriers)
	}

	if cfg.AuthResolver == nil && deps.AuthStore != nil {
		cfg.AuthResolver = deps.AuthStore.Resolve
	}

	services := []string{
		nervv1connect.MeshServiceName,
		nervv1connect.SwarmServiceName,
		nervv1connect.CollabServiceName,
		nervv1connect.InboxServiceName,
		nervv1connect.StreamServiceName,
		nervv1connect.DiagnosticServiceName,
		nervv1connect.FederationServiceName,
		nervv1alpha1connect.PreferenceServiceName,
		nervv1alpha1connect.GlobalForumServiceName,
		nervv1alpha1connect.SurfaceDetailServiceName,
		nervv1alpha1connect.FederationAdminServiceName,
		nervv1alpha1connect.OperatorServiceName,
		nervv1alpha1connect.HomePlacementServiceName,
		nervv1alpha1connect.AgentLifecycleServiceName,
		nervv1alpha1connect.DeviceAuthServiceName,
		nervv1alpha1connect.NodeJoinServiceName,
		nervv1alpha1connect.AgentActivityServiceName,
		nervv1alpha1connect.TaskBoardServiceName,
		nervv1alpha1connect.ConsoleApprovalServiceName,
	}

	seenStore := prefs.NewSeenStore(deps.KV)
	prefHandler := prefs.NewPreferenceHandler(deps.KV)

	mux := http.NewServeMux()
	tcbMux := http.NewServeMux()
	mount := func(p string, h http.Handler) {
		mux.Handle(p, h)
	}

	shutdownCtx, shutdownCancel := context.WithCancel(context.Background())
	s := &Server{
		cfg:               cfg,
		deps:              deps,
		hub:               hub,
		mux:               mux,
		tcbMux:            tcbMux,
		loginLimiter:      newLoginRateLimiter(loginRateLimitWindow, loginRateLimitMax),
		supportedFeatures: featSet,
		services:          services,
		shutdownCtx:       shutdownCtx,
		shutdownCancel:    shutdownCancel,
	}

	handlerOpts := []connect.HandlerOption{
		connect.WithInterceptors(s.requiredFeaturesInterceptor()),
	}

	inboxHandler := handlers.NewInboxHandler(deps.Inbox, seenStore, hub, cfg.AllowUDSNativeReply, cfg.LocalTrustOnly)
	fedHandler := handlers.NewFederationHandler(deps.Federation, hub)
	deviceAuthHandler := handlers.NewDeviceAuthHandler(deps.DeviceAuth)

	mount(nervv1connect.NewMeshServiceHandler(handlers.NewMeshHandler(deps.Mesh), handlerOpts...))
	mount(nervv1connect.NewSwarmServiceHandler(handlers.NewSwarmHandler(deps.Swarm, cfg.LocalTrustOnly), handlerOpts...))
	mount(nervv1connect.NewCollabServiceHandler(handlers.NewCollabHandler(deps.Collab, hub), handlerOpts...))
	mount(nervv1connect.NewInboxServiceHandler(inboxHandler, handlerOpts...))
	mount(nervv1connect.NewStreamServiceHandler(handlers.NewStreamHandlerWithReplayer(hub, deps.Draft, deps.ScopeReplayer), handlerOpts...))
	mount(nervv1connect.NewDiagnosticServiceHandler(handlers.NewDiagnosticHandler(deps.Diagnostic, cfg, services), handlerOpts...))
	mount(nervv1connect.NewFederationServiceHandler(fedHandler, handlerOpts...))
	mount(nervv1alpha1connect.NewPreferenceServiceHandler(prefHandler, handlerOpts...))
	mount(nervv1alpha1connect.NewGlobalForumServiceHandler(handlers.NewGlobalForumHandler(deps.GlobalForum, hub), handlerOpts...))
	mount(nervv1alpha1connect.NewSurfaceDetailServiceHandler(handlers.NewSurfaceDetailHandler(deps.SurfaceDetail), handlerOpts...))
	mount(nervv1alpha1connect.NewFederationAdminServiceHandler(handlers.NewFederationAdminHandler(deps.FederationAdmin), handlerOpts...))
	mount(nervv1alpha1connect.NewOperatorServiceHandler(handlers.NewOperatorHandler(deps.Operator), handlerOpts...))
	mount(nervv1alpha1connect.NewHomePlacementServiceHandler(handlers.NewHomePlacementHandler(deps.HomePlacement), handlerOpts...))
	mount(nervv1alpha1connect.NewAgentLifecycleServiceHandler(handlers.NewAgentLifecycleHandler(deps.AgentLifecycle), handlerOpts...))
	mount(nervv1alpha1connect.NewDeviceAuthServiceHandler(deviceAuthHandler, handlerOpts...))
	mount(nervv1alpha1connect.NewNodeJoinServiceHandler(handlers.NewNodeJoinHandler(deps.NodeJoin), handlerOpts...))
	mount(nervv1alpha1connect.NewAgentActivityServiceHandler(handlers.NewAgentActivityHandler(deps.AgentActivity), handlerOpts...))
	mount(nervv1alpha1connect.NewTaskBoardServiceHandler(handlers.NewTaskBoardHandler(deps.TaskBoard), handlerOpts...))
	mount(nervv1alpha1connect.NewConsoleApprovalServiceHandler(
		handlers.NewConsoleApprovalHandler(deps.ConsoleApproval, deps.Inbox, hub, cfg.RequireTCBApproval, cfg.AllowUDSNativeReply),
		handlerOpts...,
	))

	s.registerAuthHTTPRoutes(mux)
	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.Handle("/tcb/", s.tcbStaticHandler())
	mux.Handle("/tcb", http.RedirectHandler("/tcb/confirm", http.StatusTemporaryRedirect))
	mux.Handle("/", s.webConsoleStaticHandler())

	// S-04：独立 TCB 监听器仅挂载 /tcb/*、最小会话自检/登录（GET /auth/me 与 POST /auth/login）、
	// 签字所需最小 RPC 与 WebAuthn 注册双 RPC（严禁放行 /auth/tokens*、设备管理/查询/吊销或其余业务接口）。
	inboxPath, inboxHTTP := nervv1connect.NewInboxServiceHandler(inboxHandler, handlerOpts...)
	tcbMux.Handle(inboxPath, tcbAllowedMethodsOnly(inboxHTTP, map[string]bool{
		nervv1connect.InboxServiceGetCardProcedure:          true,
		nervv1connect.InboxServiceDecideCardProcedure:       true,
		nervv1connect.InboxServiceGetNativePayloadProcedure: true,
	}))
	fedPath, fedHTTP := nervv1connect.NewFederationServiceHandler(fedHandler, handlerOpts...)
	tcbMux.Handle(fedPath, tcbAllowedMethodsOnly(fedHTTP, map[string]bool{
		nervv1connect.FederationServiceSignProposalProcedure: true,
	}))
	devAuthPath, devAuthHTTP := nervv1alpha1connect.NewDeviceAuthServiceHandler(deviceAuthHandler, handlerOpts...)
	tcbMux.Handle(devAuthPath, tcbAllowedMethodsOnly(devAuthHTTP, map[string]bool{
		nervv1alpha1connect.DeviceAuthServiceBeginWebAuthnRegisterProcedure:  true,
		nervv1alpha1connect.DeviceAuthServiceFinishWebAuthnRegisterProcedure: true,
	}))
	s.registerTCBAuthHTTPRoutes(tcbMux)
	tcbMux.Handle("/tcb/", s.tcbStaticHandler())
	tcbMux.Handle("/tcb", http.RedirectHandler("/tcb/confirm", http.StatusTemporaryRedirect))
	tcbMux.HandleFunc("/", s.handleTCBRootRedirect)

	return s
}

// StreamHub 返回网关内部 L1 扇出中枢，供组合根桥接后端事件推送。
func (s *Server) StreamHub() *streaming.Hub {
	return s.hub
}

// Handler 返回标准 HTTP/h2c 处理器（标记 viaUDS=false, viaTCB=false）。
func (s *Server) Handler() http.Handler {
	return s.wrapHandler(false, false)
}

// TCBHandler 返回独立 TCB origin 监听器处理器（S-04：标记 viaTCB=true、零 CORS、仅放行签字最小面）。
func (s *Server) TCBHandler() http.Handler {
	return s.wrapHandler(false, true)
}

// UDSHandler 返回面向本机 Unix Domain Socket 的处理器（标记 viaUDS=true 以执行 FA-6 门禁）。
func (s *Server) UDSHandler() http.Handler {
	return s.wrapHandler(true, false)
}

// listenerBaseContext 将单监听器运行期上下文与网关级 shutdownCtx 绑定，
// 任一侧取消均立即取消该监听器上所有在途请求与长流 RPC 的 r.Context()。
func (s *Server) listenerBaseContext(ctx context.Context) (context.Context, context.CancelFunc) {
	baseCtx, cancel := context.WithCancel(s.shutdownCtx)
	stop := context.AfterFunc(ctx, cancel)
	return baseCtx, func() {
		stop()
		cancel()
	}
}

// shutdownHTTPServer 优先执行优雅关闭，若超时或返回错误则强制 Close 兜底，防止长流无限挂起。
func shutdownHTTPServer(ctx context.Context, srv *http.Server) error {
	if srv == nil {
		return nil
	}
	if err := srv.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		_ = srv.Close()
		return err
	}
	return nil
}

// ServeTCB 在独立 net.Listener 上启动 TCB 隔离 origin 服务器并在 ctx 取消时优雅关闭（S-04）。
func (s *Server) ServeTCB(ctx context.Context, ln net.Listener) error {
	baseCtx, baseCancel := s.listenerBaseContext(ctx)
	defer baseCancel()

	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	srv := &http.Server{
		Addr:              ln.Addr().String(),
		Handler:           s.TCBHandler(),
		Protocols:         &protocols,
		ReadHeaderTimeout: 15 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return baseCtx },
	}
	s.mu.Lock()
	s.tcbServer = srv
	s.mu.Unlock()

	errCh := make(chan error, 1)
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownHTTPServer(shutCtx, srv)
		return <-errCh
	}
}

// NewHTTPServer 创建同时支持 HTTP/1.1、Connect、gRPC-Web 与 h2c（非加密 HTTP/2）的单端口服务器。
func (s *Server) NewHTTPServer(addr string) *http.Server {
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	return &http.Server{
		Addr:              addr,
		Handler:           s.Handler(),
		Protocols:         &protocols,
		ReadHeaderTimeout: 15 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return s.shutdownCtx },
	}
}

// ListenAndServe 在指定 TCP 地址启动单端口 HTTP/h2c 网关并在 ctx 取消时优雅关闭。
func (s *Server) ListenAndServe(ctx context.Context, addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("监听网关地址 %s 失败: %w", addr, err)
	}
	return s.Serve(ctx, ln)
}

// Serve 在既有 net.Listener 上提供 HTTP/h2c 网关服务。
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	baseCtx, baseCancel := s.listenerBaseContext(ctx)
	defer baseCancel()

	srv := s.NewHTTPServer(ln.Addr().String())
	srv.BaseContext = func(net.Listener) context.Context { return baseCtx }
	s.mu.Lock()
	s.httpServer = srv
	s.mu.Unlock()

	errCh := make(chan error, 1)
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownHTTPServer(shutCtx, srv)
		return <-errCh
	}
}

// ListenAndServeUDS 在指定 Unix Domain Socket 路径启动网关监听（默认 0600 权限，强制启用 FA-6 UDS 标记）。
func (s *Server) ListenAndServeUDS(ctx context.Context, sockPath string) error {
	if err := os.MkdirAll(filepath.Dir(sockPath), 0o700); err != nil {
		return fmt.Errorf("创建 UDS 目录失败: %w", err)
	}
	_ = os.Remove(sockPath)

	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		return fmt.Errorf("监听 UDS %s 失败: %w", sockPath, err)
	}
	if err := os.Chmod(sockPath, 0o600); err != nil {
		_ = ln.Close()
		return fmt.Errorf("设置 UDS 权限失败: %w", err)
	}

	baseCtx, baseCancel := s.listenerBaseContext(ctx)
	defer baseCancel()

	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	srv := &http.Server{
		Handler:           s.UDSHandler(),
		Protocols:         &protocols,
		ReadHeaderTimeout: 15 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return baseCtx },
	}
	s.mu.Lock()
	s.udsServer = srv
	s.mu.Unlock()

	errCh := make(chan error, 1)
	go func() {
		defer os.Remove(sockPath)
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownHTTPServer(shutCtx, srv)
		return <-errCh
	}
}

// Shutdown 优雅关闭全部正在运行的 HTTP、TCB 与 UDS 监听器。
func (s *Server) Shutdown(ctx context.Context) error {
	// 立即取消网关级上下文并关闭流中枢，一步解除所有在途长流 RPC 阻塞。
	if s.shutdownCancel != nil {
		s.shutdownCancel()
	}
	if s.hub != nil {
		s.hub.Close()
	}
	s.mu.Lock()
	httpSrv := s.httpServer
	tcbSrv := s.tcbServer
	udsSrv := s.udsServer
	s.mu.Unlock()

	var firstErr error
	for _, srv := range []*http.Server{httpSrv, tcbSrv, udsSrv} {
		if err := shutdownHTTPServer(ctx, srv); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (s *Server) wrapHandler(viaUDS, viaTCB bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := strings.TrimSpace(r.Header.Get("Origin"))
		secFetchSite := strings.TrimSpace(r.Header.Get("Sec-Fetch-Site"))

		// S2-P1-14：服务端 Host 白名单独立校验（UDS 除外；当配置 AllowedHosts 时逐请求硬验）。
		if !viaUDS && !s.isAllowedHost(r.Host) {
			http.Error(w, "Host 不在允许白名单内", http.StatusForbidden)
			return
		}

		if viaTCB {
			// S-04：独立 TCB 监听器严禁发出任何 CORS 头；若携带 Origin 则必须与本监听器 Host 或配置 TCBOrigin 精确同源。
			if origin != "" && !s.isAllowedTCBOrigin(origin, r.Host) {
				http.Error(w, "TCB origin 不匹配，拒绝跨源请求", http.StatusForbidden)
				return
			}
			if r.Method == http.MethodOptions {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
		} else if !strings.HasPrefix(r.URL.Path, "/tcb") {
			// S-01 / S2-P1-14：独立校验浏览器 Origin 白名单，严禁反射任意外部 Origin！
			if origin != "" {
				if !s.isAllowedCORSOrigin(origin, r.Host) {
					http.Error(w, "CORS Origin 不在允许白名单内", http.StatusForbidden)
					return
				}
				applyAllowedCORSHeaders(w, origin)
			}
			if r.Method == http.MethodOptions {
				w.WriteHeader(http.StatusNoContent)
				return
			}
		}

		// 前向安全兼容铁律（P1-14）：遇未知 required_features 立即硬拒收，合法必选特性经 spi.WithRequiredFeatures 透传至后端。
		var reqFeatures []string
		if reqFeats := strings.TrimSpace(r.Header.Get(gateway.HeaderRequiredFeatures)); reqFeats != "" {
			reqFeatures = spi.MergeRequiredFeatures(nil, strings.Split(reqFeats, ","))
			if err := spi.CheckRequiredFeatures(reqFeatures, s.supportedFeatures); err != nil {
				writeConnectError(w, connect.CodeUnimplemented, err)
				return
			}
		}

		localHost := isLocalhost(r.Host) || viaUDS
		clientRoute := strings.TrimSpace(r.Header.Get(gateway.HeaderRoute))
		if clientRoute == "" {
			if ref := r.Header.Get("Referer"); ref != "" {
				if u, err := url.Parse(ref); err == nil {
					clientRoute = u.Path
				}
			}
		}

		principal, authErr := s.resolvePrincipal(r, viaUDS)
		if authErr != nil {
			// /auth/login（主 mux 与 tcbMux）、主 mux /auth/logout 及静态 /tcb/* 允许携带失效旧 Cookie 重新登录或加载页面
			if !isAuthBootstrapAllowed(r, viaTCB) {
				writeConnectError(w, connect.CodePermissionDenied, authErr)
				return
			}
			principal = nil
		}
		ac := gateway.AuthContext{
			Principal:        principal,
			ViaUDS:           viaUDS,
			ViaTCBListener:   viaTCB,
			BrowserOrigin:    origin,
			SecFetchSite:     secFetchSite,
			Localhost:        localHost,
			LocalTrustOnly:   s.cfg.LocalTrustOnly || localHost,
			ClientRoute:      clientRoute,
			RequiredFeatures: reqFeatures,
		}
		ctx := gateway.WithAuthContext(r.Context(), ac)
		if len(reqFeatures) > 0 {
			ctx = spi.WithRequiredFeatures(ctx, reqFeatures)
		}
		if viaTCB {
			s.tcbMux.ServeHTTP(w, r.WithContext(ctx))
			return
		}
		s.mux.ServeHTTP(w, r.WithContext(ctx))
	})
}

// requiredFeaturesInterceptor 统一提取并校验 Protobuf 请求体中的 required_features[]（P1-14），
// 经 spi.MergeRequiredFeatures 与 HTTP 头合并，遇未知必选特性硬拒收，合法集合同步注入 spi.WithRequiredFeatures 与 AuthContext。
func (s *Server) requiredFeaturesInterceptor() connect.UnaryInterceptorFunc {
	type hasRequiredFeatures interface {
		GetRequiredFeatures() []string
	}
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			if msg, ok := req.Any().(hasRequiredFeatures); ok {
				bodyFeats := msg.GetRequiredFeatures()
				if len(bodyFeats) > 0 {
					ac, _ := gateway.AuthFromContext(ctx)
					merged := spi.MergeRequiredFeatures(
						spi.MergeRequiredFeatures(spi.RequiredFeaturesFromContext(ctx), ac.RequiredFeatures),
						bodyFeats,
					)
					if err := spi.CheckRequiredFeatures(merged, s.supportedFeatures); err != nil {
						return nil, gateway.ToConnectError(err)
					}
					ac.RequiredFeatures = merged
					ctx = gateway.WithAuthContext(ctx, ac)
					ctx = spi.WithRequiredFeatures(ctx, merged)
				}
			}
			return next(ctx, req)
		}
	}
}

func (s *Server) resolvePrincipal(r *http.Request, viaUDS bool) (*nervv1.Principal, error) {
	// 1. 若配置了强认证解析器（如 Tailscale WhoIs / tsidp / mTLS），优先走可信认证结果，绝不轻信伪造头。
	if s.cfg.AuthResolver != nil {
		p, err := s.cfg.AuthResolver(r)
		if err != nil {
			return nil, err
		}
		if p != nil {
			return p, nil
		}
	}

	// 2. NEW-P0-02：仅当显式启用 TrustIdentityHeaders、LocalTrustOnly 或经本机 UDS 时才读取透传身份头；
	//    非本地信任网络端口拒绝外部随意伪造 X-Nerv-* 身份头！
	trustHeaders := s.cfg.TrustIdentityHeaders || s.cfg.LocalTrustOnly || viaUDS
	if trustHeaders {
		issuer := strings.TrimSpace(r.Header.Get(gateway.HeaderPrincipalIssuer))
		subject := strings.TrimSpace(r.Header.Get(gateway.HeaderPrincipalSubject))
		owner := strings.TrimSpace(r.Header.Get(gateway.HeaderPrincipalOwner))
		nodeID := strings.TrimSpace(r.Header.Get(gateway.HeaderPrincipalNode))
		kindRaw := r.Header.Get(gateway.HeaderPrincipalKind)

		if issuer != "" || subject != "" || owner != "" {
			if issuer == "" {
				issuer = s.cfg.AuthorityID
			}
			if owner == "" {
				owner = subject
			}
			if subject == "" {
				subject = owner
			}
			return &nervv1.Principal{
				Issuer:    issuer,
				SubjectId: subject,
				Kind:      gateway.ParsePrincipalKind(kindRaw),
				OwnerId:   owner,
				NodeId:    nodeID,
			}, nil
		}
	}

	if s.deps.DefaultPrincipal != nil {
		return s.deps.DefaultPrincipal, nil
	}

	authID := s.cfg.AuthorityID
	if authID == "" {
		authID = "local"
	}
	if !trustHeaders {
		// 非本地信任网络端口在无认证解析器时标记为未认证匿名主体，防止越权审批。
		return &nervv1.Principal{
			Issuer:    authID,
			SubjectId: "unauthenticated",
			Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_UNSPECIFIED,
			OwnerId:   "",
		}, nil
	}
	return &nervv1.Principal{
		Issuer:    authID,
		SubjectId: "owner_local",
		Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN,
		OwnerId:   "owner_local",
	}, nil
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	ac, _ := gateway.AuthFromContext(r.Context())
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":           "ok",
		"authority_id":     s.cfg.AuthorityID,
		"authority_name":   s.cfg.AuthorityName,
		"protocol_version": s.cfg.ProtocolVersion,
		"local_trust_only": s.cfg.LocalTrustOnly || ac.LocalTrustOnly,
	})
}

// tcbStaticHandler 为 /tcb/confirm 及 /tcb/* 提供强隔离 CSP 响应头与静态托管（后端零模板渲染引擎）。
func (s *Server) tcbStaticHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Security-Policy", TCBStrictCSP)
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Cache-Control", "no-store")

		if ac, ok := gateway.AuthFromContext(r.Context()); (ok && ac.LocalTrustOnly) || s.cfg.LocalTrustOnly {
			w.Header().Set("X-Nerv-Trust-Notice", "LOCAL_TRUST_ONLY")
		}

		// S-04 / S2-P1-04：若已配置独立 TCB origin 且请求落到主监听器，则仅重定向到独立 TCB origin，且查询参数严格白名单仅保留 card_id。
		if ac, ok := gateway.AuthFromContext(r.Context()); (!ok || !ac.ViaTCBListener) && strings.TrimSpace(s.cfg.TCBOrigin) != "" {
			target := strings.TrimRight(strings.TrimSpace(s.cfg.TCBOrigin), "/") + "/tcb/confirm"
			if cid := strings.TrimSpace(r.URL.Query().Get("card_id")); cid != "" {
				q := url.Values{}
				q.Set("card_id", cid)
				target += "?" + q.Encode()
			}
			http.Redirect(w, r, target, http.StatusTemporaryRedirect)
			return
		}

		// NEW-P1-01：严禁在缺失独立 TCB 静态源或与普通 WebDistDir 物理路径未隔离时开放确认页（fail-closed）。
		tcbFS, isolated := resolveTCBFS(s.cfg)
		if !isolated {
			w.Header().Set("X-Nerv-TCB-Isolated", "false")
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("TCB 独立确认页已停用：TCBDistDir 未配置或与 WebDistDir 物理路径未隔离（fail-closed）\n"))
			return
		}
		w.Header().Set("X-Nerv-TCB-Isolated", "true")
		serveTCBFromFS(w, r, tcbFS)
	})
}

// webConsoleStaticHandler 静态托管常规 Web Console（主路由 /），与 /tcb/* 物理隔离。
func (s *Server) webConsoleStaticHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Security-Policy", WebConsoleCSP)
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		if ac, ok := gateway.AuthFromContext(r.Context()); (ok && ac.LocalTrustOnly) || s.cfg.LocalTrustOnly {
			w.Header().Set("X-Nerv-Trust-Notice", "LOCAL_TRUST_ONLY")
		}
		webFS, ok := resolveWebFS(s.cfg)
		if !ok {
			http.NotFound(w, r)
			return
		}
		serveSPAFromFS(w, r, webFS, r.URL.Path)
	})
}

func (s *Server) handleTCBRootRedirect(w http.ResponseWriter, r *http.Request) {
	// 仅根路径重定向回主控台；未挂载的 /auth/tokens* 等其余路径一律严格返回 404。
	if r.URL.Path == "/" {
		if co := strings.TrimSpace(s.cfg.ConsoleOrigin); co != "" {
			http.Redirect(w, r, co, http.StatusTemporaryRedirect)
			return
		}
	}
	http.NotFound(w, r)
}

func tcbAllowedMethodsOnly(next http.Handler, allowed map[string]bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !allowed[r.URL.Path] {
			writeConnectError(w, connect.CodePermissionDenied, errors.New("TCB 独立监听器仅开放签字最小面 RPC"))
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) isAllowedTCBOrigin(origin, reqHost string) bool {
	if s.cfg.TCBOrigin != "" && strings.EqualFold(strings.TrimRight(origin, "/"), strings.TrimRight(s.cfg.TCBOrigin, "/")) {
		return true
	}
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return false
	}
	return strings.EqualFold(u.Host, reqHost)
}

// isAllowedHost 独立校验 HTTP Host 头（S2-P1-14）：
// 当显式配置 AllowedHosts 时，仅精确匹配白名单 Host（或 TCBOrigin/ConsoleOrigin 的 Host）；未配置时拒绝空白或含非法空白/斜杠的 Host。
func (s *Server) isAllowedHost(reqHost string) bool {
	h := strings.TrimSpace(reqHost)
	if h == "" || strings.ContainsAny(h, " \t\r\n/@\\") {
		return false
	}
	if len(s.cfg.AllowedHosts) == 0 {
		return true
	}
	for _, allowed := range s.cfg.AllowedHosts {
		if strings.EqualFold(strings.TrimSpace(allowed), h) {
			return true
		}
	}
	for _, rawOrigin := range []string{s.cfg.TCBOrigin, s.cfg.ConsoleOrigin} {
		if u, err := url.Parse(strings.TrimSpace(rawOrigin)); err == nil && u.Host != "" && strings.EqualFold(u.Host, h) {
			return true
		}
	}
	return false
}

func (s *Server) isAllowedCORSOrigin(origin, reqHost string) bool {
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return false
	}
	// S2-P1-14：当显式配置 AllowedOrigins 时，严格只接受白名单内的 Origin（绝不因 sameHost 绕过显式 Origin 白名单）；
	// 仅在未配置 AllowedOrigins 时才按精确同 Host 同源放行。
	norm := strings.TrimRight(origin, "/")
	if len(s.cfg.AllowedOrigins) > 0 {
		for _, allowed := range s.cfg.AllowedOrigins {
			if strings.EqualFold(strings.TrimRight(strings.TrimSpace(allowed), "/"), norm) {
				return true
			}
		}
		if s.cfg.ConsoleOrigin != "" && strings.EqualFold(strings.TrimRight(strings.TrimSpace(s.cfg.ConsoleOrigin), "/"), norm) {
			return true
		}
		return false
	}
	if s.cfg.ConsoleOrigin != "" && strings.EqualFold(strings.TrimRight(strings.TrimSpace(s.cfg.ConsoleOrigin), "/"), norm) {
		return true
	}
	return strings.EqualFold(u.Host, reqHost)
}

func applyAllowedCORSHeaders(w http.ResponseWriter, origin string) {
	w.Header().Set("Access-Control-Allow-Origin", origin)
	w.Header().Set("Vary", "Origin")
	w.Header().Set("Access-Control-Allow-Credentials", "true")
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, Connect-Protocol-Version, Connect-Timeout-Ms, X-Grpc-Web, X-User-Agent, X-Nerv-Required-Features, X-Nerv-Issuer, X-Nerv-Subject, X-Nerv-Owner, X-Nerv-Principal-Kind, X-Nerv-Node-Id, X-Nerv-Route")
	w.Header().Set("Access-Control-Expose-Headers", "Grpc-Status, Grpc-Message, X-Nerv-Trust-Notice")
}

func isLocalhost(hostPort string) bool {
	if hostPort == "" {
		return false
	}
	host := hostPort
	if h, _, err := net.SplitHostPort(hostPort); err == nil {
		host = h
	}
	host = strings.Trim(strings.ToLower(host), "[]")
	return host == "localhost" || host == "127.0.0.1" || host == "::1"
}

func writeConnectError(w http.ResponseWriter, code connect.Code, err error) {
	status := http.StatusInternalServerError
	switch code {
	case connect.CodeInvalidArgument:
		status = http.StatusBadRequest
	case connect.CodePermissionDenied:
		status = http.StatusForbidden
	case connect.CodeNotFound:
		status = http.StatusNotFound
	case connect.CodeUnimplemented:
		status = http.StatusNotImplemented
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"code":    code.String(),
		"message": err.Error(),
	})
}
