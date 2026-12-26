// Package server 实现 M6 单端口 HTTP/1.1 + h2c ConnectRPC 网关、UDS 监听、
// 认证与前向特性协商中间件、以及静态 Web Console 与独立 TCB 路由 CSP 安全托管。
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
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

// DefaultSupportedFeatures 声明 Wave 1 网关支持的标准协议特性集合。
var DefaultSupportedFeatures = []string{
	"event_ref_barriers",
	"blind_round_escrow",
	"device_bound_sign",
	"draft_wait_60s",
	"op_key_lookup",
	"tcb_csp_isolation",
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
	supportedFeatures map[string]struct{}
	services          []string
	mu                sync.Mutex
	httpServer        *http.Server
	udsServer         *http.Server
}

// New 构造并挂载全部 7 个 nerv.v1 服务、v1alpha1.PreferenceService 及静态/TCB 路由。
func New(cfg gateway.Config, deps Deps) *Server {
	if cfg.ProtocolVersion == "" {
		cfg.ProtocolVersion = gateway.DefaultProtocolVersion
	}
	if len(cfg.SupportedFeatures) == 0 {
		cfg.SupportedFeatures = append([]string(nil), DefaultSupportedFeatures...)
	}
	featSet := make(map[string]struct{}, len(cfg.SupportedFeatures))
	for _, f := range cfg.SupportedFeatures {
		featSet[f] = struct{}{}
	}

	hub := deps.Streams
	if hub == nil {
		hub = streaming.NewHub(streaming.DefaultBufferSize, deps.Barriers)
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
	}

	seenStore := prefs.NewSeenStore(deps.KV)
	prefHandler := prefs.NewPreferenceHandler(deps.KV)

	mux := http.NewServeMux()
	mount := func(p string, h http.Handler) {
		mux.Handle(p, h)
	}

	s := &Server{
		cfg:               cfg,
		deps:              deps,
		hub:               hub,
		mux:               mux,
		supportedFeatures: featSet,
		services:          services,
	}

	handlerOpts := []connect.HandlerOption{
		connect.WithInterceptors(s.requiredFeaturesInterceptor()),
	}

	mount(nervv1connect.NewMeshServiceHandler(handlers.NewMeshHandler(deps.Mesh), handlerOpts...))
	mount(nervv1connect.NewSwarmServiceHandler(handlers.NewSwarmHandler(deps.Swarm, cfg.LocalTrustOnly), handlerOpts...))
	mount(nervv1connect.NewCollabServiceHandler(handlers.NewCollabHandler(deps.Collab, hub), handlerOpts...))
	mount(nervv1connect.NewInboxServiceHandler(handlers.NewInboxHandler(deps.Inbox, seenStore, hub, cfg.AllowUDSNativeReply, cfg.LocalTrustOnly), handlerOpts...))
	mount(nervv1connect.NewStreamServiceHandler(handlers.NewStreamHandler(hub, deps.Draft), handlerOpts...))
	mount(nervv1connect.NewDiagnosticServiceHandler(handlers.NewDiagnosticHandler(deps.Diagnostic, cfg, services), handlerOpts...))
	mount(nervv1connect.NewFederationServiceHandler(handlers.NewFederationHandler(deps.Federation, hub), handlerOpts...))
	mount(nervv1alpha1connect.NewPreferenceServiceHandler(prefHandler, handlerOpts...))

	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.Handle("/tcb/", s.tcbStaticHandler())
	mux.Handle("/tcb", http.RedirectHandler("/tcb/confirm", http.StatusTemporaryRedirect))
	mux.Handle("/", s.webConsoleStaticHandler())

	return s
}

// StreamHub 返回网关内部 L1 扇出中枢，供组合根桥接后端事件推送。
func (s *Server) StreamHub() *streaming.Hub {
	return s.hub
}

// Handler 返回标准 HTTP/h2c 处理器（标记 viaUDS=false）。
func (s *Server) Handler() http.Handler {
	return s.wrapHandler(false)
}

// UDSHandler 返回面向本机 Unix Domain Socket 的处理器（标记 viaUDS=true 以执行 FA-6 门禁）。
func (s *Server) UDSHandler() http.Handler {
	return s.wrapHandler(true)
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
	srv := s.NewHTTPServer(ln.Addr().String())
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
		_ = srv.Shutdown(shutCtx)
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

	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	srv := &http.Server{
		Handler:           s.UDSHandler(),
		Protocols:         &protocols,
		ReadHeaderTimeout: 15 * time.Second,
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
		_ = srv.Shutdown(shutCtx)
		return <-errCh
	}
}

// Shutdown 优雅关闭全部正在运行的 HTTP 与 UDS 监听器。
func (s *Server) Shutdown(ctx context.Context) error {
	if s.hub != nil {
		s.hub.Close()
	}
	s.mu.Lock()
	httpSrv := s.httpServer
	udsSrv := s.udsServer
	s.mu.Unlock()

	var firstErr error
	if httpSrv != nil {
		if err := httpSrv.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
			firstErr = err
		}
	}
	if udsSrv != nil {
		if err := udsSrv.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (s *Server) wrapHandler(viaUDS bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 对非 TCB 路由支持浏览器 Connect/gRPC-Web CORS 预检。
		if !strings.HasPrefix(r.URL.Path, "/tcb") {
			applyCORSHeaders(w, r)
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
			writeConnectError(w, connect.CodePermissionDenied, authErr)
			return
		}
		ac := gateway.AuthContext{
			Principal:        principal,
			ViaUDS:           viaUDS,
			Localhost:        localHost,
			LocalTrustOnly:   s.cfg.LocalTrustOnly || localHost,
			ClientRoute:      clientRoute,
			RequiredFeatures: reqFeatures,
		}
		ctx := gateway.WithAuthContext(r.Context(), ac)
		if len(reqFeatures) > 0 {
			ctx = spi.WithRequiredFeatures(ctx, reqFeatures)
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

		// NEW-P1-01：严禁在缺失独立 TCBDistDir 或与普通 WebDistDir 同路径/包含 WebDistDir 时开放确认页（fail-closed）。
		distDir, isolated := resolveIsolatedTCBDir(s.cfg.TCBDistDir, s.cfg.WebDistDir)
		if !isolated {
			w.Header().Set("X-Nerv-TCB-Isolated", "false")
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("TCB 独立确认页已停用：TCBDistDir 未配置或与 WebDistDir 物理路径未隔离（fail-closed）\n"))
			return
		}
		w.Header().Set("X-Nerv-TCB-Isolated", "true")
		serveTCBStatic(w, r, distDir)
	})
}

func canonicalDirPath(dir string) string {
	d := strings.TrimSpace(dir)
	if d == "" {
		return ""
	}
	abs, err := filepath.Abs(d)
	if err != nil {
		return filepath.Clean(d)
	}
	if real, err := filepath.EvalSymlinks(abs); err == nil {
		return filepath.Clean(real)
	}
	return filepath.Clean(abs)
}

// resolveIsolatedTCBDir 核验 TCBDistDir 已配置且与 WebDistDir 在规范化真实路径下完全物理分离（严禁同路径或双向父子重叠）。
func resolveIsolatedTCBDir(tcbDir, webDir string) (string, bool) {
	tcbCanon := canonicalDirPath(tcbDir)
	if tcbCanon == "" {
		return "", false
	}
	webCanon := canonicalDirPath(webDir)
	if webCanon != "" {
		if tcbCanon == webCanon {
			return "", false
		}
		sep := string(filepath.Separator)
		// 双向父子重叠均拒收：既禁 WebDistDir 位于 TCBDistDir 内部，也禁 TCBDistDir 位于 WebDistDir 子目录内！
		if strings.HasPrefix(webCanon, tcbCanon+sep) || strings.HasPrefix(tcbCanon, webCanon+sep) {
			return "", false
		}
	}
	return tcbCanon, true
}

// serveTCBStatic 严守 NEW-P1-01 TCB 物理路由隔离：
// /tcb/confirm 与 /tcb/assets/* 100% 仅由独立 TCBDistDir 独占托管，绝不回落至普通 WebDistDir 或主控 index.html。
func serveTCBStatic(w http.ResponseWriter, r *http.Request, rootDir string) {
	cleaned := path.Clean("/" + r.URL.Path)
	rel := strings.TrimPrefix(cleaned, "/")
	rootFS := os.DirFS(rootDir)

	stripped := strings.TrimPrefix(rel, "tcb/")
	stripped = strings.TrimPrefix(stripped, "tcb")
	stripped = strings.TrimPrefix(stripped, "/")

	var candidates []string
	// 静态资源路径 /tcb/assets/* 绝不回落至 HTML，缺失即 404。
	if strings.HasPrefix(stripped, "assets/") {
		candidates = append(candidates, rel, stripped)
	} else {
		if stripped != "" {
			candidates = append(candidates, rel, stripped, path.Join(rel, "index.html"), path.Join(stripped, "index.html"))
		}
		candidates = append(candidates, "tcb/confirm/index.html", "confirm/index.html")
	}

	for _, c := range candidates {
		if c == "" {
			continue
		}
		if info, err := fs.Stat(rootFS, c); err == nil && !info.IsDir() {
			http.ServeFileFS(w, r, rootFS, c)
			return
		}
	}
	http.NotFound(w, r)
}

// webConsoleStaticHandler 静态托管常规 Web Console（主路由 /），与 /tcb/* 物理隔离。
func (s *Server) webConsoleStaticHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		if ac, ok := gateway.AuthFromContext(r.Context()); (ok && ac.LocalTrustOnly) || s.cfg.LocalTrustOnly {
			w.Header().Set("X-Nerv-Trust-Notice", "LOCAL_TRUST_ONLY")
		}
		if s.cfg.WebDistDir == "" {
			http.NotFound(w, r)
			return
		}
		serveSPAStatic(w, r, s.cfg.WebDistDir, r.URL.Path)
	})
}

func serveSPAStatic(w http.ResponseWriter, r *http.Request, rootDir, reqPath string) {
	cleaned := path.Clean("/" + reqPath)
	rel := strings.TrimPrefix(cleaned, "/")
	if rel == "" {
		rel = "index.html"
	}

	rootFS := os.DirFS(rootDir)
	if info, err := fs.Stat(rootFS, rel); err == nil && !info.IsDir() {
		http.ServeFileFS(w, r, rootFS, rel)
		return
	}
	if _, err := fs.Stat(rootFS, "index.html"); err == nil {
		http.ServeFileFS(w, r, rootFS, "index.html")
		return
	}
	http.NotFound(w, r)
}

func applyCORSHeaders(w http.ResponseWriter, r *http.Request) {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return
	}
	w.Header().Set("Access-Control-Allow-Origin", origin)
	w.Header().Set("Vary", "Origin")
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Connect-Protocol-Version, Connect-Timeout-Ms, X-Grpc-Web, X-User-Agent, X-Nerv-Required-Features, X-Nerv-Issuer, X-Nerv-Subject, X-Nerv-Owner, X-Nerv-Principal-Kind, X-Nerv-Node-Id, X-Nerv-Route")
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
