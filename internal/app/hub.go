package app

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/nerv-project/nerv/internal/collab"
	"github.com/nerv-project/nerv/internal/gateway"
	gwserver "github.com/nerv-project/nerv/internal/gateway/server"
	"github.com/nerv-project/nerv/internal/mesh"
	"github.com/nerv-project/nerv/internal/platform/localstore"
	"github.com/nerv-project/nerv/internal/policy"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
)

// HubInstance 持有运行中的 Hub 角色全部组件句柄（严格只含 M1 + M2 + M3 + M6，严禁 M4/M5）。
type HubInstance struct {
	Config            CommonFlags
	Transport         *mesh.Transport
	Policy            *policy.Engine
	Collab            *collab.Engine
	Gateway           *gwserver.Server
	LocalDB           *localstore.LocalStateDB
	ProjDB            *localstore.ProjectionDB
	ListenURL         string
	TCBListenURL      string
	UDSPath           string
	FederationMTLSURL string
	LeafPort          int
	LeafURL           string
	BootstrapToken    string
	AuthStore         *gateway.TokenAuthStore
	DeviceAuth        *DeviceRegistryStore
	fedMTLSServer     *http.Server
	udsServer         *http.Server
	gwBaseCancel      context.CancelFunc
	gwServeCancel     context.CancelFunc
	gwWG              sync.WaitGroup
	unsubQuery        func() error
	unsubSurface      func() error
	backend           *appBackend
}

// StartHub 启动 Hub 角色组合根（仅挂载 M1 + M2 + M3 + M6，绝不挂载 M4/M5）。
func StartHub(ctx context.Context, cfg CommonFlags) (*HubInstance, error) {
	if cfg.AuthorityID == "" {
		cfg.AuthorityID = "hub-local"
	}
	if cfg.NodeID == "" {
		cfg.NodeID = "hub-" + sanitizeSegment(cfg.AuthorityID)
	}
	if cfg.OwnerID == "" {
		cfg.OwnerID = "owner_local"
	}

	hubPub, hubPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("生成 Hub 签名密钥失败: %w", err)
	}

	natsHost, natsPort := splitHostPortDefault(cfg.NATSAddr, "127.0.0.1", -1)
	leafHost, leafPort := splitHostPortDefault(cfg.LeafListenAddr, natsHost, -1)
	seqUser := cfg.NATSUser
	if seqUser == "" {
		seqUser = "nerv_sequencer"
	}
	seqPass := cfg.NATSPass
	if seqPass == "" {
		seqPass = "seq-" + cfg.NodeID + "-local"
	}
	enrolledDevices, err := loadEnrolledDevices(cfg.EnrolledDevicesFile, cfg.EnrolledDevices)
	if err != nil {
		return nil, err
	}
	// P1-01：必须在 MeshTransport.Start 创建 nats 目录之前检测既有节点登记标记。
	requireExisting := cfg.RequireExisting || hasPriorLocalStateRegistration(cfg.DataDir)

	tr, err := mesh.NewTransport(mesh.Config{
		Role:              mesh.RoleHub,
		NodeID:            cfg.NodeID,
		OwnerID:           cfg.OwnerID,
		AuthorityID:       cfg.AuthorityID,
		StoreDir:          filepath.Join(cfg.DataDir, "nats"),
		ListenHost:        natsHost,
		ListenPort:        natsPort,
		LeafListenHost:    leafHost,
		LeafListenPort:    leafPort,
		Socks5ProxyURL:    cfg.Socks5ProxyURL,
		TLS:               buildMeshTLSOptions(cfg),
		SequencerUser:     seqUser,
		SequencerPassword: seqPass,
		HubSignPrivKey:    hubPriv,
	})
	if err != nil {
		return nil, fmt.Errorf("初始化 Hub MeshTransport 失败: %w", err)
	}
	if err := tr.Start(ctx); err != nil {
		return nil, fmt.Errorf("启动 Hub MeshTransport 失败: %w", err)
	}

	localDB, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:            filepath.Join(cfg.DataDir, "local-state.db"),
		Anchor:          localstore.NewFileAnchor(filepath.Join(cfg.DataDir, "state.anchor")),
		Migrations:      collab.LocalStateMigrations(),
		RequireExisting: requireExisting,
	})
	if err != nil {
		_ = tr.Close(ctx)
		return nil, fmt.Errorf("打开 Hub local-state.db 失败: %w", err)
	}
	if err := writeLocalStateRegistration(cfg.DataDir, RoleHub, cfg); err != nil {
		_ = localDB.Close()
		_ = tr.Close(ctx)
		return nil, fmt.Errorf("写入 Hub 节点登记标记失败: %w", err)
	}

	projDB, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{
		Path:       filepath.Join(cfg.DataDir, "projection.db"),
		Migrations: collab.ProjectionMigrations(),
	})
	if err != nil {
		_ = localDB.Close()
		_ = tr.Close(ctx)
		return nil, fmt.Errorf("打开 Hub projection.db 失败: %w", err)
	}

	authStore := gateway.NewTokenAuthStore(tr.KVStore(), cfg.AuthorityID)
	pe := policy.NewEngine(policy.Config{
		SupportedFeatures: supportedFeaturesMap(gwserver.DefaultSupportedFeatures),
		Presence:          buildPresenceConfig(cfg, enrolledDevices, authStore),
	})
	pl := policy.NewProfileLoader()
	devRegistry := NewDeviceRegistryStore(cfg, tr, pe, enrolledDevices, cfg.WebAuthnCredentials)
	if err := devRegistry.LoadFromKV(ctx); err != nil {
		_ = projDB.Close()
		_ = localDB.Close()
		_ = tr.Close(ctx)
		return nil, err
	}
	bootstrapToken, err := ensureHubBootstrapToken(ctx, cfg, authStore)
	if err != nil {
		_ = projDB.Close()
		_ = localDB.Close()
		_ = tr.Close(ctx)
		return nil, err
	}

	ce, err := collab.NewEngine(collab.Config{
		AuthorityID:       cfg.AuthorityID,
		LocalNodeID:       cfg.NodeID,
		AuthorityLog:      tr.AuthorityLog(),
		Policy:            pe,
		LocalState:        localDB,
		Projection:        projDB,
		ControlBus:        tr.ControlBus(),
		PeerTransfer:      tr.PeerTransfer(),
		ArtifactDir:       filepath.Join(cfg.DataDir, "artifacts"),
		SupportedFeatures: gwserver.DefaultSupportedFeatures,
	})
	if err != nil {
		_ = projDB.Close()
		_ = localDB.Close()
		_ = tr.Close(ctx)
		return nil, fmt.Errorf("初始化 Hub CollabEngine 失败: %w", err)
	}

	// 严守进程边界：Hub 侧 rt 恒为 nil（绝不挂载 M4/M5）。
	backend := newAppBackend(cfg, tr, pe, pl, ce, nil)

	// NEW-P0-03：严格顺序——先完成全部权威流 RecoverAllStreams（重建永久 opLedger / rooms / policySnap），
	// 再开放 NATS ingress、控制循环与 HTTP 监听；未恢复完成前一切写入口一律拒收！
	if err := backend.RecoverAllStreams(ctx); err != nil {
		localDB.CloseAdmission()
		_ = projDB.Close()
		_ = localDB.Close()
		_ = tr.Close(ctx)
		return nil, err
	}
	backend.markReady()

	// 恢复屏障通过后，再将 Hub 无流 ingress 注册到 M3 单写定序器，并在消息提交成功后同步 streamHub、kvBucketRooms 与投递泵。
	ingressSubj := fmt.Sprintf("nerv.%s.ingress.submit", cfg.AuthorityID)
	if _, err := tr.ConcreteControlBus().RegisterIngressHandler(ingressSubj, func(hCtx context.Context, in *nervv1.SignedIntent) (*nervv1.OpResult, error) {
		if !backend.isReady() {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "Hub 权威流恢复尚未完成，拒绝写入")
		}
		var env nervv1.CanonicalEnvelope
		hasEnv := proto.Unmarshal(in.GetRawEnvelopeBytes(), &env) == nil
		if hasEnv && env.GetTargetStream() != nil {
			if err := backend.ensureAuthorityStream(hCtx, env.GetTargetStream()); err != nil {
				return nil, err
			}
		}
		res, sErr := ce.Submit(hCtx, in)
		if sErr == nil && res.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED && res.GetReceipt().GetEventRef() != nil && hasEnv {
			backend.onHubIngressCommitted(hCtx, &env, res.GetReceipt().GetEventRef())
		}
		return res, sErr
	}); err != nil {
		_ = projDB.Close()
		_ = localDB.Close()
		_ = tr.Close(ctx)
		return nil, fmt.Errorf("注册 Hub ingress 处理器失败: %w", err)
	}
	unsubQuery, err := backend.registerHubCollabQueryIngress(tr.ConcreteControlBus(), cfg.AuthorityID)
	if err != nil {
		_ = projDB.Close()
		_ = localDB.Close()
		_ = tr.Close(ctx)
		return nil, fmt.Errorf("注册 Hub 只读查询入口失败: %w", err)
	}
	unsubSurface, err := backend.registerHubSurfaceBridgeIngress(tr.ConcreteControlBus(), cfg.AuthorityID)
	if err != nil {
		_ = unsubQuery()
		_ = projDB.Close()
		_ = localDB.Close()
		_ = tr.Close(ctx)
		return nil, fmt.Errorf("注册 Hub SurfaceDetail 桥接入口失败: %w", err)
	}

	var defPrincipal *nervv1.Principal
	if cfg.LocalTrustOnly || cfg.TrustIdentityHeaders {
		defPrincipal = &nervv1.Principal{
			Issuer:    cfg.AuthorityID,
			SubjectId: cfg.OwnerID,
			Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN,
			OwnerId:   cfg.OwnerID,
			NodeId:    cfg.NodeID,
		}
	}
	gw := gwserver.New(gateway.Config{
		AuthorityID:          cfg.AuthorityID,
		AuthorityName:        cfg.AuthorityName,
		LocalTrustOnly:       cfg.LocalTrustOnly,
		RequireTCBApproval:   cfg.RequireTCBApproval,
		TrustIdentityHeaders: cfg.LocalTrustOnly || cfg.TrustIdentityHeaders,
		AllowUDSNativeReply:  cfg.AllowUDSNativeReply,
		WebDistDir:           cfg.WebDistDir,
		TCBDistDir:           cfg.TCBDistDir,
		WebDistFS:            cfg.WebDistFS,
		TCBDistFS:            cfg.TCBDistFS,
		TCBOrigin:            cfg.TCBOrigin,
		ConsoleOrigin:        cfg.ConsoleOrigin,
		AllowedHosts:         cfg.AllowedHosts,
		AllowedOrigins:       cfg.AllowedOrigins,
	}, gwserver.Deps{
		KV:               tr.KVStore(),
		Mesh:             backend,
		Swarm:            backend,
		Collab:           backend,
		Inbox:            backend,
		Diagnostic:       backend,
		Federation:       backend,
		GlobalForum:      backend,
		SurfaceDetail:    backend,
		FederationAdmin:  backend,
		Operator:         backend,
		HomePlacement:    backend,
		AgentLifecycle:   backend,
		DeviceAuth:       devRegistry,
		AuthStore:        authStore,
		NodeJoin:         backend,
		AgentActivity:    backend,
		TaskBoard:        backend,
		ConsoleApproval:  backend,
		ScopeReplayer:    backend,
		DefaultPrincipal: defPrincipal,
	})
	if err := backend.StartHubControlLoop(ctx); err != nil {
		_ = unsubSurface()
		_ = unsubQuery()
		_ = projDB.Close()
		_ = localDB.Close()
		_ = tr.Close(ctx)
		return nil, err
	}
	backend.setStreamHub(gw.StreamHub())

	gwBaseCtx, gwBaseCancel := context.WithCancel(context.Background())
	gwServeCtx, gwServeCancel := context.WithCancel(context.Background())

	var fedMTLSURL string
	var fedMTLSSrv *http.Server
	if cfg.FederationMTLSListenAddr != "" || cfg.FederationMTLSServerTLS != nil || cfg.FederationMTLSCertFile != "" {
		u, srv, fErr := startFederationMTLSServer(gwBaseCtx, cfg, backend)
		if fErr != nil {
			gwServeCancel()
			gwBaseCancel()
			backend.stopControlLoops()
			_ = unsubSurface()
			_ = unsubQuery()
			_ = projDB.Close()
			_ = localDB.Close()
			_ = tr.Close(ctx)
			return nil, fErr
		}
		fedMTLSURL = u
		fedMTLSSrv = srv
	}

	ln, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		gwServeCancel()
		gwBaseCancel()
		if fedMTLSSrv != nil {
			_ = fedMTLSSrv.Close()
		}
		backend.stopControlLoops()
		_ = unsubSurface()
		_ = unsubQuery()
		_ = projDB.Close()
		_ = localDB.Close()
		_ = tr.Close(ctx)
		return nil, fmt.Errorf("Hub 网关监听 %s 失败: %w", cfg.ListenAddr, err)
	}

	var tcbLn net.Listener
	var tcbListenURL string
	if cfg.TCBListenAddr != "" {
		var tErr error
		tcbLn, tErr = net.Listen("tcp", cfg.TCBListenAddr)
		if tErr != nil {
			gwServeCancel()
			gwBaseCancel()
			_ = ln.Close()
			if fedMTLSSrv != nil {
				_ = fedMTLSSrv.Close()
			}
			backend.stopControlLoops()
			_ = unsubSurface()
			_ = unsubQuery()
			_ = projDB.Close()
			_ = localDB.Close()
			_ = tr.Close(ctx)
			return nil, fmt.Errorf("Hub 独立 TCB 监听 %s 失败: %w", cfg.TCBListenAddr, tErr)
		}
		tcbListenURL = "http://" + tcbLn.Addr().String()
	}

	inst := &HubInstance{
		Config:            cfg,
		Transport:         tr,
		Policy:            pe,
		Collab:            ce,
		Gateway:           gw,
		LocalDB:           localDB,
		ProjDB:            projDB,
		ListenURL:         "http://" + ln.Addr().String(),
		TCBListenURL:      tcbListenURL,
		FederationMTLSURL: fedMTLSURL,
		LeafPort:          tr.LeafNodePort(),
		LeafURL:           fmt.Sprintf("nats-leaf://%s:%s@%s:%d", seqUser, seqPass, leafHost, tr.LeafNodePort()),
		BootstrapToken:    bootstrapToken,
		AuthStore:         authStore,
		DeviceAuth:        devRegistry,
		fedMTLSServer:     fedMTLSSrv,
		gwBaseCancel:      gwBaseCancel,
		gwServeCancel:     gwServeCancel,
		unsubQuery:        unsubQuery,
		unsubSurface:      unsubSurface,
		backend:           backend,
	}

	udsSrv, actualUDS, uErr := startGatewayUDS(gwBaseCtx, gw, RoleHub, &inst.Config, &inst.gwWG)
	if uErr != nil {
		gwServeCancel()
		gwBaseCancel()
		if tcbLn != nil {
			_ = tcbLn.Close()
		}
		_ = ln.Close()
		if fedMTLSSrv != nil {
			_ = fedMTLSSrv.Close()
		}
		backend.stopControlLoops()
		_ = unsubSurface()
		_ = unsubQuery()
		_ = projDB.Close()
		_ = localDB.Close()
		_ = tr.Close(ctx)
		return nil, fmt.Errorf("Hub UDS 监听失败: %w", uErr)
	}
	inst.udsServer = udsSrv
	inst.UDSPath = actualUDS

	listenURL := inst.ListenURL
	backend.setListenURL(listenURL)
	backend.setHubJoinMeta(hubPub, leafHost, seqUser, seqPass, listenURL)
	// 使用独立的 gwServeCtx 驱动 Serve/ServeTCB，停机时统一由 HubInstance.Close -> Gateway.Shutdown 控制，
	// 消除 ctx 取消时 gw.Serve 与 inst.Close 竞态双调 Shutdown。
	inst.gwWG.Add(1)
	go func() {
		defer inst.gwWG.Done()
		_ = gw.Serve(gwServeCtx, ln)
	}()
	if tcbLn != nil {
		inst.gwWG.Add(1)
		go func() {
			defer inst.gwWG.Done()
			_ = gw.ServeTCB(gwServeCtx, tcbLn)
		}()
	}

	return inst, nil
}

// EmitSurfaceDetailChunk 向同 Owner 的 L2 SurfaceDetail 订阅者推送详细流块。
func (h *HubInstance) EmitSurfaceDetailChunk(ownerID string, chunk *nervv1alpha1.SurfaceDetailChunk) {
	if h != nil && h.backend != nil {
		h.backend.EmitSurfaceDetailChunk(ownerID, chunk)
	}
}

// Close 有序释放 Hub 全部资源。
func (h *HubInstance) Close(ctx context.Context) error {
	if h.backend != nil {
		h.backend.stopControlLoops()
	}
	if h.unsubSurface != nil {
		_ = h.unsubSurface()
	}
	if h.unsubQuery != nil {
		_ = h.unsubQuery()
	}
	if h.gwBaseCancel != nil {
		h.gwBaseCancel()
	}
	if h.fedMTLSServer != nil {
		_ = shutdownHTTPServerWithFallback(ctx, h.fedMTLSServer)
	}
	_ = h.Gateway.Shutdown(ctx)
	if h.udsServer != nil {
		_ = shutdownHTTPServerWithFallback(ctx, h.udsServer)
	}
	if h.gwServeCancel != nil {
		h.gwServeCancel()
	}
	h.gwWG.Wait()
	_ = h.ProjDB.Close()
	_ = h.LocalDB.Close()
	return h.Transport.Close(ctx)
}

// RunHubArgs 解析参数并阻塞运行 Hub 角色直至 ctx 取消（同时服务 nervd hub 与 nervhub 别名）。
func RunHubArgs(ctx context.Context, args []string) error {
	cfg, err := parseRoleFlags(RoleHub, args)
	if err != nil {
		return err
	}
	inst, err := StartHub(ctx, cfg)
	if err != nil {
		return err
	}
	logDaemonReady(RoleHub, inst.ListenURL, inst.TCBListenURL, inst.UDSPath, cfg.ConfigFile)
	<-ctx.Done()
	shutCtx, cancel := context.WithTimeout(context.Background(), defaultShutdownTimeout)
	defer cancel()
	return inst.Close(shutCtx)
}

func buildPresenceConfig(cfg CommonFlags, enrolledDevices map[string]policy.EnrolledDevice, authStore *gateway.TokenAuthStore) policy.PresenceConfig {
	webAuthnOrigins := append([]string(nil), cfg.AllowedWebAuthnOrigins...)
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(cfg.TCBOrigin)), "https://") {
		webAuthnOrigins = append(webAuthnOrigins, strings.TrimSpace(cfg.TCBOrigin))
	}
	validator := cfg.SessionValidator
	if validator == nil {
		localTrust := cfg.LocalTrustOnly
		validator = func(ownerID, sessionTokenID string) bool {
			if authStore != nil && authStore.ValidateSession(ownerID, sessionTokenID) {
				return true
			}
			if !localTrust {
				// 生产非 LOCAL_TRUST_ONLY 且未通过内置会话校验时 fail-closed 拒绝所有未校验会话令牌。
				return false
			}
			tok := strings.TrimSpace(sessionTokenID)
			return len(tok) >= 4 && !strings.ContainsAny(tok, " \t\r\n\x00")
		}
	}
	return policy.PresenceConfig{
		AllowSessionOnly:       cfg.LocalTrustOnly,
		AllowedWebAuthnOrigins: webAuthnOrigins,
		ExpectedRPID:           cfg.WebAuthnRPID,
		WebAuthnCredentials:    cfg.WebAuthnCredentials,
		EnrolledDevices:        enrolledDevices,
		Dynamic:                policy.NewDynamicRegistry(),
		SessionValidator:       validator,
	}
}

func supportedFeaturesMap(feats []string) map[string]bool {
	m := make(map[string]bool, len(feats))
	for _, f := range feats {
		m[f] = true
	}
	return m
}

func splitHostPortDefault(addr, defHost string, defPort int) (string, int) {
	if addr == "" {
		return defHost, defPort
	}
	h, pStr, err := net.SplitHostPort(addr)
	if err != nil {
		return defHost, defPort
	}
	if h == "" {
		h = defHost
	}
	p, err := strconv.Atoi(pStr)
	if err != nil || p == 0 {
		return h, -1
	}
	return h, p
}
