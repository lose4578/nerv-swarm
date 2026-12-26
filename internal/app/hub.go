package app

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"net"
	"path/filepath"
	"strconv"

	"github.com/nerv-project/nerv/internal/collab"
	"github.com/nerv-project/nerv/internal/gateway"
	gwserver "github.com/nerv-project/nerv/internal/gateway/server"
	"github.com/nerv-project/nerv/internal/mesh"
	"github.com/nerv-project/nerv/internal/platform/localstore"
	"github.com/nerv-project/nerv/internal/policy"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
)

// HubInstance 持有运行中的 Hub 角色全部组件句柄（严格只含 M1 + M2 + M3 + M6，严禁 M4/M5）。
type HubInstance struct {
	Config    CommonFlags
	Transport *mesh.Transport
	Policy    *policy.Engine
	Collab    *collab.Engine
	Gateway   *gwserver.Server
	LocalDB   *localstore.LocalStateDB
	ProjDB    *localstore.ProjectionDB
	ListenURL string
	LeafPort  int
	LeafURL   string
	backend   *appBackend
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

	_, hubPriv, err := ed25519.GenerateKey(rand.Reader)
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

	pe := policy.NewEngine(policy.Config{
		SupportedFeatures: supportedFeaturesMap(gwserver.DefaultSupportedFeatures),
		Presence: policy.PresenceConfig{
			EnrolledDevices: enrolledDevices,
		},
	})
	pl := policy.NewProfileLoader()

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

	// 恢复屏障通过后，再将 Hub 无流 ingress 注册到 M3 单写定序器，并在消息提交成功后自动扇出投递泵。
	ingressSubj := fmt.Sprintf("nerv.%s.ingress.submit", cfg.AuthorityID)
	if _, err := tr.ConcreteControlBus().RegisterIngressHandler(ingressSubj, func(hCtx context.Context, in *nervv1.SignedIntent) (*nervv1.OpResult, error) {
		if !backend.isReady() {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "Hub 权威流恢复尚未完成，拒绝写入")
		}
		res, sErr := ce.Submit(hCtx, in)
		if sErr == nil && res.GetStatus() == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED && res.GetReceipt().GetEventRef() != nil {
			var env nervv1.CanonicalEnvelope
			if proto.Unmarshal(in.GetRawEnvelopeBytes(), &env) == nil && env.GetPayloadType() == collab.PayloadMessagePosted {
				backend.publishScopeDeliveryFromEnvelope(hCtx, &env, res.GetReceipt().GetEventRef())
			}
		}
		return res, sErr
	}); err != nil {
		_ = projDB.Close()
		_ = localDB.Close()
		_ = tr.Close(ctx)
		return nil, fmt.Errorf("注册 Hub ingress 处理器失败: %w", err)
	}

	gw := gwserver.New(gateway.Config{
		AuthorityID:          cfg.AuthorityID,
		AuthorityName:        cfg.AuthorityName,
		LocalTrustOnly:       cfg.LocalTrustOnly,
		TrustIdentityHeaders: cfg.LocalTrustOnly || cfg.TrustIdentityHeaders,
		AllowUDSNativeReply:  cfg.AllowUDSNativeReply,
		WebDistDir:           cfg.WebDistDir,
		TCBDistDir:           cfg.TCBDistDir,
	}, gwserver.Deps{
		KV:         tr.KVStore(),
		Mesh:       backend,
		Swarm:      backend,
		Collab:     backend,
		Inbox:      backend,
		Diagnostic: backend,
		Federation: backend,
	})
	backend.setStreamHub(gw.StreamHub())

	if err := backend.StartHubControlLoop(ctx); err != nil {
		_ = projDB.Close()
		_ = localDB.Close()
		_ = tr.Close(ctx)
		return nil, err
	}

	ln, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		_ = projDB.Close()
		_ = localDB.Close()
		_ = tr.Close(ctx)
		return nil, fmt.Errorf("Hub 网关监听 %s 失败: %w", cfg.ListenAddr, err)
	}

	go func() {
		_ = gw.Serve(ctx, ln)
	}()
	if cfg.UDSPath != "" {
		go func() {
			_ = gw.ListenAndServeUDS(ctx, cfg.UDSPath)
		}()
	}

	return &HubInstance{
		Config:    cfg,
		Transport: tr,
		Policy:    pe,
		Collab:    ce,
		Gateway:   gw,
		LocalDB:   localDB,
		ProjDB:    projDB,
		ListenURL: "http://" + ln.Addr().String(),
		LeafPort:  tr.LeafNodePort(),
		LeafURL:   fmt.Sprintf("nats-leaf://%s:%s@%s:%d", seqUser, seqPass, leafHost, tr.LeafNodePort()),
		backend:   backend,
	}, nil
}

// Close 有序释放 Hub 全部资源。
func (h *HubInstance) Close(ctx context.Context) error {
	if h.backend != nil {
		h.backend.stopControlLoops()
	}
	_ = h.Gateway.Shutdown(ctx)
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
	<-ctx.Done()
	return inst.Close(context.Background())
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
