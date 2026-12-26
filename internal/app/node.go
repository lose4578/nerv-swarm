package app

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/nerv-project/nerv/internal/collab"
	"github.com/nerv-project/nerv/internal/drivers/acp"
	"github.com/nerv-project/nerv/internal/drivers/antigravity"
	"github.com/nerv-project/nerv/internal/drivers/claude"
	"github.com/nerv-project/nerv/internal/drivers/codex"
	"github.com/nerv-project/nerv/internal/drivers/dsh"
	"github.com/nerv-project/nerv/internal/drivers/opencode"
	"github.com/nerv-project/nerv/internal/drivers/pi"
	"github.com/nerv-project/nerv/internal/drivers/sdk"
	"github.com/nerv-project/nerv/internal/drivers/shared"
	"github.com/nerv-project/nerv/internal/gateway"
	gwserver "github.com/nerv-project/nerv/internal/gateway/server"
	"github.com/nerv-project/nerv/internal/mesh"
	"github.com/nerv-project/nerv/internal/platform/localstore"
	"github.com/nerv-project/nerv/internal/policy"
	"github.com/nerv-project/nerv/internal/runtime"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
)

// NodeInstance 持有运行中的 Node 或 Standalone 角色完整实例（M1–M6 + localstore）。
type NodeInstance struct {
	Role        Role
	Config      CommonFlags
	Transport   *mesh.Transport
	Policy      *policy.Engine
	Collab      *collab.Engine
	Runtime     *runtime.Runtime
	Drivers     spi.DriverRegistry
	Gateway     *gwserver.Server
	LocalDB     *localstore.LocalStateDB
	ProjDB      *localstore.ProjectionDB
	ListenURL   string
	MCPURL      string
	mcpServer   *http.Server
	bcastSub    spi.ControlSubscription
	deliverySub spi.ControlSubscription
	unsubCancel func() error
	bgCancel    context.CancelFunc
	backend     *appBackend
}

func resolveHolderBinary() string {
	if envBin := strings.TrimSpace(os.Getenv("NERV_HOLDER_BINARY")); envBin != "" {
		return envBin
	}
	if exe, err := os.Executable(); err == nil {
		base := filepath.Base(exe)
		if base == "nervd" || base == "nervd.exe" {
			return exe
		}
	}
	return ""
}

// BuildDefaultDriverRegistry 构造并注册全量 8 大精确 16 方法 HarnessDriver（仅限 Node / Standalone 挂载）。
func BuildDefaultDriverRegistry(stateDir, ownerID, nodeID string) (*shared.Registry, error) {
	reg := shared.NewRegistry()
	driverRoot := filepath.Join(stateDir, "drivers")
	holderBin := resolveHolderBinary()

	entries := []struct {
		name   string
		driver spi.HarnessDriver
	}{
		{"sdk", sdk.New(sdk.WithStateRootDir(filepath.Join(driverRoot, "sdk")), sdk.WithOwnerNode(ownerID, nodeID), sdk.WithHolderBinary(holderBin))},
		{"codex", codex.New(codex.WithStateRootDir(filepath.Join(driverRoot, "codex")), codex.WithOwnerNode(ownerID, nodeID), codex.WithHolderBinary(holderBin))},
		{"opencode", opencode.New(opencode.WithStateRootDir(filepath.Join(driverRoot, "opencode")), opencode.WithOwnerNode(ownerID, nodeID))},
		{"acp", acp.New(acp.WithStateRootDir(filepath.Join(driverRoot, "acp")), acp.WithOwnerID(ownerID), acp.WithNodeID(nodeID), acp.WithHolderBinary(holderBin))},
		{"claude", claude.New(claude.WithStateRootDir(filepath.Join(driverRoot, "claude")), claude.WithOwnerNode(ownerID, nodeID), claude.WithHolderBinary(holderBin))},
		{"antigravity", antigravity.New(antigravity.WithStateRootDir(filepath.Join(driverRoot, "antigravity")), antigravity.WithOwnerID(ownerID), antigravity.WithNodeID(nodeID), antigravity.WithHolderBinary(holderBin))},
		{"pi", pi.New(pi.WithStateRootDir(filepath.Join(driverRoot, "pi")), pi.WithOwnerID(ownerID), pi.WithNodeID(nodeID), pi.WithHolderBinary(holderBin))},
		{"dsh", dsh.New(dsh.WithStateRootDir(filepath.Join(driverRoot, "dsh")), dsh.WithOwnerID(ownerID), dsh.WithNodeID(nodeID), dsh.WithHolderBinary(holderBin))},
	}
	for _, e := range entries {
		if err := reg.Register(e.name, e.driver); err != nil {
			return nil, fmt.Errorf("注册驱动 %s 失败: %w", e.name, err)
		}
	}
	return reg, nil
}

// StartNode 启动 Node 角色组合根（完整挂载 M1–M6 + localstore，经 LeafNode 对接上游 Hub）。
func StartNode(ctx context.Context, cfg CommonFlags, customDrivers spi.DriverRegistry) (*NodeInstance, error) {
	return startRuntimeRole(ctx, RoleNode, cfg, customDrivers)
}

// StartStandalone 启动单机零仪式 Standalone 角色（自激活本地自治，持续标注 LOCAL_TRUST_ONLY）。
func StartStandalone(ctx context.Context, cfg CommonFlags, customDrivers spi.DriverRegistry) (*NodeInstance, error) {
	cfg.LocalTrustOnly = true
	return startRuntimeRole(ctx, RoleStandalone, cfg, customDrivers)
}

func startRuntimeRole(ctx context.Context, role Role, cfg CommonFlags, customDrivers spi.DriverRegistry) (*NodeInstance, error) {
	if cfg.AuthorityID == "" {
		cfg.AuthorityID = "hub-local"
	}
	if cfg.NodeID == "" {
		cfg.NodeID = "node-local"
	}
	if cfg.OwnerID == "" {
		cfg.OwnerID = "owner_local"
	}

	natsHost, natsPort := splitHostPortDefault(cfg.NATSAddr, "127.0.0.1", -1)
	meshRole := mesh.RoleStandalone
	var leafRemotes []mesh.LeafRemoteConfig
	hubDomain := cfg.HubJetStreamDomain
	if role == RoleNode {
		meshRole = mesh.RoleNode
		if cfg.HubNATSURL != "" {
			leafRemotes = []mesh.LeafRemoteConfig{{URL: cfg.HubNATSURL}}
			if hubDomain == "" {
				hubDomain = "hub_" + sanitizeNATSDomain(cfg.AuthorityID)
			}
		}
	}

	enrolledDevices, err := loadEnrolledDevices(cfg.EnrolledDevicesFile, cfg.EnrolledDevices)
	if err != nil {
		return nil, err
	}
	// P1-01：必须在 MeshTransport.Start 创建 nats 目录之前检测既有节点登记标记。
	requireExisting := cfg.RequireExisting || hasPriorLocalStateRegistration(cfg.DataDir)

	tr, err := mesh.NewTransport(mesh.Config{
		Role:               meshRole,
		NodeID:             cfg.NodeID,
		OwnerID:            cfg.OwnerID,
		AuthorityID:        cfg.AuthorityID,
		StoreDir:           filepath.Join(cfg.DataDir, "nats"),
		ListenHost:         natsHost,
		ListenPort:         natsPort,
		LeafRemotes:        leafRemotes,
		HubJetStreamDomain: hubDomain,
		HubAuthorityID:     cfg.AuthorityID,
		Socks5ProxyURL:     cfg.Socks5ProxyURL,
	})
	if err != nil {
		return nil, fmt.Errorf("初始化 %s MeshTransport 失败: %w", role, err)
	}
	if err := tr.Start(ctx); err != nil {
		return nil, fmt.Errorf("启动 %s MeshTransport 失败: %w", role, err)
	}

	migrations := append([]localstore.Migration(nil), collab.LocalStateMigrations()...)
	migrations = append(migrations, runtime.Migrations()...)
	localDB, err := localstore.OpenLocalState(ctx, localstore.LocalStateConfig{
		Path:            filepath.Join(cfg.DataDir, "local-state.db"),
		Anchor:          localstore.NewFileAnchor(filepath.Join(cfg.DataDir, "state.anchor")),
		Migrations:      migrations,
		RequireExisting: requireExisting,
	})
	if err != nil {
		_ = tr.Close(ctx)
		return nil, fmt.Errorf("打开 %s local-state.db 失败: %w", role, err)
	}
	if err := writeLocalStateRegistration(cfg.DataDir, role, cfg); err != nil {
		_ = localDB.Close()
		_ = tr.Close(ctx)
		return nil, fmt.Errorf("写入 %s 节点登记标记失败: %w", role, err)
	}

	projDB, err := localstore.OpenProjection(ctx, localstore.ProjectionConfig{
		Path:       filepath.Join(cfg.DataDir, "projection.db"),
		Migrations: collab.ProjectionMigrations(),
	})
	if err != nil {
		_ = localDB.Close()
		_ = tr.Close(ctx)
		return nil, fmt.Errorf("打开 %s projection.db 失败: %w", role, err)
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
		return nil, fmt.Errorf("初始化 %s CollabEngine 失败: %w", role, err)
	}

	drivers := customDrivers
	if drivers == nil {
		reg, err := BuildDefaultDriverRegistry(cfg.DataDir, cfg.OwnerID, cfg.NodeID)
		if err != nil {
			_ = projDB.Close()
			_ = localDB.Close()
			_ = tr.Close(ctx)
			return nil, err
		}
		drivers = reg
	}

	var rt *runtime.Runtime
	rt, err = runtime.New(runtime.Config{
		NodeID:          cfg.NodeID,
		AuthorityID:     cfg.AuthorityID,
		Store:           localDB,
		Drivers:         drivers,
		ControlBus:      tr.ControlBus(),
		Collab:          ce,
		RefResolver:     ce,
		Workspace:       ce,
		AutoStreamFacts: true,
		// P1-12：接入真实权威 KV 版本快照（三者均 >= 1，绝不返回 0 绕过漂移校验；KV 异常时返回 ^uint64(0) fail-closed）。
		VersionProvider: func(vCtx context.Context, agentID string) (resourceRev, policyRev, pairingEpoch uint64) {
			return resolveAuthoritativeVersions(vCtx, tr.KVStore(), cfg.NodeID, cfg.OwnerID, agentID)
		},
		// P1-12：在驱动写首字节前执行最终权威版本核验，遇升版/撤权漂移立即同步抬升地板并硬拒 STALE/EXPIRED。
		AuthorizeDispatch: func(aCtx context.Context, ev *nervv1.CardDecidedEvent) (func(), error) {
			if err := aCtx.Err(); err != nil {
				return nil, err
			}
			const failClosed = ^uint64(0)
			var agentID string
			if instID := ev.GetRequestKey().GetInstanceId(); instID != "" && rt != nil && rt.Runner != nil {
				if ags, lErr := rt.Runner.ListAgents(aCtx); lErr == nil {
					for _, rec := range ags {
						if rec != nil && rec.Agent != nil && rec.Agent.GetInstanceId() == instID {
							agentID = rec.Agent.GetAgentId()
							break
						}
					}
				}
			}
			resRev, polRev, pairEpoch := resolveAuthoritativeVersions(aCtx, tr.KVStore(), cfg.NodeID, cfg.OwnerID, agentID)
			if resRev == failClosed || polRev == failClosed || pairEpoch == failClosed {
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "派发前权威版本复核 fail-closed")
			}
			if ev.GetPairingEpoch() > 0 && pairEpoch > ev.GetPairingEpoch() {
				if rt != nil && rt.Runner != nil {
					rt.Runner.ObserveAuthorityVersions(agentID, resRev, polRev, pairEpoch)
				}
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE,
					"派发前配对/撤权代次已漂移 (pair=%d>%d)", pairEpoch, ev.GetPairingEpoch())
			}
			if (ev.GetResourceRev() > 0 && resRev > ev.GetResourceRev()) ||
				(ev.GetPolicyRev() > 0 && polRev > ev.GetPolicyRev()) {
				if rt != nil && rt.Runner != nil {
					rt.Runner.ObserveAuthorityVersions(agentID, resRev, polRev, pairEpoch)
				}
				return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
					"派发前权威版本已漂移 (res=%d>%d, pol=%d>%d)",
					resRev, ev.GetResourceRev(), polRev, ev.GetPolicyRev())
			}
			if err := aCtx.Err(); err != nil {
				return nil, err
			}
			return func() {}, nil
		},
	})
	if err != nil {
		_ = projDB.Close()
		_ = localDB.Close()
		_ = tr.Close(ctx)
		return nil, fmt.Errorf("初始化 %s Runtime 失败: %w", role, err)
	}
	if err := rt.Start(ctx); err != nil {
		_ = rt.Close()
		_ = projDB.Close()
		_ = localDB.Close()
		_ = tr.Close(ctx)
		return nil, fmt.Errorf("启动 %s Runtime 失败: %w", role, err)
	}

	bgCtx, bgCancel := context.WithCancel(context.Background())

	// NEW-P0-01：Node 订阅持久化广播停止主题（nerv.ctl.broadcast.emergency_stop），
	// 确保 Hub 仅指定 Swarm/Agent 发起 EmergencyStop 时本节点 100% 收到并落盘 STOP 锁，且按 OpKey 去重！
	bcastSub, err := tr.ControlBus().SubscribeControl(ctx, "nerv-bcast-stop-"+sanitizeSegment(cfg.NodeID), "nerv.ctl.broadcast.emergency_stop")
	if err != nil {
		bgCancel()
		_ = rt.Close()
		_ = projDB.Close()
		_ = localDB.Close()
		_ = tr.Close(ctx)
		return nil, fmt.Errorf("订阅广播停止总线失败: %w", err)
	}
	go func() {
		defer bcastSub.Close()
		for {
			select {
			case <-bgCtx.Done():
				return
			case msg, ok := <-bcastSub.Events():
				if !ok {
					return
				}
				if msg.Envelope != nil && msg.Envelope.GetPayloadType() == payloadTypeEmergencyStop {
					// P1-14 + NEW-P0-01：直接交由 Supervisor.HandleControlEnvelope 一步完成 required_features 强校验与持久化 OpKey 去重。
					if err := rt.Supervisor.HandleControlEnvelope(bgCtx, msg.Envelope); err == nil ||
						spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_REQUIRED_FEATURE {
						_ = bcastSub.Ack(bgCtx, msg)
					}
				}
			}
		}
	}()

	// NEW-P0-01：注册 Node 侧跨进程 CancelTurn 受理入口，供 Hub 真实路由并返回执行节点 OpResult。
	cancelSubj := fmt.Sprintf("nerv.%s.ingress.cancel_turn.%s", cfg.AuthorityID, cfg.NodeID)
	unsubCancel, err := tr.ConcreteControlBus().RegisterIngressHandler(cancelSubj, func(hCtx context.Context, in *nervv1.SignedIntent) (*nervv1.OpResult, error) {
		if err := spi.CheckRequiredFeatures(in.GetRequiredFeatures(), defaultSupportedFeatureSet()); err != nil {
			return nil, err
		}
		var env nervv1.CanonicalEnvelope
		if err := proto.Unmarshal(in.GetRawEnvelopeBytes(), &env); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 CancelTurn 信封失败: %v", err)
		}
		if err := spi.CheckRequiredFeatures(env.GetRequiredFeatures(), defaultSupportedFeatureSet()); err != nil {
			return nil, err
		}
		var cancelReq nervv1.CancelTurnRequest
		if err := proto.Unmarshal(env.GetPayload(), &cancelReq); err != nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "解析 CancelTurnRequest 失败: %v", err)
		}
		// P1-14：同步核验内层 CancelTurnRequest.RequiredFeatures，遇未知必选特性硬拒收！
		if err := spi.CheckRequiredFeatures(cancelReq.GetRequiredFeatures(), defaultSupportedFeatureSet()); err != nil {
			return nil, err
		}
		return rt.Runner.CancelTurn(hCtx, cancelReq.GetOpKey(), cancelReq.GetAgentId(), spi.TurnID(cancelReq.GetTurnId()))
	})
	if err != nil {
		bgCancel()
		_ = bcastSub.Close()
		_ = rt.Close()
		_ = projDB.Close()
		_ = localDB.Close()
		_ = tr.Close(ctx)
		return nil, fmt.Errorf("注册节点 CancelTurn 入口失败: %w", err)
	}

	// NEW-P1-02：生产级权威流 -> Runner.EnqueueEventWithMeta 自动投递泵（Standalone 与双进程 Hub+Node 通用，零测试轮询器）。
	deliverySub, err := tr.ControlBus().SubscribeControl(
		ctx,
		"node_delivery_"+sanitizeSegment(cfg.NodeID),
		subjectBroadcastScopeDelivery,
	)
	if err != nil {
		bgCancel()
		_ = unsubCancel()
		_ = bcastSub.Close()
		_ = rt.Close()
		_ = projDB.Close()
		_ = localDB.Close()
		_ = tr.Close(ctx)
		return nil, fmt.Errorf("订阅权威消息自动投递泵失败: %w", err)
	}
	go runNodeScopeDeliveryPump(bgCtx, deliverySub, rt)
	go runNodeAgentPlacementSync(bgCtx, cfg, tr, rt)
	go runNodeAuthorityVersionWatch(bgCtx, cfg, tr.KVStore(), rt)

	backend := newAppBackend(cfg, tr, pe, pl, ce, rt)

	// NEW-P0-03：Standalone 角色在开放服务前同样执行全部已有权威流恢复，防重启同 OpKey 重复写入。
	if role == RoleStandalone {
		if err := backend.RecoverAllStreams(ctx); err != nil {
			localDB.CloseAdmission()
			bgCancel()
			_ = deliverySub.Close()
			_ = unsubCancel()
			_ = bcastSub.Close()
			_ = rt.Close()
			_ = projDB.Close()
			_ = localDB.Close()
			_ = tr.Close(ctx)
			return nil, err
		}
	}
	backend.markReady()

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
		Draft:      backend,
	})
	backend.setStreamHub(gw.StreamHub())

	// Standalone 角色同时在本进程承接 Hub 控制循环（card.open / card.result）。
	if role == RoleStandalone {
		if err := backend.StartHubControlLoop(ctx); err != nil {
			bgCancel()
			_ = deliverySub.Close()
			_ = unsubCancel()
			_ = bcastSub.Close()
			_ = rt.Close()
			_ = projDB.Close()
			_ = localDB.Close()
			_ = tr.Close(ctx)
			return nil, err
		}
	}

	// 启动本地静态 MCP 7/8/10/13 端点池。
	mcpAddr := cfg.MCPListenAddr
	if mcpAddr == "" {
		mcpAddr = "127.0.0.1:0"
	}
	mcpLn, err := net.Listen("tcp", mcpAddr)
	if err != nil {
		bgCancel()
		_ = deliverySub.Close()
		_ = unsubCancel()
		_ = bcastSub.Close()
		_ = rt.Close()
		_ = projDB.Close()
		_ = localDB.Close()
		_ = tr.Close(ctx)
		return nil, fmt.Errorf("监听 MCP 端点池 %s 失败: %w", mcpAddr, err)
	}
	mcpSrv := &http.Server{
		Handler:           rt.MCPPool,
		ReadHeaderTimeout: 15 * time.Second,
	}
	go func() {
		_ = mcpSrv.Serve(mcpLn)
	}()

	ln, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		_ = mcpSrv.Close()
		bgCancel()
		_ = deliverySub.Close()
		_ = unsubCancel()
		_ = bcastSub.Close()
		_ = rt.Close()
		_ = projDB.Close()
		_ = localDB.Close()
		_ = tr.Close(ctx)
		return nil, fmt.Errorf("监听网关 %s 失败: %w", cfg.ListenAddr, err)
	}
	go func() {
		_ = gw.Serve(ctx, ln)
	}()
	if cfg.UDSPath != "" {
		go func() {
			_ = gw.ListenAndServeUDS(ctx, cfg.UDSPath)
		}()
	}

	return &NodeInstance{
		Role:        role,
		Config:      cfg,
		Transport:   tr,
		Policy:      pe,
		Collab:      ce,
		Runtime:     rt,
		Drivers:     drivers,
		Gateway:     gw,
		LocalDB:     localDB,
		ProjDB:      projDB,
		ListenURL:   "http://" + ln.Addr().String(),
		MCPURL:      "http://" + mcpLn.Addr().String(),
		mcpServer:   mcpSrv,
		bcastSub:    bcastSub,
		deliverySub: deliverySub,
		unsubCancel: unsubCancel,
		bgCancel:    bgCancel,
		backend:     backend,
	}, nil
}

// Close 有序关闭 Node / Standalone 全部组件。
func (n *NodeInstance) Close(ctx context.Context) error {
	if n.backend != nil {
		n.backend.stopControlLoops()
	}
	if n.bgCancel != nil {
		n.bgCancel()
	}
	_ = n.Gateway.Shutdown(ctx)
	if n.mcpServer != nil {
		_ = n.mcpServer.Shutdown(ctx)
	}
	if n.unsubCancel != nil {
		_ = n.unsubCancel()
	}
	if n.deliverySub != nil {
		_ = n.deliverySub.Close()
	}
	if n.bcastSub != nil {
		_ = n.bcastSub.Close()
	}
	_ = n.Runtime.Close()
	_ = n.ProjDB.Close()
	_ = n.LocalDB.Close()
	return n.Transport.Close(ctx)
}

// resolveAuthoritativeVersions 从权威 KVStore 读取实时的 (resourceRev, policyRev, pairingEpoch)。
// 三者基线均 >= 1（绝不返 0 跳过防漂移核验）；若 KV 发生传输异常则返回 ^uint64(0) 强制 fail-closed。
func resolveAuthoritativeVersions(ctx context.Context, kv spi.KVStore, nodeID, ownerID, agentID string) (uint64, uint64, uint64) {
	const failClosed = ^uint64(0)
	if kv == nil {
		return failClosed, failClosed, failClosed
	}

	readRev := func(bucket, key string, base uint64) (uint64, bool) {
		entry, err := kv.Get(ctx, bucket, key)
		if err != nil {
			if spi.ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
				return base, true
			}
			return failClosed, false
		}
		if len(entry.Value) == 8 && bucket == kvBucketPolicyMeta {
			if v := binary.BigEndian.Uint64(entry.Value); v >= base {
				return v, true
			}
		}
		if entry.Revision >= base {
			return entry.Revision, true
		}
		return base, true
	}

	resRev := uint64(1)
	if agentID != "" {
		v, ok := readRev(kvBucketAgents, agentID, 1)
		if !ok {
			return failClosed, failClosed, failClosed
		}
		resRev = v
	}
	polRevBefore, ok := readRev(kvBucketPolicyMeta, "policy_rev", 1)
	if !ok {
		return failClosed, failClosed, failClosed
	}
	pairEpoch := uint64(1)
	if nodeID != "" {
		v, ok := readRev(kvBucketNodes, nodeID, 1)
		if !ok {
			return failClosed, failClosed, failClosed
		}
		pairEpoch = v
	}
	if ownerID != "" {
		if entry, err := kv.Get(ctx, kvBucketRevocations, ownerID); err == nil {
			var rev nervv1.RevocationStatus
			if proto.Unmarshal(entry.Value, &rev) == nil && rev.GetAuthEpoch() > pairEpoch {
				pairEpoch = rev.GetAuthEpoch()
			}
		} else if spi.ErrorCodeOf(err) != nervv1.ErrorCode_ERROR_CODE_NOT_FOUND {
			return failClosed, failClosed, failClosed
		}
	}
	// P1-12 原子一致性复核：读取 nerv_nodes / nerv_revocations 之后立即回检 policy_rev 与 resource_rev，
	// 若读取窗口内部发生并发策略升版（如第 4 读期间 policy_rev 1->2），立刻检出最新值或 fail-closed 杜绝漂移放行！
	polRevAfter, ok := readRev(kvBucketPolicyMeta, "policy_rev", 1)
	if !ok {
		return failClosed, failClosed, failClosed
	}
	if polRevAfter != polRevBefore {
		return failClosed, failClosed, failClosed
	}
	if agentID != "" {
		resRevAfter, ok := readRev(kvBucketAgents, agentID, 1)
		if !ok || resRevAfter != resRev {
			return failClosed, failClosed, failClosed
		}
	}
	return resRev, polRevAfter, pairEpoch
}

// runNodeAuthorityVersionWatch（P1-12）：以持久 KVStore.Watch 订阅 4 张权威版本桶，
// 任何策略升版、节点/撤权升代或 Agent 资源更新均实时推入 Runner.ObserveAuthorityVersions，
// 在串行栅栏内即时取消已过期的在途权限派发；若 Watch 建连报错或断流关闭则退避重订阅并立即重拉基线，永不静默退出！
func runNodeAuthorityVersionWatch(ctx context.Context, cfg CommonFlags, kv spi.KVStore, rt *runtime.Runtime) {
	if kv == nil || rt == nil || rt.Runner == nil {
		return
	}
	watchBucket := func(bucket, pattern string, pullBaseline func(), onEvent func(ev spi.KVWatchEvent)) {
		go func() {
			backoff := 100 * time.Millisecond
			for ctx.Err() == nil {
				ch, err := kv.Watch(ctx, bucket, pattern)
				if err != nil {
					select {
					case <-ctx.Done():
						return
					case <-time.After(backoff):
					}
					if backoff < time.Second {
						backoff *= 2
					}
					continue
				}
				backoff = 100 * time.Millisecond
				if pullBaseline != nil {
					pullBaseline()
				}
				for {
					select {
					case <-ctx.Done():
						return
					case ev, ok := <-ch:
						if !ok {
							goto reconnect
						}
						if ev.Deleted {
							continue
						}
						onEvent(ev)
					}
				}
			reconnect:
				select {
				case <-ctx.Done():
					return
				case <-time.After(backoff):
				}
				if backoff < time.Second {
					backoff *= 2
				}
			}
		}()
	}

	onPolicyEntry := func(entry spi.KVEntry) {
		polRev := entry.Revision
		if len(entry.Value) == 8 {
			polRev = binary.BigEndian.Uint64(entry.Value)
		}
		if polRev > 0 {
			rt.Runner.ObserveAuthorityVersions("", 0, polRev, 0)
		}
	}
	watchBucket(kvBucketPolicyMeta, "policy_rev", func() {
		if entry, err := kv.Get(ctx, kvBucketPolicyMeta, "policy_rev"); err == nil {
			onPolicyEntry(entry)
		}
	}, func(ev spi.KVWatchEvent) {
		onPolicyEntry(ev.Entry)
	})

	if cfg.NodeID != "" {
		onNodeEntry := func(entry spi.KVEntry) {
			if entry.Revision > 0 {
				rt.Runner.ObserveAuthorityVersions("", 0, 0, entry.Revision)
			}
		}
		watchBucket(kvBucketNodes, cfg.NodeID, func() {
			if entry, err := kv.Get(ctx, kvBucketNodes, cfg.NodeID); err == nil {
				onNodeEntry(entry)
			}
		}, func(ev spi.KVWatchEvent) {
			onNodeEntry(ev.Entry)
		})
	}

	if cfg.OwnerID != "" {
		onRevEntry := func(entry spi.KVEntry) {
			var rev nervv1.RevocationStatus
			if proto.Unmarshal(entry.Value, &rev) == nil && rev.GetAuthEpoch() > 0 {
				rt.Runner.ObserveAuthorityVersions("", 0, 0, rev.GetAuthEpoch())
			}
		}
		watchBucket(kvBucketRevocations, cfg.OwnerID, func() {
			if entry, err := kv.Get(ctx, kvBucketRevocations, cfg.OwnerID); err == nil {
				onRevEntry(entry)
			}
		}, func(ev spi.KVWatchEvent) {
			onRevEntry(ev.Entry)
		})
	}

	watchBucket(kvBucketAgents, ">", func() {
		ags, err := rt.Runner.ListAgents(ctx)
		if err != nil {
			return
		}
		for _, rec := range ags {
			if rec == nil || rec.Agent == nil || rec.Agent.GetAgentId() == "" {
				continue
			}
			if entry, err := kv.Get(ctx, kvBucketAgents, rec.Agent.GetAgentId()); err == nil && entry.Revision > 0 {
				rt.Runner.ObserveAuthorityVersions(rec.Agent.GetAgentId(), entry.Revision, 0, 0)
			}
		}
	}, func(ev spi.KVWatchEvent) {
		if ev.Entry.Key != "" && ev.Entry.Revision > 0 {
			rt.Runner.ObserveAuthorityVersions(ev.Entry.Key, ev.Entry.Revision, 0, 0)
		}
	})
}

// runNodeScopeDeliveryPump 生产级权威消息自动投递泵：
// 1. FA-11（R4-P1-03）：保留权威发送者 PrincipalKind/OwnerId；共享聊天中人类未显式 @mention 绝不唤醒任何 Agent（即便 mentions_only=false）；
// 2. R4-P1-02：严格先 EnqueueEventWithMeta 落盘成功后再登记去重并 Ack；任一目标因关闸等暂时失败绝不 Ack、绝不污染去重表，并保留重试与 JetStream 重投！
func runNodeScopeDeliveryPump(ctx context.Context, sub spi.ControlSubscription, rt *runtime.Runtime) {
	defer sub.Close()
	var mu sync.Mutex
	delivered := make(map[string]struct{})

	deliverOnce := func(msg spi.ControlMessage, bm *nervv1.BoardMessage) bool {
		sender := msg.Envelope.GetPrincipal()
		meta := msg.Envelope.GetMeta()
		isDirect := msg.Envelope.GetSubjectSubpath() == "dm" || meta["msg_kind"] == "dm"

		// R5-P0-01：私信（DM）仅接受结构化 JSON 数组 direct_recipients_json（单收件人精确匹配），
		// 彻底禁止逗号拼接与再拆分、彻底禁止走 sameSwarm，绝不扩大收件人集合！
		var directRecipients map[string]struct{}
		if isDirect {
			directRecipients = make(map[string]struct{})
			if rawJSON := strings.TrimSpace(meta["direct_recipients_json"]); rawJSON != "" {
				var list []string
				if json.Unmarshal([]byte(rawJSON), &list) == nil && len(list) == 1 {
					r := strings.TrimSpace(list[0])
					if r != "" && !strings.ContainsAny(r, ",; \t\r\n/*>\x00") {
						directRecipients[r] = struct{}{}
					}
				}
			}
			if len(directRecipients) == 0 {
				// 缺合法结构化单收件人时 fail-closed，绝不广播给群内其他 Agent
				return true
			}
		}

		// FA-11（R4-P1-03）：共享空间（非私信）内人类发送且结构化 explicit_mentions 为空的消息，
		// 即使目标 Agent 处于 mentions_only=false 也绝不允许唤醒任何 Agent！
		if !isDirect && sender != nil && sender.GetKind() == nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN && len(bm.GetExplicitMentions()) == 0 {
			return true
		}

		agents, err := rt.Runner.ListAgents(ctx)
		if err != nil {
			return false
		}
		swarmID := ""
		if bm.GetRef() != nil && bm.GetRef().GetStreamKey() != nil {
			swarmID = bm.GetRef().GetStreamKey().GetScopeId()
		}

		allOK := true
		for _, rec := range agents {
			if rec == nil || rec.Agent == nil {
				continue
			}
			if rec.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD {
				continue
			}
			ag := rec.Agent
			if bm.GetFrom() != "" && bm.GetFrom() == ag.GetAgentId() {
				continue
			}
			var mentioned bool
			if isDirect {
				// R5-P0-01 + 跨群 DM 范围强验：DM 必须同时满足精确收件人匹配且流归属 Swarm 与目标 Agent.SwarmId 一致，
				// 彻底阻断跨群 DM（如 sw-other 发给属 swarm-real-w0 的 worker-1）与 sameSwarm 泄露！
				if _, ok := directRecipients[ag.GetAgentId()]; !ok {
					continue
				}
				sk := bm.GetRef().GetStreamKey()
				if sk == nil || sk.GetScopeKind() != nervv1.ScopeKind_SCOPE_KIND_SWARM ||
					swarmID == "" || ag.GetSwarmId() == "" || swarmID != ag.GetSwarmId() {
					continue
				}
				mentioned = true
			} else {
				mentioned = matchesAgentMention(bm.GetExplicitMentions(), ag.GetAgentId())
				sameSwarm := swarmID != "" && ag.GetSwarmId() == swarmID
				if !sameSwarm && !mentioned {
					continue
				}
				// 人类在共享空间未点名该 Agent（如点名了他人）亦不凭 sameSwarm 绕过 FA-11
				if sender != nil && sender.GetKind() == nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN && !mentioned {
					continue
				}
			}
			dedupKey := fmt.Sprintf("%s|%s#%d", ag.GetAgentId(), bm.GetScopeRef(), bm.GetRef().GetSeq())
			mu.Lock()
			_, already := delivered[dedupKey]
			mu.Unlock()
			if already {
				continue
			}

			authClass := nervv1.AuthorityClass_AUTHORITY_CLASS_PEER
			ownerID := ""
			trust := "same_owner_open"
			if sender != nil {
				ownerID = sender.GetOwnerId()
				if ownerID != "" && ag.GetOwnerId() != "" && ownerID != ag.GetOwnerId() {
					trust = "cross_owner"
				} else if sender.GetKind() == nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN {
					authClass = nervv1.AuthorityClass_AUTHORITY_CLASS_OWNER
				}
			} else {
				ownerID = ag.GetOwnerId()
			}

			frame := &nervv1.DeliveryFrame{
				FrameVersion:   "v1",
				AuthorityClass: authClass,
				From:           bm.GetFrom(),
				OwnerId:        ownerID,
				Trust:          trust,
				EventRef:       bm.GetRef(),
				EventUri:       bm.GetEventUri(),
				Payload:        []byte(bm.GetBody()),
			}
			if err := rt.Runner.EnqueueEventWithMeta(ctx, ag.GetAgentId(), frame, mentioned); err != nil {
				code := spi.ErrorCodeOf(err)
				if code == nervv1.ErrorCode_ERROR_CODE_NOT_FOUND || code == nervv1.ErrorCode_ERROR_CODE_ALREADY_COMMITTED {
					continue
				}
				// 关闸/恢复态/瞬时失败：严禁记录去重、严禁 Ack，留待后续重试或 JetStream 重投！
				allOK = false
				continue
			}
			mu.Lock()
			delivered[dedupKey] = struct{}{}
			mu.Unlock()
		}
		return allOK
	}

	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-sub.Events():
			if !ok {
				return
			}
			if msg.Envelope == nil || msg.Envelope.GetPayloadType() != payloadTypeScopeDelivery {
				_ = sub.Ack(ctx, msg)
				continue
			}
			if err := spi.CheckRequiredFeatures(msg.Envelope.GetRequiredFeatures(), defaultSupportedFeatureSet()); err != nil {
				_ = sub.Ack(ctx, msg)
				continue
			}
			var bm nervv1.BoardMessage
			if err := proto.Unmarshal(msg.Envelope.GetPayload(), &bm); err != nil {
				_ = sub.Ack(ctx, msg)
				continue
			}
			if deliverOnce(msg, &bm) {
				_ = sub.Ack(ctx, msg)
				continue
			}
			// 瞬时入库失败（如关闸期）：不 Ack，后台轻量重试直至成功落库再 Ack，或进程退出交由 JetStream 重投。
			retryMsg := msg
			retryBM := proto.Clone(&bm).(*nervv1.BoardMessage)
			go func() {
				ticker := time.NewTicker(40 * time.Millisecond)
				defer ticker.Stop()
				for {
					select {
					case <-ctx.Done():
						return
					case <-ticker.C:
						if deliverOnce(retryMsg, retryBM) {
							_ = sub.Ack(ctx, retryMsg)
							return
						}
					}
				}
			}()
		}
	}
}

func matchesAgentMention(mentions []string, agentID string) bool {
	for _, m := range mentions {
		trimmed := strings.TrimPrefix(strings.TrimSpace(m), "@")
		if trimmed == agentID || trimmed == "all" || trimmed == "everyone" || trimmed == "swarm" {
			return true
		}
	}
	return false
}

// runNodeAgentPlacementSync 将本节点实际托管的 Agent 放置信息持续同步至权威 KVStore，
// 确保即便直接通过 Node Runner.StartAgent 启动的 Agent 也能被 Hub CancelTurn/EmergencyStop 精准路由。
func runNodeAgentPlacementSync(ctx context.Context, cfg CommonFlags, tr *mesh.Transport, rt *runtime.Runtime) {
	syncOnce := func() {
		kv := tr.KVStore()
		if kv == nil {
			return
		}
		agents, err := rt.Runner.ListAgents(ctx)
		if err != nil {
			return
		}
		for _, rec := range agents {
			if rec == nil || rec.Agent == nil || rec.Agent.GetAgentId() == "" {
				continue
			}
			ag := proto.Clone(rec.Agent).(*nervv1.Agent)
			ag.NodeId = cfg.NodeID
			raw, err := proto.Marshal(ag)
			if err != nil {
				continue
			}
			// 仅在不存在或节点/状态变更时写入，避免无谓刷新 KV 修订号导致 P1-12 resource_rev 漂移！
			if entry, err := kv.Get(ctx, kvBucketAgents, ag.GetAgentId()); err == nil {
				var cur nervv1.Agent
				if proto.Unmarshal(entry.Value, &cur) == nil && cur.GetNodeId() == ag.GetNodeId() {
					continue
				}
			}
			_, _ = kv.Put(ctx, kvBucketAgents, ag.GetAgentId(), raw)
		}
	}

	syncOnce()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			syncOnce()
		}
	}
}

func defaultSupportedFeatureSet() map[string]struct{} {
	set := make(map[string]struct{}, len(gwserver.DefaultSupportedFeatures))
	for _, f := range gwserver.DefaultSupportedFeatures {
		set[f] = struct{}{}
	}
	return set
}

// RunNodeArgs 解析参数并阻塞运行 Node 角色直至 ctx 取消。
func RunNodeArgs(ctx context.Context, args []string) error {
	cfg, err := parseRoleFlags(RoleNode, args)
	if err != nil {
		return err
	}
	inst, err := StartNode(ctx, cfg, nil)
	if err != nil {
		return err
	}
	<-ctx.Done()
	return inst.Close(context.Background())
}

// RunStandaloneArgs 解析参数并阻塞运行单机零仪式 Standalone 角色直至 ctx 取消。
func RunStandaloneArgs(ctx context.Context, args []string) error {
	cfg, err := parseRoleFlags(RoleStandalone, args)
	if err != nil {
		return err
	}
	inst, err := StartStandalone(ctx, cfg, nil)
	if err != nil {
		return err
	}
	<-ctx.Done()
	return inst.Close(context.Background())
}

func sanitizeNATSDomain(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_' || ch == '-' {
			b.WriteByte(ch)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}
