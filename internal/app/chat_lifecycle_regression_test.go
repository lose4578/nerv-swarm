package app

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/drivers/shared"
	holderv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/holder/v1"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1/nervv1connect"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
	fakedriver "github.com/nerv-project/nerv/testkit/fakes/driver"
	"google.golang.org/protobuf/proto"
)

// ---------------- 场景测试通用驱动与多机拓扑脚手架 ----------------

// scenarioDriver 包装标准内存 FakeDriver，按需捕获 SpawnSpec / DeliveryFrame 并提供回合完成或失败注入能力。
type scenarioDriver struct {
	*fakedriver.FakeDriver
	catalog *nervv1alpha1.HarnessModelCatalog

	mu          sync.Mutex
	spawns      map[string]spi.SpawnSpec
	lastSpawnSp *spi.SpawnSpec
	onTurn      func(ctx context.Context, d *scenarioDriver, h spi.Handle, turnID spi.TurnID, frame *nervv1.DeliveryFrame, sp spi.SpawnSpec)

	factMu   sync.Mutex
	extraSub map[string]map[chan spi.DriverFact]struct{}
}

var (
	_ spi.HarnessDriver      = (*scenarioDriver)(nil)
	_ spi.ModelCatalogProber = (*scenarioDriver)(nil)
)

func newScenarioDriver(name string, onTurn func(ctx context.Context, d *scenarioDriver, h spi.Handle, turnID spi.TurnID, frame *nervv1.DeliveryFrame, sp spi.SpawnSpec)) *scenarioDriver {
	return &scenarioDriver{
		FakeDriver: fakedriver.NewFakeDriver(fakedriver.Config{
			DriverName:        name,
			Binary:            name,
			Version:           "1.0.0-scenario",
			SupportsSteer:     true,
			SupportsPerm:      true,
			AutoCompleteTurns: false,
		}),
		catalog: &nervv1alpha1.HarnessModelCatalog{
			Harness:   name,
			Installed: true,
		},
		spawns:   make(map[string]spi.SpawnSpec),
		onTurn:   onTurn,
		extraSub: make(map[string]map[chan spi.DriverFact]struct{}),
	}
}

func (d *scenarioDriver) ProbeModels(_ context.Context) (*nervv1alpha1.HarnessModelCatalog, error) {
	return proto.Clone(d.catalog).(*nervv1alpha1.HarnessModelCatalog), nil
}

func (d *scenarioDriver) Spawn(ctx context.Context, key *nervv1.OpKey, spec spi.SpawnSpec) (spi.Handle, *nervv1.OpResult, error) {
	spCopy := spec
	if spec.ExtraEnv != nil {
		spCopy.ExtraEnv = make(map[string]string, len(spec.ExtraEnv))
		for k, v := range spec.ExtraEnv {
			spCopy.ExtraEnv[k] = v
		}
	}
	d.mu.Lock()
	d.spawns[spec.InstanceID] = spCopy
	d.lastSpawnSp = &spCopy
	d.mu.Unlock()
	return d.FakeDriver.Spawn(ctx, key, spec)
}

func (d *scenarioDriver) SpawnSpecFor(instanceID string) (spi.SpawnSpec, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	sp, ok := d.spawns[instanceID]
	return sp, ok
}

func (d *scenarioDriver) SubmitTurn(ctx context.Context, h spi.Handle, key *nervv1.OpKey, frame *nervv1.DeliveryFrame) (*nervv1.OpResult, error) {
	res, err := d.FakeDriver.SubmitTurn(ctx, h, key, frame)
	if err != nil || res == nil || res.GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		return res, err
	}
	turnID := spi.TurnID(res.GetReceipt().GetEffectEvidence().GetEffectRef())
	d.mu.Lock()
	cb := d.onTurn
	sp := d.spawns[h.InstanceID]
	d.mu.Unlock()
	if cb != nil {
		frameCopy := proto.Clone(frame).(*nervv1.DeliveryFrame)
		go cb(context.Background(), d, h, turnID, frameCopy, sp)
	}
	return res, nil
}

// scenarioFactStream 合并 FakeDriver 原始事件流与测试定向注入的带 ErrorDetail 终结事实流。
type scenarioFactStream struct {
	base   spi.DriverFactsStream
	driver *scenarioDriver
	instID string
	extra  chan spi.DriverFact
	out    chan spi.DriverFact
	done   chan struct{}
	once   sync.Once
}

func (d *scenarioDriver) StreamEvents(ctx context.Context, h spi.Handle, after spi.EventOffset) (spi.DriverFactsStream, error) {
	base, err := d.FakeDriver.StreamEvents(ctx, h, after)
	if err != nil {
		return nil, err
	}
	extra := make(chan spi.DriverFact, 64)
	d.factMu.Lock()
	if d.extraSub[h.InstanceID] == nil {
		d.extraSub[h.InstanceID] = make(map[chan spi.DriverFact]struct{})
	}
	d.extraSub[h.InstanceID][extra] = struct{}{}
	d.factMu.Unlock()

	fs := &scenarioFactStream{
		base:   base,
		driver: d,
		instID: h.InstanceID,
		extra:  extra,
		out:    make(chan spi.DriverFact, 256),
		done:   make(chan struct{}),
	}
	go func() {
		defer close(fs.out)
		baseCh := base.Events()
		forward := func(f spi.DriverFact) bool {
			select {
			case fs.out <- f:
				return true
			case <-fs.done:
				return false
			}
		}
		for {
			// 优先排空 baseCh 中已就绪的先序事件（如 SubmitTurn 同步发射的 FactTurnOpened），严禁与 extra 乱序。
			select {
			case <-fs.done:
				return
			case f, ok := <-baseCh:
				if !ok {
					return
				}
				if !forward(f) {
					return
				}
				continue
			default:
			}
			select {
			case <-fs.done:
				return
			case f, ok := <-baseCh:
				if !ok {
					return
				}
				if !forward(f) {
					return
				}
			case f := <-extra:
			drainBase:
				for {
					select {
					case bf, ok := <-baseCh:
						if !ok {
							return
						}
						if !forward(bf) {
							return
						}
					default:
						break drainBase
					}
				}
				if !forward(f) {
					return
				}
			}
		}
	}()
	return fs, nil
}

func (s *scenarioFactStream) Events() <-chan spi.DriverFact { return s.out }
func (s *scenarioFactStream) Err() error                    { return s.base.Err() }
func (s *scenarioFactStream) Close() error {
	s.once.Do(func() {
		close(s.done)
		s.driver.factMu.Lock()
		if m := s.driver.extraSub[s.instID]; m != nil {
			delete(m, s.extra)
		}
		s.driver.factMu.Unlock()
		_ = s.base.Close()
	})
	return nil
}

// EmitSurfaceChunk 与 EmitTurnClosed 共用同一 FIFO 通道，保证 L2 文本块严格先于 FactTurnClosed 抵达 Runner。
func (d *scenarioDriver) EmitSurfaceChunk(instanceID string, turnID spi.TurnID, kind string, payload []byte) error {
	return d.EmitSurfaceActivity(instanceID, turnID, kind, payload, nil)
}

// EmitSurfaceActivity 向场景测试实例推送带可选结构化 Activity 元数据的 L2 事实块。
func (d *scenarioDriver) EmitSurfaceActivity(instanceID string, turnID spi.TurnID, kind string, payload []byte, act *spi.ActivityEvent) error {
	cp := append([]byte(nil), payload...)
	if len(cp) > 64*1024 {
		cp = cp[:64*1024]
	}
	fact := spi.DriverFact{
		Kind:             spi.FactSurfaceChunk,
		InstanceID:       instanceID,
		RunEpoch:         1,
		ConnEpoch:        1,
		TurnID:           turnID,
		SurfaceChunkKind: kind,
		SurfacePayload:   cp,
		Activity:         act,
		ObservedAt:       time.Now(),
	}
	d.factMu.Lock()
	for ch := range d.extraSub[instanceID] {
		ch <- fact
	}
	d.factMu.Unlock()
	return nil
}

// EmitTurnClosed 显式向该实例推送带指定 CloseReason 与 ErrorDetail 的 FactTurnClosed（Offset=0 由 Runner 正常受理）。
func (d *scenarioDriver) EmitTurnClosed(h spi.Handle, turnID spi.TurnID, reason nervv1.TurnCloseReason, errDetail string) {
	fact := spi.DriverFact{
		Kind:        spi.FactTurnClosed,
		InstanceID:  h.InstanceID,
		RunEpoch:    h.RunEpoch,
		ConnEpoch:   h.ConnEpoch,
		TurnID:      turnID,
		CloseReason: reason,
		ErrorDetail: errDetail,
		ObservedAt:  time.Now(),
	}
	d.factMu.Lock()
	for ch := range d.extraSub[h.InstanceID] {
		ch <- fact
	}
	d.factMu.Unlock()
}

// scenarioCluster 封装真实的 Hub(rt=nil) + Worker Node A + Worker Node B（嵌入式 NATS LeafNode + ConnectRPC 网关）。
type scenarioCluster struct {
	t           *testing.T
	authorityID string
	ownerID     string
	subjectID   string
	nodeAID     string
	nodeBID     string
	dataDirA    string
	dataDirB    string

	hub   *HubInstance
	nodeA *NodeInstance
	nodeB *NodeInstance

	httpCli   *http.Client
	meshCli   nervv1connect.MeshServiceClient
	inboxCli  nervv1connect.InboxServiceClient
	swarmCli  nervv1connect.SwarmServiceClient
	collabCli nervv1connect.CollabServiceClient
	diagCli   nervv1connect.DiagnosticServiceClient
	streamCli nervv1connect.StreamServiceClient
	lifeCli   nervv1alpha1connect.AgentLifecycleServiceClient
	surfCli   nervv1alpha1connect.SurfaceDetailServiceClient
	actCli    nervv1alpha1connect.AgentActivityServiceClient
	taskCli   nervv1alpha1connect.TaskBoardServiceClient

	opSeq atomic.Uint64
}

type scenarioClusterOpts struct {
	authID          string
	nodeADrivers    spi.DriverRegistry
	nodeBDrivers    spi.DriverRegistry
	nodeAGlobalEnv  map[string]string
	nodeADriverEnv  map[string]map[string]string
	nodeADataDir    string
	nodeBDataDir    string
	nodeAMCPAddr    string
}

func startScenarioCluster(t *testing.T, ctx context.Context, opts scenarioClusterOpts) *scenarioCluster {
	t.Helper()
	authID := opts.authID
	if authID == "" {
		authID = "hub-scen"
	}
	dataDirA := opts.nodeADataDir
	if dataDirA == "" {
		dataDirA = t.TempDir()
	}
	dataDirB := opts.nodeBDataDir
	if dataDirB == "" {
		dataDirB = t.TempDir()
	}
	mcpAddrA := opts.nodeAMCPAddr
	if mcpAddrA == "" {
		mcpAddrA = "127.0.0.1:0"
	}

	c := &scenarioCluster{
		t:           t,
		authorityID: authID,
		ownerID:     "owner_alice",
		subjectID:   "human:alice",
		nodeAID:     "node-a",
		nodeBID:     "node-b",
		dataDirA:    dataDirA,
		dataDirB:    dataDirB,
	}

	var err error
	c.hub, err = StartHub(ctx, CommonFlags{
		DataDir:              t.TempDir(),
		ListenAddr:           "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		LeafListenAddr:       "127.0.0.1:0",
		AuthorityID:          c.authorityID,
		AuthorityName:        "Scenario Hub",
		NodeID:               "hub-main",
		OwnerID:              c.ownerID,
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
	})
	if err != nil {
		t.Fatalf("StartHub 失败: %v", err)
	}
	if c.hub.backend.rt != nil {
		t.Fatal("架构红线违例：Hub 侧 rt 必须恒为 nil")
	}

	c.nodeA, err = StartNode(ctx, CommonFlags{
		DataDir:              dataDirA,
		ListenAddr:           "127.0.0.1:0",
		MCPListenAddr:        mcpAddrA,
		NATSAddr:             "127.0.0.1:0",
		HubNATSURL:           c.hub.LeafURL,
		AuthorityID:          c.authorityID,
		NodeID:               c.nodeAID,
		OwnerID:              c.ownerID,
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
		BeaconInterval:       50 * time.Millisecond,
		DriverGlobalEnv:      opts.nodeAGlobalEnv,
		DriverEnv:            opts.nodeADriverEnv,
	}, opts.nodeADrivers)
	if err != nil {
		_ = c.hub.Close(context.Background())
		t.Fatalf("StartNode(A) 失败: %v", err)
	}

	c.nodeB, err = StartNode(ctx, CommonFlags{
		DataDir:              dataDirB,
		ListenAddr:           "127.0.0.1:0",
		MCPListenAddr:        "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		HubNATSURL:           c.hub.LeafURL,
		AuthorityID:          c.authorityID,
		NodeID:               c.nodeBID,
		OwnerID:              c.ownerID,
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
		BeaconInterval:       50 * time.Millisecond,
	}, opts.nodeBDrivers)
	if err != nil {
		_ = c.nodeA.Close(context.Background())
		_ = c.hub.Close(context.Background())
		t.Fatalf("StartNode(B) 失败: %v", err)
	}

	c.httpCli = &http.Client{Timeout: 10 * time.Second}
	c.meshCli = nervv1connect.NewMeshServiceClient(c.httpCli, c.hub.ListenURL)
	c.inboxCli = nervv1connect.NewInboxServiceClient(c.httpCli, c.hub.ListenURL)
	c.swarmCli = nervv1connect.NewSwarmServiceClient(c.httpCli, c.hub.ListenURL)
	c.collabCli = nervv1connect.NewCollabServiceClient(c.httpCli, c.hub.ListenURL)
	c.diagCli = nervv1connect.NewDiagnosticServiceClient(c.httpCli, c.hub.ListenURL)
	c.streamCli = nervv1connect.NewStreamServiceClient(c.httpCli, c.hub.ListenURL)
	c.lifeCli = nervv1alpha1connect.NewAgentLifecycleServiceClient(c.httpCli, c.hub.ListenURL)
	c.surfCli = nervv1alpha1connect.NewSurfaceDetailServiceClient(c.httpCli, c.hub.ListenURL)
	c.actCli = nervv1alpha1connect.NewAgentActivityServiceClient(c.httpCli, c.hub.ListenURL)
	c.taskCli = nervv1alpha1connect.NewTaskBoardServiceClient(c.httpCli, c.hub.ListenURL)

	t.Cleanup(func() {
		if c.nodeB != nil {
			_ = c.nodeB.Close(context.Background())
		}
		if c.nodeA != nil {
			_ = c.nodeA.Close(context.Background())
		}
		if c.hub != nil {
			_ = c.hub.Close(context.Background())
		}
	})

	c.activateNode(ctx, c.nodeAID)
	c.activateNode(ctx, c.nodeBID)
	return c
}

func (c *scenarioCluster) nextOpKey(scope, prefix string) *nervv1.OpKey {
	n := c.opSeq.Add(1)
	return &nervv1.OpKey{
		Issuer:      c.authorityID,
		SubjectId:   c.subjectID,
		TargetScope: scope,
		OpId:        fmt.Sprintf("%s-%d", prefix, n),
	}
}

func (c *scenarioCluster) waitUntil(desc string, timeout time.Duration, fn func() bool) {
	c.t.Helper()
	dl := time.Now().Add(timeout)
	for time.Now().Before(dl) {
		if fn() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	c.t.Fatalf("等待超时(%s): %s", timeout, desc)
}

func (c *scenarioCluster) activateNode(ctx context.Context, nodeID string) {
	c.t.Helper()
	c.waitUntil("节点上线 Beacon "+nodeID, 8*time.Second, func() bool {
		resp, err := c.meshCli.GetNode(ctx, withIdentity(connect.NewRequest(&nervv1.GetNodeRequest{
			NodeId: nodeID,
		}), c.authorityID, c.subjectID, c.ownerID))
		return err == nil && resp.Msg.GetNode().GetOnline()
	})
	upd, err := c.meshCli.UpdateNodeState(ctx, withIdentity(connect.NewRequest(&nervv1.UpdateNodeStateRequest{
		OpKey:       c.nextOpKey(c.authorityID+"/node/"+nodeID, "act-node"),
		NodeId:      nodeID,
		TargetState: nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		c.t.Fatalf("UpdateNodeState(%s, ACTIVE) 失败: %v", nodeID, err)
	}
	if cardID := upd.Msg.GetPendingCardId(); cardID != "" {
		cardResp, cErr := c.inboxCli.GetCard(ctx, withIdentity(connect.NewRequest(&nervv1.GetCardRequest{
			CardId: cardID,
		}), c.authorityID, c.subjectID, c.ownerID))
		if cErr != nil {
			c.t.Fatalf("GetCard(%s) 失败: %v", cardID, cErr)
		}
		card := cardResp.Msg.GetCard()
		if _, dErr := c.inboxCli.DecideCard(ctx, withIdentity(connect.NewRequest(&nervv1.DecideCardRequest{
			OpKey:            c.nextOpKey(c.authorityID+"/card/"+cardID, "dec-node"),
			CardId:           cardID,
			ExpectedCardRev:  card.GetCardRev(),
			ActionDigest:     card.GetActionDigest(),
			DecisionOptionId: "approve",
			PresenceProof: &nervv1.PresenceProof{
				Tier:           nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY,
				ChallengeNonce: card.GetNonce(),
				ActionDigest:   card.GetActionDigest(),
				SessionTokenId: "sess-scenario-alice",
			},
		}), c.authorityID, c.subjectID, c.ownerID)); dErr != nil {
			c.t.Fatalf("审批激活节点 %s 失败: %v", nodeID, dErr)
		}
	}
	c.waitUntil("节点进入 ACTIVE "+nodeID, 8*time.Second, func() bool {
		resp, err := c.meshCli.GetNode(ctx, withIdentity(connect.NewRequest(&nervv1.GetNodeRequest{
			NodeId: nodeID,
		}), c.authorityID, c.subjectID, c.ownerID))
		return err == nil && resp.Msg.GetNode().GetState() == nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE
	})
}

func (c *scenarioCluster) createSwarm(ctx context.Context, title string) (swarmID, scopeRef string) {
	c.t.Helper()
	resp, err := c.swarmCli.StartSwarm(ctx, withIdentity(connect.NewRequest(&nervv1.StartSwarmRequest{
		OpKey:             c.nextOpKey(c.authorityID+"/swarm/init", "start-swarm"),
		InitialBriefTitle: title,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		c.t.Fatalf("StartSwarm 失败: %v", err)
	}
	swarmID = resp.Msg.GetSwarm().GetSwarmId()
	scopeRef = fmt.Sprintf("board://%s/%s/1", c.authorityID, swarmID)
	return swarmID, scopeRef
}

func (c *scenarioCluster) startAgent(ctx context.Context, swarmID, nodeID, harness, role, name string) *nervv1.Agent {
	c.t.Helper()
	resp, err := c.lifeCli.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:   c.nextOpKey(c.authorityID+"/swarm/"+swarmID, "start-agent"),
		SwarmId: swarmID,
		NodeId:  nodeID,
		Harness: harness,
		Role:    role,
		Name:    name,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		c.t.Fatalf("StartAgent(%s on %s) 失败: %v", name, nodeID, err)
	}
	return resp.Msg.GetAgent()
}

func (c *scenarioCluster) postMessage(ctx context.Context, scopeRef, body string, mentions ...string) *nervv1.BoardMessage {
	return c.postMessageInChannel(ctx, scopeRef, "main", body, mentions...)
}

func (c *scenarioCluster) postMessageInChannel(ctx context.Context, scopeRef, channel, body string, mentions ...string) *nervv1.BoardMessage {
	c.t.Helper()
	targetScope, err := spi.StableScopeFromURI(scopeRef)
	if err != nil {
		c.t.Fatalf("StableScopeFromURI(%s) 失败: %v", scopeRef, err)
	}
	resp, err := c.collabCli.PostMessage(ctx, withIdentity(connect.NewRequest(&nervv1.PostMessageRequest{
		OpKey:            c.nextOpKey(targetScope, "post-msg"),
		ScopeRef:         scopeRef,
		Channel:          channel,
		Intent:           nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:             body,
		ExplicitMentions: mentions,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		c.t.Fatalf("PostMessage(channel=%q) 失败: %v", channel, err)
	}
	return resp.Msg.GetMessage()
}

func (c *scenarioCluster) readMessages(ctx context.Context, scopeRef string) []*nervv1.BoardMessage {
	return c.readMessagesInChannel(ctx, scopeRef, "")
}

func (c *scenarioCluster) readMessagesInChannel(ctx context.Context, scopeRef, channel string) []*nervv1.BoardMessage {
	c.t.Helper()
	resp, err := c.collabCli.ReadMessages(ctx, withIdentity(connect.NewRequest(&nervv1.ReadMessagesRequest{
		ScopeRef: scopeRef,
		Channel:  channel,
		Limit:    100,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		c.t.Fatalf("ReadMessages(channel=%q) 失败: %v", channel, err)
	}
	return resp.Msg.GetMessages()
}

func (c *scenarioCluster) listAgents(ctx context.Context, swarmID string) []*nervv1.Agent {
	c.t.Helper()
	resp, err := c.swarmCli.ListAgents(ctx, withIdentity(connect.NewRequest(&nervv1.ListAgentsRequest{
		SwarmId: swarmID,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		c.t.Fatalf("ListAgents 失败: %v", err)
	}
	return resp.Msg.GetAgents()
}

func (c *scenarioCluster) subscribeTailScope(ctx context.Context, scopeRef string) (<-chan *nervv1.BoardMessage, <-chan *nervv1.AgentPresence, context.CancelFunc) {
	return c.subscribeTailScopeInChannel(ctx, scopeRef, "")
}

func (c *scenarioCluster) subscribeTailScopeInChannel(ctx context.Context, scopeRef, channel string) (<-chan *nervv1.BoardMessage, <-chan *nervv1.AgentPresence, context.CancelFunc) {
	c.t.Helper()
	tailCtx, tailCancel := context.WithCancel(ctx)
	stream, err := c.streamCli.TailScope(tailCtx, withIdentity(connect.NewRequest(&nervv1.TailScopeRequest{
		ScopeRef: scopeRef,
		Channel:  channel,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		tailCancel()
		c.t.Fatalf("TailScope(channel=%q) 失败: %v", channel, err)
	}
	msgCh := make(chan *nervv1.BoardMessage, 64)
	presCh := make(chan *nervv1.AgentPresence, 64)
	go func() {
		for stream.Receive() {
			if m := stream.Msg().GetMessage(); m != nil {
				select {
				case msgCh <- m:
				default:
				}
			}
			if p := stream.Msg().GetAgentPresence(); p != nil {
				select {
				case presCh <- p:
				default:
				}
			}
		}
	}()
	time.Sleep(100 * time.Millisecond)
	return msgCh, presCh, tailCancel
}

// callMCPTool 向受管 Agent 的真实 HTTP MCP 能力路径发起标准 JSON-RPC tools/call 请求并解包业务结果。
func callMCPTool(ctx context.Context, cli *http.Client, endpointURL, toolName string, arguments map[string]any) (int, map[string]any, string, error) {
	if cli == nil {
		cli = &http.Client{Timeout: 8 * time.Second}
	}
	reqBody, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      toolName,
			"arguments": arguments,
		},
	})
	if err != nil {
		return 0, nil, "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpointURL, bytes.NewReader(reqBody))
	if err != nil {
		return 0, nil, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := cli.Do(req)
	if err != nil {
		return 0, nil, "", err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256*1024))
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, nil, string(raw), nil
	}
	var rpcResp struct {
		Result struct {
			IsError bool `json:"isError"`
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &rpcResp); err != nil {
		return resp.StatusCode, nil, string(raw), err
	}
	if rpcResp.Error != nil {
		return resp.StatusCode, nil, string(raw), fmt.Errorf("MCP JSON-RPC error(%d): %s", rpcResp.Error.Code, rpcResp.Error.Message)
	}
	if rpcResp.Result.IsError {
		text := string(raw)
		if len(rpcResp.Result.Content) > 0 {
			text = rpcResp.Result.Content[0].Text
		}
		return resp.StatusCode, nil, string(raw), fmt.Errorf("MCP tool %s 返回业务错误: %s", toolName, text)
	}
	var parsed map[string]any
	if len(rpcResp.Result.Content) > 0 {
		_ = json.Unmarshal([]byte(rpcResp.Result.Content[0].Text), &parsed)
	}
	return resp.StatusCode, parsed, string(raw), nil
}

// ---------------- 场景 01：纯文本自动回板 + TailScope 实时可见 + 幂等防重 ----------------

func TestScenario01_PlainTextAutoReplyVisibleOnHubAndTailScope(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var (
		lastHandle spi.Handle
		lastTurnID spi.TurnID
		turnMu     sync.Mutex
	)
	drvA := newScenarioDriver("sdk", func(_ context.Context, d *scenarioDriver, h spi.Handle, turnID spi.TurnID, _ *nervv1.DeliveryFrame, _ spi.SpawnSpec) {
		turnMu.Lock()
		lastHandle = h
		lastTurnID = turnID
		turnMu.Unlock()
		// 发射思维链 + 纯文本回复，不主动调用 board_post。
		_ = d.EmitSurfaceChunk(h.InstanceID, turnID, "reasoning_delta", []byte("内部推理草稿绝不能上板"))
		_ = d.EmitSurfaceChunk(h.InstanceID, turnID, "token_delta", []byte("你好！这是纯文本自动回板回复。"))
		d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED, "")
	})
	regA := shared.NewRegistry()
	if err := regA.Register("sdk", drvA); err != nil {
		t.Fatal(err)
	}
	regB := shared.NewRegistry()
	if err := regB.Register("sdk", newScenarioDriver("sdk", nil)); err != nil {
		t.Fatal(err)
	}

	c := startScenarioCluster(t, ctx, scenarioClusterOpts{
		authID:       "hub-scen01",
		nodeADrivers: regA,
		nodeBDrivers: regB,
	})
	swarmID, scopeRef := c.createSwarm(ctx, "Scenario 01 PlainText AutoReply")
	ag := c.startAgent(ctx, swarmID, c.nodeAID, "sdk", "worker", "worker-plain")

	msgCh, _, stopTail := c.subscribeTailScope(ctx, scopeRef)
	defer stopTail()

	c.postMessage(ctx, scopeRef, "你好，请回复一下", ag.GetAgentId())

	// 1. 验证 Hub TailScope 实时收到自动回板消息，且不含思维链噪音。
	var tailMsg *nervv1.BoardMessage
	dl := time.After(8 * time.Second)
	for tailMsg == nil {
		select {
		case m := <-msgCh:
			if m.GetFrom() == ag.GetAgentId() {
				tailMsg = m
			}
		case <-dl:
			t.Fatal("Hub TailScope 未实时收到 Agent 纯文本自动回板消息")
		}
	}
	if tailMsg.GetBody() != "你好！这是纯文本自动回板回复。" {
		t.Fatalf("TailScope 自动回板正文不符: got=%q", tailMsg.GetBody())
	}

	// 2. 验证 Hub ReadMessages 权威流已落盘该自动回板消息。
	c.waitUntil("Hub ReadMessages 可见自动回板消息", 5*time.Second, func() bool {
		for _, m := range c.readMessages(ctx, scopeRef) {
			if m.GetFrom() == ag.GetAgentId() && m.GetBody() == "你好！这是纯文本自动回板回复。" {
				return true
			}
		}
		return false
	})

	// 3. 幂等防重验证：重复回放同一回合的 FactTurnClosed 绝不产生重复发帖。
	turnMu.Lock()
	h, tid := lastHandle, lastTurnID
	turnMu.Unlock()
	drvA.EmitTurnClosed(h, tid, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED, "")
	time.Sleep(250 * time.Millisecond)

	agentReplyCount := 0
	for _, m := range c.readMessages(ctx, scopeRef) {
		if m.GetFrom() == ag.GetAgentId() {
			agentReplyCount++
		}
	}
	if agentReplyCount != 1 {
		t.Fatalf("幂等防重违例：期望 Agent 回复仅 1 条，实际 %d 条", agentReplyCount)
	}
}

// ---------------- 场景 02：模型主动调用 board_post / dm_send 后零重复自动发帖 ----------------

func TestScenario02_ExplicitBoardPostNoDuplicate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var mcpErr atomic.Value
	drvA := newScenarioDriver("sdk", func(cbCtx context.Context, d *scenarioDriver, h spi.Handle, turnID spi.TurnID, frame *nervv1.DeliveryFrame, sp spi.SpawnSpec) {
		payload := string(frame.GetPayload())
		if strings.Contains(payload, "USE_DM_SEND") {
			code, _, raw, err := callMCPTool(cbCtx, nil, sp.McpEndpointURL, "dm_send", map[string]any{
				"to":   "human:alice",
				"body": "这是通过 dm_send 主动发出的私信汇报",
			})
			if err != nil || code != http.StatusOK {
				mcpErr.Store(fmt.Sprintf("dm_send 失败: code=%d err=%v raw=%s", code, err, raw))
			}
			_ = d.EmitSurfaceChunk(h.InstanceID, turnID, "token_delta", []byte("DM 回合结束后绝不能重复自动发帖"))
			d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED, "")
			return
		}
		code, _, raw, err := callMCPTool(cbCtx, nil, sp.McpEndpointURL, "board_post", map[string]any{
			"selector": "main",
			"body":     "这是模型主动调用 board_post 发布的正式答复",
		})
		if err != nil || code != http.StatusOK {
			mcpErr.Store(fmt.Sprintf("board_post 失败: code=%d err=%v raw=%s", code, err, raw))
		}
		_ = d.EmitSurfaceChunk(h.InstanceID, turnID, "token_delta", []byte("board_post 后的纯文本收尾绝不能重复上板"))
		d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED, "")
	})
	regA := shared.NewRegistry()
	if err := regA.Register("sdk", drvA); err != nil {
		t.Fatal(err)
	}
	regB := shared.NewRegistry()
	if err := regB.Register("sdk", newScenarioDriver("sdk", nil)); err != nil {
		t.Fatal(err)
	}

	c := startScenarioCluster(t, ctx, scenarioClusterOpts{
		authID:       "hub-scen02",
		nodeADrivers: regA,
		nodeBDrivers: regB,
	})
	swarmID, scopeRef := c.createSwarm(ctx, "Scenario 02 Explicit BoardPost NoDup")
	ag := c.startAgent(ctx, swarmID, c.nodeAID, "sdk", "worker", "worker-explicit")

	// 回合 1：主动 board_post + 纯文本输出 -> 看板上只能有 1 条显式 board_post。
	c.postMessage(ctx, scopeRef, "请用 board_post 汇报进度", ag.GetAgentId())
	c.waitUntil("显式 board_post 抵达 Hub 且 Agent 回归 WAITING", 8*time.Second, func() bool {
		hasPost := false
		for _, m := range c.readMessages(ctx, scopeRef) {
			if m.GetFrom() == ag.GetAgentId() && m.GetBody() == "这是模型主动调用 board_post 发布的正式答复" {
				hasPost = true
			}
		}
		if !hasPost {
			return false
		}
		rec, err := c.nodeA.Runtime.Runner.GetAgent(ctx, ag.GetAgentId())
		return err == nil && rec.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WAITING && !rec.Agent.GetTurnOpen()
	})
	recAfterT1, err := c.nodeA.Runtime.Runner.GetAgent(ctx, ag.GetAgentId())
	if err != nil || recAfterT1.LastClosedTurnID == "" {
		t.Fatalf("回合 1 结束后未记录 LastClosedTurnID: rec=%+v err=%v", recAfterT1, err)
	}
	turn1ID := recAfterT1.LastClosedTurnID
	time.Sleep(250 * time.Millisecond)

	// 回合 2：主动 dm_send + 纯文本输出 -> 不得在公板或私信产生重复自动回帖。
	c.postMessage(ctx, scopeRef, "USE_DM_SEND 请私信汇报", ag.GetAgentId())
	c.waitUntil("回合 2 完成且 Agent 回归 WAITING", 8*time.Second, func() bool {
		rec, err := c.nodeA.Runtime.Runner.GetAgent(ctx, ag.GetAgentId())
		return err == nil && rec.LastClosedTurnID != "" && rec.LastClosedTurnID != turn1ID &&
			rec.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WAITING && !rec.Agent.GetTurnOpen()
	})
	time.Sleep(250 * time.Millisecond)

	if v := mcpErr.Load(); v != nil {
		t.Fatalf("MCP 调用异常: %v", v)
	}

	var agentBoardBodies []string
	for _, m := range c.readMessages(ctx, scopeRef) {
		if m.GetFrom() == ag.GetAgentId() {
			agentBoardBodies = append(agentBoardBodies, m.GetBody())
		}
	}
	if len(agentBoardBodies) != 1 || agentBoardBodies[0] != "这是模型主动调用 board_post 发布的正式答复" {
		t.Fatalf("主动调用 board_post/dm_send 后出现重复或异常回板: got=%q", agentBoardBodies)
	}
}

// ---------------- 场景 03：驱动回合 403/崩溃失败在看板、Hub 状态与跨节点 ExplainAgent 全链路可见 ----------------

func TestScenario03_DriverTurnFailureVisibleOnBoardAndHubStateAndExplain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const errText = "HTTP 403 Forbidden: workspace routing discovery failed (cf-ray: test-HKG)"
	drvA := newScenarioDriver("codex", func(_ context.Context, d *scenarioDriver, h spi.Handle, turnID spi.TurnID, _ *nervv1.DeliveryFrame, _ spi.SpawnSpec) {
		d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED, errText)
	})
	regA := shared.NewRegistry()
	if err := regA.Register("codex", drvA); err != nil {
		t.Fatal(err)
	}
	regB := shared.NewRegistry()
	if err := regB.Register("codex", newScenarioDriver("codex", nil)); err != nil {
		t.Fatal(err)
	}

	c := startScenarioCluster(t, ctx, scenarioClusterOpts{
		authID:       "hub-scen03",
		nodeADrivers: regA,
		nodeBDrivers: regB,
	})
	swarmID, scopeRef := c.createSwarm(ctx, "Scenario 03 Driver Turn Failure")
	ag := c.startAgent(ctx, swarmID, c.nodeAID, "codex", "worker", "codex-403")

	msgCh, _, stopTail := c.subscribeTailScope(ctx, scopeRef)
	defer stopTail()

	c.postMessage(ctx, scopeRef, "请分析当前代码", ag.GetAgentId())

	// 1. 对话板与 TailScope 自动出现带真实错误详情的失败通知。
	var boardNotice *nervv1.BoardMessage
	dl := time.After(8 * time.Second)
	for boardNotice == nil {
		select {
		case m := <-msgCh:
			if m.GetFrom() == ag.GetAgentId() && strings.Contains(m.GetBody(), "403 Forbidden") {
				boardNotice = m
			}
		case <-dl:
			t.Fatal("Hub TailScope 未收到驱动失败自动通知")
		}
	}
	if !strings.Contains(boardNotice.GetBody(), "workspace routing discovery failed") {
		t.Fatalf("失败通知缺少完整错误摘要: %q", boardNotice.GetBody())
	}

	// 2. Hub ListAgents 实时更新为 BLOCKED 且 BlockedReason 含真实错误详情（依靠即时状态回调，无需手工触发）。
	c.waitUntil("Hub ListAgents 实时同步 BLOCKED 与错误详情", 8*time.Second, func() bool {
		for _, a := range c.listAgents(ctx, swarmID) {
			if a.GetAgentId() == ag.GetAgentId() {
				return a.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_BLOCKED &&
					a.GetBlockedKind() == nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED &&
					strings.Contains(a.GetBlockedReason(), "403 Forbidden")
			}
		}
		return false
	})

	// 3. 跨节点 ExplainAgent 返回真实错误原因与远端 Node 白盒元数据。
	expResp, err := c.diagCli.ExplainAgent(ctx, withIdentity(connect.NewRequest(&nervv1.ExplainAgentRequest{
		AgentId: ag.GetAgentId(),
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("跨节点 ExplainAgent 失败: %v", err)
	}
	exp := expResp.Msg.GetExplanation()
	if exp.GetNodeId() != c.nodeAID ||
		exp.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_BLOCKED ||
		!strings.Contains(exp.GetBlockedReason(), "workspace routing discovery failed") ||
		exp.GetMcpEndpointPath() == "" || exp.GetToolsListSha256() == "" {
		t.Fatalf("跨节点 ExplainAgent 未返回真实错误原因与白盒证据: %+v", exp)
	}
}

// ---------------- 场景 04：跨节点 L2 SurfaceDetail（Token / Tool / PTY）保序实时流 ----------------

func TestScenario04_CrossNodeL2SurfaceDetailStreaming(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	drvA := newScenarioDriver("codex", nil)
	regA := shared.NewRegistry()
	if err := regA.Register("codex", drvA); err != nil {
		t.Fatal(err)
	}
	regB := shared.NewRegistry()
	if err := regB.Register("codex", newScenarioDriver("codex", nil)); err != nil {
		t.Fatal(err)
	}

	c := startScenarioCluster(t, ctx, scenarioClusterOpts{
		authID:       "hub-scen04",
		nodeADrivers: regA,
		nodeBDrivers: regB,
	})
	swarmID, _ := c.createSwarm(ctx, "Scenario 04 L2 Surface Streaming")
	ag := c.startAgent(ctx, swarmID, c.nodeAID, "codex", "worker", "codex-l2")

	// 跨 Owner 负例：Bob 不得订阅 Alice 的远端 L2 详细流。
	bobCtx, bobCancel := context.WithCancel(ctx)
	defer bobCancel()
	if bs, bErr := c.surfCli.WatchSurfaceDetail(bobCtx, withIdentity(connect.NewRequest(&nervv1alpha1.WatchSurfaceDetailRequest{
		SubscriptionId: "sub-bob-s04",
		InterestRev:    1,
		AgentIds:       []string{ag.GetAgentId()},
	}), c.authorityID, "human:bob", "owner_bob")); bErr == nil {
		if bs.Receive() || connect.CodeOf(bs.Err()) != connect.CodePermissionDenied {
			t.Fatalf("跨 Owner 订阅 L2 必须拒绝，实际 err=%v", bs.Err())
		}
	} else if connect.CodeOf(bErr) != connect.CodePermissionDenied {
		t.Fatalf("跨 Owner 订阅 L2 必须拒绝，实际 err=%v", bErr)
	}

	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()
	stream, err := c.surfCli.WatchSurfaceDetail(watchCtx, withIdentity(connect.NewRequest(&nervv1alpha1.WatchSurfaceDetailRequest{
		SubscriptionId: "sub-alice-s04",
		InterestRev:    1,
		AgentIds:       []string{ag.GetAgentId()},
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("Hub WatchSurfaceDetail 失败: %v", err)
	}
	if !stream.Receive() || stream.Msg().GetInitialBarriers() == nil {
		t.Fatalf("WatchSurfaceDetail 首帧必须为 initial_barriers，实际 err=%v", stream.Err())
	}

	want := []struct {
		kind    string
		payload string
	}{
		{kind: "token_delta", payload: "第一段实时 Token 输出"},
		{kind: "token_delta", payload: "第二段实时 Token 输出"},
		{kind: "tool_diff", payload: `{"tool":"edit_file","diff":"+line1"}`},
		{kind: "pty_viewport", payload: "\x1b[32mPASS ok 0.12s\x1b[0m"},
	}
	for _, w := range want {
		if err := drvA.EmitSurfaceChunk(ag.GetInstanceId(), "turn-l2-1", w.kind, []byte(w.payload)); err != nil {
			t.Fatalf("Node A EmitSurfaceChunk(%s) 失败: %v", w.kind, err)
		}
	}

	got := make([]*nervv1alpha1.SurfaceDetailChunk, 0, len(want))
	recvDone := make(chan error, 1)
	go func() {
		for len(got) < len(want) {
			if !stream.Receive() {
				recvDone <- stream.Err()
				return
			}
			if ch := stream.Msg().GetChunk(); ch != nil {
				got = append(got, ch)
			}
		}
		recvDone <- nil
	}()
	select {
	case err := <-recvDone:
		if err != nil {
			t.Fatalf("接收跨节点 L2 SurfaceDetail 失败: %v", err)
		}
	case <-time.After(6 * time.Second):
		t.Fatalf("等待跨节点 L2 SurfaceDetail 超时，仅收到 %d/%d 块", len(got), len(want))
	}
	for i, w := range want {
		g := got[i]
		if g.GetAgentId() != ag.GetAgentId() || g.GetChunkKind() != w.kind || string(g.GetPayload()) != w.payload {
			t.Fatalf("第 %d 块 L2 顺序或内容不符: got=(%s,%s,%q) want=(%s,%s,%q)",
				i, g.GetAgentId(), g.GetChunkKind(), string(g.GetPayload()), ag.GetAgentId(), w.kind, w.payload)
		}
	}
}

// ---------------- 场景 05：WAITING -> WORKING -> WAITING -> BLOCKED -> STOPPED 即时同步 Hub KV 与 TailScope ----------------

func TestScenario05_CrossNodeStateSyncRealtime(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	turnGate := make(chan struct{})
	drvA := newScenarioDriver("sdk", func(_ context.Context, d *scenarioDriver, h spi.Handle, turnID spi.TurnID, _ *nervv1.DeliveryFrame, _ spi.SpawnSpec) {
		<-turnGate
		_ = d.EmitSurfaceChunk(h.InstanceID, turnID, "token_delta", []byte("状态流转测试完成"))
		d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED, "")
	})
	regA := shared.NewRegistry()
	if err := regA.Register("sdk", drvA); err != nil {
		t.Fatal(err)
	}
	regB := shared.NewRegistry()
	if err := regB.Register("sdk", newScenarioDriver("sdk", nil)); err != nil {
		t.Fatal(err)
	}

	c := startScenarioCluster(t, ctx, scenarioClusterOpts{
		authID:       "hub-scen05",
		nodeADrivers: regA,
		nodeBDrivers: regB,
	})
	swarmID, scopeRef := c.createSwarm(ctx, "Scenario 05 Realtime State Sync")
	ag := c.startAgent(ctx, swarmID, c.nodeAID, "sdk", "worker", "worker-sync")
	agentID := ag.GetAgentId()

	_, presCh, stopTail := c.subscribeTailScope(ctx, scopeRef)
	defer stopTail()

	waitPresence := func(desc string, match func(*nervv1.AgentPresence) bool) {
		t.Helper()
		dl := time.After(5 * time.Second)
		for {
			select {
			case p := <-presCh:
				if p.GetAgentId() == agentID && match(p) {
					return
				}
			case <-dl:
				t.Fatalf("Hub TailScope Presence 超时未收到: %s", desc)
			}
		}
	}

	// 1. 初始 WAITING
	c.waitUntil("Hub KV 初始 WAITING", 5*time.Second, func() bool {
		for _, a := range c.listAgents(ctx, swarmID) {
			if a.GetAgentId() == agentID {
				return a.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WAITING && !a.GetTurnOpen()
			}
		}
		return false
	})

	// 2. 开轮 -> WORKING（完全依赖 rt.SetOnAgentStateChanged 即时触发，零手工 Trigger！）
	c.postMessage(ctx, scopeRef, "开始执行长任务", agentID)
	waitPresence("WORKING(turn_open=true)", func(p *nervv1.AgentPresence) bool {
		return p.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WORKING && p.GetTurnOpen()
	})
	c.waitUntil("Hub KV 实时反映 WORKING", 5*time.Second, func() bool {
		for _, a := range c.listAgents(ctx, swarmID) {
			if a.GetAgentId() == agentID {
				return a.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WORKING && a.GetTurnOpen()
			}
		}
		return false
	})

	// 3. 回合结束 -> 回归 WAITING
	close(turnGate)
	waitPresence("WAITING(turn_open=false)", func(p *nervv1.AgentPresence) bool {
		return p.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WAITING && !p.GetTurnOpen()
	})

	// 4. 注入 Gap -> BLOCKED
	if err := drvA.InjectGap(ag.GetInstanceId(), &holderv1.GapNotice{Reason: "ring_overflow_s05"}); err != nil {
		t.Fatalf("InjectGap 失败: %v", err)
	}
	waitPresence("BLOCKED(RUNTIME_BLOCKED)", func(p *nervv1.AgentPresence) bool {
		return p.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_BLOCKED &&
			p.GetBlockedKind() == nervv1.BlockedKind_BLOCKED_KIND_RUNTIME_BLOCKED
	})
	c.waitUntil("Hub KV 实时反映 BLOCKED", 5*time.Second, func() bool {
		for _, a := range c.listAgents(ctx, swarmID) {
			if a.GetAgentId() == agentID {
				return a.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_BLOCKED &&
					a.GetBlockedReason() == "turn_state_unknown"
			}
		}
		return false
	})

	// 5. 急停 -> DEAD + stop_locked + StopEpoch>=1
	if _, err := c.swarmCli.EmergencyStop(ctx, withIdentity(connect.NewRequest(&nervv1.EmergencyStopRequest{
		OpKey:   c.nextOpKey(c.authorityID+"/stop", "stop-s05"),
		AgentId: agentID,
		Reason:  "scenario 05 stop",
	}), c.authorityID, c.subjectID, c.ownerID)); err != nil {
		t.Fatalf("EmergencyStop 失败: %v", err)
	}
	waitPresence("DEAD(stop_locked)", func(p *nervv1.AgentPresence) bool {
		return p.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD
	})
	c.waitUntil("Hub KV 实时反映 DEAD/stop_locked/StopEpoch>=1", 5*time.Second, func() bool {
		for _, a := range c.listAgents(ctx, swarmID) {
			if a.GetAgentId() == agentID {
				return a.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD &&
					a.GetBlockedReason() == "stop_locked" &&
					a.GetStopEpoch() >= 1
			}
		}
		return false
	})
}

// ---------------- 场景 06：node.toml 驱动代理环境隔离与回环 NO_PROXY 保底 ----------------

func TestScenario06_DriverProxyEnvIsolationAndLoopbackNoProxy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 本地陷阱代理：任何命中该代理的请求均递增计数并返回 502。
	var trapHits atomic.Int64
	trapProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		trapHits.Add(1)
		http.Error(w, "loopback MCP must never traverse proxy", http.StatusBadGateway)
	}))
	defer trapProxy.Close()

	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("NERV_CONFIG", "")

	cfgPath := filepath.Join(home, "node.toml")
	tomlContent := fmt.Sprintf(`
authority_id = "hub-scen06"
node_id = "node-a"
owner_id = "owner_alice"

[drivers.env]
NERV_GLOBAL_FLAG = "from-global"

[drivers.codex.env]
HTTP_PROXY = %q
HTTPS_PROXY = %q
ALL_PROXY = %q
CODEX_ONLY = "1"

[drivers.sdk.env]
SDK_ONLY = "1"
`, trapProxy.URL, trapProxy.URL, trapProxy.URL)
	if err := os.WriteFile(cfgPath, []byte(tomlContent), 0o600); err != nil {
		t.Fatal(err)
	}
	parsedCfg, err := parseRoleFlags(RoleNode, []string{"--config", cfgPath})
	if err != nil {
		t.Fatalf("解析 node.toml 失败: %v", err)
	}

	codexDrv := newScenarioDriver("codex", nil)
	sdkDrv := newScenarioDriver("sdk", nil)
	regA := shared.NewRegistry()
	if err := regA.Register("codex", codexDrv); err != nil {
		t.Fatal(err)
	}
	if err := regA.Register("sdk", sdkDrv); err != nil {
		t.Fatal(err)
	}
	regB := shared.NewRegistry()
	if err := regB.Register("sdk", newScenarioDriver("sdk", nil)); err != nil {
		t.Fatal(err)
	}

	c := startScenarioCluster(t, ctx, scenarioClusterOpts{
		authID:         "hub-scen06",
		nodeADrivers:   regA,
		nodeBDrivers:   regB,
		nodeAGlobalEnv: parsedCfg.DriverGlobalEnv,
		nodeADriverEnv: parsedCfg.DriverEnv,
	})
	swarmID, _ := c.createSwarm(ctx, "Scenario 06 Proxy Env Isolation")

	codexAg := c.startAgent(ctx, swarmID, c.nodeAID, "codex", "worker", "codex-proxied")
	sdkAg := c.startAgent(ctx, swarmID, c.nodeAID, "sdk", "worker", "sdk-direct")

	codexSpec, ok := codexDrv.SpawnSpecFor(codexAg.GetInstanceId())
	if !ok {
		t.Fatal("未捕获 codex SpawnSpec")
	}
	sdkSpec, ok := sdkDrv.SpawnSpecFor(sdkAg.GetInstanceId())
	if !ok {
		t.Fatal("未捕获 sdk SpawnSpec")
	}

	// 1. 验证环境隔离：代理仅注入目标驱动 codex，绝不污染 sdk。
	if codexSpec.ExtraEnv["NERV_GLOBAL_FLAG"] != "from-global" ||
		codexSpec.ExtraEnv["CODEX_ONLY"] != "1" ||
		codexSpec.ExtraEnv["HTTP_PROXY"] != trapProxy.URL ||
		codexSpec.ExtraEnv["HTTPS_PROXY"] != trapProxy.URL ||
		codexSpec.ExtraEnv["ALL_PROXY"] != trapProxy.URL {
		t.Fatalf("codex ExtraEnv 未正确注入目标代理: %+v", codexSpec.ExtraEnv)
	}
	assertContainsAllCSV(t, "codex NO_PROXY", codexSpec.ExtraEnv["NO_PROXY"], "127.0.0.1", "localhost", "::1")
	assertContainsAllCSV(t, "codex no_proxy", codexSpec.ExtraEnv["no_proxy"], "127.0.0.1", "localhost", "::1")

	if sdkSpec.ExtraEnv["NERV_GLOBAL_FLAG"] != "from-global" ||
		sdkSpec.ExtraEnv["SDK_ONLY"] != "1" ||
		sdkSpec.ExtraEnv["HTTP_PROXY"] != "" ||
		sdkSpec.ExtraEnv["HTTPS_PROXY"] != "" ||
		sdkSpec.ExtraEnv["ALL_PROXY"] != "" ||
		sdkSpec.ExtraEnv["CODEX_ONLY"] != "" {
		t.Fatalf("sdk ExtraEnv 被其他驱动代理配置污染: %+v", sdkSpec.ExtraEnv)
	}

	// 2. 模拟严格按 NO_PROXY/no_proxy 路由的外部 CLI HTTP 客户端（如 reqwest/undici/curl），
	// 验证带 codex ExtraEnv 回连本地 MCP 端点直连成功且陷阱代理命中数为 0。
	strictEnvProxy := func(env map[string]string) func(*http.Request) (*url.URL, error) {
		proxyRaw := env["HTTP_PROXY"]
		noProxyEntries := append(splitCSVSet(env["NO_PROXY"]), splitCSVSet(env["no_proxy"])...)
		return func(req *http.Request) (*url.URL, error) {
			if proxyRaw == "" {
				return nil, nil
			}
			host := req.URL.Hostname()
			for _, np := range noProxyEntries {
				if strings.EqualFold(np, host) {
					return nil, nil
				}
			}
			return url.Parse(proxyRaw)
		}
	}

	codexHTTP := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{Proxy: strictEnvProxy(codexSpec.ExtraEnv)},
	}
	toolsReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, codexSpec.McpEndpointURL,
		strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	toolsReq.Header.Set("Content-Type", "application/json")
	toolsResp, err := codexHTTP.Do(toolsReq)
	if err != nil {
		t.Fatalf("带 NO_PROXY 回连本地 MCP 端点失败: %v", err)
	}
	bodyBytes, _ := io.ReadAll(toolsResp.Body)
	_ = toolsResp.Body.Close()
	if toolsResp.StatusCode != http.StatusOK || !strings.Contains(string(bodyBytes), "board_post") {
		t.Fatalf("回连本地 MCP 端点响应异常: status=%d body=%s", toolsResp.StatusCode, string(bodyBytes))
	}
	if got := trapHits.Load(); got != 0 {
		t.Fatalf("本地 MCP 回环请求违规走代理：陷阱代理命中 %d 次", got)
	}

	// 3. 对照校验：若剥离 NO_PROXY，相同代理选择器会命中陷阱代理（证明测试非空转）。
	noBypassEnv := map[string]string{"HTTP_PROXY": codexSpec.ExtraEnv["HTTP_PROXY"]}
	controlHTTP := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{Proxy: strictEnvProxy(noBypassEnv)},
	}
	ctrlReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, codexSpec.McpEndpointURL,
		strings.NewReader(`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`))
	ctrlReq.Header.Set("Content-Type", "application/json")
	ctrlResp, err := controlHTTP.Do(ctrlReq)
	if err == nil {
		_ = ctrlResp.Body.Close()
	}
	if trapHits.Load() != 1 {
		t.Fatalf("对照校验失败：缺少 NO_PROXY 时应命中陷阱代理 1 次，实际 %d 次", trapHits.Load())
	}
}

// ---------------- 场景 07：领路 Coordinator 跨节点在 Node B 拉起 Worker 并完成回板闭环 ----------------

func TestScenario07_LeadCoordinatorCrossNodeOrchestrationEndToEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	var (
		coordFrameText atomic.Value
		coordErr       atomic.Value
		spawnedWorkerB atomic.Value
	)

	// Node A：领路 Coordinator 收到带 [nerv.message ...] 上下文头的用户消息 -> 查 swarm_ctl(nodes) -> 在 Node B 拉起 Worker。
	drvA := newScenarioDriver("sdk", func(cbCtx context.Context, d *scenarioDriver, h spi.Handle, turnID spi.TurnID, frame *nervv1.DeliveryFrame, sp spi.SpawnSpec) {
		coordFrameText.Store(string(frame.GetPayload()))

		// 1. 调 Gatekeeper swarm_ctl(nodes) 核验 Node A 与 Node B 均在线 ACTIVE。
		code, nodesRes, raw, err := callMCPTool(cbCtx, nil, sp.McpEndpointURL, "swarm_ctl", map[string]any{
			"action": "nodes",
		})
		if err != nil || code != http.StatusOK {
			coordErr.Store(fmt.Sprintf("swarm_ctl(nodes) 失败: code=%d err=%v raw=%s", code, err, raw))
			d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED, "swarm_ctl nodes failed")
			return
		}
		rawNodes, _ := json.Marshal(nodesRes["nodes"])
		if !strings.Contains(string(rawNodes), "node-a") || !strings.Contains(string(rawNodes), "node-b") {
			coordErr.Store(fmt.Sprintf("swarm_ctl(nodes) 未同时返回 node-a 与 node-b: %s", string(rawNodes)))
			d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED, "nodes missing")
			return
		}

		// 2. 调 Gatekeeper swarm_ctl(add) 在 Node B 拉起 Worker 并附带初始任务简报。
		code, addRes, raw, err := callMCPTool(cbCtx, nil, sp.McpEndpointURL, "swarm_ctl", map[string]any{
			"action":  "add",
			"node_id": "node-b",
			"name":    "worker-on-b",
			"role":    "worker",
			"harness": "sdk",
			"brief":   "请在 Node B 执行跨机协同任务并汇报结论",
		})
		if err != nil || code != http.StatusOK {
			coordErr.Store(fmt.Sprintf("swarm_ctl(add) 失败: code=%d err=%v raw=%s", code, err, raw))
			d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED, "swarm_ctl add failed")
			return
		}
		if agID, _ := addRes["agent_id"].(string); agID != "" {
			spawnedWorkerB.Store(agID)
		}

		// 3. Coordinator 主动回板确认已分派。
		_, _, _, _ = callMCPTool(cbCtx, nil, sp.McpEndpointURL, "board_post", map[string]any{
			"selector": "main",
			"body":     "领路编排已在 node-b 拉起 worker-on-b 执行任务",
		})
		d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED, "")
	})

	// Node B：被跨节点拉起的 Worker 收到初始任务后产出正文回复并结束回合（自动回板至 Hub）。
	drvB := newScenarioDriver("sdk", func(_ context.Context, d *scenarioDriver, h spi.Handle, turnID spi.TurnID, frame *nervv1.DeliveryFrame, _ spi.SpawnSpec) {
		if strings.Contains(string(frame.GetPayload()), "跨机协同任务") {
			_ = d.EmitSurfaceChunk(h.InstanceID, turnID, "token_delta", []byte("Node B worker 已完成跨机协同任务并交付结果！"))
		} else {
			_ = d.EmitSurfaceChunk(h.InstanceID, turnID, "token_delta", []byte("Node B worker 已收到消息"))
		}
		d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED, "")
	})

	regA := shared.NewRegistry()
	if err := regA.Register("sdk", drvA); err != nil {
		t.Fatal(err)
	}
	regB := shared.NewRegistry()
	if err := regB.Register("sdk", drvB); err != nil {
		t.Fatal(err)
	}

	c := startScenarioCluster(t, ctx, scenarioClusterOpts{
		authID:       "hub-scen07",
		nodeADrivers: regA,
		nodeBDrivers: regB,
	})
	swarmID, scopeRef := c.createSwarm(ctx, "Scenario 07 Lead Coordinator CrossNode")
	coord := c.startAgent(ctx, swarmID, c.nodeAID, "sdk", "coordinator", "lead-coord")
	if coord.GetMcpRole() != nervv1.McpEndpointRole_MCP_ENDPOINT_ROLE_GATEKEEPER {
		t.Fatalf("coordinator 应具备 GATEKEEPER 角色，实际 %v", coord.GetMcpRole())
	}

	msgCh, _, stopTail := c.subscribeTailScope(ctx, scopeRef)
	defer stopTail()

	c.postMessage(ctx, scopeRef, "请检查节点并在 node-b 派发 worker 完成任务", coord.GetAgentId())

	// 等待 Node B Worker 回复实时抵达 Hub TailScope。
	var workerTailMsg *nervv1.BoardMessage
	dl := time.After(15 * time.Second)
	for workerTailMsg == nil {
		select {
		case m := <-msgCh:
			if strings.Contains(m.GetBody(), "Node B worker 已完成跨机协同任务并交付结果！") {
				workerTailMsg = m
			}
		case <-dl:
			if e := coordErr.Load(); e != nil {
				t.Fatalf("Coordinator 编排执行出错: %v", e)
			}
			t.Fatal("等待 Node B Worker 回复抵达 Hub TailScope 超时")
		}
	}
	if e := coordErr.Load(); e != nil {
		t.Fatalf("Coordinator 编排存在错误: %v", e)
	}

	// 1. 验证领路 Coordinator 入模帧包含结构化 [nerv.message ...] 上下文头。
	inText, _ := coordFrameText.Load().(string)
	if !strings.Contains(inText, "[nerv.message scope="+scopeRef) ||
		!strings.Contains(inText, "from=human:alice]") ||
		!strings.Contains(inText, "请检查节点并在 node-b 派发 worker 完成任务") {
		t.Fatalf("Coordinator 入模消息缺少结构化上下文头: %q", inText)
	}

	// 2. 验证 Node B Worker 确由 Hub 权威流记录且归属 node-b。
	workerID, _ := spawnedWorkerB.Load().(string)
	if workerID == "" || workerTailMsg.GetFrom() != workerID {
		t.Fatalf("Node B Worker 回复发送者不符: tailFrom=%q spawned=%q", workerTailMsg.GetFrom(), workerID)
	}
	c.waitUntil("Hub 权威流与 ListAgents 同时可见 Node B Worker 与其回复", 5*time.Second, func() bool {
		hasAgent := false
		for _, a := range c.listAgents(ctx, swarmID) {
			if a.GetAgentId() == workerID && a.GetNodeId() == c.nodeBID {
				hasAgent = true
			}
		}
		if !hasAgent {
			return false
		}
		for _, m := range c.readMessages(ctx, scopeRef) {
			if m.GetFrom() == workerID && strings.Contains(m.GetBody(), "Node B worker 已完成跨机协同任务并交付结果！") {
				return true
			}
		}
		return false
	})
}

// ---------------- 场景 08：真实 nervd holder + 节点重启接管活 holder + 持久 MCP 端口与令牌 + 急停零孤儿 ----------------

func TestScenario08_NodeRestartReattachLiveHolderAndPersistentMCP(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	// 1. 编译真实 nervd 单二进制供独立 OS 保活 nerv-holder 与 sdk-worker 子进程使用。
	nervdBin := filepath.Join(t.TempDir(), "nervd")
	buildCmd := exec.CommandContext(ctx, "go", "build", "-o", nervdBin, "../../cmd/nervd")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("编译真实 nervd 二进制失败: %v\n%s", err, string(out))
	}
	t.Setenv("NERV_HOLDER_BINARY", nervdBin)

	dataDirA := t.TempDir()
	regB := shared.NewRegistry()
	if err := regB.Register("sdk", newScenarioDriver("sdk", nil)); err != nil {
		t.Fatal(err)
	}

	// Node A 使用默认真实驱动注册表（customDrivers=nil），自动挂载真实 sdk 驱动 + nervd holder；
	// MCPListenAddr 为默认随机端口 127.0.0.1:0，用于验证 <data-dir>/mcp-listen.addr 跨重启端口复用。
	c := startScenarioCluster(t, ctx, scenarioClusterOpts{
		authID:       "hub-scen08",
		nodeADrivers: nil,
		nodeBDrivers: regB,
		nodeADataDir: dataDirA,
		nodeAMCPAddr: "127.0.0.1:0",
	})

	swarmID, scopeRef := c.createSwarm(ctx, "Scenario 08 Restart Reattach & Persistent MCP")
	agLive := c.startAgent(ctx, swarmID, c.nodeAID, "sdk", "worker", "sdk-live")
	agGone := c.startAgent(ctx, swarmID, c.nodeAID, "sdk", "worker", "sdk-gone")
	agMetaMissing := c.startAgent(ctx, swarmID, c.nodeAID, "sdk", "worker", "sdk-meta-missing")

	livePID, liveHolderPID := findProcessAndParentByEnv(t, "NERV_INSTANCE_ID="+agLive.GetInstanceId())
	gonePID, goneHolderPID := findProcessAndParentByEnv(t, "NERV_INSTANCE_ID="+agGone.GetInstanceId())
	metaPID, metaHolderPID := findProcessAndParentByEnv(t, "NERV_INSTANCE_ID="+agMetaMissing.GetInstanceId())
	t.Cleanup(func() {
		for _, pid := range []int{livePID, liveHolderPID, gonePID, goneHolderPID, metaPID, metaHolderPID} {
			if pid > 0 {
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		}
	})

	// 校验重启前已落盘 mcp-listen.addr 与 0600 权限的 mcp-tokens.json。
	origMCPURL := c.nodeA.MCPURL
	addrFile := filepath.Join(dataDirA, "mcp-listen.addr")
	addrBytes, err := os.ReadFile(addrFile)
	if err != nil || "http://"+strings.TrimSpace(string(addrBytes)) != origMCPURL {
		t.Fatalf("mcp-listen.addr 未正确持久化监听地址: orig=%q file=%q err=%v", origMCPURL, string(addrBytes), err)
	}
	tokenFile := filepath.Join(dataDirA, "mcp-tokens.json")
	tokenInfo, err := os.Stat(tokenFile)
	if err != nil {
		t.Fatalf("mcp-tokens.json 未持久化: %v", err)
	}
	if perm := tokenInfo.Mode().Perm(); perm != 0o600 {
		t.Fatalf("mcp-tokens.json 权限必须为 0600，实际 %o", perm)
	}
	liveTokenURL := readPersistedAgentMCPURL(t, origMCPURL, tokenFile, agLive.GetAgentId())

	// 2. 重启前跑完第 1 轮对话，核验真实 nervd sdk-worker 经 holder 正常回复并推进 LastDriverOffset。
	c.postMessage(ctx, scopeRef, "ping-before-restart", agLive.GetAgentId())
	c.waitUntil("重启前第 1 轮回复可见且回归 WAITING", 15*time.Second, func() bool {
		hasReply := false
		for _, m := range c.readMessages(ctx, scopeRef) {
			if m.GetFrom() == agLive.GetAgentId() && strings.Contains(m.GetBody(), "ping-before-restart") {
				hasReply = true
			}
		}
		if !hasReply {
			return false
		}
		rec, gErr := c.nodeA.Runtime.Runner.GetAgent(ctx, agLive.GetAgentId())
		return gErr == nil && rec.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WAITING && !rec.Agent.GetTurnOpen()
	})

	// 3. 关闭 Node A（模拟 nervd-node 进程重启）：存活 holder 与子进程必须保持独立运行；
	// 同时外部强杀 agGone 的 holder + 子进程，验证重启后能诚实识别失效 holder。
	if err := c.nodeA.Close(ctx); err != nil {
		t.Fatalf("关闭旧 Node A 失败: %v", err)
	}
	c.nodeA = nil

	if !isPIDAlive(livePID) || !isPIDAlive(liveHolderPID) {
		t.Fatalf("关闭 Node A 后独立 holder 与受管子进程应保持存活: child=%d(%v) holder=%d(%v)",
			livePID, isPIDAlive(livePID), liveHolderPID, isPIDAlive(liveHolderPID))
	}
	if !isPIDAlive(metaPID) || !isPIDAlive(metaHolderPID) {
		t.Fatalf("关闭 Node A 后 agMetaMissing 独立 holder 与子进程应保持存活: child=%d(%v) holder=%d(%v)",
			metaPID, isPIDAlive(metaPID), metaHolderPID, isPIDAlive(metaHolderPID))
	}
	// 故意删除 agMetaMissing 的 reattach-meta 文件（同时保持真实 holder 与子进程存活），
	// 验证节点重启放弃接管时能主动回收整个进程树零泄漏，并落精确 blocked_reason=reattach_meta_missing。
	metaFile := filepath.Join(dataDirA, "drivers", "sdk", fmt.Sprintf("reattach-%s-1.json", agMetaMissing.GetInstanceId()))
	if err := os.Remove(metaFile); err != nil {
		t.Fatalf("删除 agMetaMissing reattach-meta (%s) 失败: %v", metaFile, err)
	}

	_ = syscall.Kill(gonePID, syscall.SIGKILL)
	_ = syscall.Kill(goneHolderPID, syscall.SIGKILL)
	c.waitUntil("agGone 进程彻底退出", 5*time.Second, func() bool {
		return !isPIDAlive(gonePID) && !isPIDAlive(goneHolderPID)
	})

	// 4. 使用相同 dataDirA 与默认 127.0.0.1:0 重启 Node A（全新空驱动实例，零内存会话缓存）。
	nodeA2, err := StartNode(ctx, CommonFlags{
		DataDir:              dataDirA,
		ListenAddr:           "127.0.0.1:0",
		MCPListenAddr:        "127.0.0.1:0",
		NATSAddr:             "127.0.0.1:0",
		HubNATSURL:           c.hub.LeafURL,
		AuthorityID:          c.authorityID,
		NodeID:               c.nodeAID,
		OwnerID:              c.ownerID,
		LocalTrustOnly:       true,
		TrustIdentityHeaders: true,
		BeaconInterval:       50 * time.Millisecond,
	}, nil)
	if err != nil {
		t.Fatalf("重启 Node A 失败: %v", err)
	}
	c.nodeA = nodeA2

	// 4a. 持久 MCP 监听端口必须与重启前完全一致。
	if nodeA2.MCPURL != origMCPURL {
		t.Fatalf("同 data-dir 重启未复用原 MCP 监听端口: got=%q want=%q", nodeA2.MCPURL, origMCPURL)
	}

	// 4b. 已失联的 agGone 必须诚实落 DEAD(holder_gone_after_restart) 且同步至 Hub KV，绝不残留半活幽灵。
	c.waitUntil("agGone 诚实落 DEAD(holder_gone_after_restart) 并同步至 Hub KV", 10*time.Second, func() bool {
		for _, a := range c.listAgents(ctx, swarmID) {
			if a.GetAgentId() == agGone.GetAgentId() {
				return a.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD &&
					a.GetBlockedReason() == "holder_gone_after_restart"
			}
		}
		return false
	})

	// 4b-2. 活 holder 但缺失 reattach-meta 的 agMetaMissing：必须主动回收旧进程树（真实 PID 退出零泄漏）
	// 并准确标记 DEAD(reattach_meta_missing) 同步至 Hub KV。
	c.waitUntil("agMetaMissing 缺失 reattach-meta 时旧子进程与 holder 必须彻底退出零孤儿", 8*time.Second, func() bool {
		return !isPIDAlive(metaPID) && !isPIDAlive(metaHolderPID)
	})
	c.waitUntil("agMetaMissing 诚实落 DEAD(reattach_meta_missing) 并同步至 Hub KV", 10*time.Second, func() bool {
		for _, a := range c.listAgents(ctx, swarmID) {
			if a.GetAgentId() == agMetaMissing.GetAgentId() {
				return a.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD &&
					a.GetBlockedReason() == "reattach_meta_missing"
			}
		}
		return false
	})

	// 4c. 活 holder 的 agLive 重附着成功，保持 WAITING 状态。
	liveRec, err := nodeA2.Runtime.Runner.GetAgent(ctx, agLive.GetAgentId())
	if err != nil || liveRec.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING {
		t.Fatalf("重启后 agLive 应成功 Reattach 并保持 WAITING，实际 rec=%+v err=%v", liveRec, err)
	}

	// 等待 Node A2 重新上线并接通 Hub 投递总线。
	msgCh, _, stopTail := c.subscribeTailScope(ctx, scopeRef)
	defer stopTail()
	time.Sleep(250 * time.Millisecond)

	// 4d. 对已 DEAD 的 agMetaMissing 执行 RespawnFromHandoff：跳过 Kill 并顺利换代至 run_epoch=2 且清空旧 blocked_reason！
	respawnMetaResp, err := c.swarmCli.ControlAgent(ctx, withIdentity(connect.NewRequest(&nervv1.ControlAgentRequest{
		OpKey:   c.nextOpKey(c.authorityID+"/agent/"+agMetaMissing.GetAgentId(), "respawn-s08-meta"),
		AgentId: agMetaMissing.GetAgentId(),
		Action:  nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RESPAWN_FROM_HANDOFF,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil || respawnMetaResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("对已 DEAD 的 agMetaMissing 执行 RespawnFromHandoff 应顺利换代，实际 resp=%+v err=%v", respawnMetaResp, err)
	}
	respawnedMetaAg := respawnMetaResp.Msg.GetAgent()
	if respawnedMetaAg.GetRunEpoch() != 2 ||
		respawnedMetaAg.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING ||
		respawnedMetaAg.GetBlockedReason() != "" {
		t.Fatalf("agMetaMissing 换代后应为 run_epoch=2 WAITING 且清空 blocked_reason，实际: %+v", respawnedMetaAg)
	}
	respawnedPID, respawnedHolderPID := findProcessAndParentByEnv(t, "NERV_INSTANCE_ID="+respawnedMetaAg.GetInstanceId())
	t.Cleanup(func() {
		for _, pid := range []int{respawnedPID, respawnedHolderPID} {
			if pid > 0 {
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		}
	})
	// 验证换代后的新实例能正常收发消息（首轮含 role card + handoff 上下文），随后 Kill 清理。
	c.postMessage(ctx, scopeRef, "hello-respawned-meta", agMetaMissing.GetAgentId())
	c.waitUntil("换代后的 agMetaMissing(epoch=2) 正常回复消息", 15*time.Second, func() bool {
		for _, m := range c.readMessages(ctx, scopeRef) {
			if m.GetFrom() == agMetaMissing.GetAgentId() && strings.Contains(m.GetBody(), "hello-respawned-meta") {
				return true
			}
		}
		return false
	})
	if killResp, kErr := c.swarmCli.ControlAgent(ctx, withIdentity(connect.NewRequest(&nervv1.ControlAgentRequest{
		OpKey:   c.nextOpKey(c.authorityID+"/agent/"+agMetaMissing.GetAgentId(), "kill-s08-meta-ep2"),
		AgentId: agMetaMissing.GetAgentId(),
		Action:  nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL,
	}), c.authorityID, c.subjectID, c.ownerID)); kErr != nil || killResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("清理 agMetaMissing(epoch=2) 失败: resp=%+v err=%v", killResp, kErr)
	}
	c.waitUntil("agMetaMissing(epoch=2) Kill 后进程彻底退出", 8*time.Second, func() bool {
		return !isPIDAlive(respawnedPID) && !isPIDAlive(respawnedHolderPID)
	})

	// 5. 重启后续投第 2 轮：令重启前已存活的 sdk-worker 直接调其原 McpEndpointURL 执行 board_post！
	// 这条路径同时验证：重附着后的 SubmitTurn、原端口 + 持久化能力令牌的 MCP 可用性、重启后的事实流泵与防重复回板。
	mcpCallPayload, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "board_post",
			"arguments": map[string]any{
				"scope_ref": scopeRef,
				"selector":  "main",
				"body":      "post-restart-mcp-tool-ok",
			},
		},
	})
	c.postMessage(ctx, scopeRef, "mcp_call:"+string(mcpCallPayload), agLive.GetAgentId())

	var sawMCPPost bool
	dl := time.After(15 * time.Second)
	for !sawMCPPost {
		select {
		case m := <-msgCh:
			if m.GetFrom() == agLive.GetAgentId() && m.GetBody() == "post-restart-mcp-tool-ok" {
				sawMCPPost = true
			}
		case <-dl:
			t.Fatal("重启后存活 sdk-worker 调原 MCP 能力路径执行 board_post 超时未抵达 Hub")
		}
	}

	// 等待第 2 轮收敛回归 WAITING 后，再续投第 3 轮普通纯文本对话（验证跨重启 turnID 零碰撞 + 自动回板）。
	c.waitUntil("第 2 轮结束回归 WAITING", 10*time.Second, func() bool {
		rec, gErr := nodeA2.Runtime.Runner.GetAgent(ctx, agLive.GetAgentId())
		return gErr == nil && rec.Agent.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_WAITING && !rec.Agent.GetTurnOpen()
	})
	c.postMessage(ctx, scopeRef, "followup-after-restart", agLive.GetAgentId())
	c.waitUntil("第 3 轮普通对话自动回板可见", 10*time.Second, func() bool {
		for _, m := range c.readMessages(ctx, scopeRef) {
			if m.GetFrom() == agLive.GetAgentId() && strings.Contains(m.GetBody(), "ok:followup-after-restart") {
				return true
			}
		}
		return false
	})

	// 6. 经 Hub 对重附着后的 agLive 发起 EmergencyStop：必须彻底刹停真实进程树（子进程与 holder 均零孤儿），并吊销 MCP 令牌！
	stopResp, err := c.swarmCli.EmergencyStop(ctx, withIdentity(connect.NewRequest(&nervv1.EmergencyStopRequest{
		OpKey:   c.nextOpKey(c.authorityID+"/stop", "stop-s08-live"),
		AgentId: agLive.GetAgentId(),
		Reason:  "scenario 08 post-restart emergency stop",
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("重启后 EmergencyStop 失败: %v", err)
	}
	if stopResp.Msg.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_STOP_REQUESTED &&
		stopResp.Msg.GetOverallPhase() != nervv1.StopPhase_STOP_PHASE_STOPPED {
		t.Fatalf("重启后 Hub EmergencyStop 应返回 STOP_REQUESTED 或 STOPPED，实际 %v (targets=%+v)",
			stopResp.Msg.GetOverallPhase(), stopResp.Msg.GetTargets())
	}

	c.waitUntil("EmergencyStop 后受管子进程与 holder 彻底退出零孤儿", 8*time.Second, func() bool {
		return !isPIDAlive(livePID) && !isPIDAlive(liveHolderPID)
	})
	c.waitUntil("Hub KV 实时反映 agLive DEAD/stop_locked", 8*time.Second, func() bool {
		for _, a := range c.listAgents(ctx, swarmID) {
			if a.GetAgentId() == agLive.GetAgentId() {
				return a.GetRuntimeState() == nervv1.RuntimeState_RUNTIME_STATE_DEAD &&
					a.GetBlockedReason() == "stop_locked" &&
					a.GetStopEpoch() >= 1
			}
		}
		return false
	})

	// 7. 校验 agLive 已被吊销：旧能力路径必须返回 401 Unauthorized。
	c.waitUntil("急停后旧 MCP 能力令牌已吊销并返回 401", 5*time.Second, func() bool {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, liveTokenURL,
			strings.NewReader(`{"jsonrpc":"2.0","id":9,"method":"tools/list"}`))
		req.Header.Set("Content-Type", "application/json")
		resp, doErr := c.httpCli.Do(req)
		if doErr != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusUnauthorized
	})
}

// ---------------- 场景 09：RespawnFromHandoff 回执强校验 + Swarm/Project 标题与真实概览状态 ----------------

type rejectCloseScenarioDriver struct {
	*scenarioDriver
	rejectClose atomic.Bool
}

func (d *rejectCloseScenarioDriver) Close(ctx context.Context, h spi.Handle, key *nervv1.OpKey, mode spi.CloseMode) (*nervv1.OpResult, error) {
	if d.rejectClose.Load() {
		return shared.NewRejectedResult(key, nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "模拟驱动关闭返回 REJECTED(NOT_FOUND)"), nil
	}
	return d.scenarioDriver.Close(ctx, h, key, mode)
}

func TestScenario09_RespawnReceiptGuardAndSwarmProjectTitle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	drvA := &rejectCloseScenarioDriver{scenarioDriver: newScenarioDriver("sdk", nil)}
	regA := shared.NewRegistry()
	if err := regA.Register("sdk", drvA); err != nil {
		t.Fatal(err)
	}
	regB := shared.NewRegistry()
	if err := regB.Register("sdk", newScenarioDriver("sdk", nil)); err != nil {
		t.Fatal(err)
	}

	c := startScenarioCluster(t, ctx, scenarioClusterOpts{
		authID:       "hub-scen09",
		nodeADrivers: regA,
		nodeBDrivers: regB,
	})

	// 1. 创建命名 Project 并以空 initial_brief_title 启动 Swarm：后端必须自动回填 Project.Name，绝不留空导致前端回落 swarm_xxxx。
	projResp, err := c.swarmCli.CreateProject(ctx, withIdentity(connect.NewRequest(&nervv1.CreateProjectRequest{
		OpKey: c.nextOpKey(c.authorityID+"/projects", "create-proj-s09"),
		Name:  "GDM-R",
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("CreateProject 失败: %v", err)
	}
	projID := projResp.Msg.GetProject().GetProjectId()
	swResp, err := c.swarmCli.StartSwarm(ctx, withIdentity(connect.NewRequest(&nervv1.StartSwarmRequest{
		OpKey:             c.nextOpKey(c.authorityID+"/swarm/init", "start-swarm-s09"),
		ProjectId:         projID,
		InitialBriefTitle: "",
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("StartSwarm 失败: %v", err)
	}
	swarmID := swResp.Msg.GetSwarm().GetSwarmId()
	if gotTitle := swResp.Msg.GetSwarm().GetBrief().GetTitle(); gotTitle != "GDM-R" {
		t.Fatalf("StartSwarm 空标题应自动回填 Project.Name(GDM-R)，实际: %q", gotTitle)
	}

	// 模拟历史 KV 中已存在 brief.Title 为空的旧 Swarm，验证 ListSwarms 与 GetSwarmSnapshot 自动回填 Project.Name。
	legacySwarm := proto.Clone(swResp.Msg.GetSwarm()).(*nervv1.Swarm)
	legacySwarm.Brief.Title = ""
	if err := c.hub.backend.putProtoKV(ctx, kvBucketSwarms, swarmID, legacySwarm); err != nil {
		t.Fatalf("写入空标题历史 Swarm 失败: %v", err)
	}
	listSwResp, err := c.swarmCli.ListSwarms(ctx, withIdentity(connect.NewRequest(&nervv1.ListSwarmsRequest{}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("ListSwarms 失败: %v", err)
	}
	var foundSwarm *nervv1.Swarm
	for _, s := range listSwResp.Msg.GetSwarms() {
		if s.GetSwarmId() == swarmID {
			foundSwarm = s
		}
	}
	if foundSwarm == nil || foundSwarm.GetBrief().GetTitle() != "GDM-R" {
		t.Fatalf("ListSwarms 应对空标题 Swarm 回填关联 Project.Name(GDM-R)，实际: %+v", foundSwarm)
	}
	snapResp, err := c.swarmCli.GetSwarmSnapshot(ctx, withIdentity(connect.NewRequest(&nervv1.GetSwarmSnapshotRequest{
		SwarmId: swarmID,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil || snapResp.Msg.GetSwarm().GetBrief().GetTitle() != "GDM-R" {
		t.Fatalf("GetSwarmSnapshot 应对空标题 Swarm 回填 Project.Name(GDM-R)，实际 resp=%+v err=%v", snapResp, err)
	}

	// 2. 启动非 DEAD Agent，验证 GetMeshOverview 反映真实 waiting 计数；
	// 注入 Close 返回 REJECTED 时 RespawnFromHandoff 必须硬拒收，绝不吞掉 REJECTED 或覆盖旧代。
	ag := c.startAgent(ctx, swarmID, c.nodeAID, "sdk", "worker", "worker-respawn-guard")
	ov1, err := c.swarmCli.GetMeshOverview(ctx, withIdentity(connect.NewRequest(&nervv1.GetMeshOverviewRequest{}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("GetMeshOverview 失败: %v", err)
	}
	var sum1 *nervv1.SwarmSummary
	for _, s := range ov1.Msg.GetSwarms() {
		if s.GetSwarmId() == swarmID {
			sum1 = s
		}
	}
	if sum1 == nil || sum1.GetWaitingAgents() != 1 || sum1.GetStatusBadge() != "waiting" {
		t.Fatalf("GetMeshOverview 应反映真实 waiting=1 / status=waiting，实际: %+v", sum1)
	}

	drvA.rejectClose.Store(true)
	if _, rErr := c.swarmCli.ControlAgent(ctx, withIdentity(connect.NewRequest(&nervv1.ControlAgentRequest{
		OpKey:   c.nextOpKey(c.authorityID+"/agent/"+ag.GetAgentId(), "respawn-s09-rej"),
		AgentId: ag.GetAgentId(),
		Action:  nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RESPAWN_FROM_HANDOFF,
	}), c.authorityID, c.subjectID, c.ownerID)); rErr == nil {
		t.Fatal("非 DEAD 实例 Kill 返回 REJECTED 时，RespawnFromHandoff 必须硬拒收报错")
	}
	recAfterRej, err := c.nodeA.Runtime.Runner.GetAgent(ctx, ag.GetAgentId())
	if err != nil || recAfterRej.Agent.GetRunEpoch() != 1 || recAfterRej.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING {
		t.Fatalf("被拒后旧实例应保持 run_epoch=1 WAITING，实际 rec=%+v err=%v", recAfterRej, err)
	}

	// 3. 正常 Kill 至 DEAD 后，即使驱动对重复 Close 仍返回 REJECTED，DEAD 实例 RespawnFromHandoff 必须跳过 Kill 顺利换代！
	drvA.rejectClose.Store(false)
	if kResp, kErr := c.swarmCli.ControlAgent(ctx, withIdentity(connect.NewRequest(&nervv1.ControlAgentRequest{
		OpKey:   c.nextOpKey(c.authorityID+"/agent/"+ag.GetAgentId(), "kill-s09-dead"),
		AgentId: ag.GetAgentId(),
		Action:  nervv1.AgentControlAction_AGENT_CONTROL_ACTION_KILL,
	}), c.authorityID, c.subjectID, c.ownerID)); kErr != nil || kResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("Kill 至 DEAD 失败: resp=%+v err=%v", kResp, kErr)
	}

	drvA.rejectClose.Store(true)
	okResp, err := c.swarmCli.ControlAgent(ctx, withIdentity(connect.NewRequest(&nervv1.ControlAgentRequest{
		OpKey:   c.nextOpKey(c.authorityID+"/agent/"+ag.GetAgentId(), "respawn-s09-dead-ok"),
		AgentId: ag.GetAgentId(),
		Action:  nervv1.AgentControlAction_AGENT_CONTROL_ACTION_RESPAWN_FROM_HANDOFF,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil || okResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("已 DEAD 实例 RespawnFromHandoff 应顺利换代，实际 resp=%+v err=%v", okResp, err)
	}
	if okResp.Msg.GetAgent().GetRunEpoch() != 2 || okResp.Msg.GetAgent().GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING {
		t.Fatalf("换代后应为 run_epoch=2 WAITING，实际: %+v", okResp.Msg.GetAgent())
	}

	// 4. Swarm 级 EmergencyStop 后，GetMeshOverview 必须诚实返回 status_badge == "stopped"（绝不伪报 green）。
	drvA.rejectClose.Store(false)
	if _, err := c.swarmCli.EmergencyStop(ctx, withIdentity(connect.NewRequest(&nervv1.EmergencyStopRequest{
		OpKey:   c.nextOpKey(c.authorityID+"/stop", "stop-s09-swarm"),
		SwarmId: swarmID,
		Reason:  "scenario 09 swarm stop badge check",
	}), c.authorityID, c.subjectID, c.ownerID)); err != nil {
		t.Fatalf("Swarm EmergencyStop 失败: %v", err)
	}
	ov2, err := c.swarmCli.GetMeshOverview(ctx, withIdentity(connect.NewRequest(&nervv1.GetMeshOverviewRequest{}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("急停后 GetMeshOverview 失败: %v", err)
	}
	var sum2 *nervv1.SwarmSummary
	for _, s := range ov2.Msg.GetSwarms() {
		if s.GetSwarmId() == swarmID {
			sum2 = s
		}
	}
	if sum2 == nil || sum2.GetStatusBadge() != "stopped" {
		t.Fatalf("Swarm 级急停后 GetMeshOverview 应返回 status_badge=stopped，实际: %+v", sum2)
	}
}

// ---------------- 场景 10：主对话频道归属回归（board_post 无 selector / 自动回板 / 自定义频道隔离） ----------------

func TestScenario10_MainChatVisibilityForBoardPostAndAutoReply(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	var mcpErr atomic.Value
	drvA := newScenarioDriver("sdk", func(cbCtx context.Context, d *scenarioDriver, h spi.Handle, turnID spi.TurnID, frame *nervv1.DeliveryFrame, sp spi.SpawnSpec) {
		payload := string(frame.GetPayload())
		switch {
		case strings.Contains(payload, "MAIN_BOARD_POST"):
			// 刻意不传 selector，验证默认沿用活跃回合触发频道 "main"。
			code, _, raw, err := callMCPTool(cbCtx, nil, sp.McpEndpointURL, "board_post", map[string]any{
				"body": "主对话 board_post 无 selector 回复",
			})
			if err != nil || code != http.StatusOK {
				mcpErr.Store(fmt.Sprintf("main board_post 失败: code=%d err=%v raw=%s", code, err, raw))
			}
			d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED, "")

		case strings.Contains(payload, "MAIN_AUTO_REPLY"):
			_ = d.EmitSurfaceChunk(h.InstanceID, turnID, "token_delta", []byte("主对话纯文本自动回板回复"))
			d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED, "")

		case strings.Contains(payload, "ARCH_BOARD_POST"):
			// 在自定义频道 arch 触发时同样不传 selector，验证自动归属 arch 而不窜去 main。
			code, _, raw, err := callMCPTool(cbCtx, nil, sp.McpEndpointURL, "board_post", map[string]any{
				"body": "架构频道 board_post 无 selector 回复",
			})
			if err != nil || code != http.StatusOK {
				mcpErr.Store(fmt.Sprintf("arch board_post 失败: code=%d err=%v raw=%s", code, err, raw))
			}
			d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED, "")

		case strings.Contains(payload, "ARCH_AUTO_REPLY"):
			_ = d.EmitSurfaceChunk(h.InstanceID, turnID, "token_delta", []byte("架构频道纯文本自动回板回复"))
			d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED, "")
		}
	})
	regA := shared.NewRegistry()
	if err := regA.Register("sdk", drvA); err != nil {
		t.Fatal(err)
	}
	regB := shared.NewRegistry()
	if err := regB.Register("sdk", newScenarioDriver("sdk", nil)); err != nil {
		t.Fatal(err)
	}

	c := startScenarioCluster(t, ctx, scenarioClusterOpts{
		authID:       "hub-scen10",
		nodeADrivers: regA,
		nodeBDrivers: regB,
	})
	swarmID, scopeRef := c.createSwarm(ctx, "Scenario 10 Main Chat Channel Visibility")
	ag := c.startAgent(ctx, swarmID, c.nodeAID, "sdk", "worker", "worker-ch10")
	agentID := ag.GetAgentId()

	mainTailCh, _, stopMainTail := c.subscribeTailScopeInChannel(ctx, scopeRef, "main")
	defer stopMainTail()
	archTailCh, _, stopArchTail := c.subscribeTailScopeInChannel(ctx, scopeRef, "arch")
	defer stopArchTail()

	waitTailReply := func(ch <-chan *nervv1.BoardMessage, wantBody, wantChannel string) *nervv1.BoardMessage {
		t.Helper()
		dl := time.After(8 * time.Second)
		for {
			select {
			case m := <-ch:
				if m.GetFrom() == agentID && m.GetBody() == wantBody {
					if m.GetChannel() != wantChannel {
						t.Fatalf("TailScope(%s) 收到消息频道不符: got=%q want=%q body=%q", wantChannel, m.GetChannel(), wantChannel, wantBody)
					}
					return m
				}
			case <-dl:
				t.Fatalf("TailScope(%s) 超时未收到预期回复 %q", wantChannel, wantBody)
			}
		}
	}

	waitAgentWaiting := func(prevClosedTurn string) string {
		t.Helper()
		var closedTurn string
		c.waitUntil("Agent 完成当前回合回归 WAITING", 8*time.Second, func() bool {
			rec, err := c.nodeA.Runtime.Runner.GetAgent(ctx, agentID)
			if err != nil || rec.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING || rec.Agent.GetTurnOpen() {
				return false
			}
			if rec.LastClosedTurnID == "" || rec.LastClosedTurnID == prevClosedTurn {
				return false
			}
			closedTurn = rec.LastClosedTurnID
			return true
		})
		return closedTurn
	}

	// ① 主对话 channel="main"：Agent 调 board_post（不传 selector）必须出现在 TailScope("main") 与 ReadMessages("main")。
	c.postMessageInChannel(ctx, scopeRef, "main", "MAIN_BOARD_POST 请回复主对话", agentID)
	waitTailReply(mainTailCh, "主对话 board_post 无 selector 回复", "main")
	lastTurn := waitAgentWaiting("")
	c.waitUntil("ReadMessages(main) 可见 board_post 回复", 5*time.Second, func() bool {
		for _, m := range c.readMessagesInChannel(ctx, scopeRef, "main") {
			if m.GetFrom() == agentID && m.GetBody() == "主对话 board_post 无 selector 回复" && m.GetChannel() == "main" {
				return true
			}
		}
		return false
	})

	// ② 主对话 channel="main"：Agent 纯文本自动回板必须出现在 TailScope("main") 与 ReadMessages("main")。
	c.postMessageInChannel(ctx, scopeRef, "main", "MAIN_AUTO_REPLY 请纯文本回复", agentID)
	waitTailReply(mainTailCh, "主对话纯文本自动回板回复", "main")
	lastTurn = waitAgentWaiting(lastTurn)
	c.waitUntil("ReadMessages(main) 可见自动回板回复", 5*time.Second, func() bool {
		for _, m := range c.readMessagesInChannel(ctx, scopeRef, "main") {
			if m.GetFrom() == agentID && m.GetBody() == "主对话纯文本自动回板回复" && m.GetChannel() == "main" {
				return true
			}
		}
		return false
	})

	// ③ 自定义频道 channel="arch"：Agent 不传 selector 的 board_post 与自动回板均自动归属 "arch"，严禁窜去 "main"！
	c.postMessageInChannel(ctx, scopeRef, "arch", "ARCH_BOARD_POST 讨论架构方案", agentID)
	waitTailReply(archTailCh, "架构频道 board_post 无 selector 回复", "arch")
	lastTurn = waitAgentWaiting(lastTurn)

	c.postMessageInChannel(ctx, scopeRef, "arch", "ARCH_AUTO_REPLY 补充架构细节", agentID)
	waitTailReply(archTailCh, "架构频道纯文本自动回板回复", "arch")
	_ = waitAgentWaiting(lastTurn)

	if v := mcpErr.Load(); v != nil {
		t.Fatalf("MCP 调用异常: %v", v)
	}

	// 验证 ReadMessages("arch") 仅包含 arch 频道消息且两条回复均归属 "arch"。
	archMsgs := c.readMessagesInChannel(ctx, scopeRef, "arch")
	var hasArchPost, hasArchAuto bool
	for _, m := range archMsgs {
		if m.GetChannel() != "arch" {
			t.Fatalf("ReadMessages(arch) 混入非 arch 频道消息: ch=%q body=%q", m.GetChannel(), m.GetBody())
		}
		if m.GetFrom() == agentID && m.GetBody() == "架构频道 board_post 无 selector 回复" {
			hasArchPost = true
		}
		if m.GetFrom() == agentID && m.GetBody() == "架构频道纯文本自动回板回复" {
			hasArchAuto = true
		}
	}
	if !hasArchPost || !hasArchAuto {
		t.Fatalf("ReadMessages(arch) 缺少预期回复: hasArchPost=%v hasArchAuto=%v msgs=%+v", hasArchPost, hasArchAuto, archMsgs)
	}

	// 验证 ReadMessages("main") 绝不混入任何 arch 频道消息，且完整包含 2 条主对话回复。
	mainMsgs := c.readMessagesInChannel(ctx, scopeRef, "main")
	var hasMainPost, hasMainAuto bool
	for _, m := range mainMsgs {
		if m.GetChannel() == "arch" || strings.Contains(m.GetBody(), "架构频道") {
			t.Fatalf("ReadMessages(main) 违规混入 arch 频道消息: ch=%q body=%q", m.GetChannel(), m.GetBody())
		}
		if m.GetFrom() == agentID && m.GetBody() == "主对话 board_post 无 selector 回复" {
			hasMainPost = true
		}
		if m.GetFrom() == agentID && m.GetBody() == "主对话纯文本自动回板回复" {
			hasMainAuto = true
		}
	}
	if !hasMainPost || !hasMainAuto {
		t.Fatalf("ReadMessages(main) 缺少预期回复: hasMainPost=%v hasMainAuto=%v", hasMainPost, hasMainAuto)
	}

	// 验证 TailScope("main") 与 TailScope("arch") 彼此零串台。
	time.Sleep(150 * time.Millisecond)
drainMain:
	for {
		select {
		case m := <-mainTailCh:
			if m.GetChannel() == "arch" || strings.Contains(m.GetBody(), "架构频道") {
				t.Fatalf("TailScope(main) 违规收到 arch 频道消息: ch=%q body=%q", m.GetChannel(), m.GetBody())
			}
		default:
			break drainMain
		}
	}
drainArch:
	for {
		select {
		case m := <-archTailCh:
			if m.GetChannel() == "main" || strings.Contains(m.GetBody(), "主对话") {
				t.Fatalf("TailScope(arch) 违规收到 main 频道消息: ch=%q body=%q", m.GetChannel(), m.GetBody())
			}
		default:
			break drainArch
		}
	}
}

// ---------------- Scenario 08 进程与持久化令牌辅助函数 ----------------

func readPersistedAgentMCPURL(t *testing.T, baseURL, tokenFile, agentID string) string {
	t.Helper()
	raw, err := os.ReadFile(tokenFile)
	if err != nil {
		t.Fatalf("读取 %s 失败: %v", tokenFile, err)
	}
	var stored persistedMCPTokens
	if err := json.Unmarshal(raw, &stored); err != nil {
		t.Fatalf("解析 %s 失败: %v", tokenFile, err)
	}
	for tok, b := range stored.Tokens {
		if b.AgentID == agentID {
			return strings.TrimRight(baseURL, "/") + "/a/" + tok + "/mcp/v1/worker"
		}
	}
	t.Fatalf("mcp-tokens.json 中未找到 agent=%s 的持久化令牌: %s", agentID, string(raw))
	return ""
}

func findProcessAndParentByEnv(t *testing.T, needle string) (childPID, parentPID int) {
	t.Helper()
	needleBytes := []byte(needle)
	dl := time.Now().Add(5 * time.Second)
	for time.Now().Before(dl) {
		entries, err := os.ReadDir("/proc")
		if err == nil {
			for _, e := range entries {
				if !e.IsDir() {
					continue
				}
				pid, pErr := strconv.Atoi(e.Name())
				if pErr != nil || pid <= 0 || pid == os.Getpid() {
					continue
				}
				envRaw, rErr := os.ReadFile(filepath.Join("/proc", e.Name(), "environ"))
				if rErr != nil {
					continue
				}
				for _, kv := range bytes.Split(envRaw, []byte{0}) {
					if bytes.Equal(kv, needleBytes) {
						ppid := readProcPPID(pid)
						return pid, ppid
					}
				}
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("在 /proc 中未定位到包含环境变量 %q 的受管子进程", needle)
	return 0, 0
}

func readProcPPID(pid int) int {
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0
	}
	s := string(raw)
	rp := strings.LastIndexByte(s, ')')
	if rp < 0 || rp+2 >= len(s) {
		return 0
	}
	fields := strings.Fields(s[rp+2:])
	if len(fields) < 2 {
		return 0
	}
	ppid, _ := strconv.Atoi(fields[1])
	return ppid
}

func isPIDAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	if err := syscall.Kill(pid, 0); err != nil {
		return false
	}
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return false
	}
	s := string(raw)
	rp := strings.LastIndexByte(s, ')')
	if rp < 0 || rp+2 >= len(s) {
		return false
	}
	fields := strings.Fields(s[rp+2:])
	return len(fields) > 0 && fields[0] != "Z" && fields[0] != "X"
}

// TestPersistentMCPListenFallbackAndTokenStore 验证 mcp-listen.addr 端口复用、被外部占用自动回退 :0 以及 0600 令牌持久化与清理。
func TestPersistentMCPListenFallbackAndTokenStore(t *testing.T) {
	dir := t.TempDir()

	// 1. 首次监听 :0 写入 mcp-listen.addr。
	ln1, err := listenPersistentMCP(dir, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("首次 listenPersistentMCP 失败: %v", err)
	}
	addr1 := ln1.Addr().String()
	_ = ln1.Close()

	// 2. 释放后同 data-dir 再次监听 :0 必须复用原端口。
	ln2, err := listenPersistentMCP(dir, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("二次 listenPersistentMCP 失败: %v", err)
	}
	if got := ln2.Addr().String(); got != addr1 {
		_ = ln2.Close()
		t.Fatalf("期望复用原端口 %q，实际 %q", addr1, got)
	}

	// 3. 原端口被外部占用时必须回退新 :0 端口并更新 mcp-listen.addr。
	ln3, err := listenPersistentMCP(dir, "127.0.0.1:0")
	if err != nil {
		_ = ln2.Close()
		t.Fatalf("端口被占用时回退 :0 失败: %v", err)
	}
	addr3 := ln3.Addr().String()
	_ = ln2.Close()
	_ = ln3.Close()
	if addr3 == addr1 {
		t.Fatalf("原端口已被占用时应分配新端口，实际仍为 %q", addr3)
	}
	saved, err := os.ReadFile(filepath.Join(dir, "mcp-listen.addr"))
	if err != nil || strings.TrimSpace(string(saved)) != addr3 {
		t.Fatalf("回退后 mcp-listen.addr 未更新为新地址: got=%q want=%q err=%v", strings.TrimSpace(string(saved)), addr3, err)
	}

	// 4. 校验 mcpCapabilityProxy 0600 落盘、重启恢复、RevokeInstance 与 PruneExcept。
	tokenFile := filepath.Join(dir, "mcp-tokens.json")
	p1 := newMCPCapabilityProxy("http://"+addr3, nil, tokenFile)
	u1 := p1.IssueBaseURL("ag-1", "inst-ag-1-1", 1)
	u2 := p1.IssueBaseURL("ag-2", "inst-ag-2-1", 1)
	if !strings.Contains(u1, "/a/") || !strings.Contains(u2, "/a/") {
		t.Fatalf("签发能力路径格式异常: u1=%q u2=%q", u1, u2)
	}
	fi, err := os.Stat(tokenFile)
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("mcp-tokens.json 权限必须为 0600: err=%v perm=%v", err, fi.Mode().Perm())
	}

	// 重启加载后必须恢复两个 Agent 映射。
	p2 := newMCPCapabilityProxy("http://"+addr3, nil, tokenFile)
	if !p2.HasAgent("ag-1") || !p2.HasAgent("ag-2") {
		t.Fatalf("重启未恢复持久化 MCP 令牌: ag1=%v ag2=%v", p2.HasAgent("ag-1"), p2.HasAgent("ag-2"))
	}
	// 旧代次 RevokeInstance 不得误删新代次。
	p2.RevokeInstance("ag-1", "inst-ag-1-99", 99)
	if !p2.HasAgent("ag-1") {
		t.Fatal("错代 RevokeInstance 不得误删 ag-1 令牌")
	}
	// 匹配代次吊销 + PruneExcept 清理。
	p2.RevokeInstance("ag-1", "inst-ag-1-1", 1)
	if p2.HasAgent("ag-1") {
		t.Fatal("匹配代次 RevokeInstance 后应立即删除 ag-1 令牌")
	}
	p2.PruneExcept(map[string]mcpAgentBinding{})
	p3 := newMCPCapabilityProxy("http://"+addr3, nil, tokenFile)
	if p3.HasAgent("ag-1") || p3.HasAgent("ag-2") {
		t.Fatal("PruneExcept 后重新加载不应残留已清理令牌")
	}
}

// ---------------- 场景 11：跨节点 Agent 活动持久化、L2 环回放、同 Owner 鉴权与离线回落 ----------------

func TestScenario11_AgentActivityPersistenceReplayAndCrossNode(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()

	var lastHandle atomic.Pointer[spi.Handle]
	var lastTurnID atomic.Value
	drvA := newScenarioDriver("codex", func(_ context.Context, d *scenarioDriver, h spi.Handle, turnID spi.TurnID, frame *nervv1.DeliveryFrame, _ spi.SpawnSpec) {
		hCopy := h
		lastHandle.Store(&hCopy)
		lastTurnID.Store(string(turnID))

		_ = d.EmitSurfaceChunk(h.InstanceID, turnID, "reasoning_delta", []byte("分析任务"))
		_ = d.EmitSurfaceChunk(h.InstanceID, turnID, "reasoning_delta", []byte("依赖项"))
		_ = d.EmitSurfaceActivity(h.InstanceID, turnID, "tool_call", []byte(`{"tool":"nerv.board_read","status":"running"}`), &spi.ActivityEvent{
			Kind:    nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL,
			Title:   "nerv.board_read",
			Summary: "读取最新看板消息",
			Detail:  `{"limit":10}`,
			Status:  "running",
		})
		_ = d.EmitSurfaceActivity(h.InstanceID, turnID, "tool_result", []byte(`{"tool":"nerv.board_read","status":"ok"}`), &spi.ActivityEvent{
			Kind:    nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT,
			Title:   "nerv.board_read",
			Summary: "返回 1 条未读消息",
			Detail:  "ok",
			Status:  "ok",
		})
		_ = d.EmitSurfaceChunk(h.InstanceID, turnID, "pty_viewport", []byte("go test PASS\n"))
		_ = d.EmitSurfaceChunk(h.InstanceID, turnID, "token_delta", []byte("巡检完成，"))
		_ = d.EmitSurfaceChunk(h.InstanceID, turnID, "token_delta", []byte("所有指标正常。"))
		d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED, "")
	})
	drvB := newScenarioDriver("codex", nil)
	regA := shared.NewRegistry()
	_ = regA.Register("codex", drvA)
	regB := shared.NewRegistry()
	_ = regB.Register("codex", drvB)

	c := startScenarioCluster(t, ctx, scenarioClusterOpts{
		authID:       "hub-scen11",
		nodeADrivers: regA,
		nodeBDrivers: regB,
	})

	// 校验 TCB 监听器严禁暴露 AgentActivityService 与 TaskBoardService（绝不挂 tcbMux）。
	tcbSrv := httptest.NewServer(c.hub.Gateway.TCBHandler())
	defer tcbSrv.Close()
	tcbActCli := nervv1alpha1connect.NewAgentActivityServiceClient(tcbSrv.Client(), tcbSrv.URL)
	if _, err := tcbActCli.ListAgentActivity(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.ListAgentActivityRequest{AgentId: "any"}), c.authorityID, c.subjectID, c.ownerID)); err == nil {
		t.Fatal("tcbMux 严禁暴露 AgentActivityService")
	}
	tcbTaskCli := nervv1alpha1connect.NewTaskBoardServiceClient(tcbSrv.Client(), tcbSrv.URL)
	if _, err := tcbTaskCli.ListTasks(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.ListTasksRequest{SwarmId: "any"}), c.authorityID, c.subjectID, c.ownerID)); err == nil {
		t.Fatal("tcbMux 严禁暴露 TaskBoardService")
	}

	swarmID, scopeRef := c.createSwarm(ctx, "活动回放与跨节点查询场景")
	ag := c.startAgent(ctx, swarmID, c.nodeAID, "codex", "worker", "activity-worker")
	agentID := ag.GetAgentId()

	// 1. 发一条 @mention 消息触发完整回合，等待自动回板落盘且 Agent 回到 WAITING。
	c.postMessage(ctx, scopeRef, "请执行一次完整状态巡检", agentID)
	c.waitUntil("Agent 完成回合自动回板并回到 WAITING", 10*time.Second, func() bool {
		rec, err := c.nodeA.Runtime.Runner.GetAgent(ctx, agentID)
		if err != nil || rec.Agent.GetRuntimeState() != nervv1.RuntimeState_RUNTIME_STATE_WAITING || rec.LastClosedTurnID == "" {
			return false
		}
		for _, m := range c.readMessages(ctx, scopeRef) {
			if m.GetFrom() == agentID && strings.Contains(m.GetBody(), "巡检完成，所有指标正常。") {
				return true
			}
		}
		return false
	})

	// 2. Agent 已处于 WAITING 后发起跨节点 ListAgentActivity：必须返回完整历史活动（含入站/思考/工具/输出/上板/回合结束）。
	actResp, err := c.actCli.ListAgentActivity(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.ListAgentActivityRequest{
		AgentId: agentID,
		Limit:   100,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("跨节点 ListAgentActivity 失败: %v", err)
	}
	if actResp.Msg.GetSource() != "node_store" || actResp.Msg.GetLatestSeq() == 0 {
		t.Fatalf("ListAgentActivity 元信息异常: source=%q latest=%d", actResp.Msg.GetSource(), actResp.Msg.GetLatestSeq())
	}
	var sawTask, sawStart, sawReason, sawToolCall, sawToolRes, sawOutput, sawEnd, sawBoard bool
	for _, it := range actResp.Msg.GetItems() {
		switch it.GetKind() {
		case nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TASK_RECEIVED:
			if strings.Contains(it.GetDetail(), "请执行一次完整状态巡检") {
				sawTask = true
			}
		case nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TURN_START:
			sawStart = true
		case nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_REASONING:
			if it.GetDetail() == "分析任务依赖项" {
				sawReason = true
			}
		case nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_CALL:
			if it.GetTitle() == "nerv.board_read" {
				sawToolCall = true
			}
		case nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TOOL_RESULT:
			if it.GetTitle() == "nerv.board_read" && it.GetStatus() == "ok" {
				sawToolRes = true
			}
		case nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_OUTPUT:
			if it.GetDetail() == "巡检完成，所有指标正常。" {
				sawOutput = true
			}
		case nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_TURN_END:
			sawEnd = true
		case nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_BOARD_POST:
			if strings.Contains(it.GetDetail(), "巡检完成，所有指标正常。") && it.GetSourceRef() != "" {
				sawBoard = true
			}
		}
	}
	if !sawTask || !sawStart || !sawReason || !sawToolCall || !sawToolRes || !sawOutput || !sawEnd || !sawBoard {
		t.Fatalf("跨节点 ListAgentActivity 缺少预期结构化活动: task=%v start=%v reason=%v toolCall=%v toolRes=%v out=%v end=%v board=%v items=%+v",
			sawTask, sawStart, sawReason, sawToolCall, sawToolRes, sawOutput, sawEnd, sawBoard, actResp.Msg.GetItems())
	}

	// 3. 跨 Owner 访问 ListAgentActivity 必须返回 PermissionDenied (AUTH_DENIED)。
	if _, bobErr := c.actCli.ListAgentActivity(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.ListAgentActivityRequest{
		AgentId: agentID,
	}), c.authorityID, "human:bob", "owner_bob")); connect.CodeOf(bobErr) != connect.CodePermissionDenied {
		t.Fatalf("跨 Owner ListAgentActivity 应返 PermissionDenied，实际: %v", bobErr)
	}

	// 4. 在 Agent 已 WAITING 后调用 WatchSurfaceDetail(replay_recent=true)：必须立即回放 Hub 环缓冲块并无缝接实时增量！
	// 先确保跨节点 L2 异步微批全部抵达 Hub 环缓冲。
	c.waitUntil("Hub surfaceDetailHub 收到全部 L2 块", 5*time.Second, func() bool {
		c.hub.backend.surfaceHub.mu.RLock()
		defer c.hub.backend.surfaceHub.mu.RUnlock()
		ring := c.hub.backend.surfaceHub.rings[agentID]
		return ring != nil && len(ring.chunks) >= 7
	})

	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()
	stream, err := c.surfCli.WatchSurfaceDetail(watchCtx, withIdentity(connect.NewRequest(&nervv1alpha1.WatchSurfaceDetailRequest{
		SubscriptionId: "sub-scen11-replay",
		InterestRev:    1,
		AgentIds:       []string{agentID},
		ReplayRecent:   true,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("WatchSurfaceDetail(replay_recent=true) 失败: %v", err)
	}
	if !stream.Receive() || stream.Msg().GetInitialBarriers() == nil {
		t.Fatalf("首帧应为 initialBarriers: err=%v msg=%+v", stream.Err(), stream.Msg())
	}
	var replayed []*nervv1alpha1.SurfaceDetailChunk
	for range 7 {
		if !stream.Receive() {
			t.Fatalf("回放 L2 块提前中断: err=%v got=%d", stream.Err(), len(replayed))
		}
		if chunk := stream.Msg().GetChunk(); chunk != nil {
			replayed = append(replayed, chunk)
		}
	}
	if len(replayed) != 7 || replayed[0].GetChunkSeq() == 0 || replayed[0].GetKind() == nervv1alpha1.SurfaceChunkKind_SURFACE_CHUNK_KIND_UNSPECIFIED || replayed[0].GetTurnId() == "" {
		t.Fatalf("WatchSurfaceDetail 回放块元信息缺失: len=%d first=%+v", len(replayed), replayed[0])
	}
	for i := 1; i < len(replayed); i++ {
		if replayed[i].GetChunkSeq() <= replayed[i-1].GetChunkSeq() {
			t.Fatalf("回放 chunk_seq 必须严格递增: prev=%d cur=%d", replayed[i-1].GetChunkSeq(), replayed[i].GetChunkSeq())
		}
	}
	lastReplaySeq := replayed[len(replayed)-1].GetChunkSeq()

	// 再推送 1 条实时块，验证无缝衔接 live 推送（chunk_seq = lastReplaySeq + 1）
	h := lastHandle.Load()
	tid, _ := lastTurnID.Load().(string)
	_ = drvA.EmitSurfaceChunk(h.InstanceID, spi.TurnID(tid), "token_delta", []byte("LIVE_TAIL"))
	if !stream.Receive() {
		t.Fatalf("等待实时衔接块失败: %v", stream.Err())
	}
	liveChunk := stream.Msg().GetChunk()
	if liveChunk == nil || liveChunk.GetChunkSeq() != lastReplaySeq+1 || string(liveChunk.GetPayload()) != "LIVE_TAIL" {
		t.Fatalf("实时衔接块不符: got=%+v wantSeq=%d", liveChunk, lastReplaySeq+1)
	}
	watchCancel()
	_ = stream.Close()

	// 5. 验证跨节点 ExplainAgent 返回非空 CapabilityEvidence（Beacon 同步写入 Runner 缓存）。
	expResp, err := c.diagCli.ExplainAgent(ctx, withIdentity(connect.NewRequest(&nervv1.ExplainAgentRequest{
		AgentId: agentID,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("跨节点 ExplainAgent 失败: %v", err)
	}
	if expResp.Msg.GetExplanation().GetCapabilityEvidence() == nil || len(expResp.Msg.GetExplanation().GetCapabilityEvidence().GetEntries()) == 0 {
		t.Fatalf("跨节点 ExplainAgent 缺少实测 CapabilityEvidence: %+v", expResp.Msg.GetExplanation())
	}

	// 6. 关闭目标 Worker Node A 模拟节点离线 -> ListAgentActivity 必须优雅回落至 Hub projection.db (hub_fallback) 而不报错。
	_ = c.nodeA.Close(ctx)
	c.nodeA = nil
	fbResp, err := c.actCli.ListAgentActivity(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.ListAgentActivityRequest{
		AgentId: agentID,
		Limit:   50,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("目标节点离线时 ListAgentActivity 应回落 hub_fallback 而非报错: %v", err)
	}
	if fbResp.Msg.GetSource() != "hub_fallback" || len(fbResp.Msg.GetItems()) == 0 {
		t.Fatalf("离线回落响应不符: source=%q len=%d", fbResp.Msg.GetSource(), len(fbResp.Msg.GetItems()))
	}
	if fbResp.Msg.GetItems()[0].GetKind() != nervv1alpha1.AgentActivityKind_AGENT_ACTIVITY_KIND_BOARD_POST {
		t.Fatalf("离线回落条目应为 BOARD_POST: %+v", fbResp.Msg.GetItems()[0])
	}
}

// ---------------- 场景 12：结构化任务看板 PublishTask 自动唤醒、UpdateTask 与 RebuildProjection 确定性重建 ----------------

func TestScenario12_TaskBoardPublishUpdateAndRebuildProjection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()

	var workerWoken, coordWoken atomic.Bool
	var mcpErr atomic.Value
	var workerAgentIDRef, coordAgentIDRef atomic.Value
	var scopeRefVal atomic.Value

	drvA := newScenarioDriver("codex", func(tctx context.Context, d *scenarioDriver, h spi.Handle, turnID spi.TurnID, frame *nervv1.DeliveryFrame, sp spi.SpawnSpec) {
		body := string(frame.GetPayload())
		workerID, _ := workerAgentIDRef.Load().(string)
		coordID, _ := coordAgentIDRef.Load().(string)
		scopeRef, _ := scopeRefVal.Load().(string)

		if strings.Contains(body, "[任务发布]") && strings.Contains(body, "实现后端任务看板") && strings.Contains(h.InstanceID, workerID) {
			workerWoken.Store(true)
			// 提取 [task:<id>] 并以 INTENT_KIND_DONE 经真实 MCP board_post 回板交付，验证投影自动推进任务至 DONE！
			marker := ""
			if idx := strings.Index(body, "[task:"); idx >= 0 {
				if end := strings.Index(body[idx:], "]"); end > 0 {
					marker = body[idx : idx+end+1]
				}
			}
			if code, _, raw, err := callMCPTool(tctx, nil, sp.McpEndpointURL, "board_post", map[string]any{
				"scope_ref": scopeRef,
				"intent":    "done",
				"body":      "后端任务看板已完成交付 " + marker,
			}); err != nil || code != http.StatusOK {
				mcpErr.Store(fmt.Sprintf("board_post 失败: code=%d err=%v raw=%s", code, err, raw))
			}
			d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED, "")
			return
		}
		if strings.Contains(body, "[任务发布]") && strings.Contains(body, "待认领巡检任务") && strings.Contains(h.InstanceID, coordID) {
			coordWoken.Store(true)
			_ = d.EmitSurfaceChunk(h.InstanceID, turnID, "token_delta", []byte("协调者已收到待分配任务"))
			d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED, "")
			return
		}
		d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED, "")
	})
	drvB := newScenarioDriver("codex", nil)
	regA := shared.NewRegistry()
	_ = regA.Register("codex", drvA)
	regB := shared.NewRegistry()
	_ = regB.Register("codex", drvB)

	c := startScenarioCluster(t, ctx, scenarioClusterOpts{
		authID:       "hub-scen12",
		nodeADrivers: regA,
		nodeBDrivers: regB,
	})

	swarmID, scopeRef := c.createSwarm(ctx, "结构化任务看板场景")
	scopeRefVal.Store(scopeRef)

	coord := c.startAgent(ctx, swarmID, c.nodeAID, "codex", "coordinator", "task-coord")
	worker := c.startAgent(ctx, swarmID, c.nodeAID, "codex", "worker", "task-worker")
	coordAgentIDRef.Store(coord.GetAgentId())
	workerAgentIDRef.Store(worker.GetAgentId())

	targetScope := c.authorityID + "/swarm/" + swarmID

	// 1. PublishTask 指定负责人并 wake_assignee=true：验证建卡 + 幂等重放 + 自动 @ 唤醒 Worker 执行并回板 DONE 自动推进！
	pubOpKey := c.nextOpKey(targetScope, "pub-task-1")
	pubReq := &nervv1alpha1.PublishTaskRequest{
		OpKey:           pubOpKey,
		SwarmId:         swarmID,
		Title:           "实现后端任务看板",
		Body:            "落盘 AuthorityLog 并重建 projection.db",
		Priority:        nervv1alpha1.SwarmTaskPriority_SWARM_TASK_PRIORITY_HIGH,
		Workstream:      "backend",
		AssigneeAgentId: worker.GetAgentId(),
		WakeAssignee:    true,
	}
	pubResp, err := c.taskCli.PublishTask(ctx, withIdentity(connect.NewRequest(pubReq), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("PublishTask(1) 失败: %v", err)
	}
	t1 := pubResp.Msg.GetTask()
	if pubResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED ||
		pubResp.Msg.GetBoardSeq() == 0 ||
		t1 == nil || t1.GetTaskId() == "" ||
		t1.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_IN_PROGRESS ||
		t1.GetChannel() != "main" ||
		t1.GetSourceEventUri() == "" {
		t.Fatalf("PublishTask(1) 返回不符合预期: resp=%+v", pubResp.Msg)
	}

	// 相同 OpKey 幂等重试：必须返回同一 task_id 与 board_seq，且不产生重复发帖
	pubReplay, err := c.taskCli.PublishTask(ctx, withIdentity(connect.NewRequest(pubReq), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("PublishTask 幂等重放失败: %v", err)
	}
	if pubReplay.Msg.GetTask().GetTaskId() != t1.GetTaskId() || pubReplay.Msg.GetBoardSeq() != pubResp.Msg.GetBoardSeq() {
		t.Fatalf("PublishTask 幂等重放不一致: replay=%+v orig=%+v", pubReplay.Msg, pubResp.Msg)
	}

	// 等待 Worker 被自动唤醒并通过 INTENT_KIND_DONE 将任务 1 自动推进至 DONE 并关联 result_event_uri！
	c.waitUntil("Worker 被 PublishTask 唤醒并自动推进任务 1 至 DONE", 10*time.Second, func() bool {
		if !workerWoken.Load() {
			return false
		}
		lr, lErr := c.taskCli.ListTasks(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.ListTasksRequest{
			SwarmId:      swarmID,
			StatusFilter: nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE,
		}), c.authorityID, c.subjectID, c.ownerID))
		if lErr != nil {
			return false
		}
		for _, item := range lr.Msg.GetTasks() {
			if item.GetTaskId() == t1.GetTaskId() && item.GetResultEventUri() != "" {
				return true
			}
		}
		return false
	})
	if v := mcpErr.Load(); v != nil {
		t.Fatalf("Worker MCP board_post 异常: %v", v)
	}

	// 2. PublishTask 未指定负责人且 wake_assignee=true：状态为 OPEN，并自动 @coordinator 唤醒协调者！
	pub2Resp, err := c.taskCli.PublishTask(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.PublishTaskRequest{
		OpKey:        c.nextOpKey(targetScope, "pub-task-2"),
		SwarmId:      swarmID,
		Title:        "待认领巡检任务",
		Body:         "请 Coordinator 统筹分派",
		WakeAssignee: true,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("PublishTask(2) 失败: %v", err)
	}
	t2 := pub2Resp.Msg.GetTask()
	if t2.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_OPEN || t2.GetPriority() != nervv1alpha1.SwarmTaskPriority_SWARM_TASK_PRIORITY_NORMAL {
		t.Fatalf("未指派任务默认状态与优先级不符: %+v", t2)
	}
	c.waitUntil("Coordinator 被未指派 PublishTask 自动唤醒", 10*time.Second, func() bool {
		return coordWoken.Load()
	})

	// 3. UpdateTask 修改状态/优先级/主线/负责人/阻塞原因，再切回 IN_PROGRESS 并清空负责人
	upd1, err := c.taskCli.UpdateTask(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.UpdateTaskRequest{
		OpKey:           c.nextOpKey(targetScope, "upd-task-2a"),
		SwarmId:         swarmID,
		TaskId:          t2.GetTaskId(),
		Status:          nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_BLOCKED,
		Priority:        nervv1alpha1.SwarmTaskPriority_SWARM_TASK_PRIORITY_URGENT,
		Workstream:      "ops",
		AssigneeAgentId: worker.GetAgentId(),
		Title:           "待认领巡检任务（已更新）",
		Body:            "补充阻塞上下文",
		BlockedReason:   "等待测试环境就绪",
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil || upd1.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("UpdateTask(BLOCKED) 失败: resp=%+v err=%v", upd1, err)
	}
	if u := upd1.Msg.GetTask(); u.GetStatus() != nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_BLOCKED ||
		u.GetPriority() != nervv1alpha1.SwarmTaskPriority_SWARM_TASK_PRIORITY_URGENT ||
		u.GetAssigneeAgentId() != worker.GetAgentId() ||
		u.GetBlockedReason() != "等待测试环境就绪" ||
		u.GetWorkstream() != "ops" {
		t.Fatalf("UpdateTask(BLOCKED) 字段未生效: %+v", u)
	}

	upd2, err := c.taskCli.UpdateTask(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.UpdateTaskRequest{
		OpKey:         c.nextOpKey(targetScope, "upd-task-2b"),
		SwarmId:       swarmID,
		TaskId:        t2.GetTaskId(),
		Status:        nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_IN_PROGRESS,
		ClearAssignee: true,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil || upd2.Msg.GetTask().GetAssigneeAgentId() != "" || upd2.Msg.GetTask().GetBlockedReason() != "" {
		t.Fatalf("UpdateTask(clear_assignee) 未正确清空负责人与阻塞原因: resp=%+v err=%v", upd2, err)
	}

	// 4. RebuildProjection 一键删库重建 projection.db -> 所有任务必须 100% 位级一致！
	beforeResp, err := c.taskCli.ListTasks(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.ListTasksRequest{
		SwarmId:          swarmID,
		IncludeCancelled: true,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil || len(beforeResp.Msg.GetTasks()) != 2 {
		t.Fatalf("重建前 ListTasks 异常: len=%d err=%v", len(beforeResp.Msg.GetTasks()), err)
	}

	swarmSK := &nervv1.StreamKey{
		AuthorityId: c.authorityID,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     swarmID,
		HomeEpoch:   1,
	}
	if err := c.hub.Collab.RebuildProjection(ctx, []*nervv1.StreamKey{swarmSK}); err != nil {
		t.Fatalf("Hub RebuildProjection 失败: %v", err)
	}

	afterResp, err := c.taskCli.ListTasks(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.ListTasksRequest{
		SwarmId:          swarmID,
		IncludeCancelled: true,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil || len(afterResp.Msg.GetTasks()) != len(beforeResp.Msg.GetTasks()) {
		t.Fatalf("重建后 ListTasks 条数不符: got=%d want=%d err=%v", len(afterResp.Msg.GetTasks()), len(beforeResp.Msg.GetTasks()), err)
	}
	for i := range beforeResp.Msg.GetTasks() {
		if !proto.Equal(beforeResp.Msg.GetTasks()[i], afterResp.Msg.GetTasks()[i]) {
			t.Fatalf("RebuildProjection 后第 %d 张任务不一致:\n重建前: %+v\n重建后: %+v", i, beforeResp.Msg.GetTasks()[i], afterResp.Msg.GetTasks()[i])
		}
	}
}

// ---------------- 场景 13：MCP 会议室毕业跨流发论坛帖闭环 + 同 Owner 人类引用解析与跨 Owner 403 隔离 ----------------

func TestScenario13_RoomGraduationToForumAndOwnerResolveRef(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()

	drvA := newScenarioDriver("codex", nil)
	drvB := newScenarioDriver("codex", nil)
	regA := shared.NewRegistry()
	_ = regA.Register("codex", drvA)
	regB := shared.NewRegistry()
	_ = regB.Register("codex", drvB)

	c := startScenarioCluster(t, ctx, scenarioClusterOpts{
		authID:       "hub-scen13",
		nodeADrivers: regA,
		nodeBDrivers: regB,
	})

	// 1. 创建命名 Project 与所属 Swarm，并在 Node A / Node B 分别拉起 coordinator（gatekeeper）与 worker。
	projResp, err := c.swarmCli.CreateProject(ctx, withIdentity(connect.NewRequest(&nervv1.CreateProjectRequest{
		OpKey: c.nextOpKey(c.authorityID+"/projects", "create-proj-s13"),
		Name:  "NERV-Forum-E2E",
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("CreateProject 失败: %v", err)
	}
	projID := projResp.Msg.GetProject().GetProjectId()
	forumScopeRef := projResp.Msg.GetProject().GetForumScopeRef()
	if forumScopeRef == "" {
		forumScopeRef = fmt.Sprintf("forum://%s/project.%s/1", c.authorityID, projID)
	}

	swResp, err := c.swarmCli.StartSwarm(ctx, withIdentity(connect.NewRequest(&nervv1.StartSwarmRequest{
		OpKey:             c.nextOpKey(c.authorityID+"/swarm/init", "start-swarm-s13"),
		ProjectId:         projID,
		InitialBriefTitle: "会议室毕业至项目论坛场景",
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("StartSwarm 失败: %v", err)
	}
	swarmID := swResp.Msg.GetSwarm().GetSwarmId()

	coord := c.startAgent(ctx, swarmID, c.nodeAID, "codex", "coordinator", "s13-coord")
	worker := c.startAgent(ctx, swarmID, c.nodeBID, "codex", "worker", "s13-worker")

	var coordSp, workerSp spi.SpawnSpec
	c.waitUntil("捕获 Node A coordinator 与 Node B worker 的 MCP 能力端点", 8*time.Second, func() bool {
		spA, okA := drvA.SpawnSpecFor(coord.GetInstanceId())
		spB, okB := drvB.SpawnSpecFor(worker.GetInstanceId())
		if okA && okB && spA.McpEndpointURL != "" && spB.McpEndpointURL != "" {
			coordSp = spA
			workerSp = spB
			return true
		}
		return false
	})

	// 预先订阅目标项目论坛 TailScope，验证 MCP promote_to_forum 实时广播目标论坛新帖！
	forumTailCh, _, stopForumTail := c.subscribeTailScope(ctx, forumScopeRef)
	defer stopForumTail()

	// 2. Node A Coordinator 经真实 MCP room_ctl(create) 创建 free_floor 私密会议室（参会者仅含 2 个 Agent，不含人类 Owner）。
	const roomID = "room-s13-grad"
	roomScopeRef := fmt.Sprintf("room://%s/%s/1", c.authorityID, roomID)
	if code, _, raw, err := callMCPTool(ctx, c.httpCli, coordSp.McpEndpointURL, "room_ctl", map[string]any{
		"action":       "create",
		"room_id":      roomID,
		"rhythm":       "free_floor",
		"participants": []string{coord.GetAgentId(), worker.GetAgentId()},
	}); err != nil || code != http.StatusOK {
		t.Fatalf("MCP room_ctl(create) 失败: code=%d err=%v raw=%s", code, err, raw)
	}

	// 3. Coordinator（Node A）与 Worker（Node B）在会议室内经真实 MCP board_post 发言。
	if code, _, raw, err := callMCPTool(ctx, c.httpCli, coordSp.McpEndpointURL, "board_post", map[string]any{
		"scope_ref": roomScopeRef,
		"body":      "会议室议题：确认毕业跨流发帖与引用追溯方案",
	}); err != nil || code != http.StatusOK {
		t.Fatalf("Coordinator 会议室发言失败: code=%d err=%v raw=%s", code, err, raw)
	}
	if code, _, raw, err := callMCPTool(ctx, c.httpCli, workerSp.McpEndpointURL, "board_post", map[string]any{
		"scope_ref": roomScopeRef,
		"body":      "Worker 结论：确认采用 ControlRoomRequest 跨流定序并保留规范 RefUris",
	}); err != nil || code != http.StatusOK {
		t.Fatalf("Worker 会议室发言失败: code=%d err=%v raw=%s", code, err, raw)
	}

	var roomMsgs []*nervv1.BoardMessage
	c.waitUntil("会议室两条发言落盘可见", 8*time.Second, func() bool {
		roomMsgs = c.readMessages(ctx, roomScopeRef)
		return len(roomMsgs) >= 2
	})
	refURI1 := roomMsgs[0].GetEventUri()
	refSeq2 := roomMsgs[1].GetRef().GetSeq()
	refURI2 := roomMsgs[1].GetEventUri()

	// 4. Coordinator 经真实 MCP room_ctl(action="promote_to_forum") 毕业至项目论坛（混合完整 URI 与 #seq 相对引用）。
	const gradTitle = "场景13 会议室毕业决议"
	const gradBody = "跨节点自由讨论已定稿：通过定序器跨流写入项目论坛并保留规范来源追溯"
	if code, _, raw, err := callMCPTool(ctx, c.httpCli, coordSp.McpEndpointURL, "room_ctl", map[string]any{
		"action":        "promote_to_forum",
		"room_id":       roomScopeRef,
		"target_forum":  "project." + projID,
		"summary_title": gradTitle,
		"summary_body":  gradBody,
		"included_refs": []string{refURI1, fmt.Sprintf("#%d", refSeq2)},
	}); err != nil || code != http.StatusOK {
		t.Fatalf("MCP room_ctl(promote_to_forum) 失败: code=%d err=%v raw=%s", code, err, raw)
	}

	// 5. 验证目标论坛 TailScope 实时收到毕业帖、kvBucketStreams 已登记该论坛流、BrowseForum & SearchForum 均命中且携带规范 RefUris！
	select {
	case livePost := <-forumTailCh:
		if livePost.GetTitle() != gradTitle || !strings.Contains(livePost.GetBody(), "通过定序器跨流写入项目论坛") {
			t.Fatalf("目标论坛 TailScope 收到异常帖子: %+v", livePost)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("等待目标项目论坛 TailScope 实时推送毕业帖超时")
	}

	// 核验目标项目论坛流已写入 kvBucketStreams（确保重启 RecoverAllStreams 恢复），且投递游标已因 broadcastCommittedEnvelope 推进至 >=1。
	var registeredSK nervv1.StreamKey
	if err := c.hub.backend.getProtoKV(ctx, kvBucketStreams, encodeSafeKVKey(forumScopeRef), &registeredSK); err != nil ||
		registeredSK.GetScopeKind() != nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT || registeredSK.GetScopeId() != projID {
		t.Fatalf("目标论坛流 %s 未登记至 kvBucketStreams: sk=%+v err=%v", forumScopeRef, &registeredSK, err)
	}
	if cur := c.hub.backend.getDeliveryCursor(ctx, forumScopeRef); cur < 1 {
		t.Fatalf("目标论坛流 %s 未执行 broadcastCommittedEnvelope 推进投递游标，实际 cur=%d", forumScopeRef, cur)
	}

	// 重复调用相同标题/正文的 promote_to_forum 应幂等去重，论坛帖子数保持 1 篇。
	if _, dupParsed, dupRaw, dupErr := callMCPTool(ctx, c.httpCli, coordSp.McpEndpointURL, "room_ctl", map[string]any{
		"action":        "promote_to_forum",
		"room_id":       roomScopeRef,
		"target_forum":  "project." + projID,
		"summary_title": gradTitle,
		"summary_body":  gradBody,
		"included_refs": []string{refURI1},
	}); dupErr != nil {
		t.Fatalf("重复 promote_to_forum HTTP 请求异常: %v raw=%s", dupErr, dupRaw)
	} else if status, _ := dupParsed["status"].(float64); nervv1.OutcomeStatus(status) == nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("重复 promote_to_forum 应被去重跳过而非再次 ACCEPTED: parsed=%+v raw=%s", dupParsed, dupRaw)
	}

	browseResp, err := c.collabCli.BrowseForum(ctx, withIdentity(connect.NewRequest(&nervv1.BrowseForumRequest{
		ScopeRef: forumScopeRef,
		Limit:    20,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil || len(browseResp.Msg.GetPosts()) != 1 {
		t.Fatalf("BrowseForum 应查到 1 篇毕业帖，实际 len=%d err=%v", len(browseResp.Msg.GetPosts()), err)
	}
	post := browseResp.Msg.GetPosts()[0]
	if post.GetTitle() != gradTitle || post.GetBody() != gradBody {
		t.Fatalf("毕业帖标题/正文不符: title=%q body=%q", post.GetTitle(), post.GetBody())
	}
	if gotRefs := post.GetRefUris(); len(gotRefs) != 2 || gotRefs[0] != refURI1 || gotRefs[1] != refURI2 {
		t.Fatalf("毕业帖 RefUris 期望规范事件 URI [%s %s]，实际 %v", refURI1, refURI2, gotRefs)
	}

	searchResp, err := c.collabCli.SearchForum(ctx, withIdentity(connect.NewRequest(&nervv1.SearchForumRequest{
		ScopeRef: forumScopeRef,
		Query:    "跨流写入",
		Limit:    10,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil || len(searchResp.Msg.GetMatches()) != 1 || searchResp.Msg.GetMatches()[0].GetTitle() != gradTitle {
		t.Fatalf("SearchForum(CJK FTS5) 未命中毕业帖: matches=%+v err=%v", searchResp.Msg.GetMatches(), err)
	}

	// 6. 验证人类 Owner 调用 ResolveRef("room://.../<seq>") 与 RoomStateForViewer（及 GetRoom）均成功，且异 Owner 调用严格被 403 拒绝！
	res1, err := c.collabCli.ResolveRef(ctx, withIdentity(connect.NewRequest(&nervv1.ResolveRefRequest{
		Uri: refURI1,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil || !strings.Contains(res1.Msg.GetMessage().GetBody(), "确认毕业跨流发帖") {
		t.Fatalf("同 Owner 人类 ResolveRef(%s) 应成功，实际 resp=%+v err=%v", refURI1, res1, err)
	}
	res2, err := c.collabCli.ResolveRef(ctx, withIdentity(connect.NewRequest(&nervv1.ResolveRefRequest{
		Uri: refURI2,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil || !strings.Contains(res2.Msg.GetMessage().GetBody(), "ControlRoomRequest") {
		t.Fatalf("同 Owner 人类 ResolveRef(%s) 应成功，实际 resp=%+v err=%v", refURI2, res2, err)
	}

	ownerPrincipal := &nervv1.Principal{
		Issuer:    c.authorityID,
		SubjectId: c.subjectID,
		Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN,
		OwnerId:   c.ownerID,
	}
	alienPrincipal := &nervv1.Principal{
		Issuer:    c.authorityID,
		SubjectId: "human:bob",
		Kind:      nervv1.PrincipalKind_PRINCIPAL_KIND_HUMAN,
		OwnerId:   "owner_bob",
	}
	ownerHdr, archived, err := c.hub.Collab.RoomStateForViewer(ctx, roomScopeRef, ownerPrincipal)
	if err != nil || archived || ownerHdr.GetMyRole() != nervv1.RoomRole_ROOM_ROLE_MODERATOR {
		t.Fatalf("同 Owner 人类 RoomStateForViewer 应为 MODERATOR，实际 hdr=%+v archived=%v err=%v", ownerHdr, archived, err)
	}
	getRoomResp, err := c.collabCli.GetRoom(ctx, withIdentity(connect.NewRequest(&nervv1.GetRoomRequest{
		RoomScopeRef: roomScopeRef,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil || getRoomResp.Msg.GetRoom().GetState().GetMyRole() != nervv1.RoomRole_ROOM_ROLE_MODERATOR {
		t.Fatalf("同 Owner 人类 GetRoom 应含 MODERATOR 主持权限，实际 resp=%+v err=%v", getRoomResp, err)
	}

	// 异 Owner（owner_bob）调用 ResolveRef 与 RoomStateForViewer 必须严格被 403 拒绝！
	if _, bobRefErr := c.collabCli.ResolveRef(ctx, withIdentity(connect.NewRequest(&nervv1.ResolveRefRequest{
		Uri: refURI1,
	}), c.authorityID, "human:bob", "owner_bob")); connect.CodeOf(bobRefErr) != connect.CodePermissionDenied {
		t.Fatalf("异 Owner ResolveRef(%s) 必须返回 403 PermissionDenied，实际: %v", refURI1, bobRefErr)
	}
	if _, _, bobStateErr := c.hub.Collab.RoomStateForViewer(ctx, roomScopeRef, alienPrincipal); spi.ErrorCodeOf(bobStateErr) != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("异 Owner RoomStateForViewer 必须返回 AUTH_DENIED，实际: %v", bobStateErr)
	}
	stableRoomScope, _ := spi.StableScopeFromURI(roomScopeRef)
	bobPostResp, bobPostErr := c.collabCli.PostMessage(ctx, withIdentity(connect.NewRequest(&nervv1.PostMessageRequest{
		OpKey:    &nervv1.OpKey{Issuer: c.authorityID, SubjectId: "human:bob", TargetScope: stableRoomScope, OpId: "op-bob-post-s13"},
		ScopeRef: roomScopeRef,
		Intent:   nervv1.IntentKind_INTENT_KIND_MESSAGE,
		Body:     "异 Owner 越权发言",
	}), c.authorityID, "human:bob", "owner_bob"))
	if bobPostErr == nil && bobPostResp.Msg.GetResult().GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("异 Owner 在私密会议室发言必须被拒 AUTH_DENIED，实际 resp=%+v", bobPostResp)
	}
	bobCloseResp, bobCloseErr := c.collabCli.ControlRoom(ctx, withIdentity(connect.NewRequest(&nervv1.ControlRoomRequest{
		OpKey:        &nervv1.OpKey{Issuer: c.authorityID, SubjectId: "human:bob", TargetScope: stableRoomScope, OpId: "op-bob-close-s13"},
		RoomScopeRef: roomScopeRef,
		Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_CLOSE,
	}), c.authorityID, "human:bob", "owner_bob"))
	if bobCloseErr == nil && bobCloseResp.Msg.GetResult().GetErrorCode() != nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED {
		t.Fatalf("异 Owner 关闭私密会议室必须被拒 AUTH_DENIED，实际 resp=%+v", bobCloseResp)
	}

	// 同 Owner 人类可以直接在自己 Agent 建的会议室里发言与关闭会议室。
	if ownerPost := c.postMessageInChannel(ctx, roomScopeRef, "", "人类 Owner 确认结论并归档"); ownerPost == nil || ownerPost.GetBody() != "人类 Owner 确认结论并归档" {
		t.Fatalf("同 Owner 人类在 Agent 会议室发言失败: %+v", ownerPost)
	}
	closeResp, err := c.collabCli.ControlRoom(ctx, withIdentity(connect.NewRequest(&nervv1.ControlRoomRequest{
		OpKey:        c.nextOpKey(stableRoomScope, "owner-close-s13"),
		RoomScopeRef: roomScopeRef,
		Action:       nervv1.RoomControlAction_ROOM_CONTROL_ACTION_CLOSE,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil || closeResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("同 Owner 人类关闭会议室失败: resp=%+v err=%v", closeResp, err)
	}
}

// ---------------- 场景 14：全自动任务看板同步（一键启动带任务 / swarm_ctl 拉子 Worker / @worker 派单 / DONE 自动推进与独立交付卡） ----------------

func TestScenario14_AutoSyncTasksFromSpawnMentionAndDone(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	var coordIDRef, mentionWorkerIDRef, orphanWorkerIDRef, spawnedWorkerIDRef atomic.Value
	var scopeRefVal atomic.Value
	var workerErr atomic.Value
	coordReady := make(chan struct{})
	releaseMentionDone := make(chan struct{})
	var mentionDispatched, coordSpawnedOnce atomic.Bool

	// Node A 驱动：
	// 1. Coordinator 收到 StartAgent initial_task 后，经 MCP swarm_ctl(add) 在 Node B 拉起带 brief 的子 Worker，
	//    并再经 MCP board_post @mentionWorker 派发第二项任务；
	// 2. orphan-worker 收到人类普通聊天（无前置任务卡）后，经 MCP board_post 以 [DONE] 前缀交付。
	drvA := newScenarioDriver("codex", func(tctx context.Context, d *scenarioDriver, h spi.Handle, turnID spi.TurnID, frame *nervv1.DeliveryFrame, sp spi.SpawnSpec) {
		body := string(frame.GetPayload())
		mentionWorkerID, _ := mentionWorkerIDRef.Load().(string)
		orphanWorkerID, _ := orphanWorkerIDRef.Load().(string)
		scopeRef, _ := scopeRefVal.Load().(string)

		if strings.Contains(body, "统筹全自动任务看板验证") {
			select {
			case <-coordReady:
			case <-tctx.Done():
				d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED, "timeout")
				return
			}
			if coordSpawnedOnce.CompareAndSwap(false, true) {
				code, addRes, raw, err := callMCPTool(tctx, nil, sp.McpEndpointURL, "swarm_ctl", map[string]any{
					"action":  "add",
					"node_id": "node-b",
					"name":    "spawn-worker",
					"role":    "verifier",
					"harness": "codex",
					"brief":   "# 审查任务同步链路\n请审查并直接回复 DONE",
				})
				if err != nil || code != http.StatusOK {
					workerErr.Store(fmt.Sprintf("swarm_ctl(add) 失败: code=%d err=%v raw=%s", code, err, raw))
					d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED, "swarm_ctl add failed")
					return
				}
				if agID, _ := addRes["agent_id"].(string); agID != "" {
					spawnedWorkerIDRef.Store(agID)
				}
				if mentionWorkerID != "" {
					code, _, raw, err := callMCPTool(tctx, nil, sp.McpEndpointURL, "board_post", map[string]any{
						"scope_ref": scopeRef,
						"selector":  "main",
						"mentions":  []string{mentionWorkerID},
						"body":      "### 补充回归用例\n请为投影重建补充断言",
					})
					if err != nil || code != http.StatusOK {
						workerErr.Store(fmt.Sprintf("Coordinator @mention 派单失败: code=%d err=%v raw=%s", code, err, raw))
					}
				}
			}
			d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED, "")
			return
		}

		if orphanWorkerID != "" && strings.Contains(h.InstanceID, orphanWorkerID) && strings.Contains(body, "直接回报历史遗留审查结论") {
			coordID, _ := coordIDRef.Load().(string)
			if code, _, raw, err := callMCPTool(tctx, nil, sp.McpEndpointURL, "board_post", map[string]any{
				"scope_ref": scopeRef,
				"selector":  "main",
				"intent":    "message",
				"mentions":  []string{coordID},
				"body":      "[DONE] 历史无前置卡交付审查报告\n完整审查通过",
			}); err != nil || code != http.StatusOK {
				workerErr.Store(fmt.Sprintf("orphan-worker 回报 [DONE] 失败: code=%d err=%v raw=%s", code, err, raw))
			}
			d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED, "")
			return
		}

		d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED, "")
	})

	// Node B 驱动：
	// 1. spawn-worker 收到 swarm_ctl(add) 初始简报后立即以 intent=done 交付；
	// 2. mention-worker 收到 Coordinator @派单后等待主测试核验 IN_PROGRESS 派生卡，再放行回板 intent=done。
	drvB := newScenarioDriver("codex", func(tctx context.Context, d *scenarioDriver, h spi.Handle, turnID spi.TurnID, frame *nervv1.DeliveryFrame, sp spi.SpawnSpec) {
		body := string(frame.GetPayload())
		coordID, _ := coordIDRef.Load().(string)
		mentionWorkerID, _ := mentionWorkerIDRef.Load().(string)
		scopeRef, _ := scopeRefVal.Load().(string)

		if strings.Contains(body, "审查任务同步链路") {
			if code, _, raw, err := callMCPTool(tctx, nil, sp.McpEndpointURL, "board_post", map[string]any{
				"scope_ref": scopeRef,
				"selector":  "main",
				"intent":    "done",
				"mentions":  []string{coordID},
				"body":      "任务同步链路审查完成，全部通过",
			}); err != nil || code != http.StatusOK {
				workerErr.Store(fmt.Sprintf("spawn-worker DONE 失败: code=%d err=%v raw=%s", code, err, raw))
			}
			d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED, "")
			return
		}

		if mentionWorkerID != "" && strings.Contains(h.InstanceID, mentionWorkerID) && strings.Contains(body, "补充回归用例") {
			mentionDispatched.Store(true)
			select {
			case <-releaseMentionDone:
			case <-tctx.Done():
				d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_CRASHED, "timeout")
				return
			}
			if code, _, raw, err := callMCPTool(tctx, nil, sp.McpEndpointURL, "board_post", map[string]any{
				"scope_ref": scopeRef,
				"selector":  "main",
				"intent":    "done",
				"mentions":  []string{coordID},
				"body":      "回归用例已补充并全部通过",
			}); err != nil || code != http.StatusOK {
				workerErr.Store(fmt.Sprintf("mention-worker DONE 失败: code=%d err=%v raw=%s", code, err, raw))
			}
			d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED, "")
			return
		}

		d.EmitTurnClosed(h, turnID, nervv1.TurnCloseReason_TURN_CLOSE_REASON_COMPLETED, "")
	})

	regA := shared.NewRegistry()
	_ = regA.Register("codex", drvA)
	regB := shared.NewRegistry()
	_ = regB.Register("codex", drvB)

	c := startScenarioCluster(t, ctx, scenarioClusterOpts{
		authID:       "hub-scen14",
		nodeADrivers: regA,
		nodeBDrivers: regB,
	})

	swarmID, scopeRef := c.createSwarm(ctx, "全自动任务看板场景")
	scopeRefVal.Store(scopeRef)

	// 先拉起两个空闲 Worker（不带 initial_task_body），核验不会生成空任务卡。
	mentionWorker := c.startAgent(ctx, swarmID, c.nodeBID, "codex", "worker", "mention-worker")
	orphanWorker := c.startAgent(ctx, swarmID, c.nodeAID, "codex", "worker", "orphan-worker")
	mentionWorkerIDRef.Store(mentionWorker.GetAgentId())
	orphanWorkerIDRef.Store(orphanWorker.GetAgentId())

	listTasks := func() []*nervv1alpha1.SwarmTask {
		t.Helper()
		resp, err := c.taskCli.ListTasks(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.ListTasksRequest{
			SwarmId:          swarmID,
			IncludeCancelled: true,
		}), c.authorityID, c.subjectID, c.ownerID))
		if err != nil {
			t.Fatalf("ListTasks 失败: %v", err)
		}
		return resp.Msg.GetTasks()
	}
	if initTasks := listTasks(); len(initTasks) != 0 {
		t.Fatalf("未带 initial_task_body 拉起 Worker 不应生成任务卡，实际: %+v", initTasks)
	}

	// 1. 规则 1：模拟一键开干/手动拉起带 initial_task_body 的 Coordinator -> 自动落盘 IN_PROGRESS 权威任务卡并关联初始消息 URI。
	coordResp, err := c.lifeCli.StartAgent(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.StartAgentRequest{
		OpKey:           c.nextOpKey(c.authorityID+"/swarm/"+swarmID, "start-coord-with-task"),
		SwarmId:         swarmID,
		NodeId:          c.nodeAID,
		Harness:         "codex",
		Role:            "coordinator",
		Name:            "lead-coord",
		InitialTaskBody: "## [启动任务] 统筹全自动任务看板验证\n请调度子 Worker 并验收交付",
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil {
		t.Fatalf("StartAgent(lead-coord) 失败: %v", err)
	}
	coord := coordResp.Msg.GetAgent()
	coordIDRef.Store(coord.GetAgentId())
	close(coordReady)

	// 2. 等待：
	//    - Coordinator 的启动卡可见（IN_PROGRESS，workstream=coordinator）；
	//    - Coordinator 通过 swarm_ctl(add) 拉起的 spawn-worker 自动入板且回 DONE 自动推进至 DONE；
	//    - Coordinator @mention-worker 派单自动派生 auto_msg_* IN_PROGRESS 卡。
	var mentionAutoTaskID string
	c.waitUntil("启动卡 / swarm_ctl 子卡 DONE / @worker 派生 IN_PROGRESS 卡全部就位", 15*time.Second, func() bool {
		if v := workerErr.Load(); v != nil {
			return true
		}
		spawnWorkerID, _ := spawnedWorkerIDRef.Load().(string)
		if spawnWorkerID == "" || !mentionDispatched.Load() {
			return false
		}
		tasks := listTasks()
		var hasCoordTask, hasSpawnDone, hasMentionInProgress bool
		for _, item := range tasks {
			switch item.GetAssigneeAgentId() {
			case coord.GetAgentId():
				if item.GetTitle() == "统筹全自动任务看板验证" &&
					item.GetWorkstream() == "coordinator" &&
					item.GetStatus() == nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_IN_PROGRESS &&
					item.GetSourceEventUri() != "" {
					hasCoordTask = true
				}
			case spawnWorkerID:
				if item.GetTitle() == "审查任务同步链路" &&
					item.GetWorkstream() == "verifier" &&
					item.GetStatus() == nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE &&
					item.GetSourceEventUri() != "" &&
					item.GetResultEventUri() != "" {
					hasSpawnDone = true
				}
			case mentionWorker.GetAgentId():
				if strings.HasPrefix(item.GetTaskId(), "auto_msg_"+swarmID+"_") &&
					item.GetTitle() == "补充回归用例" &&
					item.GetWorkstream() == "auto" &&
					item.GetStatus() == nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_IN_PROGRESS &&
					item.GetSourceEventUri() != "" {
					hasMentionInProgress = true
					mentionAutoTaskID = item.GetTaskId()
				}
			}
		}
		return hasCoordTask && hasSpawnDone && hasMentionInProgress
	})
	if v := workerErr.Load(); v != nil {
		t.Fatalf("场景 14 Worker MCP 执行失败: %v", v)
	}

	// 3. 放行 mention-worker 回复 DONE -> 自动将 auto_msg_* 推进至 DONE 并写入 result_event_uri！
	close(releaseMentionDone)
	c.waitUntil("mention-worker DONE 自动推进派生卡至 DONE", 10*time.Second, func() bool {
		if v := workerErr.Load(); v != nil {
			return true
		}
		for _, item := range listTasks() {
			if item.GetTaskId() == mentionAutoTaskID &&
				item.GetStatus() == nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE &&
				item.GetResultEventUri() != "" {
				return true
			}
		}
		return false
	})
	if v := workerErr.Load(); v != nil {
		t.Fatalf("mention-worker 执行异常: %v", v)
	}

	// 4. 人类在主频道唤醒无前置卡的 orphan-worker，其以 [DONE] 前缀交付 -> 自动生成 auto_done_* 已完成交付卡！
	c.postMessage(ctx, scopeRef, "请直接回报历史遗留审查结论", orphanWorker.GetAgentId())
	var orphanAutoTaskID string
	c.waitUntil("无前置卡 orphan-worker [DONE] 自动派生已完成交付卡", 10*time.Second, func() bool {
		if v := workerErr.Load(); v != nil {
			return true
		}
		for _, item := range listTasks() {
			if item.GetAssigneeAgentId() == orphanWorker.GetAgentId() &&
				strings.HasPrefix(item.GetTaskId(), "auto_done_"+swarmID+"_") &&
				item.GetStatus() == nervv1alpha1.SwarmTaskStatus_SWARM_TASK_STATUS_DONE &&
				item.GetWorkstream() == "deliverable" &&
				item.GetTitle() == "历史无前置卡交付审查报告" &&
				item.GetSourceEventUri() != "" &&
				item.GetResultEventUri() == item.GetSourceEventUri() {
				orphanAutoTaskID = item.GetTaskId()
				return true
			}
		}
		return false
	})
	if v := workerErr.Load(); v != nil {
		t.Fatalf("orphan-worker 执行异常: %v", v)
	}

	// 5. 人类调用 UpdateTask 覆盖自动派生卡，随后整库 RebuildProjection 验证 100% 确定性重建且无重复卡片！
	targetScope := c.authorityID + "/swarm/" + swarmID
	updResp, err := c.taskCli.UpdateTask(ctx, withIdentity(connect.NewRequest(&nervv1alpha1.UpdateTaskRequest{
		OpKey:    c.nextOpKey(targetScope, "upd-derived-s14"),
		SwarmId:  swarmID,
		TaskId:   mentionAutoTaskID,
		Title:    "补充回归用例（已人工验收）",
		Priority: nervv1alpha1.SwarmTaskPriority_SWARM_TASK_PRIORITY_HIGH,
	}), c.authorityID, c.subjectID, c.ownerID))
	if err != nil || updResp.Msg.GetResult().GetStatus() != nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED {
		t.Fatalf("UpdateTask 修改派生卡失败: resp=%+v err=%v", updResp, err)
	}

	beforeTasks := listTasks()
	if len(beforeTasks) != 4 {
		t.Fatalf("全流程应精确产出 4 张任务卡（无重复派生），实际 %d: %+v", len(beforeTasks), beforeTasks)
	}
	if orphanAutoTaskID == "" || mentionAutoTaskID == "" {
		t.Fatalf("缺少派生任务 ID: mention=%q orphan=%q", mentionAutoTaskID, orphanAutoTaskID)
	}

	swarmSK := &nervv1.StreamKey{
		AuthorityId: c.authorityID,
		ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
		ScopeId:     swarmID,
		HomeEpoch:   1,
	}
	if err := c.hub.Collab.RebuildProjection(ctx, []*nervv1.StreamKey{swarmSK}); err != nil {
		t.Fatalf("RebuildProjection 失败: %v", err)
	}
	afterTasks := listTasks()
	if len(afterTasks) != len(beforeTasks) {
		t.Fatalf("重建后任务数不一致: got=%d want=%d", len(afterTasks), len(beforeTasks))
	}
	for i := range beforeTasks {
		if !proto.Equal(beforeTasks[i], afterTasks[i]) {
			t.Fatalf("RebuildProjection 后第 %d 张任务不一致:\n重建前: %+v\n重建后: %+v", i, beforeTasks[i], afterTasks[i])
		}
	}
}



