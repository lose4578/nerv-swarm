package clitui

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
)

// nodeJoinCredentialsFile 与 nervd node 读取的 <data-dir>/node-join.json 保持完全一致结构（0600）。
type nodeJoinCredentialsFile struct {
	HubHTTPURL         string   `json:"hub_http_url"`
	AuthorityID        string   `json:"authority_id"`
	AuthorityName      string   `json:"authority_name,omitempty"`
	OwnerID            string   `json:"owner_id"`
	NodeID             string   `json:"node_id"`
	HubNATSURL         string   `json:"hub_nats_url"`
	HubJSDomain        string   `json:"hub_js_domain"`
	NATSUser           string   `json:"nats_user,omitempty"`
	NATSPass           string   `json:"nats_pass,omitempty"`
	NATSCAPEMFile      string   `json:"nats_ca_file,omitempty"`
	Socks5ProxyURL     string   `json:"socks5_proxy_url,omitempty"`
	HubVerifyPubKeyHex string   `json:"hub_verify_pub_key_hex,omitempty"`
	Track              string   `json:"track,omitempty"`
	AllowedSwarms      []string `json:"allowed_swarms,omitempty"`
	JoinedAt           string   `json:"joined_at"`
}

func defaultNodeDataDir() string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return filepath.Join(os.TempDir(), "nerv-node")
	}
	return filepath.Join(home, ".local", "state", "nerv", "node")
}

// runNodeToken 派发 `nervctl node token create|list|revoke`。
func (a *App) runNodeToken(ctx context.Context, g *GlobalConfig, args []string) error {
	if len(args) == 0 {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "node token 缺少子命令", "支持: create | list | revoke", "")
	}
	switch args[0] {
	case "create":
		return a.runNodeTokenCreate(ctx, g, args[1:])
	case "list":
		return a.runNodeTokenList(ctx, g, args[1:])
	case "revoke":
		return a.runNodeTokenRevoke(ctx, g, args[1:])
	default:
		return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("未知 node token 子命令: %s", args[0]), "支持: create | list | revoke", "")
	}
}

func (a *App) runNodeTokenCreate(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("node token create")
	bindGlobalFlags(fs, g, true)
	var ttlSeconds uint64
	var nodeID, trackRaw, allowedSwarmsRaw, hubEndpointHint, ownerID string
	fs.Uint64Var(&ttlSeconds, "ttl", 900, "令牌有效期（秒，默认 900）")
	fs.StringVar(&nodeID, "node-id", "", "建议接入的节点 ID")
	fs.StringVar(&trackRaw, "track", "user_owned", "建议节点轨道（user_owned|tagged|temporary）")
	fs.StringVar(&allowedSwarmsRaw, "allowed-swarms", "", "逗号分隔的允许接入 Swarm 列表")
	fs.StringVar(&hubEndpointHint, "hub-endpoint", "", "写入入网命令的 Hub HTTP 地址提示")
	fs.StringVar(&ownerID, "owner-id", "", "可选主权者 ID（默认取当前认证主体）")
	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}

	track, err := parseNodeTrack(trackRaw)
	if err != nil {
		return err
	}
	if strings.TrimSpace(hubEndpointHint) == "" &&
		(strings.HasPrefix(g.Endpoint, "http://") || strings.HasPrefix(g.Endpoint, "https://")) {
		hubEndpointHint = g.Endpoint
	}

	opKey, err := g.NewOpKey(fmt.Sprintf("%s/mesh/join-token", g.Issuer))
	if err != nil {
		return err
	}
	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.NodeJoin.CreateJoinToken(ctx, connect.NewRequest(&nervv1alpha1.CreateJoinTokenRequest{
		OpKey:           opKey,
		OwnerId:         ownerID,
		TtlSeconds:      ttlSeconds,
		SuggestedNodeId: nodeID,
		SuggestedTrack:  track,
		AllowedSwarms:   splitCSV(allowedSwarmsRaw),
		HubEndpointHint: hubEndpointHint,
	}))
	if err != nil {
		return ErrorFromRPC(err, FormatOpKey(opKey))
	}
	if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
		return cliErr
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	expStr := ""
	if ts := resp.Msg.GetExpiresAt(); ts != nil {
		expStr = ts.AsTime().UTC().Format(time.RFC3339)
	}
	return WriteKV(a.IO.Out, [][2]string{
		{"Token ID", resp.Msg.GetTokenId()},
		{"Join Token", resp.Msg.GetJoinToken()},
		{"过期时间", expStr},
		{"入网命令", resp.Msg.GetJoinCommand()},
	})
}

func (a *App) runNodeTokenList(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("node token list")
	bindGlobalFlags(fs, g, true)
	var ownerID string
	var includeInactive bool
	fs.StringVar(&ownerID, "owner-id", "", "按主权者过滤")
	fs.BoolVar(&includeInactive, "include-inactive", false, "包含已使用、已吊销与已过期令牌")
	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.NodeJoin.ListJoinTokens(ctx, connect.NewRequest(&nervv1alpha1.ListJoinTokensRequest{
		OwnerId:         ownerID,
		IncludeInactive: includeInactive,
	}))
	if err != nil {
		return ErrorFromRPC(err, "")
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	rows := make([][]string, 0, len(resp.Msg.GetTokens()))
	for _, t := range resp.Msg.GetTokens() {
		expStr := ""
		if ts := t.GetExpiresAt(); ts != nil {
			expStr = ts.AsTime().UTC().Format(time.RFC3339)
		}
		rows = append(rows, []string{
			t.GetTokenId(),
			t.GetOwnerId(),
			t.GetState().String(),
			t.GetSuggestedNodeId(),
			t.GetConsumedByNodeId(),
			expStr,
		})
	}
	return WriteTable(a.IO.Out, []string{"TOKEN_ID", "OWNER", "STATE", "SUGGESTED_NODE", "CONSUMED_BY", "EXPIRES_AT"}, rows)
}

func (a *App) runNodeTokenRevoke(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("node token revoke")
	bindGlobalFlags(fs, g, true)
	var reason string
	fs.StringVar(&reason, "reason", "", "吊销原因")
	pos, err := parseFlagsInterleaved(fs, args)
	if err != nil {
		return err
	}
	if len(pos) == 0 || strings.TrimSpace(pos[0]) == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "node token revoke 缺少 <token-id>", "用法: nervctl node token revoke <token-id> [--reason <原因>]", "")
	}
	tokenID := strings.TrimSpace(pos[0])
	opKey, err := g.NewOpKey(fmt.Sprintf("%s/mesh/join-token/%s", g.Issuer, tokenID))
	if err != nil {
		return err
	}
	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.NodeJoin.RevokeJoinToken(ctx, connect.NewRequest(&nervv1alpha1.RevokeJoinTokenRequest{
		OpKey:   opKey,
		TokenId: tokenID,
		Reason:  reason,
	}))
	if err != nil {
		return ErrorFromRPC(err, FormatOpKey(opKey))
	}
	if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
		return cliErr
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	return WriteKV(a.IO.Out, [][2]string{
		{"状态", resp.Msg.GetResult().GetStatus().String()},
		{"Token ID", resp.Msg.GetToken().GetTokenId()},
		{"令牌状态", resp.Msg.GetToken().GetState().String()},
	})
}

// runNodeJoin 实现 `nervctl node join --hub <url> --token <tok> [--node-id ...] [--data-dir ...] [--start]`：
// 调用 ExchangeJoinToken 原子落盘 node-join.json（0600，含可选 hub-nats-ca.pem），加 --start 自动拉起 nervd node。
func (a *App) runNodeJoin(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("node join")
	bindGlobalFlags(fs, g, true)
	var hubURL, token, nodeID, dataDir, nervdBin string
	var startDaemon bool
	fs.StringVar(&hubURL, "hub", "", "Hub HTTP 入口地址（如 http://hub:7420）")
	fs.StringVar(&token, "token", "", "一次性入网令牌（njt_...）")
	fs.StringVar(&nodeID, "node-id", "", "可选节点 ID（留空时采用令牌建议 ID 或本机主机名）")
	fs.StringVar(&dataDir, "data-dir", defaultNodeDataDir(), "Node 持久化数据目录")
	fs.BoolVar(&startDaemon, "start", false, "落盘凭据后自动后台拉起 nervd node")
	fs.StringVar(&nervdBin, "nervd-bin", os.Getenv("NERVD_BIN"), "nervd 可执行文件路径（仅 --start 使用）")
	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}

	hubURL = strings.TrimRight(strings.TrimSpace(hubURL), "/")
	if hubURL == "" && (strings.HasPrefix(g.Endpoint, "http://") || strings.HasPrefix(g.Endpoint, "https://")) {
		hubURL = strings.TrimRight(strings.TrimSpace(g.Endpoint), "/")
	}
	token = strings.TrimSpace(token)
	if hubURL == "" || token == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "node join 必须提供 --hub <url> 与 --token <tok>", "用法: nervctl node join --hub <url> --token <tok> [--node-id <id>] [--data-dir <dir>] [--start]", "")
	}

	joinCfg := *g
	joinCfg.Endpoint = hubURL
	c, err := a.clients(joinCfg)
	if err != nil {
		return err
	}

	hostname, _ := os.Hostname()
	resp, err := c.NodeJoin.ExchangeJoinToken(ctx, connect.NewRequest(&nervv1alpha1.ExchangeJoinTokenRequest{
		JoinToken: token,
		NodeId:    strings.TrimSpace(nodeID),
		Hostname:  hostname,
		Os:        runtime.GOOS,
		Arch:      runtime.GOARCH,
	}))
	if err != nil {
		return ErrorFromRPC(err, "")
	}

	joinFile, caFile, err := writeNodeJoinCredsFiles(dataDir, hubURL, g.Socks5, resp.Msg)
	if err != nil {
		return NewCLIError(ExitUnknown, "unknown", err.Error(), "请检查 --data-dir 目录写权限", dataDir)
	}

	var startedPID int
	if startDaemon {
		pid, lErr := launchNodeDaemon(nervdBin, dataDir, g.Socks5)
		if lErr != nil {
			return lErr
		}
		startedPID = pid
	}

	type joinOutput struct {
		NodeID        string `json:"node_id"`
		AuthorityID   string `json:"authority_id"`
		AuthorityName string `json:"authority_name,omitempty"`
		OwnerID       string `json:"owner_id"`
		HubHTTPURL    string `json:"hub_http_url"`
		HubNATSURL    string `json:"hub_nats_url"`
		HubJSDomain   string `json:"hub_js_domain"`
		NodeState     string `json:"node_state"`
		JoinFile      string `json:"join_file"`
		CAFile        string `json:"ca_file,omitempty"`
		Started       bool   `json:"started"`
		PID           int    `json:"pid,omitempty"`
	}
	out := joinOutput{
		NodeID:        resp.Msg.GetNodeId(),
		AuthorityID:   resp.Msg.GetAuthorityId(),
		AuthorityName: resp.Msg.GetAuthorityName(),
		OwnerID:       resp.Msg.GetOwnerId(),
		HubHTTPURL:    hubURL,
		HubNATSURL:    resp.Msg.GetHubNatsUrl(),
		HubJSDomain:   resp.Msg.GetHubJsDomain(),
		NodeState:     resp.Msg.GetNodeState().String(),
		JoinFile:      joinFile,
		CAFile:        caFile,
		Started:       startDaemon,
		PID:           startedPID,
	}

	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, out)
	}
	pairs := [][2]string{
		{"节点 ID", out.NodeID},
		{"权威域", fmt.Sprintf("%s (%s)", out.AuthorityName, out.AuthorityID)},
		{"主权者", out.OwnerID},
		{"节点状态", out.NodeState},
		{"Hub NATS", out.HubNATSURL},
		{"凭据文件", out.JoinFile},
	}
	if out.CAFile != "" {
		pairs = append(pairs, [2]string{"TLS CA 文件", out.CAFile})
	}
	if out.Started {
		pairs = append(pairs, [2]string{"节点守护进程", fmt.Sprintf("已启动 (PID=%d)", out.PID)})
	} else {
		pairs = append(pairs, [2]string{"启动命令", fmt.Sprintf("nervd node --data-dir %s", dataDir)})
	}
	if resp.Msg.GetNodeState() == nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_PENDING {
		pairs = append(pairs, [2]string{"审批提示", fmt.Sprintf("nervctl node approve %s", out.NodeID)})
	}
	return WriteKV(a.IO.Out, pairs)
}

// runNodeStateAction 实现 `nervctl node approve|quarantine|revoke <node-id>` -> MeshService.UpdateNodeState。
// 若返回 pending_card_id，清晰打印卡号、短码指引与 nervctl device sign 命令。
func (a *App) runNodeStateAction(ctx context.Context, g *GlobalConfig, targetState nervv1.NodeLifecycleState, args []string) error {
	actionName := "update"
	switch targetState {
	case nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE:
		actionName = "approve"
	case nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_QUARANTINED:
		actionName = "quarantine"
	case nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_REVOKED:
		actionName = "revoke"
	}

	fs := newFlagSet("node " + actionName)
	bindGlobalFlags(fs, g, true)
	var expectedEpoch uint64
	var allowedSwarmsRaw, resourceOwner, billingPayer string
	fs.Uint64Var(&expectedEpoch, "expected-epoch", 0, "期望的 node_state_epoch（可选乐观锁）")
	fs.StringVar(&allowedSwarmsRaw, "allowed-swarms", "", "逗号分隔的允许 Swarm 列表")
	fs.StringVar(&resourceOwner, "resource-owner", "", "共享基建资源负责人")
	fs.StringVar(&billingPayer, "billing-payer", "", "计费主体")
	pos, err := parseFlagsInterleaved(fs, args)
	if err != nil {
		return err
	}
	if len(pos) == 0 || strings.TrimSpace(pos[0]) == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("node %s 缺少 <node-id>", actionName), fmt.Sprintf("用法: nervctl node %s <node-id>", actionName), "")
	}
	nodeID := strings.TrimSpace(pos[0])
	opKey, err := g.NewOpKey(fmt.Sprintf("%s/node/%s", g.Issuer, nodeID))
	if err != nil {
		return err
	}
	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.Mesh.UpdateNodeState(ctx, connect.NewRequest(&nervv1.UpdateNodeStateRequest{
		OpKey:                  opKey,
		NodeId:                 nodeID,
		TargetState:            targetState,
		ExpectedNodeStateEpoch: expectedEpoch,
		AllowedSwarms:          splitCSV(allowedSwarmsRaw),
		ResourceOwner:          resourceOwner,
		BillingPayer:           billingPayer,
	}))
	if err != nil {
		return ErrorFromRPC(err, FormatOpKey(opKey))
	}
	if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
		return cliErr
	}

	cardID := strings.TrimSpace(resp.Msg.GetPendingCardId())
	var shortCode, authorityName, signCmd, showCmd string
	if cardID != "" {
		showCmd = fmt.Sprintf("nervctl inbox show %s", cardID)
		if cardResp, cErr := c.Inbox.GetCard(ctx, connect.NewRequest(&nervv1.GetCardRequest{CardId: cardID})); cErr == nil && cardResp.Msg.GetCard() != nil {
			card := cardResp.Msg.GetCard()
			shortCode = card.GetShortCode()
			authorityName = card.GetAuthorityName()
			if shortCode != "" {
				showCmd = fmt.Sprintf("nervctl inbox show --short-code %s", shortCode)
			}
		}
		if authorityName != "" {
			signCmd = fmt.Sprintf("nervctl device sign --authority %q --card %s --option approve", authorityName, cardID)
		} else {
			signCmd = fmt.Sprintf("nervctl device sign --card %s --option approve", cardID)
		}
	}

	type stateActionOutput struct {
		Status         string `json:"status"`
		NodeID         string `json:"node_id"`
		NodeState      string `json:"node_state"`
		NodeStateEpoch uint64 `json:"node_state_epoch"`
		PendingCardID  string `json:"pending_card_id,omitempty"`
		ShortCode      string `json:"short_code,omitempty"`
		AuthorityName  string `json:"authority_name,omitempty"`
		ShowCommand    string `json:"show_command,omitempty"`
		SignCommand    string `json:"sign_command,omitempty"`
	}
	out := stateActionOutput{
		Status:         resp.Msg.GetResult().GetStatus().String(),
		NodeID:         nodeID,
		NodeState:      resp.Msg.GetNode().GetState().String(),
		NodeStateEpoch: resp.Msg.GetNode().GetNodeStateEpoch(),
		PendingCardID:  cardID,
		ShortCode:      shortCode,
		AuthorityName:  authorityName,
		ShowCommand:    showCmd,
		SignCommand:    signCmd,
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, out)
	}
	pairs := [][2]string{
		{"操作状态", out.Status},
		{"节点 ID", out.NodeID},
		{"当前状态", out.NodeState},
		{"状态代次", strconv.FormatUint(out.NodeStateEpoch, 10)},
	}
	if cardID != "" {
		pairs = append(pairs, [2]string{"待签字卡号", cardID})
		if shortCode != "" {
			pairs = append(pairs, [2]string{"短码指引", fmt.Sprintf("%s（核对命令: %s）", shortCode, showCmd)})
		} else {
			pairs = append(pairs, [2]string{"查看卡片", showCmd})
		}
		pairs = append(pairs, [2]string{"设备签字命令", signCmd})
	}
	return WriteKV(a.IO.Out, pairs)
}

func writeNodeJoinCredsFiles(dataDir, hubHTTP, socks5 string, msg *nervv1alpha1.ExchangeJoinTokenResponse) (string, string, error) {
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return "", "", fmt.Errorf("创建目录 %s 失败: %w", dataDir, err)
	}
	var caFile string
	if pem := msg.GetNatsCaPem(); len(pem) > 0 {
		caFile = filepath.Join(dataDir, "hub-nats-ca.pem")
		if err := writeFileAtomicMode0600(caFile, pem); err != nil {
			return "", "", fmt.Errorf("写入 %s 失败: %w", caFile, err)
		}
	}
	creds := nodeJoinCredentialsFile{
		HubHTTPURL:         hubHTTP,
		AuthorityID:        msg.GetAuthorityId(),
		AuthorityName:      msg.GetAuthorityName(),
		OwnerID:            msg.GetOwnerId(),
		NodeID:             msg.GetNodeId(),
		HubNATSURL:         msg.GetHubNatsUrl(),
		HubJSDomain:        msg.GetHubJsDomain(),
		NATSUser:           msg.GetNatsUser(),
		NATSPass:           msg.GetNatsPass(),
		NATSCAPEMFile:      caFile,
		Socks5ProxyURL:     strings.TrimSpace(socks5),
		HubVerifyPubKeyHex: hex.EncodeToString(msg.GetHubVerifyPubKey()),
		Track:              msg.GetTrack().String(),
		AllowedSwarms:      append([]string(nil), msg.GetAllowedSwarms()...),
		JoinedAt:           time.Now().UTC().Format(time.RFC3339),
	}
	raw, err := json.MarshalIndent(creds, "", "  ")
	if err != nil {
		return "", "", err
	}
	joinFile := filepath.Join(dataDir, "node-join.json")
	if err := writeFileAtomicMode0600(joinFile, append(raw, '\n')); err != nil {
		return "", "", fmt.Errorf("原子落盘 %s 失败: %w", joinFile, err)
	}
	return joinFile, caFile, nil
}

func writeFileAtomicMode0600(path string, data []byte) error {
	tmp := path + ".tmp." + uuid.NewString()[:8]
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Chmod(tmp, 0o600); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}

func launchNodeDaemon(explicitBin, dataDir, socks5 string) (int, error) {
	resolved, err := resolveNervdBinary(explicitBin)
	if err != nil {
		target := explicitBin
		if target == "" {
			target = "nervd"
		}
		return 0, NewCLIError(
			ExitPreconditionFailed,
			"precondition_failed",
			fmt.Sprintf("未找到守护进程可执行文件 %q: %v", target, err),
			"请先安装/构建 nervd，或通过 --nervd-bin / NERVD_BIN 指定路径",
			"",
		)
	}
	devNull, err := os.OpenFile(os.DevNull, os.O_RDONLY, 0)
	if err != nil {
		return 0, err
	}
	defer devNull.Close()

	logPath := filepath.Join(dataDir, "nervd-node.log")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return 0, fmt.Errorf("打开节点日志文件失败: %w", err)
	}
	defer logFile.Close()

	cmdArgs := []string{"node", "--data-dir", dataDir}
	if s := strings.TrimSpace(socks5); s != "" {
		cmdArgs = append(cmdArgs, "--socks5", s)
	}
	cmd := exec.Command(resolved, cmdArgs...)
	cmd.Stdin = devNull
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.SysProcAttr = detachSysProcAttr()
	if err := cmd.Start(); err != nil {
		return 0, fmt.Errorf("拉起 nervd node 失败: %w", err)
	}
	pid := cmd.Process.Pid
	_ = writeDaemonPID(filepath.Join(dataDir, "nervd-node.pid"), pid)
	_ = cmd.Process.Release()
	return pid, nil
}

func parseNodeTrack(raw string) (nervv1.NodeTrack, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "user_owned", "user-owned":
		return nervv1.NodeTrack_NODE_TRACK_USER_OWNED, nil
	case "tagged":
		return nervv1.NodeTrack_NODE_TRACK_TAGGED, nil
	case "temporary":
		return nervv1.NodeTrack_NODE_TRACK_TEMPORARY, nil
	default:
		return nervv1.NodeTrack_NODE_TRACK_UNSPECIFIED, NewCLIError(
			ExitInvalidArgument,
			"invalid_argument",
			fmt.Sprintf("不支持的节点轨道 %q", raw),
			"可选值: user_owned | tagged | temporary",
			"",
		)
	}
}
