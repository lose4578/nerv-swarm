package clitui

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// DeviceKeyFile 保存本机独立设备 Ed25519 密钥对与设备标识（权限 0600）。
type DeviceKeyFile struct {
	DeviceID      string `json:"device_id"`
	PublicKeyHex  string `json:"public_key_hex"`
	PrivateKeyHex string `json:"private_key_hex"`
	CreatedAt     string `json:"created_at"`
}

// BuildDeviceSignPayload 按规范拼接待签字载荷：action_digest || nonce。
func BuildDeviceSignPayload(actionDigest, nonce []byte) []byte {
	payload := make([]byte, 0, len(actionDigest)+len(nonce))
	payload = append(payload, actionDigest...)
	payload = append(payload, nonce...)
	return payload
}

// VerifyDeviceSignature 使用 Ed25519 公钥校验 action_digest || nonce 签名。
func VerifyDeviceSignature(pub ed25519.PublicKey, actionDigest, nonce, sig []byte) bool {
	if len(pub) != ed25519.PublicKeySize || len(sig) != ed25519.SignatureSize {
		return false
	}
	return ed25519.Verify(pub, BuildDeviceSignPayload(actionDigest, nonce), sig)
}

func resolveHomeDir(override string) (string, error) {
	if strings.TrimSpace(override) != "" {
		return override, nil
	}
	h, err := os.UserHomeDir()
	if err != nil || h == "" {
		return "", NewCLIError(ExitInvalidArgument, "invalid_argument", "无法定位用户主目录", "请显式传入 --home <dir>", "")
	}
	return h, nil
}

func deviceKeyPath(homeDir string) string {
	return filepath.Join(homeDir, ".nerv", "device.json")
}

func loadDeviceKey(homeDir string) (*DeviceKeyFile, ed25519.PrivateKey, error) {
	p := deviceKeyPath(homeDir)
	b, err := os.ReadFile(p)
	if err != nil {
		return nil, nil, NewCLIError(ExitNotFound, "not_found", fmt.Sprintf("未找到设备密钥文件 %s: %v", p, err), "请先执行 nervctl device init 初始化 Ed25519 设备密钥", "")
	}
	var kf DeviceKeyFile
	if err := json.Unmarshal(b, &kf); err != nil {
		return nil, nil, NewCLIError(ExitRecoveryRequired, "local_state_lost", fmt.Sprintf("设备密钥文件损坏: %v", err), "请核查并重新执行设备引导登记", "")
	}
	privBytes, err := hex.DecodeString(kf.PrivateKeyHex)
	if err != nil || len(privBytes) != ed25519.PrivateKeySize {
		return nil, nil, NewCLIError(ExitRecoveryRequired, "local_state_lost", "设备私钥格式非法", "请重新初始化设备密钥", "")
	}
	return &kf, ed25519.PrivateKey(privBytes), nil
}

// runInbox 派发 `nervctl inbox list|show|answer`。
func (a *App) runInbox(ctx context.Context, g *GlobalConfig, args []string) error {
	if len(args) == 0 {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "inbox 缺少子命令", "支持: list | show | answer", "")
	}
	switch args[0] {
	case "list":
		return a.runInboxList(ctx, g, args[1:])
	case "show":
		return a.runInboxShow(ctx, g, args[1:])
	case "answer":
		return a.runInboxAnswer(ctx, g, args[1:])
	default:
		return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("未知 inbox 子命令: %s", args[0]), "支持: list | show | answer", "")
	}
}

func (a *App) runInboxList(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("inbox list")
	bindGlobalFlags(fs, g, true)
	var includeResolved bool
	fs.BoolVar(&includeResolved, "include-resolved", false, "包含已决条目")
	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.Inbox.ListInbox(ctx, connect.NewRequest(&nervv1.ListInboxRequest{
		ClientId:        g.ClientID,
		IncludeResolved: includeResolved,
	}))
	if err != nil {
		return ErrorFromRPC(err, "")
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	rows := make([][]string, 0, len(resp.Msg.GetItems()))
	for _, it := range resp.Msg.GetItems() {
		card := it.GetCard()
		rows = append(rows, []string{
			it.GetItemId(),
			it.GetKind().String(),
			card.GetCardId(),
			card.GetState().String(),
			card.GetActionType(),
			strconv.FormatBool(it.GetSeen()),
		})
	}
	return WriteTable(a.IO.Out, []string{"ITEM_ID", "KIND", "CARD_ID", "STATE", "ACTION", "SEEN"}, rows)
}

func (a *App) runInboxShow(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("inbox show")
	bindGlobalFlags(fs, g, true)
	var shortCode string
	fs.StringVar(&shortCode, "short-code", "", "按 SSH Device-Code 短码查询")
	pos, err := parseFlagsInterleaved(fs, args)
	if err != nil {
		return err
	}
	cardID := ""
	if len(pos) > 0 {
		cardID = pos[0]
	}
	if cardID == "" && shortCode == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "inbox show 需提供 <card_id> 或 --short-code", "用法: nervctl inbox show <card_id>", "")
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.Inbox.GetCard(ctx, connect.NewRequest(&nervv1.GetCardRequest{
		CardId:    cardID,
		ShortCode: shortCode,
	}))
	if err != nil {
		return ErrorFromRPC(err, cardID)
	}
	card := resp.Msg.GetCard()
	isLocalOnly := card.GetLocalTrustOnly() || card.GetRequiredPresence() == nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY

	type paramView struct {
		Label    string `json:"label"`
		OldValue string `json:"old_value,omitempty"`
		NewValue string `json:"new_value,omitempty"`
		Critical bool   `json:"critical,omitempty"`
	}
	type cardShowView struct {
		CardID                  string      `json:"card_id"`
		CardRev                 uint64      `json:"card_rev"`
		State                   string      `json:"state"`
		ActionType              string      `json:"action_type"`
		AuthorityID             string      `json:"authority_id"`
		AuthorityName           string      `json:"authority_name"`
		ShortCode               string      `json:"short_code,omitempty"`
		ActionDigestHex         string      `json:"action_digest"`
		RequiredPresence        string      `json:"required_presence"`
		LocalTrustOnly          bool        `json:"local_trust_only"`
		LocalTrustOnlyNotice    string      `json:"local_trust_only_notice,omitempty"`
		RenderedParams          []paramView `json:"rendered_params,omitempty"`
		OperatorSummaryUnsigned string      `json:"operator_summary_unsigned,omitempty"`
		OperatorSummaryWarning  string      `json:"operator_summary_warning,omitempty"`
	}

	view := cardShowView{
		CardID:           card.GetCardId(),
		CardRev:          card.GetCardRev(),
		State:            card.GetState().String(),
		ActionType:       card.GetActionType(),
		AuthorityID:      card.GetAuthorityId(),
		AuthorityName:    card.GetAuthorityName(),
		ShortCode:        card.GetShortCode(),
		ActionDigestHex:  hex.EncodeToString(card.GetActionDigest()),
		RequiredPresence: card.GetRequiredPresence().String(),
		LocalTrustOnly:   isLocalOnly,
	}
	if isLocalOnly {
		view.LocalTrustOnlyNotice = "LOCAL_TRUST_ONLY：当前卡片处于本机同 UID 信任域，对本机同 UID Agent 无防护"
	}
	for _, p := range card.GetRenderedParams() {
		view.RenderedParams = append(view.RenderedParams, paramView{
			Label:    p.GetLabel(),
			OldValue: p.GetOldValue(),
			NewValue: p.GetNewValue(),
			Critical: p.GetCritical(),
		})
	}
	if card.GetOperatorSummaryUnsigned() != "" {
		view.OperatorSummaryUnsigned = card.GetOperatorSummaryUnsigned()
		view.OperatorSummaryWarning = "未签名 Operator 附注（未纳入 action_digest，不可作为签字依据）"
	}

	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, view)
	}
	pairs := [][2]string{
		{"Card ID", view.CardID},
		{"Card Rev", strconv.FormatUint(view.CardRev, 10)},
		{"状态", view.State},
		{"动作类型", view.ActionType},
		{"权威域", fmt.Sprintf("%s (%s)", view.AuthorityName, view.AuthorityID)},
		{"Action Digest", view.ActionDigestHex},
		{"要求在场等级", view.RequiredPresence},
	}
	if isLocalOnly {
		pairs = append(pairs, [2]string{"信任告警", view.LocalTrustOnlyNotice})
	}
	for _, p := range view.RenderedParams {
		pairs = append(pairs, [2]string{"已签参数/" + p.Label, fmt.Sprintf("%s -> %s", p.OldValue, p.NewValue)})
	}
	if view.OperatorSummaryUnsigned != "" {
		pairs = append(pairs, [2]string{"[未签名 Operator 附注]", view.OperatorSummaryUnsigned + "（" + view.OperatorSummaryWarning + "）"})
	}
	return WriteKV(a.IO.Out, pairs)
}

func (a *App) runInboxAnswer(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("inbox answer")
	bindGlobalFlags(fs, g, true)
	var optionID, answerText, sessionToken string
	var expectedRev uint64
	fs.StringVar(&optionID, "option", "", "决策选项 ID（如 approve / deny / once）")
	fs.StringVar(&answerText, "answer", "", "提问卡（QUESTION）自由文本回答正文（G-26）")
	fs.Uint64Var(&expectedRev, "expected-rev", 0, "期望的 card_rev（默认自动读取卡片当前版本）")
	fs.StringVar(&sessionToken, "session-token", "local-session", "SESSION_ONLY 会话令牌标识")
	pos, err := parseFlagsInterleaved(fs, args)
	if err != nil {
		return err
	}
	if len(pos) == 0 || (optionID == "" && strings.TrimSpace(answerText) == "") {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "inbox answer 需要 <card_id> 与 --option <option_id> 或 --answer <text>", "用法: nervctl inbox answer <card_id> --option <option_id> | --answer <文本>", "")
	}
	cardID := pos[0]
	if strings.TrimSpace(answerText) != "" && optionID == "" {
		c, err := a.clients(*g)
		if err != nil {
			return err
		}
		if expectedRev == 0 {
			cardResp, err := c.Inbox.GetCard(ctx, connect.NewRequest(&nervv1.GetCardRequest{CardId: cardID}))
			if err != nil {
				return err
			}
			expectedRev = cardResp.Msg.GetCard().GetCardRev()
		}
		opKey, err := g.NewOpKey(fmt.Sprintf("%s/inbox/%s", g.Issuer, cardID))
		if err != nil {
			return err
		}
		resp, err := c.Inbox.AnswerQuestion(ctx, connect.NewRequest(&nervv1.AnswerQuestionRequest{
			OpKey:           opKey,
			CardId:          cardID,
			ExpectedCardRev: expectedRev,
			AnswerText:      answerText,
		}))
		if err != nil {
			return err
		}
		if ResolveFormat(*g, a.IO) == FormatJSON {
			return WriteJSON(a.IO.Out, resp.Msg)
		}
		return WriteKV(a.IO.Out, [][2]string{
			{"状态", resp.Msg.GetResult().GetStatus().String()},
			{"卡片状态", resp.Msg.GetCardState().String()},
			{"新版本", strconv.FormatUint(resp.Msg.GetNewCardRev(), 10)},
		})
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	getResp, err := c.Inbox.GetCard(ctx, connect.NewRequest(&nervv1.GetCardRequest{CardId: cardID}))
	if err != nil {
		return ErrorFromRPC(err, cardID)
	}
	card := getResp.Msg.GetCard()
	if expectedRev == 0 {
		expectedRev = card.GetCardRev()
	}

	opKey, err := g.NewOpKey("card:" + card.GetCardId())
	if err != nil {
		return err
	}
	decideResp, err := c.Inbox.DecideCard(ctx, connect.NewRequest(&nervv1.DecideCardRequest{
		OpKey:            opKey,
		CardId:           card.GetCardId(),
		ExpectedCardRev:  expectedRev,
		ActionDigest:     card.GetActionDigest(),
		DecisionOptionId: optionID,
		PresenceProof: &nervv1.PresenceProof{
			Tier:           nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY,
			ChallengeNonce: card.GetNonce(),
			ActionDigest:   card.GetActionDigest(),
			SessionTokenId: sessionToken,
			SignedAt:       timestamppb.Now(),
		},
	}))
	if err != nil {
		return ErrorFromRPC(err, FormatOpKey(opKey))
	}
	if cliErr := CheckOpResult(decideResp.Msg.GetResult()); cliErr != nil {
		return cliErr
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, decideResp.Msg)
	}
	pairs := [][2]string{
		{"Card ID", card.GetCardId()},
		{"新状态", decideResp.Msg.GetCardState().String()},
		{"新版本", strconv.FormatUint(decideResp.Msg.GetNewCardRev(), 10)},
	}
	if card.GetLocalTrustOnly() || card.GetRequiredPresence() == nervv1.PresenceTier_PRESENCE_TIER_SESSION_ONLY {
		pairs = append(pairs, [2]string{"信任告警", "LOCAL_TRUST_ONLY（SESSION_ONLY 对本机同 UID Agent 无防护）"})
	}
	return WriteKV(a.IO.Out, pairs)
}

// runDevice 派发 `nervctl device init|enroll|list|revoke|sign`。
func (a *App) runDevice(ctx context.Context, g *GlobalConfig, args []string) error {
	if len(args) == 0 {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "device 缺少子命令", "支持: init | enroll | list | revoke | sign", "")
	}
	switch args[0] {
	case "init":
		return a.runDeviceInit(g, args[1:])
	case "enroll":
		return a.runDeviceEnroll(ctx, g, args[1:])
	case "list":
		return a.runDeviceList(ctx, g, args[1:])
	case "revoke":
		return a.runDeviceRevoke(ctx, g, args[1:])
	case "sign":
		return a.runDeviceSign(ctx, g, args[1:])
	default:
		return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("未知 device 子命令: %s", args[0]), "支持: init | enroll | list | revoke | sign", "")
	}
}

func (a *App) runDeviceInit(g *GlobalConfig, args []string) error {
	fs := newFlagSet("device init")
	bindGlobalFlags(fs, g, false)
	var homeOverride, deviceID string
	var overwrite bool
	fs.StringVar(&homeOverride, "home", "", "覆写用户主目录")
	fs.StringVar(&deviceID, "device-id", "", "自定义设备 ID（默认自动生成）")
	fs.BoolVar(&overwrite, "overwrite", false, "覆写已有设备密钥")
	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}

	homeDir, err := resolveHomeDir(homeOverride)
	if err != nil {
		return err
	}
	keyPath := deviceKeyPath(homeDir)
	if !overwrite {
		if _, err := os.Stat(keyPath); err == nil {
			return NewCLIError(ExitPreconditionFailed, "precondition_failed", fmt.Sprintf("设备密钥已存在: %s", keyPath), "如需重建请显式传入 --overwrite", "")
		}
	}

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return fmt.Errorf("生成 Ed25519 密钥对失败: %w", err)
	}
	if deviceID == "" {
		id, err := uuid.NewV7()
		if err != nil {
			return err
		}
		deviceID = "dev-" + id.String()[24:]
	}

	kf := DeviceKeyFile{
		DeviceID:      deviceID,
		PublicKeyHex:  hex.EncodeToString(pub),
		PrivateKeyHex: hex.EncodeToString(priv),
		CreatedAt:     time.Now().UTC().Format(time.RFC3339),
	}
	if err := os.MkdirAll(filepath.Dir(keyPath), 0o700); err != nil {
		return fmt.Errorf("创建密钥目录失败: %w", err)
	}
	raw, err := json.MarshalIndent(kf, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(keyPath, append(raw, '\n'), 0o600); err != nil {
		return fmt.Errorf("写入设备密钥失败: %w", err)
	}

	// 严禁输出私钥字段
	type initOutput struct {
		DeviceID     string `json:"device_id"`
		PublicKeyHex string `json:"public_key_hex"`
		KeyPath      string `json:"key_path"`
		CreatedAt    string `json:"created_at"`
	}
	out := initOutput{
		DeviceID:     kf.DeviceID,
		PublicKeyHex: kf.PublicKeyHex,
		KeyPath:      keyPath,
		CreatedAt:    kf.CreatedAt,
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, out)
	}
	return WriteKV(a.IO.Out, [][2]string{
		{"Device ID", out.DeviceID},
		{"Ed25519 公钥", out.PublicKeyHex},
		{"密钥路径", out.KeyPath},
	})
}

func (a *App) runDeviceSign(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("device sign")
	bindGlobalFlags(fs, g, true)
	var homeOverride, cardFlag, authorityFlag, shortCode, optionID string
	fs.StringVar(&homeOverride, "home", "", "覆写用户主目录（用于读取 device.json）")
	fs.StringVar(&cardFlag, "card", "", "目标确认卡 ID（与位置参数 <card_id> 等价）")
	fs.StringVar(&authorityFlag, "authority", "", "期望签字的权威域名称或 ID（不匹配时硬拒防钓鱼）")
	fs.StringVar(&shortCode, "short-code", "", "按 SSH Device-Code 短码定位卡片")
	fs.StringVar(&optionID, "option", "approve", "决策选项 ID")
	pos, err := parseFlagsInterleaved(fs, args)
	if err != nil {
		return err
	}
	cardID := strings.TrimSpace(cardFlag)
	if cardID == "" && len(pos) > 0 {
		cardID = pos[0]
	}
	if cardID == "" && shortCode == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "device sign 必须指定 --card <card_id>、<card_id> 或 --short-code", "用法: nervctl device sign --authority <权威名> --card <card_id> [--option approve]", "")
	}

	homeDir, err := resolveHomeDir(homeOverride)
	if err != nil {
		return err
	}
	kf, priv, err := loadDeviceKey(homeDir)
	if err != nil {
		return err
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	getResp, err := c.Inbox.GetCard(ctx, connect.NewRequest(&nervv1.GetCardRequest{
		CardId:    cardID,
		ShortCode: shortCode,
	}))
	if err != nil {
		return ErrorFromRPC(err, cardID)
	}
	card := getResp.Msg.GetCard()
	// S2-P1-03：若传入 --authority，严格核验卡片权威名或权威 ID 一致，杜绝跨权威钓鱼签字。
	if expAuth := strings.TrimSpace(authorityFlag); expAuth != "" {
		if !strings.EqualFold(expAuth, strings.TrimSpace(card.GetAuthorityName())) &&
			!strings.EqualFold(expAuth, strings.TrimSpace(card.GetAuthorityId())) {
			return NewCLIError(ExitPolicyDenied, "auth_denied",
				fmt.Sprintf("卡片权威域不匹配：期望 %q，实际 authority_name=%q authority_id=%q", expAuth, card.GetAuthorityName(), card.GetAuthorityId()),
				"请核实待签卡片所属权威域后再执行签字", card.GetCardId())
		}
	}
	if len(card.GetActionDigest()) == 0 || len(card.GetNonce()) == 0 {
		return NewCLIError(ExitPreconditionFailed, "precondition_failed", "卡片缺少 action_digest 或 nonce，无法执行设备签字", "请确认卡片处于 OPEN 状态且已由权威端签发挑战", card.GetCardId())
	}

	sig := ed25519.Sign(priv, BuildDeviceSignPayload(card.GetActionDigest(), card.GetNonce()))
	opKey, err := g.NewOpKey("card:" + card.GetCardId())
	if err != nil {
		return err
	}
	decideResp, err := c.Inbox.DecideCard(ctx, connect.NewRequest(&nervv1.DecideCardRequest{
		OpKey:            opKey,
		CardId:           card.GetCardId(),
		ExpectedCardRev:  card.GetCardRev(),
		ActionDigest:     card.GetActionDigest(),
		DecisionOptionId: optionID,
		PresenceProof: &nervv1.PresenceProof{
			Tier:            nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND,
			ChallengeNonce:  card.GetNonce(),
			ActionDigest:    card.GetActionDigest(),
			DeviceId:        kf.DeviceID,
			DeviceSignature: sig,
			SignedAt:        timestamppb.Now(),
		},
	}))
	if err != nil {
		return ErrorFromRPC(err, FormatOpKey(opKey))
	}
	if cliErr := CheckOpResult(decideResp.Msg.GetResult()); cliErr != nil {
		return cliErr
	}

	type signOutput struct {
		CardID          string `json:"card_id"`
		DeviceID        string `json:"device_id"`
		PresenceTier    string `json:"presence_tier"`
		CardState       string `json:"card_state"`
		NewCardRev      uint64 `json:"new_card_rev"`
		ActionDigestHex string `json:"action_digest"`
		SignatureHex    string `json:"signature"`
	}
	out := signOutput{
		CardID:          card.GetCardId(),
		DeviceID:        kf.DeviceID,
		PresenceTier:    nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND.String(),
		CardState:       decideResp.Msg.GetCardState().String(),
		NewCardRev:      decideResp.Msg.GetNewCardRev(),
		ActionDigestHex: hex.EncodeToString(card.GetActionDigest()),
		SignatureHex:    hex.EncodeToString(sig),
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, out)
	}
	return WriteKV(a.IO.Out, [][2]string{
		{"Card ID", out.CardID},
		{"Device ID", out.DeviceID},
		{"在场等级", out.PresenceTier},
		{"新状态", out.CardState},
		{"Action Digest", out.ActionDigestHex},
	})
}

// runSignRequest 实现 `nervctl prepare` / `nervctl sign-request`：
// 安全红线：严格只打印 short_code、authority_name/authority_id、action_digest 与过期时间，严禁打印任何 URL！
func (a *App) runSignRequest(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("sign-request")
	bindGlobalFlags(fs, g, true)
	var actionType, paramsRaw, paramsFile, operatorSummary string
	var expectedRev uint64
	fs.StringVar(&actionType, "action-type", "", "主权动作类型")
	fs.StringVar(&paramsRaw, "params", "", "类型化参数内容")
	fs.StringVar(&paramsFile, "params-file", "", "类型化参数文件路径")
	fs.Uint64Var(&expectedRev, "expected-rev", 0, "期望资源版本")
	fs.StringVar(&operatorSummary, "operator-summary", "", "未签名 Operator 附注（不参与签字）")

	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	if actionType == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "prepare / sign-request 必须指定 --action-type", "示例: nervctl sign-request --action-type approve_node --params '{}'", "")
	}
	paramsBytes := []byte(paramsRaw)
	if paramsFile != "" {
		var err error
		paramsBytes, err = os.ReadFile(paramsFile)
		if err != nil {
			return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("读取参数文件失败: %v", err), "请检查 --params-file 路径", "")
		}
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	opKey, err := g.NewOpKey("sign-request:" + actionType)
	if err != nil {
		return err
	}
	resp, err := c.Inbox.PrepareSignRequest(ctx, connect.NewRequest(&nervv1.PrepareSignRequestRequest{
		OpKey:                   opKey,
		ActionType:              actionType,
		TypedParamsBytes:        paramsBytes,
		ExpectedResourceRev:     expectedRev,
		OperatorSummaryUnsigned: operatorSummary,
	}))
	if err != nil {
		return ErrorFromRPC(err, FormatOpKey(opKey))
	}
	if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
		return cliErr
	}

	// 严格校验响应字段不包含任何可伪造 URL，防止被注入服务端诱导跳转钓鱼地址
	shortCode := resp.Msg.GetShortCode()
	authorityID := resp.Msg.GetAuthorityId()
	authorityName := resp.Msg.GetAuthorityName()
	for _, field := range []string{shortCode, authorityID, authorityName} {
		if containsURLScheme(field) {
			return NewCLIError(ExitPolicyDenied, "policy_denied", "服务端返回字段疑似包含非法 URL，已拒绝输出", "SSH Device-Code 严禁携带任何 URL", "")
		}
	}

	expiresAt := ""
	if ts := resp.Msg.GetExpiresAt(); ts != nil {
		expiresAt = ts.AsTime().UTC().Format(time.RFC3339)
	}

	// 严格仅输出短码、权威名/权威 ID、action_digest 与过期时间（零 URL 字段）
	type signRequestOutput struct {
		ShortCode     string `json:"short_code"`
		AuthorityID   string `json:"authority_id"`
		AuthorityName string `json:"authority_name"`
		ActionDigest  string `json:"action_digest"`
		ExpiresAt     string `json:"expires_at"`
	}
	out := signRequestOutput{
		ShortCode:     shortCode,
		AuthorityID:   authorityID,
		AuthorityName: authorityName,
		ActionDigest:  hex.EncodeToString(resp.Msg.GetActionDigest()),
		ExpiresAt:     expiresAt,
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, out)
	}
	return WriteKV(a.IO.Out, [][2]string{
		{"短码 (short_code)", out.ShortCode},
		{"权威名称 (authority_name)", out.AuthorityName},
		{"权威标识 (authority_id)", out.AuthorityID},
		{"动作摘要 (action_digest)", out.ActionDigest},
		{"过期时间 (expires_at)", out.ExpiresAt},
	})
}

func containsURLScheme(s string) bool {
	lower := strings.ToLower(s)
	return strings.Contains(lower, "http://") ||
		strings.Contains(lower, "https://") ||
		strings.Contains(lower, "://")
}

// runFederation 派发 `nervctl federation propose|sign|delegate|revoke|status`。
func (a *App) runFederation(ctx context.Context, g *GlobalConfig, args []string) error {
	if len(args) == 0 {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "federation 缺少子命令", "支持: propose | sign | delegate | revoke | status", "")
	}
	switch args[0] {
	case "propose":
		return a.runFederationPropose(ctx, g, args[1:])
	case "sign":
		return a.runFederationSign(ctx, g, args[1:])
	case "delegate":
		return a.runFederationDelegate(ctx, g, args[1:])
	case "revoke":
		return a.runFederationRevoke(ctx, g, args[1:])
	case "status":
		return a.runFederationStatus(ctx, g, args[1:])
	default:
		return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("未知 federation 子命令: %s", args[0]), "支持: propose | sign | delegate | revoke | status", "")
	}
}

func (a *App) runFederationPropose(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("federation propose")
	bindGlobalFlags(fs, g, true)
	var kindStr, resourceKey, deltaRaw, deltaFile string
	var baseRev, ttlSec uint64
	fs.StringVar(&kindStr, "kind", "", "治理资源类型: swarm_brief|cross_owner_room|federation_pairing|governance_policy")
	fs.StringVar(&resourceKey, "resource-key", "", "目标资源键")
	fs.Uint64Var(&baseRev, "base-rev", 0, "基础版本号")
	fs.StringVar(&deltaRaw, "delta", "", "变更载荷")
	fs.StringVar(&deltaFile, "delta-file", "", "变更载荷文件路径")
	fs.Uint64Var(&ttlSec, "ttl-sec", 3600, "提案有效期（秒）")

	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	kind, err := parseGovernedKind(kindStr)
	if err != nil {
		return err
	}
	if resourceKey == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "federation propose 缺少 --resource-key", "请指定治理目标资源键", "")
	}
	delta := []byte(deltaRaw)
	if deltaFile != "" {
		delta, err = os.ReadFile(deltaFile)
		if err != nil {
			return NewCLIError(ExitInvalidArgument, "invalid_argument", fmt.Sprintf("读取 delta 文件失败: %v", err), "请检查 --delta-file 路径", "")
		}
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	opKey, err := g.NewOpKey("federation:" + resourceKey)
	if err != nil {
		return err
	}
	resp, err := c.Federation.Propose(ctx, connect.NewRequest(&nervv1.ProposeRequest{
		OpKey:        opKey,
		ResourceKind: kind,
		ResourceKey:  resourceKey,
		BaseRev:      baseRev,
		TypedDelta:   delta,
		ExpiresAt:    timestamppb.New(time.Now().Add(time.Duration(ttlSec) * time.Second)),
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
	p := resp.Msg.GetProposal()
	return WriteKV(a.IO.Out, [][2]string{
		{"Change ID", p.GetChangeId()},
		{"状态", p.GetState().String()},
		{"资源", fmt.Sprintf("%s:%s", p.GetResourceKind(), p.GetResourceKey())},
		{"打开卡片", strings.Join(resp.Msg.GetOpenedCardIds(), ",")},
	})
}

func (a *App) runFederationSign(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("federation sign")
	bindGlobalFlags(fs, g, true)
	var changeID, cardID, digestHex, homeOverride string
	var expectedCardRev uint64
	fs.StringVar(&changeID, "change-id", "", "提案 Change ID")
	fs.StringVar(&cardID, "card-id", "", "关联确认卡 ID")
	fs.Uint64Var(&expectedCardRev, "expected-card-rev", 0, "期望的卡片版本")
	fs.StringVar(&digestHex, "change-digest", "", "提案摘要 hex（缺省时自动拉取提案）")
	fs.StringVar(&homeOverride, "home", "", "覆写用户主目录（用于读取 Ed25519 设备密钥）")

	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	if changeID == "" || cardID == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "federation sign 需要 --change-id 与 --card-id", "用法: nervctl federation sign --change-id C --card-id K", "")
	}

	homeDir, err := resolveHomeDir(homeOverride)
	if err != nil {
		return err
	}
	kf, priv, err := loadDeviceKey(homeDir)
	if err != nil {
		return err
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}

	var changeDigest []byte
	if digestHex != "" {
		changeDigest, err = hex.DecodeString(digestHex)
		if err != nil {
			return NewCLIError(ExitInvalidArgument, "invalid_argument", "change-digest 不是合法十六进制字符串", "", "")
		}
	} else {
		pResp, err := c.Federation.GetProposal(ctx, connect.NewRequest(&nervv1.GetProposalRequest{ChangeId: changeID}))
		if err != nil {
			return ErrorFromRPC(err, changeID)
		}
		changeDigest = pResp.Msg.GetProposal().GetChangeDigest()
	}

	cardResp, err := c.Inbox.GetCard(ctx, connect.NewRequest(&nervv1.GetCardRequest{CardId: cardID}))
	if err != nil {
		return ErrorFromRPC(err, cardID)
	}
	card := cardResp.Msg.GetCard()
	if expectedCardRev == 0 {
		expectedCardRev = card.GetCardRev()
	}
	actionDigest := card.GetActionDigest()
	if len(actionDigest) == 0 {
		actionDigest = changeDigest
	}
	sig := ed25519.Sign(priv, BuildDeviceSignPayload(actionDigest, card.GetNonce()))

	opKey, err := g.NewOpKey("proposal:" + changeID)
	if err != nil {
		return err
	}
	resp, err := c.Federation.SignProposal(ctx, connect.NewRequest(&nervv1.SignProposalRequest{
		OpKey:           opKey,
		ChangeId:        changeID,
		CardId:          cardID,
		ExpectedCardRev: expectedCardRev,
		ChangeDigest:    changeDigest,
		PresenceProof: &nervv1.PresenceProof{
			Tier:            nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND,
			ChallengeNonce:  card.GetNonce(),
			ActionDigest:    actionDigest,
			DeviceId:        kf.DeviceID,
			DeviceSignature: sig,
			SignedAt:        timestamppb.Now(),
		},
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
	p := resp.Msg.GetProposal()
	return WriteKV(a.IO.Out, [][2]string{
		{"Change ID", p.GetChangeId()},
		{"状态", p.GetState().String()},
		{"已签字人", strings.Join(p.GetSignedBy(), ",")},
	})
}

func (a *App) runFederationDelegate(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("federation delegate")
	bindGlobalFlags(fs, g, true)
	var delegationID, originNodes, targetNodes, repos, projects, actions, billingPayer string
	var maxConcurrency, maxWakeups uint
	var maxUSDMicros int64
	var windowSec, ttlSec uint64
	fs.StringVar(&delegationID, "delegation-id", "", "委托 ID（默认自动生成）")
	fs.StringVar(&originNodes, "origin-nodes", "", "允许发起调度的来源节点列表（逗号分隔）")
	fs.StringVar(&targetNodes, "target-nodes", "", "允许执行的目标节点列表（逗号分隔）")
	fs.StringVar(&repos, "repos", "", "允许仓库列表")
	fs.StringVar(&projects, "projects", "", "允许 Project 列表")
	fs.StringVar(&actions, "actions", "", "允许动作列表")
	fs.StringVar(&billingPayer, "billing-payer", "", "付费主体")
	fs.UintVar(&maxConcurrency, "max-concurrency", 1, "最大并发数")
	fs.Int64Var(&maxUSDMicros, "max-usd-micros", 0, "预算窗口微元上限")
	fs.Uint64Var(&windowSec, "window-sec", 3600, "配额统计窗口（秒）")
	fs.UintVar(&maxWakeups, "max-wakeups", 100, "窗口最大唤醒次数")
	fs.Uint64Var(&ttlSec, "ttl-sec", 86400, "委托有效期（秒）")

	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	if delegationID == "" {
		id, err := uuid.NewV7()
		if err != nil {
			return err
		}
		delegationID = "del-" + id.String()[24:]
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	opKey, err := g.NewOpKey("delegation:" + delegationID)
	if err != nil {
		return err
	}
	resp, err := c.Federation.GrantDelegation(ctx, connect.NewRequest(&nervv1.GrantDelegationRequest{
		OpKey: opKey,
		Delegation: &nervv1.Delegation{
			DelegationId: delegationID,
			OwnerId:      g.Owner,
			OriginNodes:  splitCSV(originNodes),
			TargetNodes:  splitCSV(targetNodes),
			RepoIds:      splitCSV(repos),
			Projects:     splitCSV(projects),
			Actions:      splitCSV(actions),
			BillingPayer: billingPayer,
			Quota: &nervv1.DelegationQuota{
				MaxConcurrency: uint32(maxConcurrency),
				MaxUsdWindow: &nervv1.BudgetCap{
					Currency:        "USD",
					WindowSeconds:   windowSec,
					MaxAmountMicros: maxUSDMicros,
				},
				MaxWakeupsWindow: uint32(maxWakeups),
			},
			ExpiresAt: timestamppb.New(time.Now().Add(time.Duration(ttlSec) * time.Second)),
			Delegable: false, // 协议硬约束：不可转授
		},
	}))
	if err != nil {
		return ErrorFromRPC(err, FormatOpKey(opKey))
	}
	if resp.Msg.GetPendingCardId() != "" {
		return NewCLIError(ExitSovereignSignoffRequired, "sovereign_signoff_required", "签发或放宽委托需主权物理签字确认", "请在独立可信端确认卡片", resp.Msg.GetPendingCardId())
	}
	if cliErr := CheckOpResult(resp.Msg.GetResult()); cliErr != nil {
		return cliErr
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	d := resp.Msg.GetDelegation()
	return WriteKV(a.IO.Out, [][2]string{
		{"Delegation ID", d.GetDelegationId()},
		{"Owner", d.GetOwnerId()},
		{"Target Nodes", strings.Join(d.GetTargetNodes(), ",")},
		{"可转授", "false"},
	})
}

func (a *App) runFederationRevoke(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("federation revoke")
	bindGlobalFlags(fs, g, true)
	var peerOwnerID, delegationID, reason string
	var expectedEpoch uint64
	fs.StringVar(&peerOwnerID, "peer", "", "目标对端 Owner ID")
	fs.StringVar(&delegationID, "delegation-id", "", "按 Delegation ID 撤销委托")
	fs.Uint64Var(&expectedEpoch, "expected-auth-epoch", 0, "期望的 auth_epoch")
	fs.StringVar(&reason, "reason", "", "撤权原因")
	pos, err := parseFlagsInterleaved(fs, args)
	if err != nil {
		return err
	}
	if peerOwnerID == "" && delegationID == "" && len(pos) > 0 {
		peerOwnerID = pos[0]
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}

	if delegationID != "" {
		opKey, err := g.NewOpKey("delegation:" + delegationID)
		if err != nil {
			return err
		}
		resp, err := c.Federation.RevokeDelegation(ctx, connect.NewRequest(&nervv1.RevokeDelegationRequest{
			OpKey:        opKey,
			DelegationId: delegationID,
			Reason:       reason,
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
		return WriteKV(a.IO.Out, [][2]string{{"已撤销委托", delegationID}, {"状态", resp.Msg.GetResult().GetStatus().String()}})
	}

	if peerOwnerID == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "federation revoke 需提供 --peer <peer_owner_id> 或 --delegation-id <id>", "", "")
	}
	opKey, err := g.NewOpKey("peer:" + peerOwnerID)
	if err != nil {
		return err
	}
	resp, err := c.Federation.RevokePeer(ctx, connect.NewRequest(&nervv1.RevokePeerRequest{
		OpKey:             opKey,
		PeerOwnerId:       peerOwnerID,
		ExpectedAuthEpoch: expectedEpoch,
		Reason:            reason,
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
	st := resp.Msg.GetStatus()
	return WriteKV(a.IO.Out, [][2]string{
		{"Peer Owner", st.GetPeerOwnerId()},
		{"Auth Epoch", strconv.FormatUint(st.GetAuthEpoch(), 10)},
		{"阶段", st.GetPhase().String()},
		{"访问已关闭", strconv.FormatBool(st.GetAccessClosed())},
	})
}

func (a *App) runFederationStatus(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("federation status")
	bindGlobalFlags(fs, g, true)
	var peerOwnerID, changeID string
	var listDelegations bool
	fs.StringVar(&peerOwnerID, "peer", "", "查询对端撤权状态")
	fs.StringVar(&changeID, "change-id", "", "查询指定多签提案状态")
	fs.BoolVar(&listDelegations, "delegations", false, "列出当前 Owner 的委托列表")
	pos, err := parseFlagsInterleaved(fs, args)
	if err != nil {
		return err
	}
	if peerOwnerID == "" && changeID == "" && !listDelegations && len(pos) > 0 {
		peerOwnerID = pos[0]
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}

	if changeID != "" {
		resp, err := c.Federation.GetProposal(ctx, connect.NewRequest(&nervv1.GetProposalRequest{ChangeId: changeID}))
		if err != nil {
			return ErrorFromRPC(err, changeID)
		}
		if ResolveFormat(*g, a.IO) == FormatJSON {
			return WriteJSON(a.IO.Out, resp.Msg)
		}
		p := resp.Msg.GetProposal()
		return WriteKV(a.IO.Out, [][2]string{
			{"Change ID", p.GetChangeId()},
			{"状态", p.GetState().String()},
			{"已签字人", strings.Join(p.GetSignedBy(), ",")},
			{"需签字人", strings.Join(p.GetRequiredSigners(), ",")},
		})
	}

	if listDelegations {
		resp, err := c.Federation.ListDelegations(ctx, connect.NewRequest(&nervv1.ListDelegationsRequest{OwnerId: g.Owner}))
		if err != nil {
			return ErrorFromRPC(err, g.Owner)
		}
		if ResolveFormat(*g, a.IO) == FormatJSON {
			return WriteJSON(a.IO.Out, resp.Msg)
		}
		rows := make([][]string, 0, len(resp.Msg.GetDelegations()))
		for _, d := range resp.Msg.GetDelegations() {
			rows = append(rows, []string{
				d.GetDelegationId(),
				d.GetOwnerId(),
				strings.Join(d.GetTargetNodes(), ","),
				strconv.FormatUint(d.GetDelegationRev(), 10),
			})
		}
		return WriteTable(a.IO.Out, []string{"DELEGATION_ID", "OWNER", "TARGET_NODES", "REV"}, rows)
	}

	if peerOwnerID == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "federation status 需指定 --peer、--change-id 或 --delegations", "", "")
	}
	resp, err := c.Federation.GetRevocationStatus(ctx, connect.NewRequest(&nervv1.GetRevocationStatusRequest{PeerOwnerId: peerOwnerID}))
	if err != nil {
		return ErrorFromRPC(err, peerOwnerID)
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	st := resp.Msg.GetStatus()
	return WriteKV(a.IO.Out, [][2]string{
		{"Peer Owner", st.GetPeerOwnerId()},
		{"Authority", st.GetAuthorityId()},
		{"Auth Epoch", strconv.FormatUint(st.GetAuthEpoch(), 10)},
		{"阶段", st.GetPhase().String()},
		{"访问已关闭", strconv.FormatBool(st.GetAccessClosed())},
		{"未确认端点数", strconv.FormatUint(uint64(st.GetUnconfirmedEndpoints()), 10)},
	})
}

func parseGovernedKind(s string) (nervv1.GovernedResourceKind, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "swarm_brief":
		return nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_SWARM_BRIEF, nil
	case "cross_owner_room":
		return nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_CROSS_OWNER_ROOM, nil
	case "federation_pairing":
		return nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_FEDERATION_PAIRING, nil
	case "governance_policy":
		return nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_GOVERNANCE_POLICY, nil
	default:
		return nervv1.GovernedResourceKind_GOVERNED_RESOURCE_KIND_UNSPECIFIED, NewCLIError(
			ExitInvalidArgument,
			"invalid_argument",
			fmt.Sprintf("未知治理资源类型: %q", s),
			"支持: swarm_brief | cross_owner_room | federation_pairing | governance_policy",
			"",
		)
	}
}
