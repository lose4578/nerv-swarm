package clitui

import (
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"flag"
	"strconv"
	"strings"

	"connectrpc.com/connect"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
)

func (a *App) runDeviceEnroll(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("device enroll")
	bindGlobalFlags(fs, g, true)
	var homeOverride, deviceID, pubHex, nodeID, label string
	fs.StringVar(&homeOverride, "home", "", "覆写用户主目录（用于读取 device.json 与 credentials.json）")
	fs.StringVar(&deviceID, "device-id", "", "设备 ID（留空时从 ~/.nerv/device.json 读取）")
	fs.StringVar(&pubHex, "public-key-hex", "", "32 字节 Ed25519 公钥十六进制（留空时从 ~/.nerv/device.json 读取）")
	fs.StringVar(&nodeID, "node-id", "", "可选：设备所属物理节点 ID（禁止工作节点自签）")
	fs.StringVar(&label, "label", "", "可选：设备人类可读标签")
	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	if homeOverride != "" {
		g.HomeDir = homeOverride
		g.applyCredentialDefaults()
	}

	var explicitOwner string
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "owner" {
			explicitOwner = g.Owner
		}
	})

	if strings.TrimSpace(pubHex) == "" {
		homeDir, err := resolveHomeDir(homeOverride)
		if err != nil {
			return err
		}
		kf, _, err := loadDeviceKey(homeDir)
		if err != nil {
			return err
		}
		pubHex = kf.PublicKeyHex
		if strings.TrimSpace(deviceID) == "" {
			deviceID = kf.DeviceID
		}
	}
	deviceID = strings.TrimSpace(deviceID)
	if deviceID == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "device enroll 缺少 --device-id", "请提供 --device-id 或先执行 nervctl device init", "")
	}
	pubBytes, err := hex.DecodeString(strings.TrimSpace(pubHex))
	if err != nil || len(pubBytes) != ed25519.PublicKeySize {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "public-key-hex 必须是合法 32 字节 Ed25519 公钥十六进制", "", "")
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	opKey, err := g.NewOpKey("device:" + deviceID)
	if err != nil {
		return err
	}
	resp, err := c.DeviceAuth.EnrollDevice(ctx, connect.NewRequest(&nervv1alpha1.EnrollDeviceRequest{
		OpKey:     opKey,
		DeviceId:  deviceID,
		OwnerId:   explicitOwner,
		NodeId:    strings.TrimSpace(nodeID),
		PublicKey: pubBytes,
		Label:     strings.TrimSpace(label),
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
	dev := resp.Msg.GetDevice()
	return WriteKV(a.IO.Out, [][2]string{
		{"Device ID", dev.GetDeviceId()},
		{"Owner ID", dev.GetOwnerId()},
		{"Node ID", dev.GetNodeId()},
		{"标签", dev.GetLabel()},
		{"公钥指纹", dev.GetPublicKeyFingerprint()},
		{"已吊销", strconv.FormatBool(dev.GetRevoked())},
	})
}

func (a *App) runDeviceList(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("device list")
	bindGlobalFlags(fs, g, true)
	var homeOverride string
	var includeRevoked bool
	fs.StringVar(&homeOverride, "home", "", "覆写用户主目录")
	fs.BoolVar(&includeRevoked, "include-revoked", false, "包含已吊销设备")
	if _, err := parseFlagsInterleaved(fs, args); err != nil {
		return err
	}
	if homeOverride != "" {
		g.HomeDir = homeOverride
		g.applyCredentialDefaults()
	}

	var explicitOwner string
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "owner" {
			explicitOwner = g.Owner
		}
	})

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	resp, err := c.DeviceAuth.ListDevices(ctx, connect.NewRequest(&nervv1alpha1.ListDevicesRequest{
		OwnerId:        explicitOwner,
		IncludeRevoked: includeRevoked,
	}))
	if err != nil {
		return ErrorFromRPC(err, "")
	}
	if ResolveFormat(*g, a.IO) == FormatJSON {
		return WriteJSON(a.IO.Out, resp.Msg)
	}
	rows := make([][]string, 0, len(resp.Msg.GetDevices()))
	for _, d := range resp.Msg.GetDevices() {
		fp := d.GetPublicKeyFingerprint()
		if len(fp) > 16 {
			fp = fp[:16]
		}
		rows = append(rows, []string{
			d.GetDeviceId(),
			d.GetOwnerId(),
			d.GetNodeId(),
			d.GetLabel(),
			fp,
			strconv.FormatBool(d.GetStaticConfig()),
			strconv.FormatBool(d.GetRevoked()),
		})
	}
	return WriteTable(a.IO.Out, []string{"DEVICE_ID", "OWNER_ID", "NODE_ID", "LABEL", "FINGERPRINT", "STATIC", "REVOKED"}, rows)
}

func (a *App) runDeviceRevoke(ctx context.Context, g *GlobalConfig, args []string) error {
	fs := newFlagSet("device revoke")
	bindGlobalFlags(fs, g, true)
	var homeOverride, deviceID, reason string
	fs.StringVar(&homeOverride, "home", "", "覆写用户主目录")
	fs.StringVar(&deviceID, "device-id", "", "待吊销的设备 ID")
	fs.StringVar(&reason, "reason", "", "吊销原因")
	pos, err := parseFlagsInterleaved(fs, args)
	if err != nil {
		return err
	}
	if deviceID == "" && len(pos) > 0 {
		deviceID = strings.TrimSpace(pos[0])
	}
	if deviceID == "" {
		return NewCLIError(ExitInvalidArgument, "invalid_argument", "device revoke 需要 <device_id>", "用法: nervctl device revoke <device_id> [--reason ...]", "")
	}
	if homeOverride != "" {
		g.HomeDir = homeOverride
		g.applyCredentialDefaults()
	}

	c, err := a.clients(*g)
	if err != nil {
		return err
	}
	opKey, err := g.NewOpKey("device:" + deviceID)
	if err != nil {
		return err
	}
	resp, err := c.DeviceAuth.RevokeDevice(ctx, connect.NewRequest(&nervv1alpha1.RevokeDeviceRequest{
		OpKey:    opKey,
		DeviceId: deviceID,
		Reason:   strings.TrimSpace(reason),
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
	dev := resp.Msg.GetDevice()
	return WriteKV(a.IO.Out, [][2]string{
		{"Device ID", dev.GetDeviceId()},
		{"Owner ID", dev.GetOwnerId()},
		{"已吊销", strconv.FormatBool(dev.GetRevoked())},
	})
}
