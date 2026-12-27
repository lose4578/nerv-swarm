package handlers

import (
	"context"
	"crypto/ed25519"
	"errors"
	"strings"

	"connectrpc.com/connect"
	"github.com/nerv-project/nerv/internal/gateway"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	nervv1alpha1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1alpha1"
	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/sdk/go/nerv/v1alpha1/nervv1alpha1connect"
)

// DeviceAuthHandler 实现 nerv.v1alpha1.DeviceAuthService（在线设备与 WebAuthn 认证器热登记）。
type DeviceAuthHandler struct {
	backend gateway.DeviceAuthBackend
}

var _ nervv1alpha1connect.DeviceAuthServiceHandler = (*DeviceAuthHandler)(nil)

// NewDeviceAuthHandler 创建 DeviceAuthService 处理器。
func NewDeviceAuthHandler(backend gateway.DeviceAuthBackend) *DeviceAuthHandler {
	return &DeviceAuthHandler{backend: backend}
}

func (h *DeviceAuthHandler) EnrollDevice(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.EnrollDeviceRequest],
) (*connect.Response[nervv1alpha1.EnrollDeviceResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("DeviceAuthBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if strings.TrimSpace(req.Msg.GetDeviceId()) == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "device_id 不能为空"))
	}
	if len(req.Msg.GetPublicKey()) != ed25519.PublicKeySize {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "public_key 必须为 32 字节 Ed25519 公钥"))
	}
	resp, err := h.backend.EnrollDevice(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *DeviceAuthHandler) ListDevices(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.ListDevicesRequest],
) (*connect.Response[nervv1alpha1.ListDevicesResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("DeviceAuthBackend 未配置"))
	}
	resp, err := h.backend.ListDevices(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *DeviceAuthHandler) RevokeDevice(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.RevokeDeviceRequest],
) (*connect.Response[nervv1alpha1.RevokeDeviceResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("DeviceAuthBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if strings.TrimSpace(req.Msg.GetDeviceId()) == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "device_id 不能为空"))
	}
	resp, err := h.backend.RevokeDevice(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *DeviceAuthHandler) BeginWebAuthnRegister(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.BeginWebAuthnRegisterRequest],
) (*connect.Response[nervv1alpha1.BeginWebAuthnRegisterResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("DeviceAuthBackend 未配置"))
	}
	resp, err := h.backend.BeginWebAuthnRegister(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *DeviceAuthHandler) FinishWebAuthnRegister(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.FinishWebAuthnRegisterRequest],
) (*connect.Response[nervv1alpha1.FinishWebAuthnRegisterResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("DeviceAuthBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if strings.TrimSpace(req.Msg.GetChallengeId()) == "" || strings.TrimSpace(req.Msg.GetCredentialId()) == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "challenge_id 与 credential_id 不能为空"))
	}
	if len(req.Msg.GetPublicKeySpkiDer()) == 0 || len(req.Msg.GetClientDataJson()) == 0 {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "public_key_spki_der 与 client_data_json 不能为空"))
	}
	resp, err := h.backend.FinishWebAuthnRegister(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *DeviceAuthHandler) ListWebAuthnCredentials(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.ListWebAuthnCredentialsRequest],
) (*connect.Response[nervv1alpha1.ListWebAuthnCredentialsResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("DeviceAuthBackend 未配置"))
	}
	resp, err := h.backend.ListWebAuthnCredentials(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}

func (h *DeviceAuthHandler) RevokeWebAuthnCredential(
	ctx context.Context,
	req *connect.Request[nervv1alpha1.RevokeWebAuthnCredentialRequest],
) (*connect.Response[nervv1alpha1.RevokeWebAuthnCredentialResponse], error) {
	if h.backend == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("DeviceAuthBackend 未配置"))
	}
	if err := spi.ValidateOpKey(req.Msg.GetOpKey()); err != nil {
		return nil, gateway.ToConnectError(err)
	}
	if strings.TrimSpace(req.Msg.GetCredentialId()) == "" {
		return nil, gateway.ToConnectError(spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "credential_id 不能为空"))
	}
	resp, err := h.backend.RevokeWebAuthnCredential(ctx, req.Msg)
	if err != nil {
		return nil, gateway.ToConnectError(err)
	}
	return connect.NewResponse(resp), nil
}
