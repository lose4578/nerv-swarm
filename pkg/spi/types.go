// Package spi 定义 nerv 平台 M0（core-protocol）纯 Go 服务提供者接口、规范 URI 解析器与值类型。
// 本包严格遵守 Rule G1：仅允许导入 Go 标准库、google.golang.org/protobuf 与 pkg/nervpb。
package spi

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	nervv1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1"
)

// PortKind 显式标明 SPI 端口的进程与通信边界（严格区分模块、存储与进程三界）。
type PortKind string

const (
	// PortInproc 同进程内存调用端口，不隐藏跨机网络或阻塞重试语义。
	PortInproc PortKind = "inproc"
	// PortSubmit 跨进程/跨权威意图提交端口（经无流 ingress 或认证控制总线提交，返回统一 OpResult）。
	PortSubmit PortKind = "submit"
	// PortConsume 跨进程/跨权威有序事件消费端口（如 Hub->Node 消费 card.decided / STOP / Fire）。
	PortConsume PortKind = "consume"
)

// PortSpec 记录单个 SPI 端口名称与分类，供架构守卫与文档校验使用。
type PortSpec struct {
	Name      string
	Module    string
	PortKinds []PortKind
}

// RegisteredPorts 声明 M0 全部受控 SPI 端口及其分类（严格区分 inproc / submit / consume 三类边界）。
func RegisteredPorts() []PortSpec {
	return []PortSpec{
		{Name: "MeshTransport", Module: "M1", PortKinds: []PortKind{PortInproc, PortSubmit, PortConsume}},
		{Name: "AuthorityLog", Module: "M1", PortKinds: []PortKind{PortInproc, PortSubmit}},
		{Name: "KVStore", Module: "M1", PortKinds: []PortKind{PortInproc, PortSubmit}},
		{Name: "ControlBus", Module: "M1", PortKinds: []PortKind{PortSubmit, PortConsume}},
		{Name: "PeerTransfer", Module: "M1", PortKinds: []PortKind{PortSubmit, PortConsume}},
		{Name: "PolicyEngine", Module: "M2", PortKinds: []PortKind{PortInproc}},
		{Name: "ProfileLoader", Module: "M2", PortKinds: []PortKind{PortInproc}},
		{Name: "BudgetGuard", Module: "M2", PortKinds: []PortKind{PortInproc}},
		{Name: "CollabEngine", Module: "M3", PortKinds: []PortKind{PortSubmit, PortInproc}},
		{Name: "RefResolver", Module: "M3", PortKinds: []PortKind{PortInproc}},
		{Name: "WorkspaceManager", Module: "M3", PortKinds: []PortKind{PortSubmit, PortInproc}},
		{Name: "TriggerScheduler", Module: "M3", PortKinds: []PortKind{PortInproc, PortSubmit}},
		{Name: "AgentRunner", Module: "M4", PortKinds: []PortKind{PortInproc, PortSubmit, PortConsume}},
		{Name: "Supervisor", Module: "M4", PortKinds: []PortKind{PortInproc, PortConsume}},
		{Name: "HarnessDriver", Module: "M5", PortKinds: []PortKind{PortInproc, PortSubmit, PortConsume}},
		{Name: "DriverRegistry", Module: "M5", PortKinds: []PortKind{PortInproc}},
	}
}

// SPIError 携带附录 A 唯一规范错误码的结构化错误。
type SPIError struct {
	Code    nervv1.ErrorCode
	Message string
}

func (e *SPIError) Error() string {
	return fmt.Sprintf("%s: %s", e.Code.String(), e.Message)
}

// NewError 构造携带规范错误码的 SPIError。
func NewError(code nervv1.ErrorCode, format string, args ...any) error {
	return &SPIError{
		Code:    code,
		Message: fmt.Sprintf(format, args...),
	}
}

// ErrorCodeOf 提取错误中的规范 ErrorCode；非 SPIError 返回 ERROR_CODE_UNSPECIFIED。
func ErrorCodeOf(err error) nervv1.ErrorCode {
	var se *SPIError
	if errors.As(err, &se) {
		return se.Code
	}
	return nervv1.ErrorCode_ERROR_CODE_UNSPECIFIED
}

// EffectAuthority 所有产生持久状态或外部副作用的执行端必须实现的幂等核查契约。
// 端口分类：inproc / submit（强制执行同范围鉴权 Same-Scope Authz，且不依赖存活的 Driver Handle）。
type EffectAuthority interface {
	Lookup(ctx context.Context, key *nervv1.OpKey) (*nervv1.OpResult, error)
}

// ValidateStableTargetScope 校验 OpKey.target_scope 必须为不含易变 home_epoch 的稳定作用域/资源根。
// 严禁直接传入带 home_epoch 的 scope_ref URI（如 board://hub/sw/1）或包含 # / ? / .. / 空白的非法键。
func ValidateStableTargetScope(targetScope string) error {
	if targetScope == "" {
		return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "target_scope 不能为空")
	}
	if strings.Contains(targetScope, "://") {
		return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "target_scope 严禁传入含易变 home_epoch 的 URI：%q（请使用 spi.StableStreamTargetScope 或 spi.StableScopeFromURI）", targetScope)
	}
	if strings.ContainsAny(targetScope, "#? \t\r\n") {
		return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "target_scope 包含非法字符：%q", targetScope)
	}
	for _, seg := range strings.Split(targetScope, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "target_scope 包含空段或路径穿越段：%q", targetScope)
		}
	}
	return nil
}

// StableStreamTargetScope 从 StreamKey 构造跨 home_epoch 稳定的流操作作用域键：<authority_id>/<scope_kind>/<scope_id>。
func StableStreamTargetScope(sk *nervv1.StreamKey) (string, error) {
	if err := ValidateStreamKey(sk); err != nil {
		return "", err
	}
	var kindSlug string
	switch sk.GetScopeKind() {
	case nervv1.ScopeKind_SCOPE_KIND_SWARM:
		kindSlug = "swarm"
	case nervv1.ScopeKind_SCOPE_KIND_ROOM:
		kindSlug = "room"
	case nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT:
		kindSlug = "forum_project"
	case nervv1.ScopeKind_SCOPE_KIND_FORUM_GLOBAL:
		kindSlug = "forum_global"
	default:
		return "", NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "未知 scope_kind：%v", sk.GetScopeKind())
	}
	return fmt.Sprintf("%s/%s/%s", sk.GetAuthorityId(), kindSlug, sk.GetScopeId()), nil
}

// StableScopeFromURI 将带权威段和 home_epoch 的 scope_ref/event_ref URI 转换为不含 home_epoch 的稳定 OpKey.target_scope。
func StableScopeFromURI(rawURI string) (string, error) {
	parsed, err := ParseRefURI(rawURI)
	if err != nil {
		return "", err
	}
	if parsed.StreamKey == nil {
		return "", NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "URI %q 不属于流作用域，无法构造流级 target_scope", rawURI)
	}
	return StableStreamTargetScope(parsed.StreamKey)
}

// ValidateOpKey 校验全系统唯一 4 元组操作键是否完整合法，并强制 target_scope 不含易变 home_epoch。
func ValidateOpKey(key *nervv1.OpKey) error {
	if key == nil {
		return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "op_key 不能为空")
	}
	if key.GetIssuer() == "" || key.GetSubjectId() == "" || key.GetOpId() == "" {
		return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "op_key 四元组 (issuer, subject_id, target_scope, op_id) 均不能为空")
	}
	return ValidateStableTargetScope(key.GetTargetScope())
}

// ValidateCardDecidedBinding 校验跨进程 CardDecidedEvent 与本地挂起 RequestKey 及当前资源/策略/配对代的完整绑定。
// 显式区分开卡绑定版本 open_card_rev 与决定推进后的 card_rev；任何版本或摘要漂移均返回 EXPECTED_REV_MISMATCH（触发 STALE）。
func ValidateCardDecidedBinding(ev *nervv1.CardDecidedEvent, pending *nervv1.RequestKey, currentResourceRev, currentPolicyRev, currentPairingEpoch uint64) error {
	if ev == nil || ev.GetRequestKey() == nil || pending == nil {
		return NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "CardDecidedEvent 或本地挂起 RequestKey 不能为空")
	}
	rk := ev.GetRequestKey()
	if err := ValidateRequestKey(rk); err != nil {
		return err
	}
	if err := ValidateRequestKey(pending); err != nil {
		return err
	}
	if rk.GetOwnerId() != pending.GetOwnerId() ||
		rk.GetNodeId() != pending.GetNodeId() ||
		rk.GetInstanceId() != pending.GetInstanceId() ||
		rk.GetRunEpoch() != pending.GetRunEpoch() ||
		rk.GetConnEpoch() != pending.GetConnEpoch() ||
		rk.GetNativeRequestId() != pending.GetNativeRequestId() ||
		rk.GetRequestGeneration() != pending.GetRequestGeneration() ||
		!bytes.Equal(rk.GetRequestDigest(), pending.GetRequestDigest()) ||
		!bytes.Equal(rk.GetOptionsDigest(), pending.GetOptionsDigest()) {
		return NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "10 元组 RequestKey 身份、代次或摘要漂移")
	}
	// 明确区分开卡绑定版本（open_card_rev）与决定推进版本（ev.card_rev）：
	// 若携带 open_card_rev，则必须与本地 pending.card_rev 精确相等且 ev.card_rev >= open_card_rev；
	// 否则兼容旧事件时要求 rk.card_rev == pending.card_rev 且 ev.card_rev >= pending.card_rev。
	if ev.GetOpenCardRev() > 0 {
		if pending.GetCardRev() != ev.GetOpenCardRev() || ev.GetCardRev() < ev.GetOpenCardRev() {
			return NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "卡片开卡版本 open_card_rev(%d) 与本地 pending(%d) 或决定版本(%d) 漂移", ev.GetOpenCardRev(), pending.GetCardRev(), ev.GetCardRev())
		}
	} else if rk.GetCardRev() != pending.GetCardRev() || ev.GetCardRev() < pending.GetCardRev() {
		return NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "卡片版本 card_rev 漂移: decided=%d rk=%d pending=%d", ev.GetCardRev(), rk.GetCardRev(), pending.GetCardRev())
	}
	if ev.GetResourceRev() > 0 && currentResourceRev > 0 && ev.GetResourceRev() != currentResourceRev {
		return NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "resource_rev 漂移: decided=%d current=%d", ev.GetResourceRev(), currentResourceRev)
	}
	if ev.GetPolicyRev() > 0 && currentPolicyRev > 0 && ev.GetPolicyRev() != currentPolicyRev {
		return NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "policy_rev 漂移: decided=%d current=%d", ev.GetPolicyRev(), currentPolicyRev)
	}
	if ev.GetPairingEpoch() > 0 && currentPairingEpoch > 0 && ev.GetPairingEpoch() != currentPairingEpoch {
		return NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "pairing_epoch 漂移: decided=%d current=%d", ev.GetPairingEpoch(), currentPairingEpoch)
	}
	return nil
}

// ValidateEventRef 严格校验跨边界权威事件引用（完整 StreamKey + seq>=1 + 32 字节链式 event_digest）。
func ValidateEventRef(ref *nervv1.EventRef) error {
	if ref == nil || ref.GetSeq() == 0 {
		return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "event_ref 不能为空且 seq 必须 >= 1")
	}
	if err := ValidateStreamKey(ref.GetStreamKey()); err != nil {
		return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "%s", err.Error())
	}
	if len(ref.GetEventDigest()) != 32 {
		return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "跨边界 event_ref 必须携带 32 字节链式 event_digest，实际为 %d 字节", len(ref.GetEventDigest()))
	}
	return nil
}

type requiredFeaturesCtxKey struct{}

// WithRequiredFeatures 将经北向入口校验通过的必选特性集合不可丢失地注入 context，透传至后端构造规范意图。
func WithRequiredFeatures(ctx context.Context, features []string) context.Context {
	merged := MergeRequiredFeatures(RequiredFeaturesFromContext(ctx), features)
	return context.WithValue(ctx, requiredFeaturesCtxKey{}, merged)
}

// RequiredFeaturesFromContext 从 context 提取已传播的规范化（排序去重）必选特性清单。
func RequiredFeaturesFromContext(ctx context.Context) []string {
	if ctx == nil {
		return nil
	}
	v, _ := ctx.Value(requiredFeaturesCtxKey{}).([]string)
	return slices.Clone(v)
}

// MergeRequiredFeatures 合并多来源（传输头 + 请求字段）的 required_features，输出 UTF-8 字典序去重切片。
func MergeRequiredFeatures(a, b []string) []string {
	combined := make([]string, 0, len(a)+len(b))
	for _, s := range a {
		if t := strings.TrimSpace(s); t != "" {
			combined = append(combined, t)
		}
	}
	for _, s := range b {
		if t := strings.TrimSpace(s); t != "" {
			combined = append(combined, t)
		}
	}
	if len(combined) == 0 {
		return nil
	}
	slices.Sort(combined)
	return slices.Compact(combined)
}

// CheckRequiredFeatures 校验必选特性集合是否全部受当前节点支持；遇任意未知项硬拒绝 UNSUPPORTED_REQUIRED_FEATURE。
func CheckRequiredFeatures(required []string, supported map[string]struct{}) error {
	for _, feat := range required {
		t := strings.TrimSpace(feat)
		if t == "" {
			continue
		}
		if _, ok := supported[t]; !ok {
			return NewError(nervv1.ErrorCode_ERROR_CODE_UNSUPPORTED_REQUIRED_FEATURE, "不支持必选特性：%q", t)
		}
	}
	return nil
}

// ValidatePrincipal 校验全系统唯一超集 Principal（绝不强假设 issuer == authority_id）。
func ValidatePrincipal(p *nervv1.Principal) error {
	if p == nil {
		return NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "principal 不能为空")
	}
	if p.GetIssuer() == "" || p.GetSubjectId() == "" || p.GetOwnerId() == "" {
		return NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "principal 必须包含 issuer、subject_id 与 owner_id")
	}
	if p.GetKind() == nervv1.PrincipalKind_PRINCIPAL_KIND_UNSPECIFIED {
		return NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "principal.kind 未指定")
	}
	return nil
}

// ValidateRequestKey 校验 10 元组原生权限强绑定键是否完整合法。
func ValidateRequestKey(rk *nervv1.RequestKey) error {
	if rk == nil {
		return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "request_key 不能为空")
	}
	if rk.GetOwnerId() == "" || rk.GetNodeId() == "" || rk.GetInstanceId() == "" || rk.GetNativeRequestId() == "" {
		return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "request_key 缺少 owner_id/node_id/instance_id/native_request_id")
	}
	if rk.GetRunEpoch() == 0 || rk.GetConnEpoch() == 0 || rk.GetRequestGeneration() == 0 || rk.GetCardRev() == 0 {
		return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "request_key 代次字段 (run_epoch/conn_epoch/request_generation/card_rev) 均须 >= 1")
	}
	if len(rk.GetRequestDigest()) != 32 || len(rk.GetOptionsDigest()) != 32 {
		return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "request_digest 与 options_digest 必须均为 32 字节 SHA-256")
	}
	return nil
}

// ValidateStreamKey 严格校验 StreamKey 规范合法性（FORUM_GLOBAL 强制要求 scope_id == "global"）。
func ValidateStreamKey(sk *nervv1.StreamKey) error {
	if sk == nil {
		return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "stream_key 不能为空")
	}
	if !isValidSegment(sk.GetAuthorityId()) || sk.GetHomeEpoch() == 0 {
		return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "stream_key 缺少合法 authority_id 或 home_epoch")
	}
	switch sk.GetScopeKind() {
	case nervv1.ScopeKind_SCOPE_KIND_SWARM, nervv1.ScopeKind_SCOPE_KIND_ROOM, nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT:
		if !isValidSegment(sk.GetScopeId()) {
			return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "stream_key 缺少合法 scope_id：%q", sk.GetScopeId())
		}
	case nervv1.ScopeKind_SCOPE_KIND_FORUM_GLOBAL:
		if sk.GetScopeId() != "global" {
			return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "FORUM_GLOBAL 的 scope_id 必须严格为 global，实际为 %q", sk.GetScopeId())
		}
	default:
		return NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "未知 scope_kind：%v", sk.GetScopeKind())
	}
	return nil
}

// URIScheme 标识合法的路径段规范 URI 协议头（严禁 dm:// 或 local-private 进入外部引用命名空间）。
type URIScheme string

const (
	SchemeBoard    URIScheme = "board"
	SchemeRoom     URIScheme = "room"
	SchemeForum    URIScheme = "forum"
	SchemeArtifact URIScheme = "artifact"
)

// ParsedURI 表示经严格校验的路径段规范 URI（支持 scope_ref、event_ref 与位置无关 artifact://）。
type ParsedURI struct {
	Raw       string
	Scheme    URIScheme
	StreamKey *nervv1.StreamKey // board / room / forum 时非空
	HasSeq    bool              // true 表示 event_ref，false 表示 scope_ref
	Seq       uint64            // HasSeq=true 时严格 >= 1
	SHA256    string            // artifact:// 时为 64 位小写十六进制摘要
}

// IsScopeRef 判断是否为不含 /<seq> 的作用域根引用。
func (u ParsedURI) IsScopeRef() bool {
	return u.StreamKey != nil && !u.HasSeq
}

// IsEventRef 判断是否为带 /<seq> 的单条事件引用。
func (u ParsedURI) IsEventRef() bool {
	return u.StreamKey != nil && u.HasSeq
}

// IsArtifact 判断是否为位置无关的内容寻址制品引用。
func (u ParsedURI) IsArtifact() bool {
	return u.Scheme == SchemeArtifact && u.SHA256 != ""
}

// ParseRefURI 解析任意合法规范路径段 URI（board://、room://、forum:// 强制带权威段，artifact:// 强制无位置前缀，严禁 #seq 与查询串）。
func ParseRefURI(raw string) (ParsedURI, error) {
	if raw == "" {
		return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "URI 不能为空")
	}
	if strings.ContainsRune(raw, '#') {
		return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "严禁使用 #seq 或任何 URL fragment：%q", raw)
	}
	if strings.ContainsRune(raw, '?') {
		return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "规范 URI 严禁携带查询参数：%q", raw)
	}

	schemeRaw, rest, ok := strings.Cut(raw, "://")
	if !ok || rest == "" {
		return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "URI 缺少合法协议头：%q", raw)
	}

	switch URIScheme(schemeRaw) {
	case SchemeArtifact:
		return parseArtifactURI(raw, rest)
	case SchemeBoard, SchemeRoom, SchemeForum:
		return parseStreamURI(raw, URIScheme(schemeRaw), rest)
	default:
		return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "不支持或禁止外部引用的 URI 协议：%q", schemeRaw)
	}
}

// ParseScopeRef 严格解析作用域根 URI（board:// / room:// / forum://，强制带权威段且不得带 /<seq>）。
func ParseScopeRef(raw string) (ParsedURI, error) {
	u, err := ParseRefURI(raw)
	if err != nil {
		if ErrorCodeOf(err) == nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF {
			return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "%s", err.Error())
		}
		return ParsedURI{}, err
	}
	if !u.IsScopeRef() {
		return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "期望作用域根 scope_ref，实际收到：%q", raw)
	}
	return u, nil
}

// ParseEventRefURI 严格解析单条事件 URI（board:// / room:// / forum://，强制带权威段与 /<seq>）。
func ParseEventRefURI(raw string) (ParsedURI, error) {
	u, err := ParseRefURI(raw)
	if err != nil {
		return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "%s", err.Error())
	}
	if !u.IsEventRef() {
		return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "期望事件引用 event_ref（含 /<seq>），实际收到：%q", raw)
	}
	return u, nil
}

// ParseArtifactURI 严格解析位置无关的制品引用（artifact://<64位小写hex>）。
func ParseArtifactURI(raw string) (ParsedURI, error) {
	u, err := ParseRefURI(raw)
	if err != nil {
		return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "%s", err.Error())
	}
	if !u.IsArtifact() {
		return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "期望 artifact://<sha256>，实际收到：%q", raw)
	}
	return u, nil
}

// ParseRefGetURI 严格解析 ref_get(uri) 入参：仅接受带权威段的单条 event_ref（含 /<seq>）或位置无关 artifact://<sha256>，
// 显式拒绝缺权威段短写、裸 scope_ref、dm://、local-private 与 #seq。
func ParseRefGetURI(raw string) (ParsedURI, error) {
	u, err := ParseRefURI(raw)
	if err != nil {
		return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "%s", err.Error())
	}
	if !u.IsEventRef() && !u.IsArtifact() {
		return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "ref_get 仅接受带权威段与 /<seq> 的 event_ref 或 artifact://<sha256>，拒绝裸作用域或歧义短写：%q", raw)
	}
	return u, nil
}

// ExpandLocalScopeRef 仅在明确绑定单一权威域的本地上下文中展开省略权威段的短写（如 board://<swarm>/<epoch>）。
// 若 boundAuthority 为空或存在歧义，立即返回 INVALID_SCOPE_REF。
func ExpandLocalScopeRef(raw, boundAuthority string) (ParsedURI, error) {
	if u, err := ParseScopeRef(raw); err == nil {
		return u, nil
	}
	if !isValidSegment(boundAuthority) {
		return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "省略权威段时必须提供合法的 boundAuthority：%q", raw)
	}
	if strings.ContainsAny(raw, "#?") {
		return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "规范 URI 严禁携带 # 或 ?：%q", raw)
	}
	schemeRaw, rest, ok := strings.Cut(raw, "://")
	if !ok {
		return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法本地短写 URI：%q", raw)
	}
	parts := strings.Split(rest, "/")
	if len(parts) != 2 {
		return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "本地短写 scope_ref 必须恰为 2 段 <scope>/<epoch>：%q", raw)
	}
	expanded := fmt.Sprintf("%s://%s/%s/%s", schemeRaw, boundAuthority, parts[0], parts[1])
	return ParseScopeRef(expanded)
}

// FormatScopeRef 将 StreamKey 格式化为带权威段的标准路径段 scope_ref。
func FormatScopeRef(sk *nervv1.StreamKey) (string, error) {
	if err := ValidateStreamKey(sk); err != nil {
		return "", err
	}
	switch sk.GetScopeKind() {
	case nervv1.ScopeKind_SCOPE_KIND_SWARM:
		return fmt.Sprintf("board://%s/%s/%d", sk.GetAuthorityId(), sk.GetScopeId(), sk.GetHomeEpoch()), nil
	case nervv1.ScopeKind_SCOPE_KIND_ROOM:
		return fmt.Sprintf("room://%s/%s/%d", sk.GetAuthorityId(), sk.GetScopeId(), sk.GetHomeEpoch()), nil
	case nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT:
		return fmt.Sprintf("forum://%s/project.%s/%d", sk.GetAuthorityId(), sk.GetScopeId(), sk.GetHomeEpoch()), nil
	case nervv1.ScopeKind_SCOPE_KIND_FORUM_GLOBAL:
		return fmt.Sprintf("forum://%s/global/%d", sk.GetAuthorityId(), sk.GetHomeEpoch()), nil
	default:
		return "", NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "未知 scope_kind：%v", sk.GetScopeKind())
	}
}

// FormatEventRefURI 将 EventRef 格式化为带权威段与 /<seq> 的标准 event_ref URI。
func FormatEventRefURI(ref *nervv1.EventRef) (string, error) {
	if ref == nil || ref.GetSeq() == 0 {
		return "", NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "event_ref 不能为空且 seq 必须 >= 1")
	}
	base, err := FormatScopeRef(ref.GetStreamKey())
	if err != nil {
		return "", NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "%s", err.Error())
	}
	return fmt.Sprintf("%s/%d", base, ref.GetSeq()), nil
}

// FormatArtifactURI 将 64 位小写 SHA-256 格式化为位置无关的 artifact://<sha256>。
func FormatArtifactURI(sha256Hex string) (string, error) {
	if !isLowerHex64(sha256Hex) {
		return "", NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "artifact sha256 必须为 64 位小写十六进制：%q", sha256Hex)
	}
	return "artifact://" + sha256Hex, nil
}

func parseArtifactURI(raw, rest string) (ParsedURI, error) {
	if strings.ContainsRune(rest, '/') {
		return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "artifact URI 必须位置无关，禁止携带 <home_node> 前缀：%q", raw)
	}
	if !isLowerHex64(rest) {
		return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "artifact sha256 必须为 64 位小写十六进制：%q", raw)
	}
	return ParsedURI{
		Raw:    raw,
		Scheme: SchemeArtifact,
		SHA256: rest,
	}, nil
}

func parseStreamURI(raw string, scheme URIScheme, rest string) (ParsedURI, error) {
	parts := strings.Split(rest, "/")
	if len(parts) != 3 && len(parts) != 4 {
		return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "规范路径段 URI 必须包含 <authority>/<scope>/<epoch>[/<seq>]（共 3 或 4 段）：%q", raw)
	}

	authority, scopeSeg, epochSeg := parts[0], parts[1], parts[2]
	if !isValidSegment(authority) || strings.ContainsRune(authority, '@') {
		return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法权威段 <authority>：%q", authority)
	}
	if !isValidSegment(scopeSeg) {
		return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法作用域段 <scope>：%q", scopeSeg)
	}
	epoch, err := parsePositiveUint64(epochSeg)
	if err != nil {
		return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "非法代次段 <epoch>：%q", epochSeg)
	}

	var kind nervv1.ScopeKind
	var scopeID string
	switch scheme {
	case SchemeBoard:
		kind = nervv1.ScopeKind_SCOPE_KIND_SWARM
		scopeID = scopeSeg
	case SchemeRoom:
		kind = nervv1.ScopeKind_SCOPE_KIND_ROOM
		scopeID = scopeSeg
	case SchemeForum:
		if scopeSeg == "global" {
			kind = nervv1.ScopeKind_SCOPE_KIND_FORUM_GLOBAL
			scopeID = "global"
		} else if projID, ok := strings.CutPrefix(scopeSeg, "project."); ok && isValidSegment(projID) {
			kind = nervv1.ScopeKind_SCOPE_KIND_FORUM_PROJECT
			scopeID = projID
		} else {
			return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "forum 作用域段必须为 project.<project_id> 或 global：%q", scopeSeg)
		}
	}

	out := ParsedURI{
		Raw:    raw,
		Scheme: scheme,
		StreamKey: &nervv1.StreamKey{
			AuthorityId: authority,
			ScopeKind:   kind,
			ScopeId:     scopeID,
			HomeEpoch:   epoch,
		},
	}

	if len(parts) == 4 {
		seq, err := parsePositiveUint64(parts[3])
		if err != nil {
			return ParsedURI{}, NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_EVENT_REF, "非法序号段 <seq>：%q", parts[3])
		}
		out.HasSeq = true
		out.Seq = seq
	}

	return out, nil
}

func parsePositiveUint64(s string) (uint64, error) {
	if s == "" || (len(s) > 1 && s[0] == '0') {
		return 0, errors.New("non-canonical uint64")
	}
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil || v == 0 {
		return 0, errors.New("must be >= 1")
	}
	return v, nil
}

func isValidSegment(s string) bool {
	if s == "" || s == "." || s == ".." {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		isSafePunct := c == '-' || c == '_' || c == '.'
		if !isAlphaNum && !isSafePunct {
			return false
		}
	}
	return true
}

func isLowerHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	_, err := hex.DecodeString(s)
	return err == nil
}
