package collab

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// PutArtifact 写入位置无关的内容寻址制品（artifact://<sha256>），本地落盘并做 SHA-256 验真。
func (e *Engine) PutArtifact(_ context.Context, req *nervv1.PutArtifactRequest) (*nervv1.ArtifactDescriptor, *nervv1.OpResult, error) {
	if req == nil {
		return nil, nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "PutArtifactRequest 不能为空")
	}
	if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
		return nil, rejectedResult(req.GetOpKey(), spi.ErrorCodeOf(err), err.Error()), nil
	}

	sum := sha256.Sum256(req.GetData())
	hexSum := hex.EncodeToString(sum[:])
	uri, err := spi.FormatArtifactURI(hexSum)
	if err != nil {
		return nil, nil, err
	}

	e.wsMu.Lock()
	defer e.wsMu.Unlock()

	if err := os.MkdirAll(e.cfg.ArtifactDir, 0o700); err != nil {
		return nil, nil, err
	}
	blobPath := filepath.Join(e.cfg.ArtifactDir, hexSum)
	if _, err := os.Stat(blobPath); os.IsNotExist(err) {
		tmpPath := blobPath + ".tmp"
		if err := os.WriteFile(tmpPath, req.GetData(), 0o600); err != nil {
			return nil, nil, err
		}
		if err := os.Rename(tmpPath, blobPath); err != nil {
			_ = os.Remove(tmpPath)
			return nil, nil, err
		}
	}

	desc := &nervv1.ArtifactDescriptor{
		Uri:              uri,
		Sha256:           hexSum,
		SizeBytes:        uint64(len(req.GetData())),
		MediaType:        req.GetMediaType(),
		WorkspaceBinding: proto.Clone(req.GetWorkspaceBinding()).(*nervv1.WorkspaceBinding),
		LocalOnly:        req.GetLocalOnly(),
		ProviderNodeIds:  []string{e.cfg.LocalNodeID},
		CreatedAt:        timestamppb.New(e.now()),
	}
	e.artifacts[hexSum] = desc

	res := &nervv1.OpResult{
		Key:    proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Receipt: &nervv1.Receipt{
			OpKey:         proto.Clone(req.GetOpKey()).(*nervv1.OpKey),
			IntentDigest:  sum[:],
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
			AuthorityId:   e.cfg.AuthorityID,
			IssuedAt:      timestamppb.New(e.now()),
			EffectEvidence: &nervv1.EffectEvidence{
				EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
				EffectRef:     uri,
				EffectDigest:  sum[:],
			},
		},
	}
	e.recordOpLedger(req.GetOpKey(), sum[:], res)
	return proto.Clone(desc).(*nervv1.ArtifactDescriptor), res, nil
}

// GetArtifact 按位置无关 artifact://<sha256> 读取制品字节并强制核对 SHA-256 摘要。
func (e *Engine) GetArtifact(_ context.Context, _ *nervv1.Principal, uri string) (*nervv1.ArtifactDescriptor, []byte, error) {
	parsed, err := spi.ParseArtifactURI(uri)
	if err != nil {
		return nil, nil, err
	}
	e.wsMu.Lock()
	desc, ok := e.artifacts[parsed.SHA256]
	e.wsMu.Unlock()

	blobPath := filepath.Join(e.cfg.ArtifactDir, parsed.SHA256)
	data, err := os.ReadFile(blobPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_ARTIFACT_UNREACHABLE, "制品字节尚未到达执行侧: %s", uri)
		}
		return nil, nil, err
	}
	actual := sha256.Sum256(data)
	if hex.EncodeToString(actual[:]) != parsed.SHA256 {
		return nil, nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "制品 SHA-256 校验失败: %s", uri)
	}
	if !ok {
		desc = &nervv1.ArtifactDescriptor{
			Uri:       uri,
			Sha256:    parsed.SHA256,
			SizeBytes: uint64(len(data)),
		}
	}
	return proto.Clone(desc).(*nervv1.ArtifactDescriptor), data, nil
}

// CheckArtifactReachable 实现触发器字节可达门禁（T11）：字节未达目标执行侧或摘要损坏前返回 false。
func (e *Engine) CheckArtifactReachable(_ context.Context, targetNodeID, uri string) (bool, error) {
	parsed, err := spi.ParseArtifactURI(uri)
	if err != nil {
		return false, err
	}
	if targetNodeID != "" && e.cfg.LocalNodeID != "" && targetNodeID != e.cfg.LocalNodeID {
		e.wsMu.Lock()
		desc, ok := e.artifacts[parsed.SHA256]
		e.wsMu.Unlock()
		if !ok {
			return false, nil
		}
		for _, nid := range desc.GetProviderNodeIds() {
			if nid == targetNodeID {
				return true, nil
			}
		}
		return false, nil
	}

	blobPath := filepath.Join(e.cfg.ArtifactDir, parsed.SHA256)
	data, err := os.ReadFile(blobPath)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	actual := sha256.Sum256(data)
	return hex.EncodeToString(actual[:]) == parsed.SHA256, nil
}

// OperateLease 管理仓库集成点租约（ACQUIRE / RENEW / RELEASE / PUBLISH），非受管路径显式标 advisory_only=true。
func (e *Engine) OperateLease(ctx context.Context, req *nervv1.OperateLeaseRequest) (*nervv1.LeaseRecord, *nervv1.OpResult, error) {
	if req == nil {
		return nil, nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "OperateLeaseRequest 不能为空")
	}
	if err := spi.ValidateOpKey(req.GetOpKey()); err != nil {
		return nil, rejectedResult(req.GetOpKey(), spi.ErrorCodeOf(err), err.Error()), nil
	}
	if req.GetRepoId() == "" || req.GetTargetRef() == "" {
		return nil, rejectedResult(req.GetOpKey(), nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "repo_id 与 target_ref 均不能为空"), nil
	}

	if req.GetAction() == nervv1.LeaseAction_LEASE_ACTION_PUBLISH {
		res, err := e.PublishRef(ctx, &nervv1.PublishRefRequest{
			Key:             req.GetOpKey(),
			RepoId:          req.GetRepoId(),
			TargetRef:       req.GetTargetRef(),
			ExpectedHead:    req.GetExpectedHead(),
			NewCommit:       req.GetNewCommit(),
			TreeDigest:      req.GetTreeDigest(),
			GrantEpoch:      req.GetGrantEpoch(),
			VerificationRef: req.GetVerificationRef(),
		})
		e.wsMu.Lock()
		rec := e.leases[leaseKey(req.GetRepoId(), req.GetTargetRef())]
		e.wsMu.Unlock()
		return proto.Clone(rec).(*nervv1.LeaseRecord), res, err
	}

	e.wsMu.Lock()
	defer e.wsMu.Unlock()

	lkey := leaseKey(req.GetRepoId(), req.GetTargetRef())
	cur := e.leases[lkey]
	now := e.now()
	ttl := time.Duration(req.GetTtlSeconds()) * time.Second
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	_, isManaged := e.repoPaths[req.GetRepoId()]

	switch req.GetAction() {
	case nervv1.LeaseAction_LEASE_ACTION_ACQUIRE:
		if cur != nil && cur.GetExpiresAt() != nil && cur.GetExpiresAt().AsTime().After(now) &&
			cur.GetHolder().GetSubjectId() != req.GetOpKey().GetSubjectId() {
			return proto.Clone(cur).(*nervv1.LeaseRecord), rejectedResult(req.GetOpKey(), nervv1.ErrorCode_ERROR_CODE_GRANT_EPOCH_STALE, "目标 ref 租约正由其他主体持有"), nil
		}
		var nextEpoch uint64 = 1
		if cur != nil {
			nextEpoch = cur.GetGrantEpoch() + 1
		}
		rec := &nervv1.LeaseRecord{
			RepoId:       req.GetRepoId(),
			TargetRef:    req.GetTargetRef(),
			Holder:       &nervv1.Principal{Issuer: req.GetOpKey().GetIssuer(), SubjectId: req.GetOpKey().GetSubjectId()},
			GrantEpoch:   nextEpoch,
			AdvisoryOnly: !isManaged,
			ExpiresAt:    timestamppb.New(now.Add(ttl)),
		}
		e.leases[lkey] = rec
		return proto.Clone(rec).(*nervv1.LeaseRecord), leaseAcceptedResult(e.cfg.AuthorityID, req.GetOpKey(), nextEpoch, now), nil

	case nervv1.LeaseAction_LEASE_ACTION_RENEW:
		if cur == nil || cur.GetGrantEpoch() != req.GetGrantEpoch() {
			return nil, rejectedResult(req.GetOpKey(), nervv1.ErrorCode_ERROR_CODE_GRANT_EPOCH_STALE, "续约 grant_epoch 失配"), nil
		}
		cur.ExpiresAt = timestamppb.New(now.Add(ttl))
		return proto.Clone(cur).(*nervv1.LeaseRecord), leaseAcceptedResult(e.cfg.AuthorityID, req.GetOpKey(), cur.GetGrantEpoch(), now), nil

	case nervv1.LeaseAction_LEASE_ACTION_RELEASE:
		if cur == nil || cur.GetGrantEpoch() != req.GetGrantEpoch() {
			return nil, rejectedResult(req.GetOpKey(), nervv1.ErrorCode_ERROR_CODE_GRANT_EPOCH_STALE, "释放租约 grant_epoch 失配"), nil
		}
		cur.ExpiresAt = timestamppb.New(now.Add(-time.Second))
		return proto.Clone(cur).(*nervv1.LeaseRecord), leaseAcceptedResult(e.cfg.AuthorityID, req.GetOpKey(), cur.GetGrantEpoch(), now), nil

	default:
		return nil, rejectedResult(req.GetOpKey(), nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "未知 LeaseAction"), nil
	}
}

// PublishRef 执行受管仓库集成点原子发布（T11 四项单变量独立核验 + git update-ref --stdin CAS）。
func (e *Engine) PublishRef(ctx context.Context, req *nervv1.PublishRefRequest) (*nervv1.OpResult, error) {
	if req == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "PublishRefRequest 不能为空")
	}
	if err := spi.ValidateOpKey(req.GetKey()); err != nil {
		return rejectedResult(req.GetKey(), spi.ErrorCodeOf(err), err.Error()), nil
	}
	if e.recoveryRequired.Load() {
		return rejectedResult(req.GetKey(), nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "系统处于恢复冻结态"), nil
	}

	e.wsMu.Lock()
	defer e.wsMu.Unlock()

	// 校验 1：租约存在、未过期且 grant_epoch 严格匹配。
	cur := e.leases[leaseKey(req.GetRepoId(), req.GetTargetRef())]
	if cur == nil || cur.GetGrantEpoch() != req.GetGrantEpoch() || (cur.GetExpiresAt() != nil && cur.GetExpiresAt().AsTime().Before(e.now())) {
		return rejectedResult(req.GetKey(), nervv1.ErrorCode_ERROR_CODE_GRANT_EPOCH_STALE, "租约无效、已过期或 grant_epoch 失配"), nil
	}

	// 校验 2：必须携带绑定有效 EventRef 的验证回执。
	if req.GetVerificationRef() == nil || req.GetVerificationRef().GetSeq() == 0 || len(req.GetVerificationRef().GetEventDigest()) == 0 {
		return rejectedResult(req.GetKey(), nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "缺少绑定 tree_digest 的有效验证回执 verification_ref"), nil
	}

	// 校验 3：仓库为受管集成点且目标 commit 的 Git Tree 摘要与声明 tree_digest 完全一致。
	gitDir, ok := e.repoPaths[req.GetRepoId()]
	if !ok || gitDir == "" {
		return rejectedResult(req.GetKey(), nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "非受管仓库路径（ADVISORY_ONLY），拒绝受管发布"), nil
	}
	actualTree, err := runGit(ctx, gitDir, "", "rev-parse", req.GetNewCommit()+"^{tree}")
	if err != nil {
		return rejectedResult(req.GetKey(), nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "解析 new_commit tree 失败: "+err.Error()), nil
	}
	if req.GetTreeDigest() == "" || strings.TrimSpace(actualTree) != strings.TrimSpace(req.GetTreeDigest()) {
		return rejectedResult(req.GetKey(), nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH,
			fmt.Sprintf("tree_digest 失配：声明 %s，实际 %s", req.GetTreeDigest(), strings.TrimSpace(actualTree))), nil
	}

	// 校验 4：执行原子 git update-ref --stdin CAS（旧基线 expected_head 不匹配则原子拒写）。
	stdin := fmt.Sprintf("update %s %s %s\n", req.GetTargetRef(), req.GetNewCommit(), req.GetExpectedHead())
	if _, err := runGit(ctx, gitDir, stdin, "update-ref", "--stdin"); err != nil {
		return rejectedResult(req.GetKey(), nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "git update-ref CAS 冲突: "+err.Error()), nil
	}

	now := e.now()
	res := &nervv1.OpResult{
		Key:    proto.Clone(req.GetKey()).(*nervv1.OpKey),
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Receipt: &nervv1.Receipt{
			OpKey:         proto.Clone(req.GetKey()).(*nervv1.OpKey),
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
			AuthorityId:   e.cfg.AuthorityID,
			IssuedAt:      timestamppb.New(now),
			EffectEvidence: &nervv1.EffectEvidence{
				EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_EFFECT_CONFIRMED,
				EffectRef:     req.GetTargetRef() + "@" + req.GetNewCommit(),
				EffectRev:     req.GetGrantEpoch(),
				EffectDigest:  []byte(strings.TrimSpace(actualTree)),
			},
		},
	}
	e.recordOpLedger(req.GetKey(), []byte(strings.TrimSpace(actualTree)), res)
	return res, nil
}

func (e *Engine) recordOpLedger(key *nervv1.OpKey, digest []byte, res *nervv1.OpResult) {
	if key == nil || res == nil {
		return
	}
	e.seqMu.Lock()
	defer e.seqMu.Unlock()
	e.opLedger[opKeyID(key)] = &opLedgerEntry{
		issuer:       key.GetIssuer(),
		subjectID:    key.GetSubjectId(),
		targetScope:  key.GetTargetScope(),
		intentDigest: bytes.Clone(digest),
		result:       proto.Clone(res).(*nervv1.OpResult),
	}
}

func runGit(ctx context.Context, dir, stdin string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = dir
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("%w: %s", err, strings.TrimSpace(stderr.String()))
	}
	return stdout.String(), nil
}

func leaseKey(repoID, targetRef string) string {
	return repoID + "\x00" + targetRef
}

func leaseAcceptedResult(authorityID string, key *nervv1.OpKey, epoch uint64, now time.Time) *nervv1.OpResult {
	return &nervv1.OpResult{
		Key:    proto.Clone(key).(*nervv1.OpKey),
		Status: nervv1.OutcomeStatus_OUTCOME_STATUS_ACCEPTED,
		Receipt: &nervv1.Receipt{
			OpKey:         proto.Clone(key).(*nervv1.OpKey),
			EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED,
			AuthorityId:   authorityID,
			IssuedAt:      timestamppb.New(now),
			EffectEvidence: &nervv1.EffectEvidence{
				EvidenceLevel: nervv1.EvidenceLevel_EVIDENCE_LEVEL_COMMITTED,
				EffectRev:     epoch,
			},
		},
	}
}
