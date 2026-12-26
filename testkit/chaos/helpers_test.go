// Package chaos 提供 nerv v3.2.1 全量可证伪故障注入与混沌验收测试套件（Doc 05 §3.2–§3.3 T1–T13、T15）。
// 全部文件采用 *_test.go 命名，严格遵循 internal/archtest 架构守护边界，仅使用真实嵌入式组件组合，严禁全 Mock 走过场。
package chaos_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nerv-project/nerv/internal/drivers/sdk"
	"github.com/nerv-project/nerv/internal/mesh"
	"github.com/nerv-project/nerv/internal/platform/localstore"
	"github.com/nerv-project/nerv/internal/policy/presence"
	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const envChaosSDKWorker = "NERV_CHAOS_SDK_WORKER"

var (
	binCacheMu  sync.Mutex
	binCacheDir string
	nervdBin    string
	nervctlBin  string
	binBuildErr error
)

func TestMain(m *testing.M) {
	// 当被 sdk.Driver 经 nerv-holder 以子进程方式拉起时，直接运行真实 SDK Worker 协议循环。
	if os.Getenv(envChaosSDKWorker) == "1" {
		if err := sdk.RunWorkerProcess(context.Background(), sdk.DefaultReferenceHandler()); err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}

	code := m.Run()

	binCacheMu.Lock()
	dir := binCacheDir
	binCacheMu.Unlock()
	if dir != "" {
		_ = os.RemoveAll(dir)
	}
	os.Exit(code)
}

func repoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("获取当前工作目录失败: %v", err)
	}
	return filepath.Clean(filepath.Join(wd, "..", ".."))
}

// buildChaosBinaries 一次性编译真实 cmd/nervd 与 cmd/nervctl 二进制并缓存至 TestMain 统一清理的临时目录。
func buildChaosBinaries(t *testing.T) (string, string) {
	t.Helper()
	binCacheMu.Lock()
	defer binCacheMu.Unlock()

	if nervdBin != "" && nervctlBin != "" {
		return nervdBin, nervctlBin
	}
	if binBuildErr != nil {
		t.Fatalf("构建测试二进制失败（缓存错误）: %v", binBuildErr)
	}

	dir, err := os.MkdirTemp("", "nerv-chaos-bins-*")
	if err != nil {
		binBuildErr = err
		t.Fatalf("创建二进制缓存目录失败: %v", err)
	}
	binCacheDir = dir
	root := repoRoot(t)

	dPath := filepath.Join(dir, "nervd")
	cmdD := exec.Command("go", "build", "-o", dPath, "./cmd/nervd")
	cmdD.Dir = root
	if out, err := cmdD.CombinedOutput(); err != nil {
		binBuildErr = fmt.Errorf("go build ./cmd/nervd: %v\n%s", err, string(out))
		t.Fatal(binBuildErr)
	}

	cPath := filepath.Join(dir, "nervctl")
	cmdC := exec.Command("go", "build", "-o", cPath, "./cmd/nervctl")
	cmdC.Dir = root
	if out, err := cmdC.CombinedOutput(); err != nil {
		binBuildErr = fmt.Errorf("go build ./cmd/nervctl: %v\n%s", err, string(out))
		t.Fatal(binBuildErr)
	}

	nervdBin = dPath
	nervctlBin = cPath
	return nervdBin, nervctlBin
}

func startRealNATS(t *testing.T, cfg mesh.Config) *mesh.Transport {
	t.Helper()
	if cfg.StoreDir == "" {
		cfg.StoreDir = t.TempDir()
	}
	tr, err := mesh.NewTransport(cfg)
	if err != nil {
		t.Fatalf("NewTransport 失败: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := tr.Start(ctx); err != nil {
		t.Fatalf("启动真实嵌入式 NATS JetStream 失败: %v", err)
	}
	t.Cleanup(func() {
		_ = tr.Close(context.Background())
	})
	return tr
}

func makeSignedIntent(
	t *testing.T,
	sk *nervv1.StreamKey,
	principal *nervv1.Principal,
	opID, payloadType string,
	payload proto.Message,
	mutate func(*nervv1.CanonicalEnvelope),
) *nervv1.SignedIntent {
	t.Helper()
	pBytes, err := proto.Marshal(payload)
	if err != nil {
		t.Fatalf("proto.Marshal payload 失败: %v", err)
	}
	stableScope, err := spi.StableStreamTargetScope(sk)
	if err != nil {
		t.Fatalf("StableStreamTargetScope 失败: %v", err)
	}
	ok := &nervv1.OpKey{
		Issuer:      principal.GetIssuer(),
		SubjectId:   principal.GetSubjectId(),
		TargetScope: stableScope,
		OpId:        opID,
	}
	env := &nervv1.CanonicalEnvelope{
		ProtocolVersion: "1.0.0",
		TargetStream:    proto.Clone(sk).(*nervv1.StreamKey),
		OpId:            opID,
		OpKey:           proto.Clone(ok).(*nervv1.OpKey),
		Principal:       proto.Clone(principal).(*nervv1.Principal),
		AuthorityId:     sk.GetAuthorityId(),
		AuthEpoch:       1,
		SubjectSubpath:  "board.main",
		From:            principal.GetSubjectId(),
		PayloadType:     payloadType,
		Payload:         pBytes,
	}
	if mutate != nil {
		mutate(env)
	}
	digest, err := spi.ComputeIntentDigest(env)
	if err != nil {
		t.Fatalf("ComputeIntentDigest 失败: %v", err)
	}
	env.IntentDigest = digest
	raw, err := proto.Marshal(env)
	if err != nil {
		t.Fatalf("proto.Marshal envelope 失败: %v", err)
	}
	return &nervv1.SignedIntent{
		ProtocolVersion:   "1.0.0",
		RequiredFeatures:  append([]string(nil), env.GetRequiredFeatures()...),
		OpKey:             ok,
		IntentDigest:      digest,
		RawEnvelopeBytes:  raw,
		Signer:            proto.Clone(principal).(*nervv1.Principal),
		TargetAuthorityId: sk.GetAuthorityId(),
		AuthEpoch:         env.GetAuthEpoch(),
		ProofKind:         nervv1.ProofKind_PROOF_KIND_ED25519_GRANT,
		ProofBytes:        []byte("chaos-sig"),
		SignedAt:          timestamppb.Now(),
	}
}

func makePolicyEnvelope(
	t *testing.T,
	authorityID, ownerID, subjectID string,
	kind nervv1.PrincipalKind,
	opID, payloadType string,
	payload proto.Message,
) *nervv1.CanonicalEnvelope {
	t.Helper()
	b, err := proto.Marshal(payload)
	if err != nil {
		t.Fatalf("proto.Marshal 失败: %v", err)
	}
	return &nervv1.CanonicalEnvelope{
		ProtocolVersion: "1.0.0",
		TargetStream: &nervv1.StreamKey{
			AuthorityId: authorityID,
			ScopeKind:   nervv1.ScopeKind_SCOPE_KIND_SWARM,
			ScopeId:     "sw-chaos",
			HomeEpoch:   1,
		},
		OpId: opID,
		Principal: &nervv1.Principal{
			Issuer:    authorityID,
			SubjectId: subjectID,
			Kind:      kind,
			OwnerId:   ownerID,
			NodeId:    "node-chaos-1",
		},
		AuthorityId: authorityID,
		AuthEpoch:   1,
		PayloadType: payloadType,
		Payload:     b,
	}
}

func makeWebAuthnProof(
	t *testing.T,
	priv *ecdsa.PrivateKey,
	origin, rpID string,
	actionDigest, nonce []byte,
	flags byte,
	signedAt time.Time,
) *nervv1.PresenceProof {
	t.Helper()
	challenge := presence.PresenceSignPayload(actionDigest, nonce)
	cdBytes, err := json.Marshal(map[string]string{
		"type":      "webauthn.get",
		"challenge": base64.RawURLEncoding.EncodeToString(challenge),
		"origin":    origin,
	})
	if err != nil {
		t.Fatalf("构造 WebAuthn clientDataJSON 失败: %v", err)
	}
	rpHash := sha256.Sum256([]byte(rpID))
	authData := make([]byte, 37)
	copy(authData[:32], rpHash[:])
	authData[32] = flags
	binary.BigEndian.PutUint32(authData[33:37], 11)

	cdHash := sha256.Sum256(cdBytes)
	signedData := append(append([]byte(nil), authData...), cdHash[:]...)
	digest := sha256.Sum256(signedData)
	sig, err := ecdsa.SignASN1(rand.Reader, priv, digest[:])
	if err != nil {
		t.Fatalf("ECDSA P-256 签名失败: %v", err)
	}
	return &nervv1.PresenceProof{
		Tier:                      nervv1.PresenceTier_PRESENCE_TIER_VERIFIED,
		ChallengeNonce:            nonce,
		ActionDigest:              actionDigest,
		WebauthnClientDataJson:    cdBytes,
		WebauthnAuthenticatorData: authData,
		WebauthnSignature:         sig,
		WebauthnOrigin:            origin,
		SignedAt:                  timestamppb.New(signedAt),
	}
}

func makeDeviceProof(deviceID string, priv ed25519.PrivateKey, actionDigest, nonce []byte, signedAt time.Time) *nervv1.PresenceProof {
	sig := ed25519.Sign(priv, presence.PresenceSignPayload(actionDigest, nonce))
	return &nervv1.PresenceProof{
		Tier:            nervv1.PresenceTier_PRESENCE_TIER_DEVICE_BOUND,
		ChallengeNonce:  nonce,
		ActionDigest:    actionDigest,
		DeviceId:        deviceID,
		DeviceSignature: sig,
		SignedAt:        timestamppb.New(signedAt),
	}
}

func testSDKWorkerSpawnSpec(t *testing.T, id string) spi.SpawnSpec {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("定位当前测试二进制失败: %v", err)
	}
	return spi.SpawnSpec{
		InstanceID: id,
		RunEpoch:   1,
		Binary:     exe,
		Mode:       "sdk-stdio",
		ExtraEnv:   map[string]string{envChaosSDKWorker: "1"},
	}
}

func mustGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v 失败: %v\n%s", args, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func copyDirRecursive(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.WalkDir(src, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o700)
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, info.Mode().Perm())
		if err != nil {
			return err
		}
		defer out.Close()
		_, err = io.Copy(out, in)
		return err
	})
	if err != nil {
		t.Fatalf("递归复制目录 %s -> %s 失败: %v", src, dst, err)
	}
}

func hashDirSnapshot(t *testing.T, root string) map[string]string {
	t.Helper()
	snap := make(map[string]string)
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(b)
		snap[filepath.ToSlash(rel)] = hex.EncodeToString(sum[:])
		return nil
	})
	if err != nil {
		t.Fatalf("计算目录快照 %s 失败: %v", root, err)
	}
	return snap
}

func reserveFreeLoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("分配空闲回环端口失败: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func runCLI(t *testing.T, bin string, env []string, args ...string) (string, string, int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Env = env
	var stdout, stderr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	code := 0
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			code = exitErr.ExitCode()
		} else {
			t.Fatalf("执行命令 %s %v 异常: %v", bin, args, err)
		}
	}
	return stdout.String(), stderr.String(), code
}

func openChaosLocalState(t *testing.T, dir string, migs []localstore.Migration) (*localstore.LocalStateDB, *localstore.FileAnchor) {
	t.Helper()
	anchor := localstore.NewFileAnchor(filepath.Join(dir, "state.anchor"))
	db, err := localstore.OpenLocalState(context.Background(), localstore.LocalStateConfig{
		Path:       filepath.Join(dir, "local-state.db"),
		Anchor:     anchor,
		Migrations: migs,
	})
	if err != nil {
		t.Fatalf("打开 local-state.db 失败: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, anchor
}
