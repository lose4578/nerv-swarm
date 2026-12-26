// Package transport 提供与 M1(internal/mesh) 语义 100% 对等的纯内存 Fake 实现，
// 供 testkit/compliance 双轨零偏差验证与各泳道单测复用（绝不进入生产二进制闭包）。
package transport

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	nervv1 "github.com/nerv-project/nerv/pkg/nervpb/nerv/v1"
	"github.com/nerv-project/nerv/pkg/spi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	_ spi.MeshTransport = (*FakeMeshTransport)(nil)
	_ spi.AuthorityLog  = (*FakeAuthorityLog)(nil)
	_ spi.KVStore       = (*FakeKVStore)(nil)
	_ spi.ControlBus    = (*FakeControlBus)(nil)
	_ spi.PeerTransfer  = (*FakePeerTransfer)(nil)
)

// FakeIngressHandler 是挂在 FakeControlBus 无流 ingress 上的定序器回调。
type FakeIngressHandler func(ctx context.Context, intent *nervv1.SignedIntent) (*nervv1.OpResult, error)

// FakeMeshTransport 是 spi.MeshTransport 的纯内存对等 Fake 实现。
type FakeMeshTransport struct {
	mu      sync.RWMutex
	started bool
	closed  bool
	node    *nervv1.Node
	log     *FakeAuthorityLog
	kv      *FakeKVStore
	bus     *FakeControlBus
	peer    *FakePeerTransfer

	beaconMu   sync.Mutex
	beaconSubs map[int]chan *nervv1.NodeBeacon
	nextSubID  int
}

// NewFakeMeshTransport 构造纯内存 FakeMeshTransport（可选传入 Hub Ed25519 验签公钥）。
func NewFakeMeshTransport(nodeID, ownerID string, hubVerifyPubKey ed25519.PublicKey) *FakeMeshTransport {
	if nodeID == "" {
		nodeID = "fake-node-1"
	}
	if ownerID == "" {
		ownerID = "owner-1"
	}
	return &FakeMeshTransport{
		node: &nervv1.Node{
			NodeId:         nodeID,
			OwnerId:        ownerID,
			Track:          nervv1.NodeTrack_NODE_TRACK_STANDALONE,
			State:          nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE,
			NodeStateEpoch: 1,
			LocalTrustOnly: true,
		},
		log:        NewFakeAuthorityLog(),
		kv:         NewFakeKVStore(),
		bus:        NewFakeControlBus(),
		peer:       NewFakePeerTransfer(hubVerifyPubKey),
		beaconSubs: make(map[int]chan *nervv1.NodeBeacon),
	}
}

func (f *FakeMeshTransport) Start(_ context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "FakeMeshTransport 已关闭")
	}
	f.started = true
	f.node.Online = true
	f.node.UpdatedAt = timestamppb.Now()
	return nil
}

func (f *FakeMeshTransport) Close(_ context.Context) error {
	f.mu.Lock()
	f.closed = true
	f.started = false
	f.node.Online = false
	f.mu.Unlock()
	return nil
}

func (f *FakeMeshTransport) LocalNode(_ context.Context) (*nervv1.Node, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return proto.Clone(f.node).(*nervv1.Node), nil
}

func (f *FakeMeshTransport) AuthorityLog() spi.AuthorityLog { return f.log }
func (f *FakeMeshTransport) KVStore() spi.KVStore           { return f.kv }
func (f *FakeMeshTransport) ControlBus() spi.ControlBus     { return f.bus }
func (f *FakeMeshTransport) PeerTransfer() spi.PeerTransfer { return f.peer }

func (f *FakeMeshTransport) FakeLog() *FakeAuthorityLog   { return f.log }
func (f *FakeMeshTransport) FakeKV() *FakeKVStore         { return f.kv }
func (f *FakeMeshTransport) FakeBus() *FakeControlBus     { return f.bus }
func (f *FakeMeshTransport) FakePeer() *FakePeerTransfer  { return f.peer }

func (f *FakeMeshTransport) SendBeacon(_ context.Context, beacon *nervv1.NodeBeacon) error {
	if beacon == nil || beacon.GetNodeId() == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "NodeBeacon 缺少 node_id")
	}
	cloned := proto.Clone(beacon).(*nervv1.NodeBeacon)
	if cloned.ReportedAt == nil {
		cloned.ReportedAt = timestamppb.Now()
	}
	f.beaconMu.Lock()
	defer f.beaconMu.Unlock()
	for _, ch := range f.beaconSubs {
		select {
		case ch <- proto.Clone(cloned).(*nervv1.NodeBeacon):
		default:
		}
	}
	return nil
}

func (f *FakeMeshTransport) WatchBeacons(ctx context.Context) (<-chan *nervv1.NodeBeacon, error) {
	ch := make(chan *nervv1.NodeBeacon, 32)
	f.beaconMu.Lock()
	id := f.nextSubID
	f.nextSubID++
	f.beaconSubs[id] = ch
	f.beaconMu.Unlock()

	go func() {
		<-ctx.Done()
		f.beaconMu.Lock()
		delete(f.beaconSubs, id)
		close(ch)
		f.beaconMu.Unlock()
	}()
	return ch, nil
}

func (f *FakeMeshTransport) DisconnectPeerSessions(_ context.Context, peerOwnerID string, deniedAuthEpoch uint64) (*nervv1.CleanupPointReceipt, error) {
	if peerOwnerID == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "peerOwnerID 不能为空")
	}
	f.bus.MarkOwnerRevoked(peerOwnerID, deniedAuthEpoch)
	f.peer.RevokeOwner(peerOwnerID, deniedAuthEpoch)
	return &nervv1.CleanupPointReceipt{
		PeerOwnerId:   peerOwnerID,
		AuthEpoch:     deniedAuthEpoch,
		Component:     "mesh-transport-fake",
		ObservedState: "REVOKED_AND_DISCONNECTED(0)",
		Confirmed:     true,
		ReportedAt:    timestamppb.Now(),
	}, nil
}

// ============================================================================
// FakeAuthorityLog
// ============================================================================

type fakeStreamData struct {
	cfg              spi.AuthorityStreamConfig
	events           []*nervv1.CanonicalEnvelope
	totalBytes       int64
	tailDigest       []byte
	recoveryRequired bool
	recoveryReason   string
}

type FakeAuthorityLog struct {
	mu      sync.RWMutex
	streams map[string]*fakeStreamData
}

func NewFakeAuthorityLog() *FakeAuthorityLog {
	return &FakeAuthorityLog{streams: make(map[string]*fakeStreamData)}
}

func fakeStreamKeyID(sk *nervv1.StreamKey) string {
	return fmt.Sprintf("%s|%d|%s|%d", sk.GetAuthorityId(), sk.GetScopeKind(), sk.GetScopeId(), sk.GetHomeEpoch())
}

func (l *FakeAuthorityLog) EnsureStream(_ context.Context, cfg spi.AuthorityStreamConfig) error {
	if err := spi.ValidateAuthorityStreamConfig(cfg); err != nil {
		return err
	}
	if err := spi.ValidateStreamKey(cfg.StreamKey); err != nil {
		return err
	}
	authPrefix := fmt.Sprintf("nerv.%s.", cfg.StreamKey.GetAuthorityId())
	for _, s := range cfg.Subjects {
		if !strings.HasPrefix(s, authPrefix) {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_PROFILE_POLICY_VIOLATION, "权威流 subject %q 必须以 %q 为隔离前缀", s, authPrefix)
		}
	}
	genesis, err := spi.GenesisDigest(cfg.StreamKey)
	if err != nil {
		return err
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	id := fakeStreamKeyID(cfg.StreamKey)
	if existing, ok := l.streams[id]; ok {
		if existing.recoveryRequired {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "%s", existing.recoveryReason)
		}
		return nil
	}
	l.streams[id] = &fakeStreamData{
		cfg:        cfg,
		tailDigest: genesis,
	}
	return nil
}

func (l *FakeAuthorityLog) MarkRecoveryRequired(stream *nervv1.StreamKey, reason string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if sd, ok := l.streams[fakeStreamKeyID(stream)]; ok {
		sd.recoveryRequired = true
		sd.recoveryReason = reason
	}
}

func (l *FakeAuthorityLog) Append(_ context.Context, stream *nervv1.StreamKey, expectedLastSeq uint64, env *nervv1.CanonicalEnvelope) (*nervv1.EventRef, error) {
	if err := spi.ValidateStreamKey(stream); err != nil {
		return nil, err
	}
	if env == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "待追加信封不能为空")
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	sd, ok := l.streams[fakeStreamKeyID(stream)]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "权威流不存在")
	}
	if sd.recoveryRequired {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "%s", sd.recoveryReason)
	}
	curLast := uint64(len(sd.events))
	if expectedLastSeq != curLast {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_SEQ_MISMATCH, "期望流尾 %d，实际 %d", expectedLastSeq, curLast)
	}

	cloned := proto.Clone(env).(*nervv1.CanonicalEnvelope)
	cloned.TargetStream = proto.Clone(stream).(*nervv1.StreamKey)
	if cloned.AuthorityId == "" {
		cloned.AuthorityId = stream.GetAuthorityId()
	}
	nextSeq := curLast + 1
	cloned.Ref = &nervv1.EventRef{
		StreamKey: proto.Clone(stream).(*nervv1.StreamKey),
		Seq:       nextSeq,
	}
	digest, err := spi.ComputeEventDigest(sd.tailDigest, cloned)
	if err != nil {
		return nil, err
	}
	cloned.Ref.EventDigest = digest

	raw, err := proto.Marshal(cloned)
	if err != nil {
		return nil, err
	}
	if sd.cfg.MaxBytes > 0 && sd.totalBytes+int64(len(raw)) > sd.cfg.MaxBytes {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_STORAGE_FULL_DISCARD_NEW, "超出流容量上限 MaxBytes=%d", sd.cfg.MaxBytes)
	}

	sd.events = append(sd.events, cloned)
	sd.totalBytes += int64(len(raw))
	sd.tailDigest = bytes.Clone(digest)
	return proto.Clone(cloned.Ref).(*nervv1.EventRef), nil
}

// AppendBatch 原子追加多条事件（与 NATSAuthorityLog.AppendBatch 语义 100% 对等：全有或全无）。
func (l *FakeAuthorityLog) AppendBatch(_ context.Context, stream *nervv1.StreamKey, expectedLastSeq uint64, envs []*nervv1.CanonicalEnvelope) ([]*nervv1.EventRef, error) {
	if len(envs) == 0 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "批量追加事件列表不能为空")
	}
	if err := spi.ValidateStreamKey(stream); err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	sd, ok := l.streams[fakeStreamKeyID(stream)]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "权威流不存在")
	}
	if sd.recoveryRequired {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_RECOVERY_REQUIRED, "%s", sd.recoveryReason)
	}
	curLast := uint64(len(sd.events))
	if expectedLastSeq != curLast {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_SEQ_MISMATCH, "期望流尾 %d，实际 %d", expectedLastSeq, curLast)
	}

	staged := make([]*nervv1.CanonicalEnvelope, 0, len(envs))
	refs := make([]*nervv1.EventRef, 0, len(envs))
	prevDigest := bytes.Clone(sd.tailDigest)
	var batchBytes int64
	for i, env := range envs {
		if env == nil {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "批量追加包含空信封")
		}
		cloned := proto.Clone(env).(*nervv1.CanonicalEnvelope)
		cloned.TargetStream = proto.Clone(stream).(*nervv1.StreamKey)
		if cloned.AuthorityId == "" {
			cloned.AuthorityId = stream.GetAuthorityId()
		}
		seq := curLast + uint64(i) + 1
		cloned.Ref = &nervv1.EventRef{
			StreamKey: proto.Clone(stream).(*nervv1.StreamKey),
			Seq:       seq,
		}
		digest, err := spi.ComputeEventDigest(prevDigest, cloned)
		if err != nil {
			return nil, err
		}
		cloned.Ref.EventDigest = digest
		raw, err := proto.Marshal(cloned)
		if err != nil {
			return nil, err
		}
		batchBytes += int64(len(raw))
		staged = append(staged, cloned)
		refs = append(refs, proto.Clone(cloned.Ref).(*nervv1.EventRef))
		prevDigest = digest
	}
	if sd.cfg.MaxBytes > 0 && sd.totalBytes+batchBytes > sd.cfg.MaxBytes {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_STORAGE_FULL_DISCARD_NEW, "超出流容量上限 MaxBytes=%d", sd.cfg.MaxBytes)
	}
	sd.events = append(sd.events, staged...)
	sd.totalBytes += batchBytes
	sd.tailDigest = bytes.Clone(prevDigest)
	return refs, nil
}

// ListAuthorityStreams 枚举全部非私有托管权威流（按稳定字典序排序，对齐 NATSAuthorityLog）。
func (l *FakeAuthorityLog) ListAuthorityStreams(_ context.Context) ([]*nervv1.StreamKey, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var ids []string
	for id, sd := range l.streams {
		if sd.cfg.PrivateEscrow {
			continue
		}
		ids = append(ids, id)
	}
	slices.Sort(ids)
	out := make([]*nervv1.StreamKey, 0, len(ids))
	for _, id := range ids {
		out = append(out, proto.Clone(l.streams[id].cfg.StreamKey).(*nervv1.StreamKey))
	}
	return out, nil
}

func (l *FakeAuthorityLog) Read(_ context.Context, stream *nervv1.StreamKey, afterSeq uint64, limit int) ([]*nervv1.CanonicalEnvelope, error) {
	if err := spi.ValidateStreamKey(stream); err != nil {
		return nil, err
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	sd, ok := l.streams[fakeStreamKeyID(stream)]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "权威流不存在")
	}
	n := uint64(len(sd.events))
	if afterSeq >= n {
		return nil, nil
	}
	end := n
	if limit > 0 && afterSeq+uint64(limit) < end {
		end = afterSeq + uint64(limit)
	}
	out := make([]*nervv1.CanonicalEnvelope, 0, end-afterSeq)
	for seq := afterSeq + 1; seq <= end; seq++ {
		out = append(out, proto.Clone(sd.events[seq-1]).(*nervv1.CanonicalEnvelope))
	}
	return out, nil
}

func (l *FakeAuthorityLog) ReadBySeqs(_ context.Context, stream *nervv1.StreamKey, seqs []uint64) ([]*nervv1.CanonicalEnvelope, error) {
	if err := spi.ValidateStreamKey(stream); err != nil {
		return nil, err
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	sd, ok := l.streams[fakeStreamKeyID(stream)]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "权威流不存在")
	}
	out := make([]*nervv1.CanonicalEnvelope, 0, len(seqs))
	for _, seq := range seqs {
		if seq == 0 || seq > uint64(len(sd.events)) {
			return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "序号 #%d 不存在", seq)
		}
		out = append(out, proto.Clone(sd.events[seq-1]).(*nervv1.CanonicalEnvelope))
	}
	return out, nil
}

func (l *FakeAuthorityLog) Tail(_ context.Context, stream *nervv1.StreamKey) (*nervv1.EventRef, error) {
	if err := spi.ValidateStreamKey(stream); err != nil {
		return nil, err
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	sd, ok := l.streams[fakeStreamKeyID(stream)]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "权威流不存在")
	}
	return &nervv1.EventRef{
		StreamKey:   proto.Clone(stream).(*nervv1.StreamKey),
		Seq:         uint64(len(sd.events)),
		EventDigest: bytes.Clone(sd.tailDigest),
	}, nil
}

// ============================================================================
// FakeKVStore
// ============================================================================

type fakeKVWatcher struct {
	bucket  string
	pattern string
	ch      chan spi.KVWatchEvent
}

type FakeKVStore struct {
	mu       sync.RWMutex
	buckets  map[string]map[string]spi.KVEntry
	revSeq   map[string]uint64
	watchers map[int]*fakeKVWatcher
	nextWID  int
}

func NewFakeKVStore() *FakeKVStore {
	return &FakeKVStore{
		buckets:  make(map[string]map[string]spi.KVEntry),
		revSeq:   make(map[string]uint64),
		watchers: make(map[int]*fakeKVWatcher),
	}
}

func (s *FakeKVStore) ensureBucketLocked(bucket string) map[string]spi.KVEntry {
	b, ok := s.buckets[bucket]
	if !ok {
		b = make(map[string]spi.KVEntry)
		s.buckets[bucket] = b
	}
	return b
}

func (s *FakeKVStore) notifyLocked(ev spi.KVWatchEvent) {
	for _, w := range s.watchers {
		if w.bucket == ev.Entry.Bucket && matchKVPattern(w.pattern, ev.Entry.Key) {
			cp := ev
			cp.Entry.Value = bytes.Clone(ev.Entry.Value)
			select {
			case w.ch <- cp:
			default:
			}
		}
	}
}

// matchKVPattern 严格对齐 NATS JetStream 主题通配语义（仅 '*' 匹配单段、'>' 匹配尾部多段；斜杠尾缀如 "owner/" 严守精确键匹配）。
func matchKVPattern(pattern, key string) bool {
	if pattern == "" || pattern == ">" {
		return true
	}
	pt := strings.Split(pattern, ".")
	kt := strings.Split(key, ".")
	for i := 0; i < len(pt); i++ {
		if pt[i] == ">" {
			return i < len(kt)
		}
		if i >= len(kt) {
			return false
		}
		if pt[i] != "*" && pt[i] != kt[i] {
			return false
		}
	}
	return len(pt) == len(kt)
}

func (s *FakeKVStore) Get(_ context.Context, bucket, key string) (spi.KVEntry, error) {
	if bucket == "" || key == "" {
		return spi.KVEntry{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "bucket 与 key 均不能为空")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, ok := s.buckets[bucket]
	if !ok {
		return spi.KVEntry{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "bucket %q 不存在", bucket)
	}
	e, ok := b[key]
	if !ok {
		return spi.KVEntry{}, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "key %q 不存在", key)
	}
	e.Value = bytes.Clone(e.Value)
	return e, nil
}

func (s *FakeKVStore) Create(_ context.Context, bucket, key string, value []byte) (uint64, error) {
	if bucket == "" || key == "" {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "bucket 与 key 均不能为空")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.ensureBucketLocked(bucket)
	if _, exists := b[key]; exists {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "key %q 已存在", key)
	}
	s.revSeq[bucket]++
	rev := s.revSeq[bucket]
	e := spi.KVEntry{Bucket: bucket, Key: key, Value: bytes.Clone(value), Revision: rev, UpdatedAt: time.Now().UTC()}
	b[key] = e
	s.notifyLocked(spi.KVWatchEvent{Entry: e})
	return rev, nil
}

func (s *FakeKVStore) Update(_ context.Context, bucket, key string, value []byte, expectedRev uint64) (uint64, error) {
	if bucket == "" || key == "" {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "bucket 与 key 均不能为空")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.ensureBucketLocked(bucket)
	cur, exists := b[key]
	if !exists || cur.Revision != expectedRev {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "key %q 版本冲突", key)
	}
	s.revSeq[bucket]++
	rev := s.revSeq[bucket]
	e := spi.KVEntry{Bucket: bucket, Key: key, Value: bytes.Clone(value), Revision: rev, UpdatedAt: time.Now().UTC()}
	b[key] = e
	s.notifyLocked(spi.KVWatchEvent{Entry: e})
	return rev, nil
}

func (s *FakeKVStore) Put(_ context.Context, bucket, key string, value []byte) (uint64, error) {
	if bucket == "" || key == "" {
		return 0, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "bucket 与 key 均不能为空")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.ensureBucketLocked(bucket)
	s.revSeq[bucket]++
	rev := s.revSeq[bucket]
	e := spi.KVEntry{Bucket: bucket, Key: key, Value: bytes.Clone(value), Revision: rev, UpdatedAt: time.Now().UTC()}
	b[key] = e
	s.notifyLocked(spi.KVWatchEvent{Entry: e})
	return rev, nil
}

func (s *FakeKVStore) Delete(_ context.Context, bucket, key string, expectedRev uint64) error {
	if bucket == "" || key == "" {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "bucket 与 key 均不能为空")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.ensureBucketLocked(bucket)
	cur, exists := b[key]
	if !exists {
		if expectedRev > 0 {
			return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "key %q 不存在", key)
		}
		return nil
	}
	if expectedRev > 0 && cur.Revision != expectedRev {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_EXPECTED_REV_MISMATCH, "key %q 删除版本冲突", key)
	}
	delete(b, key)
	s.revSeq[bucket]++
	s.notifyLocked(spi.KVWatchEvent{
		Entry:   spi.KVEntry{Bucket: bucket, Key: key, Revision: s.revSeq[bucket], UpdatedAt: time.Now().UTC()},
		Deleted: true,
	})
	return nil
}

func (s *FakeKVStore) Watch(ctx context.Context, bucket, keyPattern string) (<-chan spi.KVWatchEvent, error) {
	if bucket == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "bucket 不能为空")
	}
	ch := make(chan spi.KVWatchEvent, 32)
	s.mu.Lock()
	id := s.nextWID
	s.nextWID++
	s.watchers[id] = &fakeKVWatcher{bucket: bucket, pattern: keyPattern, ch: ch}
	s.mu.Unlock()

	go func() {
		<-ctx.Done()
		s.mu.Lock()
		delete(s.watchers, id)
		close(ch)
		s.mu.Unlock()
	}()
	return ch, nil
}

// ============================================================================
// FakeControlBus
// ============================================================================

type fakeControlSub struct {
	filters   []string
	events    chan spi.ControlMessage
	mu        sync.Mutex
	acked     int
	closeOnce sync.Once
	closed    bool
}

func (s *fakeControlSub) matches(subject string) bool {
	for _, f := range s.filters {
		if matchKVPattern(f, subject) {
			return true
		}
	}
	return false
}

func (s *fakeControlSub) Events() <-chan spi.ControlMessage { return s.events }
func (s *fakeControlSub) Ack(_ context.Context, _ spi.ControlMessage) error {
	s.mu.Lock()
	s.acked++
	s.mu.Unlock()
	return nil
}
func (s *fakeControlSub) Close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		close(s.events)
		s.mu.Unlock()
	})
	return nil
}

type FakeControlBus struct {
	mu       sync.RWMutex
	handlers map[string]FakeIngressHandler
	history  []spi.ControlMessage
	subs     map[string]*fakeControlSub
	revoked  map[string]uint64
}

func NewFakeControlBus() *FakeControlBus {
	return &FakeControlBus{
		handlers: make(map[string]FakeIngressHandler),
		subs:     make(map[string]*fakeControlSub),
		revoked:  make(map[string]uint64),
	}
}

func (b *FakeControlBus) RegisterIngressHandler(ingressSubject string, h FakeIngressHandler) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.handlers[ingressSubject] = h
}

func (b *FakeControlBus) MarkOwnerRevoked(peerOwnerID string, deniedAuthEpoch uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if cur, ok := b.revoked[peerOwnerID]; !ok || deniedAuthEpoch > cur {
		b.revoked[peerOwnerID] = deniedAuthEpoch
	}
}

func (b *FakeControlBus) Submit(ctx context.Context, ingressSubject string, intent *nervv1.SignedIntent) (*nervv1.OpResult, error) {
	if ingressSubject == "" || intent == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "ingressSubject 与 intent 不能为空")
	}
	if err := spi.ValidateOpKey(intent.GetOpKey()); err != nil {
		return nil, err
	}
	b.mu.RLock()
	denied, isRevoked := b.revoked[intent.GetSigner().GetOwnerId()]
	h := b.handlers[ingressSubject]
	b.mu.RUnlock()

	if isRevoked && intent.GetAuthEpoch() < denied {
		return &nervv1.OpResult{
			Key:       intent.GetOpKey(),
			Status:    nervv1.OutcomeStatus_OUTCOME_STATUS_REJECTED,
			ErrorCode: nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE,
			Reason:    "owner revoked",
		}, nil
	}
	if h == nil {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_HOME_UNAVAILABLE, "ingress %q 无响应定序器", ingressSubject)
	}
	return h(ctx, proto.Clone(intent).(*nervv1.SignedIntent))
}

func (b *FakeControlBus) PublishControl(_ context.Context, subject string, env *nervv1.CanonicalEnvelope) error {
	if subject == "" || env == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "subject 与 envelope 不能为空")
	}
	cm := spi.ControlMessage{
		Subject:    subject,
		Envelope:   proto.Clone(env).(*nervv1.CanonicalEnvelope),
		ReceivedAt: time.Now().UTC(),
	}
	b.mu.Lock()
	b.history = append(b.history, cm)
	for _, sub := range b.subs {
		if sub.matches(subject) {
			sub.mu.Lock()
			if !sub.closed {
				select {
				case sub.events <- spi.ControlMessage{
					Subject:    cm.Subject,
					Envelope:   proto.Clone(cm.Envelope).(*nervv1.CanonicalEnvelope),
					ReceivedAt: cm.ReceivedAt,
				}:
				default:
				}
			}
			sub.mu.Unlock()
		}
	}
	b.mu.Unlock()
	return nil
}

func expandFakeControlFilters(rawFilters []string) []string {
	seen := make(map[string]struct{})
	var out []string
	add := func(f string) {
		f = strings.TrimSpace(f)
		if f == "" {
			return
		}
		if _, ok := seen[f]; !ok {
			seen[f] = struct{}{}
			out = append(out, f)
		}
	}
	for _, rf := range rawFilters {
		for _, part := range strings.Split(rf, ",") {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			add(part)
			if rest, ok := strings.CutPrefix(part, "nerv.ctl.node."); ok {
				nodeSeg, _, _ := strings.Cut(rest, ".")
				if nodeSeg != "" && nodeSeg != "all" && nodeSeg != "*" && nodeSeg != ">" {
					add("nerv.ctl.node.all.>")
				}
			}
		}
	}
	return out
}

func (b *FakeControlBus) SubscribeControl(ctx context.Context, consumerName, subjectFilter string) (spi.ControlSubscription, error) {
	if consumerName == "" || subjectFilter == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "consumerName 与 subjectFilter 不能为空")
	}
	return b.SubscribeControlMulti(ctx, consumerName, []string{subjectFilter})
}

func (b *FakeControlBus) SubscribeControlMulti(_ context.Context, consumerName string, subjectFilters []string) (spi.ControlSubscription, error) {
	if consumerName == "" || len(subjectFilters) == 0 {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "consumerName 与 subjectFilters 均不能为空")
	}
	filters := expandFakeControlFilters(subjectFilters)
	sub := &fakeControlSub{
		filters: filters,
		events:  make(chan spi.ControlMessage, 64),
	}
	b.mu.Lock()
	b.subs[consumerName] = sub
	for _, cm := range b.history {
		if sub.matches(cm.Subject) {
			sub.events <- spi.ControlMessage{
				Subject:    cm.Subject,
				Envelope:   proto.Clone(cm.Envelope).(*nervv1.CanonicalEnvelope),
				ReceivedAt: cm.ReceivedAt,
			}
		}
	}
	b.mu.Unlock()
	return sub, nil
}

// ============================================================================
// FakePeerTransfer
// ============================================================================

type FakePeerTransfer struct {
	hubVerifyPubKey ed25519.PublicKey
	mu              sync.RWMutex
	artifacts       map[string]map[string][]byte // peerNodeID -> sha256 -> bytes
	bundles         map[string][]byte            // peerNodeID|repoID|treeDigest -> bytes
	revokedOwners   map[string]uint64
	minNodeEpoch    map[string]uint64
}

func NewFakePeerTransfer(hubVerifyPubKey ed25519.PublicKey) *FakePeerTransfer {
	return &FakePeerTransfer{
		hubVerifyPubKey: bytes.Clone(hubVerifyPubKey),
		artifacts:       make(map[string]map[string][]byte),
		bundles:         make(map[string][]byte),
		revokedOwners:   make(map[string]uint64),
		minNodeEpoch:    make(map[string]uint64),
	}
}

func (p *FakePeerTransfer) RevokeOwner(ownerID string, epoch uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.revokedOwners[ownerID] = epoch
}

func (p *FakePeerTransfer) PutBundle(peerNodeID string, binding *nervv1.WorkspaceBinding, data []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.bundles[peerNodeID+"|"+binding.GetRepoId()+"|"+binding.GetTreeDigest()] = bytes.Clone(data)
}

func fakeCanonicalAdmissionBytes(cred *nervv1.NodeAdmissionCred) []byte {
	var buf bytes.Buffer
	writeStr := func(s string) {
		_ = binary.Write(&buf, binary.BigEndian, uint32(len(s)))
		buf.WriteString(s)
	}
	writeBytes := func(b []byte) {
		_ = binary.Write(&buf, binary.BigEndian, uint32(len(b)))
		buf.Write(b)
	}
	buf.WriteString("nerv.node_admission.v1\x00")
	writeStr(cred.GetOwnerId())
	writeStr(cred.GetNodeId())
	writeBytes(cred.GetNodePubkey())
	scopes := slices.Clone(cred.GetAllowedScopes())
	slices.Sort(scopes)
	_ = binary.Write(&buf, binary.BigEndian, uint32(len(scopes)))
	for _, sc := range scopes {
		writeStr(sc)
	}
	_ = binary.Write(&buf, binary.BigEndian, uint32(cred.GetNodeState()))
	_ = binary.Write(&buf, binary.BigEndian, cred.GetNodeStateEpoch())
	var expNs int64
	if cred.GetExpiresAt() != nil {
		expNs = cred.GetExpiresAt().AsTime().UTC().UnixNano()
	}
	_ = binary.Write(&buf, binary.BigEndian, uint64(expNs))
	return buf.Bytes()
}

func (p *FakePeerTransfer) VerifyAdmission(_ context.Context, cred *nervv1.NodeAdmissionCred, observedStateEpoch uint64) error {
	if cred == nil {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "缺少 NodeAdmissionCred")
	}
	if len(p.hubVerifyPubKey) != ed25519.PublicKeySize {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "未配置可信 Hub 公钥（fail-closed）")
	}
	p.mu.RLock()
	_, ownerRevoked := p.revokedOwners[cred.GetOwnerId()]
	localMin := p.minNodeEpoch[cred.GetNodeId()]
	p.mu.RUnlock()
	if ownerRevoked {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "Owner 已被撤权")
	}
	if cred.GetNodeState() != nervv1.NodeLifecycleState_NODE_LIFECYCLE_STATE_ACTIVE {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "节点状态非 ACTIVE")
	}
	if cred.GetExpiresAt() == nil || time.Now().UTC().After(cred.GetExpiresAt().AsTime().UTC()) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE, "准入凭证已过期")
	}
	if cred.GetNodeStateEpoch() < max(observedStateEpoch, localMin) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_EPOCH_STALE, "准入凭证代次过期")
	}
	if len(cred.GetHubSignature()) != ed25519.SignatureSize || !ed25519.Verify(p.hubVerifyPubKey, fakeCanonicalAdmissionBytes(cred), cred.GetHubSignature()) {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_AUTH_DENIED, "准入凭证验签失败")
	}
	return nil
}

func (p *FakePeerTransfer) PushArtifact(ctx context.Context, peerNodeID string, cred *nervv1.NodeAdmissionCred, sha256Hex string, data []byte) error {
	if err := p.VerifyAdmission(ctx, cred, 0); err != nil {
		return err
	}
	if _, err := spi.FormatArtifactURI(sha256Hex); err != nil {
		return err
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != sha256Hex {
		return spi.NewError(nervv1.ErrorCode_ERROR_CODE_ARTIFACT_UNREACHABLE, "SHA-256 不匹配")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.artifacts[peerNodeID] == nil {
		p.artifacts[peerNodeID] = make(map[string][]byte)
	}
	p.artifacts[peerNodeID][sha256Hex] = bytes.Clone(data)
	return nil
}

func (p *FakePeerTransfer) FetchArtifact(ctx context.Context, peerNodeID string, cred *nervv1.NodeAdmissionCred, sha256Hex string) ([]byte, error) {
	if err := p.VerifyAdmission(ctx, cred, 0); err != nil {
		return nil, err
	}
	if _, err := spi.FormatArtifactURI(sha256Hex); err != nil {
		return nil, err
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	b, ok := p.artifacts[peerNodeID][sha256Hex]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "制品不存在")
	}
	return bytes.Clone(b), nil
}

func (p *FakePeerTransfer) FetchGitBundle(ctx context.Context, peerNodeID string, cred *nervv1.NodeAdmissionCred, binding *nervv1.WorkspaceBinding) ([]byte, error) {
	if err := p.VerifyAdmission(ctx, cred, 0); err != nil {
		return nil, err
	}
	if binding == nil || binding.GetRepoId() == "" || binding.GetTreeDigest() == "" {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_INVALID_SCOPE_REF, "WorkspaceBinding 非法")
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	b, ok := p.bundles[peerNodeID+"|"+binding.GetRepoId()+"|"+binding.GetTreeDigest()]
	if !ok {
		return nil, spi.NewError(nervv1.ErrorCode_ERROR_CODE_NOT_FOUND, "git bundle 不存在")
	}
	return bytes.Clone(b), nil
}
