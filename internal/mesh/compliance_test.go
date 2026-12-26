package mesh

import (
	"crypto/ed25519"
	"crypto/rand"
	"testing"

	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/testkit/compliance"
	transportfake "github.com/nerv-project/nerv/testkit/fakes/transport"
)

// TestTransportFakeRealEquivalence 同源运行 Fake 与 Real M1 实现的黑盒合规套件，强制保证零偏差。
func TestTransportFakeRealEquivalence(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("生成 Ed25519 密钥失败: %v", err)
	}

	compliance.AssertFakeRealEquivalence(t, "MeshTransport",
		func(t *testing.T) {
			compliance.RunTransportComplianceSuite(t, func(t *testing.T) spi.MeshTransport {
				return transportfake.NewFakeMeshTransport("fake-node-1", "owner-alice", pub)
			})
		},
		func(t *testing.T) {
			compliance.RunTransportComplianceSuite(t, func(t *testing.T) spi.MeshTransport {
				tr, err := NewTransport(Config{
					Role:            RoleStandalone,
					NodeID:          "real-node-1",
					OwnerID:         "owner-alice",
					AuthorityID:     "hub-comp",
					StoreDir:        t.TempDir(),
					HubVerifyPubKey: pub,
					HubSignPrivKey:  priv,
				})
				if err != nil {
					t.Fatalf("NewTransport 失败: %v", err)
				}
				return tr
			})
		},
	)
}
