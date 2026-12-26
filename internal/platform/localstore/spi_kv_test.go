package localstore

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/testkit/compliance"
)

func TestLocalStateSPIKVStoreCompliance(t *testing.T) {
	compliance.RunKVStoreComplianceSuite(t, func(t *testing.T) spi.KVStore {
		t.Helper()
		db, err := OpenLocalState(context.Background(), LocalStateConfig{
			Path: filepath.Join(t.TempDir(), "local-state.db"),
		})
		if err != nil {
			t.Fatalf("OpenLocalState failed: %v", err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db.AsSPIKVStore()
	})
}
