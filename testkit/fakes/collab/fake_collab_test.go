package fakecollab

import (
	"testing"

	"github.com/nerv-project/nerv/pkg/spi"
	"github.com/nerv-project/nerv/testkit/compliance"
)

func TestFakeCollabCompliance(t *testing.T) {
	compliance.RunCollabComplianceSuite(t, func(t *testing.T) (spi.CollabEngine, spi.RefResolver, spi.WorkspaceManager) {
		f := New("hub-comp", "node-comp")
		return f, f, f
	})
}
