package antigravity

import (
	"context"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared/acpclient"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
)

var _ spi.ModelCatalogProber = (*Driver)(nil)

// ProbeModels 执行 `agy models` 探测节点上 Antigravity 可用基础模型与各自精确 effort_levels。
func (d *Driver) ProbeModels(ctx context.Context) (*nervv1alpha1.HarnessModelCatalog, error) {
	return acpclient.ProbeAgyModels(ctx, driverName, d.opts.defaultBinary)
}
