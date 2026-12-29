package acp

import (
	"context"
	"path/filepath"
	"strings"

	"github.com/lose4578/nerv-swarm/internal/drivers/shared"
	"github.com/lose4578/nerv-swarm/internal/drivers/shared/acpclient"
	nervv1alpha1 "github.com/lose4578/nerv-swarm/pkg/nervpb/nerv/v1alpha1"
	"github.com/lose4578/nerv-swarm/pkg/spi"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var _ spi.ModelCatalogProber = (*Driver)(nil)

// ProbeModels 当目标二进制为 agy 时复用 acpclient.ProbeAgyModels 聚类基础模型与 effort_levels；
// 其他自定义 ACP 二进制诚实探测安装态并返回空模型列表（前端提供手填兜底）。
func (d *Driver) ProbeModels(ctx context.Context) (*nervv1alpha1.HarnessModelCatalog, error) {
	bin := d.opts.defaultBinary
	if strings.EqualFold(filepath.Base(bin), "agy") {
		return acpclient.ProbeAgyModels(ctx, driverName, bin)
	}
	_, ver, installed := shared.DetectBinaryVersion(ctx, bin, "--version")
	return &nervv1alpha1.HarnessModelCatalog{
		Harness:   driverName,
		Installed: installed,
		Version:   ver,
		ProbedAt:  timestamppb.Now(),
	}, nil
}
