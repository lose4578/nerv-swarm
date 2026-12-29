package shared

import (
	"fmt"
	"slices"
	"sync"

	"github.com/lose4578/nerv-swarm/pkg/spi"
)

var _ spi.DriverRegistry = (*Registry)(nil)

// Registry 线程安全地管理全部零互赖 HarnessDriver 实例。
type Registry struct {
	mu      sync.RWMutex
	drivers map[string]spi.HarnessDriver
}

// NewRegistry 创建空驱动注册表。
func NewRegistry() *Registry {
	return &Registry{
		drivers: make(map[string]spi.HarnessDriver),
	}
}

// Register 注册指定名称的驱动（空名、空驱动或重复注册均立即报错）。
func (r *Registry) Register(name string, driver spi.HarnessDriver) error {
	if name == "" {
		return fmt.Errorf("驱动名称不能为空")
	}
	if driver == nil {
		return fmt.Errorf("驱动实例 %q 不能为空", name)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.drivers[name]; exists {
		return fmt.Errorf("驱动 %q 已注册，禁止重复覆盖", name)
	}
	r.drivers[name] = driver
	return nil
}

// Get 按名称查找已注册驱动。
func (r *Registry) Get(name string) (spi.HarnessDriver, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	d, ok := r.drivers[name]
	return d, ok
}

// List 返回按字典序排列的全部已注册驱动名称。
func (r *Registry) List() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := make([]string, 0, len(r.drivers))
	for name := range r.drivers {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}
