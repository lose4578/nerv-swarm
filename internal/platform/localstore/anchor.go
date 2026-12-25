package localstore

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
)

// AnchorState 为外部锚定的单调状态代，用于捕获整份合法旧备份回滚。
type AnchorState struct {
	StateGeneration uint64 `json:"state_generation"`
	MinStopEpoch    uint64 `json:"min_stop_epoch"`
	MinAuthEpoch    uint64 `json:"min_auth_epoch"`
}

// GenerationAnchor 抽象外部外锚存储（宿主机外锚文件或 Hub 侧登记记录）。
type GenerationAnchor interface {
	Load(ctx context.Context) (AnchorState, bool, error)
	Save(ctx context.Context, state AnchorState) error
}

// FileAnchor 基于独立外锚文件的原子持久实现（temp + fsync + rename）。
type FileAnchor struct {
	path string
	mu   sync.Mutex
}

// NewFileAnchor 创建独立路径的外锚存储，严禁与 local-state.db 共用同一文件。
func NewFileAnchor(path string) *FileAnchor {
	return &FileAnchor{path: path}
}

func (a *FileAnchor) Load(_ context.Context) (AnchorState, bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	data, err := os.ReadFile(a.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return AnchorState{}, false, nil
		}
		return AnchorState{}, false, err
	}
	var st AnchorState
	if err := json.Unmarshal(data, &st); err != nil {
		return AnchorState{}, false, err
	}
	return st, true, nil
}

func (a *FileAnchor) Save(_ context.Context, state AnchorState) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	if err := os.MkdirAll(filepath.Dir(a.path), 0o700); err != nil {
		return err
	}
	data, err := json.Marshal(state)
	if err != nil {
		return err
	}
	tmpPath := a.path + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return os.Rename(tmpPath, a.path)
}
