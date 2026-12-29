package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lose4578/nerv-swarm/internal/platform/localstore"
	"github.com/lose4578/nerv-swarm/vnext/core"
)

const artifactPreviewMaxBytes = 256

// PutArtifact 按 SHA-256 内容寻址去重落盘并记录 SQLite 元数据，确保哈希完整且零重复写入。
func (s *SQLiteStore) PutArtifact(ctx context.Context, art core.Artifact) (core.Artifact, error) {
	if art.Size < 0 {
		return core.Artifact{}, fmt.Errorf("%w: artifact.size 不能为负数 (%d)", core.ErrInvalidArgument, art.Size)
	}
	data := art.Data
	if data == nil {
		data = []byte{}
	}
	if art.Size > 0 && art.Size != int64(len(data)) {
		return core.Artifact{}, fmt.Errorf("%w: artifact.size 声明为 %d，实际载荷为 %d 字节", core.ErrInvalidArgument, art.Size, len(data))
	}

	computed := sha256Hex(data)
	if strings.TrimSpace(art.SHA256) != "" {
		want, err := core.ParseArtifactURI(art.SHA256)
		if err != nil {
			return core.Artifact{}, err
		}
		if want != computed {
			return core.Artifact{}, fmt.Errorf("%w: artifact.sha256 与载荷不一致，声明 %s，实际 %s", core.ErrInvalidArgument, want, computed)
		}
	}
	if strings.TrimSpace(art.URI) != "" {
		want, err := core.ParseArtifactURI(art.URI)
		if err != nil {
			return core.Artifact{}, err
		}
		if want != computed {
			return core.Artifact{}, fmt.Errorf("%w: artifact.uri 与载荷不一致，声明 %s，实际 %s", core.ErrInvalidArgument, want, computed)
		}
	}

	art.SHA256 = computed
	art.URI = core.ArtifactURI(computed)
	art.Size = int64(len(data))
	if art.CreatedAt.IsZero() {
		art.CreatedAt = time.Now().UTC()
	} else {
		art.CreatedAt = art.CreatedAt.UTC()
	}

	if err := ctx.Err(); err != nil {
		return core.Artifact{}, err
	}
	s.artifactMu.Lock()
	defer s.artifactMu.Unlock()
	if s.closed.Load() {
		return core.Artifact{}, localstore.ErrProjectionClosed
	}

	blobPath := s.artifactBlobPath(computed)
	if err := ensureArtifactBlob(blobPath, computed, data); err != nil {
		return core.Artifact{}, err
	}

	var stored core.Artifact
	err := s.proj.ApplyBatch(ctx, func(tx *localstore.ProjectionTx) error {
		var existing core.Artifact
		var createdNS int64
		err := tx.QueryRow(ctx, `
SELECT sha256, uri, swarm_id, owner_id, content_type, filename, size, created_at
FROM vnext_artifacts
WHERE sha256 = ?`, computed).Scan(
			&existing.SHA256, &existing.URI, &existing.SwarmID, &existing.OwnerID,
			&existing.ContentType, &existing.Filename, &existing.Size, &createdNS,
		)
		if err == nil {
			existing.CreatedAt = nanoToUTC(createdNS)
			stored = existing
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}

		preview, err := buildArtifactPreview(data)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
INSERT INTO vnext_artifacts (
	sha256, uri, swarm_id, owner_id, content_type, filename, size, preview, created_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			art.SHA256, art.URI, art.SwarmID, art.OwnerID, art.ContentType,
			art.Filename, art.Size, preview, art.CreatedAt.UnixNano(),
		); err != nil {
			return err
		}
		stored = art
		return nil
	})
	if err != nil {
		return core.Artifact{}, err
	}
	stored.Data = append([]byte(nil), data...)
	return stored, nil
}

// GetArtifact 根据 artifact://<sha256> 或裸 SHA-256 读取元数据与载荷，并强制校验文件完整性。
func (s *SQLiteStore) GetArtifact(ctx context.Context, sha256OrURI string) (core.Artifact, error) {
	shaHex, err := core.ParseArtifactURI(sha256OrURI)
	if err != nil {
		return core.Artifact{}, err
	}

	var art core.Artifact
	var createdNS int64
	found, err := s.queryOne(ctx, `
SELECT sha256, uri, swarm_id, owner_id, content_type, filename, size, created_at
FROM vnext_artifacts
WHERE sha256 = ?`,
		[]any{shaHex},
		func(rows *sql.Rows) error {
			return rows.Scan(
				&art.SHA256, &art.URI, &art.SwarmID, &art.OwnerID,
				&art.ContentType, &art.Filename, &art.Size, &createdNS,
			)
		},
	)
	if err != nil {
		return core.Artifact{}, err
	}
	if !found {
		return core.Artifact{}, fmt.Errorf("%w: artifact %s", core.ErrNotFound, shaHex)
	}
	art.CreatedAt = nanoToUTC(createdNS)

	blobPath := s.artifactBlobPath(shaHex)
	data, err := os.ReadFile(blobPath)
	if err != nil {
		return core.Artifact{}, fmt.Errorf("%w: 读取对象文件失败 (%s): %w", ErrArtifactCorrupted, shaHex, err)
	}
	if int64(len(data)) != art.Size {
		return core.Artifact{}, fmt.Errorf("%w: 对象 %s 大小损坏，元数据记录 %d 字节，磁盘实际 %d 字节", ErrArtifactCorrupted, shaHex, art.Size, len(data))
	}
	actual := sha256Hex(data)
	if actual != shaHex {
		return core.Artifact{}, fmt.Errorf("%w: 对象 %s 摘要损坏，期望 %s，实际 %s", ErrArtifactCorrupted, shaHex, shaHex, actual)
	}
	art.Data = data
	return art, nil
}

func (s *SQLiteStore) artifactBlobPath(shaHex string) string {
	return filepath.Join(s.artifactsDir, shaHex[:2], shaHex)
}

func ensureArtifactBlob(blobPath, expectedSHA string, data []byte) error {
	info, err := os.Stat(blobPath)
	if err == nil {
		if info.IsDir() {
			return fmt.Errorf("%w: 对象路径异常为目录 (%s)", ErrArtifactCorrupted, blobPath)
		}
		// 已存在时校验完整性但不重复写盘，确保严格去重。
		existing, rerr := os.ReadFile(blobPath)
		if rerr != nil {
			return fmt.Errorf("%w: 读取已有对象文件失败 (%s): %w", ErrArtifactCorrupted, expectedSHA, rerr)
		}
		if actual := sha256Hex(existing); actual != expectedSHA {
			return fmt.Errorf("%w: 已有对象文件 %s 已损坏，实际摘要 %s", ErrArtifactCorrupted, expectedSHA, actual)
		}
		return nil
	}
	if !os.IsNotExist(err) {
		return fmt.Errorf("检查对象文件失败 (%s): %w", expectedSHA, err)
	}

	dir := filepath.Dir(blobPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("创建对象分片目录失败: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".artifact-*.tmp")
	if err != nil {
		return fmt.Errorf("创建对象临时文件失败: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("写入对象临时文件失败: %w", err)
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("设置对象文件权限失败: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("关闭对象临时文件失败: %w", err)
	}
	if err := os.Rename(tmpPath, blobPath); err != nil {
		return fmt.Errorf("原子落盘对象文件失败: %w", err)
	}
	cleanup = false
	return nil
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func buildArtifactPreview(data []byte) (string, error) {
	if len(data) == 0 || !utf8.Valid(data) {
		return "", nil
	}
	return core.BuildHeadTailSummary(string(data), 3, 2, artifactPreviewMaxBytes)
}
