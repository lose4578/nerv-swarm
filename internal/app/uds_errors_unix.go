//go:build !windows

package app

import (
	"errors"
	"syscall"
)

// isUDSUnsupportedFSErr 判断底层文件系统是否明确不支持创建 Unix Domain Socket。
func isUDSUnsupportedFSErr(err error) bool {
	return errors.Is(err, syscall.EOPNOTSUPP) ||
		errors.Is(err, syscall.ENOTSUP) ||
		errors.Is(err, syscall.EROFS) ||
		errors.Is(err, syscall.ENAMETOOLONG)
}

// isUDSFallbackableErr 判断默认 UDS 路径绑定失败是否应触发本地运行期目录安全回退。
func isUDSFallbackableErr(err error) bool {
	return isUDSUnsupportedFSErr(err) || errors.Is(err, syscall.EINVAL)
}
