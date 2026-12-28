//go:build windows

package app

// isUDSUnsupportedFSErr 在 Windows 平台保守返回 false。
func isUDSUnsupportedFSErr(error) bool { return false }

// isUDSFallbackableErr 在 Windows 平台保守返回 false。
func isUDSFallbackableErr(error) bool { return false }
