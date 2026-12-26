//go:build windows

package adapter

import (
	"errors"
	"strings"
	"syscall"
)

// windowsExecRefused reports whether err is the CreateProcess refusal for
// batch shims ("not a valid Win32 application", exit code 193).
func windowsExecRefused(err error) bool {
	if errors.Is(err, syscall.Errno(193)) {
		return true
	}
	return strings.Contains(strings.ToLower(err.Error()), "not a valid win32 application")
}
