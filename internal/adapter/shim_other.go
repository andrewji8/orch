//go:build !windows

package adapter

// windowsExecRefused is a no-op off Windows: .cmd/.bat shims do not exist
// there, so the batch-fallback path can never apply.
func windowsExecRefused(err error) bool {
	return false
}
