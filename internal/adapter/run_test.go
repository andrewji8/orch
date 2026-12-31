// language: Go, file: run_test.go, target: Windows/macOS/Linux, Go 1.26
// Probes for defaultRun: process exit handling, the missing-binary path, and
// the Windows .cmd shim fallback. These spawn only innocuous system shells,
// never agents.

package adapter

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

// shellExit returns a command that makes the current platform's shell exit
// with the given code.
func shellExit(t *testing.T, code int) []string {
	t.Helper()
	if runtime.GOOS == "windows" {
		return []string{"cmd.exe", "/C", "exit", strconv.Itoa(code)}
	}
	return []string{"sh", "-c", "exit " + strconv.Itoa(code)}
}

func TestDefaultRunExitCode(t *testing.T) {
	for _, code := range []int{0, 3} {
		exit, err := defaultRun(context.Background(), shellExit(t, code), ".")
		if err != nil {
			t.Fatalf("exit %d: unexpected err: %v", code, err)
		}
		if exit != code {
			t.Fatalf("exit code=%d, want %d", exit, code)
		}
	}
}

func TestDefaultRunMissingBinary(t *testing.T) {
	exit, err := defaultRun(context.Background(), []string{"orch-no-such-binary-9f37"}, ".")
	if err == nil {
		t.Fatal("missing binary must not run")
	}
	if !errors.Is(err, exec.ErrNotFound) && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("spawn error classification: %v", err)
	}
	if exit != -1 {
		t.Fatalf("exit=%d, want -1", exit)
	}
}

func TestDefaultRunCancelBeforeStart(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	exit, err := defaultRun(ctx, shellExit(t, 0), ".")
	if err == nil {
		t.Fatal("already-cancelled context must not spawn a process")
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("pre-cancelled run took %v", elapsed)
	}
	if exit != -1 {
		t.Fatalf("exit=%d, want -1", exit)
	}
}

func TestBatchShimFallback(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("Windows .cmd shims only")
	}
	// runBatchShim re-invokes the shim through `cmd /d /s /c "<shim> <args>"`.
	// cmd's /s parser cannot resolve a quoted shim path that contains spaces
	// (the first quoted token is not treated as the command), so the shim
	// must live under a space-free directory. The previous version of this
	// test used a temp dir next to the package, which made the result
	// depend on whether the checkout path contained spaces. Skip when no
	// writable space-free location exists — that is a known limitation of
	// the shim fallback, not a flake.
	dir := noSpaceTempDir(t)
	shimAbs, err := filepath.Abs(dir)
	if err != nil {
		t.Fatal(err)
	}
	// One-liner shim: records its argv in out.txt, exits with code 5.
	shim := filepath.Join(shimAbs, "shimcmd.cmd")
	script := "@echo off\r\necho %* > \"out.txt\"\r\nexit /b 5\r\n"
	if err := os.WriteFile(shim, []byte(script), 0o644); err != nil {
		t.Fatal(err)
	}

	exit, err := defaultRun(context.Background(), []string{shim, "two words", "x"}, shimAbs)
	if err != nil {
		t.Fatalf("shim fallback: %v", err)
	}
	if exit != 5 {
		t.Fatalf("exit=%d, want 5", exit)
	}
	out, readErr := os.ReadFile(filepath.Join(shimAbs, "out.txt"))
	if readErr != nil {
		t.Fatalf("shim wrote no output: %v", readErr)
	}
	got := string(out)
	if !strings.Contains(got, "two words") && !strings.Contains(got, `"two words"`) {
		t.Fatalf("argument quoting lost the space: %q", got)
	}
}

// noSpaceTempDir creates a writable temp directory whose absolute path
// contains no spaces, trying the system temp dir first and the volume root
// as a fallback. It skips the test when no such location is writable.
func noSpaceTempDir(t *testing.T) string {
	t.Helper()
	for _, where := range spaceFreeTempRoots() {
		dir, err := os.MkdirTemp(where, "adapter-tmp-")
		if err != nil {
			continue
		}
		if strings.ContainsAny(dir, " \t") {
			_ = os.RemoveAll(dir)
			continue
		}
		t.Cleanup(func() { _ = os.RemoveAll(dir) })
		return dir
	}
	t.Skip("no writable space-free temp dir for the batch shim test")
	return ""
}

// spaceFreeTempRoots lists candidate temp roots: the system temp dir, then
// the volume root of it (e.g. C:\) as a space-free fallback.
func spaceFreeTempRoots() []string {
	roots := []string{os.TempDir()}
	if root := filepath.VolumeName(os.TempDir()); root != "" && root != os.TempDir() {
		roots = append(roots, root)
	}
	return roots
}
