// language: Go, file: opencode.go, target: Windows/macOS, Go 1.26
// OpencodeAdapter drives OpenCode's one-shot runner (OpenCode.exe run).

package adapter

import (
	"context"
	"fmt"
	"strings"

	"orch/internal/core"
	"orch/internal/engine"
)

// opencodeBinary is the Windows build of OpenCode shipped with this repo's
// toolchain; see SPEC.md. On a POSIX host the same argv shape works with the
// opencode on PATH — only the executable default differs.
const opencodeBinary = `D:\OpenCode\OpenCode.exe`

// OpencodeAdapter implements engine.Adapter for OpenCode's `run` subcommand.
// OpenCode run is single-shot: finishing the process with a zero exit is the
// complete-work signal, so there is no artifact probe in the same sense as
// dsh's REPORT.md.
type OpencodeAdapter struct {
	// Run overrides process execution; nil uses defaultRun. Tests inject a
	// fake (no spawn) for the success/failure/timeout paths.
	Run RunFunc

	// InlinePrompt is the message used when a task has no prompt_file.
	InlinePrompt string
}

// Name satisfies engine.Adapter.
func (a *OpencodeAdapter) Name() string { return "opencode" }

// Execute runs one OpenCode task. Completion criterion: exit code 0.
// Model pinning maps t.Agent.Model onto --model; --auto lets the worker act
// without a TTY approval round-trip.
func (a *OpencodeAdapter) Execute(ctx context.Context, t *core.Task, out engine.Stream) error {
	msg, err := promptFromTask(t, a.InlinePrompt)
	if err != nil {
		return err
	}
	cmd := []string{opencodeBinary, "run"}
	if strings.TrimSpace(t.Agent.Model) != "" {
		cmd = append(cmd, "--model", t.Agent.Model)
	}
	cmd = append(cmd, "--auto", msg)

	runCtx, cancel := withBudget(ctx, t.Budget)
	defer cancel()
	exit, err := runWithCmd(runCtx, a.Run, cmd, t.CWD)
	if err != nil {
		return classifyFailure(runCtx, err, t.Budget, "opencode")
	}
	if exit != 0 {
		return fmt.Errorf("opencode exited with code %d (no completion marker)", exit)
	}
	emitLog(out, "worker", "opencode run completed (exit 0)")
	return nil
}

// runWithCmd keeps the injected-runner contract in one place: nil Run means
// the production subprocess runner.
func runWithCmd(ctx context.Context, run RunFunc, cmd []string, dir string) (int, error) {
	if run == nil {
		run = defaultRun
	}
	return run(ctx, cmd, dir)
}

var _ engine.Adapter = (*OpencodeAdapter)(nil)
