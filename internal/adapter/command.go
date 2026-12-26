// language: Go, file: command.go, target: Windows/macOS/Linux, Go 1.26
// Shared plumbing for the real agent adapters: an injectable runner, the
// default subprocess runner, the budget -> timeout mapping and prompt loading.

package adapter

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"orch/internal/core"
	"orch/internal/engine"
)

// budgetSecondsPerUnit is the v1 coarse mapping from one task budget unit to
// wall clock seconds (SPEC: "超时：budget>0 → budget*30s").
const budgetSecondsPerUnit = 30

// reportArtifact is the v1 completion probe: dsh workers must leave this file
// under their working directory. Kept as a single constant so the criteria
// reads as one place.
const reportArtifact = "REPORT.md"

// RunFunc executes exactly one worker command. cmd[0] is the executable and
// every other element is passed as its own argv entry — commands are never
// shell-composed. dir is the working directory the worker inherits.
//
// The return contract is deliberately narrow so tests can inject fakes:
//   - exit is the process exit code. Natural exits (including non-zero ones)
//     return their code with a nil error; a process that cannot be spawned or
//     is killed while dying returns -1.
//   - err is non-nil when the process could not be started (missing binary,
//     permission, batch-shim refusal) or was terminated by cancellation. A
//     nonzero natural exit is not an err; callers inspect exit instead.
type RunFunc func(ctx context.Context, cmd []string, dir string) (exit int, err error)

// defaultRun spawns cmd with a real process. It is the production default when
// an adapter's Run field is nil; tests inject fakes instead of spawning
// agents.
func defaultRun(ctx context.Context, cmd []string, dir string) (int, error) {
	if len(cmd) == 0 {
		return -1, errors.New("adapter: empty command")
	}
	c := exec.CommandContext(ctx, cmd[0], cmd[1:]...)
	c.Dir = dir
	err := c.Run()
	if err == nil {
		return 0, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		// A kill fired by cancellation must also surface as an error:
		// otherwise a cancelled worker looks like a natural exit -1.
		if ctxErr := ctx.Err(); ctxErr != nil {
			return -1, ctxErr
		}
		// Natural non-zero exit: report the code; the adapter sees the exit
		// status, not an error.
		return exitErr.ExitCode(), nil
	}
	if ctx.Err() == nil && isBatchShim(cmd[0]) && windowsExecRefused(err) {
		// CreateProcess (which os/exec uses) refuses .cmd/.bat shims; retry
		// the identical argv through the command interpreter.
		return runBatchShim(ctx, cmd, dir)
	}
	return -1, err
}

// isBatchShim reports whether exe names a Windows command script. Only
// meaningful on Windows, but harmless elsewhere.
func isBatchShim(exe string) bool {
	lower := strings.ToLower(exe)
	return strings.HasSuffix(lower, ".cmd") || strings.HasSuffix(lower, ".bat")
}

// runBatchShim re-executes a batch shim through cmd.exe because
// CreateProcess cannot start one directly. The full command line is a single
// argv element; quoting rules follow cmd's parser.
func runBatchShim(ctx context.Context, cmd []string, dir string) (int, error) {
	shell := os.Getenv("COMSPEC")
	if shell == "" {
		shell = "cmd.exe"
	}
	line := batchLine(cmd)
	c := exec.CommandContext(ctx, shell, "/d", "/s", "/c", line)
	c.Dir = dir
	err := c.Run()
	if err == nil {
		return 0, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode(), nil
	}
	return -1, err
}

// batchLine joins argv into one cmd.exe command string. Arguments with spaces
// or other shell metacharacters are wrapped in double quotes.
func batchLine(cmd []string) string {
	parts := make([]string, len(cmd))
	for i, arg := range cmd {
		parts[i] = quoteBatchArg(arg)
	}
	return strings.Join(parts, " ")
}

func quoteBatchArg(arg string) string {
	needsQuote := arg == "" || strings.ContainsAny(arg, " \t\"#&|<>^()")
	if !needsQuote {
		return arg
	}
	return `"` + arg + `"`
}

// withBudget derives the worker's deadline from the task budget. A zero or
// negative budget leaves the parent context untouched (SPEC v1: only
// budget > 0 triggers a timeout). The returned cancel func is always safe to
// call; the timer it owns is released with it.
func withBudget(ctx context.Context, budget int) (context.Context, context.CancelFunc) {
	if budget <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, time.Duration(budget)*budgetSecondsPerUnit*time.Second)
}

func budgetSeconds(budget int) int {
	return budget * budgetSecondsPerUnit
}

// promptFromTask resolves the worker message: the prompt file wins; an
// inline prompt is the fallback for tests and tiny embeds; otherwise the task
// is rejected rather than silently running with an empty message.
func promptFromTask(t *core.Task, inline string) (string, error) {
	if t.PromptFile != "" {
		data, err := os.ReadFile(t.PromptFile)
		if err != nil {
			return "", fmt.Errorf("read prompt_file %s: %w", t.PromptFile, err)
		}
		if strings.TrimSpace(string(data)) == "" {
			return "", fmt.Errorf("prompt_file %s is empty", t.PromptFile)
		}
		return string(data), nil
	}
	if inline != "" {
		if strings.TrimSpace(inline) != "" {
			return inline, nil
		}
		return "", errors.New("agent: inline prompt is empty")
	}
	return "", fmt.Errorf("agent: task %s has no prompt (set prompt_file or the adapter's inline prompt)", t.ID)
}

// emitLog guards the engine's Stream callback so an adapter never panics on a
// nil log hook.
func emitLog(out engine.Stream, kind, msg string) {
	if out.Logf != nil {
		out.Logf(kind, msg)
	}
}

// emitArtifact mirrors emitLog for out.Artifact.
func emitArtifact(out engine.Stream, path string) {
	if out.Artifact != nil {
		out.Artifact(path)
	}
}

// reportState answers the artifact half of dsh's dual criteria: does
// REPORT.md exist under dir as a regular file? statErr is nil in the common
// "absent" case so callers can distinguish a missing file from a permissions
// problem.
func reportState(dir string) (present bool, path string, statErr error) {
	p := filepath.Join(dir, reportArtifact)
	fi, err := os.Stat(p)
	switch {
	case err == nil && !fi.IsDir():
		return true, p, nil
	case err == nil && fi.IsDir():
		return false, p, fmt.Errorf("path exists but is a directory")
	case err != nil:
		if os.IsNotExist(err) {
			return false, p, nil
		}
		return false, p, err
	}
	return false, p, nil
}

func classifyFailure(ctx context.Context, runErr error, budget int, who string) error {
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded), errors.Is(runErr, context.DeadlineExceeded):
		return fmt.Errorf("%s timed out: budget %d unit(s) -> %ds timeout", who, budget, budgetSeconds(budget))
	case errors.Is(ctx.Err(), context.Canceled), errors.Is(runErr, context.Canceled):
		return fmt.Errorf("%s run cancelled", who)
	}
	return fmt.Errorf("%s: %w", who, runErr)
}
