// language: Go, file: dsh.go, target: Windows/macOS, Go 1.26
// DshAdapter drives DeepSeek's dsh (deepseek-ai/dsh) headless worker.
//
// Command: npx -y @deepseek-ai/dsh@0.3.0-rc.4 headless '<prompt>'
// Facts baked in here (SPEC.md background):
//   - dsh is TUI-first; its headless invocation runs without a terminal.
//   - dsh's inner sandbox fails ACL checks on D: worktrees, so a task.CWD
//     that starts with D: is rejected fail-fast.
//   - dsh owns model routing; agent.model only lands on the event tail.

package adapter

import (
	"context"
	"fmt"
	"strings"

	"orch/internal/core"
	"orch/internal/engine"
)

// dshPackage is pinned so a worker's behaviour does not drift with an
// unpinned npm install.
const dshPackage = "@deepseek-ai/dsh@0.3.0-rc.4"

// DshAdapter implements engine.Adapter for dsh.
type DshAdapter struct {
	// Run overrides process execution; nil uses defaultRun. Tests inject a
	// fake that records argv and returns scripted results — no spawn.
	Run RunFunc

	// InlinePrompt is the message used when a task has no prompt_file
	// (tests and tiny embeds). Production tasks point prompt_file at the
	// spec that drives the run.
	InlinePrompt string
}

// Name satisfies engine.Adapter.
func (a *DshAdapter) Name() string { return "dsh" }

// Execute runs one headless dsh worker task and applies the dual completion
// criteria: a clean exit AND REPORT.md under the task's CWD. Either half
// failing is an error; on success the artifact is reported through out.
func (a *DshAdapter) Execute(ctx context.Context, t *core.Task, out engine.Stream) error {
	if strings.HasPrefix(strings.ToLower(t.CWD), "d:") {
		return fmt.Errorf("dsh: task %s has CWD %q on D:; dsh's inner sandbox fails ACL checks on D: worktrees, so run it under C:", t.ID, t.CWD)
	}
	msg, err := promptFromTask(t, a.InlinePrompt)
	if err != nil {
		return err
	}
	cmd := []string{"npx", "-y", dshPackage, "headless", msg}
	if t.Agent.Model != "" {
		emitLog(out, "worker", "dsh routes models internally; agent model \""+t.Agent.Model+"\" is not passed as an argument")
	}

	runCtx, cancel := withBudget(ctx, t.Budget)
	defer cancel()
	exit, err := runWithCmd(runCtx, a.Run, cmd, t.CWD)
	if err != nil {
		return classifyFailure(runCtx, err, t.Budget, "dsh")
	}
	present, path, statErr := reportState(t.CWD)
	switch {
	case exit != 0 && statErr != nil:
		return fmt.Errorf("dsh exited %d and REPORT.md could not be checked: %w", exit, statErr)
	case exit != 0:
		if present {
			return fmt.Errorf("dsh exited %d; REPORT.md exists (%s) but the exit-code criterion failed", exit, path)
		}
		return fmt.Errorf("dsh exited %d and REPORT.md was not produced (both criteria failed)", exit)
	case !present:
		if statErr != nil {
			return fmt.Errorf("dsh exited 0 but REPORT.md could not be read: %w", statErr)
		}
		return fmt.Errorf("dsh exited 0 but REPORT.md was not produced in %s (criteria: exit 0 AND REPORT.md)", t.CWD)
	}
	emitLog(out, "worker", "dsh completed: exit 0 and REPORT.md present")
	emitArtifact(out, path)
	return nil
}

var _ engine.Adapter = (*DshAdapter)(nil)
