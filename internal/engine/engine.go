// Package engine drives the run → task → gate state machine.
package engine

import (
	"context"

	"orch/internal/core"
	"orch/internal/gate"
	"orch/internal/state"
)

// Adapter executes one task's worker to completion. Implementations live in
// internal/adapter; the engine only talks to this interface.
type Adapter interface {
	Name() string
	// Execute blocks until the worker finishes, streaming log/artifact
	// events through out. Return error only when the worker could not run.
	Execute(ctx context.Context, t *core.Task, out Stream) error
}

// Stream carries engine → adapter event/artifact notifications.
type Stream struct {
	Logf     func(kind, msg string)
	Artifact func(path string)
}

// Registry maps agent kinds to adapters.
type Registry struct {
	byKind map[string]Adapter
	Generic Adapter
}

func NewRegistry(adapters ...Adapter) *Registry {
	r := &Registry{byKind: map[string]Adapter{}}
	for _, a := range adapters {
		r.byKind[a.Name()] = a
	}
	return r
}

// Engine binds a Store, a gate Evaluator and a Registry.
type Engine struct {
	Store    state.Store
	Gates    *gate.Cmd
	Registry *Registry
}

// Tick makes one forward pass over the run's DAG. It returns changed=true when
// any state moved. The CLI loops Tick until it is false or the run is terminal.
func (e *Engine) Tick(ctx context.Context, runID string) (bool, error) {
	run, err := e.Store.LoadRun(ctx, runID)
	if err != nil {
		return false, err
	}
	changed := e.tickRun(ctx, run)
	if err := e.Store.SaveRun(ctx, run); err != nil {
		return false, err
	}
	return changed, nil
}

func (e *Engine) tickRun(ctx context.Context, run *core.Run) bool {
	changed := false
	// Normalise: a freshly-loaded task has the zero-value state; treat it as queued.
	for i := range run.Tasks {
		if run.Tasks[i].State == "" {
			run.Tasks[i].State = core.TaskQueued
			changed = true
		}
	}
	for i := range run.Tasks {
		t := &run.Tasks[i]
		switch t.State {
		case core.TaskQueued:
			if !e.depsDone(run, t) {
				continue
			}
			t.State = core.TaskRunning
			changed = true
			adapter := e.adapterFor(t)
			e.event(run, "task_spawn", t.ID, "adapter="+adapter.Name())

			stream := Stream{
				Logf:     func(kind, msg string) { e.event(run, kind, t.ID, msg) },
				Artifact: func(p string) { t.Artifacts = append(t.Artifacts, p); changed = true },
			}
			if execErr := adapter.Execute(ctx, t, stream); execErr != nil {
				t.State = core.TaskFailed
				e.event(run, "task_fail", t.ID, execErr.Error())
				changed = true
				continue
			}
			t.Attempts++
			t.State = core.TaskGatePending
			changed = true
			e.event(run, "worker_done", t.ID, "attempts="+itoa(t.Attempts))
			changed = e.gateTask(ctx, run, t) || changed

		case core.TaskGatePending:
			changed = e.gateTask(ctx, run, t) || changed
		}
	}
	e.rollup(run, &changed)
	return changed
}

// gateTask evaluates all of t's gates; returns true when any state moved.
func (e *Engine) gateTask(ctx context.Context, run *core.Run, t *core.Task) bool {
	if t.State != core.TaskGatePending {
		return false
	}
	for _, g := range t.Gates {
		pass, detail, err := e.Gates.Evaluate(ctx, t, g)
		if err != nil {
			t.State = core.TaskFailed
			e.event(run, "gate_error", t.ID, "gate: "+err.Error())
			return true
		}
		if pass {
			e.event(run, "gate_pass", t.ID, detail)
			continue
		}
		if g.MaxRetries > 0 && t.Attempts < g.MaxRetries {
			t.State = core.TaskQueued
			e.event(run, "gate_fail_retry", t.ID, detail)
		} else {
			t.State = core.TaskBlocked
			e.event(run, "gate_fail", t.ID, detail)
		}
		return true
	}
	t.State = core.TaskDone
	return true
}

func (e *Engine) adapterFor(t *core.Task) Adapter {
	if a, ok := e.Registry.byKind[t.Agent.Kind]; ok && a != nil {
		return a
	}
	if e.Registry.Generic != nil {
		return e.Registry.Generic
	}
	// last-resort inline no-op so P0 always has a concrete adapter
	return &noopAdapter{}
}

func (e *Engine) depsDone(run *core.Run, t *core.Task) bool {
	for _, need := range t.Needs {
		dep, ok := run.Task(need)
		if !ok || dep.State != core.TaskDone {
			return false
		}
	}
	return true
}

func (e *Engine) rollup(run *core.Run, changed *bool) {
	switch run.State {
	case core.RunDone, core.RunFailed:
		return
	}
	anyBlocked, anyFailed, allDone := false, false, true
	for i := range run.Tasks {
		switch run.Tasks[i].State {
		case core.TaskDone:
		case core.TaskFailed:
			anyFailed = true
		case core.TaskBlocked:
			anyBlocked = true
		default:
			allDone = false
		}
	}
	switch {
	case anyFailed:
		if run.State != core.RunFailed {
			run.State = core.RunFailed
			*changed = true
		}
	case anyBlocked:
		if run.State != core.RunGated {
			run.State = core.RunGated
			*changed = true
		}
	case allDone:
		if run.State != core.RunDone {
			run.State = core.RunDone
			*changed = true
		} else if run.State == core.RunCreated {
			run.State = core.RunRunning
			*changed = true
		}
	default:
		if run.State == core.RunCreated {
			run.State = core.RunRunning
			*changed = true
		}
	}
}

func (e *Engine) event(run *core.Run, kind, taskID, msg string) {
	_, _ = e.Store.AppendEvent(context.Background(), &core.Event{
		RunID: run.ID, Kind: kind, TaskID: taskID, Message: msg,
	})
}

func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	neg := v < 0
	if neg {
		v = -v
	}
	var b [24]byte
	i := len(b)
	for v > 0 {
		i--
		b[i] = byte('0' + v%10)
		v /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}

// noopAdapter is the P0 fallback when a kind has no registered adapter.
type noopAdapter struct{}

func (n *noopAdapter) Name() string { return "noop" }
func (n *noopAdapter) Execute(ctx context.Context, t *core.Task, out Stream) error {
	out.Logf("noop", "no adapter for kind "+t.Agent.Kind+"; treated as instant done")
	return nil
}
