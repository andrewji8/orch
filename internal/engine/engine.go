// Package engine drives the run → task → gate state machine.
package engine

import (
	"context"
	"strconv"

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

// Registry maps agent kinds to adapters. Unknown kinds fall back to the
// no-op adapter so a partial run never dead-locks on a missing adapter.
type Registry struct {
	byKind map[string]Adapter
}

func NewRegistry(adapters ...Adapter) *Registry {
	r := &Registry{byKind: map[string]Adapter{}}
	for _, a := range adapters {
		r.byKind[a.Name()] = a
	}
	return r
}

// Engine binds a Store, a gate Evaluator and a Registry. Gates is the
// gate.Evaluator interface (not a concrete type), so tests inject a scripted
// evaluator and production wires gate.NewCmd() — the engine never names the
// gate implementation.
//
// maxConcurrent bounds how many worker executions may be in flight at once.
// Zero or negative means unbounded (the v1 engine is single-threaded, so this
// is mainly a guardrail for future parallel execution and for callers that
// re-enter Tick from multiple goroutines).
type Engine struct {
	Store    state.Store
	Gates    gate.Evaluator
	Registry *Registry

	maxConcurrent int
	sem           chan struct{}
}

// NewEngine builds an Engine with an optional concurrency guardrail. When
// maxConcurrent is <= 0 the engine runs without a semaphore (v1 default,
// single-threaded).
func NewEngine(store state.Store, gates gate.Evaluator, registry *Registry, maxConcurrent int) *Engine {
	e := &Engine{
		Store:         store,
		Gates:         gates,
		Registry:      registry,
		maxConcurrent: maxConcurrent,
	}
	if maxConcurrent > 0 {
		e.sem = make(chan struct{}, maxConcurrent)
	}
	return e
}

// acquireWorker reserves a slot in the concurrency semaphore. It is a no-op
// when the engine is unbounded.
func (e *Engine) acquireWorker(ctx context.Context) error {
	if e.sem == nil {
		return nil
	}
	select {
	case e.sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// releaseWorker returns a slot to the concurrency semaphore. It is a no-op
// when the engine is unbounded.
func (e *Engine) releaseWorker() {
	if e.sem != nil {
		<-e.sem
	}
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
	// Normalise a freshly-loaded snapshot. A task sitting in `running` can only
	// survive a process death: `orch run` is the worker supervisor, so when it
	// goes away so do its workers. Re-queue stale running tasks (and empty
	// ones) so a resumed run re-dispatches them instead of showing a task that
	// is "running" forever with no worker behind it.
	for i := range run.Tasks {
		switch run.Tasks[i].State {
		case "":
			run.Tasks[i].State = core.TaskQueued
			changed = true
		case core.TaskRunning:
			run.Tasks[i].State = core.TaskQueued
			changed = true
			e.event(ctx, run, "task_requeued", run.Tasks[i].ID, "stale running state from a crashed orchestrator")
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
			e.event(ctx, run, "task_spawn", t.ID, "adapter="+adapter.Name())
			// Persist the running state before the (long, blocking) worker run
			// so a live dashboard shows "running", not "queued", while the
			// agent works. Best effort: the authoritative SaveRun is the one at
			// the end of Tick, after Execute returns.
			_ = e.Store.SaveRun(ctx, run)

			stream := Stream{
				Logf:     func(kind, msg string) { e.event(ctx, run, kind, t.ID, msg) },
				Artifact: func(p string) { t.Artifacts = append(t.Artifacts, p); changed = true },
			}
			if err := e.acquireWorker(ctx); err != nil {
			t.State = core.TaskFailed
			e.event(ctx, run, "task_fail", t.ID, "worker slot: "+err.Error())
			changed = true
			continue
		}
		execErr := adapter.Execute(ctx, t, stream)
		e.releaseWorker()
		if execErr != nil {
				t.State = core.TaskFailed
				e.event(ctx, run, "task_fail", t.ID, execErr.Error())
				changed = true
				continue
			}
			t.Attempts++
			t.State = core.TaskGatePending
			changed = true
			e.event(ctx, run, "worker_done", t.ID, "attempts="+strconv.Itoa(t.Attempts))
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
			e.event(ctx, run, "gate_error", t.ID, "gate: "+err.Error())
			return true
		}
		if pass {
			e.event(ctx, run, "gate_pass", t.ID, detail)
			continue
		}
		// A human gate is a human-in-the-loop checkpoint: the evaluator
		// reports not-passed until a person releases it. Consult the store's
		// approval record — `orch task ... done` calls MarkApproved — and
		// treat an approved gate as satisfied. This closes the human-gate
		// loop so a parked run can converge to done on the next Tick.
		if g.Human {
			approved, aerr := e.Store.IsApproved(ctx, run.ID, t.ID)
			if aerr != nil {
				t.State = core.TaskFailed
				e.event(ctx, run, "gate_error", t.ID, "approval: "+aerr.Error())
				return true
			}
			if approved {
				e.event(ctx, run, "gate_pass", t.ID, "human gate released")
				continue
			}
			// Not yet approved: keep the task in gate_pending; the run
			// rolls up to gated so a human can intervene and re-tick.
			return false
		}
		if g.MaxRetries > 0 && t.Attempts < g.MaxRetries {
			t.State = core.TaskQueued
			e.event(ctx, run, "gate_fail_retry", t.ID, detail)
		} else {
			t.State = core.TaskBlocked
			e.event(ctx, run, "gate_fail", t.ID, detail)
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
	// last-resort inline no-op so a partial run never dead-locks on a
	// missing adapter.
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
	// RunDone is the only truly terminal state. RunFailed is revivable:
	// re-queueing a failed task (`orch task ... queued`) must be able to
	// lift the run back to running/done on the next tick.
	switch run.State {
	case core.RunDone:
		return
	}
	anyBlocked, anyFailed, allDone := false, false, true
	for i := range run.Tasks {
		switch run.Tasks[i].State {
		case core.TaskDone:
		case core.TaskFailed:
			anyFailed = true
		case core.TaskBlocked, core.TaskGatePending:
			// TaskBlocked is an exhausted auto gate; TaskGatePending
			// persists only when a human gate is awaiting approval. Both
			// hold the run in the gated state.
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
		}
	default:
		// A live (or re-queued) task revives a failed run as well as a fresh one.
		if run.State == core.RunCreated || run.State == core.RunFailed {
			run.State = core.RunRunning
			*changed = true
		}
	}
}

func (e *Engine) event(ctx context.Context, run *core.Run, kind, taskID, msg string) {
	_, _ = e.Store.AppendEvent(ctx, &core.Event{
		RunID: run.ID, Kind: kind, TaskID: taskID, Message: msg,
	})
}

// noopAdapter is the fallback when a kind has no registered adapter.
type noopAdapter struct{}

func (n *noopAdapter) Name() string { return "noop" }
func (n *noopAdapter) Execute(ctx context.Context, t *core.Task, out Stream) error {
	out.Logf("noop", "no adapter for kind "+t.Agent.Kind+"; treated as instant done")
	return nil
}
