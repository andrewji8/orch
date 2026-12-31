// Package engine drives the run → task → gate state machine.
package engine

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"

	"orch/internal/core"
	"orch/internal/gate"
	"orch/internal/state"
)

// ErrRunBusy is returned (wrapped) by Tick when a live drive lease for the run
// is held by another holder — another Engine instance in this process, or
// another orch process sharing the store. The caller should not retry in a
// tight loop; the holder is already driving the run.
var ErrRunBusy = errors.New("engine: run is being driven elsewhere")

const (
	// leaseTTL bounds how long a drive lease survives without a heartbeat. If
	// the holding process crashes, the lease expires after this long and the
	// next orch process can take over the run.
	leaseTTL = 30 * time.Second
	// leaseHeartbeat is how often the holder renews its lease while a Tick is
	// in flight. A worker may run for minutes, so a third of the TTL gives the
	// renewal two chances before the lease could lapse.
	leaseHeartbeat = leaseTTL / 3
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
// Ticks are serialised per run, both inside this process (a per-run mutex)
// and across processes sharing the store (the store's drive lease). A Tick
// therefore never observes or overwrites another Tick's half-finished work.
//
// maxConcurrent bounds how many worker executions may be in flight at once.
// Zero or negative means unbounded (the engine drives one run's tasks
// sequentially, so this is a guardrail for callers that re-enter Tick from
// multiple goroutines over different runs).
type Engine struct {
	Store    state.Store
	Gates    gate.Evaluator
	Registry *Registry

	maxConcurrent int
	sem           chan struct{}

	// mu guards runs and owner. Both are initialised lazily so an Engine
	// built as a struct literal (tests) behaves like one from NewEngine.
	mu    sync.Mutex
	runs  map[string]*sync.Mutex
	owner string
}

// NewEngine builds an Engine with an optional concurrency guardrail. When
// maxConcurrent is <= 0 the engine runs without a semaphore.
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

// lockRun serialises Ticks over one run inside this process. The returned
// func releases the lock. A second goroutine calling Tick for a busy run
// waits here rather than racing the first one through LoadRun/SaveRun.
func (e *Engine) lockRun(runID string) func() {
	e.mu.Lock()
	if e.runs == nil {
		e.runs = map[string]*sync.Mutex{}
	}
	m, ok := e.runs[runID]
	if !ok {
		m = &sync.Mutex{}
		e.runs[runID] = m
	}
	e.mu.Unlock()
	m.Lock()
	return m.Unlock
}

// leaseOwner returns this Engine's stable lease identity, generating one on
// first use: pid plus a random suffix, so two processes sharing a SQLite file
// (or two Engines in one process) never share an owner id.
func (e *Engine) leaseOwner() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.owner == "" {
		var b [8]byte
		if _, err := rand.Read(b[:]); err != nil {
			e.owner = fmt.Sprintf("orch-%d-%d", os.Getpid(), time.Now().UnixNano())
		} else {
			e.owner = fmt.Sprintf("orch-%d-%s", os.Getpid(), hex.EncodeToString(b[:]))
		}
	}
	return e.owner
}

// acquireDrive takes the run's exclusive drive lease and keeps it alive with
// a heartbeat until the returned release func runs. It returns ErrRunBusy
// (wrapped) when another live holder has the lease. The heartbeat keeps a
// lease alive across long worker executions; if this process dies, the
// heartbeat stops and the lease expires after leaseTTL.
func (e *Engine) acquireDrive(ctx context.Context, runID string) (func(), error) {
	owner := e.leaseOwner()
	ok, err := e.Store.AcquireLease(ctx, runID, owner, leaseTTL)
	if err != nil {
		return nil, fmt.Errorf("acquire drive lease for run %q: %w", runID, err)
	}
	if !ok {
		return nil, fmt.Errorf("run %q: %w", runID, ErrRunBusy)
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(leaseHeartbeat)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				// Best effort: a single failed renewal is retried on the next
				// beat. If the lease is truly lost, the next Tick re-reads
				// whatever state the new holder left behind.
				_, _ = e.Store.RenewLease(context.Background(), runID, owner, leaseTTL)
			}
		}
	}()
	var once sync.Once
	release := func() {
		once.Do(func() {
			close(stop)
			<-done
			_ = e.Store.ReleaseLease(context.Background(), runID, owner)
		})
	}
	return release, nil
}

// Tick makes one forward pass over the run's DAG. It returns changed=true when
// any state moved. The CLI loops Tick until it is false or the run is terminal.
//
// Only one Tick per run makes progress at a time. Goroutines in this process
// wait for each other on a per-run mutex; a Tick from another process (or
// another Engine) that finds the run's drive lease held returns ErrRunBusy
// without loading, executing or saving anything, so a worker can never be
// double-dispatched and a stale snapshot never overwrites a live one.
func (e *Engine) Tick(ctx context.Context, runID string) (bool, error) {
	unlock := e.lockRun(runID)
	defer unlock()

	release, err := e.acquireDrive(ctx, runID)
	if err != nil {
		return false, err
	}
	defer release()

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
	// Normalise a freshly-loaded snapshot. Tick holds the run's exclusive
	// drive lease, so no live worker can be behind a persisted `running`
	// state: it can only be left over from an orchestrator that died
	// mid-task. Never leave it at "running" forever; either re-queue it or,
	// when a silent re-run could duplicate side effects, park it as blocked
	// and let a person decide.
	for i := range run.Tasks {
		t := &run.Tasks[i]
		switch t.State {
		case "":
			t.State = core.TaskQueued
			changed = true
		case core.TaskRunning:
			if needsRecovery(run, t) {
				t.State = core.TaskBlocked
				e.event(ctx, run, "task_needs_recovery", t.ID,
					"stale running state from a crashed orchestrator; task has a human gate or branch, confirm with `orch task "+run.ID+" "+t.ID+" done|queued`")
			} else {
				t.State = core.TaskQueued
				e.event(ctx, run, "task_requeued", t.ID, "stale running state from a crashed orchestrator")
			}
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
			e.event(ctx, run, "task_spawn", t.ID, "adapter="+adapter.Name())
			// Persist the running state before the (long, blocking) worker run
			// so a live dashboard shows "running", not "queued", while the
			// agent works. Best effort: the authoritative SaveRun is the one at
			// the end of Tick, after Execute returns. The drive lease is held
			// for the whole Tick, so this intermediate snapshot cannot be
			// mistaken for a crash by a concurrent driver.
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

// needsRecovery reports whether a task that died mid-flight must not be
// re-dispatched automatically. A task followed only by automatic gates is
// safe to re-run: those gates re-verify the result. A task with a human gate,
// or with a Branch, may have side effects a person has already looked at or
// that a silent re-run would duplicate (a reviewed artifact, a branch), so a
// person confirms the recovery first.
func needsRecovery(run *core.Run, t *core.Task) bool {
	if t.Branch != "" {
		return true
	}
	for _, g := range t.Gates {
		if g.Human {
			return true
		}
	}
	return false
}

// gateTask evaluates all of t's gates; returns true when any state moved.
func (e *Engine) gateTask(ctx context.Context, run *core.Run, t *core.Task) bool {
	if t.State != core.TaskGatePending {
		return false
	}
	for i, g := range t.Gates {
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
		// approval record — `orch task ... done` or the dashboard approve
		// button calls MarkApproved — and treat an approved gate as satisfied.
		// Approvals are keyed by gate index, so a task with several human
		// gates needs every one released, not just any one.
		if g.Human {
			approved, aerr := e.Store.IsApproved(ctx, run.ID, t.ID, i)
			if aerr != nil {
				t.State = core.TaskFailed
				e.event(ctx, run, "gate_error", t.ID, "approval: "+aerr.Error())
				return true
			}
			if approved {
				e.event(ctx, run, "gate_pass", t.ID, fmt.Sprintf("gate %d: human gate released", i))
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
			// TaskBlocked is an exhausted auto gate or a task parked for
			// recovery; TaskGatePending persists only when a human gate is
			// awaiting approval. Both hold the run in the gated state.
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
