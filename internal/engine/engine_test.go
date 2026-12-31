// Engine state-machine tests. The engine had zero coverage; these pin the
// DAG ordering, gate retry/blocked/failed transitions, the human-gate
// approval loop, and the no-rerun-when-done invariant the resume path relies
// on. No real agent is spawned: the adapter and gate evaluator are both
// scripted fakes.
package engine_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"orch/internal/core"
	"orch/internal/engine"
	"orch/internal/state"
)

// fnGate is a scripted gate.Evaluator keyed on the task id.
type fnGate struct {
	fn func(ctx context.Context, t *core.Task, g core.GateSpec) (bool, string, error)
}

func (f *fnGate) Evaluate(ctx context.Context, t *core.Task, g core.GateSpec) (bool, string, error) {
	return f.fn(ctx, t, g)
}

// autoPass passes every non-human gate immediately.
func autoPass(ctx context.Context, t *core.Task, g core.GateSpec) (bool, string, error) {
	if g.Human {
		return false, "pending", nil
	}
	return true, "ok", nil
}

// recordingAdapter executes tasks and counts runs per task id.
type recordingAdapter struct {
	name  string
	runs  map[string]int
	fail  bool
	art   string
	order []string
}

func newRecordingAdapter(name string) *recordingAdapter {
	return &recordingAdapter{name: name, runs: map[string]int{}}
}

func (a *recordingAdapter) Name() string { return a.name }

func (a *recordingAdapter) Execute(ctx context.Context, t *core.Task, out engine.Stream) error {
	a.runs[t.ID]++
	a.order = append(a.order, t.ID)
	if a.art != "" {
		out.Artifact(a.art)
	}
	if a.fail {
		return errors.New("worker crashed")
	}
	return nil
}

// runToFixedPoint ticks until a full pass changes nothing (or the budget runs
// out), mirroring the CLI loop.
func runToFixedPoint(t *testing.T, eng *engine.Engine, runID string) {
	t.Helper()
	for i := 0; i < 20; i++ {
		changed, err := eng.Tick(context.Background(), runID)
		if err != nil {
			t.Fatalf("tick %d: %v", i, err)
		}
		if !changed {
			return
		}
	}
	t.Fatalf("did not reach a fixed point within 20 ticks")
}

func mustRun(t *testing.T, store state.Store, run *core.Run) {
	t.Helper()
	if err := store.SaveRun(context.Background(), run); err != nil {
		t.Fatalf("SaveRun: %v", err)
	}
}

func loadTask(t *testing.T, store state.Store, runID, taskID string) core.Task {
	t.Helper()
	run, err := store.LoadRun(context.Background(), runID)
	if err != nil {
		t.Fatalf("LoadRun: %v", err)
	}
	task, ok := run.Task(taskID)
	if !ok {
		t.Fatalf("task %q not found", taskID)
	}
	return *task
}

// TestDAGDependencyOrder: c depends on a and b; a and b run first, c after
// both have finished. All gates auto-pass, so the run converges to done.
func TestDAGDependencyOrder(t *testing.T) {
	store := state.NewMemory()
	adapter := newRecordingAdapter("fake")
	eng := &engine.Engine{
		Store:    store,
		Gates:    &fnGate{fn: autoPass},
		Registry: engine.NewRegistry(adapter),
	}
	mustRun(t, store, &core.Run{
		ID: "dag",
		Tasks: []core.Task{
			{ID: "c", Needs: []string{"a", "b"}, Agent: core.AgentSpec{Kind: "fake"}},
			{ID: "a", Agent: core.AgentSpec{Kind: "fake"}},
			{ID: "b", Agent: core.AgentSpec{Kind: "fake"}},
		},
	})
	runToFixedPoint(t, eng, "dag")

	if got := adapter.order; len(got) != 3 || got[2] != "c" {
		t.Fatalf("c must run last; execution order was %v", got)
	}
	if adapter.runs["a"] != 1 || adapter.runs["b"] != 1 || adapter.runs["c"] != 1 {
		t.Fatalf("each task should run exactly once; got %v", adapter.runs)
	}
	if got := loadTask(t, store, "dag", "c"); got.State != core.TaskDone {
		t.Fatalf("c state = %q, want done", got.State)
	}
	run, _ := store.LoadRun(context.Background(), "dag")
	if run.State != core.RunDone {
		t.Fatalf("run state = %q, want done", run.State)
	}
}

// TestGateRetryThenBlocked: an automatic gate that keeps failing with
// MaxRetries=2 parks the task as blocked and the run as gated after the
// attempts are exhausted.
func TestGateRetryThenBlocked(t *testing.T) {
	store := state.NewMemory()
	adapter := newRecordingAdapter("fake")
	// Always fail an automatic gate.
	eng := &engine.Engine{
		Store: store,
		Gates: &fnGate{fn: func(ctx context.Context, t *core.Task, g core.GateSpec) (bool, string, error) {
			return false, "auto gate failed", nil
		}},
		Registry: engine.NewRegistry(adapter),
	}
	mustRun(t, store, &core.Run{
		ID: "retry",
		Tasks: []core.Task{{
			ID:    "t",
			Agent: core.AgentSpec{Kind: "fake"},
			Gates: []core.GateSpec{{Cmd: "probe", MaxRetries: 2}},
		}},
	})
	runToFixedPoint(t, eng, "retry")

	task := loadTask(t, store, "retry", "t")
	if task.State != core.TaskBlocked {
		t.Fatalf("task state = %q, want blocked", task.State)
	}
	if task.Attempts != 2 {
		t.Fatalf("attempts = %d, want 2", task.Attempts)
	}
	if adapter.runs["t"] != 2 {
		t.Fatalf("worker ran %d times, want 2", adapter.runs["t"])
	}
	run, _ := store.LoadRun(context.Background(), "retry")
	if run.State != core.RunGated {
		t.Fatalf("run state = %q, want gated", run.State)
	}
}

// TestGateErrorFailsTask: an evaluation error (not a gate failure) is a hard
// task failure, and the run rolls up to failed.
func TestGateErrorFailsTask(t *testing.T) {
	store := state.NewMemory()
	adapter := newRecordingAdapter("fake")
	eng := &engine.Engine{
		Store: store,
		Gates: &fnGate{fn: func(ctx context.Context, t *core.Task, g core.GateSpec) (bool, string, error) {
			return false, "", errors.New("gate could not run")
		}},
		Registry: engine.NewRegistry(adapter),
	}
	mustRun(t, store, &core.Run{
		ID: "gerr",
		Tasks: []core.Task{{ID: "t", Agent: core.AgentSpec{Kind: "fake"},
			Gates: []core.GateSpec{{Cmd: "probe"}}}},
	})
	runToFixedPoint(t, eng, "gerr")

	if got := loadTask(t, store, "gerr", "t").State; got != core.TaskFailed {
		t.Fatalf("task state = %q, want failed", got)
	}
	run, _ := store.LoadRun(context.Background(), "gerr")
	if run.State != core.RunFailed {
		t.Fatalf("run state = %q, want failed", run.State)
	}
}

// TestHumanGateClosedLoop: a human gate parks the task in gate_pending and the
// run in gated. Once a person records approval (MarkApproved), a further tick
// releases the gate and the run converges to done. This is the `orch task done`
// → `orch resume` loop.
func TestHumanGateClosedLoop(t *testing.T) {
	store := state.NewMemory()
	adapter := newRecordingAdapter("fake")
	eng := &engine.Engine{
		Store:    store,
		Gates:    &fnGate{fn: autoPass},
		Registry: engine.NewRegistry(adapter),
	}
	mustRun(t, store, &core.Run{
		ID: "human",
		Tasks: []core.Task{{
			ID:    "review",
			Agent: core.AgentSpec{Kind: "fake"},
			Gates: []core.GateSpec{{Cmd: "eyeball out.png", Human: true, HumanTarget: "out.png"}},
		}},
	})

	// First convergence: the run parks gated, waiting on the human.
	runToFixedPoint(t, eng, "human")
	if got := loadTask(t, store, "human", "review").State; got != core.TaskGatePending {
		t.Fatalf("task state = %q, want gate_pending (waiting on human)", got)
	}
	if run, _ := store.LoadRun(context.Background(), "human"); run.State != core.RunGated {
		t.Fatalf("run state = %q, want gated", run.State)
	}

	// A person approves the gate; the engine must close the loop.
	if err := store.MarkApproved(context.Background(), "human", "review", 0); err != nil {
		t.Fatalf("MarkApproved: %v", err)
	}
	runToFixedPoint(t, eng, "human")

	if got := loadTask(t, store, "human", "review").State; got != core.TaskDone {
		t.Fatalf("after approval, task state = %q, want done", got)
	}
	if run, _ := store.LoadRun(context.Background(), "human"); run.State != core.RunDone {
		t.Fatalf("after approval, run state = %q, want done", run.State)
	}
	// The worker itself must have run exactly once; approval only releases the gate.
	if adapter.runs["review"] != 1 {
		t.Fatalf("worker ran %d times, want 1", adapter.runs["review"])
	}
}

// TestNoReRunWhenDone: a task already stored as done is not re-executed by a
// subsequent Tick. This is the invariant `orch resume` depends on: re-ticking
// a finished run must not re-spawn workers.
func TestNoReRunWhenDone(t *testing.T) {
	store := state.NewMemory()
	adapter := newRecordingAdapter("fake")
	eng := &engine.Engine{
		Store:    store,
		Gates:    &fnGate{fn: autoPass},
		Registry: engine.NewRegistry(adapter),
	}
	mustRun(t, store, &core.Run{
		ID:    "done",
		State: core.RunDone,
		Tasks: []core.Task{{ID: "a", State: core.TaskDone, Agent: core.AgentSpec{Kind: "fake"}}},
	})

	changed, err := eng.Tick(context.Background(), "done")
	if err != nil {
		t.Fatalf("tick: %v", err)
	}
	if changed {
		t.Fatalf("a fully-done run must not report a state change")
	}
	if adapter.runs["a"] != 0 {
		t.Fatalf("done task re-executed %d times; workers must not rerun", adapter.runs["a"])
	}
}

// TestUnknownKindFallsBackToNoop: a task whose agent kind has no registered
// adapter must not dead-lock or panic; it is treated as an instant done via the
// fallback adapter and still clears its gates.
func TestUnknownKindFallsBackToNoop(t *testing.T) {
	store := state.NewMemory()
	eng := &engine.Engine{
		Store:    store,
		Gates:    &fnGate{fn: autoPass},
		Registry: engine.NewRegistry(newRecordingAdapter("known")),
	}
	mustRun(t, store, &core.Run{
		ID: "noop",
		Tasks: []core.Task{{ID: "x", Agent: core.AgentSpec{Kind: "does-not-exist"},
			Gates: []core.GateSpec{{Cmd: "probe"}}}},
	})
	runToFixedPoint(t, eng, "noop")

	if got := loadTask(t, store, "noop", "x").State; got != core.TaskDone {
		t.Fatalf("task state = %q, want done via noop fallback", got)
	}
}

// TestAdapterRoutingByKind: with two registered adapters, each task is routed
// to the adapter named by its kind, not to a shared default.
func TestAdapterRoutingByKind(t *testing.T) {
	store := state.NewMemory()
	a := newRecordingAdapter("a")
	b := newRecordingAdapter("b")
	eng := &engine.Engine{
		Store:    store,
		Gates:    &fnGate{fn: autoPass},
		Registry: engine.NewRegistry(a, b),
	}
	mustRun(t, store, &core.Run{
		ID: "route",
		Tasks: []core.Task{
			{ID: "ta", Agent: core.AgentSpec{Kind: "a"}},
			{ID: "tb", Agent: core.AgentSpec{Kind: "b"}},
		},
	})
	runToFixedPoint(t, eng, "route")

	if a.runs["ta"] != 1 || b.runs["tb"] != 1 {
		t.Fatalf("routing broken: adapter a=%v adapter b=%v", a.runs, b.runs)
	}
	if a.runs["tb"] != 0 {
		t.Fatalf("adapter a wrongly executed task tb: %v", a.runs)
	}
}

// TestWorkerFailureFailsTask: when the adapter reports the worker could not
// run, the task fails and the run fails.
func TestWorkerFailureFailsTask(t *testing.T) {
	store := state.NewMemory()
	adapter := newRecordingAdapter("fake")
	adapter.fail = true
	eng := &engine.Engine{
		Store:    store,
		Gates:    &fnGate{fn: autoPass},
		Registry: engine.NewRegistry(adapter),
	}
	mustRun(t, store, &core.Run{
		ID: "wfail",
		Tasks: []core.Task{{ID: "t", Agent: core.AgentSpec{Kind: "fake"},
			Gates: []core.GateSpec{{Cmd: "probe"}}}},
	})
	runToFixedPoint(t, eng, "wfail")

	if got := loadTask(t, store, "wfail", "t").State; got != core.TaskFailed {
		t.Fatalf("task state = %q, want failed", got)
	}
	if run, _ := store.LoadRun(context.Background(), "wfail"); run.State != core.RunFailed {
		t.Fatalf("run state = %q, want failed", run.State)
	}
}

// TestStaleRunningTaskIsRequeued: a task persisted as `running` can only mean
// its orchestrator died mid-task (orch run is the supervisor; kill it and the
// worker dies with it). A resumed engine must re-queue and re-dispatch such a
// task rather than let it sit at `running` forever with no worker behind it.
// This is the crash-recovery gap the dashboard's ghost "running" exposed.
func TestStaleRunningTaskIsRequeued(t *testing.T) {
	store := state.NewMemory()
	adapter := newRecordingAdapter("fake")
	eng := &engine.Engine{
		Store:    store,
		Gates:    &fnGate{fn: autoPass},
		Registry: engine.NewRegistry(adapter),
	}
	// Simulate a crash: the task was mid-flight (`running`) when the last
	// orchestrator exited, and it was the only non-done task.
	mustRun(t, store, &core.Run{
		ID:    "crash",
		State: core.RunRunning,
		Tasks: []core.Task{
			{ID: "ghost", Agent: core.AgentSpec{Kind: "fake"}, State: core.TaskRunning,
				Gates: []core.GateSpec{{Cmd: "probe"}}},
		},
	})

	runToFixedPoint(t, eng, "crash")

	// The ghost task was re-queued, re-run (adapter counted it) and converged
	// to done, not stranded at running.
	if got := loadTask(t, store, "crash", "ghost").State; got != core.TaskDone {
		t.Fatalf("ghost task state = %q, want done (re-queued + re-run)", got)
	}
	if adapter.runs["ghost"] != 1 {
		t.Fatalf("adapter runs[ghost] = %d, want 1 (re-dispatched once)", adapter.runs["ghost"])
	}
	if run, _ := store.LoadRun(context.Background(), "crash"); run.State != core.RunDone {
		t.Fatalf("run state = %q, want done", run.State)
	}
}

// TestFailedRunRevivesWhenRequeued: RunFailed is not final. Re-queueing a
// failed task (or re-ticking with work left) must be able to lift the run
// back to running and then to done, so a recovered worker run never stays
// labelled "failed" on the dashboard after it converges.
func TestFailedRunRevivesWhenRequeued(t *testing.T) {
	store := state.NewMemory()
	adapter := newRecordingAdapter("fake")
	eng := &engine.Engine{
		Store:    store,
		Gates:    &fnGate{fn: autoPass},
		Registry: engine.NewRegistry(adapter),
	}
	// Simulate a persisted failed run whose task was just flipped back to
	// queued (`orch task <run> <task> queued`).
	mustRun(t, store, &core.Run{
		ID:    "revive",
		State: core.RunFailed,
		Tasks: []core.Task{
			{ID: "t", Agent: core.AgentSpec{Kind: "fake"}, State: core.TaskQueued,
				Gates: []core.GateSpec{{Cmd: "probe"}}},
		},
	})

	runToFixedPoint(t, eng, "revive")

	if got := loadTask(t, store, "revive", "t").State; got != core.TaskDone {
		t.Fatalf("task state = %q, want done", got)
	}
	if adapter.runs["t"] != 1 {
		t.Fatalf("adapter runs[t] = %d, want 1", adapter.runs["t"])
	}
	if run, _ := store.LoadRun(context.Background(), "revive"); run.State != core.RunDone {
		t.Fatalf("run state = %q, want done (revived from failed)", run.State)
	}
}

// gateAdapter blocks every Execute until release is closed, announces each
// entry on started, and counts executions per task id. It is the test double
// for "a worker is mid-flight right now".
type gateAdapter struct {
	started chan string
	release chan struct{}

	mu   sync.Mutex
	runs map[string]int
}

func newGateAdapter() *gateAdapter {
	return &gateAdapter{
		started: make(chan string, 16),
		release: make(chan struct{}),
		runs:    map[string]int{},
	}
}

func (a *gateAdapter) Name() string { return "fake" }

func (a *gateAdapter) Execute(ctx context.Context, t *core.Task, out engine.Stream) error {
	a.mu.Lock()
	a.runs[t.ID]++
	a.mu.Unlock()
	a.started <- t.ID
	<-a.release
	return nil
}

func (a *gateAdapter) count(id string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.runs[id]
}

// TestBusyTickIsRefusedAndDoesNotOverwrite: while one driver is mid-worker
// (the run snapshot says `running`), a second driver sharing the store must
// get ErrRunBusy and touch nothing. Before the drive lease this second Tick
// treated the `running` task as stale, re-queued it and re-dispatched the
// worker; its final SaveRun also overwrote the first driver's progress.
func TestBusyTickIsRefusedAndDoesNotOverwrite(t *testing.T) {
	ctx := context.Background()
	store := state.NewMemory()
	ad := newGateAdapter()
	gates := &fnGate{fn: autoPass}
	first := &engine.Engine{Store: store, Gates: gates, Registry: engine.NewRegistry(ad)}
	second := &engine.Engine{Store: store, Gates: gates, Registry: engine.NewRegistry(ad)}
	mustRun(t, store, &core.Run{
		ID: "busy",
		Tasks: []core.Task{{ID: "t", Agent: core.AgentSpec{Kind: "fake"},
			Gates: []core.GateSpec{{Cmd: "probe"}}}},
	})

	done := make(chan error, 1)
	go func() {
		_, err := first.Tick(ctx, "busy")
		done <- err
	}()
	if id := <-ad.started; id != "t" {
		t.Fatalf("first worker entered for task %q, want t", id)
	}

	// Mid-worker, the persisted snapshot shows the task as running.
	snap, err := store.LoadRun(ctx, "busy")
	if err != nil {
		t.Fatalf("LoadRun mid-task: %v", err)
	}
	if snap.Tasks[0].State != core.TaskRunning {
		t.Fatalf("mid-task state = %q, want running", snap.Tasks[0].State)
	}

	// A second driver must be refused, not re-dispatch the running task.
	if _, err := second.Tick(ctx, "busy"); !errors.Is(err, engine.ErrRunBusy) {
		t.Fatalf("second Tick error = %v, want ErrRunBusy", err)
	}
	if got := ad.count("t"); got != 1 {
		t.Fatalf("worker dispatched %d times while the first was in flight, want 1", got)
	}
	// The refused Tick did not overwrite the live snapshot with its stale view.
	after, err := store.LoadRun(ctx, "busy")
	if err != nil {
		t.Fatalf("LoadRun after refused tick: %v", err)
	}
	if after.Tasks[0].State != core.TaskRunning || after.State != snap.State {
		t.Fatalf("refused tick changed the snapshot: task=%q run=%q, want %q/%q",
			after.Tasks[0].State, after.State, core.TaskRunning, snap.State)
	}

	close(ad.release)
	if err := <-done; err != nil {
		t.Fatalf("first Tick: %v", err)
	}

	run, err := store.LoadRun(ctx, "busy")
	if err != nil {
		t.Fatalf("LoadRun: %v", err)
	}
	if run.Tasks[0].State != core.TaskDone || run.State != core.RunDone {
		t.Fatalf("after drive: task=%q run=%q, want done/done", run.Tasks[0].State, run.State)
	}
	if got := ad.count("t"); got != 1 {
		t.Fatalf("worker ran %d times, want exactly 1", got)
	}
}

// TestConcurrentTicksInOneEngineDoNotDoubleDispatch: two goroutines calling
// Tick on the same Engine are serialised by the per-run mutex. The second one
// waits, then sees the finished run and changes nothing — the worker runs
// exactly once and the second Tick does not report a change.
func TestConcurrentTicksInOneEngineDoNotDoubleDispatch(t *testing.T) {
	ctx := context.Background()
	store := state.NewMemory()
	ad := newGateAdapter()
	eng := &engine.Engine{
		Store:    store,
		Gates:    &fnGate{fn: autoPass},
		Registry: engine.NewRegistry(ad),
	}
	mustRun(t, store, &core.Run{
		ID: "serial",
		Tasks: []core.Task{{ID: "t", Agent: core.AgentSpec{Kind: "fake"},
			Gates: []core.GateSpec{{Cmd: "probe"}}}},
	})

	type tickResult struct {
		changed bool
		err     error
	}
	results := make(chan tickResult, 2)
	go func() {
		changed, err := eng.Tick(ctx, "serial")
		results <- tickResult{changed, err}
	}()
	if id := <-ad.started; id != "t" {
		t.Fatalf("worker entered for task %q, want t", id)
	}
	go func() {
		changed, err := eng.Tick(ctx, "serial")
		results <- tickResult{changed, err}
	}()
	// Give the second goroutine time to reach the per-run mutex; it must be
	// parked there, not inside Execute.
	time.Sleep(30 * time.Millisecond)
	if got := ad.count("t"); got != 1 {
		t.Fatalf("second Tick entered Execute while the first was in flight (%d runs)", got)
	}
	close(ad.release)

	changedCount := 0
	for i := 0; i < 2; i++ {
		res := <-results
		if res.err != nil {
			t.Fatalf("tick %d: %v", i, res.err)
		}
		if res.changed {
			changedCount++
		}
	}
	if changedCount != 1 {
		t.Fatalf("changed reported %d times across two ticks, want 1 (the waiting tick sees a converged run)", changedCount)
	}
	if got := ad.count("t"); got != 1 {
		t.Fatalf("worker ran %d times, want exactly 1", got)
	}
	if run, _ := store.LoadRun(ctx, "serial"); run.State != core.RunDone {
		t.Fatalf("run state = %q, want done", run.State)
	}
}

// TestHumanGatesAreApprovedPerGate: a task with two human gates needs both
// released. Approving gate 0 leaves the task parked on gate 1 (and never
// re-runs the worker); approving gate 1 as well lets the run converge.
func TestHumanGatesAreApprovedPerGate(t *testing.T) {
	ctx := context.Background()
	store := state.NewMemory()
	ad := newRecordingAdapter("fake")
	eng := &engine.Engine{
		Store:    store,
		Gates:    &fnGate{fn: autoPass},
		Registry: engine.NewRegistry(ad),
	}
	mustRun(t, store, &core.Run{
		ID: "two-gates",
		Tasks: []core.Task{{
			ID:    "review",
			Agent: core.AgentSpec{Kind: "fake"},
			Gates: []core.GateSpec{
				{Cmd: "check image", Human: true, HumanTarget: "out.png"},
				{Cmd: "check report", Human: true, HumanTarget: "REPORT.md"},
			},
		}},
	})
	runToFixedPoint(t, eng, "two-gates")
	if got := loadTask(t, store, "two-gates", "review").State; got != core.TaskGatePending {
		t.Fatalf("task state = %q, want gate_pending", got)
	}

	// Release gate 0 only: gate 1 still parks the task and the run.
	if err := store.MarkApproved(ctx, "two-gates", "review", 0); err != nil {
		t.Fatalf("MarkApproved gate 0: %v", err)
	}
	runToFixedPoint(t, eng, "two-gates")
	if got := loadTask(t, store, "two-gates", "review").State; got != core.TaskGatePending {
		t.Fatalf("after gate 0 only: task state = %q, want gate_pending (gate 1 still waits)", got)
	}
	if run, _ := store.LoadRun(ctx, "two-gates"); run.State != core.RunGated {
		t.Fatalf("after gate 0 only: run state = %q, want gated", run.State)
	}
	if ad.runs["review"] != 1 {
		t.Fatalf("worker ran %d times after gate 0 approval, want 1 (approval never re-runs the worker)", ad.runs["review"])
	}

	// Release gate 1 as well: the run converges.
	if err := store.MarkApproved(ctx, "two-gates", "review", 1); err != nil {
		t.Fatalf("MarkApproved gate 1: %v", err)
	}
	runToFixedPoint(t, eng, "two-gates")
	if got := loadTask(t, store, "two-gates", "review").State; got != core.TaskDone {
		t.Fatalf("after both approvals: task state = %q, want done", got)
	}
	if run, _ := store.LoadRun(ctx, "two-gates"); run.State != core.RunDone {
		t.Fatalf("after both approvals: run state = %q, want done", run.State)
	}
	if ad.runs["review"] != 1 {
		t.Fatalf("worker ran %d times, want 1", ad.runs["review"])
	}
}

// TestStaleRunningWithSideEffectsParksForRecovery: a crashed worker behind a
// task with a human gate (or a Branch) is not silently re-dispatched — that
// could duplicate or overwrite side effects a person already reviewed. It is
// parked as blocked for a human to confirm; once re-queued (with its human
// gate released) the normal loop drives it to done.
func TestStaleRunningWithSideEffectsParksForRecovery(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name string
		task core.Task
	}{
		{
			name: "human gate",
			task: core.Task{ID: "rev", Agent: core.AgentSpec{Kind: "fake"}, State: core.TaskRunning,
				Gates: []core.GateSpec{{Cmd: "eyeball", Human: true, HumanTarget: "out.png"}}},
		},
		{
			name: "branch",
			task: core.Task{ID: "rev", Agent: core.AgentSpec{Kind: "fake"}, State: core.TaskRunning,
				Branch: "feat/rev", Gates: []core.GateSpec{{Cmd: "probe"}}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := state.NewMemory()
			ad := newRecordingAdapter("fake")
			eng := &engine.Engine{
				Store:    store,
				Gates:    &fnGate{fn: autoPass},
				Registry: engine.NewRegistry(ad),
			}
			mustRun(t, store, &core.Run{
				ID:    "stuck",
				State: core.RunRunning,
				Tasks: []core.Task{tc.task},
			})

			runToFixedPoint(t, eng, "stuck")
			if got := loadTask(t, store, "stuck", "rev").State; got != core.TaskBlocked {
				t.Fatalf("state after crash = %q, want blocked (needs a human decision)", got)
			}
			if run, _ := store.LoadRun(ctx, "stuck"); run.State != core.RunGated {
				t.Fatalf("run state after crash = %q, want gated", run.State)
			}
			if ad.runs["rev"] != 0 {
				t.Fatalf("worker re-dispatched %d times without confirmation, want 0", ad.runs["rev"])
			}

			// The crash event is on the tail, pointing the person at `orch task`.
			events, err := store.EventsSince(ctx, "stuck", 0)
			if err != nil {
				t.Fatalf("EventsSince: %v", err)
			}
			found := false
			for _, e := range events {
				if e.Kind == "task_needs_recovery" && e.TaskID == "rev" {
					found = true
				}
			}
			if !found {
				t.Fatalf("no task_needs_recovery event recorded: %+v", events)
			}

			// A person confirms: re-queue the task (and release its human
			// gate if it has one). The normal loop takes it from there.
			run, err := store.LoadRun(ctx, "stuck")
			if err != nil {
				t.Fatalf("LoadRun: %v", err)
			}
			run.Tasks[0].State = core.TaskQueued
			if err := store.SaveRun(ctx, run); err != nil {
				t.Fatalf("SaveRun: %v", err)
			}
			for i, g := range run.Tasks[0].Gates {
				if g.Human {
					if err := store.MarkApproved(ctx, "stuck", "rev", i); err != nil {
						t.Fatalf("MarkApproved: %v", err)
					}
				}
			}
			runToFixedPoint(t, eng, "stuck")

			if got := loadTask(t, store, "stuck", "rev").State; got != core.TaskDone {
				t.Fatalf("state after confirmed recovery = %q, want done", got)
			}
			if ad.runs["rev"] != 1 {
				t.Fatalf("worker ran %d times after confirmation, want 1", ad.runs["rev"])
			}
		})
	}
}
