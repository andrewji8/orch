package main

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"orch/internal/core"
	"orch/internal/engine"
	"orch/internal/gate"
	"orch/internal/state"
	"orch/internal/webui"
)

func TestSetTaskState(t *testing.T) {
	ctx := context.Background()
	store := state.NewMemory()
	err := store.SaveRun(ctx, &core.Run{
		ID:    "demo",
		State: core.RunGated,
		Tasks: []core.Task{
			{ID: "a", State: core.TaskDone, Artifacts: []string{"old.log"}},
			{ID: "b", State: core.TaskBlocked},
		},
	})
	if err != nil {
		t.Fatalf("save run: %v", err)
	}

	task, err := setTaskState(ctx, store, "demo", "a", core.TaskDone, []string{"REPORT.md"})
	if err != nil {
		t.Fatalf("complete task: %v", err)
	}
	if task.State != core.TaskDone {
		t.Fatalf("state = %q, want done", task.State)
	}
	if len(task.Artifacts) != 2 || task.Artifacts[0] != "old.log" || task.Artifacts[1] != "REPORT.md" {
		t.Fatalf("artifacts = %v, want [old.log REPORT.md]", task.Artifacts)
	}

	if _, err := setTaskState(ctx, store, "demo", "b", core.TaskQueued, nil); err != nil {
		t.Fatalf("requeue task: %v", err)
	}
	run, err := store.LoadRun(ctx, "demo")
	if err != nil {
		t.Fatalf("load run: %v", err)
	}
	if run.Tasks[1].State != core.TaskQueued {
		t.Fatalf("b state = %q, want queued", run.Tasks[1].State)
	}

	if _, err := setTaskState(ctx, store, "demo", "missing", core.TaskDone, nil); err == nil {
		t.Fatal("missing task should fail")
	}
	if _, err := setTaskState(ctx, store, "demo", "a", core.TaskDone, []string{""}); err == nil {
		t.Fatal("empty artifact path should fail")
	}
}

func TestTaskCommandReadsRunListAndEvents(t *testing.T) {
	ctx := context.Background()
	store := state.NewMemory()
	if err := store.SaveRun(ctx, &core.Run{
		ID:    "demo",
		State: core.RunDone,
		Tasks: []core.Task{{ID: "a", State: core.TaskDone}},
	}); err != nil {
		t.Fatalf("save run: %v", err)
	}
	runs, err := store.ListRuns(ctx)
	if err != nil {
		t.Fatalf("list runs: %v", err)
	}
	if len(runs) != 1 || runs[0] != "demo" {
		t.Fatalf("runs = %v, want [demo]", runs)
	}

	seq, err := store.AppendEvent(ctx, &core.Event{RunID: "demo", Kind: "agent", TaskID: "a", Message: "begin"})
	if err != nil {
		t.Fatalf("append event: %v", err)
	}
	events, err := store.EventsSince(ctx, "demo", seq)
	if err != nil {
		t.Fatalf("events since: %v", err)
	}
	if len(events) != 0 {
		t.Fatalf("events after seq = %v, want none", events)
	}
	events, err = store.EventsSince(ctx, "demo", 0)
	if err != nil {
		t.Fatalf("events since 0: %v", err)
	}
	if len(events) != 1 || events[0].Kind != "agent" {
		t.Fatalf("events = %v, want one agent event", events)
	}
}

// blockingAdapter is a worker that announces its start and then blocks until
// release is closed (or the drive context is cancelled). It counts executions
// so tests can assert the worker is dispatched exactly once.
type blockingAdapter struct {
	started chan string
	release chan struct{}

	mu   sync.Mutex
	runs int
}

func (a *blockingAdapter) Name() string { return "fake" }

func (a *blockingAdapter) Execute(ctx context.Context, t *core.Task, out engine.Stream) error {
	a.mu.Lock()
	a.runs++
	a.mu.Unlock()
	a.started <- t.ID
	select {
	case <-a.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (a *blockingAdapter) count() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.runs
}

// gatedRun seeds a run parked on human gates for the dashboard driver tests:
// task "review" waits on the given gates, and task "after" is the downstream
// work whose worker is the long-running part an approval must not tie to the
// HTTP request.
func gatedRun(t *testing.T, store state.Store, runID string, gates ...core.GateSpec) {
	t.Helper()
	if err := store.SaveRun(context.Background(), &core.Run{
		ID:    runID,
		State: core.RunGated,
		Tasks: []core.Task{
			{
				ID:       "review",
				State:    core.TaskGatePending,
				Agent:    core.AgentSpec{Kind: "fake"},
				Gates:    gates,
				Attempts: 1,
			},
			{
				ID:    "after",
				Needs: []string{"review"},
				Agent: core.AgentSpec{Kind: "fake"},
			},
		},
	}); err != nil {
		t.Fatalf("SaveRun: %v", err)
	}
}

// TestRunDriverApprovalReturnsBeforeWorkerFinishes pins the P0 fix: the
// dashboard approval only records the gate release and queues a background
// drive. It returns while the worker is still blocked, the worker runs on the
// server-scoped context (cancelling the "request" after approve returns does
// not kill it), and a second approval arriving mid-drive is coalesced into
// the same drive instead of spawning a second worker.
func TestRunDriverApprovalReturnsBeforeWorkerFinishes(t *testing.T) {
	ctx := context.Background()
	store := state.NewMemory()
	ad := &blockingAdapter{started: make(chan string, 4), release: make(chan struct{})}
	eng := engine.NewEngine(store, gate.NewCmd(), engine.NewRegistry(ad), 1)
	base, cancelBase := context.WithCancel(context.Background())
	defer cancelBase()
	drv := newRunDriver(base, store, eng)
	gatedRun(t, store, "demo",
		core.GateSpec{Cmd: "exit 0"},
		core.GateSpec{Cmd: "eyeball", Human: true, HumanTarget: "REPORT.md"},
	)

	// The approval call stands in for the HTTP request: it gets its own
	// context, which is cancelled as soon as the handler has answered.
	reqCtx, cancelReq := context.WithCancel(ctx)
	start := time.Now()
	stateAtAccept, err := drv.approve(reqCtx, "demo", "review", 1)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("approve: %v", err)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("approve blocked for %v; it must return once the approval is recorded and the drive queued", elapsed)
	}
	if stateAtAccept != string(core.RunGated) {
		t.Fatalf("state at acceptance = %q, want gated (the drive has not finished yet)", stateAtAccept)
	}

	// The released gate lets the drive move on, and the downstream worker
	// starts in the background and blocks there.
	select {
	case id := <-ad.started:
		if id != "after" {
			t.Fatalf("background drive dispatched task %q, want after (downstream of the released gate)", id)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("background drive never dispatched the downstream worker")
	}

	// The request is over now. Closing its context must NOT cancel the drive.
	cancelReq()

	// A second approval arrives while the drive is in flight (the same gate,
	// idempotent): it is accepted and coalesced, not dispatched as a second
	// worker.
	if _, err := drv.approve(ctx, "demo", "review", 1); err != nil {
		t.Fatalf("second approve: %v", err)
	}

	close(ad.release)
	waitCtx, cancelWait := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancelWait()
	drv.wait(waitCtx)

	run, err := store.LoadRun(ctx, "demo")
	if err != nil {
		t.Fatalf("LoadRun: %v", err)
	}
	if run.State != core.RunDone || run.Tasks[0].State != core.TaskDone {
		t.Fatalf("after drive: run=%q task=%q, want done/done", run.State, run.Tasks[0].State)
	}
	if got := ad.count(); got != 1 {
		t.Fatalf("worker ran %d times, want 1 (a request-context cancel or a second approval must not re-dispatch it)", got)
	}
	if approved, err := store.IsApproved(ctx, "demo", "review", 1); err != nil || !approved {
		t.Fatalf("human gate 1 approved = (%v, %v), want (true, nil)", approved, err)
	}
	if approved, err := store.IsApproved(ctx, "demo", "review", 0); err != nil || approved {
		t.Fatalf("automatic gate 0 approved = (%v, %v), want (false, nil)", approved, err)
	}
}

// TestRunDriverRejectsBadInput: bad run, task or gate index are rejected
// inline (so the handler answers 404/400), and nothing is approved or queued.
func TestRunDriverRejectsBadInput(t *testing.T) {
	ctx := context.Background()
	store := state.NewMemory()
	ad := &blockingAdapter{started: make(chan string, 4), release: make(chan struct{})}
	defer close(ad.release)
	eng := engine.NewEngine(store, gate.NewCmd(), engine.NewRegistry(ad), 1)
	drv := newRunDriver(ctx, store, eng)
	gatedRun(t, store, "demo",
		core.GateSpec{Cmd: "exit 0"},
		core.GateSpec{Cmd: "eyeball", Human: true, HumanTarget: "out.png"},
	)

	if _, err := drv.approve(ctx, "missing", "review", 1); !errors.Is(err, state.ErrRunNotFound) {
		t.Fatalf("unknown run error = %v, want ErrRunNotFound", err)
	}
	if _, err := drv.approve(ctx, "demo", "nope", 1); !errors.Is(err, webui.ErrTaskNotFound) {
		t.Fatalf("unknown task error = %v, want webui.ErrTaskNotFound", err)
	}
	for _, gateIndex := range []int{-1, 0, 2, 99} {
		if _, err := drv.approve(ctx, "demo", "review", gateIndex); !errors.Is(err, webui.ErrGateNotHuman) {
			t.Fatalf("gate %d error = %v, want webui.ErrGateNotHuman", gateIndex, err)
		}
	}
	for _, gateIndex := range []int{0, 1} {
		if approved, err := store.IsApproved(ctx, "demo", "review", gateIndex); err != nil || approved {
			t.Fatalf("rejected approvals leaked: gate %d approved = (%v, %v)", gateIndex, approved, err)
		}
	}
	select {
	case id := <-ad.started:
		t.Fatalf("rejected approvals still dispatched worker for %q", id)
	case <-time.After(50 * time.Millisecond):
	}
}

// TestSetTaskStateRefusesBusyRun: `orch task ... done` loads, modifies and
// saves the whole run snapshot, so it must not run while another process
// holds the run's drive lease — otherwise it would overwrite that driver's
// progress. It fails fast with ErrRunBusy and writes nothing.
func TestSetTaskStateRefusesBusyRun(t *testing.T) {
	ctx := context.Background()
	store := state.NewMemory()
	gatedRun(t, store, "demo", core.GateSpec{Cmd: "exit 0"}, core.GateSpec{Human: true})

	ok, err := store.AcquireLease(ctx, "demo", "other-driver", time.Minute)
	if err != nil || !ok {
		t.Fatalf("test setup lease = (%v, %v)", ok, err)
	}
	if _, err := setTaskState(ctx, store, "demo", "review", core.TaskDone, []string{"REPORT.md"}); !errors.Is(err, engine.ErrRunBusy) {
		t.Fatalf("setTaskState while leased error = %v, want ErrRunBusy", err)
	}
	run, err := store.LoadRun(ctx, "demo")
	if err != nil {
		t.Fatalf("LoadRun: %v", err)
	}
	if run.Tasks[0].State != core.TaskGatePending || len(run.Tasks[0].Artifacts) != 0 {
		t.Fatalf("busy write leaked: task=%+v", run.Tasks[0])
	}
	if approved, _ := store.IsApproved(ctx, "demo", "review", 1); approved {
		t.Fatal("busy write recorded an approval")
	}

	// Once the other driver is done, the same write succeeds and releases.
	if err := store.ReleaseLease(ctx, "demo", "other-driver"); err != nil {
		t.Fatalf("ReleaseLease: %v", err)
	}
	task, err := setTaskState(ctx, store, "demo", "review", core.TaskDone, []string{"REPORT.md"})
	if err != nil {
		t.Fatalf("setTaskState after release: %v", err)
	}
	if task.State != core.TaskDone || len(task.Artifacts) != 1 || task.Artifacts[0] != "REPORT.md" {
		t.Fatalf("task after done = %+v", task)
	}
	// `done` accepts the whole task: every human gate is released, automatic
	// gates are not touched.
	if approved, _ := store.IsApproved(ctx, "demo", "review", 1); !approved {
		t.Fatal("done did not approve human gate 1")
	}
	if approved, _ := store.IsApproved(ctx, "demo", "review", 0); approved {
		t.Fatal("done approved automatic gate 0")
	}
	if ok, err := store.AcquireLease(ctx, "demo", "another-driver", time.Minute); err != nil || !ok {
		t.Fatalf("lease not released after setTaskState: (%v, %v)", ok, err)
	}
}
