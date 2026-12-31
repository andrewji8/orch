// Command orch is the CLI entry point.
//
// orch run <run.yaml> [--state sqlite|memory] [--state-path <path>]
// orch resume <run-id> [--state sqlite|memory] [--state-path <path>]
// orch task <run-id> <task-id> <done|blocked|queued> [--artifact <path> ...]
// orch list [--state sqlite|memory] [--state-path <path>]
// orch events <run-id> [--after <seq>] [--state sqlite|memory] [--state-path <path>]
// orch serve [--addr host:port] [--state sqlite|memory] [--state-path <path>]
//
// `orch run` registers a fresh DAG from the YAML when the run id is not yet
// stored, and RESUMES the persisted run otherwise (the YAML never overwrites
// stored task state, so a human-gated run can converge instead of re-running
// every task). `orch resume` re-ticks a stored run, e.g. after a person has
// released a human gate with `orch task ... done`. `orch serve` hosts the
// embedded progress dashboard (run/task/gate states, event stream, and a
// one-click human-gate approve button) plus a small JSON API.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"orch/internal/adapter"
	"orch/internal/core"
	"orch/internal/engine"
	"orch/internal/gate"
	"orch/internal/state"
	"orch/internal/webui"

	"gopkg.in/yaml.v3"
)

const (
	backendSQLite = "sqlite"
	backendMemory = "memory"

	defaultStatePath = "./orch.state"
	maxTicks         = 100
)

var usageText = `usage:
  orch run <run.yaml> [--state sqlite|memory] [--state-path <path>]
  orch resume <run-id> [--state sqlite|memory] [--state-path <path>]
  orch task <run-id> <task-id> <done|blocked|queued> [--artifact <path> ...]
  orch list [--state sqlite|memory] [--state-path <path>]
  orch events <run-id> [--after <seq>] [--state sqlite|memory] [--state-path <path>]
  orch serve [--addr host:port] [--state sqlite|memory] [--state-path <path>]

state backends:
  sqlite (default)  persistent SQLite store from O1 (--state-path ./orch.state)
  memory            in-process store, useful for tests and manual runs

run vs resume:
  orch run    registers the DAG from the YAML if the run id is new, otherwise
              resumes the stored run (task state is never reset from the YAML).
  orch resume re-ticks a stored run to convergence; use it after ` + "`orch task ... done`" + `
              has released a human gate so the run can reach done.
`

// main dispatches to a subcommand and exits with its status code.
func main() {
	os.Exit(dispatch(os.Args[1:]))
}

func dispatch(args []string) int {
	if len(args) == 0 {
		return usage("")
	}
	switch args[0] {
	case "run":
		return cliRun(args[1:])
	case "resume":
		return cliResume(args[1:])
	case "serve":
		return cliServe(args[1:])
	case "task":
		return cliTask(args[1:])
	case "list":
		return cliList(args[1:])
	case "events":
		return cliEvents(args[1:])
	default:
		return usagef("unknown subcommand %q", args[0])
	}
}

// cliState carries the selected backend and its default path.
type cliState struct {
	backend string
	path    string
}

func defaultState() cliState {
	return cliState{backend: backendSQLite, path: defaultStatePath}
}

// open converts the CLI selection into a Store.
func (s cliState) open() (state.Store, error) {
	store, err := state.NewStore(s.backend, s.path)
	if err != nil {
		return nil, err
	}
	return store, nil
}

func (s cliState) validate() error {
	switch s.backend {
	case backendSQLite, backendMemory:
	default:
		return fmt.Errorf("unknown --state %q (want %q or %q)", s.backend, backendSQLite, backendMemory)
	}
	if s.path == "" {
		return errors.New("--state-path must not be empty")
	}
	return nil
}

// consumeStateFlag records a shared --state/--state-path flag into sel and
// advances i past its value. It returns true when args[i] was a state flag
// (caller continues), false when it is not (caller handles the arg itself).
// fail is a non-empty usage-error message on a missing value.
func consumeStateFlag(sub string, args []string, i *int, sel *cliState) (consumed bool, fail string) {
	arg := args[*i]
	switch {
	case arg == "--state":
		*i++
		if *i >= len(args) {
			return false, sub + ": --state requires a value"
		}
		sel.backend = args[*i]
		return true, ""
	case strings.HasPrefix(arg, "--state="):
		sel.backend = strings.TrimPrefix(arg, "--state=")
		return true, ""
	case arg == "--state-path":
		*i++
		if *i >= len(args) {
			return false, sub + ": --state-path requires a value"
		}
		sel.path = args[*i]
		return true, ""
	case strings.HasPrefix(arg, "--state-path="):
		sel.path = strings.TrimPrefix(arg, "--state-path=")
		return true, ""
	default:
		return false, ""
	}
}

// openStore validates and opens the selected backend.
func openStore(sub string, sel cliState) (state.Store, int) {
	if err := sel.validate(); err != nil {
		return nil, failf("%v", err)
	}
	store, err := sel.open()
	if err != nil {
		return nil, failf("%v", err)
	}
	return store, 0
}

// cliRun implements `orch run`: register-or-resume a DAG and drive it to a
// fixed point.
func cliRun(args []string) int {
	sel := defaultState()
	yamlPath := ""
	for i := 0; i < len(args); i++ {
		if consumed, fail := consumeStateFlag("run", args, &i, &sel); fail != "" {
			return usage(fail)
		} else if consumed {
			continue
		}
		arg := args[i]
		switch {
		case strings.HasPrefix(arg, "-"):
			return usagef("run: unknown flag %q", arg)
		default:
			if yamlPath != "" {
				return usagef("run: unexpected argument %q", arg)
			}
			yamlPath = arg
		}
	}
	if yamlPath == "" {
		return usagef("run: missing run.yaml argument")
	}
	store, code := openStore("run", sel)
	if code != 0 {
		return code
	}
	return executeRun(yamlPath, store)
}

// executeRun preserves the P0 forward-tick loop and renders its result. When
// the run id is already stored it resumes from the persisted task states (the
// YAML is NOT written back over them); otherwise it registers the DAG from the
// YAML first. This is what lets a human-gated run converge instead of
// re-spawning every worker.
func executeRun(yamlPath string, store state.Store) int {
	data, err := os.ReadFile(yamlPath)
	if err != nil {
		return failf("read %s: %v", yamlPath, err)
	}
	var spec core.Run
	if err := yaml.Unmarshal(data, &spec); err != nil {
		return failf("parse %s: %v", yamlPath, err)
	}
	if spec.ID == "" {
		spec.ID = filepath.Base(yamlPath)
	}

	ctx := context.Background()
	existing, loadErr := store.LoadRun(ctx, spec.ID)
	switch {
	case loadErr == nil:
		// Resume: keep the stored snapshot; the YAML only named the run.
		// Only a done run is final; a failed run may carry re-queued tasks and
		// is re-driven below instead of being re-printed and short-circuited.
		if existing.State == core.RunDone {
			printRun(existing)
			printEvents(store, existing.ID)
			return runExitCode(existing.State)
		}
	case errors.Is(loadErr, state.ErrRunNotFound):
		// Fresh run: register the DAG from the YAML.
		if spec.State == "" {
			spec.State = core.RunCreated
		}
		if err := store.SaveRun(ctx, &spec); err != nil {
			return failf("save run: %v", err)
		}
	default:
		return failf("load run: %v", loadErr)
	}

	return tickToFixedPoint(ctx, newEngine(store), store, spec.ID)
}

// maxConcurrentWorkers bounds how many agent worker processes may run at
// once. Each worker is a heavyweight external process (OpenCode.exe, npx dsh,
// …), so spawning them all at once can exhaust local memory. A value of 2–3
// keeps the machine responsive while still allowing independent tasks to
// progress.
const maxConcurrentWorkers = 2

// newEngine builds the production engine: command gates plus the registered
// worker adapters. Every entry point that drives the DAG uses it, so the
// adapter set stays in one place.
func newEngine(store state.Store) *engine.Engine {
	return engine.NewEngine(store, gate.NewCmd(), engine.NewRegistry(&adapter.Fake{}, &adapter.DshAdapter{}, &adapter.OpencodeAdapter{}), maxConcurrentWorkers)
}

// driveToFixedPoint runs Tick until a full pass changes nothing (or the tick
// budget is exhausted). It does not print anything, so the CLI and the
// dashboard's background driver share it. A run whose drive lease is held
// elsewhere surfaces engine.ErrRunBusy unchanged.
func driveToFixedPoint(ctx context.Context, eng *engine.Engine, runID string) error {
	for i := 0; i < maxTicks; i++ {
		changed, err := eng.Tick(ctx, runID)
		if err != nil {
			return err
		}
		if !changed {
			return nil
		}
	}
	return nil
}

// tickToFixedPoint drives the run, then prints the converged snapshot and the
// event tail.
func tickToFixedPoint(ctx context.Context, eng *engine.Engine, store state.Store, runID string) int {
	if err := driveToFixedPoint(ctx, eng, runID); err != nil {
		if errors.Is(err, engine.ErrRunBusy) {
			return failf("%v; wait for that drive to finish, then retry `orch resume %s`", err, runID)
		}
		return failf("engine tick: %v", err)
	}
	snap, err := store.LoadRun(ctx, runID)
	if err != nil {
		return failf("load run: %v", err)
	}
	printRun(snap)
	printEvents(store, snap.ID)
	return runExitCode(snap.State)
}

// runExitCode maps a run state to a CLI exit status: only a clean done is 0.
func runExitCode(s core.RunState) int {
	switch s {
	case core.RunDone:
		return 0
	default:
		return 1
	}
}

// cliResume re-ticks a stored run to convergence. It is the second half of the
// human-gate loop: after a person approves a gate with `orch task ... done`,
// `orch resume` drives the DAG forward without ever re-reading a YAML.
func cliResume(args []string) int {
	sel := defaultState()
	runID := ""
	for i := 0; i < len(args); i++ {
		if consumed, fail := consumeStateFlag("resume", args, &i, &sel); fail != "" {
			return usage(fail)
		} else if consumed {
			continue
		}
		arg := args[i]
		switch {
		case strings.HasPrefix(arg, "-"):
			return usagef("resume: unknown flag %q", arg)
		default:
			if runID != "" {
				return usagef("resume: unexpected argument %q", arg)
			}
			runID = arg
		}
	}
	if runID == "" {
		return usagef("resume: missing run-id")
	}
	store, code := openStore("resume", sel)
	if code != 0 {
		return code
	}
	return tickToFixedPoint(context.Background(), newEngine(store), store, runID)
}

// cliServe hosts the embedded progress dashboard. It binds the selected state
// backend, wires the dashboard's approve endpoint to the same MarkApproved ->
// tick loop as the CLI, and serves until Ctrl+C.
func cliServe(args []string) int {
	sel := defaultState()
	addr := "127.0.0.1:8890"
	for i := 0; i < len(args); i++ {
		if consumed, fail := consumeStateFlag("serve", args, &i, &sel); fail != "" {
			return usage(fail)
		} else if consumed {
			continue
		}
		arg := args[i]
		switch {
		case arg == "--addr":
			i++
			if i >= len(args) {
				return usagef("serve: --addr requires a value")
			}
			addr = args[i]
		case strings.HasPrefix(arg, "--addr="):
			addr = strings.TrimPrefix(arg, "--addr=")
		case strings.HasPrefix(arg, "-"):
			return usagef("serve: unknown flag %q", arg)
		default:
			return usagef("serve: unexpected argument %q", arg)
		}
	}
	store, code := openStore("serve", sel)
	if code != 0 {
		return code
	}
	// base is the server's lifetime context: background drives spawned by
	// approvals run on it, not on the HTTP request that asked for them.
	base, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	eng := newEngine(store)
	driver := newRunDriver(base, store, eng)
	srv := &webui.Server{
		Store: store,
		Approve: func(ctx context.Context, runID, taskID string, gateIndex int) (string, error) {
			return driver.approve(ctx, runID, taskID, gateIndex)
		},
	}
	httpServer := &http.Server{Addr: addr, Handler: srv.Handler()}
	go func() {
		<-base.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shutdownCtx)
	}()
	fmt.Printf("orch dashboard: http://%s\n", addr)
	fmt.Printf("state backend: %s %s\n", sel.backend, sel.path)
	fmt.Printf("press Ctrl+C to stop\n")
	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		_ = store.Close()
		return failf("serve: %v", err)
	}
	// Shutdown: base is already cancelled, so in-flight workers are being
	// killed; give the drive goroutines a moment to unwind before the store
	// closes. A snapshot left mid-flight is recovered by the next orch
	// process (stale `running` tasks are re-queued or parked for recovery).
	waitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	driver.wait(waitCtx)
	_ = store.Close()
	return 0
}

// busyRetries / busyRetryDelay bound how long the dashboard's background
// driver waits when a CLI command holds the run's drive lease. The CLI is
// driving the same DAG to convergence, so the dashboard only needs to wait
// out the overlap and then look again.
const (
	busyRetries    = 5
	busyRetryDelay = 2 * time.Second
)

// runDriver turns a dashboard approval into background work. Driving a run
// can spawn heavyweight agent workers for minutes, so it must not happen
// inside the HTTP request that recorded the approval: the handler answers 202
// and the driver ticks on the server-scoped context. A browser tab closing
// mid-request can no longer cancel a worker.
//
// Drives are coalesced per run: at most one goroutine drives a run at a time,
// and approvals arriving while it drives schedule exactly one more pass.
type runDriver struct {
	store state.Store
	eng   *engine.Engine
	base  context.Context // server lifetime; cancelled on shutdown

	mu      sync.Mutex
	active  map[string]bool
	pending map[string]bool
	wg      sync.WaitGroup
}

func newRunDriver(base context.Context, store state.Store, eng *engine.Engine) *runDriver {
	return &runDriver{
		store:   store,
		eng:     eng,
		base:    base,
		active:  map[string]bool{},
		pending: map[string]bool{},
	}
}

// approve records the human-gate release and queues a background drive. It
// returns the run's state at acceptance time. Validation happens inline so
// the HTTP caller gets a real 404/400 for a bad run, task or gate index
// instead of a job that silently goes nowhere. ctx is only used for that
// fast validation; the drive itself runs on d.base.
func (d *runDriver) approve(ctx context.Context, runID, taskID string, gateIndex int) (string, error) {
	run, err := d.store.LoadRun(ctx, runID)
	if err != nil {
		return "", err
	}
	task, ok := run.Task(taskID)
	if !ok {
		return "", fmt.Errorf("task %q not found in run %q: %w", taskID, runID, webui.ErrTaskNotFound)
	}
	if gateIndex < 0 || gateIndex >= len(task.Gates) || !task.Gates[gateIndex].Human {
		return "", fmt.Errorf("task %q gate %d: %w", taskID, gateIndex, webui.ErrGateNotHuman)
	}
	if err := d.store.MarkApproved(ctx, runID, taskID, gateIndex); err != nil {
		return "", fmt.Errorf("record approval: %w", err)
	}
	d.schedule(runID)
	return string(run.State), nil
}

// schedule starts a drive goroutine for runID unless one is already active,
// in which case it asks that goroutine for one more pass.
func (d *runDriver) schedule(runID string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.active[runID] {
		d.pending[runID] = true
		return
	}
	d.active[runID] = true
	d.wg.Add(1)
	go d.drive(runID)
}

func (d *runDriver) drive(runID string) {
	defer d.wg.Done()
	for {
		d.driveOnce(runID)
		d.mu.Lock()
		if d.pending[runID] && d.base.Err() == nil {
			delete(d.pending, runID)
			d.mu.Unlock()
			continue
		}
		delete(d.active, runID)
		delete(d.pending, runID)
		d.mu.Unlock()
		return
	}
}

// driveOnce ticks the run to a fixed point. A busy lease means another orch
// process is driving the same DAG; wait for it briefly and look again.
// Failures are recorded as a drive_error event so a background drive that
// went nowhere is visible on the dashboard instead of vanishing.
func (d *runDriver) driveOnce(runID string) {
	var err error
	for attempt := 0; attempt < busyRetries; attempt++ {
		err = driveToFixedPoint(d.base, d.eng, runID)
		if !errors.Is(err, engine.ErrRunBusy) {
			break
		}
		select {
		case <-d.base.Done():
			return
		case <-time.After(busyRetryDelay):
		}
	}
	if err == nil || d.base.Err() != nil {
		return // a cancelled drive is shutdown, not a failure to report
	}
	_, _ = d.store.AppendEvent(d.base, &core.Event{
		RunID: runID, Kind: "drive_error", Message: err.Error(),
	})
}

// wait blocks until in-flight drives finish or ctx ends; used on shutdown.
func (d *runDriver) wait(ctx context.Context) {
	done := make(chan struct{})
	go func() {
		d.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
}

// cliTask implements `orch task`: direct human intervention on a stored task.
func cliTask(args []string) int {
	sel := defaultState()
	positionals := make([]string, 0, 3)
	artifacts := []string{}
	for i := 0; i < len(args); i++ {
		if consumed, fail := consumeStateFlag("task", args, &i, &sel); fail != "" {
			return usage(fail)
		} else if consumed {
			continue
		}
		arg := args[i]
		switch {
		case arg == "--artifact":
			i++
			if i >= len(args) {
				return usagef("task: --artifact requires a value")
			}
			artifacts = append(artifacts, args[i])
		case strings.HasPrefix(arg, "--artifact="):
			artifacts = append(artifacts, strings.TrimPrefix(arg, "--artifact="))
		case strings.HasPrefix(arg, "-"):
			return usagef("task: unknown flag %q", arg)
		default:
			positionals = append(positionals, arg)
		}
	}
	if len(positionals) != 3 {
		return usagef("task: want <run-id> <task-id> <done|blocked|queued>")
	}
	next, ok := transitionState(positionals[2])
	if !ok {
		return usagef("task: transition %q is not done, blocked, or queued", positionals[2])
	}
	if len(artifacts) > 0 && next != core.TaskDone {
		return usagef("task: --artifact only applies to a done transition")
	}
	store, code := openStore("task", sel)
	if code != 0 {
		return code
	}
	task, err := setTaskState(context.Background(), store, positionals[0], positionals[1], next, artifacts)
	if err != nil {
		if errors.Is(err, engine.ErrRunBusy) {
			return failf("%v; wait for the current drive to finish, then retry", err)
		}
		return failf("%v", err)
	}
	fmt.Printf("task %s (run %s): %s", task.ID, positionals[0], task.State)
	if len(task.Artifacts) > 0 {
		fmt.Printf(" (artifacts=%s)", join(task.Artifacts))
	}
	fmt.Println()
	return 0
}

func transitionState(value string) (core.TaskState, bool) {
	switch value {
	case "done":
		return core.TaskDone, true
	case "blocked":
		return core.TaskBlocked, true
	case "queued":
		return core.TaskQueued, true
	default:
		return "", false
	}
}

// cliLeaseTTL bounds how long a one-shot CLI write lease lives. `orch task`
// holds it for milliseconds (one load, one save), so a short TTL is plenty;
// if the process dies the lease expires on its own.
const cliLeaseTTL = 10 * time.Second

// holdRunLease takes the run's drive lease for a quick direct write (`orch
// task ...`) and returns its release func. When another orch process is
// driving the run right now, it fails fast with engine.ErrRunBusy instead of
// loading a stale snapshot and overwriting that process's progress.
func holdRunLease(ctx context.Context, store state.Store, runID string) (func(), error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return nil, fmt.Errorf("lease owner: %w", err)
	}
	owner := fmt.Sprintf("cli-%d-%s", os.Getpid(), hex.EncodeToString(b[:]))
	ok, err := store.AcquireLease(ctx, runID, owner, cliLeaseTTL)
	if err != nil {
		return nil, fmt.Errorf("acquire run lease: %w", err)
	}
	if !ok {
		return nil, fmt.Errorf("run %q: %w", runID, engine.ErrRunBusy)
	}
	return func() { _ = store.ReleaseLease(context.Background(), runID, owner) }, nil
}

// setTaskState loads the run, applies one task transition, and persists it.
// A done transition also records the human-gate approval for every human gate
// on the task (explicit "task done" accepts the whole task), so the engine
// can close the loop on the next Tick.
//
// The write holds the run's drive lease: the load-modify-save cycle must not
// interleave with an engine Tick in another process, or one side's snapshot
// would overwrite the other's.
func setTaskState(ctx context.Context, store state.Store, runID, taskID string, next core.TaskState, artifacts []string) (core.Task, error) {
	var task core.Task
	release, err := holdRunLease(ctx, store, runID)
	if err != nil {
		return task, err
	}
	defer release()

	run, err := store.LoadRun(ctx, runID)
	if err != nil {
		return task, err
	}
	existing, ok := run.Task(taskID)
	if !ok {
		return task, fmt.Errorf("task %q not found in run %q", taskID, runID)
	}
	task = *existing
	if next == core.TaskDone {
		for _, artifact := range artifacts {
			if artifact == "" {
				return task, errors.New("artifact path must not be empty")
			}
			task.Artifacts = append(task.Artifacts, artifact)
		}
		for i, g := range task.Gates {
			if !g.Human {
				continue
			}
			if err := store.MarkApproved(ctx, runID, taskID, i); err != nil {
				return task, fmt.Errorf("record approval for gate %d: %w", i, err)
			}
		}
	}
	task.State = next
	for i := range run.Tasks {
		if run.Tasks[i].ID == taskID {
			run.Tasks[i] = task
			break
		}
	}
	if err := store.SaveRun(ctx, run); err != nil {
		return task, fmt.Errorf("save task %s: %w", taskID, err)
	}
	return task, nil
}

// cliList implements `orch list`.
func cliList(args []string) int {
	sel := defaultState()
	for i := 0; i < len(args); i++ {
		if consumed, fail := consumeStateFlag("list", args, &i, &sel); fail != "" {
			return usage(fail)
		} else if consumed {
			continue
		}
		if strings.HasPrefix(args[i], "-") {
			return usagef("list: unknown flag %q", args[i])
		}
		return usagef("list: unexpected argument %q", args[i])
	}
	store, code := openStore("list", sel)
	if code != 0 {
		return code
	}
	runs, err := store.ListRuns(context.Background())
	if err != nil {
		return failf("list runs: %v", err)
	}
	for _, id := range runs {
		fmt.Println(id)
	}
	return 0
}

// cliEvents implements `orch events`.
func cliEvents(args []string) int {
	sel := defaultState()
	runID := ""
	after := int64(0)
	for i := 0; i < len(args); i++ {
		if consumed, fail := consumeStateFlag("events", args, &i, &sel); fail != "" {
			return usage(fail)
		} else if consumed {
			continue
		}
		arg := args[i]
		switch {
		case arg == "--after":
			i++
			if i >= len(args) {
				return usagef("events: --after requires an integer sequence")
			}
			seq, err := strconv.ParseInt(args[i], 10, 64)
			if err != nil {
				return usagef("events: --after must be an integer, got %q", args[i])
			}
			after = seq
		case strings.HasPrefix(arg, "--after="):
			seq, err := strconv.ParseInt(strings.TrimPrefix(arg, "--after="), 10, 64)
			if err != nil {
				return usagef("events: --after must be an integer, got %q", arg)
			}
			after = seq
		case strings.HasPrefix(arg, "-"):
			return usagef("events: unknown flag %q", arg)
		default:
			if runID != "" {
				return usagef("events: unexpected argument %q", arg)
			}
			runID = arg
		}
	}
	if runID == "" {
		return usagef("events: missing run-id")
	}
	store, code := openStore("events", sel)
	if code != 0 {
		return code
	}
	events, err := store.EventsSince(context.Background(), runID, after)
	if err != nil {
		return failf("events for %s: %v", runID, err)
	}
	printEventTail(events)
	return 0
}

// printEvents is a convenience for the run/resume paths that already hold a store.
func printEvents(store state.Store, runID string) {
	if events, err := store.EventsSince(context.Background(), runID, 0); err == nil {
		printEventTail(events)
	}
}

func printRun(snap *core.Run) {
	fmt.Printf("run %s: %s\n", snap.ID, snap.State)
	for i := range snap.Tasks {
		t := &snap.Tasks[i]
		line := fmt.Sprintf("  task %-6s %-12s", t.ID, t.State)
		if len(t.Artifacts) > 0 {
			line += " artifacts=" + join(t.Artifacts)
		}
		fmt.Println(line)
	}
}

func printEventTail(events []*core.Event) {
	for _, event := range events {
		fmt.Printf("  [#%d] %-14s %s\n", event.Seq, event.Kind, event.Message)
	}
}

func usage(message string) int {
	if message != "" {
		fmt.Fprintf(os.Stderr, "orch: %s\n\n", message)
	}
	fmt.Fprint(os.Stderr, usageText)
	return 2
}

func usagef(format string, args ...any) int {
	return usage(fmt.Sprintf(format, args...))
}

func failf(format string, args ...any) int {
	fmt.Fprintf(os.Stderr, "orch: "+format+"\n", args...)
	return 1
}

// join renders a list of values as a comma-separated string (empty for none).
func join(values []string) string {
	return strings.Join(values, ",")
}
