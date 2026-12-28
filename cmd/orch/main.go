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
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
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

// tickToFixedPoint runs Tick until a full pass changes nothing (or the tick
// budget is exhausted), then prints the converged snapshot and the event tail.
func tickToFixedPoint(ctx context.Context, eng *engine.Engine, store state.Store, runID string) int {
	for i := 0; i < maxTicks; i++ {
		changed, err := eng.Tick(ctx, runID)
		if err != nil {
			return failf("engine tick: %v", err)
		}
		if !changed {
			break
		}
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
	eng := newEngine(store)
	srv := &webui.Server{
		Store: store,
		Approve: func(ctx context.Context, runID, taskID string) (string, error) {
			return approveRunTask(ctx, store, eng, runID, taskID)
		},
	}
	httpServer := &http.Server{Addr: addr, Handler: srv.Handler()}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shutdownCtx)
	}()
	fmt.Printf("orch dashboard: http://%s\n", addr)
	fmt.Printf("state backend: %s %s\n", sel.backend, sel.path)
	fmt.Printf("press Ctrl+C to stop\n")
	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return failf("serve: %v", err)
	}
	_ = store.Close()
	return 0
}

// approveRunTask releases a parked human gate and converges the run: record
// the approval, then tick the engine to a fixed point. It returns the run's
// resulting state. An unknown run surfaces state.ErrRunNotFound (the 404
// path); an unknown task is a plain error.
func approveRunTask(ctx context.Context, store state.Store, eng *engine.Engine, runID, taskID string) (string, error) {
	run, err := store.LoadRun(ctx, runID)
	if err != nil {
		return "", err
	}
	if _, ok := run.Task(taskID); !ok {
		return "", fmt.Errorf("task %q not found in run %q", taskID, runID)
	}
	if err := store.MarkApproved(ctx, runID, taskID); err != nil {
		return "", fmt.Errorf("record approval: %w", err)
	}
	for i := 0; i < maxTicks; i++ {
		changed, err := eng.Tick(ctx, runID)
		if err != nil {
			return "", err
		}
		if !changed {
			break
		}
	}
	snap, err := store.LoadRun(ctx, runID)
	if err != nil {
		return "", err
	}
	return string(snap.State), nil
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

// setTaskState loads the run, applies one task transition, and persists it.
// A done transition also records the human-gate approval so the engine can
// close the loop on the next Tick.
func setTaskState(ctx context.Context, store state.Store, runID, taskID string, next core.TaskState, artifacts []string) (core.Task, error) {
	var task core.Task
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
		if err := store.MarkApproved(ctx, runID, taskID); err != nil {
			return task, fmt.Errorf("record approval: %w", err)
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
