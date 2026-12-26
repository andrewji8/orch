// Command orch is the CLI entry point.
//
// orch run <run.yaml> [--state sqlite|memory] [--state-path <path>]
// orch task <run-id> <task-id> <done|blocked|queued> [--artifact <path> ...]
// orch list [--state sqlite|memory] [--state-path <path>]
// orch events <run-id> [--after <seq>] [--state sqlite|memory] [--state-path <path>]
//
// The run command loads a YAML run, executes its task DAG with the fake
// worker, evaluates gates, then prints the final state and the event tail.
// Real agent adapters (dsh/opencode) land in O3 behind the same engine.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"orch/internal/adapter"
	"orch/internal/core"
	"orch/internal/engine"
	"orch/internal/gate"
	"orch/internal/state"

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
  orch task <run-id> <task-id> <done|blocked|queued> [--artifact <path> ...]
  orch list [--state sqlite|memory] [--state-path <path>]
  orch events <run-id> [--after <seq>] [--state sqlite|memory] [--state-path <path>]

state backends:
  sqlite (default)  persistent SQLite store from O1 (--state-path ./orch.state)
  memory            in-process store, useful for tests and manual runs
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
	return state.NewStore(s.backend, s.path)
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

// cliRun implements `orch run`.
func cliRun(args []string) int {
	sel := defaultState()
	yamlPath := ""
	for i := 0; i < len(args); i++ {
		switch arg := args[i]; {
		case arg == "--state":
			i++
			if i == len(args) {
				return usagef("run: --state requires a value")
			}
			sel.backend = args[i]
		case strings.HasPrefix(arg, "--state="):
			sel.backend = strings.TrimPrefix(arg, "--state=")
		case strings.HasPrefix(arg, "--state-path="):
			sel.path = strings.TrimPrefix(arg, "--state-path=")
		case arg == "--state-path":
			i++
			if i == len(args) {
				return usagef("run: --state-path requires a value")
			}
			sel.path = args[i]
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
	if err := sel.validate(); err != nil {
		return failf("%v", err)
	}
	store, err := sel.open()
	if err != nil {
		return failf("%v", err)
	}
	return executeRun(yamlPath, store)
}

// executeRun preserves the P0 forward-tick loop and renders its result.
func executeRun(yamlPath string, store state.Store) int {
	data, err := os.ReadFile(yamlPath)
	if err != nil {
		return failf("read %s: %v", yamlPath, err)
	}
	var run core.Run
	if err := yaml.Unmarshal(data, &run); err != nil {
		return failf("parse %s: %v", yamlPath, err)
	}
	if run.ID == "" {
		run.ID = filepath.Base(yamlPath)
	}
	if run.State == "" {
		run.State = core.RunCreated
	}

	ctx := context.Background()
	if err := store.SaveRun(ctx, &run); err != nil {
		return failf("save run: %v", err)
	}

	eng := &engine.Engine{
		Store:    store,
		Gates:    gate.NewCmd(),
		Registry: engine.NewRegistry(&adapter.Fake{}, &adapter.DshAdapter{}, &adapter.OpencodeAdapter{}),
	}
	for i := 0; i < maxTicks; i++ {
		changed, err := eng.Tick(ctx, run.ID)
		if err != nil {
			return failf("engine tick: %v", err)
		}
		if !changed {
			break
		}
	}

	snap, err := store.LoadRun(ctx, run.ID)
	if err != nil {
		return failf("load run: %v", err)
	}
	printRun(snap)
	if events, err := store.EventsSince(ctx, snap.ID, 0); err == nil {
		printEventTail(events)
	}
	if snap.State == core.RunGated || snap.State == core.RunFailed {
		return 1
	}
	return 0
}

// cliTask implements `orch task`: direct human intervention on a stored task.
func cliTask(args []string) int {
	sel := defaultState()
	positionals := make([]string, 0, 3)
	artifacts := []string{}
	for i := 0; i < len(args); i++ {
		switch arg := args[i]; {
		case arg == "--state":
			i++
			if i == len(args) {
				return usagef("task: --state requires a value")
			}
			sel.backend = args[i]
		case strings.HasPrefix(arg, "--state="):
			sel.backend = strings.TrimPrefix(arg, "--state=")
		case arg == "--state-path":
			i++
			if i == len(args) {
				return usagef("task: --state-path requires a value")
			}
			sel.path = args[i]
		case strings.HasPrefix(arg, "--state-path="):
			sel.path = strings.TrimPrefix(arg, "--state-path=")
		case arg == "--artifact":
			i++
			if i == len(args) {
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
	if err := sel.validate(); err != nil {
		return failf("%v", err)
	}
	store, err := sel.open()
	if err != nil {
		return failf("%v", err)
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
		switch arg := args[i]; {
		case arg == "--state":
			i++
			if i == len(args) {
				return usagef("list: --state requires a value")
			}
			sel.backend = args[i]
		case strings.HasPrefix(arg, "--state="):
			sel.backend = strings.TrimPrefix(arg, "--state=")
		case arg == "--state-path":
			i++
			if i == len(args) {
				return usagef("list: --state-path requires a value")
			}
			sel.path = args[i]
		case strings.HasPrefix(arg, "--state-path="):
			sel.path = strings.TrimPrefix(arg, "--state-path=")
		default:
			return usagef("list: unknown argument %q", arg)
		}
	}
	if err := sel.validate(); err != nil {
		return failf("%v", err)
	}
	store, err := sel.open()
	if err != nil {
		return failf("%v", err)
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
		switch arg := args[i]; {
		case arg == "--state":
			i++
			if i == len(args) {
				return usagef("events: --state requires a value")
			}
			sel.backend = args[i]
		case strings.HasPrefix(arg, "--state="):
			sel.backend = strings.TrimPrefix(arg, "--state=")
		case arg == "--state-path":
			i++
			if i == len(args) {
				return usagef("events: --state-path requires a value")
			}
			sel.path = args[i]
		case strings.HasPrefix(arg, "--state-path="):
			sel.path = strings.TrimPrefix(arg, "--state-path=")
		case arg == "--after":
			i++
			if i == len(args) {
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
	if err := sel.validate(); err != nil {
		return failf("%v", err)
	}
	store, err := sel.open()
	if err != nil {
		return failf("%v", err)
	}
	events, err := store.EventsSince(context.Background(), runID, after)
	if err != nil {
		return failf("events for %s: %v", runID, err)
	}
	printEventTail(events)
	return 0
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

func join(values []string) string {
	out := ""
	for i, value := range values {
		if i > 0 {
			out += ","
		}
		out += value
	}
	return out
}
