# O2 CLI extension — manual verification report

- Worktree: `C:\Users\chen\orcho2`
- Branch: `o2-cli` (base commit `48f757c`)
- Scope: `cmd/orch` + `internal/state/factory.go`; no changes to `internal/engine`, `internal/gate`, or `internal/adapter`.

## Build and vet

```text
$ go build ./...
# exit 0, no output

$ go vet ./cmd/...
# exit 0, no output

$ go test ./...
ok  	orch/cmd/orch
?   	orch/internal/adapter	[no test files]
?   	orch/internal/core	[no test files]
?   	orch/internal/engine	[no test files]
?   	orch/internal/gate	[no test files]
?   	orch/internal/state	[no test files]
```

## Checklist item 1 — `orch run` with `--state memory`

Command:

```text
$ go run ./cmd/orch run examples/facefusion-m0e/run.yaml --state memory
```

Result: exit 0, run reached `done`:

```text
run facefusion-m0e: done
  task a      done
  task b      done
  task c      done
  [#1] task_spawn     adapter=fake
  [#2] fake_done      task a fake worker completed
  [#3] worker_done    attempts=1
  [#4] gate_pass      cmd ok
  [#5] gate_pass      cmd ok
  [#6] task_spawn     adapter=fake
  [#7] fake_done      task b fake worker completed
  [#8] worker_done    attempts=1
  [#9] gate_pass      cmd ok
  [#10] task_spawn     adapter=fake
  [#11] fake_done      task c fake worker completed
  [#12] worker_done    attempts=1
  [#13] gate_pass      cmd ok
```

All three fixture tasks are `done`, matching the fixture's all-auto-pass gates.

## Checklist items 2–4 — the SQLite boundary

These three checklist lines presuppose a SQLite run: line 2 says `list` is run after a previous SQLite run, and lines 3–4 address that same run. O1 is not present in this checkout (`internal/state` contains only `store.go` and `memory.go`), so the required dependency contract cannot produce a persistent run yet. Running the commands exactly as listed gives the same required guardrail:

```text
$ go run ./cmd/orch run examples/facefusion-m0e/run.yaml
orch: sqlite store not wired yet (O1)
# program exit 1 (go run also prints "exit status 1")

$ go run ./cmd/orch list
orch: sqlite store not wired yet (O1)
# program exit 1

$ go run ./cmd/orch events facefusion-m0e
orch: sqlite store not wired yet (O1)
# program exit 1

$ go run ./cmd/orch task facefusion-m0e c done --artifact REPORT.md
orch: sqlite store not wired yet (O1)
# program exit 1
```

This is deliberate, per the SPEC dependency section: “O1 若未就绪，`--state sqlite` 先返回 `errors.New("sqlite store not wired yet (O1)")`”。There is no SQLite file to list or mutate, so invoking `list`, `events`, or `task` against the default backend cannot reach a stored run.

The memory backend cannot substitute across process invocations: `state.NewMemory()` creates a process-local map (SPEC calls it the P0/test double). A fresh `list --state memory` process therefore sees an empty store:

```text
$ go run ./cmd/orch list --state memory
# exit 0, no rows (the earlier memory run is not shared between CLI processes)

$ go run ./cmd/orch events facefusion-m0e --state memory
# exit 0, no events (empty tail for the fresh process)

$ go run ./cmd/orch task facefusion-m0e c done --artifact REPORT.md --state memory
orch: run "facefusion-m0e" not found
# exit 1 (the fresh memory store has no run)
```

Those outputs follow from the store's documented process-local semantics; they are not missing wiring in `task`. The transitions and artifact append itself are covered by the shared-store regression test below, where a run and the same store are held in one process.

## Shared-store regression coverage for `task`

`cmd/orch/orch_test.go` exercises the parts of `task`/`list`/`events` that need a run already present:

```text
$ go test -v ./cmd/...
=== RUN   TestSetTaskState
--- PASS: TestSetTaskState (0.00s)
=== RUN   TestTaskCommandReadsRunListAndEvents
--- PASS: TestTaskCommandReadsRunListAndEvents (0.00s)
PASS
ok  	orch/cmd/orch
```

`TestSetTaskState` verifies:

- `done` updates the task state and appends `REPORT.md` after an existing `old.log` (`artifacts=[old.log REPORT.md]`).
- `queued` moves a blocked task back to `queued`.
- an unknown task fails instead of silently doing nothing.
- an empty artifact path is rejected.

`TestTaskCommandReadsRunListAndEvents` verifies `Store.ListRuns` returns the seeded run and `Store.EventsSince` honors the `after` sequence boundary (no events at `seq`, one event at `0`).

## Additional CLI checks

- Invalid transition is rejected at parse time: `orch: task: transition "bogus" is not done, blocked, or queued`.
- Unknown backend is rejected: `orch: unknown --state "json" (want "sqlite" or "memory")`.
- `--state-path` is accepted for `run`, `task`, `list`, and `events`; with the memory backend it has no filesystem effect, as intended.

## Factory note

`internal/state/factory.go` adds `NewStore(backend, path)`. The memory branch delegates to `NewMemory()`; the SQLite branch returns `ErrSQLiteNotWired` (`sqlite store not wired yet (O1)`) instead of silently falling back. The required marker comment is present: `// O2: factory wiring; O1 owns NewSQLiteAt`. Once O1 lands, only that branch needs to become `return NewSQLiteAt(path)`.
