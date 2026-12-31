# 🌿 orch · English

A single-binary task orchestrator: drives a DAG of agent-backed tasks to a fixed point, with acceptance gates and a built-in progress dashboard.

[简体中文](README.zh-CN.md) · [日本語](README.ja.md) · [⬅ Back to home](../README.md)

---


`orch` is a small, single-binary task orchestrator that drives a DAG of agent-backed tasks to a fixed point, with acceptance gates and a built-in progress dashboard. It is the *supervisor* half of a human-in-the-loop workflow: it spawns heavyweight agent workers (DeepSeek `dsh`, OpenCode, or a no-op `fake`), checks their output against command/expect gates, parks any task that needs a human, and converges once a person releases the gate — from the CLI or the dashboard.

Design goal: the orchestrator is the supervisor. When the process goes away, its workers go with it, so a resumed run re-dispatches anything that was mid-flight rather than showing a task "running" forever.

## Features & Badges

<div align="center">

[![go](https://img.shields.io/badge/Go-1.26%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![sqlite](https://img.shields.io/badge/SQLite-Built--in-6DAFE6?logo=sqlite&logoColor=white)](https://www.sqlite.org/)
[![cgo](https://img.shields.io/badge/CGO-free-Pure%20Go-F05339)](https://golang.org/)
[![binary](https://img.shields.io/badge/Deliverable-Single%20Binary-FF6B13)](https://pkg.go.dev/cmd/go)
[![platform](https://img.shields.io/badge/Platform-Windows/macOS/Linux-24292E)]()
[![license](https://img.shields.io/badge/License-MITNC--1.1-red)](../LICENSE)

</div>

- 🧩 **DAG orchestration** — a small YAML defines task deps (`needs`, budget, gates), driven to a fixed point
- 🔌 **Pluggable adapters** — `dsh` / `opencode` / `fake`; the engine never names an agent
- ✅ **Acceptance gates** — shell command (exit 0) / `expect` keys / `human` gates
- 🙋 **Human-in-the-loop** — per-gate approval from CLI or dashboard; `orch resume` converges without re-reading YAML
- 🗄 **Durable state** — embedded SQLite (default) or in-memory; cross-process drive lease, self-healing crash recovery
- 📊 **Built-in dashboard** — `orch serve`: states, event stream, approve buttons

### Features

- **DAG runs** defined in a small YAML file (tasks, `needs`, working dirs, agent, budget, gates).
- **Pluggable worker adapters** — `dsh`, `opencode`, `fake` — resolved through a registry so the engine never names an agent.
- **Acceptance gates** that run a shell command (exit 0 = pass) and optionally check `expect` key/value pairs; a `human` gate parks the task for a person.
- **Human-in-the-loop**: `orch task <run> <task> done` (or a dashboard approve button) releases a parked gate; `orch resume` drives the run to convergence without re-reading the YAML. Approvals are recorded per human gate, so a task with several human gates needs each one released.
- **Durable state**: an embedded SQLite store (default) or an in-memory store.
- **One driver per run**: ticks are serialised per run — an in-process mutex plus a store-backed drive lease (SQLite table, 10 s heartbeat, 30 s TTL, so it holds across processes). A second driver gets `ErrRunBusy` instead of re-dispatching a `running` task, and never overwrites a live snapshot.
- **Crash recovery**: a task persisted as `running` can only come from a dead orchestrator. Plain tasks are re-queued; tasks with a human gate or a `branch` may have side effects already reviewed, so they park as `blocked` until a person re-queues or completes them.
- **Built-in dashboard** (`orch serve`): run/task/gate states, the event stream, and a per-gate human approve button. Approval answers 202 Accepted and the run is driven on the server's lifetime context, so closing the tab never cancels a worker; the approve endpoint only accepts same-origin JSON POSTs.

### Build

Requires Go 1.26+:

```sh
go build ./...
go test ./...
```

No agent is spawned by the test suite: the adapter tests inject a fake runner and replay scripted outcomes.

### Usage

All commands accept `--state sqlite|memory` and `--state-path <path>` (default backend `sqlite`, default path `./orch.state`).

```sh
# Register a fresh DAG (or resume it if the run id is already stored):
orch run examples/ui-demo/run.yaml --state sqlite

# After a person releases a human gate, drive forward without re-reading YAML:
orch resume ui-demo

# Release one parked task by hand:
orch task ui-demo c done

# List stored runs and inspect one run's event tail:
orch list
orch events ui-demo

# Host the dashboard at http://127.0.0.1:8890:
orch serve
```

### Minimal run file

```yaml
run: demo
repo: my.run

tasks:
  - id: a
    agent:
      kind: fake
    prompt_file: SPEC.md
    gates:
      - cmd: exit 0
  - id: c
    needs: [a]
    agent:
      kind: fake
    prompt_file: SPEC.md
    gates:
      - cmd: exit 0
      - human: true            # parks here until a person approves
        human_target: REPORT.md
```

See `examples/` for fixtures including a real OpenCode worker and a two-agent (`dsh` + `opencode`) teardown.

### Layout

```
cmd/orch/         CLI entry point (run / resume / task / list / events / serve)
internal/core/    shared type contract: Run, Task, GateSpec, Event, states
internal/engine/  the run → task → gate state machine and the adapter registry
internal/gate/    command/expect gate evaluator (with a human-gate path)
internal/adapter/ worker adapters: dsh, opencode, fake (+ shared subprocess plumbing)
internal/state/   persistence boundary: in-memory reference store + SQLite store
internal/webui/   embedded dashboard (page.html + JSON API)
examples/         runnable YAML fixtures
docs/reports/     O1/O2/O3 delivery reports
```

### Concurrency and crash recovery

- **Only one process drives a run at a time.** `Tick` takes a per-run mutex and a store-backed drive lease (`run_leases`, renewed every 10 s, 30 s TTL). A second `orch resume` / `orch run` on the same run from another process fails fast with "run is being driven elsewhere"; the dashboard's background driver retries briefly. `orch task ...` takes the same lease for its snapshot write and refuses while a drive is in flight.
- **A crashed driver heals itself.** The lease expires after the TTL without a heartbeat. On the next tick, a task left in `running` is re-queued — unless it has a human gate or a `branch`, in which case it parks as `blocked` (`task_needs_recovery` event) so a person decides with `orch task <run> <task> queued|done`.
- **Dashboard approvals are asynchronous.** `POST /api/runs/{id}/tasks/{task}/approve` with body `{"gate": <index>}` records the approval and answers `202 Accepted` with the run state at acceptance; the run is then driven on the server's lifetime context. Cross-origin requests (403) and non-JSON bodies (415) are rejected so a random website cannot approve gates on localhost.

### Notes / known limitations

- **dsh multi-line prompts on Windows**: dsh's headless worker is reached through the `npx.cmd` batch shim, whose line-oriented parsing truncates a multi-line prompt at the first newline. Keep dsh prompt files on one line (OpenCode, a native `.exe`, has no such limit).
- **dsh working directory**: a task `cwd` starting with `D:` is rejected fail-fast, because dsh's inner sandbox fails its ACL checks on `D:` worktrees.

See `internal/adapter/README.md` for the full adapter contract, budget/kill semantics, and testing policy, and `docs/reports/` for the O1/O2/O3 delivery reports.