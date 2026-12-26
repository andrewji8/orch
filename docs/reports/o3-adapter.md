# O3 Adapter REPORT

branch `o3-adapter` · base `48f757c` · date 2026-01-21 (session workspace clock)
scope: `internal/adapter/**` + `examples/smoke/**`; `engine/`, `gate/`, `cmd/` untouched.

---

## 1. What landed

| file | role |
|---|---|
| `internal/adapter/dsh.go` | `DshAdapter` (`Name() == "dsh"`) — `npx -y @deepseek-ai/dsh@0.3.0-rc.4 headless '<prompt>'` + dual-criteria completion |
| `internal/adapter/opencode.go` | `OpencodeAdapter` (`Name() == "opencode"`) — `D:\OpenCode\OpenCode.exe run [--model M] --auto '<msg>'`; exit 0 = complete |
| `internal/adapter/command.go` | shared `RunFunc` injection seam, scaffolded subprocess runner, budget→timeout mapping, prompt resolution, artifact helpers |
| `internal/adapter/shim_windows.go` / `shim_other.go` | platform split for the `.cmd` (npx) wrapper path |
| `internal/adapter/*_test.go` | hermetic suite (3 files: adapter/workers/run) — all worker runs injected, no agent spawned |
| `internal/adapter/README.md` | completion criteria, D:/C: limit, model pin days |
| `examples/smoke/real.yaml` + `prompts/hello.txt` | real-opencode smoke task (writes `hello.txt` containing `orch smoke ok`; gate checks both file existence and exact line) |

The `engine.Adapter` contract matches untouched: `Name() string;
Execute(ctx, *core.Task, engine.Stream) error`. Adapters are registered via
`engine.NewRegistry` — the CLI keeps its P0 fake registration, so no engine
code was modified.

Shared contract `RunFunc func(ctx, cmd []string, dir string) (exit int, err error)`:

- commands are argv-only, never shell-formed; prompts pass through as single
  preserved elements (newlines/quotes survive);
- natural non-zero exit → `(n, nil)`; spawn failure or kill-by-context →
  `(-1, err)`; adapters therefore never mistake a killed process for a
  legitimate exit code;
- `nil` `Run` ⇒ real spawn; tests inject fakes (`fakeRunner` in
  `adapter_test.go`).

## 2. Completeness criteria (deterministic)

**dsh — dual criteria.** `Execute` fails unless (a) exit code 0 **and**
(b) `REPORT.md` exists as a regular file (not a directory) under
`task.CWD`. Error messages name the failing side(s):
`dsh exited 3 and REPORT.md was not produced (both criteria failed)`,
`dsh exited 0 but REPORT.md was not produced in <cwd> (criteria: exit 0 AND
REPORT.md)`, `dsh exited 7; REPORT.md exists but the exit-code criterion
failed`. Only on the full pass is the path emitted via `out.Artifact`; a
pre-existing artifact is never reported on failure. The report name is the
`reportArtifact` constant ("REPORT.md", v1 fixed — ready for a future
`--artifact` flag without API change). Artifacts from previous attempts are
not deleted.

**opencode — exit 0 only.** `run` is single-shot with its own completion
semantics; a late REPORT would be redundant, matching the SPEC's "no probe"
design. Non-zero exit → `opencode exited with code N (no completion marker)`.
`--model` is omitted entirely for an empty model (empty string would
override the gateway's default routing); `--auto` always present. A failed
spawn (EPERM/ENOENT/timeout-before-start) surfaces as flush/wrapper error, not
as a fabricated exit code.

**Fake (comparison).** `Fake.Execute` returns success with no process; its
criteria are "no-op success", used solely for DAG/gate replay.

**No-D-rag detection (dsh only).** `task.CWD` beginning with `D:` (case-folded)
returns immediately with: *"dsh: task CWD … on D:, whose inner sandbox fails
ACL checks … run it under C:"* — never spawns, never silently rewrites the
path. This is the in-code version of the SPEC constraint; OpenCode is
deliberately not restricted (its worker has no such sandbox). Detection runs
before prompt reading, so a D: CWD with a missing prompt reports the
workspace error, not the prompt error (covered by test).

**Budget.** `Budget > 0 → duration = budget × 30s` (`budgetSecondsPerUnit`),
applied as one `context.WithTimeout`-based deadline passed to the runner.
Canceled/timed-out contexts produce a distinct error; `Budget == 0` leaves the
parent context untouched (verified by a deadline check in the test).

## 3. Real-run attempt (OpenCode + magpie gateway)

Order of operations and results, all with the real binary:

1. `127.0.0.1:3425` was already listening (port probe `True`). No start of
   `D:\magpie-windows-amd64.exe` was needed; no retry-delay scenario arose.
2. First harness run: `task fail — read prompt_file prompts/…: The system
   cannot find the path specified`. Cause: `prompt_file` resolves relative to the
   *process* CWD (repo root), not the YAML's directory. Fixed in the fixture
   (`examples/smoke/prompts/hello.txt`); no adapter bug.
3. Second run: `opencode exited with code 1`. Direct reproduction of the same
   command (stdout/stderr captured — the adapter's default runner reports only
   exit code by design) revealed:
   `PlatformError: PermissionDenied: FileSystem.open (C:\Users\chen\.local\share\opencode\log\opencode.log)`.
   The ACL of that leftover data dir blocks the OpenCode logger. (Local
   machine setup issue, not gateway/model.)
   Workaround for diagnosis: redirect `XDG_DATA_HOME`/`XDG_CONFIG_HOME` to a
   writable workspace path.
4. With XDG redirected, the error changed to:
   `Unknown: ChildProcess.spawn (D:\OpenCode\OpenCode.exe serve --stdio --port 0)`.
   The same `serve` invocation launched directly from a shell works (prints
   `{"url":"http://127.0.0.1:11044"}`), so `run`'s internal self-spawn is
   broken in this environment — the Bun runtime's `child_process.spawn` of the
   same executable fails with this launcher/host wrapper; no gateway request
   is ever made (verified by code path: spawn error precedes HTTP).
5. Cross-check without `run`: attaching `run --server http://127.0.0.1:11044`
   to an externally started server failed with `ECONNREFUSED` because the
   server's stdio stdin was a closed pipe → it exited; consistent with
   observation 4 (self-spawn cannot hold the child's stdio in this sandbox).

**Conclusion:** the real adapter path was exercised end-to-end through engine
(gates, event tail, failure state): `task_spawn` → `task_fail` with the
spawned process's exit code surfaced unchanged. The blocker is local
environment plumbing around OpenCode's daemon bootstrap (child spawn + log
ACL), not the adapter logic or gateway availability; whether `11044`-style
`--server` attach can be made to listen from a spawnable parent is an
OpenCode-side question. Zero inference was billed: the failure occurs before
any request (the documented `serve` spawn fails before HTTP).

Also observed: the task CWD (`testwork/o3`) must exist before the run — the gate runs in that
directory and the adapter does not create directories (correct separation: the engine's only
filesystem contract here is the path it promised).

## 4. PTY vs pipe — judgment

Implemented with **plain pipes and an optional null-equivalent stdin**, no PTY:

- Both workers, as invoked (`dsh headless '<prompt>'`, `opencode run …`), are
  single-shot batch commands; the process termination (release status + artifact)
  is the contract. A PTY would require a `creack/pty` dependency and a new exit
  signal channel (`Slave` close), and what it would add — streaming incremental
  tokens to a live viewer — is not part of gating.
- dsh is TUI-first, so the risk is real: `headless` is a distinct subcommand
  (suptx: does the TUI get bootstrapped even in headless mode?). If it required
  a TTY, we would observe a hang, not a wrong exit code — an unbounded hang is
  what the budget timeout exists for. The Practical answer: piped output is
  sufficient for success/fail plus `REPORT.md`; if a future run hangs until
  budget expiry, the fix is a PTY adapter variant (spawn `script -qec` PC or a
  `pty.Start`), not marking this adapter broken.
- Side benefit: no PTY = no stdout/PTY re-encoding bugs; journal output can be
  captured verbatim without escape-sequence stripping.

Recommendation (P1): log the first N of stdout/stderr through the engine stream
(`out.Logf`) so production failures (like above, where only "code 1" surfaces)
are diagnosable from the event tail; a PTY remains unnecessary until an
interactive mode is explicitly requested.

## 5. Verification trail

- `go build ./...` → clean.
- `go test ./internal/adapter/...` → `ok` (all suite: fast, no network, no
  agents). Unit names: DshCommandAndReportDelivery, DshPromptSources,
  DshModelNotOnCommandLine, DshRejectsDriveD, DshMissingReport,
  DshReportIsDirectory, DshNonZeroExit, DshBudgetDeadline,
  DshCanceledByParent, DshBudgetZeroMeansNoDeadline,
  OpencodeCommandShape, OpencodeCompletion, OpencodeBudgetDeadline,
  DefaultRunExitCode, DefaultRunMissingBinary, DefaultRunCancelBeforeStart,
  BatchShimFallback.
- Real subprocess plumbing (`defaultRun`) is covered separately by harmless
  `cmd.exe /C exit N` / `sh -c exit N`, missing-binary, and pre-cancel probes;
  the Windows `.cmd` shim fallback test writes its own minimal `.cmd` and
  asserts quoting of spaced argv (no agent binaries involved).
- Env workaround note: this sandbox also blocks the Go build cache under
`%LOCALAPPDATA%`; runs used `GOCACHE`/`GOTMPDIR` inside the workspace.
- Deliberate non-action: `go test ./...` outside `internal/adapter` trips a
  pre-existing `go vet` diagnostic in `cmd/orch/main.go` (`Fprintln` redundant
  newline at line 26); unrelated to this change, and `cmd/` is out of scope.
- Commit attempt: the repository is a linked worktree whose `.git` metadata lives on
  `D:\aigo\orch` (outside the workspace). The sandbox allows reads there but *not* writes,
  so `git index.lock` creation and object insertion fail (`Permission denied` creating
  `D:/aigo/orch/.git/worktrees/orcho3/index.lock`, then `insufficient permission for adding
  an object to D:/aigo/orch/.git/objects`); the reported escalation path is unavailable
  ("no approval channel"), so no retry outside policy could succeed. The intended command
  remains fully specified for a run outside the sandbox:

  ```
  git add internal/adapter examples/smoke
  git commit -m "feat(adapter): dsh + opencode adapters with dual-criteria completion"
  ```

  The working tree is on `o3-adapter`; no index/commit side effects were left behind
  (the temporary `GIT_INDEX_FILE` experiment was removed; `SPEC.md` and the pre-existing
  untracked `orch.exe` are untouched).
