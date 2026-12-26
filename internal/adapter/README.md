# internal/adapter

`engine.Adapter` implementations plus the small shared plumbing they need to run
real workers. The engine never names an agent; it resolves one through
`engine.Registry`, which maps `Name()` to the adapter. Adding an adapter means
registering it with the registry — the engine/gate/CLI code stays untouched.

Three adapters ship in this package:

| `Name()`  | Adapter         | Worker command                                                         | Completion criteria                                                        |
|-----------|-----------------|------------------------------------------------------------------------|-----------------------------------------------------------------------------|
| `fake`    | `Fake`          | none (in-process no-op)                                                | immediate success; used to exercise DAGs/gates without an agent            |
| `dsh`     | `DshAdapter`    | `npx -y @deepseek-ai/dsh@0.3.0-rc.4 headless <prompt>`                | exit 0 **and** `REPORT.md` under the task CWD                             |
| `opencode`| `OpencodeAdapter`| `D:\OpenCode\OpenCode.exe run [--model M] --auto <message>`          | exit 0 (OpenCode's `run` owns completion semantics)                       |

## Prompt input

Tasks carry their prompt in `core.Task.PromptFile`. The adapter reads that file
verbatim and hands it to the runner as one argv element; no shell ever
re-splits it. **One platform caveat:** on Windows the dsh command reaches the
worker through the `npx.cmd` batch-shim path (`defaultRun`), and a prompt that
contains newline characters breaks cmd's line-oriented parsing of the shim —
observed in the O3 smoke: multi-line prompts made dsh exit 0 without writing
anything, while the same task with a single-line prompt completed in seconds.
Keep dsh prompt files on one line (OpenCode, a native `.exe`, has no such
limit because it is spawned directly). Tests and tiny embeds may instead set
the adapter's `InlinePrompt` field; a task with neither is a hard error rather
than a silent empty-message run.

## Known limitations (observed in smoke, P1 hardening)

- **dsh + multi-line prompt + Windows `npx.cmd` shim**: a prompt containing
  newlines is delivered as one quoted argv element; `cmd /d /s /c` parsing of
  the batch-shim line then truncates at the first newline, so dsh receives a
  mangled prompt and finishes quickly without producing `REPORT.md`.
  Workaround (used by `examples/smoke/dsh-real.yaml`): keep the prompt file
  single-line. P1: either pass the prompt through a temp file argv for
  batch-shim workers or route dsh through a native shim. The dual-criteria
  check (exit 0 **and** `REPORT.md` present) is what caught this as a failed
  task instead of a silent success.

## DshAdapter (`dsh`)

dsh is a TUI-first CLI; the `headless` subcommand processes one inline prompt
and exits. Completion is judged on two independent criteria:

1. the process exits 0 (a crash, cancel, or plain non-zero exit fails);
2. `REPORT.md` exists as a regular file inside the task's working directory
   (the v1 artifact probe — the constant `reportArtifact` in command.go is where
   any future `--artifact` override would swap it).

Error messages name the failing criterion: `exited N` versus `no REPORT.md`.
The artifact path is reported through `out.Artifact` only after both checks
pass; a missing or directory-typed REPORT.md never becomes an artifact.

Timeout mapping: `t.Budget > 0` means `budget × 30s` (v1 coarse mapping,
`budgetSecondsPerUnit`). A killed worker surfaces as `timed out: budget
N unit(s) → Mds timeout`; a zero budget leaves the parent context untouched.

`task.CWD` must not begin with `D:` (case-insensitive). dsh's inner sandbox
fails its ACL checks on D: worktrees, so mounts there would die mid-task; the
adapter rejects such a task before touching the filesystem. There is no
fallback rewrite of the path.

Model pinning: dsh routes models itself, so `task.Agent.Model` is deliberately
not placed on dsh's argv. When a model is set it is recorded on the event tail
(`worker` log line) so runs remain attributable to the requested model.

## OpencodeAdapter (`opencode`)

OpenCode's `run` subcommand executes one message and returns; a zero exit is
its built-in completion signal, so there is no artifact probe here (in
parallel to ChatGPT CLI style behavior, a late REPORT.md would be redundant).
The command shape is exactly:

```
D:\OpenCode\OpenCode.exe run --model <Model> --auto '<msg>'
```

`--model` is omitted entirely when the task pins an empty model (passing an
empty string would override the gateway's default routing). `--auto` skips
interactive approval prompts. A non-zero exit fails the task with exit code in
the message.

The worker binary is local Windows state, not a command-line constant the
harness should ever hardcode elsewhere; it lives in this file so there is one
place to change it.

## Generated command lines are argv, never shell strings

Nobody shell-quotes prompts. `RunFunc` receives `[]string`; the default runner
spawns the process directly without a shell, so metacharacters in the prompt
(`|`, `&`, `"`, newlines) are passed as literal bytes.

On Windows, `npx` resolves to `npx.cmd`, and `CreateProcess` (which `os/exec`
uses) refuses batch files outright. `defaultRun` catches that specific
"not a valid Win32 application" refusal and retries through
`cmd.exe /d /s /c` with per-argument quoting. The fallback is a compatibility
path, not a security control; deviations (`&`, pipes) stay literal because the
version string gets quoted as one token. Prompts containing literal double
quotes are the one case cmd's parser cannot round-trip — with a `.cmd` shim
the prompt file should avoid `"`, while an `.exe` worker (OpenCode's
distribution) is always safe.

## Budget and kill semantics

On timeout, `exec.CommandContext` kills the direct child. In `defaultRun` a
killed process reports `err != nil` (never a fake `-1` exit code), so the
adapters map it to `timed out` instead of "exited -1". Cancellation before
spawn (`ctx.Err()` set) fails fast with the same error path.

## Testing policy

No test in this package spawns an agent. `fakeRunner` in adapter_test.go
implements `RunFunc` and replays scripted outcomes; bus tests assert exact
argv, return codes, deadlines and artifact delivery. The only subprocesses in
the suite are tiny `cmd.exe /C exit N` or `sh -c exit N` probes of
`defaultRun`, plus the Windows `.cmd` fallback test — none of the agent
binaries are ever touched.

Run:

```
GOCACHE=... go test ./internal/adapter/...
```
