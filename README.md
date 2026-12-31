<div align="center">

# 🌿 orch

**单二进制任务编排器 · Task Orchestrator · タスク・オーケストレーター**

<br>

**简体中文** · [English](#english) · [日本語](#日本語)

<br>

[![go](https://img.shields.io/badge/Go-1.26%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![sqlite](https://img.shields.io/badge/SQLite-Built--in-6DAFE6?logo=sqlite&logoColor=white)](https://www.sqlite.org/)
[![cgo](https://img.shields.io/badge/CGO-free-Pure%20Go-F05339)](https://golang.org/)
[![binary](https://img.shields.io/badge/Deliverable-Single%20Binary-FF6B13)](https://pkg.go.dev/cmd/go)
[![platform](https://img.shields.io/badge/Platform-Windows/macOS/Linux-24292E)]()
[![license](https://img.shields.io/badge/License-MITNC--1.1-red)](LICENSE)

</div>

---

## 简体中文

`orch` 是一个小体量、单二进制的任务编排器，负责把一个 DAG 的 agent 后端任务驱动到收敛（fixed point），带验收门禁和内置进度看板。它是"human-in-the-loop"工作流中的**监督者**半边：它拉起重量级 agent worker（DeepSeek `dsh`、OpenCode 或空跑的 `fake`），用命令/expect 门禁检查其产出，把需要人的任务挂起，等人放行门禁后继续收敛——从 CLI 或看板都行。

设计目标：编排器即监督者——进程退出时它的 worker 也随之退出，所以恢复运行时重新派发中途的任务，而不是让任务永远停在 "running"。

### 特性

- **DAG 运行**：由一份小 YAML 文件定义（任务、`needs`、工作目录、agent、预算、门禁）。
- **可插拔 worker 适配器**：`dsh`、`opencode`、`fake`，通过注册表解析，引擎从不点名某个 agent。
- **验收门禁**：跑一条 shell 命令（exit 0 即通过），可选再检查 `expect` 键值对；`human` 门禁把任务挂起等人。
- **人在环**：`orch task <run> <task> done`（或看板上的批准按钮）放行挂起门禁；`orch resume` 不重读 YAML 即驱动到收敛。审批按每个 human 门禁记录，同一任务有多个 human 门禁就要逐个放行。
- **持久状态**：内嵌 SQLite（默认）或内存存储。
- **单次运行单驱动者**：tick 按运行串行化——进程内互斥 + 存储层驱动租约（SQLite 表，10s 心跳 / 30s TTL，跨进程有效）。第二个驱动者拿到 `ErrRunBusy`，不会重派 running 任务、不会覆盖活动快照。
- **崩溃恢复**：持久化为 `running` 的任务只可能来自已死的编排器。普通任务重新排队；带 human 门禁或 `branch` 的任务可能已产生副作用，因此挂起为 `blocked`，由人重新排队或完成。
- **内置看板**（`orch serve`）：运行/任务/门禁状态、事件流、按门禁的人工批准按钮。审批返回 202 Accepted，驱动在服务端生命周期上进行，关标签页不会取消 worker；审批端点只接受同源 JSON POST。

### 构建

需要 Go 1.26+：

```sh
go build ./...
go test ./...
```

测试套件不拉起任何 agent：适配器测试注入 fake runner 并回放脚本化结果。

### 使用

所有命令支持 `--state sqlite|memory` 与 `--state-path <path>`（默认 sqlite，默认路径 `./orch.state`）。

```sh
# 注册一个新 DAG（若运行 id 已存在则恢复）并驱动到收敛：
orch run examples/ui-demo/run.yaml --state sqlite

# 人放行门禁后，不重读 YAML 继续驱动：
orch resume ui-demo

# 手工放行一个挂起的任务：
orch task ui-demo c done

# 列出已存运行，查看事件尾部：
orch list
orch events ui-demo

# 在 http://127.0.0.1:8890 提供看板：
orch serve
```

### 最小运行文件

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
      - human: true            # 挂起，直到人批准
        human_target: REPORT.md
```

`examples/` 里有更多样例，包括真实 OpenCode worker 与 `dsh` + `opencode` 双 agent 拆解。

### 目录结构

```
cmd/orch/         CLI 入口（run / resume / task / list / events / serve）
internal/core/    共享类型契约：Run、Task、GateSpec、Event、状态
internal/engine/  运行→任务→门禁 状态机与适配器注册表
internal/gate/    命令/expect 门禁求值器（含 human 门禁路径）
internal/adapter/ worker 适配器：dsh、opencode、fake（+共享子进程管道）
internal/state/   持久化边界：内存参考实现 + SQLite 实现
internal/webui/   内嵌看板（page.html + JSON API）
examples/         可运行的 YAML 样例
docs/reports/     O1/O2/O3 交付报告
```

### 并发与崩溃恢复

- **同一时刻只有一个进程驱动一次运行**。`Tick` 取 per-run 互斥锁和存储层驱动租约（`run_leases`，每 10s 续租，30s TTL）。另一个进程对同一运行执行 `orch resume` / `orch run` 会快速失败（"run is being driven elsewhere"）；看板的后台驱动会短暂重试。`orch task ...` 写快照前取同一把租约，驱动进行中则拒绝。
- **崩溃的驱动者自愈**。租约无心跳会在 TTL 后过期。下一次 tick 时，残留的 `running` 任务被重新排队——除非它带 human 门禁或 `branch`，此时挂起为 `blocked`（`task_needs_recovery` 事件），由人用 `orch task <run> <task> queued|done` 决定。
- **看板审批是异步的**。`POST /api/runs/{id}/tasks/{task}/approve` 提交 `{"gate": <index>}`，记录审批并返回 202 + 当时运行状态；随后在服务端生命周期上后台驱动。跨域请求（403）和非 JSON 请求体（415）被拒绝，防止随机网页在 localhost 上审批门禁。

### 已知限制

- **Windows 下 dsh 多行提示词**：dsh 的 headless worker 经由 `npx.cmd` 批处理 shim 调用，按行解析会把多行提示词截断在第一个换行。dsh 提示词文件保持单行（OpenCode 是原生 `.exe`，无此限制）。
- **dsh 工作目录**：以 `D:` 开头的任务 `cwd` 会被快速失败拒绝，因为 dsh 内部沙箱在 `D:` 工作树上 ACL 检查失败。

完整适配器契约、预算/kill 语义与测试策略见 `internal/adapter/README.md`，交付报告见 `docs/reports/`。

## English

`orch` is a small, single-binary task orchestrator that drives a DAG of agent-backed tasks to a fixed point, with acceptance gates and a built-in progress dashboard. It is the *supervisor* half of a human-in-the-loop workflow: it spawns heavyweight agent workers (DeepSeek `dsh`, OpenCode, or a no-op `fake`), checks their output against command/expect gates, parks any task that needs a human, and converges once a person releases the gate — from the CLI or the dashboard.

Design goal: the orchestrator is the supervisor. When the process goes away, its workers go with it, so a resumed run re-dispatches anything that was mid-flight rather than showing a task "running" forever.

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

## 日本語

`orch` は、小さな単一バイナリのタスク・オーケストレーターです。エージェントを裏側で実行するタスクの DAG を fixed point（定着点）まで駆動し、受入ゲートと組み込みの進捗ダッシュボードを備えます。これは human-in-the-loop ワークフローの「監督者」側の半分であり、重量級のエージェント・ワーカー（DeepSeek `dsh`、OpenCode、何もしない `fake`）を起動し、その出力をコマンド／expect ゲートで検証し、人手を必要とするタスクは保留（park）し、人がゲートを解放したら CLI またはダッシュボード経由で再び収束させます。

設計目標：オーケストレーターは監督者であること。プロセスが終了すればそのワーカーも同時に終了するため、再開された実行は中断していたものを再割り当てし、タスクが永遠に "running" になり続けることはありません。

### 特徴

- **DAG 実行**：小さな YAML ファイルで定義（タスク、`needs`、作業ディレクトリ、エージェント、予算、ゲート）。
- **プラグイン可能なワーカー・アダプタ** — `dsh`、`opencode`、`fake` — レジストリ経由で解決するため、エンジンがエージェント名を直接指定することはありません。
- **受入ゲート**：shell コマンドを実行（exit 0 = 合格）し、任意で `expect` キー／値ペアを検証。`human` ゲートはタスクを人待ちで停止します。
- **ヒューマン・イン・ザ・ループ**：`orch task <run> <task> done`（またはダッシュボードの承認ボタン）で保留ゲートを解放。`orch resume` は YAML を再読込せずに実行を収束まで駆動します。承認は human ゲートごと記録されるため、複数ある場合はそれぞれ解放が必要です。
- **永続化状態**：組み込み SQLite ストア（デフォルト）またはインメモリ・ストア。
- **1 実行あたり 1 駆動者**：tick は実行ごとに直列化。プロセス内 Mutex と、ストア backed の drive lease（SQLite テーブル、10 秒ハートビート、30 秒 TTL。プロセスをまたいで有効）により、2 番目の駆動者は `running` タスクの再割り当てやアクティブなスナップショットの上書きを行わず `ErrRunBusy` を受け取ります。
- **クラッシュ復旧**：`running` として永続化されたタスクは、必ず死んだオーケストレーターからきたものです。通常のタスクは再キューイング。human ゲートや `branch` を持つタスクは副作用が既にレビュー済みの可能性があるため `blocked` で停止し、人が再キューイングまたは完了させる必要があります。
- **組み込みダッシュボード**（`orch serve`）：実行／タスク／ゲートの状態、イベントストリーム、ゲートごとの人手承認ボタン。承認は 202 Accepted を返し、駆動はサーバの lifetime context 上で行われるため、タブを閉じてもワーカーは中断されません。承認エンドポイントでは同じオリジンの JSON POST のみを受付けます。

### ビルド

Go 1.26 以上が必要です：

```sh
go build ./...
go test ./...
```

テストスイートはエージェントを起動しません。アダプタのテストは fake runner を注入し、スクリプト化された結果を再生します。

### 使い方

全コマンドが `--state sqlite|memory` と `--state-path <path>` を受け付けます（デフォルトは sqlite、既定パスは `./orch.state`）。

```sh
# 新しい DAG を登録（実行 id が既にある場合は再開）して定着点まで駆動：
orch run examples/ui-demo/run.yaml --state sqlite

# 人が human ゲートを解放した後、YAML を再読込せずに進める：
orch resume ui-demo

# 保留タスクを手作業で解放：
orch task ui-demo c done

# 保存済み実行の表示とイベント尾部の確認：
orch list
orch events ui-demo

# ダッシュボードを http://127.0.0.1:8890 で公開：
orch serve
```

### 最小実行ファイル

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
      - human: true            # ここまで保留。人が承認するまで
        human_target: REPORT.md
```

`examples/` には、本物の OpenCode ワーカーや 2 エージェント（`dsh` + `opencode`）の teardown などのサンプルがあります。

### 構成

```
cmd/orch/         CLI エントリポイント（run / resume / task / list / events / serve）
internal/core/    共有型の契約：Run, Task, GateSpec, Event, 状態
internal/engine/  実行 → タスク → ゲートの状態機械とアダプタ・レジストリ
internal/gate/    コマンド／expect ゲート評価器（human ゲート経路を含む）
internal/adapter/ ワーカー・アダプタ：dsh, opencode, fake（＋共有サブプロセス基盤）
internal/state/   永続化境界：インメモリ参照実装 ＋ SQLite 実装
internal/webui/   組み込みダッシュボード（page.html ＋ JSON API）
examples/         実行可能な YAML サンプル
docs/reports/     O1/O2/O3 納品レポート
```

### 並行性とクラッシュ復旧

- **同一時点で 1 プロセスが実行を駆動します**。`Tick` は実行ごとの Mutex とストア backed の drive lease（`run_leases`、10 秒ごとの更新、30 秒 TTL）を保持します。別プロセスが同じ実行に対して `orch resume` / `orch run` を実行すると、即座に "run is being driven elsewhere" で失敗します。ダッシュボードの background driver は短時間再試行します。`orch task ...` もスナップショット書き込みで同じ lease を取得し、駆動中の場合は拒否します。
- **クラッシュした駆動者は自己修復します**。lease はハートビートが途切れると TTL で失効します。次の tick で `running` に残ったタスクは再キューイングされます — ただし human ゲートや `branch` を持つ場合は `blocked`（`task_needs_recovery` イベント）で停止し、人が `orch task <run> <task> queued|done` で判断します。
- **ダッシュボードの承認は非同期です**。`POST /api/runs/{id}/tasks/{task}/approve`（body `{"gate": <index>}`）は承認を記録し、受理時の実行状態を付けて `202 Accepted` を返します。以降はサーバの lifetime context 上で background 駆動します。クロスオリジンリクエスト（403）と非 JSON body（415）は拒否され、何のサイトも localhost でゲートを承認できないようになっています。

### 既知の制約

- **Windows での dsh 複数行プロンプト**：dsh の headless ワーカーは `npx.cmd` バッチ シム経由で到達するため、行指向の解析が複数行プロンプトを最初の改行で切断します。dsh のプロンプトファイルは 1 行にしてください（OpenCode はネイティブ `.exe` でこの制限はありません）。
- **dsh の作業ディレクトリ**：`D:` で始まるタスク `cwd` は fail-fast で拒否されます。dsh の内側サンドボックスが `D:` ワークツリーの ACL チェックに失敗するためです。

アダプタの完全な契約、budget/kill セマンティクス、テスト方針は `internal/adapter/README.md`、納品レポートは `docs/reports/` をご覧ください。

