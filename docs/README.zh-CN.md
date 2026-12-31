# 🌿 orch · 简体中文

单二进制任务编排器：把 agent 后端的任务 DAG 驱动到收敛，带验收门禁与内置进度看板。

[English](README.en.md) · [日本語](README.ja.md) · [⬅ 返回主页](../README.md)

---


`orch` 是一个小体量、单二进制的任务编排器，负责把一个 DAG 的 agent 后端任务驱动到收敛（fixed point），带验收门禁和内置进度看板。它是"human-in-the-loop"工作流中的**监督者**半边：它拉起重量级 agent worker（DeepSeek `dsh`、OpenCode 或空跑的 `fake`），用命令/expect 门禁检查其产出，把需要人的任务挂起，等人放行门禁后继续收敛——从 CLI 或看板都行。

设计目标：编排器即监督者——进程退出时它的 worker 也随之退出，所以恢复运行时重新派发中途的任务，而不是让任务永远停在 "running"。

## 特性与徽章

<div align="center">

[![go](https://img.shields.io/badge/Go-1.26%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![sqlite](https://img.shields.io/badge/SQLite-Built--in-6DAFE6?logo=sqlite&logoColor=white)](https://www.sqlite.org/)
[![cgo](https://img.shields.io/badge/CGO-free-Pure%20Go-F05339)](https://golang.org/)
[![binary](https://img.shields.io/badge/Deliverable-Single%20Binary-FF6B13)](https://pkg.go.dev/cmd/go)
[![platform](https://img.shields.io/badge/Platform-Windows/macOS/Linux-24292E)]()
[![license](https://img.shields.io/badge/License-MITNC--1.1-red)](../LICENSE)

</div>

- 🧩 **DAG 编排** — 小 YAML 定义任务依赖（`needs`、预算、门禁），驱动到收敛
- 🔌 **可插拔适配器** — `dsh` / `opencode` / `fake`，引擎从不点名某个 agent
- ✅ **验收门禁** — shell 命令（exit 0）/ `expect` 键值 / `human` 门禁
- 🙋 **人在环** — CLI 或看板按门禁审批，`orch resume` 不重读 YAML 即收敛
- 🗄 **持久状态** — 内嵌 SQLite（默认）或内存；跨进程驱动租约，崩溃自愈
- 📊 **内置看板** — `orch serve`：状态、事件流、人工批准按钮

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