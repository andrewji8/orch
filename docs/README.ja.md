# 🌿 orch · 日本語

単一バイナリのタスク・オーケストレーター：エージェントを裏側で実行するタスクの DAG を定着点まで駆動し、受入ゲートと組み込みの進捗ダッシュボードを備えます。

[简体中文](README.zh-CN.md) · [English](README.en.md) · [⬅ トップへ戻る](../README.md)

---


`orch` は、小さな単一バイナリのタスク・オーケストレーターです。エージェントを裏側で実行するタスクの DAG を fixed point（定着点）まで駆動し、受入ゲートと組み込みの進捗ダッシュボードを備えます。これは human-in-the-loop ワークフローの「監督者」側の半分であり、重量級のエージェント・ワーカー（DeepSeek `dsh`、OpenCode、何もしない `fake`）を起動し、その出力をコマンド／expect ゲートで検証し、人手を必要とするタスクは保留（park）し、人がゲートを解放したら CLI またはダッシュボード経由で再び収束させます。

設計目標：オーケストレーターは監督者であること。プロセスが終了すればそのワーカーも同時に終了するため、再開された実行は中断していたものを再割り当てし、タスクが永遠に "running" になり続けることはありません。

## 特徴とバッジ

<div align="center">

[![go](https://img.shields.io/badge/Go-1.26%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![sqlite](https://img.shields.io/badge/SQLite-Built--in-6DAFE6?logo=sqlite&logoColor=white)](https://www.sqlite.org/)
[![cgo](https://img.shields.io/badge/CGO-free-Pure%20Go-F05339)](https://golang.org/)
[![binary](https://img.shields.io/badge/Deliverable-Single%20Binary-FF6B13)](https://pkg.go.dev/cmd/go)
[![platform](https://img.shields.io/badge/Platform-Windows/macOS/Linux-24292E)]()
[![license](https://img.shields.io/badge/License-MITNC--1.1-red)](../LICENSE)

</div>

- 🧩 **DAG 駆動** — 小さな YAML でタスク依存（`needs`・予算・ゲート）を定義し、定着点まで駆動
- 🔌 **プラグイン可能アダプタ** — `dsh` / `opencode` / `fake`。エンジンはエージェント名を指定しない
- ✅ **受入ゲート** — shell コマンド（exit 0）/ `expect` キー / `human` ゲート
- 🙋 **ヒューマン・イン・ザ・ループ** — CLI またはダッシュボードでゲートごとに承認。`orch resume` は YAML を再読込せず収束
- 🗄 **永続化状態** — 組み込み SQLite（デフォルト）またはインメモリ。プロセス間 drive lease、クラッシュ時自己修復
- 📊 **組み込みダッシュボード** — `orch serve`：状態・イベントストリーム・承認ボタン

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