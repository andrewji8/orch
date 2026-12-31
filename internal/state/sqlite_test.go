package state

import (
	"context"
	"database/sql"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"orch/internal/core"
)

// openTestStore opens a fresh store and guarantees its database handle is
// released before the test's temporary directory is removed.
func openTestStore(t *testing.T, path string) (Store, *sqliteStore) {
	t.Helper()
	st, err := NewSQLiteAt(path)
	if err != nil {
		t.Fatalf("NewSQLiteAt(%q): %v", path, err)
	}
	cs, ok := st.(*sqliteStore)
	if !ok {
		t.Fatalf("NewSQLiteAt returned %T, want *sqliteStore", st)
	}
	t.Cleanup(func() { _ = cs.db.Close() })
	return st, cs
}

func TestSQLiteRoundTrip(t *testing.T) {
	ctx := context.Background()
	st, cs := openTestStore(t, filepath.Join(t.TempDir(), "runs.db"))

	want := &core.Run{
		ID:        "run-42",
		Repo:      "orch",
		State:     core.RunRunning,
		CreatedAt: "2026-01-02T03:04:05+09:00",
		Tasks: []core.Task{
			{
				ID:         "a",
				Needs:      []string{"b"},
				Branch:     "feat/a",
				CWD:        "/work/a",
				Agent:      core.AgentSpec{Kind: "dsh", Model: "m1", Args: []string{"--flag"}},
				PromptFile: "a.md",
				Budget:     5,
				Gates: []core.GateSpec{{
					Cmd:         "go test ./...",
					Expect:      map[string]string{"ssim": ">0.99"},
					Human:       true,
					HumanTarget: "out/a.png",
					MaxRetries:  3,
				}},
				State:     core.TaskDone,
				Attempts:  2,
				Artifacts: []string{"out/a.png", "out/log.txt"},
			},
			{ID: "b", State: core.TaskQueued},
		},
	}
	if err := st.SaveRun(ctx, want); err != nil {
		t.Fatalf("SaveRun: %v", err)
	}

	got, err := st.LoadRun(ctx, want.ID)
	if err != nil {
		t.Fatalf("LoadRun: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("round-trip mismatch:\n got: %#v\nwant: %#v", got, want)
	}

	// A load must be a copy: mutating it must not leak into the stored snapshot.
	got.Tasks[0].State = core.TaskFailed
	got.Tasks[0].Artifacts = append(got.Tasks[0].Artifacts, "mutated")
	again, err := st.LoadRun(ctx, want.ID)
	if err != nil {
		t.Fatalf("second LoadRun: %v", err)
	}
	if !reflect.DeepEqual(again, want) {
		t.Fatalf("mutated snapshot leaked to storage:\n got: %#v\nwant: %#v", again, want)
	}

	// The parallel tasks table carries the same state/artifacts/attempts.
	var taskState, artifacts string
	var attempts int
	if err := cs.db.QueryRowContext(ctx,
		`SELECT state, artifacts, attempts FROM tasks WHERE run_id = ? AND id = ?`,
		want.ID, "a").Scan(&taskState, &artifacts, &attempts); err != nil {
		t.Fatalf("query tasks table: %v", err)
	}
	if taskState != string(core.TaskDone) || attempts != 2 || artifacts != `["out/a.png","out/log.txt"]` {
		t.Fatalf("tasks table row mismatch: state=%q artifacts=%q attempts=%d", taskState, artifacts, attempts)
	}

	if _, err := st.LoadRun(ctx, "does-not-exist"); err == nil {
		t.Fatal("LoadRun of a missing run returned nil error")
	}

	mem, _ := openTestStore(t, ":memory:")
	if err := mem.SaveRun(ctx, &core.Run{
		ID:    "mem-run",
		State: core.RunCreated,
		Tasks: []core.Task{{ID: "m1", State: core.TaskRunning, Artifacts: []string{"out/m1.bin"}}},
	}); err != nil {
		t.Fatalf("memory SaveRun: %v", err)
	}
	memRun, err := mem.LoadRun(ctx, "mem-run")
	if err != nil {
		t.Fatalf("memory LoadRun: %v", err)
	}
	if memRun.ID != "mem-run" || len(memRun.Tasks) != 1 || memRun.Tasks[0].State != core.TaskRunning {
		t.Fatalf("memory round trip mismatch: %#v", memRun)
	}
	if memRun.CreatedAt == "" {
		t.Fatal("SaveRun did not assign CreatedAt to an empty value")
	}
}

func TestSQLiteEventsSince(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t, ":memory:")

	first := &core.Event{RunID: "run-1", Kind: "task_spawn", TaskID: "t1", Message: "adapter=fake"}
	second := &core.Event{RunID: "run-1", Kind: "worker_done", TaskID: "t1", Message: "attempts=1"}
	third := &core.Event{RunID: "run-1", Kind: "gate_pass", Message: "ok"}
	seq1, err := st.AppendEvent(ctx, first)
	if err != nil {
		t.Fatalf("append first: %v", err)
	}
	seq2, err := st.AppendEvent(ctx, second)
	if err != nil {
		t.Fatalf("append second: %v", err)
	}
	seq3, err := st.AppendEvent(ctx, third)
	if err != nil {
		t.Fatalf("append third: %v", err)
	}
	if seq1 <= 0 || seq2 <= seq1 || seq3 <= seq2 {
		t.Fatalf("sequences not strictly increasing: %d, %d, %d", seq1, seq2, seq3)
	}
	if first.Seq != seq1 || second.Seq != seq2 || third.Seq != seq3 {
		t.Fatalf("AppendEvent did not stamp Seq: %d/%d, %d/%d, %d/%d",
			first.Seq, seq1, second.Seq, seq2, third.Seq, seq3)
	}
	if first.TS == "" {
		t.Fatal("AppendEvent did not assign a timestamp")
	}

	all, err := st.EventsSince(ctx, "run-1", 0)
	if err != nil {
		t.Fatalf("EventsSince(0): %v", err)
	}
	if len(all) != 3 {
		t.Fatalf("EventsSince(0) returned %d events, want 3", len(all))
	}
	for i, e := range all {
		if e.Seq != seq1+int64(i) {
			t.Fatalf("event %d has seq %d, want %d", i, e.Seq, seq1+int64(i))
		}
	}
	if all[0].Kind != "task_spawn" || all[0].TaskID != "t1" || all[0].Message != "adapter=fake" {
		t.Fatalf("first event fields mismatch: %#v", all[0])
	}
	if all[2].TaskID != "" {
		t.Fatalf("event without task should have an empty TaskID, got %q", all[2].TaskID)
	}

	tail, err := st.EventsSince(ctx, "run-1", seq1)
	if err != nil {
		t.Fatalf("EventsSince(mid): %v", err)
	}
	if len(tail) != 2 || tail[0].Seq != seq2 || tail[1].Seq != seq3 {
		t.Fatalf("EventsSince(mid) mismatch: %#v", tail)
	}

	none, err := st.EventsSince(ctx, "run-1", seq3)
	if err != nil {
		t.Fatalf("EventsSince(end): %v", err)
	}
	if len(none) != 0 {
		t.Fatalf("EventsSince(end) returned %d events, want 0", len(none))
	}

	// Events are scoped per run.
	otherRun := &core.Event{RunID: "run-2", Kind: "noop", Message: "other"}
	if _, err := st.AppendEvent(ctx, otherRun); err != nil {
		t.Fatalf("append other run: %v", err)
	}
	scoped, err := st.EventsSince(ctx, "run-1", 0)
	if err != nil {
		t.Fatalf("EventsSince scoped: %v", err)
	}
	if len(scoped) != 3 {
		t.Fatalf("other run leaked into run-1 tail: %d events", len(scoped))
	}
}

func TestSQLiteListRuns(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t, filepath.Join(t.TempDir(), "runs.db"))

	seed := []struct {
		id        string
		createdAt string
	}{
		{"old", "2026-01-01T00:00:00+09:00"},
		{"middle", "2026-01-02T00:00:00+09:00"},
		{"new", "2026-01-03T00:00:00+09:00"},
	}
	for _, s := range seed {
		run := &core.Run{ID: s.id, State: core.RunCreated, CreatedAt: s.createdAt,
			Tasks: []core.Task{{ID: "t-" + s.id, State: core.TaskQueued}}}
		if err := st.SaveRun(ctx, run); err != nil {
			t.Fatalf("SaveRun %q: %v", s.id, err)
		}
	}

	runs, err := st.ListRuns(ctx)
	if err != nil {
		t.Fatalf("ListRuns: %v", err)
	}
	want := []string{"new", "middle", "old"}
	if !reflect.DeepEqual(runs, want) {
		t.Fatalf("ListRuns = %v, want %v (newest first)", runs, want)
	}

	// An upsert keeps one row per run and refreshes its payload.
	updated := &core.Run{ID: "new", State: core.RunDone, CreatedAt: "2026-01-03T00:00:00+09:00",
		Tasks: []core.Task{{ID: "t-new", State: core.TaskDone, Attempts: 1}}}
	if err := st.SaveRun(ctx, updated); err != nil {
		t.Fatalf("re-SaveRun: %v", err)
	}
	runs, err = st.ListRuns(ctx)
	if err != nil {
		t.Fatalf("ListRuns after upsert: %v", err)
	}
	if !reflect.DeepEqual(runs, want) {
		t.Fatalf("ListRuns after upsert = %v, want %v", runs, want)
	}
	got, err := st.LoadRun(ctx, "new")
	if err != nil {
		t.Fatalf("LoadRun after upsert: %v", err)
	}
	if got.State != core.RunDone || got.Tasks[0].State != core.TaskDone || got.Tasks[0].Attempts != 1 {
		t.Fatalf("upsert payload not refreshed: %#v", got)
	}
}

func TestSQLiteApprovals(t *testing.T) {
	ctx := context.Background()
	st, cs := openTestStore(t, filepath.Join(t.TempDir(), "approvals.db"))

	run := &core.Run{
		ID:    "run-9",
		State: core.RunGated,
		Tasks: []core.Task{{ID: "t-gate", State: core.TaskGatePending, Artifacts: []string{"out/a.png"}}},
	}
	if err := st.SaveRun(ctx, run); err != nil {
		t.Fatalf("SaveRun: %v", err)
	}

	approved, err := st.IsApproved(ctx, run.ID, "t-gate", 0)
	if err != nil || approved {
		t.Fatalf("IsApproved before approval = (%v, %v), want (false, nil)", approved, err)
	}

	// A fake approval written straight into the table (the shape O2's
	// task-done flow leaves behind) must be visible to IsApproved; the gate
	// index column defaults to 0.
	if _, err := cs.db.ExecContext(ctx,
		`INSERT INTO approvals (run_id, task_id, created_at) VALUES (?, ?, ?)`,
		run.ID, "t-manual", "2026-01-04T05:06:07+09:00"); err != nil {
		t.Fatalf("insert approval row: %v", err)
	}
	approved, err = st.IsApproved(ctx, run.ID, "t-manual", 0)
	if err != nil || !approved {
		t.Fatalf("IsApproved after direct insert = (%v, %v), want (true, nil)", approved, err)
	}

	// MarkApproved is idempotent: repeated calls keep a single release row.
	if err := st.MarkApproved(ctx, run.ID, "t-gate", 0); err != nil {
		t.Fatalf("MarkApproved: %v", err)
	}
	if err := st.MarkApproved(ctx, run.ID, "t-gate", 0); err != nil {
		t.Fatalf("MarkApproved again: %v", err)
	}
	approved, err = st.IsApproved(ctx, run.ID, "t-gate", 0)
	if err != nil || !approved {
		t.Fatalf("IsApproved after MarkApproved = (%v, %v), want (true, nil)", approved, err)
	}
	// Approvals are per gate: releasing gate 0 must not release gate 1 of the
	// same task.
	if approved, err := st.IsApproved(ctx, run.ID, "t-gate", 1); err != nil || approved {
		t.Fatalf("IsApproved gate 1 before approval = (%v, %v), want (false, nil)", approved, err)
	}
	if err := st.MarkApproved(ctx, run.ID, "t-gate", 1); err != nil {
		t.Fatalf("MarkApproved gate 1: %v", err)
	}
	if approved, err := st.IsApproved(ctx, run.ID, "t-gate", 1); err != nil || !approved {
		t.Fatalf("IsApproved gate 1 after MarkApproved = (%v, %v), want (true, nil)", approved, err)
	}
	var count int
	if err := cs.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM approvals WHERE run_id = ? AND task_id = ?`, run.ID, "t-gate").Scan(&count); err != nil {
		t.Fatalf("count approvals: %v", err)
	}
	if count != 2 {
		t.Fatalf("approval rows for task-gate = %d, want 2 (one per gate index)", count)
	}

	// Approvals are an audit trail, not part of the run snapshot: LoadRun must
	// not merge or fail because of them.
	got, err := st.LoadRun(ctx, run.ID)
	if err != nil {
		t.Fatalf("LoadRun with approvals: %v", err)
	}
	if !reflect.DeepEqual(got, run) {
		t.Fatalf("approvals altered the run snapshot:\n got: %#v\nwant: %#v", got, run)
	}
	approved, err = st.IsApproved(ctx, run.ID, "missing-task", 0)
	if err != nil || approved {
		t.Fatalf("IsApproved unknown task = (%v, %v), want (false, nil)", approved, err)
	}
}

// TestSQLiteMigratesLegacyApprovals: a database created before approvals were
// keyed by gate index (primary key run_id+task_id) is rebuilt on open, keeps
// its existing rows as gate-0 approvals, and can then store further gates.
func TestSQLiteMigratesLegacyApprovals(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "legacy.db")

	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open raw sqlite: %v", err)
	}
	for _, stmt := range []string{
		`CREATE TABLE approvals (
			run_id TEXT NOT NULL,
			task_id TEXT NOT NULL,
			created_at TEXT NOT NULL,
			PRIMARY KEY (run_id, task_id)
		)`,
		`INSERT INTO approvals (run_id, task_id, created_at) VALUES ('old-run', 'old-task', '2026-01-01T00:00:00Z')`,
	} {
		if _, err := raw.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("seed legacy db: %v", err)
		}
	}
	raw.Close()

	st, cs := openTestStore(t, path)
	approved, err := st.IsApproved(ctx, "old-run", "old-task", 0)
	if err != nil || !approved {
		t.Fatalf("legacy approval after migration = (%v, %v), want (true, nil)", approved, err)
	}
	if approved, err := st.IsApproved(ctx, "old-run", "old-task", 1); err != nil || approved {
		t.Fatalf("gate 1 must start unapproved = (%v, %v), want (false, nil)", approved, err)
	}
	if err := st.MarkApproved(ctx, "old-run", "old-task", 1); err != nil {
		t.Fatalf("MarkApproved gate 1 on migrated table: %v", err)
	}
	if approved, err := st.IsApproved(ctx, "old-run", "old-task", 1); err != nil || !approved {
		t.Fatalf("gate 1 after MarkApproved = (%v, %v), want (true, nil)", approved, err)
	}
	var count int
	if err := cs.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM approvals`).Scan(&count); err != nil {
		t.Fatalf("count approvals: %v", err)
	}
	if count != 2 {
		t.Fatalf("approval rows after migration + second gate = %d, want 2", count)
	}
}

// TestSQLiteLease: one owner holds a run's lease at a time; a second owner is
// refused while it is live and wins only after expiry or release. Two store
// handles on the same file (two processes) share the lease through the db.
func TestSQLiteLease(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "lease.db")
	a, _ := openTestStore(t, path)
	b, err := NewSQLiteAt(path)
	if err != nil {
		t.Fatalf("second handle: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })

	ok, err := a.AcquireLease(ctx, "run-1", "proc-a", time.Minute)
	if err != nil || !ok {
		t.Fatalf("a acquire = (%v, %v), want (true, nil)", ok, err)
	}
	if ok, err := b.AcquireLease(ctx, "run-1", "proc-b", time.Minute); err != nil || ok {
		t.Fatalf("b acquire while a holds lease = (%v, %v), want (false, nil)", ok, err)
	}
	// Re-acquiring your own live lease is allowed (idempotent) and extends it.
	if ok, err := a.AcquireLease(ctx, "run-1", "proc-a", time.Minute); err != nil || !ok {
		t.Fatalf("a re-acquire = (%v, %v), want (true, nil)", ok, err)
	}
	// Another run is independent.
	if ok, err := b.AcquireLease(ctx, "run-2", "proc-b", time.Minute); err != nil || !ok {
		t.Fatalf("b acquire other run = (%v, %v), want (true, nil)", ok, err)
	}

	// Renewal works only for the holder.
	if ok, err := b.RenewLease(ctx, "run-1", "proc-b", time.Minute); err != nil || ok {
		t.Fatalf("b renew a's lease = (%v, %v), want (false, nil)", ok, err)
	}
	if ok, err := a.RenewLease(ctx, "run-1", "proc-a", time.Minute); err != nil || !ok {
		t.Fatalf("a renew = (%v, %v), want (true, nil)", ok, err)
	}

	// Release is holder-only; the non-holder's release is a no-op.
	if err := b.ReleaseLease(ctx, "run-1", "proc-b"); err != nil {
		t.Fatalf("b release: %v", err)
	}
	if ok, err := b.AcquireLease(ctx, "run-1", "proc-b", time.Minute); err != nil || ok {
		t.Fatalf("b acquire after foreign release = (%v, %v), want (false, nil)", ok, err)
	}
	if err := a.ReleaseLease(ctx, "run-1", "proc-a"); err != nil {
		t.Fatalf("a release: %v", err)
	}
	if ok, err := b.AcquireLease(ctx, "run-1", "proc-b", time.Minute); err != nil || !ok {
		t.Fatalf("b acquire after release = (%v, %v), want (true, nil)", ok, err)
	}

	// An expired lease is up for grabs (crash recovery).
	if ok, err := a.AcquireLease(ctx, "run-3", "proc-a", 30*time.Millisecond); err != nil || !ok {
		t.Fatalf("a acquire short lease = (%v, %v), want (true, nil)", ok, err)
	}
	time.Sleep(60 * time.Millisecond)
	if ok, err := a.RenewLease(ctx, "run-3", "proc-a", time.Minute); err != nil || ok {
		t.Fatalf("a renew expired lease = (%v, %v), want (false, nil)", ok, err)
	}
	if ok, err := b.AcquireLease(ctx, "run-3", "proc-b", time.Minute); err != nil || !ok {
		t.Fatalf("b acquire expired lease = (%v, %v), want (true, nil)", ok, err)
	}

	// Invalid requests are rejected, not stored.
	if ok, err := a.AcquireLease(ctx, "run-4", "", time.Minute); err == nil || ok {
		t.Fatalf("empty owner acquire = (%v, %v), want error", ok, err)
	}
	if ok, err := a.AcquireLease(ctx, "run-4", "proc-a", 0); err == nil || ok {
		t.Fatalf("zero ttl acquire = (%v, %v), want error", ok, err)
	}
}
