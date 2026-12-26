package main

import (
	"context"
	"testing"

	"orch/internal/core"
	"orch/internal/state"
)

func TestSetTaskState(t *testing.T) {
	ctx := context.Background()
	store := state.NewMemory()
	err := store.SaveRun(ctx, &core.Run{
		ID:    "demo",
		State: core.RunGated,
		Tasks: []core.Task{
			{ID: "a", State: core.TaskDone, Artifacts: []string{"old.log"}},
			{ID: "b", State: core.TaskBlocked},
		},
	})
	if err != nil {
		t.Fatalf("save run: %v", err)
	}

	task, err := setTaskState(ctx, store, "demo", "a", core.TaskDone, []string{"REPORT.md"})
	if err != nil {
		t.Fatalf("complete task: %v", err)
	}
	if task.State != core.TaskDone {
		t.Fatalf("state = %q, want done", task.State)
	}
	if len(task.Artifacts) != 2 || task.Artifacts[0] != "old.log" || task.Artifacts[1] != "REPORT.md" {
		t.Fatalf("artifacts = %v, want [old.log REPORT.md]", task.Artifacts)
	}

	if _, err := setTaskState(ctx, store, "demo", "b", core.TaskQueued, nil); err != nil {
		t.Fatalf("requeue task: %v", err)
	}
	run, err := store.LoadRun(ctx, "demo")
	if err != nil {
		t.Fatalf("load run: %v", err)
	}
	if run.Tasks[1].State != core.TaskQueued {
		t.Fatalf("b state = %q, want queued", run.Tasks[1].State)
	}

	if _, err := setTaskState(ctx, store, "demo", "missing", core.TaskDone, nil); err == nil {
		t.Fatal("missing task should fail")
	}
	if _, err := setTaskState(ctx, store, "demo", "a", core.TaskDone, []string{""}); err == nil {
		t.Fatal("empty artifact path should fail")
	}
}

func TestTaskCommandReadsRunListAndEvents(t *testing.T) {
	ctx := context.Background()
	store := state.NewMemory()
	if err := store.SaveRun(ctx, &core.Run{
		ID:    "demo",
		State: core.RunDone,
		Tasks: []core.Task{{ID: "a", State: core.TaskDone}},
	}); err != nil {
		t.Fatalf("save run: %v", err)
	}
	runs, err := store.ListRuns(ctx)
	if err != nil {
		t.Fatalf("list runs: %v", err)
	}
	if len(runs) != 1 || runs[0] != "demo" {
		t.Fatalf("runs = %v, want [demo]", runs)
	}

	seq, err := store.AppendEvent(ctx, &core.Event{RunID: "demo", Kind: "agent", TaskID: "a", Message: "begin"})
	if err != nil {
		t.Fatalf("append event: %v", err)
	}
	events, err := store.EventsSince(ctx, "demo", seq)
	if err != nil {
		t.Fatalf("events since: %v", err)
	}
	if len(events) != 0 {
		t.Fatalf("events after seq = %v, want none", events)
	}
	events, err = store.EventsSince(ctx, "demo", 0)
	if err != nil {
		t.Fatalf("events since 0: %v", err)
	}
	if len(events) != 1 || events[0].Kind != "agent" {
		t.Fatalf("events = %v, want one agent event", events)
	}
}
