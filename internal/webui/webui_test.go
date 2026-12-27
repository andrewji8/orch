// Tests for the embedded dashboard server. No real HTTP listener: httptest
// drives the Handler directly, so the suite stays hermetic and fast.
package webui_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"orch/internal/core"
	"orch/internal/state"
	"orch/internal/webui"
)

func seedStore(t *testing.T) state.Store {
	t.Helper()
	store := state.NewMemory()
	ctx := context.Background()
	runs := []*core.Run{
		{
			ID: "run-b", Repo: "repo", State: core.RunDone, CreatedAt: "2026-01-04T00:00:00+09:00",
			Tasks: []core.Task{{ID: "a", State: core.TaskDone, Agent: core.AgentSpec{Kind: "fake"}}},
		},
		{
			ID: "run-a", Repo: "repo", State: core.RunGated, CreatedAt: "2026-01-03T00:00:00+09:00",
			Tasks: []core.Task{
				{ID: "a", State: core.TaskDone, Agent: core.AgentSpec{Kind: "dsh", Model: "m"}},
				{
					ID: "b", State: core.TaskGatePending, Needs: []string{"a"},
					Agent:     core.AgentSpec{Kind: "fake"},
					Gates:     []core.GateSpec{{Cmd: "eyeball", Human: true, HumanTarget: "out.png"}},
					Artifacts: []string{"out.png"},
				},
			},
		},
	}
	for _, run := range runs {
		if err := store.SaveRun(ctx, run); err != nil {
			t.Fatalf("SaveRun %s: %v", run.ID, err)
		}
	}
	if _, err := store.AppendEvent(ctx, &core.Event{RunID: "run-a", Kind: "task_spawn", TaskID: "a", Message: "adapter=dsh"}); err != nil {
		t.Fatalf("AppendEvent: %v", err)
	}
	return store
}

// newServer wires the approve path to a scripted ApproveFunc that flips the
// run state, standing in for the CLI's MarkApproved + tick loop.
func newServer(store state.Store, approve *string) *webui.Server {
	return &webui.Server{
		Store: store,
		Approve: func(ctx context.Context, runID, taskID string) (string, error) {
			run, err := store.LoadRun(ctx, runID)
			if err != nil {
				return "", err
			}
			*approve = "called:" + runID + ":" + taskID
			run.State = core.RunDone
			for i := range run.Tasks {
				run.Tasks[i].State = core.TaskDone
			}
			if err := store.SaveRun(ctx, run); err != nil {
				return "", err
			}
			return string(run.State), nil
		},
	}
}

func TestListNewestFirst(t *testing.T) {
	store := seedStore(t)
	srv := httptest.NewServer(newServer(store, new(string)).Handler())
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/api/runs")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	var body struct {
		Runs []struct {
			ID string `json:"id"`
		} `json:"runs"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(body.Runs) != 2 || body.Runs[0].ID != "run-b" || body.Runs[1].ID != "run-a" {
		t.Fatalf("runs = %v, want [run-b run-a] (newest first)", body.Runs)
	}
}

func TestDetailRunAndEvents(t *testing.T) {
	store := seedStore(t)
	srv := httptest.NewServer(newServer(store, new(string)).Handler())
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/api/runs/run-a")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var body struct {
		Run struct {
			ID    string `json:"id"`
			State string `json:"state"`
			Tasks []struct {
				ID           string   `json:"id"`
				State        string   `json:"state"`
				AgentKind    string   `json:"agent_kind"`
				Needs        []string `json:"needs"`
				Artifacts    []string `json:"artifacts"`
				WaitingHuman bool     `json:"waiting_human"`
			} `json:"tasks"`
		} `json:"run"`
		Events []struct {
			Seq     int64  `json:"seq"`
			Kind    string `json:"kind"`
			TaskID  string `json:"task_id"`
			Message string `json:"message"`
		} `json:"events"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Run.ID != "run-a" || body.Run.State != "gated" {
		t.Fatalf("run = %+v", body.Run)
	}
	if len(body.Run.Tasks) != 2 {
		t.Fatalf("tasks = %d, want 2", len(body.Run.Tasks))
	}
	taskB := body.Run.Tasks[1]
	if taskB.ID != "b" || taskB.State != "gate_pending" || !taskB.WaitingHuman {
		t.Fatalf("task b = %+v, want gate_pending + waiting_human", taskB)
	}
	if taskB.AgentKind != "fake" || taskB.Needs[0] != "a" || taskB.Artifacts[0] != "out.png" {
		t.Fatalf("task b fields = %+v", taskB)
	}
	if len(body.Events) != 1 || body.Events[0].Kind != "task_spawn" || body.Events[0].TaskID != "a" {
		t.Fatalf("events = %+v", body.Events)
	}
}

func TestDetailUnknownRunIs404(t *testing.T) {
	store := seedStore(t)
	srv := httptest.NewServer(newServer(store, new(string)).Handler())
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/api/runs/nope")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", resp.StatusCode)
	}
}

func TestApproveWired(t *testing.T) {
	store := seedStore(t)
	approve := new(string)
	srv := httptest.NewServer(newServer(store, approve).Handler())
	defer srv.Close()

	resp, err := http.Post(srv.URL+"/api/runs/run-a/tasks/b/approve", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, body=%s", resp.StatusCode, resp.Body)
	}
	var body struct {
		RunState string `json:"run_state"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.RunState != string(core.RunDone) {
		t.Fatalf("run_state = %q, want done", body.RunState)
	}
	if *approve != "called:run-a:b" {
		t.Fatalf("Approve not called as expected: %q", *approve)
	}
	// The approval must be visible to later reads: run-a is done now.
	run, err := store.LoadRun(context.Background(), "run-a")
	if err != nil {
		t.Fatal(err)
	}
	if run.State != core.RunDone {
		t.Fatalf("run state after approve = %q, want done", run.State)
	}
}

func TestApproveDisabledWithoutFunc(t *testing.T) {
	store := seedStore(t)
	// ApproveFunc left nil: a bare dashboard server must not 500 — it
	// reports 501 so the UI can say "approval not wired".
	srv := httptest.NewServer((&webui.Server{Store: store}).Handler())
	defer srv.Close()

	resp, err := http.Post(srv.URL+"/api/runs/run-a/tasks/b/approve", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("status = %d, want 501", resp.StatusCode)
	}
}

func TestIndexServesDashboard(t *testing.T) {
	store := seedStore(t)
	srv := httptest.NewServer(newServer(store, new(string)).Handler())
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	var body strings.Builder
	buf := make([]byte, 4096)
	for {
		n, err := resp.Body.Read(buf)
		body.Write(buf[:n])
		if err != nil {
			break
		}
	}
	for _, needle := range []string{`/api/runs`, "任务进度", "事件流"} {
		if !strings.Contains(body.String(), needle) {
			t.Fatalf("dashboard page missing %q", needle)
		}
	}
}

// TestErrRunNotFoundWiring pins the sentinel error contract the dashboard
// relies on for its 404 path: both stores surface state.ErrRunNotFound from
// LoadRun of an unknown id, and errors.Is recognises it through wrapping.
func TestErrRunNotFoundWiring(t *testing.T) {
	for name, store := range map[string]state.Store{
		"memory": state.NewMemory(),
	} {
		_, err := store.LoadRun(context.Background(), "missing")
		if err == nil {
			t.Fatalf("%s: LoadRun missing = nil error, want ErrRunNotFound", name)
		}
		if !errors.Is(err, state.ErrRunNotFound) {
			t.Fatalf("%s: %v is not ErrRunNotFound", name, err)
		}
	}
}
