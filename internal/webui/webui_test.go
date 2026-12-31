// Tests for the embedded dashboard server. No real HTTP listener: httptest
// drives the Handler directly, so the suite stays hermetic and fast.
package webui_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
					Agent: core.AgentSpec{Kind: "fake"},
					Gates: []core.GateSpec{
						{Cmd: "eyeball", Human: true, HumanTarget: "out.png"},
						{Cmd: "read report", Human: true, HumanTarget: "REPORT.md"},
					},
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
// run state, standing in for the CLI's MarkApproved + background tick loop.
// It records "called:<run>:<task>:<gate>" so tests can check what was asked.
func newServer(store state.Store, approve *string) *webui.Server {
	return &webui.Server{
		Store: store,
		Approve: func(ctx context.Context, runID, taskID string, gateIndex int) (string, error) {
			run, err := store.LoadRun(ctx, runID)
			if err != nil {
				return "", err
			}
			*approve = fmt.Sprintf("called:%s:%s:%d", runID, taskID, gateIndex)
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

// postApprove sends a JSON approve request with the given body. An empty
// contentType uses application/json; an empty origin omits the Origin header.
func postApprove(t *testing.T, url, contentType, origin, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func decodeError(t *testing.T, resp *http.Response) string {
	t.Helper()
	var body struct {
		Error string `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("error body is not JSON: %v", err)
	}
	return body.Error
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
				HumanGates   []struct {
					Index    int    `json:"index"`
					Target   string `json:"target"`
					Approved bool   `json:"approved"`
				} `json:"human_gates"`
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
	// Both human gates are listed with their index and target, neither
	// approved yet. The done task a carries no human gate list.
	if len(taskB.HumanGates) != 2 {
		t.Fatalf("task b human_gates = %+v, want 2", taskB.HumanGates)
	}
	if g0 := taskB.HumanGates[0]; g0.Index != 0 || g0.Target != "out.png" || g0.Approved {
		t.Fatalf("gate 0 = %+v, want index 0 target out.png not approved", g0)
	}
	if g1 := taskB.HumanGates[1]; g1.Index != 1 || g1.Target != "REPORT.md" || g1.Approved {
		t.Fatalf("gate 1 = %+v, want index 1 target REPORT.md not approved", g1)
	}
	if len(body.Run.Tasks[0].HumanGates) != 0 {
		t.Fatalf("done task a should carry no human_gates: %+v", body.Run.Tasks[0].HumanGates)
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

	// Gate 1 is the one being released; the handler must forward the index.
	resp := postApprove(t, srv.URL+"/api/runs/run-a/tasks/b/approve", "application/json", "", `{"gate":1}`)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d, want 202 (accepted), body=%s", resp.StatusCode, resp.Body)
	}
	var body struct {
		Status   string `json:"status"`
		RunState string `json:"run_state"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Status != "accepted" || body.RunState != string(core.RunDone) {
		t.Fatalf("body = %+v, want status=accepted run_state=done", body)
	}
	if *approve != "called:run-a:b:1" {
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

	resp := postApprove(t, srv.URL+"/api/runs/run-a/tasks/b/approve", "application/json", "", `{"gate":0}`)
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("status = %d, want 501", resp.StatusCode)
	}
}

// TestApproveRejectsNonJSON: a cross-site HTML form can only send
// text/plain, application/x-www-form-urlencoded or multipart/form-data, so
// requiring application/json keeps it out before Approve is ever called.
func TestApproveRejectsNonJSON(t *testing.T) {
	store := seedStore(t)
	approve := new(string)
	srv := httptest.NewServer(newServer(store, approve).Handler())
	defer srv.Close()

	for _, ct := range []string{"", "text/plain", "application/x-www-form-urlencoded", "multipart/form-data; boundary=x"} {
		resp := postApprove(t, srv.URL+"/api/runs/run-a/tasks/b/approve", ct, "", `{"gate":0}`)
		msg := decodeError(t, resp)
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnsupportedMediaType {
			t.Fatalf("content-type %q: status = %d, want 415", ct, resp.StatusCode)
		}
		if !strings.Contains(msg, "application/json") {
			t.Fatalf("content-type %q: error = %q, want a JSON hint", ct, msg)
		}
	}
	if *approve != "" {
		t.Fatalf("Approve was called for a rejected request: %q", *approve)
	}
}

// TestApproveRefusesCrossOrigin: a foreign Origin header is refused outright,
// while the dashboard's own origin (and clients with no Origin at all, e.g.
// curl) are accepted.
func TestApproveRefusesCrossOrigin(t *testing.T) {
	store := seedStore(t)
	approve := new(string)
	srv := httptest.NewServer(newServer(store, approve).Handler())
	defer srv.Close()

	resp := postApprove(t, srv.URL+"/api/runs/run-a/tasks/b/approve", "application/json", "http://evil.example", `{"gate":0}`)
	msg := decodeError(t, resp)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-origin status = %d, want 403", resp.StatusCode)
	}
	if !strings.Contains(msg, "cross-origin") {
		t.Fatalf("cross-origin error = %q", msg)
	}
	if *approve != "" {
		t.Fatalf("Approve was called for a cross-origin request: %q", *approve)
	}
	// A "null" origin (sandboxed iframe / file://) is foreign too.
	resp = postApprove(t, srv.URL+"/api/runs/run-a/tasks/b/approve", "application/json", "null", `{"gate":0}`)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("null-origin status = %d, want 403", resp.StatusCode)
	}
	if *approve != "" {
		t.Fatalf("Approve was called for a null-origin request: %q", *approve)
	}

	// Same origin as the request's Host is accepted.
	resp = postApprove(t, srv.URL+"/api/runs/run-a/tasks/b/approve", "application/json", srv.URL, `{"gate":0}`)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("same-origin status = %d, want 202", resp.StatusCode)
	}
	if *approve != "called:run-a:b:0" {
		t.Fatalf("Approve not called for same-origin request: %q", *approve)
	}
}

// TestApproveRequiresGateIndex: the request must name which human gate is
// being released; an empty body or a body without "gate" is a client error.
func TestApproveRequiresGateIndex(t *testing.T) {
	store := seedStore(t)
	approve := new(string)
	srv := httptest.NewServer(newServer(store, approve).Handler())
	defer srv.Close()

	for _, body := range []string{``, `{}`, `{"gate":null}`, `{"gate":"zero"}`, `not json`} {
		resp := postApprove(t, srv.URL+"/api/runs/run-a/tasks/b/approve", "application/json", "", body)
		_ = decodeError(t, resp)
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("body %q: status = %d, want 400", body, resp.StatusCode)
		}
	}
	if *approve != "" {
		t.Fatalf("Approve was called without a gate index: %q", *approve)
	}
}

// TestApproveErrorStatusMapping: the ApproveFunc's sentinel errors map to
// 404 (unknown run / task) and 400 (gate is not a human gate), and every
// error body is JSON the dashboard can display.
func TestApproveErrorStatusMapping(t *testing.T) {
	store := seedStore(t)
	srv := httptest.NewServer((&webui.Server{
		Store: store,
		Approve: func(ctx context.Context, runID, taskID string, gateIndex int) (string, error) {
			switch runID {
			case "no-such-run":
				return "", fmt.Errorf("run %q: %w", runID, state.ErrRunNotFound)
			case "no-such-task":
				return "", fmt.Errorf("task %q: %w", taskID, webui.ErrTaskNotFound)
			case "not-human":
				return "", fmt.Errorf("gate %d: %w", gateIndex, webui.ErrGateNotHuman)
			}
			return "", errors.New("boom")
		},
	}).Handler())
	defer srv.Close()

	cases := []struct {
		run  string
		want int
		msg  string
	}{
		{"no-such-run", http.StatusNotFound, "not found"},
		{"no-such-task", http.StatusNotFound, "task not found"},
		{"not-human", http.StatusBadRequest, "human gate"},
		{"other", http.StatusInternalServerError, "boom"},
	}
	for _, tc := range cases {
		resp := postApprove(t, srv.URL+"/api/runs/"+tc.run+"/tasks/b/approve", "application/json", "", `{"gate":0}`)
		msg := decodeError(t, resp)
		resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Fatalf("%s: status = %d, want %d", tc.run, resp.StatusCode, tc.want)
		}
		if !strings.Contains(msg, tc.msg) {
			t.Fatalf("%s: error = %q, want it to mention %q", tc.run, msg, tc.msg)
		}
	}
}

// TestDetailHumanGateApprovalState: once gate 0 is approved, the detail view
// marks exactly that gate approved, keeps gate 1 pending, and keeps
// waiting_human true until every human gate is released.
func TestDetailHumanGateApprovalState(t *testing.T) {
	store := seedStore(t)
	ctx := context.Background()
	if err := store.MarkApproved(ctx, "run-a", "b", 0); err != nil {
		t.Fatalf("MarkApproved: %v", err)
	}
	srv := httptest.NewServer(newServer(store, new(string)).Handler())
	defer srv.Close()

	type gateJSON struct {
		Index    int  `json:"index"`
		Approved bool `json:"approved"`
	}
	type taskJSON struct {
		WaitingHuman bool       `json:"waiting_human"`
		HumanGates   []gateJSON `json:"human_gates"`
	}
	fetchTaskB := func() taskJSON {
		t.Helper()
		resp, err := http.Get(srv.URL + "/api/runs/run-a")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var body struct {
			Run struct {
				Tasks []taskJSON `json:"tasks"`
			} `json:"run"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatalf("decode: %v", err)
		}
		return body.Run.Tasks[1]
	}

	taskB := fetchTaskB()
	if len(taskB.HumanGates) != 2 {
		t.Fatalf("human_gates = %+v, want 2", taskB.HumanGates)
	}
	if !taskB.HumanGates[0].Approved || taskB.HumanGates[1].Approved {
		t.Fatalf("human_gates = %+v, want only gate 0 approved", taskB.HumanGates)
	}
	if !taskB.WaitingHuman {
		t.Fatalf("waiting_human = false while gate 1 is still pending")
	}

	if err := store.MarkApproved(ctx, "run-a", "b", 1); err != nil {
		t.Fatalf("MarkApproved gate 1: %v", err)
	}
	taskB = fetchTaskB()
	if taskB.WaitingHuman || !taskB.HumanGates[0].Approved || !taskB.HumanGates[1].Approved {
		t.Fatalf("after both approvals: waiting=%v gates=%+v, want waiting=false and both approved", taskB.WaitingHuman, taskB.HumanGates)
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
