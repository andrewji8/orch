// Package webui exposes run progress in a browser: one embedded dashboard
// page plus a small JSON API over the state.Store. It has no third-party
// dependencies, so `orch serve` stays inside the single binary.
package webui

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"net/http"
	"net/url"
	"strings"

	"orch/internal/core"
	"orch/internal/state"
)

//go:embed page.html
var pageHTML string

// Sentinels an ApproveFunc returns so the handler can pick the status code.
var (
	// ErrTaskNotFound: the run has no such task (404).
	ErrTaskNotFound = errors.New("task not found")
	// ErrGateNotHuman: the gate index does not name a human gate (400).
	ErrGateNotHuman = errors.New("gate is not a human gate")
)

// ApproveFunc records a human-gate release for (runID, taskID, gateIndex) and
// queues the run to be driven to convergence in the background. It runs
// inside the HTTP request, so it must return promptly and must NOT tie the
// drive to the request context: the returned runState is the state at the
// moment the approval was accepted, and the dashboard picks up later
// progress by polling. Tests may script it instead.
type ApproveFunc func(ctx context.Context, runID, taskID string, gateIndex int) (runState string, err error)

// Server renders one dashboard over a Store.
type Server struct {
	Store   state.Store
	Approve ApproveFunc
}

// gateView is one human gate of a task as the dashboard renders it.
type gateView struct {
	Index    int    `json:"index"`
	Target   string `json:"target,omitempty"`
	Approved bool   `json:"approved"`
}

// taskView is one task as the dashboard renders it.
type taskView struct {
	ID           string     `json:"id"`
	State        string     `json:"state"`
	AgentKind    string     `json:"agent_kind"`
	Model        string     `json:"model,omitempty"`
	Attempts     int        `json:"attempts"`
	Needs        []string   `json:"needs,omitempty"`
	Artifacts    []string   `json:"artifacts,omitempty"`
	WaitingHuman bool       `json:"waiting_human,omitempty"`
	HumanGates   []gateView `json:"human_gates,omitempty"`
}

// runView is a run plus its task progress, newest runs first on the list.
type runView struct {
	ID        string     `json:"id"`
	Repo      string     `json:"repo,omitempty"`
	State     string     `json:"state"`
	CreatedAt string     `json:"created_at,omitempty"`
	Tasks     []taskView `json:"tasks"`
}

// eventView mirrors core.Event for the dashboard's event stream.
type eventView struct {
	Seq     int64  `json:"seq"`
	TS      string `json:"ts,omitempty"`
	Kind    string `json:"kind"`
	TaskID  string `json:"task_id,omitempty"`
	Message string `json:"message"`
}

// taskViewFor renders one task and, for a parked task, the approval state of
// each human gate so the dashboard can offer one approve button per gate.
func (s *Server) taskViewFor(ctx context.Context, runID string, t core.Task) taskView {
	v := taskView{
		ID:        t.ID,
		State:     string(t.State),
		AgentKind: t.Agent.Kind,
		Model:     t.Agent.Model,
		Attempts:  t.Attempts,
		Needs:     t.Needs,
		Artifacts: t.Artifacts,
	}
	// A gate_pending task is parked by the engine; it only happens while a
	// human gate awaits approval, so surface that to the dashboard.
	if t.State != core.TaskGatePending {
		return v
	}
	for i, g := range t.Gates {
		if !g.Human {
			continue
		}
		gv := gateView{Index: i, Target: g.HumanTarget}
		if approved, err := s.Store.IsApproved(ctx, runID, t.ID, i); err == nil {
			gv.Approved = approved
		}
		v.HumanGates = append(v.HumanGates, gv)
		if !gv.Approved {
			v.WaitingHuman = true
		}
	}
	return v
}

func (s *Server) toRunView(ctx context.Context, runID string, r *core.Run) runView {
	v := runView{
		ID:        r.ID,
		Repo:      r.Repo,
		State:     string(r.State),
		CreatedAt: r.CreatedAt,
		Tasks:     make([]taskView, 0, len(r.Tasks)),
	}
	for _, t := range r.Tasks {
		v.Tasks = append(v.Tasks, s.taskViewFor(ctx, runID, t))
	}
	return v
}

// Handler builds the HTTP surface: the embedded dashboard at / and the JSON
// API under /api.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", s.handleIndex)
	mux.HandleFunc("GET /api/runs", s.handleList)
	mux.HandleFunc("GET /api/runs/{id}", s.handleDetail)
	mux.HandleFunc("POST /api/runs/{id}/tasks/{task}/approve", s.handleApprove)
	return mux
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(pageHTML))
}

// handleList returns every stored run, newest first. Runs that vanished from
// storage between ListRuns and LoadRun are skipped, not fatal.
func (s *Server) handleList(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	ids, err := s.Store.ListRuns(ctx)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("list runs: %w", err))
		return
	}
	runs := make([]runView, 0, len(ids))
	for _, id := range ids {
		run, err := s.Store.LoadRun(ctx, id)
		if errors.Is(err, state.ErrRunNotFound) {
			continue
		}
		if err != nil {
			writeErr(w, http.StatusInternalServerError, fmt.Errorf("load run %s: %w", id, err))
			return
		}
		runs = append(runs, s.toRunView(ctx, id, run))
	}
	writeJSON(w, http.StatusOK, map[string]any{"runs": runs})
}

// handleDetail returns one run plus its full event tail.
func (s *Server) handleDetail(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	id := r.PathValue("id")
	run, err := s.Store.LoadRun(ctx, id)
	if err != nil {
		if errors.Is(err, state.ErrRunNotFound) {
			writeErr(w, http.StatusNotFound, err)
			return
		}
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	events, err := s.Store.EventsSince(ctx, id, 0)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, fmt.Errorf("events for %s: %w", id, err))
		return
	}
	evs := make([]eventView, 0, len(events))
	for _, e := range events {
		evs = append(evs, eventView{Seq: e.Seq, TS: e.TS, Kind: e.Kind, TaskID: e.TaskID, Message: e.Message})
	}
	writeJSON(w, http.StatusOK, map[string]any{"run": s.toRunView(ctx, id, run), "events": evs})
}

// approveRequest is the JSON body of an approve call: the human gate being
// released, by its index in the task's Gates list.
type approveRequest struct {
	Gate *int `json:"gate"`
}

// handleApprove releases one parked human gate. The approval is recorded and
// the run is driven to convergence in the background; the handler answers 202
// as soon as the approval is accepted, so a long worker run is never tied to
// the HTTP request — closing the tab or a proxy timeout must not cancel it.
//
// Only same-origin JSON POSTs are accepted. Requiring
// Content-Type: application/json means a cross-site HTML form cannot reach
// this endpoint, a foreign Origin header is refused outright, and no CORS
// headers are ever sent, so a random website open in the user's browser
// cannot approve gates on localhost.
func (s *Server) handleApprove(w http.ResponseWriter, r *http.Request) {
	if s.Approve == nil {
		writeErr(w, http.StatusNotImplemented, errors.New("approval is not wired on this server"))
		return
	}
	if !isJSONContentType(r.Header.Get("Content-Type")) {
		writeErr(w, http.StatusUnsupportedMediaType, errors.New("approve requires Content-Type: application/json"))
		return
	}
	if !sameOrigin(r) {
		writeErr(w, http.StatusForbidden, errors.New("cross-origin approval refused"))
		return
	}
	var req approveRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10)).Decode(&req); err != nil || req.Gate == nil {
		writeErr(w, http.StatusBadRequest, errors.New(`approve body must be {"gate": <index>}`))
		return
	}
	runState, err := s.Approve(r.Context(), r.PathValue("id"), r.PathValue("task"), *req.Gate)
	if err != nil {
		switch {
		case errors.Is(err, state.ErrRunNotFound), errors.Is(err, ErrTaskNotFound):
			writeErr(w, http.StatusNotFound, err)
		case errors.Is(err, ErrGateNotHuman):
			writeErr(w, http.StatusBadRequest, err)
		default:
			writeErr(w, http.StatusInternalServerError, err)
		}
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{
		"status":    "accepted",
		"run_state": runState,
	})
}

func isJSONContentType(contentType string) bool {
	mt, _, err := mime.ParseMediaType(contentType)
	return err == nil && mt == "application/json"
}

// sameOrigin rejects a request whose Origin header names a different host
// than the one it was sent to. A missing Origin (curl, same-origin form-free
// clients) is allowed: the JSON Content-Type requirement already keeps
// cross-site forms out.
func sameOrigin(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return true
	}
	u, err := url.Parse(origin)
	if err != nil {
		return false
	}
	return strings.EqualFold(u.Host, r.Host)
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	if err := enc.Encode(body); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

// writeErr writes an error as a JSON body the dashboard can read
// ({"error": "..."}) instead of plain text.
func writeErr(w http.ResponseWriter, code int, err error) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
}
