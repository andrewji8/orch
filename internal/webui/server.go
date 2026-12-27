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
	"net/http"

	"orch/internal/core"
	"orch/internal/state"
)

//go:embed page.html
var pageHTML string

// ApproveFunc records a human-gate approval for (runID, taskID), drives the
// engine forward to a fixed point, and returns the run's state afterwards.
// The CLI wires it to MarkApproved + Tick; tests may script it instead.
type ApproveFunc func(ctx context.Context, runID, taskID string) (runState string, err error)

// Server renders one dashboard over a Store.
type Server struct {
	Store   state.Store
	Approve ApproveFunc
}

// taskView is one task as the dashboard renders it.
type taskView struct {
	ID           string   `json:"id"`
	State        string   `json:"state"`
	AgentKind    string   `json:"agent_kind"`
	Model        string   `json:"model,omitempty"`
	Attempts     int      `json:"attempts"`
	Needs        []string `json:"needs,omitempty"`
	Artifacts    []string `json:"artifacts,omitempty"`
	WaitingHuman bool     `json:"waiting_human,omitempty"`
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

func toTaskView(t core.Task) taskView {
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
	if t.State == core.TaskGatePending {
		for _, g := range t.Gates {
			if g.Human {
				v.WaitingHuman = true
				break
			}
		}
	}
	return v
}

func toRunView(r *core.Run) runView {
	v := runView{
		ID:        r.ID,
		Repo:      r.Repo,
		State:     string(r.State),
		CreatedAt: r.CreatedAt,
		Tasks:     make([]taskView, 0, len(r.Tasks)),
	}
	for _, t := range r.Tasks {
		v.Tasks = append(v.Tasks, toTaskView(t))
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
		runs = append(runs, toRunView(run))
	}
	writeJSON(w, map[string]any{"runs": runs})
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
	writeJSON(w, map[string]any{"run": toRunView(run), "events": evs})
}

// handleApprove releases a parked human gate and converges the run. A server
// started without an Approve function (e.g. a bare dashboard) rejects it.
func (s *Server) handleApprove(w http.ResponseWriter, r *http.Request) {
	if s.Approve == nil {
		writeErr(w, http.StatusNotImplemented, errors.New("approval is not wired on this server"))
		return
	}
	runState, err := s.Approve(r.Context(), r.PathValue("id"), r.PathValue("task"))
	if err != nil {
		if errors.Is(err, state.ErrRunNotFound) {
			writeErr(w, http.StatusNotFound, err)
			return
		}
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, map[string]any{"run_state": runState})
}

func writeJSON(w http.ResponseWriter, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	enc := json.NewEncoder(w)
	if err := enc.Encode(body); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func writeErr(w http.ResponseWriter, code int, err error) {
	http.Error(w, err.Error(), code)
}
