package state

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"orch/internal/core"
)

// memoryStore is a process-local reference implementation of Store.
type memoryStore struct {
	mu        sync.RWMutex
	runs      map[string]*core.Run
	events    map[string][]*core.Event       // runID -> tail
	approvals map[string]map[string]struct{} // runID -> taskID
	seq       int64
}

func NewMemory() Store {
	return &memoryStore{
		runs:      map[string]*core.Run{},
		events:    map[string][]*core.Event{},
		approvals: map[string]map[string]struct{}{},
	}
}

// copyRun returns a full deep copy: the task slice and every per-task slice
// (Needs/Artifacts/Args/Gates/Expect) are re-allocated so callers cannot
// mutate stored data through a loaded snapshot.
func copyRun(run *core.Run) *core.Run {
	out := *run
	tasks := make([]core.Task, len(run.Tasks))
	for i, t := range run.Tasks {
		tasks[i] = t
		if t.Needs != nil {
			tasks[i].Needs = append([]string(nil), t.Needs...)
		}
		if t.Artifacts != nil {
			tasks[i].Artifacts = append([]string(nil), t.Artifacts...)
		}
		if t.Agent.Args != nil {
			tasks[i].Agent.Args = append([]string(nil), t.Agent.Args...)
		}
		if t.Gates != nil {
			gates := make([]core.GateSpec, len(t.Gates))
			for j, g := range t.Gates {
				gates[j] = g
				if g.Expect != nil {
					expect := make(map[string]string, len(g.Expect))
					for k, v := range g.Expect {
						expect[k] = v
					}
					gates[j].Expect = expect
				}
			}
			tasks[i].Gates = gates
		}
	}
	out.Tasks = tasks
	return &out
}

func (s *memoryStore) LoadRun(ctx context.Context, id string) (*core.Run, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	run, ok := s.runs[id]
	if !ok {
		return nil, fmt.Errorf("run %q not found: %w", id, ErrRunNotFound)
	}
	// Deep copy so callers cannot mutate the stored snapshot.
	out := copyRun(run)
	return out, nil
}

func (s *memoryStore) SaveRun(ctx context.Context, run *core.Run) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if run.ID == "" {
		return fmt.Errorf("run id is required")
	}
	if run.CreatedAt == "" {
		run.CreatedAt = time.Now().Format(time.RFC3339)
	}
	// Store our own copy; a later SaveRun on the caller's value must not
	// alias what we hold.
	s.runs[run.ID] = copyRun(run)
	return nil
}

// ListRuns returns run ids newest first: descending created_at, with
// descending insertion order breaking same-timestamp ties.
func (s *memoryStore) ListRuns(ctx context.Context) ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sorted := make([]*core.Run, 0, len(s.runs))
	for _, run := range s.runs {
		sorted = append(sorted, run)
	}
	sort.SliceStable(sorted, func(i, j int) bool {
		if sorted[i].CreatedAt == sorted[j].CreatedAt {
			return sorted[i].ID > sorted[j].ID
		}
		return sorted[i].CreatedAt > sorted[j].CreatedAt
	})
	ids := make([]string, 0, len(sorted))
	for _, run := range sorted {
		ids = append(ids, run.ID)
	}
	return ids, nil
}

func (s *memoryStore) AppendEvent(ctx context.Context, e *core.Event) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	e.Seq = s.seq
	if e.TS == "" {
		e.TS = time.Now().Format(time.RFC3339)
	}
	s.events[e.RunID] = append(s.events[e.RunID], e)
	return e.Seq, nil
}

func (s *memoryStore) EventsSince(ctx context.Context, runID string, after int64) ([]*core.Event, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*core.Event, 0)
	for _, e := range s.events[runID] {
		if e.Seq > after {
			out = append(out, e)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Seq < out[j].Seq })
	return out, nil
}

// MarkApproved records the release of a task's human gate. Idempotent: the
// second call for the same pair leaves the state unchanged.
func (s *memoryStore) MarkApproved(ctx context.Context, runID, taskID string) error {
	if runID == "" || taskID == "" {
		return fmt.Errorf("state: run id and task id are required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.approvals[runID] == nil {
		s.approvals[runID] = map[string]struct{}{}
	}
	s.approvals[runID][taskID] = struct{}{}
	return nil
}

// IsApproved reports whether a task's human gate has been released. A missing
// row is not an error; it means the gate is still pending.
func (s *memoryStore) IsApproved(ctx context.Context, runID, taskID string) (bool, error) {
	if runID == "" || taskID == "" {
		return false, fmt.Errorf("state: run id and task id are required")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.approvals[runID][taskID]
	return ok, nil
}

// Close is a no-op for the in-memory store; the handle has nothing to release.
func (s *memoryStore) Close() error { return nil }
