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
	mu      sync.RWMutex
	runs    map[string]*core.Run
	events  map[string][]*core.Event // runID -> tail
	seq     int64
}

func NewMemory() Store {
	return &memoryStore{
		runs:   map[string]*core.Run{},
		events: map[string][]*core.Event{},
	}
}

func (s *memoryStore) LoadRun(ctx context.Context, id string) (*core.Run, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	run, ok := s.runs[id]
	if !ok {
		return nil, fmt.Errorf("run %q not found", id)
	}
	// copy so callers cannot mutate the stored snapshot
	out := *run
	tasks := make([]core.Task, len(run.Tasks))
	copy(tasks, run.Tasks)
	out.Tasks = tasks
	return &out, nil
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
	s.runs[run.ID] = run
	return nil
}

func (s *memoryStore) ListRuns(ctx context.Context) ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ids := make([]string, 0, len(s.runs))
	for id := range s.runs {
		ids = append(ids, id)
	}
	sort.Strings(ids)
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
