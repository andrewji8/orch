package state

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"time"

	"orch/internal/core"
)

// MemoryOption configures an in-memory store.
type MemoryOption func(*memoryStore)

// WithMaxEventsPerRun caps the number of events retained per run. Older
// events are dropped first. Zero or negative means no cap.
func WithMaxEventsPerRun(n int) MemoryOption {
	return func(s *memoryStore) { s.maxEventsPerRun = n }
}

// WithMaxRuns caps the total number of runs retained. When the cap is
// exceeded the oldest completed or failed runs are evicted first. Zero or
// negative means no cap.
func WithMaxRuns(n int) MemoryOption {
	return func(s *memoryStore) { s.maxRuns = n }
}

// Default caps for the in-memory store. These keep a long-running orch
// process from unbounded memory growth while still preserving plenty of
// history for debugging.
const (
	defaultMaxEventsPerRun = 500
	defaultMaxRuns         = 100
)

// lease is one in-memory drive lease: owner holds the run until expires.
type lease struct {
	owner   string
	expires time.Time
}

// memoryStore is a process-local reference implementation of Store.
type memoryStore struct {
	mu              sync.RWMutex
	runs            map[string]*core.Run
	events          map[string][]*core.Event       // runID -> tail
	approvals       map[string]map[string]struct{} // runID -> "taskID#gateIndex"
	leases          map[string]lease               // runID -> drive lease
	seq             int64
	maxEventsPerRun int
	maxRuns         int
}

// approvalKey identifies one human gate: a task may hold several, so the gate
// index is part of the key.
func approvalKey(taskID string, gateIndex int) string {
	return taskID + "#" + strconv.Itoa(gateIndex)
}

func NewMemory(opts ...MemoryOption) Store {
	s := &memoryStore{
		runs:            map[string]*core.Run{},
		events:          map[string][]*core.Event{},
		approvals:       map[string]map[string]struct{}{},
		leases:          map[string]lease{},
		maxEventsPerRun: defaultMaxEventsPerRun,
		maxRuns:         defaultMaxRuns,
	}
	for _, o := range opts {
		o(s)
	}
	return s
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
	// Enforce the run cap: evict the oldest completed/failed runs first so
	// active runs are never displaced by a SaveRun.
	if s.maxRuns > 0 && len(s.runs) > s.maxRuns {
		s.pruneRunsLocked()
	}
	return nil
}

// pruneRunsLocked evicts the oldest completed/failed runs until the store is
// within its maxRuns cap. Callers must hold s.mu (write lock).
func (s *memoryStore) pruneRunsLocked() {
	type runEntry struct {
		id      string
		created string
		state   core.RunState
	}
	var candidates []runEntry
	for id, run := range s.runs {
		if run.State == core.RunDone || run.State == core.RunFailed {
			candidates = append(candidates, runEntry{id: id, created: run.CreatedAt, state: run.State})
		}
	}
	// Oldest created_at first; ties broken by id for determinism.
	sort.SliceStable(candidates, func(i, j int) bool {
		if candidates[i].created == candidates[j].created {
			return candidates[i].id < candidates[j].id
		}
		return candidates[i].created < candidates[j].created
	})
	for len(s.runs) > s.maxRuns && len(candidates) > 0 {
		oldest := candidates[0]
		candidates = candidates[1:]
		delete(s.runs, oldest.id)
		delete(s.events, oldest.id)
		delete(s.approvals, oldest.id)
		delete(s.leases, oldest.id)
	}
}

// Prune evicts completed and failed runs beyond the maxRuns cap and truncates
// per-run event tails beyond maxEventsPerRun. It is safe to call concurrently.
func (s *memoryStore) Prune() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.maxRuns > 0 && len(s.runs) > s.maxRuns {
		s.pruneRunsLocked()
	}
	if s.maxEventsPerRun > 0 {
		for runID, evts := range s.events {
			if len(evts) > s.maxEventsPerRun {
				kept := evts[len(evts)-s.maxEventsPerRun:]
				s.events[runID] = kept
			}
		}
	}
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
	evts := append(s.events[e.RunID], e)
	if s.maxEventsPerRun > 0 && len(evts) > s.maxEventsPerRun {
		evts = evts[len(evts)-s.maxEventsPerRun:]
	}
	s.events[e.RunID] = evts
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

// MarkApproved records the release of the human gate at gateIndex on a task.
// Idempotent: the second call for the same gate leaves the state unchanged.
func (s *memoryStore) MarkApproved(ctx context.Context, runID, taskID string, gateIndex int) error {
	if err := validateApproval(runID, taskID, gateIndex); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.approvals[runID] == nil {
		s.approvals[runID] = map[string]struct{}{}
	}
	s.approvals[runID][approvalKey(taskID, gateIndex)] = struct{}{}
	return nil
}

// IsApproved reports whether the human gate at gateIndex has been released.
// A missing row is not an error; it means the gate is still pending.
func (s *memoryStore) IsApproved(ctx context.Context, runID, taskID string, gateIndex int) (bool, error) {
	if err := validateApproval(runID, taskID, gateIndex); err != nil {
		return false, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.approvals[runID][approvalKey(taskID, gateIndex)]
	return ok, nil
}

// AcquireLease takes the run's drive lease when it is free or already held by
// owner; a live lease held by anyone else is refused.
func (s *memoryStore) AcquireLease(ctx context.Context, runID, owner string, ttl time.Duration) (bool, error) {
	if err := validateLease(runID, owner, ttl); err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if cur, ok := s.leases[runID]; ok && cur.owner != owner && cur.expires.After(now) {
		return false, nil
	}
	s.leases[runID] = lease{owner: owner, expires: now.Add(ttl)}
	return true, nil
}

// RenewLease extends a live lease held by owner.
func (s *memoryStore) RenewLease(ctx context.Context, runID, owner string, ttl time.Duration) (bool, error) {
	if err := validateLease(runID, owner, ttl); err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	cur, ok := s.leases[runID]
	if !ok || cur.owner != owner || !cur.expires.After(now) {
		return false, nil
	}
	s.leases[runID] = lease{owner: owner, expires: now.Add(ttl)}
	return true, nil
}

// ReleaseLease drops the lease when owner still holds it.
func (s *memoryStore) ReleaseLease(ctx context.Context, runID, owner string) error {
	if runID == "" || owner == "" {
		return fmt.Errorf("state: run id and lease owner are required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if cur, ok := s.leases[runID]; ok && cur.owner == owner {
		delete(s.leases, runID)
	}
	return nil
}

// Close is a no-op for the in-memory store; the handle has nothing to release.
func (s *memoryStore) Close() error { return nil }
