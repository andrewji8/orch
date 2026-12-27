// Package state defines the persistence boundary. The in-memory store is the
// reference implementation and the unit-test double; O1 adds a SQLite
// implementation behind the same interface.
package state

import (
	"context"
	"errors"

	"orch/internal/core"
)

// ErrRunNotFound is returned by LoadRun for an unknown run id. Callers use
// errors.Is to distinguish "not registered yet" (register it) from a genuine
// storage failure.
var ErrRunNotFound = errors.New("run not found")

// Store persists runs, tasks and their event tails. Every method is safe for
// concurrent use.
type Store interface {
	// LoadRun reads a full run snapshot (tasks + states + artifacts). It is a
	// copy: mutating the result must not leak back into storage.
	LoadRun(ctx context.Context, id string) (*core.Run, error)
	// SaveRun writes (or upserts) a full run snapshot, atomically replacing the
	// run's task rows.
	SaveRun(ctx context.Context, run *core.Run) error
	// ListRuns returns run ids, newest first.
	ListRuns(ctx context.Context) ([]string, error)
	// AppendEvent records one tail event and returns the assigned sequence.
	AppendEvent(ctx context.Context, e *core.Event) (int64, error)
	// EventsSince returns the run's events with seq > after, ascending.
	EventsSince(ctx context.Context, runID string, after int64) ([]*core.Event, error)
	// MarkApproved records that the human gate for (runID, taskID) has been
	// released by a person. Idempotent.
	MarkApproved(ctx context.Context, runID, taskID string) error
	// IsApproved reports whether that gate has been released. A missing row is
	// not an error; it means the gate is still pending.
	IsApproved(ctx context.Context, runID, taskID string) (bool, error)
	// Close releases underlying resources (a SQLite handle). It is a no-op for
	// the in-memory store and is always safe to call more than once.
	Close() error
}
