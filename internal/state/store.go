// Package state defines the persistence boundary. The in-memory store is the
// reference implementation and the unit-test double; O1 adds a SQLite
// implementation behind the same interface (new file, do not edit this one).
package state

import (
	"context"

	"orch/internal/core"
)

// Store persists runs, tasks and their event tails.
type Store interface {
	// LoadRun reads a full run snapshot (tasks + states + artifacts).
	LoadRun(ctx context.Context, id string) (*core.Run, error)
	// SaveRun writes a full run snapshot (idempotent upsert).
	SaveRun(ctx context.Context, run *core.Run) error
	// ListRuns returns run ids, newest first.
	ListRuns(ctx context.Context) ([]string, error)
	// AppendEvent records one tail event; returns the assigned sequence.
	AppendEvent(ctx context.Context, e *core.Event) (int64, error)
	// EventsSince returns events with seq > after, ascending.
	EventsSince(ctx context.Context, runID string, after int64) ([]*core.Event, error)
}

