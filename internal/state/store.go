// Package state defines the persistence boundary. The in-memory store is the
// reference implementation and the unit-test double; O1 adds a SQLite
// implementation behind the same interface.
package state

import (
	"context"
	"errors"
	"time"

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
	// MarkApproved records that the human gate at gateIndex (the gate's
	// position in Task.Gates) for (runID, taskID) has been released by a
	// person. Idempotent.
	MarkApproved(ctx context.Context, runID, taskID string, gateIndex int) error
	// IsApproved reports whether that gate has been released. A missing row is
	// not an error; it means the gate is still pending.
	IsApproved(ctx context.Context, runID, taskID string, gateIndex int) (bool, error)
	// AcquireLease tries to take the exclusive drive lease for runID. At most
	// one owner holds a live lease per run, across goroutines and across
	// processes sharing the store (SQLite file). ttl bounds how long the lease
	// survives without a RenewLease, so a crashed holder self-heals. It
	// reports whether the caller now holds the lease; a live lease owned by
	// someone else yields (false, nil).
	AcquireLease(ctx context.Context, runID, owner string, ttl time.Duration) (bool, error)
	// RenewLease extends a held lease by ttl. It reports false when owner no
	// longer holds a live lease (expired and taken over, or released).
	RenewLease(ctx context.Context, runID, owner string, ttl time.Duration) (bool, error)
	// ReleaseLease drops the lease if owner still holds it. Releasing a lease
	// that already expired or was taken over is a no-op, not an error.
	ReleaseLease(ctx context.Context, runID, owner string) error
	// Close releases underlying resources (a SQLite handle). It is a no-op for
	// the in-memory store and is always safe to call more than once.
	Close() error
}

// validateApproval rejects an approval that cannot name one gate.
func validateApproval(runID, taskID string, gateIndex int) error {
	if runID == "" || taskID == "" {
		return errors.New("state: run id and task id are required")
	}
	if gateIndex < 0 {
		return errors.New("state: gate index must not be negative")
	}
	return nil
}

// validateLease rejects a lease request that cannot be held or expired.
func validateLease(runID, owner string, ttl time.Duration) error {
	if runID == "" || owner == "" {
		return errors.New("state: run id and lease owner are required")
	}
	if ttl <= 0 {
		return errors.New("state: lease ttl must be positive")
	}
	return nil
}
