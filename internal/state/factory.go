package state

import (
	"errors"
	"fmt"
)

// ErrSQLiteNotWired is the guardrail for the SQLite backend until O1 lands.
var ErrSQLiteNotWired = errors.New("sqlite store not wired yet (O1)")

// NewStore returns a Store for the requested backend. The memory backend is
// implemented here; the SQLite backend belongs to O1.
//
// O2: factory wiring; O1 owns NewSQLiteAt
func NewStore(backend, path string) (Store, error) {
	switch backend {
	case "memory":
		return NewMemory(), nil
	case "sqlite":
		// O1's dependency contract is:
		//     state.NewSQLiteAt(path string) (Store, error)
		// The implementation is not in this checkout yet. Keep the explicit
		// not-wired error so callers fail loudly instead of falling back to a
		// lossy in-memory store.
		_ = path
		return nil, ErrSQLiteNotWired
	default:
		return nil, fmt.Errorf("unknown state backend %q (want sqlite or memory)", backend)
	}
}
