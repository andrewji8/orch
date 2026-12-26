package state

import (
	"fmt"
)

// NewStore returns a Store for the requested backend.
//
//   - "memory" returns a process-local store (NewMemory). The path argument is
//     ignored; it is useful for tests and manual runs.
//   - "sqlite" returns a persistent SQLite-backed store via O1's NewSQLiteAt.
//     An empty path is rejected by the SQLite implementation; ":memory:" gives
//     a private in-process database.
func NewStore(backend, path string) (Store, error) {
	switch backend {
	case "memory":
		return NewMemory(), nil
	case "sqlite":
		if path == "" {
			return nil, fmt.Errorf("sqlite store requires a path (use --state-path or \":memory:\")")
		}
		return NewSQLiteAt(path)
	default:
		return nil, fmt.Errorf("unknown state backend %q (want sqlite or memory)", backend)
	}
}
