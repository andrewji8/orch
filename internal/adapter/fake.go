// Package adapter provides the P0 fake worker used to exercise the DAG
// before real agent adapters (dsh/opencode) land in O3.
package adapter

import (
	"context"

	"orch/internal/core"
	"orch/internal/engine"
)

// Fake is a no-op worker that reports success immediately. It is the test
// double and the P0 stand-in so `orch run` can run a full DAG with no agent
// installed.
type Fake struct {
	// FailOnce can be set in tests to make a specific task fail its worker.
	Fail func(t *core.Task) error
}

// Name satisfies engine.Adapter.
func (f *Fake) Name() string { return "fake" }

// Execute implements engine.Adapter.
func (f *Fake) Execute(ctx context.Context, t *core.Task, out engine.Stream) error {
	if f.Fail != nil {
		if err := f.Fail(t); err != nil {
			return err
		}
	}
	out.Logf("fake_done", "task "+t.ID+" fake worker completed")
	return nil
}
