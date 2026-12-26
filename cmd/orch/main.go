// Command orch is the CLI entry point (P0 skeleton).
//
//	P0:  orch run <run.yaml>
// Loads a YAML run, executes its task DAG with the fake worker, evaluates
// gates, then prints the final state and the event tail. Real agent adapters
// (dsh/opencode) land in O3 behind the same engine.
package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"orch/internal/adapter"
	"orch/internal/core"
	"orch/internal/engine"
	"orch/internal/gate"
	"orch/internal/state"

	"gopkg.in/yaml.v3"
)

func main() {
	if len(os.Args) < 3 || os.Args[1] != "run" {
		fmt.Fprintln(os.Stderr, `usage:
  orch run <run.yaml>

P0: executes the task DAG with the fake worker, runs gates, prints state.
`)
		os.Exit(2)
	}
	yamlPath := os.Args[2]

	data, err := os.ReadFile(yamlPath)
	if err != nil {
		fatal("read %s: %v", yamlPath, err)
	}
	var run core.Run
	if err := yaml.Unmarshal(data, &run); err != nil {
		fatal("parse %s: %v", yamlPath, err)
	}
	if run.ID == "" {
		run.ID = filepath.Base(yamlPath)
	}
	if run.State == "" {
		run.State = core.RunCreated
	}

	eng, store := buildEngine()
	ctx := context.Background()

	if err := store.SaveRun(ctx, &run); err != nil {
		fatal("save run: %v", err)
	}
	// Forward-pass the DAG to a fixpoint.
	for i := 0; i < 100; i++ {
		changed, err := eng.Tick(ctx, run.ID)
		if err != nil {
			fatal("engine tick: %v", err)
		}
		if !changed {
			break
		}
	}

	snap, err := store.LoadRun(ctx, run.ID)
	if err != nil {
		fatal("load run: %v", err)
	}
	fmt.Printf("run %s: %s\n", snap.ID, snap.State)
	for i := range snap.Tasks {
		t := &snap.Tasks[i]
		line := fmt.Sprintf("  task %-6s %-12s", t.ID, t.State)
		if len(t.Artifacts) > 0 {
			line += " artifacts=" + join(t.Artifacts)
		}
		fmt.Println(line)
	}
	if events, err := store.EventsSince(ctx, snap.ID, 0); err == nil {
		for _, e := range events {
			fmt.Printf("  [#%d] %-14s %s\n", e.Seq, e.Kind, e.Message)
		}
	}
	if snap.State == core.RunGated || snap.State == core.RunFailed {
		os.Exit(1)
	}
}

func buildEngine() (*engine.Engine, state.Store) {
	store := state.NewMemory()
	reg := engine.NewRegistry(&adapter.Fake{})
	eng := &engine.Engine{Store: store, Gates: gate.NewCmd(), Registry: reg}
	return eng, store
}

func fatal(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "orch: "+format+"\n", args...)
	os.Exit(1)
}

func join(ss []string) string {
	out := ""
	for i, s := range ss {
		if i > 0 {
			out += ","
		}
		out += s
	}
	return out
}
