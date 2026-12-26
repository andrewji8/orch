package gate_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"orch/internal/core"
	"orch/internal/gate"
)

// TestGateNestedQuotesSurviveCmd regresses the bare-`cmd /C` quote-peel bug:
// a gate command that embeds double quotes (e.g. `findstr /i "orch smoke ok"
// f.txt`) must not have its inner quotes mangled by the shell. Before the fix
// to `cmd /d /s /c`, the runner stripped the surrounding quotes and findstr
// received `orch smoke ok` split across argv, matching nothing.
func TestGateNestedQuotesSurviveCmd(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "hello.txt")
	if err := os.WriteFile(file, []byte("orch smoke ok\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	task := &core.Task{
		ID:  "quote-test",
		CWD: dir,
	}

	// The exact command that used to break under bare cmd /C.
	g := &core.GateSpec{
		Cmd: `findstr /i "orch smoke ok" hello.txt >nul`,
	}

	gates := gate.NewCmd()
	pass, detail, err := gates.Evaluate(context.Background(), task, *g)
	if err != nil {
		t.Fatalf("gate returned error (not a pass/fail): %v", err)
	}
	if !pass {
		t.Fatalf("gate with nested quotes should pass when the marker is present; got detail=%q", detail)
	}

	// Negative: the marker is absent in a different file, so the quoted
	// phrase must not accidentally match.
	emptyDir := t.TempDir()
	emptyTask := &core.Task{ID: "quote-empty", CWD: emptyDir}
	if err := os.WriteFile(filepath.Join(emptyDir, "hello.txt"), []byte("something else\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	pass, detail, err = gates.Evaluate(context.Background(), emptyTask, *g)
	if err != nil {
		t.Fatalf("gate returned unexpected error: %v", err)
	}
	if pass {
		t.Fatalf("gate should fail when the quoted marker is absent; got detail=%q", detail)
	}
}
