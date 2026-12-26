// language: Go, file: adapter_test.go, target: Windows/macOS/Linux, Go 1.26
// Unit tests for the two real-agent adapters. They are deliberately hermetic:
// every worker run goes through a scripted FakeRunner, so no agent process
// is ever spawned here. The only subprocesses are tiny cmd.exe/sh probes of
// defaultRun, not agents.

package adapter

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"orch/internal/core"
	"orch/internal/engine"
)

// fakeRunner is the test double for RunFunc: it records every invocation and
// replays scripted outcomes.
type fakeRunner struct {
	calls [][]string
	dirs  []string
	exit  int
	err   error
	// hook, when set, takes over the call (e.g. to write an artifact).
	hook func(ctx context.Context, cmd []string, dir string) (int, error)
}

func (f *fakeRunner) run(ctx context.Context, cmd []string, dir string) (int, error) {
	f.calls = append(f.calls, append([]string(nil), cmd...))
	f.dirs = append(f.dirs, dir)
	if f.hook != nil {
		return f.hook(ctx, cmd, dir)
	}
	return f.exit, f.err
}

// testDir creates scratch space inside the package directory (the process
// temp dir may be outside the sandbox); cleaned up after the test.
func testDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp(".", "adapter-tmp-")
	if err != nil {
		t.Fatalf("temp dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func writeTestFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
	return p
}

func newTestTask(cwd string) *core.Task {
	return &core.Task{ID: "t1", CWD: cwd, Agent: core.AgentSpec{Kind: "dsh"}}
}

// streamSink captures what the adapter emits through the engine stream.
type streamSink struct {
	logs      []string
	artifacts []string
}

func (s *streamSink) stream() engine.Stream {
	return engine.Stream{
		Logf: func(kind, msg string) { s.logs = append(s.logs, kind+": "+msg) },
		Artifact: func(p string) {
			s.artifacts = append(s.artifacts, p)
		},
	}
}

func mustWriteReport(t *testing.T, dir string) {
	t.Helper()
	writeTestFile(t, dir, "REPORT.md", "# report\n")
}

func TestDshCommandAndReportDelivery(t *testing.T) {
	dir := testDir(t)
	task := newTestTask(dir)
	task.PromptFile = writeTestFile(t, dir, "prompt.txt", "Fix the tests.\nWrite REPORT.md.\n")

	fr := &fakeRunner{}
	d := &DshAdapter{Run: fr.run}
	sink := &streamSink{}
	fr.hook = func(ctx context.Context, cmd []string, dir string) (int, error) {
		mustWriteReport(t, dir)
		return 0, nil
	}

	if err := d.Execute(context.Background(), task, sink.stream()); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	want := []string{"npx", "-y", "@deepseek-ai/dsh@0.3.0-rc.4", "headless", "Fix the tests.\nWrite REPORT.md.\n"}
	if len(fr.calls) != 1 {
		t.Fatalf("calls=%d, want 1", len(fr.calls))
	}
	if got := fr.calls[0]; !reflect.DeepEqual(got, want) {
		t.Fatalf("argv:\n got %#v\nwant %#v", got, want)
	}
	if fr.dirs[0] != dir {
		t.Fatalf("dir=%q, want %q", fr.dirs[0], dir)
	}
	if len(sink.artifacts) != 1 {
		t.Fatalf("artifacts=%v", sink.artifacts)
	}
	if want := filepath.Join(dir, "REPORT.md"); sink.artifacts[0] != want {
		t.Fatalf("artifact=%q, want %q", sink.artifacts[0], want)
	}
}

func (s *streamSink) logLines() string { return strings.Join(s.logs, "\n") }
