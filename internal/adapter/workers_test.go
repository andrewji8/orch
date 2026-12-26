// language: Go, file: workers_test.go, target: Windows/macOS/Linux, Go 1.26
// Behavioural tests for DshAdapter and OpencodeAdapter: prompt resolution,
// completion criteria, budget deadlines and the prompt-source edge cases.

package adapter

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"orch/internal/engine"
)

func TestDshPromptSources(t *testing.T) {
	t.Run("prompt file", func(t *testing.T) {
		dir := testDir(t)
		task := newTestTask(dir)
		task.PromptFile = writeTestFile(t, dir, "prompt.txt", "spec body\n")
		fr := &fakeRunner{hook: func(ctx context.Context, cmd []string, dir string) (int, error) {
			mustWriteReport(t, dir)
			return 0, nil
		}}
		a := &DshAdapter{Run: fr.run}
		if err := a.Execute(context.Background(), task, engine.Stream{}); err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if got := fr.calls[0][4]; got != "spec body\n" {
			t.Fatalf("prompt arg=%q", got)
		}
	})

	t.Run("inline fallback", func(t *testing.T) {
		dir := testDir(t)
		task := newTestTask(dir) // no prompt_file
		fr := &fakeRunner{hook: func(ctx context.Context, cmd []string, dir string) (int, error) {
			mustWriteReport(t, dir)
			return 0, nil
		}}
		a := &DshAdapter{Run: fr.run, InlinePrompt: "inline message"}
		if err := a.Execute(context.Background(), task, engine.Stream{}); err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if got := fr.calls[0][4]; got != "inline message" {
			t.Fatalf("prompt arg=%q", got)
		}
	})

	t.Run("no prompt", func(t *testing.T) {
		task := newTestTask(testDir(t))
		a := &DshAdapter{Run: (&fakeRunner{}).run}
		err := a.Execute(context.Background(), task, engine.Stream{})
		if err == nil || !strings.Contains(err.Error(), "no prompt") {
			t.Fatalf("err=%v", err)
		}
	})
}

func TestDshModelNotOnCommandLine(t *testing.T) {
	dir := testDir(t)
	task := newTestTask(dir)
	task.PromptFile = writeTestFile(t, dir, "prompt.txt", "go")
	task.Agent.Model = "magpie/k-exaone"
	fr := &fakeRunner{hook: func(ctx context.Context, cmd []string, dir string) (int, error) {
		mustWriteReport(t, dir)
		return 0, nil
	}}
	a := &DshAdapter{Run: fr.run}
	sink := &streamSink{}
	if err := a.Execute(context.Background(), task, sink.stream()); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	for _, arg := range fr.calls[0] {
		if arg == "--model" || arg == "magpie/k-exaone" {
			t.Fatalf("dsh got model flag/value %q", arg)
		}
	}
	if !strings.Contains(sink.logLines(), "magpie/k-exaone") {
		t.Fatalf("model not recorded in event tail: %v", sink.logs)
	}
}

func TestDshRejectsDriveD(t *testing.T) {
	for _, cwd := range []string{`D:\worktree\smoke`, `d:\lowercase`} {
		t.Run(cwd, func(t *testing.T) {
			task := newTestTask(cwd)
			task.PromptFile = filepath.Join(t.TempDir(), "missing.txt")
			fr := &fakeRunner{}
			a := &DshAdapter{Run: fr.run}
			err := a.Execute(context.Background(), task, engine.Stream{})
			if err == nil {
				t.Fatal("want fail-fast error for D: CWD")
			}
			if !strings.Contains(err.Error(), "D:") || !strings.Contains(err.Error(), "C:") {
				t.Fatalf("error must explain the D: problem: %v", err)
			}
			if len(fr.calls) != 0 {
				t.Fatalf("runner must not run with D: CWD, calls=%d", len(fr.calls))
			}
			if strings.Contains(err.Error(), "prompt") {
				t.Fatalf("workspace check must precede prompt handling: %v", err)
			}
		})
	}
}

func TestDshMissingReport(t *testing.T) {
	dir := testDir(t)
	task := newTestTask(dir)
	task.PromptFile = writeTestFile(t, dir, "prompt.txt", "go")
	fr := &fakeRunner{exit: 0}
	a := &DshAdapter{Run: fr.run}
	sink := &streamSink{}
	err := a.Execute(context.Background(), task, sink.stream())
	if err == nil || !strings.Contains(err.Error(), "REPORT.md") || !strings.Contains(err.Error(), "exit 0") {
		t.Fatalf("err=%v", err)
	}
	if len(sink.artifacts) != 0 {
		t.Fatalf("missing report must not surface an artifact: %v", sink.artifacts)
	}
}

func TestDshReportIsDirectory(t *testing.T) {
	dir := testDir(t)
	mustWriteReport(t, dir)
	if err := os.RemoveAll(filepath.Join(dir, "REPORT.md")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "REPORT.md"), 0o755); err != nil {
		t.Fatal(err)
	}
	task := newTestTask(dir)
	task.PromptFile = writeTestFile(t, dir, "prompt.txt", "go")
	a := &DshAdapter{Run: (&fakeRunner{exit: 0}).run}
	err := a.Execute(context.Background(), task, engine.Stream{})
	if err == nil || !strings.Contains(err.Error(), "directory") {
		t.Fatalf("err=%v", err)
	}
}

func TestDshNonZeroExit(t *testing.T) {
	t.Run("with report", func(t *testing.T) {
		dir := testDir(t)
		task := newTestTask(dir)
		task.PromptFile = writeTestFile(t, dir, "prompt.txt", "go")
		fr := &fakeRunner{exit: 7}
		a := &DshAdapter{Run: fr.run}
		err := a.Execute(context.Background(), task, engine.Stream{})
		if err == nil || !strings.Contains(err.Error(), "7") || !strings.Contains(err.Error(), "REPORT.md") {
			t.Fatalf("err=%v", err)
		}
	})
	t.Run("without report", func(t *testing.T) {
		task := newTestTask(testDir(t))
		task.PromptFile = writeTestFile(t, task.CWD, "prompt.txt", "go")
		a := &DshAdapter{Run: (&fakeRunner{exit: 5}).run}
		err := a.Execute(context.Background(), task, engine.Stream{})
		if err == nil || !strings.Contains(err.Error(), "5") || !strings.Contains(err.Error(), "REPORT.md") {
			t.Fatalf("err=%v", err)
		}
	})
}

func TestDshBudgetDeadline(t *testing.T) {
	dir := testDir(t)
	task := newTestTask(dir)
	task.PromptFile = writeTestFile(t, dir, "prompt.txt", "go")
	task.Budget = 3

	var deadline time.Time
	deadlineCaptured := false
	fr := &fakeRunner{hook: func(ctx context.Context, cmd []string, dir string) (int, error) {
		deadline, _ = ctx.Deadline()
		deadlineCaptured = true
		return -1, context.DeadlineExceeded
	}}
	a := &DshAdapter{Run: fr.run}
	err := a.Execute(context.Background(), task, engine.Stream{})
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("err=%v", err)
	}
	if !strings.Contains(err.Error(), "90s") {
		t.Fatalf("budget mapping must produce 3*30s: %v", err)
	}
	if !deadlineCaptured || deadline.IsZero() {
		t.Fatal("deadline not propagated to runner")
	}
}

func TestDshCanceledByParent(t *testing.T) {
	dir := testDir(t)
	task := newTestTask(dir)
	task.PromptFile = writeTestFile(t, dir, "prompt.txt", "go")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	fr := &fakeRunner{hook: func(ctx context.Context, cmd []string, dir string) (int, error) {
		return -1, ctx.Err()
	}}
	a := &DshAdapter{Run: fr.run}
	err := a.Execute(ctx, task, engine.Stream{})
	if err == nil || !strings.Contains(err.Error(), "cancelled") {
		t.Fatalf("err=%v", err)
	}
}

func TestDshBudgetZeroMeansNoDeadline(t *testing.T) {
	dir := testDir(t)
	task := newTestTask(dir)
	task.PromptFile = writeTestFile(t, dir, "prompt.txt", "go")
	fr := &fakeRunner{hook: func(ctx context.Context, cmd []string, dir string) (int, error) {
		if d, ok := ctx.Deadline(); ok && !d.IsZero() {
			t.Fatalf("budget 0 must not add a deadline: %v", d)
		}
		mustWriteReport(t, dir)
		return 0, nil
	}}
	a := &DshAdapter{Run: fr.run}
	if err := a.Execute(context.Background(), task, engine.Stream{}); err != nil {
		t.Fatalf("Execute: %v", err)
	}
}

func TestOpencodeCommandShape(t *testing.T) {
	cases := []struct {
		name  string
		model string
		want  []string
	}{
		{
			name:  "model pinned",
			model: "magpie/k-exaone",
			want:  []string{`D:\OpenCode\OpenCode.exe`, "run", "--model", "magpie/k-exaone", "--auto", "write hello.txt"},
		},
		{
			name:  "no model",
			model: "",
			want:  []string{`D:\OpenCode\OpenCode.exe`, "run", "--auto", "write hello.txt"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := testDir(t)
			task := newTestTask(dir)
			task.PromptFile = writeTestFile(t, dir, "prompt.txt", "write hello.txt")
			task.Agent.Model = tc.model
			fr := &fakeRunner{hook: func(ctx context.Context, cmd []string, dir string) (int, error) {
				return 0, nil
			}}
			a := &OpencodeAdapter{Run: fr.run}
			if err := a.Execute(context.Background(), task, engine.Stream{}); err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if len(fr.calls) != 1 {
				t.Fatalf("calls=%d", len(fr.calls))
			}
			if got := fr.calls[0]; !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("argv:\n got %#v\nwant %#v", got, tc.want)
			}
		})
	}
}

func TestOpencodeCompletion(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		dir := testDir(t)
		task := newTestTask(dir)
		task.PromptFile = writeTestFile(t, dir, "prompt.txt", "go")
		fr := &fakeRunner{exit: 0}
		a := &OpencodeAdapter{Run: fr.run}
		err := a.Execute(context.Background(), task, engine.Stream{})
		if err != nil {
			t.Fatalf("err=%v", err)
		}
	})
	t.Run("nonzero exit", func(t *testing.T) {
		task := newTestTask(testDir(t))
		task.PromptFile = writeTestFile(t, task.CWD, "prompt.txt", "go")
		a := &OpencodeAdapter{Run: (&fakeRunner{exit: 2}).run}
		err := a.Execute(context.Background(), task, engine.Stream{})
		if err == nil || !strings.Contains(err.Error(), "2") {
			t.Fatalf("err=%v", err)
		}
	})
	t.Run("spawn failure", func(t *testing.T) {
		task := newTestTask(testDir(t))
		task.PromptFile = writeTestFile(t, task.CWD, "prompt.txt", "go")
		a := &OpencodeAdapter{Run: (&fakeRunner{err: errors.New("access denied")}).run}
		err := a.Execute(context.Background(), task, engine.Stream{})
		if err == nil || !strings.Contains(err.Error(), "access denied") {
			t.Fatalf("err=%v", err)
		}
	})
}

func TestOpencodeBudgetDeadline(t *testing.T) {
	task := newTestTask(testDir(t))
	task.PromptFile = writeTestFile(t, task.CWD, "prompt.txt", "go")
	task.Budget = 1
	fr := &fakeRunner{hook: func(ctx context.Context, cmd []string, dir string) (int, error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("runner context has no deadline")
		}
		return -1, context.DeadlineExceeded
	}}
	a := &OpencodeAdapter{Run: fr.run}
	err := a.Execute(context.Background(), task, engine.Stream{})
	if err == nil || !strings.Contains(err.Error(), "timed out") || !strings.Contains(err.Error(), "30s") {
		t.Fatalf("err=%v", err)
	}
}
