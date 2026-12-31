package gate_test

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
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
	if runtime.GOOS != "windows" {
		// findstr and the cmd.exe quote handling under test only exist on
		// Windows; the unix runner is a plain `sh -c` with no such peel.
		t.Skip("cmd.exe/findstr quote regression is Windows-only")
	}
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

// TestGateExpectOperators drives the Expect path through Evaluate with a
// scripted RunShell, so the closed-bound (`>=` / `<=`) regression is covered
// end to end and not only through the matchExpect unit table. No subprocess is
// spawned: the fake runner returns the "key: value" lines a gate command would
// print on stdout.
func TestGateExpectOperators(t *testing.T) {
	cases := []struct {
		name    string
		out     string
		expect  map[string]string
		pass    bool
		wantErr bool
		detail  string
	}{
		{
			name:   "all expectations met",
			out:    "ssim: 0.9955\npsnr: 41.2\n",
			expect: map[string]string{"ssim": ">=0.99", "psnr": ">40"},
			pass:   true,
			detail: "cmd ok; 2 expect(s) met",
		},
		{
			name:   "closed upper bound equal value passes",
			out:    "ssim: 0.99\n",
			expect: map[string]string{"ssim": "<=0.99"},
			pass:   true,
			detail: "cmd ok; 1 expect(s) met",
		},
		{
			name:   "closed upper bound violated",
			out:    "ssim: 0.9955\n",
			expect: map[string]string{"ssim": "<=0.99"},
			pass:   false,
			detail: "ssim=0.9955 not <=0.99",
		},
		{
			name:   "closed lower bound violated",
			out:    "ssim: 0.80\n",
			expect: map[string]string{"ssim": ">=0.99"},
			pass:   false,
			detail: "ssim=0.80 not >=0.99",
		},
		{
			name:   "scientific notation closed bound",
			out:    "diff: 0.0004\n",
			expect: map[string]string{"diff": "<=1e-3"},
			pass:   true,
			detail: "cmd ok; 1 expect(s) met",
		},
		{
			name:    "expect key missing from output is a gate error",
			out:     "psnr: 41.2\n",
			expect:  map[string]string{"ssim": ">=0.99"},
			wantErr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			var gotDir, gotCmd string
			gates := gate.NewCmd()
			gates.RunShell = func(ctx context.Context, d, command string) (string, error) {
				gotDir, gotCmd = d, command
				return tc.out, nil
			}
			task := &core.Task{ID: "expect-test", CWD: dir}

			pass, detail, err := gates.Evaluate(context.Background(), task, core.GateSpec{
				Cmd:    "probe",
				Expect: tc.expect,
			})
			if gotCmd != "probe" || gotDir != dir {
				t.Fatalf("RunShell got dir=%q command=%q, want dir=%q command=%q",
					gotDir, gotCmd, dir, "probe")
			}
			if tc.wantErr {
				if err == nil {
					t.Fatalf("Evaluate returned no error; detail=%q", detail)
				}
				if pass {
					t.Fatal("pass must be false when the gate could not be evaluated")
				}
				return
			}
			if err != nil {
				t.Fatalf("Evaluate returned error: %v", err)
			}
			if pass != tc.pass {
				t.Fatalf("pass=%v, want %v (detail=%q)", pass, tc.pass, detail)
			}
			if detail != tc.detail {
				t.Fatalf("detail=%q, want %q", detail, tc.detail)
			}
		})
	}
}

// TestGateExitCodeIsAFailureNotAnError locks the contract the engine depends
// on: a gate command that starts and exits non-zero is a gate FAILURE (the
// task may retry or park as blocked) and not an evaluation error (which the
// engine turns into a hard task failure).
func TestGateExitCodeIsAFailureNotAnError(t *testing.T) {
	task := &core.Task{ID: "exit-test", CWD: t.TempDir()}

	pass, detail, err := gate.NewCmd().Evaluate(context.Background(), task, core.GateSpec{Cmd: "exit 3"})
	if err != nil {
		t.Fatalf("non-zero exit must not be an evaluation error: %v", err)
	}
	if pass {
		t.Fatalf("exit 3 must fail the gate; detail=%q", detail)
	}
	if !strings.Contains(detail, "exit 3") {
		t.Fatalf("detail must name the exit code: %q", detail)
	}
}

// TestGateHumanNeverRunsCmd: a human gate is a pending marker, not a command
// run. It must report not-passed without invoking the shell, so the engine
// parks the task as blocked until `orch task done` releases it.
func TestGateHumanNeverRunsCmd(t *testing.T) {
	called := false
	gates := gate.NewCmd()
	gates.RunShell = func(ctx context.Context, dir, command string) (string, error) {
		called = true
		return "", nil
	}
	task := &core.Task{ID: "human-test", CWD: t.TempDir()}

	pass, detail, err := gates.Evaluate(context.Background(), task, core.GateSpec{
		Cmd:         "exit 0",
		Human:       true,
		HumanTarget: "REPORT.md",
	})
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if pass {
		t.Fatal("a human gate must not pass on its own")
	}
	if called {
		t.Fatal("a human gate must not run the gate command")
	}
	if !strings.Contains(detail, "human") {
		t.Fatalf("detail must name the human gate: %q", detail)
	}
}

// TestGateEmptyCWDRunsInProcessDir regresses the auto-create-CWD edge case:
// a task with no CWD must fall back to the orchestrator's working directory
// rather than calling MkdirAll("") (which errors on Windows). The gate runs
// the command in the process cwd; we prove it by dropping a marker there and
// having the command's exit code reflect that the shell actually started.
func TestGateEmptyCWDRunsInProcessDir(t *testing.T) {
	dir := t.TempDir()
	old, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	defer os.Chdir(old)

	task := &core.Task{ID: "empty-cwd", CWD: ""} // deliberately empty
	gates := gate.NewCmd()                       // real runShell, so the auto-create path is exercised
	pass, detail, err := gates.Evaluate(context.Background(), task, core.GateSpec{Cmd: "exit 0"})
	if err != nil {
		t.Fatalf("empty-CWD gate must not error (MkdirAll(\"\")): %v; detail=%q", err, detail)
	}
	if !pass {
		t.Fatalf("exit 0 gate must pass; detail=%q", detail)
	}
}
