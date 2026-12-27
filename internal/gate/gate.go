// Package gate implements task acceptance gates.
package gate

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"

	"orch/internal/core"
)

// Evaluator checks one gate spec for one task.
type Evaluator interface {
	// Evaluate returns pass=true when the gate is satisfied. detail is a
	// short human-readable line for the event tail. err marks a gate that
	// could not be executed (task should fail, not retry).
	Evaluate(ctx context.Context, t *core.Task, g core.GateSpec) (pass bool, detail string, err error)
}

// Cmd is the default Evaluator: it runs g.Cmd in the task's working directory
// and passes on exit 0. When g.Expect is set, the gate command must print
// "key: value" lines on stdout (one per expected key); each value is checked
// against its operator (see matchExpect). A missing key is an evaluation error.
type Cmd struct {
	// RunShell lets tests override how a gate command string is executed in
	// dir. It receives the full command and returns the combined output.
	RunShell func(ctx context.Context, dir, command string) (string, error)
}

func NewCmd() *Cmd {
	return &Cmd{RunShell: runShell}
}

func (c *Cmd) Evaluate(ctx context.Context, t *core.Task, g core.GateSpec) (bool, string, error) {
	if g.Human {
		return false, "human gate requires `orch task done` marker (pending)", nil
	}
	if c.RunShell == nil {
		c.RunShell = runShell
	}
	// The gate command runs as a shell line inside the task's working
	// directory. On Windows runShell writes it to a temp .cmd file (see
	// below) so embedded quotes survive cmd.exe verbatim instead of being
	// mangled by Go's argv escaping.
	out, err := c.RunShell(ctx, t.CWD, g.Cmd)
	if err != nil {
		// nonzero exit → gate failed (not an evaluation error) unless
		// the command could not start at all
		ee, ok := err.(*exec.ExitError)
		if ok {
			return false, strings.TrimSpace(out) + " (exit " + fmt.Sprint(ee.ExitCode()) + ")", nil
		}
		return false, "", fmt.Errorf("gate cmd %q: %w", g.Cmd, err)
	}
	if len(g.Expect) == 0 {
		return true, "cmd ok", nil
	}
	// expect checks: the gate command prints "key: value" lines on stdout
	// (see readExpect); every key listed in g.Expect must satisfy its operand.
	for key, want := range g.Expect {
		v, err := readExpect(out, key)
		if err != nil {
			return false, "", err
		}
		ok, err := matchExpect(v, want)
		if err != nil {
			return false, "", err
		}
		if !ok {
			return false, fmt.Sprintf("%s=%s not %s", key, v, want), nil
		}
	}
	return true, fmt.Sprintf("cmd ok; %d expect(s) met", len(g.Expect)), nil
}

// readExpect pulls "key: value" pairs from gate stdout (v1 text format;
// P2 upgrades to JSON under ORCH_GATE_OUT).
func readExpect(out, key string) (string, error) {
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, key+":") {
			return strings.TrimSpace(strings.TrimPrefix(line, key+":")), nil
		}
	}
	return "", fmt.Errorf("gate output has no %q value", key)
}

// matchExpect compares the value a gate printed with the expectation taken
// from the YAML (e.g. ">0.999", ">=0.99", "<5", "<=1e-3", or a bare "0.95"
// for exact equality).
//
// Operators are matched longest-first: ">=" must never be read as ">" followed
// by the operand "=0.99" (that regression made every closed bound evaluate to
// false because "=0.99" is not a number).
//
// Values that are not numeric on either side fall back to string equality
// against the operand, whatever the operator was.
func matchExpect(v, want string) (bool, error) {
	op := ""
	rest := want
	switch {
	case strings.HasPrefix(want, ">="):
		op, rest = ">=", want[2:]
	case strings.HasPrefix(want, "<="):
		op, rest = "<=", want[2:]
	case strings.HasPrefix(want, ">"):
		op, rest = ">", want[1:]
	case strings.HasPrefix(want, "<"):
		op, rest = "<", want[1:]
	}
	av, errA := parseNum(v)
	bv, errB := parseNum(rest)
	if errA != nil || errB != nil {
		// not numeric: fall back to string equality for all operators
		return v == rest, nil
	}
	switch op {
	case ">":
		return av > bv, nil
	case ">=":
		return av >= bv, nil
	case "<":
		return av < bv, nil
	case "<=":
		return av <= bv, nil
	}
	return av == bv, nil
}

func parseNum(s string) (float64, error) {
	return strconv.ParseFloat(strings.TrimSpace(s), 64)
}

// runShell executes one gate command inside dir and returns the combined
// stdout/stderr.
//
// On Windows the command is written to a temporary .cmd file and run via
// `cmd /d /c <file>`. This is deliberate: when a command line containing
// embedded double quotes is passed as a single argv element, Go's
// syscall.EscapeArg rewrites the inner quotes as backslash-escaped \" which
// cmd.exe does not understand (it uses ^ not \ as the escape char). The
// quotes then survive mangled and downstream tools like findstr see a broken
// argument list. Lines inside a .cmd file are parsed literally, so quotes
// survive intact. This mirrors the .cmd shim in the adapter's batch path.
//
// On other platforms we fall back to `sh -c`, which already owns its own
// quote handling and does not suffer the same Go-escaping artefact.
func runShell(ctx context.Context, dir, command string) (string, error) {
	// An empty CWD means "the orchestrator's working directory"; nothing is
	// created for it (MkdirAll("") errors on Windows, exec treats "" and
	// "." the same).
	if dir == "" {
		dir = "."
	}
	// Ensure the gate's working directory exists. A task's CWD is normally a
	// checked-out worktree; when a fixture points at a relative or not-yet
	// created directory we create it so the gate (and any re-tick) can run
	// there. Only a missing directory is auto-created — other errors are left
	// to the command's own exit code.
	if _, err := os.Stat(dir); err != nil && os.IsNotExist(err) {
		if mkErr := os.MkdirAll(dir, 0o755); mkErr != nil {
			return "", mkErr
		}
	} else if err != nil {
		return "", err
	}
	var c *exec.Cmd
	if runtime.GOOS == "windows" {
		f, err := os.CreateTemp("", "orch-gate-*.cmd")
		if err != nil {
			return "", fmt.Errorf("gate: create temp .cmd: %w", err)
		}
		path := f.Name()
		defer os.Remove(path)
		defer f.Close()
		if _, err := f.WriteString(command + "\r\n"); err != nil {
			return "", fmt.Errorf("gate: write temp .cmd: %w", err)
		}
		c = exec.CommandContext(ctx, "cmd", "/d", "/c", path)
	} else {
		c = exec.CommandContext(ctx, "sh", "-c", command)
	}
	c.Dir = dir
	buf := &strings.Builder{}
	c.Stdout = buf
	c.Stderr = buf
	err := c.Run()
	return buf.String(), err
}
