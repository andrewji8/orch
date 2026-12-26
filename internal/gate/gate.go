// Package gate implements task acceptance gates.
package gate

import (
	"context"
	"fmt"
	"os"
	"os/exec"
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

// Cmd is the default Evaluator: runs g.Cmd in the task's working directory,
// passes on exit 0, and (when Expect is set) re-checks named outputs
// produced under ORCH_GATE_OUT (a JSON file written by the gate command).
type Cmd struct {
	// RunShell lets tests override process execution.
	RunShell func(ctx context.Context, dir, shell string, cmdline []string) (string, error)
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
	out, err := c.RunShell(ctx, t.CWD, "", []string{"cmd", "/C", g.Cmd})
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
	// expect checks: gate command may have written $ORCH_GATE_OUT (JSON)
	// with numeric values; keep v1 minimal: re-run a probe file if present.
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

func matchExpect(v, want string) (bool, error) {
	op := ""
	rest := want
	switch {
	case strings.HasPrefix(want, ">"):
		op, rest = ">", want[1:]
	case strings.HasPrefix(want, "<"):
		op, rest = "<", want[1:]
	case strings.HasPrefix(want, ">="):
		op, rest = ">=", want[2:]
	case strings.HasPrefix(want, "<="):
		op, rest = "<=", want[2:]
	default:
		a, errA := parseNum(v)
		b, errB := parseNum(rest)
		if errA == nil && errB == nil {
			return a == b, nil
		}
		return v == rest, nil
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

func runShell(ctx context.Context, dir, shell string, cmdline []string) (string, error) {
	cmd := exec.CommandContext(ctx, cmdline[0], cmdline[1:]...)
	cmd.Dir = dir
	if cmd.Env == nil {
		cmd.Env = os.Environ()
	}
	buf := &strings.Builder{}
	cmd.Stdout = buf
	cmd.Stderr = buf
	err := cmd.Run()
	return buf.String(), err
}
