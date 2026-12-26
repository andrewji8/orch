// Package core defines the shared type contract for orch.
// All packages (state, engine, adapter, gate, CLI) build on these types.
// Keep additions backward-compatible: new fields must be zero-value safe.
package core

// RunState is the lifecycle of an orchestration run.
type RunState string

const (
	RunCreated  RunState = "created"
	RunRunning  RunState = "running"
	RunGated    RunState = "gated" // some task blocked on human/retry
	RunDone     RunState = "done"
	RunFailed   RunState = "failed"
)

// TaskState is the lifecycle of a task within a run.
type TaskState string

const (
	TaskQueued      TaskState = "queued"
	TaskRunning     TaskState = "running"
	TaskGatePending TaskState = "gate_pending"
	TaskDone        TaskState = "done"
	TaskFailed      TaskState = "failed"
	TaskBlocked     TaskState = "blocked" // gate failed MaxRetries, waiting for human
)

// AgentSpec selects which agent adapter executes a task.
type AgentSpec struct {
	Kind  string   `yaml:"kind" json:"kind"` // dsh | opencode | cline | generic | fake
	Model  string   `yaml:"model" json:"model"`
	Args   []string `yaml:"args" json:"args,omitempty"`
}

// GateSpec is one acceptance gate for a task.
type GateSpec struct {
	// Cmd runs the command; exit 0 = pass.
	Cmd string `yaml:"cmd" json:"cmd,omitempty"`
	// Expect holds numeric expectations, e.g. {"ssim": ">0.999"}.
	Expect map[string]string `yaml:"expect" json:"expect,omitempty"`
	// Human makes the gate a human-review step (agent marks via `orch task done`).
	Human bool `yaml:"human" json:"human,omitempty"`
	// HumanTarget names the artifact a reviewer should look at.
	HumanTarget string `yaml:"human_target" json:"human_target,omitempty"`
	// MaxRetries bounds automatic gate retries before the task is blocked.
	MaxRetries int `yaml:"max_retries" json:"max_retries,omitempty"`
}

// Task is one unit of work in a run, addressable by a DAG via Needs.
type Task struct {
	ID         string     `yaml:"id" json:"id"`
	Needs      []string   `yaml:"needs" json:"needs,omitempty"`
	Branch     string     `yaml:"branch" json:"branch,omitempty"`
	CWD        string     `yaml:"cwd" json:"cwd,omitempty"`
	Agent      AgentSpec  `yaml:"agent" json:"agent"`
	PromptFile string     `yaml:"prompt_file" json:"prompt_file,omitempty"`
	Budget     int        `yaml:"budget" json:"budget,omitempty"`
	Gates      []GateSpec `yaml:"gates" json:"gates,omitempty"`

	// runtime fields (persisted, not from YAML)
	State     TaskState `json:"state"`
	Attempts  int       `json:"attempts"`
	Artifacts []string  `json:"artifacts,omitempty"`
}

// Run is a named DAG of tasks plus its state.
type Run struct {
	ID        string  `yaml:"run" json:"id"`
	Repo      string  `yaml:"repo" json:"repo,omitempty"`
	CreatedAt string  `yaml:"-" json:"created_at,omitempty"`
	State     RunState `json:"state"`
	Tasks     []Task  `yaml:"tasks" json:"tasks"`
}

// Event is an immutable audit record in the run's tail log.
type Event struct {
	Seq     int64  `json:"seq"`
	RunID   string `json:"run_id"`
	TS      string `json:"ts"`
	Kind    string `json:"kind"` // task_spawn|gate_pass|gate_fail|artifact|worker_done|...
	TaskID  string `json:"task_id,omitempty"`
	Message string `json:"message"`
}

func (r *Run) Task(id string) (*Task, bool) {
	for i := range r.Tasks {
		if r.Tasks[i].ID == id {
			return &r.Tasks[i], true
		}
	}
	return nil, false
}
