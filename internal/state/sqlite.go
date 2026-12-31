package state

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"orch/internal/core"

	_ "modernc.org/sqlite"
)

// sqliteStore is the durable Store implementation backed by SQLite. A run is
// stored whole in runs.payload (JSON), so the file is a lossless snapshot of
// core.Run. The runs columns and the parallel tasks table mirror the same data
// so O2 can query run headers and task progress without decoding the payload.
type sqliteStore struct {
	db *sql.DB
}

// MarkApproved marks the human gate at gateIndex on a task as released.
// Idempotent: repeated calls keep a single row.
func (s *sqliteStore) MarkApproved(ctx context.Context, runID, taskID string, gateIndex int) error {
	if err := validateApproval(runID, taskID, gateIndex); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO approvals (run_id, task_id, gate_index, created_at)
		VALUES (?, ?, ?, ?)
		ON CONFLICT(run_id, task_id, gate_index) DO UPDATE SET created_at = excluded.created_at`,
		runID, taskID, gateIndex, time.Now().Format(time.RFC3339))
	if err != nil {
		return fmt.Errorf("state: mark approval: %w", err)
	}
	return nil
}

// IsApproved reports whether the human gate at gateIndex has been released.
// A missing row is not an error; it means the gate is still pending.
func (s *sqliteStore) IsApproved(ctx context.Context, runID, taskID string, gateIndex int) (bool, error) {
	if err := validateApproval(runID, taskID, gateIndex); err != nil {
		return false, err
	}
	var one int
	err := s.db.QueryRowContext(ctx,
		`SELECT 1 FROM approvals WHERE run_id = ? AND task_id = ? AND gate_index = ?`,
		runID, taskID, gateIndex).Scan(&one)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("state: check approval: %w", err)
	}
	return true, nil
}

// AcquireLease takes the run's drive lease when it is free, expired, or
// already held by owner. The whole decision is one UPSERT, so two processes
// racing for the same run cannot both win: SQLite serialises the writes and
// the losing statement's WHERE clause matches nothing (0 rows affected).
func (s *sqliteStore) AcquireLease(ctx context.Context, runID, owner string, ttl time.Duration) (bool, error) {
	if err := validateLease(runID, owner, ttl); err != nil {
		return false, err
	}
	now := time.Now()
	nowN := now.UnixNano()
	res, err := s.db.ExecContext(ctx, `INSERT INTO run_leases (run_id, owner, expires_at)
		VALUES (?, ?, ?)
		ON CONFLICT(run_id) DO UPDATE SET
			owner = excluded.owner,
			expires_at = excluded.expires_at
		WHERE run_leases.expires_at <= ? OR run_leases.owner = excluded.owner`,
		runID, owner, now.Add(ttl).UnixNano(), nowN)
	if err != nil {
		return false, fmt.Errorf("state: acquire lease %q: %w", runID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("state: acquire lease %q: %w", runID, err)
	}
	return n == 1, nil
}

// RenewLease extends a live lease held by owner. A lease that already expired
// or changed hands reports false and is left untouched.
func (s *sqliteStore) RenewLease(ctx context.Context, runID, owner string, ttl time.Duration) (bool, error) {
	if err := validateLease(runID, owner, ttl); err != nil {
		return false, err
	}
	now := time.Now()
	res, err := s.db.ExecContext(ctx, `UPDATE run_leases SET expires_at = ?
		WHERE run_id = ? AND owner = ? AND expires_at > ?`,
		now.Add(ttl).UnixNano(), runID, owner, now.UnixNano())
	if err != nil {
		return false, fmt.Errorf("state: renew lease %q: %w", runID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("state: renew lease %q: %w", runID, err)
	}
	return n == 1, nil
}

// ReleaseLease drops the lease when owner still holds it.
func (s *sqliteStore) ReleaseLease(ctx context.Context, runID, owner string) error {
	if runID == "" || owner == "" {
		return fmt.Errorf("state: run id and lease owner are required")
	}
	if _, err := s.db.ExecContext(ctx,
		`DELETE FROM run_leases WHERE run_id = ? AND owner = ?`, runID, owner); err != nil {
		return fmt.Errorf("state: release lease %q: %w", runID, err)
	}
	return nil
}

// Close releases the SQLite handle. A second Close is a no-op error, as
// database/sql documents.
func (s *sqliteStore) Close() error {
	return s.db.Close()
}

func openStore(ctx context.Context, path string) (*sqliteStore, error) {
	db, err := openDatabase(ctx, path)
	if err != nil {
		return nil, err
	}
	s := &sqliteStore{db: db}
	if err := s.applySchema(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

// NewSQLite opens (and on first use creates) the SQLite database at path.
// A path of ":memory:" gives a private in-memory database and is intended for
// tests; production callers should pass a file path.
func NewSQLite(ctx context.Context, path string) (Store, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	return openStore(ctx, path)
}

// NewSQLiteAt is the context-free convenience constructor used by the CLI:
//
//	st, err := state.NewSQLiteAt("/var/lib/orch/state.db")
func NewSQLiteAt(path string) (Store, error) {
	return NewSQLite(context.Background(), path)
}

func openDatabase(ctx context.Context, path string) (*sql.DB, error) {
	if path == "" {
		return nil, fmt.Errorf("state: sqlite path is empty")
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("state: open sqlite %q: %w", path, err)
	}
	// A :memory: database lives per connection; a single connection keeps the
	// schema and every write in the same database. The same pool also makes
	// LastInsertId deterministic for event sequences.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("state: connect sqlite %q: %w", path, err)
	}
	if _, err := db.ExecContext(ctx, "PRAGMA busy_timeout = 5000"); err != nil {
		db.Close()
		return nil, fmt.Errorf("state: set busy_timeout: %w", err)
	}
	if _, err := db.ExecContext(ctx, "PRAGMA foreign_keys = ON"); err != nil {
		db.Close()
		return nil, fmt.Errorf("state: enable foreign keys: %w", err)
	}
	return db, nil
}

var schemaStatements = []string{
	`CREATE TABLE IF NOT EXISTS runs (
		id TEXT PRIMARY KEY,
		repo TEXT NOT NULL DEFAULT '',
		state TEXT NOT NULL DEFAULT '',
		created_at TEXT NOT NULL DEFAULT '',
		payload TEXT NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS tasks (
		run_id TEXT NOT NULL,
		id TEXT NOT NULL,
		state TEXT NOT NULL DEFAULT '',
		artifacts TEXT NOT NULL DEFAULT '[]',
		attempts INTEGER NOT NULL DEFAULT 0,
		payload TEXT NOT NULL,
		PRIMARY KEY (run_id, id)
	)`,
	`CREATE TABLE IF NOT EXISTS events (
		seq INTEGER PRIMARY KEY,
		run_id TEXT NOT NULL,
		ts TEXT NOT NULL,
		kind TEXT NOT NULL,
		task_id TEXT,
		message TEXT NOT NULL
	)`,
	`CREATE INDEX IF NOT EXISTS idx_events_run ON events (run_id, seq)`,
	`CREATE TABLE IF NOT EXISTS approvals (
		run_id TEXT NOT NULL,
		task_id TEXT NOT NULL,
		gate_index INTEGER NOT NULL DEFAULT 0,
		created_at TEXT NOT NULL,
		PRIMARY KEY (run_id, task_id, gate_index)
	)`,
	// One drive lease per run. expires_at is Unix nanoseconds so the SQL
	// comparison is a plain integer compare, free of time-format parsing.
	`CREATE TABLE IF NOT EXISTS run_leases (
		run_id TEXT PRIMARY KEY,
		owner TEXT NOT NULL,
		expires_at INTEGER NOT NULL
	)`,
}

func (s *sqliteStore) applySchema(ctx context.Context) error {
	for _, stmt := range schemaStatements {
		if _, err := s.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("state: apply schema: %w", err)
		}
	}
	return s.migrateApprovalsGateIndex(ctx)
}

// migrateApprovalsGateIndex upgrades a database created before approvals were
// keyed by gate index. The old primary key (run_id, task_id) cannot hold more
// than one approval per task, so the table is rebuilt rather than altered.
// Legacy rows mean "this task was approved by a person" and land on gate 0;
// any further human gates on that task are asked for again, which is the safe
// direction to err in.
func (s *sqliteStore) migrateApprovalsGateIndex(ctx context.Context) error {
	has, err := s.tableHasColumn(ctx, "approvals", "gate_index")
	if err != nil || has {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("state: migrate approvals: %w", err)
	}
	defer tx.Rollback()
	for _, stmt := range []string{
		`CREATE TABLE approvals_v2 (
			run_id TEXT NOT NULL,
			task_id TEXT NOT NULL,
			gate_index INTEGER NOT NULL DEFAULT 0,
			created_at TEXT NOT NULL,
			PRIMARY KEY (run_id, task_id, gate_index)
		)`,
		`INSERT INTO approvals_v2 (run_id, task_id, gate_index, created_at)
			SELECT run_id, task_id, 0, created_at FROM approvals`,
		`DROP TABLE approvals`,
		`ALTER TABLE approvals_v2 RENAME TO approvals`,
	} {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("state: migrate approvals: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("state: migrate approvals: %w", err)
	}
	return nil
}

// tableHasColumn reports whether table has a column named column. The rows are
// fully drained and closed before returning: the pool holds a single
// connection, so a leaked cursor would block every later statement.
func (s *sqliteStore) tableHasColumn(ctx context.Context, table, column string) (bool, error) {
	rows, err := s.db.QueryContext(ctx, `PRAGMA table_info(`+table+`)`)
	if err != nil {
		return false, fmt.Errorf("state: inspect %s: %w", table, err)
	}
	defer rows.Close()
	found := false
	for rows.Next() {
		var (
			cid       int
			name      string
			colType   string
			notNull   int
			dfltValue sql.NullString
			pk        int
		)
		if err := rows.Scan(&cid, &name, &colType, &notNull, &dfltValue, &pk); err != nil {
			return false, fmt.Errorf("state: inspect %s: %w", table, err)
		}
		if name == column {
			found = true
		}
	}
	return found, rows.Err()
}

// LoadRun reads the run snapshot. The tasks table is kept in sync for queries,
// but payload is the source of truth so a save/load cycle is lossless.
func (s *sqliteStore) LoadRun(ctx context.Context, id string) (*core.Run, error) {
	var payload string
	err := s.db.QueryRowContext(ctx, `SELECT payload FROM runs WHERE id = ?`, id).Scan(&payload)
	if err == sql.ErrNoRows {
		return nil, fmt.Errorf("run %q not found: %w", id, ErrRunNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("state: load run %q: %w", id, err)
	}
	var run core.Run
	if err := json.Unmarshal([]byte(payload), &run); err != nil {
		return nil, fmt.Errorf("state: decode run %q: %w", id, err)
	}
	return &run, nil
}

// SaveRun writes (or replaces) a full run snapshot in one transaction. The run
// and its task rows are updated atomically; task rows for the run are replaced
// so a snapshot that drops a task does not leave a stale row behind.
func (s *sqliteStore) SaveRun(ctx context.Context, run *core.Run) error {
	if run == nil {
		return fmt.Errorf("state: run is required")
	}
	if run.ID == "" {
		return fmt.Errorf("run id is required")
	}
	if run.CreatedAt == "" {
		run.CreatedAt = time.Now().Format(time.RFC3339)
	}
	payload, err := json.Marshal(run)
	if err != nil {
		return fmt.Errorf("state: encode run %q: %w", run.ID, err)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("state: begin save run %q: %w", run.ID, err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO runs (id, repo, state, created_at, payload)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			repo = excluded.repo,
			state = excluded.state,
			created_at = CASE WHEN runs.created_at = '' THEN excluded.created_at ELSE runs.created_at END,
			payload = excluded.payload`,
		run.ID, run.Repo, string(run.State), run.CreatedAt, string(payload)); err != nil {
		return fmt.Errorf("state: save run %q: %w", run.ID, err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM tasks WHERE run_id = ?`, run.ID); err != nil {
		return fmt.Errorf("state: reset task rows for %q: %w", run.ID, err)
	}
	stmt, err := tx.PrepareContext(ctx, `INSERT INTO tasks (run_id, id, state, artifacts, attempts, payload)
		VALUES (?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return fmt.Errorf("state: prepare task insert: %w", err)
	}
	defer stmt.Close()
	for _, task := range run.Tasks {
		taskPayload, err := json.Marshal(task)
		if err != nil {
			return fmt.Errorf("state: encode task %q: %w", task.ID, err)
		}
		if _, err := stmt.ExecContext(ctx, run.ID, task.ID, string(task.State),
			encodeArtifacts(task.Artifacts), task.Attempts, string(taskPayload)); err != nil {
			return fmt.Errorf("state: save task %q: %w", task.ID, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("state: commit save run %q: %w", run.ID, err)
	}
	return nil
}

// ListRuns returns run ids newest first. created_at is the primary ordering;
// rowid breaks ties (two runs saved in the same second) in insertion order.
func (s *sqliteStore) ListRuns(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id FROM runs ORDER BY created_at DESC, rowid DESC`)
	if err != nil {
		return nil, fmt.Errorf("state: list runs: %w", err)
	}
	defer rows.Close()
	ids := make([]string, 0, 8)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("state: list runs: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("state: list runs: %w", err)
	}
	return ids, nil
}

// AppendEvent assigns the next sequence number for runID's tail and returns
// it. Sequence allocation happens inside a synchronous INSERT, so concurrent
// appenders never see the same seq.
func (s *sqliteStore) AppendEvent(ctx context.Context, e *core.Event) (int64, error) {
	if e == nil {
		return 0, fmt.Errorf("state: event is required")
	}
	if e.TS == "" {
		e.TS = time.Now().Format(time.RFC3339)
	}
	var taskID any
	if e.TaskID != "" {
		taskID = e.TaskID
	}
	res, err := s.db.ExecContext(ctx, `INSERT INTO events (run_id, ts, kind, task_id, message)
		VALUES (?, ?, ?, ?, ?)`, e.RunID, e.TS, e.Kind, taskID, e.Message)
	if err != nil {
		return 0, fmt.Errorf("state: append event %q: %w", e.Kind, err)
	}
	seq, err := res.LastInsertId()
	if err != nil {
		return 0, fmt.Errorf("state: event sequence: %w", err)
	}
	e.Seq = seq
	return seq, nil
}

// EventsSince returns events with seq > after in ascending order; an unknown
// run or a too-new cursor simply yields an empty slice.
func (s *sqliteStore) EventsSince(ctx context.Context, runID string, after int64) ([]*core.Event, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT seq, run_id, ts, kind, task_id, message
		FROM events WHERE run_id = ? AND seq > ? ORDER BY seq ASC`, runID, after)
	if err != nil {
		return nil, fmt.Errorf("state: events since %d: %w", after, err)
	}
	defer rows.Close()
	events := make([]*core.Event, 0)
	for rows.Next() {
		var (
			event  core.Event
			taskID sql.NullString
		)
		if err := rows.Scan(&event.Seq, &event.RunID, &event.TS, &event.Kind, &taskID, &event.Message); err != nil {
			return nil, fmt.Errorf("state: scan event: %w", err)
		}
		if taskID.Valid {
			event.TaskID = taskID.String
		}
		events = append(events, &event)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("state: events since %d: %w", after, err)
	}
	return events, nil
}

// encodeArtifacts stores the artifacts column as JSON, matching the JSON
// payload of core.Task; an empty slice keeps '[]' rather than 'null'.
func encodeArtifacts(a []string) string {
	if len(a) == 0 {
		return "[]"
	}
	b, err := json.Marshal(a)
	if err != nil {
		return "[]"
	}
	return string(b)
}
