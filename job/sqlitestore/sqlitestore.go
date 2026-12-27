// Package sqlitestore implements the job store over SQLite.
//
// The package owns one schema, applied through the sqlite package's
// migration runner, so the ledger records what ran and a second run changes
// nothing. Reads go through the read pool and every write goes through the
// single write connection. Concurrent writes coalesce into one transaction
// and report completion only after Commit returns, so durability holds under
// synchronous FULL.
package sqlitestore

import (
	"context"
	"database/sql"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nrynss/keel/job"
	"github.com/nrynss/keel/sqlite"
	moderncsqlite "modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// schemaNamespace is the migration ledger namespace this package owns. It
// shares the database file with every other namespace without colliding,
// because each keeps its own ledger.
const schemaNamespace = "job"

//go:embed migrations/*.sql
var migrations embed.FS

// selectColumns is the column list every read shares, in the order
// scanRecord decodes it.
const selectColumns = `SELECT id, kind, status, attempt, parent_id, root_id, progress, result, error, error_code, error_detail, updated_at FROM jobs`

// ErrInvalid is returned by Open for unusable configuration, such as a nil
// database.
var ErrInvalid = errors.New("sqlitestore: invalid config")

// ErrChainActive is returned by Delete when an attempt chain still holds a
// running or queued row. Erasure never destroys live work, so the caller
// finishes or cancels the job first. PruneFinished does not return this
// sentinel: it skips such chains silently and leaves them for a later
// cutoff, once their newest row is terminal and old enough.
var ErrChainActive = errors.New("sqlitestore: job chain is still active")

// errBatchAborted is returned to callers when a commit batch unwinds before
// completing normally.
var errBatchAborted = errors.New("sqlitestore: batch aborted")

// Config configures Open.
type Config struct {
	// DB is the open database the store writes through. It must not be
	// nil, and this package never closes it.
	DB *sqlite.DB
	// Namespace overrides the migration ledger namespace. Empty means the
	// one this package owns, which lets two stores share one file.
	Namespace string
}

// writeQueue holds the single-writer batch state behind a pointer so Store
// stays comparable.
type writeQueue struct {
	mu      sync.Mutex
	writing bool
	pending []*writeOp
}

// Store is the job store over one database. Create it with Open, because the
// zero value has no database. Store is safe for concurrent use.
type Store struct {
	db    *sqlite.DB
	queue *writeQueue
}

// Open applies the job schema to cfg.DB and returns the store. The schema
// arrives as ordered SQL files, so the migration runner owns what ran and
// records each file once.
func Open(ctx context.Context, cfg Config) (*Store, error) {
	if cfg.DB == nil {
		return nil, fmt.Errorf("sqlitestore: open: %w: nil db", ErrInvalid)
	}
	namespace := cfg.Namespace
	if namespace == "" {
		namespace = schemaNamespace
	}
	schema, err := fs.Sub(migrations, "migrations")
	if err != nil {
		return nil, fmt.Errorf("sqlitestore: open: %w", err)
	}
	if err := sqlite.Migrate(ctx, cfg.DB, namespace, schema); err != nil {
		return nil, fmt.Errorf("sqlitestore: open: %w", err)
	}
	return &Store{db: cfg.DB, queue: &writeQueue{}}, nil
}

// Create stores rec. It records the job's identity, its lineage, its status
// and its latest progress snapshot, so a racing read finds the record.
func (s *Store) Create(ctx context.Context, rec job.Record) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("sqlitestore: create %s: %w", rec.ID, err)
	}
	progress, err := encodeProgress(rec.Progress)
	if err != nil {
		return fmt.Errorf("sqlitestore: create %s: %w", rec.ID, err)
	}
	op := newWriteOp(writeCreate, rec.ID, rec, progress, errorText(rec.Err), time.Time{})
	_, err = s.enqueue(ctx, op)
	return err
}

// Begin marks a queued record as running. It updates Status and UpdatedAt,
// called once when the attempt starts, and reports ErrUnknownJob for an id it
// does not hold.
func (s *Store) Begin(ctx context.Context, rec job.Record) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("sqlitestore: update %s: %w", rec.ID, err)
	}
	op := newWriteOp(writeBegin, rec.ID, rec, "", "", time.Time{})
	_, err := s.enqueue(ctx, op)
	return err
}

// SetProgress records the job's latest progress snapshot. It reads ID,
// Progress and UpdatedAt, and reports ErrUnknownJob for an id it does not
// hold.
func (s *Store) SetProgress(ctx context.Context, rec job.Record) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("sqlitestore: update %s: %w", rec.ID, err)
	}
	progress, err := encodeProgress(rec.Progress)
	if err != nil {
		return fmt.Errorf("sqlitestore: set progress %s: %w", rec.ID, err)
	}
	op := newWriteOp(writeSetProgress, rec.ID, rec, progress, "", time.Time{})
	_, err = s.enqueue(ctx, op)
	return err
}

// Finish records the job's terminal state. It updates Status, Data, Err,
// Code, Detail and UpdatedAt, keeps the Kind and lineage Create stored, and
// reports ErrUnknownJob for an id it does not hold.
func (s *Store) Finish(ctx context.Context, rec job.Record) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("sqlitestore: update %s: %w", rec.ID, err)
	}
	op := newWriteOp(writeFinish, rec.ID, rec, "", errorText(rec.Err), time.Time{})
	_, err := s.enqueue(ctx, op)
	return err
}

// Get returns the record stored under id. A missing row reports
// ErrUnknownJob, which a caller classifies with errors.Is.
func (s *Store) Get(ctx context.Context, id string) (job.Record, error) {
	return scanRecord(s.db.Reader().QueryRowContext(ctx, selectColumns+` WHERE id = ?`, id), "job "+id)
}

// Unfinished returns every record that has not reached a terminal state,
// oldest first, so a restart can interrupt a running record and queue a queued
// one again.
func (s *Store) Unfinished(ctx context.Context) ([]job.Record, error) {
	rows, err := s.db.Reader().QueryContext(ctx,
		selectColumns+` WHERE status IN (?, ?) ORDER BY updated_at, id`,
		string(job.StatusRunning), string(job.StatusQueued))
	if err != nil {
		return nil, fmt.Errorf("sqlitestore: unfinished: %w", err)
	}
	return scanRecords(rows, "unfinished")
}

// Attempts returns every recorded attempt of the logical job id belongs to,
// oldest first. An unknown id reports ErrUnknownJob.
func (s *Store) Attempts(ctx context.Context, id string) ([]job.Record, error) {
	var root string
	err := s.db.Reader().QueryRowContext(ctx, `SELECT root_id FROM jobs WHERE id = ?`, id).Scan(&root)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("sqlitestore: attempts %s: %w", id, job.ErrUnknownJob)
	}
	if err != nil {
		return nil, fmt.Errorf("sqlitestore: attempts %s: %w", id, err)
	}
	rows, err := s.db.Reader().QueryContext(ctx,
		selectColumns+` WHERE root_id = ? ORDER BY attempt, id`, root)
	if err != nil {
		return nil, fmt.Errorf("sqlitestore: attempts %s: %w", id, err)
	}
	return scanRecords(rows, "attempts "+id)
}

// Delete removes one finished record and every row of its attempt chain:
// all rows sharing the named row's root_id, including the named row. It
// refuses with ErrChainActive while any row of the chain is running or
// queued, and reports ErrUnknownJob for an id the store does not hold, so
// deleting an already deleted chain answers ErrUnknownJob again. An
// erase.Target maps that unknown-id answer to erase.ErrGone without
// importing this package.
func (s *Store) Delete(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("sqlitestore: delete %s: %w", id, err)
	}
	op := newWriteOp(writeDelete, id, job.Record{}, "", "", time.Time{})
	_, err := s.enqueue(ctx, op)
	return err
}

// PruneFinished removes every attempt chain in which no row is running or
// queued and the newest updated_at is before before, and returns the number
// of chains removed. The schema keeps no finish timestamp, and Finish writes
// updated_at last, so the newest updated_at in a terminal chain is the
// moment it finished. A chain still holding a running or queued row is
// skipped silently and left for a later cutoff. The work is one bounded
// listing and one delete, never a scan in Go loops, so a periodic prune
// costs the same as any other indexed pass.
func (s *Store) PruneFinished(ctx context.Context, before time.Time) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, fmt.Errorf("sqlitestore: prune finished: %w", err)
	}
	op := newWriteOp(writePrune, "", job.Record{}, "", "", before)
	return s.enqueue(ctx, op)
}

// writeKind identifies the SQL statement sequence a writeOp executes.
type writeKind int8

const (
	writeCreate writeKind = iota
	writeBegin
	writeSetProgress
	writeFinish
	writeDelete
	writePrune
)

// op states coordinate cancellation and leader handoff without storing a
// context.Context inside writeOp.
const (
	stateQueued int32 = iota
	stateRunning
	stateElected
	stateCanceled
)

// agedChainsSQL selects every chain whose newest row is terminal and older
// than the cutoff. Finish writes updated_at last, so MAX(updated_at) is the
// finish moment of a terminal chain.
const agedChainsSQL = `SELECT root_id FROM jobs GROUP BY root_id
	HAVING MAX(CASE WHEN status IN ('running', 'queued') THEN 1 ELSE 0 END) = 0
	     AND MAX(updated_at) < ?`

// writeOp holds one mutating request queued for a commit batch.
// No context.Context is stored here. Each caller watches its own context and
// coordinates through state.
type writeOp struct {
	kind    writeKind
	id      string
	rec     job.Record
	prog    string
	errText string
	before  time.Time

	state   atomic.Int32
	done    chan struct{}
	elected chan struct{}

	// count and err are written by the leader before closing done.
	count int
	err   error
}

// newWriteOp builds a queued writeOp with pre-encoded fields so caller code
// never runs inside the leader's transaction.
func newWriteOp(kind writeKind, id string, rec job.Record, prog, errText string, before time.Time) *writeOp {
	return &writeOp{
		kind:    kind,
		id:      id,
		rec:     rec,
		prog:    prog,
		errText: errText,
		before:  before,
		done:    make(chan struct{}),
		elected: make(chan struct{}),
	}
}

// enqueue submits op to the single-writer group commit queue and waits for
// its outcome. When no leader is active, the caller becomes the leader and
// drains the current queue itself.
func (s *Store) enqueue(ctx context.Context, op *writeOp) (int, error) {
	s.queue.mu.Lock()
	if !s.queue.writing {
		s.queue.writing = true
		s.queue.mu.Unlock()
		s.drain(ctx, op)
		return op.count, op.err
	}
	s.queue.pending = append(s.queue.pending, op)
	s.queue.mu.Unlock()

	select {
	case <-op.done:
		return op.count, op.err
	case <-op.elected:
		s.drain(ctx, op)
		return op.count, op.err
	case <-ctx.Done():
		if op.state.CompareAndSwap(stateQueued, stateCanceled) {
			s.removePending(op)
			return 0, wrapOpError(op, ctx.Err())
		}
		select {
		case <-op.done:
			return op.count, op.err
		case <-op.elected:
			s.drain(ctx, op)
			return op.count, op.err
		}
	}
}

// removePending drops op from s.queue.pending when it has not been claimed yet.
func (s *Store) removePending(op *writeOp) {
	s.queue.mu.Lock()
	defer s.queue.mu.Unlock()
	for i, p := range s.queue.pending {
		if p == op {
			copy(s.queue.pending[i:], s.queue.pending[i+1:])
			s.queue.pending[len(s.queue.pending)-1] = nil
			s.queue.pending = s.queue.pending[:len(s.queue.pending)-1]
			return
		}
	}
}

// drain commits leaderOp together with every queued follower in one
// transaction, then hands leadership to the next live follower.
func (s *Store) drain(leaderCtx context.Context, leaderOp *writeOp) {
	// Defer handOff so a panic never leaves s.queue.writing stuck true.
	defer s.handOff()

	if err := leaderCtx.Err(); err != nil {
		failOp(leaderOp, err)
		close(leaderOp.done)
		return
	}

	s.queue.mu.Lock()
	batch := s.queue.pending
	s.queue.pending = nil
	s.queue.mu.Unlock()

	live := make([]*writeOp, 1, 1+len(batch))
	live[0] = leaderOp
	for _, op := range batch {
		if op.state.Load() == stateCanceled {
			close(op.done)
			continue
		}
		live = append(live, op)
	}

	s.execBatch(leaderCtx, leaderOp, live)
}

// handOff passes leadership to the first live follower in s.queue.pending, or
// clears s.queue.writing when no live follower remains.
func (s *Store) handOff() {
	s.queue.mu.Lock()
	defer s.queue.mu.Unlock()
	for i := 0; i < len(s.queue.pending); i++ {
		next := s.queue.pending[i]
		s.queue.pending[i] = nil
		if next.state.CompareAndSwap(stateQueued, stateElected) {
			s.queue.pending = s.queue.pending[i+1:]
			if len(s.queue.pending) == 0 {
				s.queue.pending = nil
			}
			close(next.elected)
			return
		}
	}
	s.queue.pending = nil
	s.queue.writing = false
}

// execBatch runs live inside one BEGIN IMMEDIATE transaction and closes each
// op.done channel only after Commit or Rollback returns.
func (s *Store) execBatch(leaderCtx context.Context, leaderOp *writeOp, live []*writeOp) {
	completed := false
	var pendingCommit []*writeOp
	var dirtyLogical []*writeOp

	// Registered before tx.Rollback so LIFO order rolls back or commits
	// before failing aborted ops and waking waiting callers.
	defer func() {
		if !completed {
			for _, prior := range pendingCommit {
				failOp(prior, errBatchAborted)
			}
			for _, dirty := range dirtyLogical {
				failOp(dirty, errBatchAborted)
			}
			for _, op := range live {
				owned := op == leaderOp ||
					op.state.CompareAndSwap(stateQueued, stateRunning) ||
					op.state.Load() == stateRunning
				if owned && op.err == nil {
					failOp(op, errBatchAborted)
				}
			}
		}
		for _, op := range live {
			close(op.done)
		}
	}()

	txCtx := context.Background()
	if len(live) == 1 {
		txCtx = leaderCtx
	}

	tx, err := s.db.BeginWrite(txCtx)
	if err != nil {
		for _, op := range live {
			if op == leaderOp || op.state.CompareAndSwap(stateQueued, stateRunning) {
				failOp(op, err)
			}
		}
		completed = true
		return
	}
	defer func() { _ = tx.Rollback() }() // a committed transaction rolls back to a no-op

	pendingCommit = make([]*writeOp, 0, len(live))
	for i, op := range live {
		if op == leaderOp {
			if err := leaderCtx.Err(); err != nil {
				failOp(op, err)
				continue
			}
		} else if !op.state.CompareAndSwap(stateQueued, stateRunning) {
			continue
		}

		count, logical, err := execOp(txCtx, tx, op)
		if err != nil {
			if logical {
				op.err = wrapOpError(op, err)
				// A logical error after uncommitted writes may reflect
				// those writes, so overwrite it if the batch rolls back.
				if len(pendingCommit) > 0 {
					dirtyLogical = append(dirtyLogical, op)
				}
				continue
			}
			failOp(op, err)
			for _, prior := range pendingCommit {
				failOp(prior, err)
			}
			for _, dirty := range dirtyLogical {
				failOp(dirty, err)
			}
			for _, rem := range live[i+1:] {
				if rem.state.CompareAndSwap(stateQueued, stateRunning) {
					failOp(rem, err)
				}
			}
			completed = true
			return
		}
		op.count = count
		pendingCommit = append(pendingCommit, op)
	}

	if len(pendingCommit) == 0 {
		completed = true
		return
	}
	if err := tx.Commit(); err != nil {
		for _, prior := range pendingCommit {
			failOp(prior, err)
		}
		for _, dirty := range dirtyLogical {
			failOp(dirty, err)
		}
	}
	completed = true
}

// failOp clears any uncommitted count and records the wrapped error on op.
func failOp(op *writeOp, err error) {
	op.count = 0
	op.err = wrapOpError(op, err)
}

// execOp runs one writeOp against tx. It returns logical=true when the error
// belongs to this operation alone and leaves tx usable for sibling writes.
func execOp(ctx context.Context, tx *sql.Tx, op *writeOp) (int, bool, error) {
	switch op.kind {
	case writeCreate:
		_, err := tx.ExecContext(ctx,
			`INSERT INTO jobs (id, kind, status, attempt, parent_id, root_id, progress, result, error, error_code, error_detail, updated_at)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			op.rec.ID, op.rec.Kind, string(op.rec.Status), op.rec.Attempt, op.rec.ParentID, op.rec.RootID,
			op.prog, op.rec.Data, op.errText, op.rec.Code, string(op.rec.Detail), op.rec.UpdatedAt.UnixNano())
		if err != nil {
			return 0, isConstraintError(err), err
		}
		return 0, false, nil

	case writeBegin:
		return execUpdate(ctx, tx,
			`UPDATE jobs SET status = ?, updated_at = ? WHERE id = ?`,
			string(op.rec.Status), op.rec.UpdatedAt.UnixNano(), op.rec.ID)

	case writeSetProgress:
		return execUpdate(ctx, tx,
			`UPDATE jobs SET progress = ?, updated_at = ? WHERE id = ?`,
			op.prog, op.rec.UpdatedAt.UnixNano(), op.rec.ID)

	case writeFinish:
		return execUpdate(ctx, tx,
			`UPDATE jobs SET status = ?, result = ?, error = ?, error_code = ?, error_detail = ?, updated_at = ? WHERE id = ?`,
			string(op.rec.Status), op.rec.Data, op.errText, op.rec.Code, string(op.rec.Detail), op.rec.UpdatedAt.UnixNano(), op.rec.ID)

	case writeDelete:
		var root string
		if err := tx.QueryRowContext(ctx, `SELECT root_id FROM jobs WHERE id = ?`, op.id).Scan(&root); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return 0, true, job.ErrUnknownJob
			}
			return 0, false, err
		}
		var active int
		if err := tx.QueryRowContext(ctx,
			`SELECT EXISTS (SELECT 1 FROM jobs WHERE root_id = ? AND status IN (?, ?))`,
			root, string(job.StatusRunning), string(job.StatusQueued)).Scan(&active); err != nil {
			return 0, false, err
		}
		if active != 0 {
			return 0, true, ErrChainActive
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM jobs WHERE root_id = ?`, root); err != nil {
			return 0, false, err
		}
		return 0, false, nil

	case writePrune:
		cutoff := op.before.UnixNano()
		var chains int
		if err := tx.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM (`+agedChainsSQL+`)`, cutoff).Scan(&chains); err != nil {
			return 0, false, err
		}
		if chains == 0 {
			return 0, false, nil
		}
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM jobs WHERE root_id IN (`+agedChainsSQL+`)`, cutoff); err != nil {
			return 0, false, err
		}
		return chains, false, nil

	default:
		return 0, false, ErrInvalid
	}
}

// execUpdate runs one update and treats zero affected rows as ErrUnknownJob.
func execUpdate(ctx context.Context, tx *sql.Tx, query string, args ...any) (int, bool, error) {
	res, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, isConstraintError(err), err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, false, err
	}
	if n == 0 {
		return 0, true, job.ErrUnknownJob
	}
	return 0, false, nil
}

// isConstraintError reports whether err carries SQLite primary code
// SQLITE_CONSTRAINT. Extended codes keep the primary code in the low byte.
func isConstraintError(err error) bool {
	var driverErr *moderncsqlite.Error
	return errors.As(err, &driverErr) && driverErr.Code()&0xff == sqlite3.SQLITE_CONSTRAINT
}

// wrapOpError attaches the method prefix to err.
func wrapOpError(op *writeOp, err error) error {
	switch op.kind {
	case writeCreate:
		return fmt.Errorf("sqlitestore: create %s: %w", op.id, err)
	case writeBegin, writeSetProgress, writeFinish:
		return fmt.Errorf("sqlitestore: update %s: %w", op.id, err)
	case writeDelete:
		return fmt.Errorf("sqlitestore: delete %s: %w", op.id, err)
	case writePrune:
		return fmt.Errorf("sqlitestore: prune finished: %w", err)
	default:
		return fmt.Errorf("sqlitestore: write: %w", err)
	}
}

// rowScanner is the Scan subset shared by *sql.Row and *sql.Rows, so one
// decode serves the single-row and the listing read.
type rowScanner interface {
	Scan(dest ...any) error
}

// scanRecords decodes every row of a listing read.
func scanRecords(rows *sql.Rows, what string) ([]job.Record, error) {
	defer rows.Close()
	var out []job.Record
	for rows.Next() {
		rec, err := scanRecord(rows, what)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlitestore: %s: %w", what, err)
	}
	return out, nil
}

// scanRecord decodes one row. This package wrote every column, so a decode
// failure other than a missing row is corruption and keeps its own cause.
func scanRecord(row rowScanner, what string) (job.Record, error) {
	var (
		rec       job.Record
		status    string
		progress  string
		errText   string
		errCode   string
		errDetail string
		updatedAt int64
	)
	err := row.Scan(&rec.ID, &rec.Kind, &status, &rec.Attempt, &rec.ParentID, &rec.RootID,
		&progress, &rec.Data, &errText, &errCode, &errDetail, &updatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return job.Record{}, fmt.Errorf("sqlitestore: %s: %w", what, job.ErrUnknownJob)
	}
	if err != nil {
		return job.Record{}, fmt.Errorf("sqlitestore: %s: %w", what, err)
	}
	rec.Status = job.Status(status)
	if err := decodeProgress(progress, &rec.Progress); err != nil {
		return job.Record{}, fmt.Errorf("sqlitestore: %s: %w", what, err)
	}
	if errText != "" {
		rec.Err = errors.New(errText)
	}
	rec.Code = errCode
	if errDetail != "" {
		rec.Detail = json.RawMessage(errDetail)
	}
	rec.UpdatedAt = time.Unix(0, updatedAt)
	return rec, nil
}

// encodeProgress renders a snapshot as JSON text for its column.
func encodeProgress(p job.Progress) (string, error) {
	b, err := json.Marshal(p)
	if err != nil {
		return "", fmt.Errorf("encode progress: %w", err)
	}
	return string(b), nil
}

// decodeProgress reads a snapshot back. An empty column means no snapshot
// was recorded, which is the zero Progress.
func decodeProgress(s string, p *job.Progress) error {
	if s == "" {
		return nil
	}
	if err := json.Unmarshal([]byte(s), p); err != nil {
		return fmt.Errorf("decode progress: %w", err)
	}
	return nil
}

// errorText returns an error's message, or the empty string for a nil error.
func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
