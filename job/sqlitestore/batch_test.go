package sqlitestore

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nrynss/keel/job"
	"github.com/nrynss/keel/sqlite"
)

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func openTestDB(t *testing.T, path string, busyTimeout time.Duration) *sqlite.DB {
	t.Helper()
	db, err := sqlite.Open(t.Context(), sqlite.Config{
		Path:        path,
		BusyTimeout: busyTimeout,
		Logger:      quietLogger(),
	})
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close db: %v", err)
		}
	})
	return db
}

func openBatchStore(t *testing.T, busyTimeout time.Duration) (*Store, *sqlite.DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "jobs.db")
	db := openTestDB(t, path, busyTimeout)
	store, err := Open(t.Context(), Config{DB: db})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return store, db, path
}

func openFreshStore(t *testing.T, path string) *Store {
	t.Helper()
	db := openTestDB(t, path, 0)
	store, err := Open(t.Context(), Config{DB: db})
	if err != nil {
		t.Fatalf("Open fresh store: %v", err)
	}
	return store
}

func newRunning(id, kind string, at time.Time) job.Record {
	return job.Record{
		ID:        id,
		Kind:      kind,
		Status:    job.StatusRunning,
		Attempt:   1,
		RootID:    id,
		UpdatedAt: at,
	}
}

func (s *Store) isWriting() bool {
	s.queue.mu.Lock()
	defer s.queue.mu.Unlock()
	return s.queue.writing
}

func (s *Store) pendingLen() int {
	s.queue.mu.Lock()
	defer s.queue.mu.Unlock()
	return len(s.queue.pending)
}

func waitFor(t *testing.T, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

// walCommitFrames counts commit frames in path's WAL file matching the
// current header salt. SQLite marks each commit frame with a non-zero dbSize.
func walCommitFrames(t *testing.T, path string) int {
	t.Helper()
	data, err := os.ReadFile(path + "-wal")
	if errors.Is(err, os.ErrNotExist) || len(data) < 32 {
		return 0
	}
	if err != nil {
		t.Fatalf("read wal: %v", err)
	}
	pageSize := int(binary.BigEndian.Uint32(data[8:12]))
	if pageSize <= 0 {
		return 0
	}
	salt1 := binary.BigEndian.Uint32(data[16:20])
	salt2 := binary.BigEndian.Uint32(data[20:24])
	frameSize := 24 + pageSize
	commits := 0
	for off := 32; off+frameSize <= len(data); off += frameSize {
		if binary.BigEndian.Uint32(data[off+8:off+12]) != salt1 ||
			binary.BigEndian.Uint32(data[off+12:off+16]) != salt2 {
			continue
		}
		if binary.BigEndian.Uint32(data[off+4:off+8]) != 0 {
			commits++
		}
	}
	return commits
}

// TestGroupCommitCoalescesWrites verifies that concurrent writes blocked
// behind an active writer coalesce into one follower transaction on disk.
func TestGroupCommitCoalescesWrites(t *testing.T) {
	store, _, path := openBatchStore(t, 5*time.Second)
	blocker := openTestDB(t, path, 5*time.Second)
	now := time.Unix(1700000000, 0)

	// Force one prior write so the WAL header exists before measuring.
	if err := store.Create(t.Context(), newRunning("seed", "batch", now)); err != nil {
		t.Fatalf("seed Create: %v", err)
	}
	before := walCommitFrames(t, path)

	tx, err := blocker.BeginWrite(t.Context())
	if err != nil {
		t.Fatalf("blocker BeginWrite: %v", err)
	}
	released := false
	defer func() {
		if !released {
			_ = tx.Rollback() // release lock if test fails early
		}
	}()

	const followers = 7
	errs := make(chan error, 1+followers)
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		errs <- store.Create(t.Context(), newRunning("leader", "batch", now))
	}()
	waitFor(t, "leader blocked on write lock", store.isWriting)

	for i := range followers {
		id := fmt.Sprintf("follower-%d", i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- store.Create(t.Context(), newRunning(id, "batch", now))
		}()
	}
	waitFor(t, "all followers queued", func() bool {
		return store.pendingLen() == followers
	})

	released = true
	if err := tx.Rollback(); err != nil {
		t.Fatalf("blocker Rollback: %v", err)
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Create failed: %v", err)
		}
	}

	delta := walCommitFrames(t, path) - before
	if delta > 2 {
		t.Errorf("WAL commit frames delta = %d for %d writes, want <= 2", delta, 1+followers)
	}
	if store.isWriting() {
		t.Errorf("store.writing remained true after drain")
	}

	fresh := openFreshStore(t, path)
	for _, id := range []string{"seed", "leader", "follower-0", "follower-1", "follower-2", "follower-3", "follower-4", "follower-5", "follower-6"} {
		if _, err := fresh.Get(t.Context(), id); err != nil {
			t.Errorf("fresh Get %s: %v", id, err)
		}
	}
}

// TestGroupCommitIsolatesLogicalErrors verifies that constraint, unknown-job,
// and active-chain errors fail only their own caller while sibling writes in
// the same batch commit durably.
func TestGroupCommitIsolatesLogicalErrors(t *testing.T) {
	store, _, path := openBatchStore(t, 5*time.Second)
	blocker := openTestDB(t, path, 5*time.Second)

	old := time.Unix(1700000000, 0)
	freshTime := time.Unix(1700001000, 0)
	cutoff := time.Unix(1700000500, 0)

	seed := []job.Record{
		newRunning("existing", "batch", freshTime),
		newRunning("active", "batch", freshTime),
		newRunning("done-del", "batch", freshTime),
		newRunning("upd-ok", "batch", freshTime),
		newRunning("prog-ok", "batch", freshTime),
		newRunning("fin-ok", "batch", freshTime),
		newRunning("aged", "batch", old),
	}
	seed[2].Status = job.StatusDone
	seed[3].Status = job.StatusQueued
	seed[6].Status = job.StatusDone
	for _, rec := range seed {
		if err := store.Create(t.Context(), rec); err != nil {
			t.Fatalf("seed Create %s: %v", rec.ID, err)
		}
	}
	before := walCommitFrames(t, path)

	tx, err := blocker.BeginWrite(t.Context())
	if err != nil {
		t.Fatalf("blocker BeginWrite: %v", err)
	}
	released := false
	defer func() {
		if !released {
			_ = tx.Rollback() // release lock if test fails early
		}
	}()

	var wg sync.WaitGroup
	var (
		leaderErr    error
		good1Err     error
		dupErr       error
		beginMissErr error
		beginOkErr   error
		progOkErr    error
		progMissErr  error
		finOkErr     error
		finMissErr   error
		delMissErr   error
		delActiveErr error
		delDoneErr   error
		pruneCount   int
		pruneErr     error
		good2Err     error
	)

	wg.Add(1)
	go func() {
		defer wg.Done()
		leaderErr = store.Create(t.Context(), newRunning("leader", "batch", freshTime))
	}()
	waitFor(t, "leader blocked", store.isWriting)

	tasks := []func(){
		func() { good1Err = store.Create(t.Context(), newRunning("good-1", "batch", freshTime)) },
		func() { dupErr = store.Create(t.Context(), newRunning("existing", "batch", freshTime)) },
		func() {
			beginMissErr = store.Begin(t.Context(), job.Record{ID: "no-such", Status: job.StatusRunning, UpdatedAt: freshTime})
		},
		func() {
			beginOkErr = store.Begin(t.Context(), job.Record{ID: "upd-ok", Status: job.StatusRunning, UpdatedAt: freshTime.Add(time.Second)})
		},
		func() {
			progOkErr = store.SetProgress(t.Context(), job.Record{ID: "prog-ok", Progress: job.Progress{Stage: "mid"}, UpdatedAt: freshTime.Add(time.Second)})
		},
		func() {
			progMissErr = store.SetProgress(t.Context(), job.Record{ID: "no-such", Progress: job.Progress{Stage: "mid"}, UpdatedAt: freshTime})
		},
		func() {
			finOkErr = store.Finish(t.Context(), job.Record{ID: "fin-ok", Status: job.StatusDone, Data: []byte("ok"), UpdatedAt: freshTime.Add(time.Second)})
		},
		func() {
			finMissErr = store.Finish(t.Context(), job.Record{ID: "no-such", Status: job.StatusDone, UpdatedAt: freshTime})
		},
		func() { delMissErr = store.Delete(t.Context(), "no-such") },
		func() { delActiveErr = store.Delete(t.Context(), "active") },
		func() { delDoneErr = store.Delete(t.Context(), "done-del") },
		func() { pruneCount, pruneErr = store.PruneFinished(t.Context(), cutoff) },
		func() { good2Err = store.Create(t.Context(), newRunning("good-2", "batch", freshTime)) },
	}
	for _, fn := range tasks {
		wg.Add(1)
		go func(f func()) {
			defer wg.Done()
			f()
		}(fn)
	}
	waitFor(t, "all mixed followers queued", func() bool {
		return store.pendingLen() == len(tasks)
	})

	released = true
	if err := tx.Rollback(); err != nil {
		t.Fatalf("blocker Rollback: %v", err)
	}
	wg.Wait()

	if leaderErr != nil {
		t.Errorf("leader Create: %v", leaderErr)
	}
	if good1Err != nil || good2Err != nil {
		t.Errorf("sibling Create errs: good1=%v good2=%v", good1Err, good2Err)
	}
	if !isConstraintError(dupErr) {
		t.Errorf("duplicate Create err = %v, want SQLITE_CONSTRAINT", dupErr)
	}
	for name, got := range map[string]error{
		"beginMiss": beginMissErr,
		"progMiss":  progMissErr,
		"finMiss":   finMissErr,
		"delMiss":   delMissErr,
	} {
		if !errors.Is(got, job.ErrUnknownJob) {
			t.Errorf("%s err = %v, want ErrUnknownJob", name, got)
		}
	}
	if !errors.Is(delActiveErr, ErrChainActive) {
		t.Errorf("delActive err = %v, want ErrChainActive", delActiveErr)
	}
	for name, got := range map[string]error{
		"beginOk": beginOkErr,
		"progOk":  progOkErr,
		"finOk":   finOkErr,
		"delDone": delDoneErr,
		"prune":   pruneErr,
	} {
		if got != nil {
			t.Errorf("%s err = %v, want nil", name, got)
		}
	}
	if pruneCount != 1 {
		t.Errorf("pruneCount = %d, want 1", pruneCount)
	}

	delta := walCommitFrames(t, path) - before
	if delta > 2 {
		t.Errorf("WAL commit frames delta = %d, want <= 2", delta)
	}

	fresh := openFreshStore(t, path)
	for _, id := range []string{"leader", "good-1", "good-2", "existing", "active"} {
		if _, err := fresh.Get(t.Context(), id); err != nil {
			t.Errorf("fresh Get %s: %v", id, err)
		}
	}
	for _, id := range []string{"done-del", "aged"} {
		if _, err := fresh.Get(t.Context(), id); !errors.Is(err, job.ErrUnknownJob) {
			t.Errorf("fresh Get %s = %v, want ErrUnknownJob", id, err)
		}
	}
	if got, err := fresh.Get(t.Context(), "upd-ok"); err != nil || got.Status != job.StatusRunning {
		t.Errorf("fresh Get upd-ok = %+v, %v, want running", got, err)
	}
	if got, err := fresh.Get(t.Context(), "prog-ok"); err != nil || got.Progress.Stage != "mid" {
		t.Errorf("fresh Get prog-ok = %+v, %v, want stage mid", got, err)
	}
	if got, err := fresh.Get(t.Context(), "fin-ok"); err != nil || got.Status != job.StatusDone || string(got.Data) != "ok" {
		t.Errorf("fresh Get fin-ok = %+v, %v, want done ok", got, err)
	}
}

// TestGroupCommitConcurrentMixedOps exercises concurrent mutations and reads
// under the race detector and checks database integrity on a fresh handle.
func TestGroupCommitConcurrentMixedOps(t *testing.T) {
	store, _, path := openBatchStore(t, 5*time.Second)
	const workers = 16
	const perWorker = 8
	now := time.Unix(1700000000, 0)

	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range perWorker {
				id := fmt.Sprintf("w%d-j%d", worker, i)
				rec := newRunning(id, "mix", now.Add(time.Duration(i)*time.Second))
				rec.Status = job.StatusQueued
				if err := store.Create(t.Context(), rec); err != nil {
					t.Errorf("Create %s: %v", id, err)
					return
				}
				rec.Status = job.StatusRunning
				if err := store.Begin(t.Context(), rec); err != nil {
					t.Errorf("Begin %s: %v", id, err)
					return
				}
				rec.Progress = job.Progress{Stage: "work"}
				if err := store.SetProgress(t.Context(), rec); err != nil {
					t.Errorf("SetProgress %s: %v", id, err)
					return
				}
				if _, err := store.Get(t.Context(), id); err != nil {
					t.Errorf("Get %s: %v", id, err)
					return
				}
				rec.Status = job.StatusDone
				rec.Data = []byte(id)
				if err := store.Finish(t.Context(), rec); err != nil {
					t.Errorf("Finish %s: %v", id, err)
					return
				}
				if i%2 == 0 {
					if err := store.Delete(t.Context(), id); err != nil {
						t.Errorf("Delete %s: %v", id, err)
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()

	fresh := openFreshStore(t, path)
	var integrity string
	if err := fresh.db.Reader().QueryRowContext(t.Context(), `PRAGMA integrity_check`).Scan(&integrity); err != nil {
		t.Fatalf("integrity_check: %v", err)
	}
	if integrity != "ok" {
		t.Fatalf("integrity_check = %q, want ok", integrity)
	}
	for w := range workers {
		for i := range perWorker {
			id := fmt.Sprintf("w%d-j%d", w, i)
			got, err := fresh.Get(t.Context(), id)
			if i%2 == 0 {
				if !errors.Is(err, job.ErrUnknownJob) {
					t.Errorf("Get deleted %s = %v, want ErrUnknownJob", id, err)
				}
				continue
			}
			if err != nil || got.Status != job.StatusDone || string(got.Data) != id {
				t.Errorf("Get kept %s = %+v, %v, want done %q", id, got, err, id)
			}
		}
	}
	if pruned, err := fresh.PruneFinished(t.Context(), now.Add(time.Hour)); err != nil || pruned != workers*(perWorker/2) {
		t.Errorf("PruneFinished = %d, %v, want %d, nil", pruned, err, workers*(perWorker/2))
	}
}

// TestGroupCommitCancelBeforePickup verifies that a follower whose context
// cancels while queued returns promptly without stalling sibling writes.
func TestGroupCommitCancelBeforePickup(t *testing.T) {
	store, _, path := openBatchStore(t, 5*time.Second)
	blocker := openTestDB(t, path, 5*time.Second)
	now := time.Unix(1700000000, 0)

	tx, err := blocker.BeginWrite(t.Context())
	if err != nil {
		t.Fatalf("blocker BeginWrite: %v", err)
	}
	released := false
	defer func() {
		if !released {
			_ = tx.Rollback() // release lock if test fails early
		}
	}()

	leaderDone := make(chan error, 1)
	go func() {
		leaderDone <- store.Create(t.Context(), newRunning("leader", "cancel", now))
	}()
	waitFor(t, "leader blocked", store.isWriting)

	fCtx, fCancel := context.WithCancel(t.Context())
	canceledDone := make(chan error, 1)
	go func() {
		canceledDone <- store.Create(fCtx, newRunning("will-cancel", "cancel", now))
	}()
	waitFor(t, "canceled follower queued", func() bool {
		return store.pendingLen() == 1
	})

	staysDone := make(chan error, 1)
	go func() {
		staysDone <- store.Create(t.Context(), newRunning("stays", "cancel", now))
	}()
	waitFor(t, "healthy follower queued", func() bool {
		return store.pendingLen() == 2
	})

	fCancel()
	select {
	case err := <-canceledDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled follower err = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled follower did not return promptly while lock was held")
	}

	released = true
	if err := tx.Rollback(); err != nil {
		t.Fatalf("blocker Rollback: %v", err)
	}
	if err := <-leaderDone; err != nil {
		t.Fatalf("leader err: %v", err)
	}
	if err := <-staysDone; err != nil {
		t.Fatalf("healthy follower err: %v", err)
	}

	fresh := openFreshStore(t, path)
	for _, id := range []string{"leader", "stays"} {
		if _, err := fresh.Get(t.Context(), id); err != nil {
			t.Errorf("fresh Get %s: %v", id, err)
		}
	}
	if _, err := fresh.Get(t.Context(), "will-cancel"); !errors.Is(err, job.ErrUnknownJob) {
		t.Errorf("fresh Get will-cancel = %v, want ErrUnknownJob", err)
	}
}

// TestGroupCommitCancelSingleLeaderWhileBlocked verifies that a sole leader
// waiting on a contended write lock reports its context deadline through
// BeginWrite and clears writing state.
func TestGroupCommitCancelSingleLeaderWhileBlocked(t *testing.T) {
	store, _, path := openBatchStore(t, 300*time.Millisecond)
	blocker := openTestDB(t, path, 5*time.Second)
	now := time.Unix(1700000000, 0)

	tx, err := blocker.BeginWrite(t.Context())
	if err != nil {
		t.Fatalf("blocker BeginWrite: %v", err)
	}
	released := false
	defer func() {
		if !released {
			_ = tx.Rollback() // release lock if test fails early
		}
	}()

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	err = store.Create(ctx, newRunning("blocked-leader", "cancel", now))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("blocked leader err = %v, want context.DeadlineExceeded", err)
	}
	if store.isWriting() {
		t.Fatal("store.writing remained true after canceled leader returned")
	}

	released = true
	if err := tx.Rollback(); err != nil {
		t.Fatalf("blocker Rollback: %v", err)
	}
	if err := store.Create(t.Context(), newRunning("after-cancel", "cancel", now)); err != nil {
		t.Fatalf("Create after cancel: %v", err)
	}
}

// TestGroupCommitLeaderCancelDoesNotAbortFollower verifies that canceling a
// blocked leader hands off cleanly so a queued healthy follower commits.
func TestGroupCommitLeaderCancelDoesNotAbortFollower(t *testing.T) {
	store, _, path := openBatchStore(t, 300*time.Millisecond)
	blocker := openTestDB(t, path, 5*time.Second)
	now := time.Unix(1700000000, 0)

	tx, err := blocker.BeginWrite(t.Context())
	if err != nil {
		t.Fatalf("blocker BeginWrite: %v", err)
	}
	released := false
	defer func() {
		if !released {
			_ = tx.Rollback() // release lock if test fails early
		}
	}()

	lCtx, lCancel := context.WithCancel(t.Context())
	leaderDone := make(chan error, 1)
	go func() {
		leaderDone <- store.Create(lCtx, newRunning("canceled-leader", "cancel", now))
	}()
	waitFor(t, "leader blocked", store.isWriting)

	followerDone := make(chan error, 1)
	go func() {
		followerDone <- store.Create(t.Context(), newRunning("healthy-follower", "cancel", now))
	}()
	waitFor(t, "healthy follower queued", func() bool {
		return store.pendingLen() == 1
	})

	lCancel()
	if err := <-leaderDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled leader err = %v, want context.Canceled", err)
	}

	released = true
	if err := tx.Rollback(); err != nil {
		t.Fatalf("blocker Rollback: %v", err)
	}
	if err := <-followerDone; err != nil {
		t.Fatalf("healthy follower err: %v", err)
	}
	if store.isWriting() {
		t.Fatal("store.writing remained true after handoff")
	}

	fresh := openFreshStore(t, path)
	if _, err := fresh.Get(t.Context(), "healthy-follower"); err != nil {
		t.Errorf("fresh Get healthy-follower: %v", err)
	}
	if _, err := fresh.Get(t.Context(), "canceled-leader"); !errors.Is(err, job.ErrUnknownJob) {
		t.Errorf("fresh Get canceled-leader = %v, want ErrUnknownJob", err)
	}
}

// TestGroupCommitClosedDBEngineFault verifies that a closed database fails
// every queued caller without hanging or leaving writing stuck true.
func TestGroupCommitClosedDBEngineFault(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.db")
	db, err := sqlite.Open(t.Context(), sqlite.Config{Path: path, Logger: quietLogger()})
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	store, err := Open(t.Context(), Config{DB: db})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	now := time.Unix(1700000000, 0)
	const callers = 8
	errs := make(chan error, callers)
	var wg sync.WaitGroup
	for i := range callers {
		id := fmt.Sprintf("closed-%d", i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- store.Create(t.Context(), newRunning(id, "fault", now))
		}()
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		if err == nil {
			t.Error("expected error from closed database, got nil")
		}
	}
	if store.isWriting() {
		t.Error("store.writing remained true after closed database fault")
	}
}

// TestGroupCommitPreCanceledAndInvalidInputs verifies upfront checks reject
// canceled contexts and malformed progress before queuing.
func TestGroupCommitPreCanceledAndInvalidInputs(t *testing.T) {
	store, _, _ := openBatchStore(t, 5*time.Second)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()

	now := time.Unix(1700000000, 0)
	rec := newRunning("pre-canceled", "check", now)
	for name, err := range map[string]error{
		"Create":      store.Create(canceled, rec),
		"Begin":       store.Begin(canceled, rec),
		"SetProgress": store.SetProgress(canceled, rec),
		"Finish":      store.Finish(canceled, rec),
		"Delete":      store.Delete(canceled, rec.ID),
		"Prune":       func() error { _, e := store.PruneFinished(canceled, now); return e }(),
	} {
		if !errors.Is(err, context.Canceled) {
			t.Errorf("%s on canceled ctx = %v, want context.Canceled", name, err)
		}
	}

	bad := rec
	bad.Progress = job.Progress{Detail: json.RawMessage("{")}
	if err := store.Create(t.Context(), bad); err == nil {
		t.Error("Create with invalid progress JSON succeeded, want error")
	}
	if err := store.SetProgress(t.Context(), bad); err == nil {
		t.Error("SetProgress with invalid progress JSON succeeded, want error")
	}
	if store.isWriting() {
		t.Error("store.writing remained true after upfront errors")
	}
}

// panicOnThirdErrCtx returns nil for Create (call 1) and drain (call 2),
// then panics inside execBatch (call 3).
type panicOnThirdErrCtx struct {
	context.Context
	calls atomic.Int32
}

func (c *panicOnThirdErrCtx) Err() error {
	if c.calls.Add(1) == 3 {
		panic("injected panic inside execBatch")
	}
	return c.Context.Err()
}

// setMaxPages caps the database page count so a large row triggers SQLITE_FULL
// inside a shared batch transaction.
func setMaxPages(t *testing.T, db *sqlite.DB, maxPages int) {
	t.Helper()
	var pages int
	if err := db.Writer().QueryRowContext(t.Context(), `PRAGMA page_count`).Scan(&pages); err != nil {
		t.Fatalf("PRAGMA page_count: %v", err)
	}
	limit := pages + maxPages
	if _, err := db.Writer().ExecContext(t.Context(), fmt.Sprintf(`PRAGMA max_page_count = %d`, limit)); err != nil {
		t.Fatalf("PRAGMA max_page_count = %d: %v", limit, err)
	}
}

// enqueueWithLeader queues fns in order behind a blocked leader and releases
// blocker once all followers are waiting.
func enqueueWithLeader(t *testing.T, store *Store, blocker *sqlite.DB, now time.Time, fns ...func()) error {
	t.Helper()
	tx, err := blocker.BeginWrite(t.Context())
	if err != nil {
		t.Fatalf("blocker BeginWrite: %v", err)
	}
	released := false
	defer func() {
		if !released {
			_ = tx.Rollback() // release lock if test fails early
		}
	}()

	var wg sync.WaitGroup
	var leaderErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		leaderErr = store.Create(t.Context(), newRunning("leader", "batch", now))
	}()
	waitFor(t, "leader blocked", store.isWriting)

	// Enqueue sequentially so statement order inside the follower batch is
	// deterministic.
	for i, fn := range fns {
		want := i + 1
		wg.Add(1)
		go func(f func()) {
			defer wg.Done()
			f()
		}(fn)
		waitFor(t, fmt.Sprintf("follower %d queued", want), func() bool {
			return store.pendingLen() == want
		})
	}

	released = true
	if err := tx.Rollback(); err != nil {
		t.Fatalf("blocker Rollback: %v", err)
	}
	wg.Wait()
	return leaderErr
}

// TestGroupCommitRollbackResetsPruneCount verifies that a mid-batch engine
// fault resets PruneFinished's count to zero while leaving aged rows on disk.
func TestGroupCommitRollbackResetsPruneCount(t *testing.T) {
	store, db, path := openBatchStore(t, 5*time.Second)
	blocker := openTestDB(t, path, 5*time.Second)
	old := time.Unix(1700000000, 0)
	cutoff := time.Unix(1700000500, 0)
	now := time.Unix(1700001000, 0)

	for _, id := range []string{"aged-1", "aged-2"} {
		rec := newRunning(id, "prune", old)
		rec.Status = job.StatusDone
		if err := store.Create(t.Context(), rec); err != nil {
			t.Fatalf("seed Create %s: %v", id, err)
		}
	}
	setMaxPages(t, db, 1)

	huge := newRunning("huge-1", "prune", now)
	huge.Data = bytes.Repeat([]byte("x"), 64*1024)
	var pruneCount int
	var pruneErr, hugeErr error
	leaderErr := enqueueWithLeader(t, store, blocker, now,
		func() { pruneCount, pruneErr = store.PruneFinished(t.Context(), cutoff) },
		func() { hugeErr = store.Create(t.Context(), huge) },
	)

	if leaderErr != nil {
		t.Fatalf("leader Create: %v", leaderErr)
	}
	if hugeErr == nil {
		t.Fatal("huge Create succeeded, want SQLITE_FULL")
	}
	if pruneErr == nil || pruneCount != 0 {
		t.Fatalf("PruneFinished = (%d, %v), want (0, non-nil)", pruneCount, pruneErr)
	}

	fresh := openFreshStore(t, path)
	for _, id := range []string{"aged-1", "aged-2"} {
		if _, err := fresh.Get(t.Context(), id); err != nil {
			t.Errorf("fresh Get %s: %v, want row preserved", id, err)
		}
	}
}

// TestGroupCommitRollbackOverwritesDirtyDeleteUnknown verifies that a dirty
// ErrUnknownJob observed after an uncommitted Delete is overwritten when a
// later engine fault rolls back the batch.
func TestGroupCommitRollbackOverwritesDirtyDeleteUnknown(t *testing.T) {
	store, db, path := openBatchStore(t, 5*time.Second)
	blocker := openTestDB(t, path, 5*time.Second)
	now := time.Unix(1700001000, 0)

	done := newRunning("done-1", "del", now)
	done.Status = job.StatusDone
	if err := store.Create(t.Context(), done); err != nil {
		t.Fatalf("seed Create done-1: %v", err)
	}
	setMaxPages(t, db, 1)

	huge := newRunning("huge-1", "del", now)
	huge.Data = bytes.Repeat([]byte("x"), 64*1024)
	var del1Err, del2Err, hugeErr error
	leaderErr := enqueueWithLeader(t, store, blocker, now,
		func() { del1Err = store.Delete(t.Context(), "done-1") },
		func() { del2Err = store.Delete(t.Context(), "done-1") },
		func() { hugeErr = store.Create(t.Context(), huge) },
	)

	if leaderErr != nil {
		t.Fatalf("leader Create: %v", leaderErr)
	}
	if del1Err == nil || hugeErr == nil {
		t.Fatalf("del1=%v huge=%v, want both failed", del1Err, hugeErr)
	}
	if del2Err == nil || errors.Is(del2Err, job.ErrUnknownJob) {
		t.Fatalf("del2 err = %v, want engine error rather than dirty ErrUnknownJob", del2Err)
	}

	fresh := openFreshStore(t, path)
	if _, err := fresh.Get(t.Context(), "done-1"); err != nil {
		t.Errorf("fresh Get done-1: %v, want row preserved", err)
	}
}

// TestGroupCommitRollbackOverwritesDirtyCreateConstraint verifies that a dirty
// constraint error observed after an uncommitted Create is overwritten when a
// later engine fault rolls back the batch.
func TestGroupCommitRollbackOverwritesDirtyCreateConstraint(t *testing.T) {
	store, db, path := openBatchStore(t, 5*time.Second)
	blocker := openTestDB(t, path, 5*time.Second)
	now := time.Unix(1700001000, 0)

	setMaxPages(t, db, 1)

	huge := newRunning("huge-1", "create", now)
	huge.Data = bytes.Repeat([]byte("x"), 64*1024)
	var c1Err, c2Err, hugeErr error
	leaderErr := enqueueWithLeader(t, store, blocker, now,
		func() { c1Err = store.Create(t.Context(), newRunning("ghost-1", "create", now)) },
		func() { c2Err = store.Create(t.Context(), newRunning("ghost-1", "create", now)) },
		func() { hugeErr = store.Create(t.Context(), huge) },
	)

	if leaderErr != nil {
		t.Fatalf("leader Create: %v", leaderErr)
	}
	if c1Err == nil || hugeErr == nil {
		t.Fatalf("c1=%v huge=%v, want both failed", c1Err, hugeErr)
	}
	if c2Err == nil || isConstraintError(c2Err) {
		t.Fatalf("c2 err = %v, want engine error rather than dirty SQLITE_CONSTRAINT", c2Err)
	}

	fresh := openFreshStore(t, path)
	if _, err := fresh.Get(t.Context(), "ghost-1"); !errors.Is(err, job.ErrUnknownJob) {
		t.Errorf("fresh Get ghost-1 = %v, want ErrUnknownJob", err)
	}
}

// TestGroupCommitPanicRollsBackAndHandsOff verifies that a panic inside
// execBatch fails waiting siblings instead of returning nil and clears
// writing state so later writes proceed.
func TestGroupCommitPanicRollsBackAndHandsOff(t *testing.T) {
	store, _, path := openBatchStore(t, 5*time.Second)
	blocker := openTestDB(t, path, 5*time.Second)
	now := time.Unix(1700000000, 0)

	tx, err := blocker.BeginWrite(t.Context())
	if err != nil {
		t.Fatalf("blocker BeginWrite: %v", err)
	}
	released := false
	defer func() {
		if !released {
			_ = tx.Rollback() // release lock if test fails early
		}
	}()

	var wg sync.WaitGroup
	var l1Err error
	wg.Add(1)
	go func() {
		defer wg.Done()
		l1Err = store.Create(t.Context(), newRunning("l1-setup", "panic", now))
	}()
	waitFor(t, "l1 blocked", store.isWriting)

	pCtx := &panicOnThirdErrCtx{Context: t.Context()}
	panicked := make(chan any, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer func() {
			panicked <- recover()
		}()
		_ = store.Create(pCtx, newRunning("panic-leader", "panic", now)) // panic is asserted below
	}()
	waitFor(t, "panicking leader queued", func() bool {
		return store.pendingLen() == 1
	})

	var siblingErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		siblingErr = store.Create(t.Context(), newRunning("f1-sibling", "panic", now))
	}()
	waitFor(t, "sibling queued", func() bool {
		return store.pendingLen() == 2
	})

	released = true
	if err := tx.Rollback(); err != nil {
		t.Fatalf("blocker Rollback: %v", err)
	}
	wg.Wait()

	if l1Err != nil {
		t.Fatalf("l1 Create: %v", l1Err)
	}
	if p := <-panicked; p == nil {
		t.Fatal("expected panic inside execBatch, got nil")
	}
	if !errors.Is(siblingErr, errBatchAborted) {
		t.Fatalf("sibling err = %v, want errBatchAborted", siblingErr)
	}
	if store.isWriting() {
		t.Fatal("store.writing remained true after panic")
	}

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := store.Create(ctx, newRunning("after-panic", "panic", now)); err != nil {
		t.Fatalf("Create after panic: %v", err)
	}

	fresh := openFreshStore(t, path)
	if _, err := fresh.Get(t.Context(), "f1-sibling"); !errors.Is(err, job.ErrUnknownJob) {
		t.Errorf("fresh Get f1-sibling = %v, want ErrUnknownJob", err)
	}
	if _, err := fresh.Get(t.Context(), "after-panic"); err != nil {
		t.Errorf("fresh Get after-panic: %v", err)
	}
}

func BenchmarkConcurrentCreate(b *testing.B) {
	for _, conc := range []int{1, 4, 8, 16} {
		b.Run(fmt.Sprintf("conc=%d", conc), func(b *testing.B) {
			path := filepath.Join(b.TempDir(), "bench.db")
			db, err := sqlite.Open(b.Context(), sqlite.Config{Path: path, Logger: quietLogger()})
			if err != nil {
				b.Fatalf("sqlite.Open: %v", err)
			}
			defer db.Close()
			store, err := Open(b.Context(), Config{DB: db})
			if err != nil {
				b.Fatalf("Open: %v", err)
			}
			var seq atomic.Int64
			now := time.Unix(1700000000, 0)
			b.ResetTimer()
			var wg sync.WaitGroup
			perWorker := b.N / conc
			rem := b.N % conc
			for w := range conc {
				n := perWorker
				if w < rem {
					n++
				}
				wg.Add(1)
				go func() {
					defer wg.Done()
					for range n {
						id := fmt.Sprintf("job-%d", seq.Add(1))
						rec := newRunning(id, "bench", now)
						if err := store.Create(b.Context(), rec); err != nil {
							b.Errorf("Create %s: %v", id, err)
							return
						}
					}
				}()
			}
			wg.Wait()
			b.StopTimer()
			elapsed := b.Elapsed().Seconds()
			if elapsed > 0 {
				b.ReportMetric(float64(b.N)/elapsed, "ops/s")
			}
		})
	}
}

func TestStoreIsComparable(t *testing.T) {
	s1, _, _ := openBatchStore(t, 0)
	s2, _, _ := openBatchStore(t, 0)
	if *s1 == *s2 {
		t.Fatal("distinct open stores compared equal")
	}
	copy1 := *s1
	if *s1 != copy1 {
		t.Fatal("store copy did not compare equal to itself")
	}
}
