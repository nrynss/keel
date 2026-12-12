package sandbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	pathpkg "path"
	"strings"
	"sync"
	"time"
)

// Run executes one workload in a fresh sandbox. It validates the request
// before allocating anything. It stages the inputs, runs the command, and
// collects the outputs after a zero exit. It destroys the sandbox on every
// path once the provider allocation succeeds.
//
// The returned Result carries the sandbox id from allocation onward, even
// when the error is non-nil. A cleanup failure joins the error and also
// returns in Result.CleanupErr, so both causes stay matchable. A destroy
// that reports the sandbox already gone counts as cleaned.
//
// A panic from the OnID hook or from a provider call on this goroutine is
// recovered instead of unwinding past destruction. Run still destroys the
// sandbox, then returns an error naming the panic type. A panicking
// output callback is recovered inside the stream writer, stops capture,
// and joins the returned error the same way.
func (r *Runner) Run(ctx context.Context, req Request) (Result, error) {
	if r == nil || r.provider == nil {
		return Result{ExitCode: -1}, fmt.Errorf("sandbox: run: %w: runner is nil", ErrInvalid)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := r.validateRequest(req); err != nil {
		return Result{ExitCode: -1}, err
	}
	runCtx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()

	id, err := func() (id string, err error) {
		defer func() {
			if p := recover(); p != nil {
				id = ""
				err = fmt.Errorf("sandbox: create panicked: %T", p)
			}
		}()
		return r.provider.Create(runCtx, CreateSpec{TTL: r.ttl})
	}()
	if err != nil {
		primary := fmt.Errorf("sandbox: create: %w", err)
		if id == "" {
			return Result{ExitCode: -1}, primary
		}
		res := Result{ID: id, ExitCode: -1, Stdout: []byte{}, Stderr: []byte{}}
		if cleanupErr := r.destroy(ctx, id); cleanupErr != nil {
			res.CleanupErr = cleanupErr
			return res, errors.Join(primary, cleanupErr)
		}
		return res, primary
	}
	res := Result{ID: id, ExitCode: -1, Stdout: []byte{}, Stderr: []byte{}}
	primary := func() (err error) {
		defer func() {
			if p := recover(); p != nil {
				res.Artifacts = nil
				err = fmt.Errorf("sandbox: panicked: %T", p)
			}
		}()
		return r.execute(runCtx, req, &res)
	}()
	cleanupErr := r.destroy(ctx, id)
	if cleanupErr != nil {
		res.CleanupErr = cleanupErr
	}
	if primary != nil && cleanupErr != nil {
		return res, errors.Join(primary, cleanupErr)
	}
	if primary != nil {
		return res, primary
	}
	if cleanupErr != nil {
		return res, cleanupErr
	}
	return res, nil
}

// execute runs the staged lifecycle after allocation. It records outcomes
// into res and returns the primary failure, if any.
func (r *Runner) execute(ctx context.Context, req Request, res *Result) error {
	id := res.ID
	if r.onID != nil {
		if err := r.onID(ctx, id); err != nil {
			return fmt.Errorf("sandbox: record id %s: %w", id, err)
		}
	}
	for _, input := range req.Inputs {
		if err := r.provider.Put(ctx, id, input.Path, bytes.NewReader(input.Data), input.Executable); err != nil {
			return fmt.Errorf("sandbox: stage %s: %w", input.Path, err)
		}
	}

	cb := &callbackState{}
	stdout := &captureWriter{stream: StreamStdout, limit: r.maxOutputBytes, onOutput: r.onOutput, cb: cb, buf: []byte{}}
	stderr := &captureWriter{stream: StreamStderr, limit: r.maxOutputBytes, onOutput: r.onOutput, cb: cb, buf: []byte{}}
	execReq := ExecRequest{
		Argv:    append([]string(nil), req.Argv...),
		Dir:     req.Dir,
		Timeout: remaining(ctx),
	}
	code, err := r.provider.Exec(ctx, id, execReq, stdout, stderr)
	res.Stdout = stdout.buf
	res.Stderr = stderr.buf

	var causes []error
	if err != nil {
		causes = append(causes, fmt.Errorf("sandbox: exec %s: %w", id, err))
	} else {
		res.ExitCode = code
	}
	if cbErr := cb.current(); cbErr != nil {
		causes = append(causes, cbErr)
	}
	if stdout.overflow {
		causes = append(causes, fmt.Errorf("sandbox: stdout: %w", ErrTooLarge))
	}
	if stderr.overflow {
		causes = append(causes, fmt.Errorf("sandbox: stderr: %w", ErrTooLarge))
	}
	if err == nil && code != 0 {
		causes = append(causes, fmt.Errorf("sandbox: command exited %d: %w", code, ErrExited))
	}
	if len(causes) > 0 {
		return errors.Join(causes...)
	}
	return r.collect(ctx, req, res)
}

// collect reads each declared output inside every cap. A failed collect
// clears every artifact collected so far, so the result never carries a
// partial set beside its error.
func (r *Runner) collect(ctx context.Context, req Request, res *Result) error {
	fail := func(err error) error {
		res.Artifacts = nil
		return err
	}
	var total int64
	for _, outPath := range req.Outputs {
		rc, err := r.provider.Get(ctx, res.ID, outPath)
		if err != nil {
			return fail(fmt.Errorf("sandbox: collect %s: %w", outPath, err))
		}
		remaining := r.maxArtifactBytes - total
		readLimit := remaining
		if remaining < maxInt64 {
			readLimit = remaining + 1
		}
		data, readErr := io.ReadAll(io.LimitReader(rc, readLimit))
		closeErr := rc.Close()
		if readErr != nil {
			return fail(fmt.Errorf("sandbox: collect %s: %w", outPath, readErr))
		}
		if closeErr != nil {
			return fail(fmt.Errorf("sandbox: collect %s: %w", outPath, closeErr))
		}
		if int64(len(data)) > remaining {
			return fail(fmt.Errorf("sandbox: collect %s: %w", outPath, ErrTooLarge))
		}
		total += int64(len(data))
		res.Artifacts = append(res.Artifacts, Artifact{Path: outPath, Data: data})
	}
	return nil
}

// Inspect reports whether the sandbox named by id still exists at the
// provider. An absent sandbox reports false with a nil error. It exists for
// reconciliation after a restart, when the caller saved the id through
// Config.OnID and the run that owned it is gone.
func (r *Runner) Inspect(ctx context.Context, id string) (bool, error) {
	if r == nil || r.provider == nil {
		return false, fmt.Errorf("sandbox: inspect: %w: runner is nil", ErrInvalid)
	}
	if err := validID(id); err != nil {
		return false, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	exists, err := func() (exists bool, err error) {
		defer func() {
			if p := recover(); p != nil {
				exists = false
				err = fmt.Errorf("sandbox: inspect %s panicked: %T", id, p)
			}
		}()
		return r.provider.Inspect(ctx, id)
	}()
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("sandbox: inspect %s: %w", id, err)
	}
	return exists, nil
}

// Destroy removes the sandbox named by id on a bounded context without the
// caller's cancellation. An absent sandbox counts as destroyed. It exists
// for reconciliation after a restart, beside Inspect.
func (r *Runner) Destroy(ctx context.Context, id string) error {
	if r == nil || r.provider == nil {
		return fmt.Errorf("sandbox: destroy: %w: runner is nil", ErrInvalid)
	}
	if err := validID(id); err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return r.destroy(ctx, id)
}

// maxInt64 is the largest duration and byte count the limit arithmetic
// must survive without wrapping.
const maxInt64 = int64(^uint64(0) >> 1)

// destroy removes one sandbox under the cleanup bound. The context drops
// the caller's cancellation and keeps its values. A provider report that
// the sandbox is already gone counts as cleaned. A panicking Destroy
// becomes a cleanup error naming the panic type.
func (r *Runner) destroy(ctx context.Context, id string) error {
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.cleanupTimeout)
	defer cancel()
	err := func() (err error) {
		defer func() {
			if p := recover(); p != nil {
				err = fmt.Errorf("sandbox: destroy %s panicked: %T", id, p)
			}
		}()
		return r.provider.Destroy(dctx, id)
	}()
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		return fmt.Errorf("sandbox: destroy %s: %w", id, err)
	}
	return nil
}

// validateRequest refuses a request Run cannot honour, before allocation.
func (r *Runner) validateRequest(req Request) error {
	if len(req.Argv) == 0 {
		return fmt.Errorf("sandbox: run: %w: command is empty", ErrInvalid)
	}
	for _, arg := range req.Argv {
		if arg == "" || strings.Contains(arg, "\x00") {
			return fmt.Errorf("sandbox: run: %w: command argument is empty or carries NUL", ErrInvalid)
		}
	}
	if req.Dir != "" && req.Dir != "." && !validPath(req.Dir) {
		return fmt.Errorf("sandbox: run: %w: dir %q is not a normalized relative path", ErrInvalid, req.Dir)
	}
	seenInputs := make(map[string]bool, len(req.Inputs))
	for _, input := range req.Inputs {
		if !validPath(input.Path) {
			return fmt.Errorf("sandbox: run: %w: input path %q is not a normalized relative path", ErrInvalid, input.Path)
		}
		if seenInputs[input.Path] {
			return fmt.Errorf("sandbox: run: %w: duplicate input path %q", ErrInvalid, input.Path)
		}
		seenInputs[input.Path] = true
		if int64(len(input.Data)) > r.maxInputBytes {
			return fmt.Errorf("sandbox: run: input %s: %w", input.Path, ErrTooLarge)
		}
	}
	seenOutputs := make(map[string]bool, len(req.Outputs))
	for _, outPath := range req.Outputs {
		if !validPath(outPath) {
			return fmt.Errorf("sandbox: run: %w: output path %q is not a normalized relative path", ErrInvalid, outPath)
		}
		if seenOutputs[outPath] {
			return fmt.Errorf("sandbox: run: %w: duplicate output path %q", ErrInvalid, outPath)
		}
		seenOutputs[outPath] = true
	}
	return nil
}

// validPath reports whether p is a normalized relative path inside the
// working directory. It refuses absolute paths, parent elements, empty
// elements, backslashes, trailing separators, and NUL bytes.
func validPath(p string) bool {
	if p == "" || p == "." || strings.Contains(p, "\x00") || strings.Contains(p, "\\") {
		return false
	}
	if pathpkg.IsAbs(p) {
		return false
	}
	if pathpkg.Clean(p) != p {
		return false
	}
	for _, part := range strings.Split(p, "/") {
		if part == "" || part == "." || part == ".." {
			return false
		}
	}
	return true
}

// validID refuses an id no provider can hold.
func validID(id string) error {
	if id == "" || strings.Contains(id, "\x00") {
		return fmt.Errorf("sandbox: %w: id is empty or carries NUL", ErrInvalid)
	}
	return nil
}

// remaining returns the time left before ctx ends, or zero when it carries
// no deadline.
func remaining(ctx context.Context) time.Duration {
	deadline, ok := ctx.Deadline()
	if !ok {
		return 0
	}
	d := time.Until(deadline)
	if d < 0 {
		return 0
	}
	return d
}

// captureWriter keeps a bounded prefix of one stream and forwards each
// chunk to the progress callback. Bytes past the cap are discarded, and
// the write still reports success so the command runs to its observed exit.
// A provider may write to one stream from several goroutines at once. The
// mutex guards the buffer, and the shared callback mutex serializes
// callbacks across both streams.
//
// A panicking callback is recovered here, on whichever goroutine called
// Write. Capture stops at that chunk on both streams, later writes fail
// with the recorded panic error, and Run joins that error into its result.
// The callback mutex unlocks through a defer, so a panic cannot poison
// later writes or a later run on the same runner.
type captureWriter struct {
	stream   Stream
	limit    int64
	onOutput func(stream Stream, chunk []byte)
	cb       *callbackState
	mu       sync.Mutex
	buf      []byte
	overflow bool
}

// callbackState is the failure and serialization state both stream writers
// share. The first callback panic stops every later callback.
type callbackState struct {
	mu  sync.Mutex
	err error
}

// current returns the recorded callback panic error, if any.
func (s *callbackState) current() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// Write records the captured prefix of p and reports the progress chunk.
func (w *captureWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.cb.current(); err != nil {
		return 0, err
	}
	if w.onOutput != nil {
		func() {
			w.cb.mu.Lock()
			defer w.cb.mu.Unlock()
			defer func() {
				if panicValue := recover(); panicValue != nil {
					w.cb.err = fmt.Errorf("sandbox: output callback panicked: %T", panicValue)
				}
			}()
			// A writer that passed the unlocked check before another
			// goroutine panicked waits here. Recheck under the lock, so
			// the callback never runs again after the first panic.
			if w.cb.err == nil {
				w.onOutput(w.stream, bytes.Clone(p))
			}
		}()
		if err := w.cb.current(); err != nil {
			return 0, err
		}
	}
	if !w.overflow {
		room := w.limit - int64(len(w.buf))
		if int64(len(p)) > room {
			if room > 0 {
				w.buf = append(w.buf, p[:room]...)
			}
			w.overflow = true
		} else {
			w.buf = append(w.buf, p...)
		}
	}
	return len(p), nil
}
