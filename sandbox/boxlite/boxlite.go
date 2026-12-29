// Package boxlite implements sandbox.Provider over the embedded BoxLite runtime.
//
// Each sandbox is a hardware isolated micro VM on the local machine.
// It needs no account and no daemon, and it has no network.
//
// This package is its own module because the BoxLite SDK needs cgo and a native library.
// The rest of Keel builds without cgo.
//
// A sandbox lives no longer than the process that created it.
// Close removes every sandbox and its disk.
// When the process dies instead, the virtual machine stops with it.
// Its disk then stays under the home directory until the next New on that directory.
// After a restart, Inspect reports an earlier sandbox as absent, so collect its outputs before.
//
// The provider never repeats a create or exec request.
package boxlite

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	pathpkg "path"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	sdk "github.com/boxlite-ai/boxlite/sdks/go"
	"github.com/nrynss/keel/sandbox"
)

// ErrClosed reports a call made after Close.
var ErrClosed = errors.New("boxlite: provider is closed")

// ErrOutputLost reports that part of the output of a command never reached its writers.
// The command may have succeeded, but its output is not complete.
var ErrOutputLost = errors.New("boxlite: output lost")

// workDir is the directory inside the sandbox that relative paths resolve against.
const workDir = "/workspace"

// removeRetry is the pause between removal attempts while a sandbox still starts.
const removeRetry = 50 * time.Millisecond

// expiryRetry is the pause between attempts to remove a sandbox whose lifetime ended.
const expiryRetry = time.Second

// killTimeout bounds the kill of a command whose caller stopped waiting.
const killTimeout = 5 * time.Second

// removeTimeout bounds a removal that no caller bounds, and the wait of Close for work left behind.
const removeTimeout = 30 * time.Second

// freeTimeout bounds the wait of Close for the runtime to end.
const freeTimeout = 10 * time.Second

// maxBacklog bounds the output one command may queue for a writer that lags.
const maxBacklog = 64 << 20

// signalBase turns a signal number into the exit code a POSIX shell reports for it.
const signalBase = 128

// Config configures a Provider.
type Config struct {
	// HomeDir is the directory that holds images and sandbox disks.
	// It must not be empty.
	// One open Provider owns it, and New fails while another process does.
	HomeDir string

	// Image is the OCI image every sandbox starts from.
	// It must not be empty.
	// The first use pulls it, which counts against the time bound of that run.
	// The image must carry a sleep program, which keeps the sandbox up between commands.
	// The provider does not run the image's own entrypoint.
	Image string

	// UsageReports leaves BoxLite's usage reporting as the environment sets it.
	// The runtime reports to its vendor by default.
	// False makes New set BOXLITE_TELEMETRY=off for the whole process.
	// BoxLite reads that variable once, at the first runtime a process opens.
	// A runtime the application opened earlier keeps its own setting.
	UsageReports bool
}

// Provider implements sandbox.Provider over one BoxLite runtime.
// Create it with New and release it with Close.
// The zero Provider is not usable.
// A Provider is safe for concurrent use.
type Provider struct {
	runtime *sdk.Runtime
	image   string

	// closing ends when Close begins, and cancels every call in progress.
	closing context.Context
	close   context.CancelFunc

	// closed is closed when Close has finished.
	closed chan struct{}

	// freed is closed when the runtime is gone, which can be later than closed.
	freed chan struct{}

	mu   sync.Mutex
	live map[string]*instance

	// active counts calls in progress.
	active sync.WaitGroup

	// background counts work that outlives the call that began it.
	// Only a call that active counts may add to it.
	background sync.WaitGroup

	closeOnce sync.Once
	closeErr  error
}

// instance is one sandbox this provider created.
type instance struct {
	// box stays open for the life of the sandbox.
	// BoxLite stops a sandbox when its last handle closes.
	box *sdk.Box

	// expiry removes the sandbox at the end of its lifetime. Nil means no limit.
	expiry *time.Timer

	// removing counts the removals that began and were not refused.
	// A removal also ends the commands inside.
	removing int
}

// Compile-time check that Provider satisfies the sandbox contract.
var _ sandbox.Provider = (*Provider)(nil)

// New validates cfg, opens the runtime, and returns the Provider.
// It refuses an empty HomeDir and an empty Image with sandbox.ErrInvalid.
// It turns BoxLite's usage reports off unless Config.UsageReports is set.
func New(cfg Config) (*Provider, error) {
	if badString(cfg.HomeDir) {
		return nil, fmt.Errorf("boxlite: new: %w: home directory is empty or carries NUL", sandbox.ErrInvalid)
	}
	if badString(cfg.Image) {
		return nil, fmt.Errorf("boxlite: new: %w: image is empty or carries NUL", sandbox.ErrInvalid)
	}
	if !cfg.UsageReports {
		if err := os.Setenv("BOXLITE_TELEMETRY", "off"); err != nil {
			return nil, fmt.Errorf("boxlite: new: turn usage reports off: %w", err)
		}
	}
	runtime, err := sdk.NewRuntime(sdk.WithHomeDir(cfg.HomeDir))
	if err != nil {
		return nil, fmt.Errorf("boxlite: new: open runtime: %w", err)
	}
	closing, cancel := context.WithCancel(context.Background())
	return &Provider{
		runtime: runtime,
		image:   cfg.Image,
		closing: closing,
		close:   cancel,
		closed:  make(chan struct{}),
		freed:   make(chan struct{}),
		live:    make(map[string]*instance),
	}, nil
}

// Close removes every sandbox this provider created and releases the runtime.
// It cancels calls in progress and waits for them to return.
// A virtual machine that died earlier can hold Close for another 30 seconds.
// It returns an error when a sandbox could not be removed. Commands that still print in
// such a sandbox can keep the runtime from ending, and Close then gives up on it after
// 10 seconds. The home directory stays locked until the process ends.
// A second Close returns the first result.
func (p *Provider) Close() error {
	if p == nil || p.runtime == nil {
		return nil
	}
	p.closeOnce.Do(func() {
		defer close(p.closed)
		p.mu.Lock()
		p.close()
		p.mu.Unlock()
		p.active.Wait()

		p.mu.Lock()
		ids := make([]string, 0, len(p.live))
		for id := range p.live {
			ids = append(ids, id)
		}
		p.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), removeTimeout)
		defer cancel()
		errs := make([]error, len(ids)+1)
		var removals sync.WaitGroup
		for i, id := range ids {
			removals.Go(func() {
				err := p.remove(ctx, id)
				// A removal that Close cut short may have finished, and a dead machine may be gone.
				if err != nil && !errors.Is(err, sandbox.ErrNotFound) && !sdk.IsNotFound(err) {
					errs[i] = fmt.Errorf("boxlite: close: sandbox %s: %w", id, err)
				}
			})
		}
		removals.Wait()

		idle := make(chan struct{})
		go func() { // ends with the background work, or when the runtime is gone
			p.background.Wait()
			close(idle)
		}()
		select {
		case <-idle:
		case <-ctx.Done():
		}
		if err := p.free(p.runtime.Close, freeTimeout); err != nil {
			errs[len(ids)] = fmt.Errorf("boxlite: close: %w", err)
		}
		p.closeErr = errors.Join(errs...)
	})
	return p.closeErr
}

// free ends the runtime through end, and stops waiting for it at limit.
// The runtime delivers queued output before it ends, so output that never stops holds it.
func (p *Provider) free(end func() error, limit time.Duration) error {
	ended := make(chan error, 1)
	go func() { // ends with the runtime, or with the process when output never stops
		ended <- end()
		close(p.freed)
	}()
	select {
	case err := <-ended:
		return err
	case <-time.After(limit):
		return fmt.Errorf("the runtime still delivers output after %v", limit)
	}
}

// Create starts one micro VM and returns its id.
// The first use of an image pulls it, inside the same ctx.
// A positive TTL counts from the end of the start and removes the sandbox when it passes.
// Zero leaves the sandbox up until Destroy, Close, or the end of the process.
// A negative TTL is refused with sandbox.ErrInvalid.
// A failed start returns the id beside the error, because the sandbox record already exists.
// When ctx ends before BoxLite names the sandbox, the provider removes that sandbox itself.
func (p *Provider) Create(ctx context.Context, spec sandbox.CreateSpec) (string, error) {
	ctx, done, err := p.begin(ctx, "create")
	if err != nil {
		return "", err
	}
	defer done()
	if spec.TTL < 0 {
		return "", fmt.Errorf("boxlite: create: %w: TTL must not be negative", sandbox.ErrInvalid)
	}
	box, err := p.allocate(ctx)
	if err != nil {
		return "", wrap("create", err)
	}
	id := box.ID()
	p.remember(id, box)
	err = box.Start(ctx)
	if spec.TTL > 0 {
		// BoxLite finishes a start that ctx cut short, so that sandbox needs its limit too.
		p.expireAfter(id, spec.TTL)
	}
	if err != nil {
		return id, wrap("create: start", err)
	}
	return id, nil
}

// allocate creates one sandbox without starting it.
func (p *Provider) allocate(ctx context.Context) (*sdk.Box, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	type result struct {
		box *sdk.Box
		err error
	}
	results := make(chan result)
	// The SDK leaves an allocation running when ctx ends, and that keeps the home
	// directory locked. This goroutine sees it through, so Close can wait for it.
	// It ends when the allocation does, or when the runtime is gone.
	p.background.Go(func() {
		box, err := p.runtime.Create(context.WithoutCancel(ctx), p.image,
			sdk.WithWorkDir(workDir),
			sdk.WithEntrypoint("sleep"),
			sdk.WithCmd("2147483647"),
			sdk.WithNetwork(sdk.NetworkSpec{
				Outbound: sdk.OutboundNetworkSpec{Mode: sdk.NetworkModeDisabled},
				Inbound:  sdk.InboundNetworkSpec{Mode: sdk.NetworkModeDisabled},
			}),
		)
		select {
		case results <- result{box, err}:
		case <-ctx.Done():
			if err != nil {
				return
			}
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), removeTimeout)
			defer cancel()
			_ = p.forceRemove(cleanup, box.ID()) // no caller is left to tell
			_ = box.Close()                      // the sandbox is gone, so a failed release changes nothing
		}
	})
	select {
	case r := <-results:
		return r.box, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Inspect reports whether the sandbox exists.
// An absent sandbox returns an error matching sandbox.ErrNotFound.
func (p *Provider) Inspect(ctx context.Context, id string) (bool, error) {
	ctx, done, err := p.beginID(ctx, "inspect", id)
	if err != nil {
		return false, err
	}
	defer done()
	// BoxLite also accepts a prefix of an id or a name, so the exact id is checked here.
	if _, err := p.box("inspect", id); err != nil {
		return false, err
	}
	if _, err := p.runtime.GetInfo(ctx, id); err != nil {
		return false, wrap("inspect", err)
	}
	return true, nil
}

// Put writes body at path, relative to the working directory.
// It creates missing parent directories, leaves existing ones as they are, and replaces an existing file.
// It holds the whole body in memory while it copies.
func (p *Provider) Put(ctx context.Context, id, path string, body io.Reader, executable bool) error {
	ctx, done, err := p.beginID(ctx, "put", id)
	if err != nil {
		return err
	}
	defer done()
	if !validPath(path) {
		return fmt.Errorf("boxlite: put: %w: path %q is not a normalized relative path", sandbox.ErrInvalid, path)
	}
	if body == nil {
		return fmt.Errorf("boxlite: put: %w: body is nil", sandbox.ErrInvalid)
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return fmt.Errorf("boxlite: put: read body: %w", err)
	}
	archive, err := archiveFile(pathpkg.Join(workDir, path), data, executable)
	if err != nil {
		return fmt.Errorf("boxlite: put: %w", err)
	}
	box, err := p.box("put", id)
	if err != nil {
		return err
	}
	if err := box.CopyInStream(ctx, "/", archive); err != nil {
		return wrap("put", err)
	}
	return nil
}

// Exec runs one command and streams its output to the two writers.
// Arguments reach the program unchanged, because no shell takes part.
// An argument that is not valid UTF-8 is refused with sandbox.ErrInvalid.
// The command reads an empty standard input.
// A program that is not in the sandbox exits 127.
// A command that a signal ends reports 128 plus the signal number, as a POSIX shell does.
//
// Exec returns when the command has ended and every process that shares its output has too.
// When ctx or req.Timeout ends first, Exec kills the command and returns the context error.
// A process the command left in the background then runs on until the sandbox is removed.
// No writer is called after Exec returns.
//
// Output is text. BoxLite replaces each sequence that is not valid UTF-8 with U+FFFD.
// Write other data to a file and read it with Get.
// BoxLite keeps the last 1 MiB of output inside the sandbox and drops older output
// that the host has not read yet. Exec then returns ErrOutputLost.
// A command that prints no more than that in total loses none while its sandbox runs.
// When the machine dies under the command, Exec returns ErrOutputLost or another error.
// Exec also returns ErrOutputLost when a writer lags more than 64 MiB behind the command.
// The first error of a writer ends the command and is returned.
func (p *Provider) Exec(ctx context.Context, id string, req sandbox.ExecRequest, stdout, stderr io.Writer) (int, error) {
	ctx, done, err := p.beginID(ctx, "exec", id)
	if err != nil {
		return 0, err
	}
	defer done()
	if len(req.Argv) == 0 || req.Argv[0] == "" {
		return 0, fmt.Errorf("boxlite: exec: %w: command is empty", sandbox.ErrInvalid)
	}
	for _, arg := range req.Argv {
		if strings.Contains(arg, "\x00") {
			return 0, fmt.Errorf("boxlite: exec: %w: command argument carries NUL", sandbox.ErrInvalid)
		}
		if !utf8.ValidString(arg) {
			return 0, fmt.Errorf("boxlite: exec: %w: command argument is not valid UTF-8", sandbox.ErrInvalid)
		}
	}
	dir := workDir
	if req.Dir != "" && req.Dir != "." {
		if !validPath(req.Dir) {
			return 0, fmt.Errorf("boxlite: exec: %w: dir %q is not a normalized relative path", sandbox.ErrInvalid, req.Dir)
		}
		dir = pathpkg.Join(workDir, req.Dir)
	}
	if req.Timeout < 0 {
		return 0, fmt.Errorf("boxlite: exec: %w: timeout must not be negative", sandbox.ErrInvalid)
	}
	if req.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, req.Timeout)
		defer cancel()
	}
	box, err := p.box("exec", id)
	if err != nil {
		return 0, err
	}

	out := newRelay()
	defer out.stop()
	execution, err := box.StartExecution(ctx, req.Argv[0], req.Argv[1:], &sdk.ExecutionOptions{
		Stdout:     out.writer(stdout),
		Stderr:     out.writer(stderr),
		WorkingDir: dir,
	})
	if err != nil {
		return 0, wrap("exec", err)
	}
	_ = execution.Stdin.Close() // a command that never reads is unaffected, and one that does meets its timeout
	code, err := p.await(ctx, execution, out)
	if err != nil {
		return 0, wrap("exec", err)
	}
	// A removal ends the output without a notice, so no code counts once one began.
	if p.removing(id) {
		return 0, fmt.Errorf("boxlite: exec: the sandbox was removed under the command: %w", sandbox.ErrNotFound)
	}
	if code == -1 {
		// BoxLite reports this for SIGHUP, and also when the sandbox ends under the command.
		info, err := p.runtime.GetInfo(ctx, id)
		if err != nil {
			return 0, wrap("exec", err)
		}
		if !info.Running {
			return 0, errors.New("boxlite: exec: the sandbox stopped under the command")
		}
	}
	if code < 0 {
		code = signalBase - code
	}
	return code, nil
}

// await waits until the command has ended and its output is written.
// It kills the command when ctx ends or its output fails first.
func (p *Provider) await(ctx context.Context, execution *sdk.Execution, out *relay) (int, error) {
	type result struct {
		code int
		err  error
	}
	results := make(chan result, 1)
	settled := make(chan struct{})
	defer close(settled)
	// The handle must outlive the output. BoxLite v0.18.0 can deliver a last chunk after an
	// early release, and the SDK then panics on a goroutine where nobody can recover it.
	// The kill below spares a child in the background, so its output can flow on until the
	// sandbox is gone. This goroutine stays that long. It ends when the output does, or when
	// the runtime is gone.
	p.background.Go(func() {
		code, err := execution.Wait(context.WithoutCancel(ctx))
		results <- result{code, err}
		<-settled // the kill below reads the handle too
		if errors.Is(err, sdk.ErrRuntimeClosed) {
			<-p.freed // the output may flow until the runtime is gone
		}
		_ = execution.Close() // Close always returns nil
	})
	var r result
	select {
	case r = <-results:
	case <-ctx.Done():
		r.err = ctx.Err()
	case <-out.failed:
		r.err = out.failure()
	}
	if r.err == nil {
		r.err = out.flush(ctx)
	}
	if r.err != nil {
		killCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), killTimeout)
		defer cancel()
		_ = execution.Kill(killCtx) // best effort, destroying the sandbox ends the command too
		return 0, r.err
	}
	return r.code, nil
}

// removing reports whether a sandbox is gone or its removal began.
func (p *Provider) removing(id string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	entry, ok := p.live[id]
	return !ok || entry.removing > 0
}

// Get returns the bytes of the regular file at path, relative to the working directory.
// An absent sandbox or file returns an error matching sandbox.ErrNotFound.
// A directory or another special file is refused with sandbox.ErrInvalid.
// The caller closes the reader, and ctx covers the reading too.
func (p *Provider) Get(ctx context.Context, id, path string) (io.ReadCloser, error) {
	ctx, done, err := p.beginID(ctx, "get", id)
	if err != nil {
		return nil, err
	}
	if !validPath(path) {
		done()
		return nil, fmt.Errorf("boxlite: get: %w: path %q is not a normalized relative path", sandbox.ErrInvalid, path)
	}
	box, err := p.box("get", id)
	if err != nil {
		done()
		return nil, err
	}
	reader, writer := io.Pipe()
	stop := context.AfterFunc(ctx, func() {
		_ = writer.CloseWithError(wrap("get", ctx.Err())) // CloseWithError always returns nil
	})
	go func() { // ends with the copy, which ends when ctx does or the pipe closes
		defer done()
		defer stop()
		err := box.CopyOutStream(ctx, pathpkg.Join(workDir, path), writer)
		if err != nil {
			err = wrap("get", err)
		}
		_ = writer.CloseWithError(err) // CloseWithError always returns nil
	}()
	archive := tar.NewReader(reader)
	header, err := archive.Next()
	if err == io.EOF { // BoxLite leaves a pipe, a socket or a device out of the archive
		_ = reader.Close() // PipeReader.Close always returns nil
		return nil, fmt.Errorf("boxlite: get: %w: %s is not a regular file", sandbox.ErrInvalid, path)
	}
	if err != nil {
		_ = reader.Close() // PipeReader.Close always returns nil
		return nil, fmt.Errorf("boxlite: get: read archive: %w", err)
	}
	// A file with holes arrives as a sparse entry, and the reader fills the holes with zeros.
	if header.Typeflag != tar.TypeReg && header.Typeflag != tar.TypeGNUSparse {
		_ = reader.Close() // PipeReader.Close always returns nil
		return nil, fmt.Errorf("boxlite: get: %w: %s is not a regular file", sandbox.ErrInvalid, path)
	}
	return &file{archive: archive, pipe: reader}, nil
}

// Destroy stops and removes the sandbox.
// An absent sandbox returns an error matching sandbox.ErrNotFound.
// BoxLite refuses to remove a sandbox that is still starting.
// Destroy then tries again until the start settles or ctx ends.
// Close removes every sandbox too, so a Destroy during or after it waits for Close
// and then reports the sandbox as absent.
func (p *Provider) Destroy(ctx context.Context, id string) error {
	err := p.destroy(ctx, id)
	if err == nil || p == nil || p.runtime == nil || p.closing.Err() == nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-p.closed:
	case <-ctx.Done():
		return err
	}
	if _, absent := p.box("destroy", id); absent != nil {
		return absent
	}
	return err
}

// destroy is Destroy for an open provider.
func (p *Provider) destroy(ctx context.Context, id string) error {
	ctx, done, err := p.beginID(ctx, "destroy", id)
	if err != nil {
		return err
	}
	defer done()
	if err := p.remove(ctx, id); err != nil {
		return wrap("destroy", err)
	}
	return nil
}

// remove removes a sandbox this provider created and forgets it.
func (p *Provider) remove(ctx context.Context, id string) error {
	p.mu.Lock()
	entry, ok := p.live[id]
	if ok {
		entry.removing++
	}
	p.mu.Unlock()
	if !ok {
		return sandbox.ErrNotFound
	}
	err := p.forceRemove(ctx, id)
	p.settle(id, err)
	return err
}

// settle records how one removal of a sandbox ended.
// A refused removal changed nothing, so it no longer counts. Any other failure may still
// remove the sandbox, because the SDK leaves the removal running when ctx ends.
func (p *Provider) settle(id string, err error) {
	if err == nil || sdk.IsNotFound(err) {
		p.forget(id)
		return
	}
	if !sdk.IsInvalidState(err) {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if entry, ok := p.live[id]; ok {
		entry.removing--
	}
}

// forceRemove removes a sandbox, and tries again while it still starts.
func (p *Provider) forceRemove(ctx context.Context, id string) error {
	for {
		err := p.runtime.ForceRemove(ctx, id)
		if err == nil || !sdk.IsInvalidState(err) {
			return err
		}
		timer := time.NewTimer(removeRetry)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("%w: %w", ctx.Err(), err)
		case <-timer.C:
		}
	}
}

// begin registers one call, so Close can cancel it and wait for it.
// The returned func ends the call and must run exactly once.
func (p *Provider) begin(ctx context.Context, op string) (context.Context, func(), error) {
	if p == nil || p.runtime == nil {
		return nil, nil, fmt.Errorf("boxlite: %s: %w: provider is not built with New", op, sandbox.ErrInvalid)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closing.Err() != nil {
		return nil, nil, fmt.Errorf("boxlite: %s: %w", op, ErrClosed)
	}
	p.active.Add(1)
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(p.closing, cancel)
	return ctx, func() {
		stop()
		cancel()
		p.active.Done()
	}, nil
}

// beginID is begin for a call that names a sandbox.
func (p *Provider) beginID(ctx context.Context, op, id string) (context.Context, func(), error) {
	if badString(id) {
		return nil, nil, fmt.Errorf("boxlite: %s: %w: id is empty or carries NUL", op, sandbox.ErrInvalid)
	}
	return p.begin(ctx, op)
}

// remember keeps the handle of a new sandbox open.
func (p *Provider) remember(id string, box *sdk.Box) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.live[id] = &instance{box: box}
}

// box returns the open handle of a sandbox this provider created.
// No other sandbox can exist, because each one ends with the provider that made it.
func (p *Provider) box(op, id string) (*sdk.Box, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	entry, ok := p.live[id]
	if !ok {
		return nil, fmt.Errorf("boxlite: %s: %w", op, sandbox.ErrNotFound)
	}
	return entry.box, nil
}

// expireAfter schedules the removal of one sandbox at the end of its lifetime.
func (p *Provider) expireAfter(id string, ttl time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	entry, ok := p.live[id]
	if !ok {
		return
	}
	entry.expiry = time.AfterFunc(ttl, func() {
		untilGone(p.closing, func(ctx context.Context) error { return p.destroy(ctx, id) })
	})
}

// untilGone repeats remove until the sandbox is gone or ctx ends.
// A start that still pulls its image can refuse a removal for longer than one attempt lasts.
// No caller is left to tell of a failure.
func untilGone(ctx context.Context, remove func(context.Context) error) {
	for {
		attempt, cancel := context.WithTimeout(ctx, removeTimeout)
		err := remove(attempt)
		cancel()
		if err == nil || errors.Is(err, sandbox.ErrNotFound) {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(expiryRetry):
		}
	}
}

// forget releases what the provider holds for a sandbox that is gone.
func (p *Provider) forget(id string) {
	p.mu.Lock()
	entry, ok := p.live[id]
	delete(p.live, id)
	p.mu.Unlock()
	if !ok {
		return
	}
	if entry.expiry != nil {
		entry.expiry.Stop()
	}
	_ = entry.box.Close() // the sandbox is gone, so a failed release changes nothing
}

// file is one regular file read out of the archive a copy streams.
type file struct {
	archive *tar.Reader
	pipe    *io.PipeReader
}

// Read reads the file content.
func (f *file) Read(b []byte) (int, error) {
	return f.archive.Read(b)
}

// Close ends the copy.
func (f *file) Close() error {
	return f.pipe.Close()
}

// lossNotice matches what BoxLite puts into an output stream in place of output it lost,
// or when the connection to the sandbox broke.
// BoxLite delivers each notice as a chunk of its own. The Go SDK has no other sign of a loss.
// A command that prints exactly such a chunk is reported as a loss too, which is the safe side.
var lossNotice = regexp.MustCompile(`^(\[boxlite\] (stdout|stderr) output dropped [0-9]+ bytes\r\n$|Attach (stream error|failed): (status|code): |ExecStream (failed: (status|code): |ended without a final exit frame$|received an unexpected frame$))`)

// relay carries the output of one command to the writers of its caller.
// The SDK delivers the output of every command on one goroutine, and BoxLite drops
// output while that goroutine is blocked. The relay therefore queues each chunk and
// writes it on a goroutine of its own.
type relay struct {
	// failed is closed when the first failure is recorded.
	failed chan struct{}

	// done is closed when the last write has returned.
	done chan struct{}

	mu       sync.Mutex
	changed  *sync.Cond
	queue    []chunk
	size     int
	err      error
	finished bool // no more output comes, so an empty queue ends the relay
	stopped  bool // the caller stopped waiting, so queued output is dropped
}

// chunk is one piece of output and where it goes.
type chunk struct {
	w    io.Writer
	data []byte
}

// newRelay starts a relay. The caller must stop it.
func newRelay() *relay {
	r := &relay{failed: make(chan struct{}), done: make(chan struct{})}
	r.changed = sync.NewCond(&r.mu)
	go r.run() // ends at stop, or at flush once the queue is empty
	return r
}

// writer returns a writer that queues output for w. A nil w discards.
func (r *relay) writer(w io.Writer) io.Writer {
	if w == nil {
		w = io.Discard
	}
	return relayWriter{relay: r, w: w}
}

// relayWriter is one output stream of a relay.
type relayWriter struct {
	relay *relay
	w     io.Writer
}

// Write queues a copy of b and never blocks on the writer of the caller.
func (w relayWriter) Write(b []byte) (int, error) {
	r := w.relay
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case r.stopped || r.err != nil:
	case lossNotice.Match(b):
		r.fail(fmt.Errorf("%w: %s", ErrOutputLost, bytes.TrimSpace(b)))
	case r.size+len(b) > maxBacklog:
		r.fail(fmt.Errorf("%w: a writer lags more than %d bytes behind the command", ErrOutputLost, maxBacklog))
	default:
		r.queue = append(r.queue, chunk{w: w.w, data: bytes.Clone(b)})
		r.size += len(b)
		r.changed.Broadcast()
	}
	return len(b), nil
}

// fail records the first failure. The caller holds the lock.
func (r *relay) fail(err error) {
	if r.err == nil {
		r.err = err
		close(r.failed)
	}
}

// failure returns the first failure.
func (r *relay) failure() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

// run writes queued output until the relay ends.
func (r *relay) run() {
	defer close(r.done)
	r.mu.Lock()
	defer r.mu.Unlock()
	for {
		for len(r.queue) == 0 && !r.finished && !r.stopped {
			r.changed.Wait()
		}
		if r.stopped || len(r.queue) == 0 {
			return
		}
		next := r.queue[0]
		r.queue[0] = chunk{}
		r.queue = r.queue[1:]
		r.mu.Unlock()
		_, err := next.w.Write(next.data)
		r.mu.Lock()
		r.size -= len(next.data)
		if err != nil {
			r.fail(fmt.Errorf("write output: %w", err))
			return
		}
	}
}

// flush waits until all output is written. It returns the first failure or the error of ctx.
func (r *relay) flush(ctx context.Context) error {
	r.mu.Lock()
	r.finished = true
	r.changed.Broadcast()
	r.mu.Unlock()
	select {
	case <-r.done:
	case <-r.failed:
	case <-ctx.Done():
		return ctx.Err()
	}
	return r.failure()
}

// stop drops queued output and waits for a write in progress.
// The wait also orders every write before the return, so the caller may read its buffers.
func (r *relay) stop() {
	r.mu.Lock()
	r.stopped = true
	r.queue = nil
	r.changed.Broadcast()
	r.mu.Unlock()
	<-r.done
}

// archiveFile builds a tar that holds one file at the absolute path name.
// It lists no directory. BoxLite creates missing parents, and an entry would reset the mode of an existing one.
func archiveFile(name string, data []byte, executable bool) (io.Reader, error) {
	name = strings.TrimPrefix(name, "/")
	var buf bytes.Buffer
	w := tar.NewWriter(&buf)
	mode := int64(0o644)
	if executable {
		mode = 0o755
	}
	if err := w.WriteHeader(&tar.Header{Typeflag: tar.TypeReg, Name: name, Mode: mode, Size: int64(len(data))}); err != nil {
		return nil, fmt.Errorf("archive file: %w", err)
	}
	if _, err := w.Write(data); err != nil {
		return nil, fmt.Errorf("archive file: %w", err)
	}
	if err := w.Close(); err != nil {
		return nil, fmt.Errorf("archive file: %w", err)
	}
	return &buf, nil
}

// validPath reports whether path is a normalized relative path below the working directory.
func validPath(path string) bool {
	return path != "." && fs.ValidPath(path) && !strings.ContainsAny(path, "\\\x00")
}

// badString reports a value that is blank or that a C string would cut short.
func badString(s string) bool {
	return strings.TrimSpace(s) == "" || strings.Contains(s, "\x00")
}

// wrap names the failed call and maps a missing sandbox or file onto sandbox.ErrNotFound.
func wrap(op string, err error) error {
	if sdk.IsNotFound(err) {
		return fmt.Errorf("boxlite: %s: %w: %w", op, sandbox.ErrNotFound, err)
	}
	return fmt.Errorf("boxlite: %s: %w", op, err)
}
