// Package boxlite implements sandbox.Provider over the embedded BoxLite runtime.
//
// Each sandbox is a hardware isolated micro VM on the local machine.
// It needs no account and no daemon, and it has no network.
//
// This package is its own module because the BoxLite SDK needs cgo and a native library.
// The rest of Keel builds without cgo.
//
// A sandbox lives no longer than the process that created it.
// BoxLite stops and removes it when the provider closes or the process dies.
// After a restart, Inspect therefore reports an earlier sandbox as absent.
// Its outputs are gone too, so collect them before the process ends.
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
	"strings"
	"sync"
	"time"

	sdk "github.com/boxlite-ai/boxlite/sdks/go"
	"github.com/nrynss/keel/sandbox"
)

// ErrClosed reports a call made after Close.
var ErrClosed = errors.New("boxlite: provider is closed")

// workDir is the directory inside the sandbox that relative paths resolve against.
const workDir = "/workspace"

// removeRetry is the pause between removal attempts while a sandbox still starts.
const removeRetry = 50 * time.Millisecond

// killTimeout bounds the kill of a command whose caller stopped waiting.
const killTimeout = 5 * time.Second

// expiryTimeout bounds the removal of a sandbox whose lifetime ended.
const expiryTimeout = 30 * time.Second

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

	mu      sync.Mutex
	closed  bool
	closing chan struct{}
	active  sync.WaitGroup
	live    map[string]*instance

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
	return &Provider{
		runtime: runtime,
		image:   cfg.Image,
		closing: make(chan struct{}),
		live:    make(map[string]*instance),
	}, nil
}

// Close stops every sandbox this provider created and releases the runtime.
// It cancels calls in progress and waits for them to return.
// A second Close returns the first result.
func (p *Provider) Close() error {
	if p == nil || p.runtime == nil {
		return nil
	}
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		close(p.closing)
		p.mu.Unlock()
		p.active.Wait()
		p.mu.Lock()
		ids := make([]string, 0, len(p.live))
		for id := range p.live {
			ids = append(ids, id)
		}
		p.mu.Unlock()
		for _, id := range ids {
			p.forget(id)
		}
		if err := p.runtime.Close(); err != nil {
			p.closeErr = fmt.Errorf("boxlite: close: %w", err)
		}
	})
	return p.closeErr
}

// Create starts one micro VM and returns its id.
// The first use of an image pulls it, inside the same ctx.
// A positive TTL removes the sandbox when it passes.
// Zero leaves the sandbox up until Destroy, Close, or the end of the process.
// A negative TTL is refused with sandbox.ErrInvalid.
// A failed start returns the id beside the error, because the sandbox record already exists.
func (p *Provider) Create(ctx context.Context, spec sandbox.CreateSpec) (string, error) {
	ctx, done, err := p.begin(ctx, "create")
	if err != nil {
		return "", err
	}
	defer done()
	if spec.TTL < 0 {
		return "", fmt.Errorf("boxlite: create: %w: TTL must not be negative", sandbox.ErrInvalid)
	}
	box, err := p.runtime.Create(ctx, p.image,
		sdk.WithWorkDir(workDir),
		sdk.WithEntrypoint("sleep"),
		sdk.WithCmd("2147483647"),
		sdk.WithNetwork(sdk.NetworkSpec{
			Outbound: sdk.OutboundNetworkSpec{Mode: sdk.NetworkModeDisabled},
			Inbound:  sdk.InboundNetworkSpec{Mode: sdk.NetworkModeDisabled},
		}),
	)
	if err != nil {
		return "", wrap("create", err)
	}
	id := box.ID()
	p.remember(id, box)
	if err := box.Start(ctx); err != nil {
		return id, wrap("create: start", err)
	}
	if spec.TTL > 0 {
		p.expireAfter(id, spec.TTL)
	}
	return id, nil
}

// Inspect reports whether the sandbox exists.
// An absent sandbox returns an error matching sandbox.ErrNotFound.
func (p *Provider) Inspect(ctx context.Context, id string) (bool, error) {
	ctx, done, err := p.beginID(ctx, "inspect", id)
	if err != nil {
		return false, err
	}
	defer done()
	if _, err := p.runtime.GetInfo(ctx, id); err != nil {
		return false, wrap("inspect", err)
	}
	return true, nil
}

// Put writes body at path, relative to the working directory.
// It creates missing parent directories and replaces an existing file.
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
// A program that is not in the sandbox exits 127.
// A command that a signal ends reports 128 plus the signal number, as a POSIX shell does.
// When ctx or req.Timeout ends first, Exec kills the command and returns the context error.
// No writer is called after Exec returns.
// A writer that blocks holds up the other calls of this provider.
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

	// The SDK delivers output on its own goroutine, through C, so nothing orders
	// those writes before the return for Go. The lock of the gate does, which
	// lets the caller read its buffers. It also drops output after a cancelled wait.
	out := &gate{}
	defer out.shut()
	execution, err := box.StartExecution(ctx, req.Argv[0], req.Argv[1:], &sdk.ExecutionOptions{
		Stdout:     out.writer(stdout),
		Stderr:     out.writer(stderr),
		WorkingDir: dir,
	})
	if err != nil {
		return 0, wrap("exec", err)
	}
	defer execution.Close() // releases the handle only, the command has ended or was killed
	code, err := execution.Wait(ctx)
	if err != nil {
		killCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), killTimeout)
		defer cancel()
		// Closing the handle also ends the command in v0.18.0, but the SDK does not promise it.
		_ = execution.Kill(killCtx) // best effort, destroying the sandbox ends the command too
		return 0, wrap("exec", err)
	}
	if code < 0 {
		code = signalBase - code
	}
	return code, nil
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
	go func() {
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
	if err != nil {
		_ = reader.Close() // PipeReader.Close always returns nil
		return nil, fmt.Errorf("boxlite: get: read archive: %w", err)
	}
	if header.Typeflag != tar.TypeReg {
		_ = reader.Close() // PipeReader.Close always returns nil
		return nil, fmt.Errorf("boxlite: get: %w: %s is not a regular file", sandbox.ErrInvalid, path)
	}
	return &file{archive: archive, pipe: reader}, nil
}

// Destroy stops and removes the sandbox.
// An absent sandbox returns an error matching sandbox.ErrNotFound.
// BoxLite refuses to remove a sandbox that is still starting.
// Destroy then tries again until the start settles or ctx ends.
func (p *Provider) Destroy(ctx context.Context, id string) error {
	ctx, done, err := p.beginID(ctx, "destroy", id)
	if err != nil {
		return err
	}
	defer done()
	for {
		err := p.runtime.ForceRemove(ctx, id)
		if err == nil || sdk.IsNotFound(err) {
			p.forget(id)
		}
		if err == nil {
			return nil
		}
		if !sdk.IsInvalidState(err) {
			return wrap("destroy", err)
		}
		timer := time.NewTimer(removeRetry)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("boxlite: destroy: %w: %w", ctx.Err(), err)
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
	if p.closed {
		return nil, nil, fmt.Errorf("boxlite: %s: %w", op, ErrClosed)
	}
	p.active.Add(1)
	ctx, cancel := context.WithCancel(ctx)
	finished := make(chan struct{})
	go func() {
		select {
		case <-p.closing:
			cancel()
		case <-finished:
		}
	}()
	return ctx, func() {
		close(finished)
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
		ctx, cancel := context.WithTimeout(context.Background(), expiryTimeout)
		defer cancel()
		_ = p.Destroy(ctx, id) // no caller is left to tell, and closing the provider removes it
	})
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

// gate passes output through until it shuts.
type gate struct {
	mu   sync.Mutex
	done bool
}

// shut waits for a write in progress and drops every later one.
func (g *gate) shut() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.done = true
}

// writer returns w behind the gate. A nil w discards.
func (g *gate) writer(w io.Writer) io.Writer {
	if w == nil {
		w = io.Discard
	}
	return gatedWriter{gate: g, w: w}
}

// gatedWriter is one output stream behind a gate.
type gatedWriter struct {
	gate *gate
	w    io.Writer
}

// Write forwards b while the gate is open.
func (w gatedWriter) Write(b []byte) (int, error) {
	w.gate.mu.Lock()
	defer w.gate.mu.Unlock()
	if w.gate.done {
		return len(b), nil
	}
	return w.w.Write(b)
}

// archiveFile builds a tar that holds one file at the absolute path name.
// The archive lists every parent directory first, so unpacking at the root creates them.
func archiveFile(name string, data []byte, executable bool) (io.Reader, error) {
	name = strings.TrimPrefix(name, "/")
	var buf bytes.Buffer
	w := tar.NewWriter(&buf)
	for i, r := range name {
		if r != '/' {
			continue
		}
		if err := w.WriteHeader(&tar.Header{Typeflag: tar.TypeDir, Name: name[:i+1], Mode: 0o755}); err != nil {
			return nil, fmt.Errorf("archive directory: %w", err)
		}
	}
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
