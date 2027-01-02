// Package sandbox runs one bounded file workload in a fresh provider
// environment.
//
// A Runner stages named inputs into a new sandbox, runs one command there,
// and collects the declared outputs. The provider owns the environment. The
// caller owns storage, billing, and reconciliation policy.
//
// The sandbox id reaches the caller through Config.OnID the moment the
// provider allocates it. A caller that persists the id can inspect or destroy
// that sandbox after a restart. Run destroys the sandbox on every path once
// its id is known. Destruction runs on a bounded context that outlives the
// caller's cancellation, so cancelling a run cannot strand a billable
// environment. A cleanup failure returns in Result.CleanupErr and joined
// into the returned error. The original failure stays visible beside it.
//
// A nonzero exit code is not a transport failure. Run reports it in
// Result.ExitCode and returns an error matching ErrExited. A transport
// failure or a lost reply returns the provider error instead, and
// Result.ExitCode stays at -1. Run never repeats a command after an outcome
// is uncertain. The caller reconciles by id first, then decides whether a
// new run is safe.
//
// Outputs collect only after a zero exit. Stdout and stderr capture keeps a
// prefix up to the configured cap and reports ErrTooLarge past it. An
// oversized artifact is omitted rather than returned truncated. Progress
// callbacks receive each chunk as the provider wrote it.
package sandbox

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"
)

// ErrInvalid is returned for unusable configuration or a request this
// package cannot honour. It covers a missing provider, a negative limit, an
// empty command, and a path that breaks the working directory rules.
var ErrInvalid = errors.New("sandbox: invalid")

// ErrNotFound is returned by a Provider when a sandbox or a file inside it
// does not exist. Destroy treats it as already gone. Inspect reports it as
// a missing sandbox with a nil error.
var ErrNotFound = errors.New("sandbox: not found")

// ErrTooLarge is returned when an input, a captured stream, or a collected
// artifact passes the cap Config sets for it.
var ErrTooLarge = errors.New("sandbox: too large")

// ErrExited is returned when the command ran and exited with a nonzero
// code. Result.ExitCode carries that code.
var ErrExited = errors.New("sandbox: command exited nonzero")

// defaultTimeout bounds one run when Config.Timeout is zero.
const defaultTimeout = 5 * time.Minute

// defaultCleanupTimeout bounds destruction when Config.CleanupTimeout is
// zero.
const defaultCleanupTimeout = 30 * time.Second

// defaultMaxInputBytes bounds one input file when Config.MaxInputBytes is
// zero.
const defaultMaxInputBytes = 8 << 20

// defaultMaxOutputBytes bounds one captured stream when
// Config.MaxOutputBytes is zero.
const defaultMaxOutputBytes = 1 << 20

// defaultMaxArtifactBytes bounds each artifact and the collected total
// when Config.MaxArtifactBytes is zero.
const defaultMaxArtifactBytes = 8 << 20

// Stream names the output stream a progress chunk came from.
type Stream string

// StreamStdout names the command standard output.
const StreamStdout Stream = "stdout"

// StreamStderr names the command standard error.
const StreamStderr Stream = "stderr"

// CreateSpec describes the fresh environment a Provider allocates.
type CreateSpec struct {
	// TTL is the lifetime requested from the provider. Zero asks the
	// provider for its own default. A set TTL must cover Config.Timeout
	// plus Config.CleanupTimeout after defaults resolve.
	TTL time.Duration

	// IdempotencyKey is an opaque caller key for providers that support
	// idempotent creation. Empty lets the provider generate a fresh key.
	// A caller that persists a key before Create may repeat the same spec
	// after an unknown outcome, where that provider's Create contract
	// guarantees identity reuse. Serialize calls sharing a key, and keep
	// the provider configuration that scopes identity reuse unchanged.
	// Providers without an idempotency mechanism ignore it.
	IdempotencyKey string
}

// ExecRequest describes the one command a Provider runs.
type ExecRequest struct {
	// Argv is the command and its arguments. The first element names the
	// program. Nothing here passes through a shell on this side, so an
	// argument with spaces or quotes reaches the program unchanged.
	Argv []string

	// Dir is the working directory inside the sandbox. Empty and "."
	// mean the provider default directory, where inputs are staged.
	Dir string

	// Timeout is the time left in the run bound when execution starts.
	// A provider may pass it on as its own command timeout.
	Timeout time.Duration
}

// Provider owns the fresh environments. An implementation lives in its own
// package, the way storage backends do elsewhere in this module. Every
// method honours ctx. An implementation must be safe for concurrent use.
//
// Create returns the new sandbox id. An implementation that learns the id
// and then fails may return both together. Run destroys that sandbox
// before returning the create error. An implementation that loses the
// create reply returns no id, and Run asks for no second allocation. That
// lost environment is the caller's to reconcile provider side, because no
// id ever reached it. Once Create succeeds, the caller may learn the id
// only through Config.OnID.
//
// Put writes body at path inside the sandbox. A set executable asks the
// provider to mark the file executable before any command runs.
//
// Exec runs the command and writes its output to the two writers. It
// returns the exit code with a nil error when the command ran to its end,
// zero or nonzero. It returns a zero code with the transport error when no
// exit was observed, including a lost reply. It must not return both a
// meaningful code and an error.
//
// Get returns the bytes at path. The caller closes the reader.
//
// Destroy removes the sandbox. Destroying an absent sandbox returns an
// error matching ErrNotFound, which Run and Runner.Destroy read as already
// gone.
//
// Inspect reports whether the sandbox still exists. An absent sandbox
// returns an error matching ErrNotFound.
type Provider interface {
	Create(ctx context.Context, spec CreateSpec) (string, error)
	Inspect(ctx context.Context, id string) (bool, error)
	Put(ctx context.Context, id, path string, body io.Reader, executable bool) error
	Exec(ctx context.Context, id string, req ExecRequest, stdout, stderr io.Writer) (int, error)
	Get(ctx context.Context, id, path string) (io.ReadCloser, error)
	Destroy(ctx context.Context, id string) error
}

// Config configures a Runner. The zero value is refused at NewRunner when
// Provider is nil. Every other zero field resolves to the default its
// field comment names.
type Config struct {
	// Provider allocates and owns the environments. It must not be nil.
	Provider Provider

	// Timeout bounds one whole run, staging and collection included.
	// Zero means defaultTimeout.
	Timeout time.Duration

	// CleanupTimeout bounds destruction after the run ends. Zero means
	// defaultCleanupTimeout. The bound runs on a context without the
	// caller's cancellation, so destruction still happens after cancel.
	CleanupTimeout time.Duration

	// TTL is the sandbox lifetime requested from the provider. Zero asks
	// for the provider default. A set value below the resolved Timeout
	// plus CleanupTimeout is refused.
	TTL time.Duration

	// MaxInputBytes bounds each input file. Zero means
	// defaultMaxInputBytes.
	MaxInputBytes int64

	// MaxOutputBytes bounds each captured stream on its own. Zero means
	// defaultMaxOutputBytes.
	MaxOutputBytes int64

	// MaxArtifactBytes bounds each collected artifact and the collected
	// total together. Zero means defaultMaxArtifactBytes.
	MaxArtifactBytes int64

	// OnID runs the moment the provider allocates a sandbox, before any
	// input is staged. Persist the id there to reconcile after a restart.
	// An error skips the command and destroys the sandbox. Nil means no
	// hook. The hook receives the run context.
	OnID func(ctx context.Context, id string) error

	// OnOutput receives each output chunk as the provider writes it. The
	// chunk is a copy the callback may keep. Nil means no progress
	// callback. Calls are serialized, so the callback needs no lock of
	// its own for the two streams. A panicking callback stops capture and
	// becomes the run error. It does not crash the process.
	OnOutput func(stream Stream, chunk []byte)
}

// Runner runs workloads against one Provider under one Config. Create it
// with NewRunner. A Runner is safe for concurrent use.
type Runner struct {
	provider         Provider
	timeout          time.Duration
	cleanupTimeout   time.Duration
	ttl              time.Duration
	maxInputBytes    int64
	maxOutputBytes   int64
	maxArtifactBytes int64
	onID             func(ctx context.Context, id string) error
	onOutput         func(stream Stream, chunk []byte)
}

// NewRunner resolves cfg and returns the Runner. A nil provider, a negative
// limit or bound, and a TTL too short for the resolved bounds are refused
// with ErrInvalid.
func NewRunner(cfg Config) (*Runner, error) {
	if cfg.Provider == nil {
		return nil, fmt.Errorf("sandbox: new runner: %w: provider is nil", ErrInvalid)
	}
	if cfg.Timeout < 0 || cfg.CleanupTimeout < 0 || cfg.TTL < 0 {
		return nil, fmt.Errorf("sandbox: new runner: %w: bounds must not be negative", ErrInvalid)
	}
	if cfg.MaxInputBytes < 0 || cfg.MaxOutputBytes < 0 || cfg.MaxArtifactBytes < 0 {
		return nil, fmt.Errorf("sandbox: new runner: %w: limits must not be negative", ErrInvalid)
	}
	r := &Runner{
		provider:         cfg.Provider,
		timeout:          cfg.Timeout,
		cleanupTimeout:   cfg.CleanupTimeout,
		ttl:              cfg.TTL,
		maxInputBytes:    cfg.MaxInputBytes,
		maxOutputBytes:   cfg.MaxOutputBytes,
		maxArtifactBytes: cfg.MaxArtifactBytes,
		onID:             cfg.OnID,
		onOutput:         cfg.OnOutput,
	}
	if r.timeout == 0 {
		r.timeout = defaultTimeout
	}
	if r.cleanupTimeout == 0 {
		r.cleanupTimeout = defaultCleanupTimeout
	}
	if r.maxInputBytes == 0 {
		r.maxInputBytes = defaultMaxInputBytes
	}
	if r.maxOutputBytes == 0 {
		r.maxOutputBytes = defaultMaxOutputBytes
	}
	if r.maxArtifactBytes == 0 {
		r.maxArtifactBytes = defaultMaxArtifactBytes
	}
	if r.ttl > 0 && (r.ttl < r.timeout || r.ttl-r.timeout < r.cleanupTimeout) {
		return nil, fmt.Errorf("sandbox: new runner: %w: TTL must cover timeout plus cleanup", ErrInvalid)
	}
	return r, nil
}

// File is one input staged into the sandbox before the command runs.
type File struct {
	// Path is the input destination inside the sandbox. It must be a
	// normalized relative path. Absolute paths, parent elements, empty
	// elements, backslashes, and NUL bytes are refused.
	Path string

	// Data is the file content. Empty data stages an empty file.
	Data []byte

	// Executable asks the provider to mark the file executable.
	Executable bool
}

// Artifact is one declared output collected after a zero exit.
type Artifact struct {
	// Path is the collected file path inside the sandbox.
	Path string

	// Data is the complete file content. An oversized artifact never
	// appears here in truncated form.
	Data []byte
}

// Request is one workload. A zero Request is refused.
type Request struct {
	// Argv is the command and its arguments. It must not be empty. No
	// element may carry a NUL byte.
	Argv []string

	// Dir is the working directory for the command. Empty and "." mean
	// the provider default directory. Any other value must be a
	// normalized relative path.
	Dir string

	// Inputs are staged in order before the command runs. Paths must be
	// unique.
	Inputs []File

	// Outputs are collected in order after a zero exit. Paths must be
	// unique. An output may name an input path, which collects the file
	// the command left there.
	Outputs []string
}

// Result is what one run produced. Run returns it even when the error is
// non-nil, so the sandbox id and the cleanup failure stay available to the
// caller. ExitCode is -1 in every result where no exit was observed,
// before allocation as well as after.
type Result struct {
	// ID is the sandbox the provider allocated. It is set as soon as the
	// provider allocation succeeds, even when a later step fails.
	ID string

	// ExitCode is the command exit code. It stays at -1 when no exit was
	// observed, such as a transport failure or a lost reply.
	ExitCode int

	// Stdout is the captured standard output, up to the configured cap.
	Stdout []byte

	// Stderr is the captured standard error, up to the configured cap.
	Stderr []byte

	// Artifacts holds the collected outputs in request order. It stays
	// empty unless the command exited zero within every cap.
	Artifacts []Artifact

	// CleanupErr is the destruction failure when destroying the sandbox
	// failed for a reason other than it already being gone. Nil means
	// the sandbox is gone.
	CleanupErr error
}
