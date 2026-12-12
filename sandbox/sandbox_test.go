package sandbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var (
	errBoom   = errors.New("boom")
	errHook   = errors.New("hook refused")
	errGone   = errors.New("gone fake")
	errShort  = errors.New("short read")
	errClosed = errors.New("close failed")
)

// fakeProvider records the lifecycle and scripts each step.
type fakeProvider struct {
	mu sync.Mutex

	calls       []string
	createErr   error
	createID    string
	panicCreate bool
	panicGet    map[string]bool
	createTTL   time.Duration
	putErrs     map[string]error
	execFunc    func(ctx context.Context, id string, req ExecRequest, stdout, stderr io.Writer) (int, error)
	getErrs     map[string]error
	getBodies   map[string][]byte
	getShortcut map[string]func() io.ReadCloser
	destroyErr  error
	destroyCtxs []error
	inspectErr  error
	inspectOK   bool

	nextID int
	files  map[string]map[string][]byte
}

type errReader struct {
	data []byte
	err  error
}

func (r *errReader) Read(p []byte) (int, error) {
	if len(r.data) > 0 {
		n := copy(p, r.data)
		r.data = r.data[n:]
		return n, nil
	}
	return 0, r.err
}

func (r *errReader) Close() error { return nil }

type closeErrReader struct {
	data []byte
	pos  int
}

func (r *closeErrReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	n := copy(p, r.data[r.pos:])
	r.pos += n
	return n, nil
}

func (r *closeErrReader) Close() error { return errClosed }

func newFake() *fakeProvider {
	return &fakeProvider{
		putErrs:     map[string]error{},
		getErrs:     map[string]error{},
		getBodies:   map[string][]byte{},
		getShortcut: map[string]func() io.ReadCloser{},
		files:       map[string]map[string][]byte{},
		inspectOK:   true,
		panicGet:    map[string]bool{},
	}
}

func (f *fakeProvider) record(call string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call)
}

func (f *fakeProvider) recorded() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return strings.Join(f.calls, ",")
}

func (f *fakeProvider) Create(_ context.Context, spec CreateSpec) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordLocked("create")
	f.createTTL = spec.TTL
	if f.panicCreate {
		panic("create boom")
	}
	if f.createErr != nil {
		return f.createID, f.createErr
	}
	f.nextID++
	id := fmt.Sprintf("sbx-%d", f.nextID)
	f.files[id] = map[string][]byte{}
	return id, nil
}

func (f *fakeProvider) recordLocked(call string) {
	f.calls = append(f.calls, call)
}

func (f *fakeProvider) Inspect(_ context.Context, id string) (bool, error) {
	f.record("inspect:" + id)
	f.mu.Lock()
	err := f.inspectErr
	ok := f.inspectOK
	f.mu.Unlock()
	if err != nil {
		return false, err
	}
	return ok, nil
}

func (f *fakeProvider) Put(ctx context.Context, id, path string, body io.Reader, executable bool) error {
	data, err := io.ReadAll(body)
	if err != nil {
		f.record("put:" + path + ":readerr")
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordLocked(fmt.Sprintf("put:%s:exec=%v", path, executable))
	if perr, ok := f.putErrs[path]; ok {
		return perr
	}
	if f.files[id] == nil {
		f.files[id] = map[string][]byte{}
	}
	f.files[id][path] = data
	return nil
}

func (f *fakeProvider) Exec(ctx context.Context, id string, req ExecRequest, stdout, stderr io.Writer) (int, error) {
	f.record("exec")
	f.mu.Lock()
	fn := f.execFunc
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, id, req, stdout, stderr)
	}
	return 0, nil
}

func (f *fakeProvider) setFile(id, path string, data []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.files[id] == nil {
		f.files[id] = map[string][]byte{}
	}
	f.files[id][path] = data
}

func (f *fakeProvider) Get(_ context.Context, id, path string) (io.ReadCloser, error) {
	f.record("get:" + path)
	if f.panicGet[path] {
		panic("get boom")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if gerr, ok := f.getErrs[path]; ok {
		return nil, gerr
	}
	if mk, ok := f.getShortcut[path]; ok {
		return mk(), nil
	}
	if body, ok := f.getBodies[path]; ok {
		return io.NopCloser(bytes.NewReader(body)), nil
	}
	if data, ok := f.files[id][path]; ok {
		return io.NopCloser(bytes.NewReader(data)), nil
	}
	return nil, fmt.Errorf("fake: no file %s: %w", path, errGone)
}

func (f *fakeProvider) Destroy(ctx context.Context, id string) error {
	f.record("destroy:" + id)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.destroyCtxs = append(f.destroyCtxs, ctx.Err())
	return f.destroyErr
}

func newRunner(t *testing.T, cfg Config) *Runner {
	t.Helper()
	r, err := NewRunner(cfg)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	return r
}

func TestNewRunnerValidation(t *testing.T) {
	fake := newFake()
	cases := []struct {
		name string
		cfg  Config
	}{
		{name: "nil provider", cfg: Config{}},
		{name: "negative timeout", cfg: Config{Provider: fake, Timeout: -time.Second}},
		{name: "negative cleanup", cfg: Config{Provider: fake, CleanupTimeout: -time.Second}},
		{name: "negative ttl", cfg: Config{Provider: fake, TTL: -time.Second}},
		{name: "negative input limit", cfg: Config{Provider: fake, MaxInputBytes: -1}},
		{name: "negative output limit", cfg: Config{Provider: fake, MaxOutputBytes: -1}},
		{name: "negative artifact limit", cfg: Config{Provider: fake, MaxArtifactBytes: -1}},
		{name: "ttl shorter than bounds", cfg: Config{Provider: fake, Timeout: time.Minute, CleanupTimeout: 30 * time.Second, TTL: time.Minute}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewRunner(tc.cfg); !errors.Is(err, ErrInvalid) {
				t.Fatalf("err = %v, want ErrInvalid", err)
			}
		})
	}
	if _, err := NewRunner(Config{Provider: fake, Timeout: time.Minute, CleanupTimeout: 30 * time.Second, TTL: 90 * time.Second}); err != nil {
		t.Fatalf("ttl exactly covering bounds refused: %v", err)
	}
}

func TestRunProgressAndHook(t *testing.T) {
	fake := newFake()
	var hookIDs []string
	var progress []string
	var progressMu sync.Mutex
	fake.execFunc = func(_ context.Context, id string, _ ExecRequest, stdout, stderr io.Writer) (int, error) {
		_, _ = io.WriteString(stderr, "warn\n")
		_, _ = io.WriteString(stdout, "hel")
		_, _ = io.WriteString(stdout, "lo\n")
		fake.setFile(id, "out.txt", []byte("done"))
		return 0, nil
	}
	r := newRunner(t, Config{
		Provider: fake,
		TTL:      10 * time.Minute,
		OnID: func(_ context.Context, id string) error {
			hookIDs = append(hookIDs, id)
			return nil
		},
		OnOutput: func(stream Stream, chunk []byte) {
			progressMu.Lock()
			defer progressMu.Unlock()
			progress = append(progress, string(stream)+":"+string(chunk))
		},
	})
	res, err := r.Run(context.Background(), Request{
		Argv:    []string{"tool", "in.txt"},
		Inputs:  []File{{Path: "in.txt", Data: []byte("abc"), Executable: true}},
		Outputs: []string{"out.txt"},
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.ID == "" || len(hookIDs) != 1 || hookIDs[0] != res.ID {
		t.Fatalf("hook ids %v, result id %q", hookIDs, res.ID)
	}
	if string(res.Stdout) != "hello\n" || string(res.Stderr) != "warn\n" {
		t.Fatalf("captured stdout %q stderr %q", res.Stdout, res.Stderr)
	}
	wantProgress := []string{"stderr:warn\n", "stdout:hel", "stdout:lo\n"}
	progressMu.Lock()
	defer progressMu.Unlock()
	if strings.Join(progress, "|") != strings.Join(wantProgress, "|") {
		t.Fatalf("progress %v, want %v", progress, wantProgress)
	}
	if fake.createTTL != 10*time.Minute {
		t.Fatalf("create TTL = %v, want 10m", fake.createTTL)
	}
	wantCalls := "create,put:in.txt:exec=true,exec,get:out.txt,destroy:" + res.ID
	if got := fake.recorded(); got != wantCalls {
		t.Fatalf("calls = %q, want %q", got, wantCalls)
	}
}

func TestRunSuccessFull(t *testing.T) {
	fake := newFake()
	fake.execFunc = func(_ context.Context, id string, _ ExecRequest, stdout, _ io.Writer) (int, error) {
		_, _ = io.WriteString(stdout, "done")
		fake.setFile(id, "out.bin", []byte{0, 255, 10})
		return 0, nil
	}
	r := newRunner(t, Config{Provider: fake})
	res, err := r.Run(context.Background(), Request{
		Argv:    []string{"tool"},
		Inputs:  []File{{Path: "in.bin", Data: []byte{0, 1, 2}}},
		Outputs: []string{"out.bin"},
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.ExitCode != 0 || res.CleanupErr != nil {
		t.Fatalf("result %+v", res)
	}
	if len(res.Artifacts) != 1 || res.Artifacts[0].Path != "out.bin" || !bytes.Equal(res.Artifacts[0].Data, []byte{0, 255, 10}) {
		t.Fatalf("artifacts %+v", res.Artifacts)
	}
	got := fake.recorded()
	want := "create,put:in.bin:exec=false,exec,get:out.bin,destroy:" + res.ID
	if got != want {
		t.Fatalf("calls = %q, want %q", got, want)
	}
}

func TestRunValidationBeforeAllocation(t *testing.T) {
	cases := []struct {
		name    string
		req     Request
		wantErr error
	}{
		{name: "empty command", req: Request{}, wantErr: ErrInvalid},
		{name: "empty argv0", req: Request{Argv: []string{""}}, wantErr: ErrInvalid},
		{name: "nul arg", req: Request{Argv: []string{"tool", "a\x00b"}}, wantErr: ErrInvalid},
		{name: "absolute input", req: Request{Argv: []string{"tool"}, Inputs: []File{{Path: "/etc/x"}}}, wantErr: ErrInvalid},
		{name: "parent input", req: Request{Argv: []string{"tool"}, Inputs: []File{{Path: "../x"}}}, wantErr: ErrInvalid},
		{name: "dot input", req: Request{Argv: []string{"tool"}, Inputs: []File{{Path: "./x"}}}, wantErr: ErrInvalid},
		{name: "empty element", req: Request{Argv: []string{"tool"}, Inputs: []File{{Path: "a//b"}}}, wantErr: ErrInvalid},
		{name: "trailing slash", req: Request{Argv: []string{"tool"}, Inputs: []File{{Path: "a/"}}}, wantErr: ErrInvalid},
		{name: "backslash", req: Request{Argv: []string{"tool"}, Inputs: []File{{Path: `a\b`}}}, wantErr: ErrInvalid},
		{name: "duplicate inputs", req: Request{Argv: []string{"tool"}, Inputs: []File{{Path: "a"}, {Path: "a"}}}, wantErr: ErrInvalid},
		{name: "duplicate outputs", req: Request{Argv: []string{"tool"}, Outputs: []string{"a", "a"}}, wantErr: ErrInvalid},
		{name: "bad dir", req: Request{Argv: []string{"tool"}, Dir: "/tmp"}, wantErr: ErrInvalid},
		{name: "oversized input", req: Request{Argv: []string{"tool"}, Inputs: []File{{Path: "a", Data: []byte("12345")}}}, wantErr: ErrTooLarge},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := newFake()
			r := newRunner(t, Config{Provider: fake, MaxInputBytes: 4})
			if _, err := r.Run(context.Background(), tc.req); !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want errors.Is %v", err, tc.wantErr)
			}
			if got := fake.recorded(); got != "" {
				t.Fatalf("provider called for invalid request: %q", got)
			}
		})
	}
}

func TestRunCreateFailureAllocatesOnce(t *testing.T) {
	fake := newFake()
	fake.createErr = errBoom
	r := newRunner(t, Config{Provider: fake})
	res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}})
	if !errors.Is(err, errBoom) {
		t.Fatalf("err = %v", err)
	}
	if res.ID != "" || res.ExitCode != -1 {
		t.Fatalf("result %+v, want no id and exit -1", res)
	}
	if got := fake.recorded(); got != "create" {
		t.Fatalf("calls = %q, want one create and no destroy", got)
	}
}

func TestRunHookFailureSkipsExecution(t *testing.T) {
	fake := newFake()
	r := newRunner(t, Config{Provider: fake, OnID: func(context.Context, string) error { return errHook }})
	res, err := r.Run(context.Background(), Request{
		Argv:   []string{"tool"},
		Inputs: []File{{Path: "in.txt", Data: []byte("x")}},
	})
	if !errors.Is(err, errHook) {
		t.Fatalf("err = %v, want errHook", err)
	}
	if res.ID == "" || res.CleanupErr != nil {
		t.Fatalf("result %+v", res)
	}
	want := "create,destroy:" + res.ID
	if got := fake.recorded(); got != want {
		t.Fatalf("calls = %q, want %q", got, want)
	}
}

func TestRunStageFailureDestroysOnce(t *testing.T) {
	fake := newFake()
	fake.putErrs["b.txt"] = errBoom
	r := newRunner(t, Config{Provider: fake})
	res, err := r.Run(context.Background(), Request{
		Argv:   []string{"tool"},
		Inputs: []File{{Path: "a.txt", Data: []byte("a")}, {Path: "b.txt", Data: []byte("b")}},
	})
	if !errors.Is(err, errBoom) {
		t.Fatalf("err = %v", err)
	}
	want := "create,put:a.txt:exec=false,put:b.txt:exec=false,destroy:" + res.ID
	if got := fake.recorded(); got != want {
		t.Fatalf("calls = %q, want %q", got, want)
	}
	if res.ExitCode != -1 {
		t.Fatalf("exit = %d, want -1", res.ExitCode)
	}
}

func TestRunCancelDuringExecStillCleansUp(t *testing.T) {
	fake := newFake()
	entered := make(chan struct{})
	fake.execFunc = func(ctx context.Context, _ string, _ ExecRequest, _, _ io.Writer) (int, error) {
		close(entered)
		<-ctx.Done()
		return 0, ctx.Err()
	}
	r := newRunner(t, Config{Provider: fake})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := r.Run(ctx, Request{Argv: []string{"tool"}})
		done <- err
	}()
	<-entered
	cancel()
	err := <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.destroyCtxs) != 1 || fake.destroyCtxs[0] != nil {
		t.Fatalf("destroy ctx errs = %v, want one live context", fake.destroyCtxs)
	}
}

func TestRunNonzeroExitSkipsCollect(t *testing.T) {
	fake := newFake()
	fake.execFunc = func(_ context.Context, id string, _ ExecRequest, _, stderr io.Writer) (int, error) {
		_, _ = io.WriteString(stderr, "bad input")
		fake.setFile(id, "out.txt", []byte("should not collect"))
		return 3, nil
	}
	r := newRunner(t, Config{Provider: fake})
	res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}, Outputs: []string{"out.txt"}})
	if !errors.Is(err, ErrExited) {
		t.Fatalf("err = %v, want ErrExited", err)
	}
	if res.ExitCode != 3 || len(res.Artifacts) != 0 || string(res.Stderr) != "bad input" {
		t.Fatalf("result %+v", res)
	}
	if strings.Contains(fake.recorded(), "get:") {
		t.Fatalf("collect ran after nonzero exit: %q", fake.recorded())
	}
}

func TestRunTransportErrorHasNoExit(t *testing.T) {
	fake := newFake()
	fake.execFunc = func(_ context.Context, _ string, _ ExecRequest, _, _ io.Writer) (int, error) {
		return 0, errBoom
	}
	r := newRunner(t, Config{Provider: fake})
	res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}, Outputs: []string{"out.txt"}})
	if !errors.Is(err, errBoom) || errors.Is(err, ErrExited) {
		t.Fatalf("err = %v", err)
	}
	if res.ExitCode != -1 || len(res.Artifacts) != 0 {
		t.Fatalf("result %+v", res)
	}
}

func TestRunOutputLimits(t *testing.T) {
	t.Run("exactly at cap passes", func(t *testing.T) {
		fake := newFake()
		fake.execFunc = func(_ context.Context, _ string, _ ExecRequest, stdout, _ io.Writer) (int, error) {
			_, _ = io.WriteString(stdout, "abcd")
			return 0, nil
		}
		r := newRunner(t, Config{Provider: fake, MaxOutputBytes: 4})
		res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}})
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if string(res.Stdout) != "abcd" {
			t.Fatalf("stdout %q", res.Stdout)
		}
	})
	t.Run("one past stdout cap fails and skips collect", func(t *testing.T) {
		fake := newFake()
		fake.execFunc = func(_ context.Context, id string, _ ExecRequest, stdout, _ io.Writer) (int, error) {
			_, _ = io.WriteString(stdout, "abcde")
			fake.setFile(id, "out.txt", []byte("x"))
			return 0, nil
		}
		r := newRunner(t, Config{Provider: fake, MaxOutputBytes: 4})
		res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}, Outputs: []string{"out.txt"}})
		if !errors.Is(err, ErrTooLarge) {
			t.Fatalf("err = %v, want ErrTooLarge", err)
		}
		if string(res.Stdout) != "abcd" || len(res.Artifacts) != 0 {
			t.Fatalf("result %+v", res)
		}
		if strings.Contains(fake.recorded(), "get:") {
			t.Fatalf("collect ran after overflow: %q", fake.recorded())
		}
	})
	t.Run("stderr overflow names stderr", func(t *testing.T) {
		fake := newFake()
		fake.execFunc = func(_ context.Context, _ string, _ ExecRequest, _, stderr io.Writer) (int, error) {
			_, _ = io.WriteString(stderr, "12345")
			return 0, nil
		}
		r := newRunner(t, Config{Provider: fake, MaxOutputBytes: 4})
		_, err := r.Run(context.Background(), Request{Argv: []string{"tool"}})
		if !errors.Is(err, ErrTooLarge) || !strings.Contains(err.Error(), "stderr") {
			t.Fatalf("err = %v", err)
		}
	})
}

func TestRunArtifactLimits(t *testing.T) {
	t.Run("exactly at cap passes", func(t *testing.T) {
		fake := newFake()
		fake.getBodies["out.bin"] = []byte{1, 2, 3, 4}
		r := newRunner(t, Config{Provider: fake, MaxArtifactBytes: 4})
		res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}, Outputs: []string{"out.bin"}})
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if len(res.Artifacts) != 1 || !bytes.Equal(res.Artifacts[0].Data, []byte{1, 2, 3, 4}) {
			t.Fatalf("artifacts %+v", res.Artifacts)
		}
	})
	t.Run("one past cap omits artifact", func(t *testing.T) {
		fake := newFake()
		fake.getBodies["out.bin"] = []byte{1, 2, 3, 4, 5}
		r := newRunner(t, Config{Provider: fake, MaxArtifactBytes: 4})
		res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}, Outputs: []string{"out.bin"}})
		if !errors.Is(err, ErrTooLarge) {
			t.Fatalf("err = %v", err)
		}
		if len(res.Artifacts) != 0 {
			t.Fatalf("artifacts %+v, want none", res.Artifacts)
		}
	})
	t.Run("total past cap clears the whole set", func(t *testing.T) {
		fake := newFake()
		fake.getBodies["a.bin"] = []byte{1, 2, 3}
		fake.getBodies["b.bin"] = []byte{4, 5}
		r := newRunner(t, Config{Provider: fake, MaxArtifactBytes: 4})
		res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}, Outputs: []string{"a.bin", "b.bin"}})
		if !errors.Is(err, ErrTooLarge) {
			t.Fatalf("err = %v", err)
		}
		if len(res.Artifacts) != 0 {
			t.Fatalf("artifacts %+v, want none after a failed collect", res.Artifacts)
		}
	})
	t.Run("zero byte artifact passes", func(t *testing.T) {
		fake := newFake()
		fake.getBodies["empty"] = []byte{}
		r := newRunner(t, Config{Provider: fake, MaxArtifactBytes: 4})
		res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}, Outputs: []string{"empty"}})
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if len(res.Artifacts) != 1 || len(res.Artifacts[0].Data) != 0 {
			t.Fatalf("artifacts %+v", res.Artifacts)
		}
	})
}

func TestRunCollectReadFailures(t *testing.T) {
	t.Run("missing output", func(t *testing.T) {
		fake := newFake()
		r := newRunner(t, Config{Provider: fake})
		res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}, Outputs: []string{"nope.txt"}})
		if !errors.Is(err, errGone) {
			t.Fatalf("err = %v", err)
		}
		if len(res.Artifacts) != 0 || res.CleanupErr != nil {
			t.Fatalf("result %+v", res)
		}
	})
	t.Run("short read", func(t *testing.T) {
		fake := newFake()
		fake.getShortcut["out.txt"] = func() io.ReadCloser {
			return &errReader{data: []byte("ab"), err: errShort}
		}
		r := newRunner(t, Config{Provider: fake})
		res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}, Outputs: []string{"out.txt"}})
		if !errors.Is(err, errShort) {
			t.Fatalf("err = %v", err)
		}
		if len(res.Artifacts) != 0 {
			t.Fatalf("artifacts %+v", res.Artifacts)
		}
	})
	t.Run("close failure", func(t *testing.T) {
		fake := newFake()
		fake.getShortcut["out.txt"] = func() io.ReadCloser {
			return &closeErrReader{data: []byte("ab")}
		}
		r := newRunner(t, Config{Provider: fake})
		res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}, Outputs: []string{"out.txt"}})
		if !errors.Is(err, errClosed) {
			t.Fatalf("err = %v", err)
		}
		if len(res.Artifacts) != 0 {
			t.Fatalf("artifacts %+v", res.Artifacts)
		}
	})
}

func TestRunCleanupFailureSurfaces(t *testing.T) {
	t.Run("success plus destroy failure", func(t *testing.T) {
		fake := newFake()
		fake.destroyErr = errBoom
		fake.getBodies["out.txt"] = []byte("kept")
		r := newRunner(t, Config{Provider: fake})
		res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}, Outputs: []string{"out.txt"}})
		if !errors.Is(err, errBoom) {
			t.Fatalf("err = %v", err)
		}
		if !errors.Is(res.CleanupErr, errBoom) {
			t.Fatalf("cleanup err = %v", res.CleanupErr)
		}
		if res.ID == "" || len(res.Artifacts) != 1 {
			t.Fatalf("result %+v", res)
		}
	})
	t.Run("failure plus destroy failure keeps both", func(t *testing.T) {
		fake := newFake()
		fake.destroyErr = errBoom
		fake.execFunc = func(_ context.Context, _ string, _ ExecRequest, _, _ io.Writer) (int, error) {
			return 0, errHook
		}
		r := newRunner(t, Config{Provider: fake})
		res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}})
		if !errors.Is(err, errHook) || !errors.Is(err, errBoom) {
			t.Fatalf("err = %v, want both causes", err)
		}
		if !errors.Is(res.CleanupErr, errBoom) || res.ID == "" {
			t.Fatalf("result %+v", res)
		}
	})
	t.Run("already gone destroy counts as cleaned", func(t *testing.T) {
		fake := newFake()
		fake.destroyErr = fmt.Errorf("fake: %w", ErrNotFound)
		r := newRunner(t, Config{Provider: fake})
		res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}})
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if res.CleanupErr != nil {
			t.Fatalf("cleanup err = %v", res.CleanupErr)
		}
	})
}

func TestInspectAndDestroyReconcile(t *testing.T) {
	fake := newFake()
	r := newRunner(t, Config{Provider: fake})

	exists, err := r.Inspect(context.Background(), "sbx-9")
	if err != nil || !exists {
		t.Fatalf("inspect exists=%v err=%v", exists, err)
	}
	fake.inspectErr = fmt.Errorf("fake: %w", ErrNotFound)
	exists, err = r.Inspect(context.Background(), "sbx-9")
	if err != nil || exists {
		t.Fatalf("inspect gone exists=%v err=%v", exists, err)
	}
	fake.inspectErr = errBoom
	if _, err := r.Inspect(context.Background(), "sbx-9"); !errors.Is(err, errBoom) {
		t.Fatalf("inspect err = %v", err)
	}
	if _, err := r.Inspect(context.Background(), ""); !errors.Is(err, ErrInvalid) {
		t.Fatalf("inspect empty id err = %v", err)
	}

	fake.destroyErr = fmt.Errorf("fake: %w", ErrNotFound)
	if err := r.Destroy(context.Background(), "sbx-9"); err != nil {
		t.Fatalf("destroy gone: %v", err)
	}
	fake.destroyErr = errBoom
	if err := r.Destroy(context.Background(), "sbx-9"); !errors.Is(err, errBoom) {
		t.Fatalf("destroy err = %v", err)
	}
	// A cancelled caller context still reaches the provider with a live
	// cleanup context.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	fake.destroyErr = nil
	if err := r.Destroy(ctx, "sbx-9"); err != nil {
		t.Fatalf("destroy cancelled ctx: %v", err)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	last := fake.destroyCtxs[len(fake.destroyCtxs)-1]
	if last != nil {
		t.Fatalf("destroy ctx err = %v, want live cleanup context", last)
	}
}

func TestRunPanickingHookStillDestroys(t *testing.T) {
	fake := newFake()
	r := newRunner(t, Config{Provider: fake, OnID: func(context.Context, string) error {
		panic("hook boom")
	}})
	res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}})
	if err == nil || !strings.Contains(err.Error(), "panicked") {
		t.Fatalf("err = %v, want a recovered panic error", err)
	}
	if res.ID == "" || res.ExitCode != -1 {
		t.Fatalf("result %+v", res)
	}
	want := "create,destroy:" + res.ID
	if got := fake.recorded(); got != want {
		t.Fatalf("calls = %q, want %q", got, want)
	}
}

func TestRunPanickingProviderStillDestroys(t *testing.T) {
	fake := newFake()
	fake.execFunc = func(context.Context, string, ExecRequest, io.Writer, io.Writer) (int, error) {
		panic("exec boom")
	}
	r := newRunner(t, Config{Provider: fake})
	res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}})
	if err == nil || !strings.Contains(err.Error(), "panicked") {
		t.Fatalf("err = %v, want a recovered panic error", err)
	}
	if res.ID == "" {
		t.Fatalf("result %+v, want the id kept", res)
	}
	if got := fake.recorded(); !strings.Contains(got, "destroy:"+res.ID) {
		t.Fatalf("calls = %q, want destroy attempted", got)
	}
}

func TestRunCreateErrorWithIDDestroysIt(t *testing.T) {
	fake := newFake()
	fake.createErr = errBoom
	fake.createID = "sbx-lost"
	r := newRunner(t, Config{Provider: fake})
	res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}})
	if !errors.Is(err, errBoom) {
		t.Fatalf("err = %v", err)
	}
	if res.ID != "sbx-lost" || res.ExitCode != -1 {
		t.Fatalf("result %+v", res)
	}
	if got := fake.recorded(); got != "create,destroy:sbx-lost" {
		t.Fatalf("calls = %q, want create then destroy of the returned id", got)
	}
}

func TestRunOverflowJoinsNonzeroExit(t *testing.T) {
	fake := newFake()
	fake.execFunc = func(_ context.Context, _ string, _ ExecRequest, stdout, _ io.Writer) (int, error) {
		_, _ = io.WriteString(stdout, "12345")
		return 3, nil
	}
	r := newRunner(t, Config{Provider: fake, MaxOutputBytes: 4})
	res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}})
	if !errors.Is(err, ErrTooLarge) || !errors.Is(err, ErrExited) {
		t.Fatalf("err = %v, want both ErrTooLarge and ErrExited", err)
	}
	if res.ExitCode != 3 {
		t.Fatalf("exit = %d, want 3", res.ExitCode)
	}
}

func TestRunFailedCollectClearsArtifacts(t *testing.T) {
	fake := newFake()
	fake.getBodies["good.txt"] = []byte("kept?")
	r := newRunner(t, Config{Provider: fake})
	res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}, Outputs: []string{"good.txt", "missing.txt"}})
	if err == nil {
		t.Fatal("expected collect failure")
	}
	if len(res.Artifacts) != 0 {
		t.Fatalf("artifacts %+v, want none after a failed collect", res.Artifacts)
	}
}

func TestRunConcurrentStreamWrites(t *testing.T) {
	fake := newFake()
	fake.execFunc = func(_ context.Context, _ string, _ ExecRequest, stdout, _ io.Writer) (int, error) {
		var wg sync.WaitGroup
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 50 {
					_, _ = io.WriteString(stdout, "ab")
				}
			}()
		}
		wg.Wait()
		return 0, nil
	}
	r := newRunner(t, Config{Provider: fake})
	res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(res.Stdout) != 400 {
		t.Fatalf("stdout len = %d, want 400", len(res.Stdout))
	}
}

func TestRunLimitExtremes(t *testing.T) {
	t.Run("max int64 artifact cap collects", func(t *testing.T) {
		fake := newFake()
		fake.getBodies["out.bin"] = []byte("12345")
		r := newRunner(t, Config{Provider: fake, MaxArtifactBytes: maxInt64})
		res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}, Outputs: []string{"out.bin"}})
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if len(res.Artifacts) != 1 || string(res.Artifacts[0].Data) != "12345" {
			t.Fatalf("artifacts %+v", res.Artifacts)
		}
	})
	t.Run("huge bounds refuse a short TTL", func(t *testing.T) {
		fake := newFake()
		huge := time.Duration(maxInt64 / 2)
		if _, err := NewRunner(Config{Provider: fake, Timeout: huge, CleanupTimeout: huge, TTL: time.Second}); !errors.Is(err, ErrInvalid) {
			t.Fatalf("err = %v, want ErrInvalid", err)
		}
	})
}

func TestRunPanickingCreateIsRecovered(t *testing.T) {
	fake := newFake()
	fake.panicCreate = true
	r := newRunner(t, Config{Provider: fake})
	res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}})
	if err == nil || !strings.Contains(err.Error(), "create panicked") {
		t.Fatalf("err = %v, want a recovered create panic", err)
	}
	if res.ExitCode != -1 || res.ID != "" {
		t.Fatalf("result %+v", res)
	}
	if got := fake.recorded(); got != "create" {
		t.Fatalf("calls = %q, want create only", got)
	}
}

func TestRunPanickingOutputCallback(t *testing.T) {
	t.Run("same goroutine stops capture and poisons nothing", func(t *testing.T) {
		fake := newFake()
		fake.execFunc = func(_ context.Context, _ string, _ ExecRequest, stdout, stderr io.Writer) (int, error) {
			_, _ = io.WriteString(stdout, "hel")
			_, _ = io.WriteString(stdout, "lo")
			_, _ = io.WriteString(stderr, "warn")
			return 0, nil
		}
		calls := 0
		panicOnce := true
		r := newRunner(t, Config{Provider: fake, OnOutput: func(Stream, []byte) {
			calls++
			if panicOnce {
				panicOnce = false
				panic("output boom")
			}
		}})
		res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}})
		if err == nil || !strings.Contains(err.Error(), "output callback panicked") {
			t.Fatalf("err = %v, want the callback panic", err)
		}
		if calls != 1 {
			t.Fatalf("callback calls = %d, want exactly the panicking call", calls)
		}
		if res.ID == "" || !strings.Contains(fake.recorded(), "destroy:"+res.ID) {
			t.Fatalf("calls = %q, want destroy attempted", fake.recorded())
		}
		// The shared callback mutex must not stay locked. A second run on
		// the same runner reaches its callbacks again.
		res2, err := r.Run(context.Background(), Request{Argv: []string{"tool"}})
		if err != nil {
			t.Fatalf("second run: %v", err)
		}
		if string(res2.Stdout) != "hello" || calls != 4 {
			t.Fatalf("second run stdout %q callback calls %d", res2.Stdout, calls)
		}
	})
	t.Run("writer goroutine panic is recovered in the writer", func(t *testing.T) {
		fake := newFake()
		fake.execFunc = func(_ context.Context, _ string, _ ExecRequest, stdout, _ io.Writer) (int, error) {
			done := make(chan struct{})
			go func() {
				defer close(done)
				_, _ = io.WriteString(stdout, "chunk")
			}()
			<-done
			return 0, nil
		}
		r := newRunner(t, Config{Provider: fake, OnOutput: func(Stream, []byte) {
			panic("output boom")
		}})
		res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}})
		if err == nil || !strings.Contains(err.Error(), "output callback panicked") {
			t.Fatalf("err = %v, want the callback panic", err)
		}
		if !strings.Contains(fake.recorded(), "destroy:"+res.ID) {
			t.Fatalf("calls = %q, want destroy attempted", fake.recorded())
		}
	})
}

func TestRunPanicDuringCollectClearsArtifacts(t *testing.T) {
	fake := newFake()
	fake.getBodies["good.txt"] = []byte("kept?")
	fake.panicGet["boom.txt"] = true
	r := newRunner(t, Config{Provider: fake})
	res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}, Outputs: []string{"good.txt", "boom.txt"}})
	if err == nil || !strings.Contains(err.Error(), "panicked") {
		t.Fatalf("err = %v, want a recovered panic", err)
	}
	if len(res.Artifacts) != 0 {
		t.Fatalf("artifacts %+v, want none after a collect panic", res.Artifacts)
	}
	if !strings.Contains(fake.recorded(), "destroy:"+res.ID) {
		t.Fatalf("calls = %q, want destroy attempted", fake.recorded())
	}
}

func TestRunOverflowSurvivesTransportError(t *testing.T) {
	fake := newFake()
	fake.execFunc = func(_ context.Context, _ string, _ ExecRequest, stdout, _ io.Writer) (int, error) {
		_, _ = io.WriteString(stdout, "12345")
		return 0, errBoom
	}
	r := newRunner(t, Config{Provider: fake, MaxOutputBytes: 4})
	res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}})
	if !errors.Is(err, ErrTooLarge) || !errors.Is(err, errBoom) {
		t.Fatalf("err = %v, want both overflow and transport causes", err)
	}
	if res.ExitCode != -1 {
		t.Fatalf("exit = %d, want -1", res.ExitCode)
	}
}

func TestRunConcurrentCallbackPanicRunsOnce(t *testing.T) {
	fake := newFake()
	fake.execFunc = func(_ context.Context, _ string, _ ExecRequest, stdout, stderr io.Writer) (int, error) {
		var wg sync.WaitGroup
		for range 25 {
			wg.Add(2)
			go func() {
				defer wg.Done()
				_, _ = io.WriteString(stdout, "chunk")
			}()
			go func() {
				defer wg.Done()
				_, _ = io.WriteString(stderr, "chunk")
			}()
		}
		wg.Wait()
		return 0, nil
	}
	var calls int64
	r := newRunner(t, Config{Provider: fake, OnOutput: func(Stream, []byte) {
		atomic.AddInt64(&calls, 1)
		panic("output boom")
	}})
	res, err := r.Run(context.Background(), Request{Argv: []string{"tool"}})
	if err == nil || !strings.Contains(err.Error(), "output callback panicked") {
		t.Fatalf("err = %v, want the callback panic", err)
	}
	if got := atomic.LoadInt64(&calls); got != 1 {
		t.Fatalf("callback ran %d times, want exactly once before the panic stopped it", got)
	}
	if !strings.Contains(fake.recorded(), "destroy:"+res.ID) {
		t.Fatalf("calls = %q, want destroy attempted", fake.recorded())
	}
}

func TestRunConcurrentIsolated(t *testing.T) {
	fake := newFake()
	fake.execFunc = func(_ context.Context, id string, _ ExecRequest, _, _ io.Writer) (int, error) {
		fake.mu.Lock()
		in := append([]byte(nil), fake.files[id]["in.txt"]...)
		fake.mu.Unlock()
		out := bytes.ToUpper(in)
		fake.setFile(id, "out.txt", out)
		return 0, nil
	}
	r := newRunner(t, Config{Provider: fake})
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			res, err := r.Run(context.Background(), Request{
				Argv:    []string{"tool"},
				Inputs:  []File{{Path: "in.txt", Data: []byte(fmt.Sprintf("job-%d", n))}},
				Outputs: []string{"out.txt"},
			})
			if err != nil {
				errs <- err
				return
			}
			want := strings.ToUpper(fmt.Sprintf("job-%d", n))
			if len(res.Artifacts) != 1 || string(res.Artifacts[0].Data) != want {
				errs <- fmt.Errorf("run %d artifacts %q, want %q", n, res.Artifacts, want)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}
