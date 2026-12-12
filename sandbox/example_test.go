package sandbox_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nrynss/keel/job"
	jobsql "github.com/nrynss/keel/job/sqlitestore"
	"github.com/nrynss/keel/sandbox"
	"github.com/nrynss/keel/sandbox/sandcovery"
	"github.com/nrynss/keel/sqlite"
	"github.com/nrynss/keel/stream"
)

// fakeProvider stands in for a real provider in the examples.
// It keeps files in memory and runs the uppercase workload in Exec.
// Nothing it does reaches a network or spends money.
type fakeProvider struct {
	mu          sync.Mutex
	nextID      int
	files       map[string]map[string][]byte
	calls       []string
	blockExec   bool
	entered     chan struct{}
	enteredOnce sync.Once
	destroyed   chan struct{}
	destroys    int
}

var _ sandbox.Provider = (*fakeProvider)(nil)

func newFakeProvider(blockExec bool) *fakeProvider {
	return &fakeProvider{
		files:     map[string]map[string][]byte{},
		blockExec: blockExec,
		entered:   make(chan struct{}),
		destroyed: make(chan struct{}, 1),
	}
}

func (f *fakeProvider) Create(_ context.Context, _ sandbox.CreateSpec) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextID++
	id := fmt.Sprintf("fake-%d", f.nextID)
	f.files[id] = map[string][]byte{}
	f.calls = append(f.calls, "create "+id)
	return id, nil
}

func (f *fakeProvider) Inspect(_ context.Context, id string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "inspect "+id)
	if _, ok := f.files[id]; !ok {
		return false, fmt.Errorf("fake provider: sandbox %s: %w", id, sandbox.ErrNotFound)
	}
	return true, nil
}

func (f *fakeProvider) Put(_ context.Context, id, path string, body io.Reader, _ bool) error {
	data, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	files, ok := f.files[id]
	if !ok {
		return fmt.Errorf("fake provider: sandbox %s: %w", id, sandbox.ErrNotFound)
	}
	files[path] = bytes.Clone(data)
	f.calls = append(f.calls, "put "+path)
	return nil
}

func (f *fakeProvider) Exec(ctx context.Context, id string, _ sandbox.ExecRequest, stdout, _ io.Writer) (int, error) {
	if f.blockExec {
		f.enteredOnce.Do(func() { close(f.entered) })
		<-ctx.Done()
		return 0, ctx.Err()
	}
	f.mu.Lock()
	f.calls = append(f.calls, "exec")
	input, ok := f.files[id]["input.txt"]
	if !ok {
		f.mu.Unlock()
		return 0, fmt.Errorf("fake provider: input.txt: %w", sandbox.ErrNotFound)
	}
	f.files[id]["output.txt"] = bytes.ToUpper(bytes.Clone(input))
	length := len(input)
	f.mu.Unlock()
	if _, err := fmt.Fprintf(stdout, "transformed %d bytes\n", length); err != nil {
		return 0, err
	}
	return 0, nil
}

func (f *fakeProvider) Get(_ context.Context, id, path string) (io.ReadCloser, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "get "+path)
	data, ok := f.files[id][path]
	if !ok {
		return nil, fmt.Errorf("fake provider: %s: %w", path, sandbox.ErrNotFound)
	}
	return io.NopCloser(bytes.NewReader(bytes.Clone(data))), nil
}

func (f *fakeProvider) Destroy(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "destroy "+id)
	f.destroys++
	if _, ok := f.files[id]; !ok {
		return fmt.Errorf("fake provider: sandbox %s: %w", id, sandbox.ErrNotFound)
	}
	delete(f.files, id)
	select {
	case f.destroyed <- struct{}{}:
	default:
	}
	return nil
}

func (f *fakeProvider) destroyCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.destroys
}

// idHolder stores one sandbox id behind a mutex.
// It stands in for a durable row keyed by job id.
// Production code writes that row inside OnID.
type idHolder struct {
	mu sync.Mutex
	id string
}

func (h *idHolder) save(id string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.id = id
}

func (h *idHolder) get() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.id
}

// process runs the fixed uppercase workload through one sandbox run.
// Progress carries a stage and a chunk count only.
// It never carries file bytes or credentials.
func process(ctx context.Context, provider sandbox.Provider, savedID *idHolder, progress func(job.Progress)) ([]byte, error) {
	if progress != nil {
		progress(job.Progress{Stage: "staging"})
	}
	var chunks atomic.Int64
	runner, err := sandbox.NewRunner(sandbox.Config{
		Provider: provider,
		OnID: func(_ context.Context, id string) error {
			savedID.save(id)
			return nil
		},
		OnOutput: func(_ sandbox.Stream, _ []byte) {
			if progress == nil {
				return
			}
			current := chunks.Add(1)
			progress(job.Progress{Stage: "running", Current: &current})
		},
	})
	if err != nil {
		return nil, err
	}
	res, err := runner.Run(ctx, sandbox.Request{
		Argv:    []string{"./uppercase", "input.txt"},
		Inputs:  []sandbox.File{{Path: "input.txt", Data: []byte("hello keel\n")}},
		Outputs: []string{"output.txt"},
	})
	if err != nil {
		return nil, err
	}
	// Run collected the artifact. Report that stage before the job returns.
	if progress != nil {
		progress(job.Progress{Stage: "collecting"})
	}
	if len(res.Artifacts) != 1 {
		return nil, fmt.Errorf("collect output.txt: got %d artifacts", len(res.Artifacts))
	}
	artifact := res.Artifacts[0].Data
	if string(artifact) != "HELLO KEEL\n" {
		return nil, fmt.Errorf("collect output.txt: unexpected bytes")
	}
	if savedID.get() == "" {
		return nil, fmt.Errorf("record sandbox id: id was not saved")
	}
	return artifact, nil
}

func openExampleJobRunner(ctx context.Context) (*job.Runner, func(), error) {
	dir, err := os.MkdirTemp("", "keel-sandbox-example-")
	if err != nil {
		return nil, nil, err
	}
	db, err := sqlite.Open(ctx, sqlite.Config{Path: filepath.Join(dir, "jobs.db")})
	if err != nil {
		_ = os.RemoveAll(dir) // the temp directory holds nothing the example still needs
		return nil, nil, err
	}
	cleanup := func() {
		_ = db.Close()        // the example has ended, so a close failure cannot change its output
		_ = os.RemoveAll(dir) // the temp directory holds nothing the example still needs
	}
	store, err := jobsql.Open(ctx, jobsql.Config{DB: db})
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	runner, err := job.Open(ctx, job.Config{Broker: stream.New(stream.Config{}), Store: store})
	if err != nil {
		cleanup()
		return nil, nil, err
	}
	return runner, cleanup, nil
}

func waitForExampleJob(ctx context.Context, runner *job.Runner, jobID string) (job.Result, error) {
	deadline := time.Now().Add(10 * time.Second)
	for {
		result, err := runner.Result(ctx, jobID)
		if err != nil {
			return job.Result{}, err
		}
		if result.Status != job.StatusRunning && result.Status != job.StatusQueued {
			return result, nil
		}
		if time.Now().After(deadline) {
			return job.Result{}, fmt.Errorf("wait for job %s: timed out", jobID)
		}
		time.Sleep(time.Millisecond)
	}
}

// liveSandcoveryRunner builds a runner over the real Sandcovery provider.
// A live run allocates a billable sandbox.
// It costs real money per run and needs a real key.
func liveSandcoveryRunner(apiKey string) (*sandbox.Runner, error) {
	provider, err := sandcovery.New(sandcovery.Config{APIKey: apiKey})
	if err != nil {
		return nil, err
	}
	return sandbox.NewRunner(sandbox.Config{Provider: provider})
}

// The blank reference keeps the live helper compile checked.
// No example calls it, so no example spends money.
var _ = liveSandcoveryRunner

// ExampleRunner_job runs the fake workload as a job and prints its result.
func ExampleRunner_job() {
	ctx := context.Background()
	runner, cleanup, err := openExampleJobRunner(ctx)
	if err != nil {
		fmt.Println("failed: open job runner:", err)
		return
	}
	defer cleanup()

	fake := newFakeProvider(false)
	savedID := &idHolder{}
	jobID, err := runner.Start(ctx, func(ctx context.Context, progress func(job.Progress)) ([]byte, error) {
		return process(ctx, fake, savedID, progress)
	})
	if err != nil {
		fmt.Println("failed: start job:", err)
		return
	}
	result, err := waitForExampleJob(ctx, runner, jobID)
	if err != nil {
		fmt.Println("failed: wait for job:", err)
		return
	}
	destroyed := fake.destroyCount()
	if result.Status != job.StatusDone || string(result.Data) != "HELLO KEEL\n" || destroyed != 1 || savedID.get() == "" {
		fmt.Println("failed: unexpected job result")
		return
	}

	fmt.Println(result.Status)
	fmt.Print(string(result.Data))
	fmt.Printf("destroyed=%d\n", destroyed)
	// Output:
	// done
	// HELLO KEEL
	// destroyed=1
}

// ExampleRunner_jobCancel cancels a blocked fake run and prints its result.
func ExampleRunner_jobCancel() {
	ctx := context.Background()
	runner, cleanup, err := openExampleJobRunner(ctx)
	if err != nil {
		fmt.Println("failed: open job runner:", err)
		return
	}
	defer cleanup()

	fake := newFakeProvider(true)
	savedID := &idHolder{}
	jobID, err := runner.Start(ctx, func(ctx context.Context, progress func(job.Progress)) ([]byte, error) {
		return process(ctx, fake, savedID, progress)
	})
	if err != nil {
		fmt.Println("failed: start job:", err)
		return
	}
	<-fake.entered
	if err := runner.Cancel(jobID); err != nil {
		fmt.Println("failed: cancel job:", err)
		return
	}
	result, err := waitForExampleJob(ctx, runner, jobID)
	if err != nil {
		fmt.Println("failed: wait for job:", err)
		return
	}
	destroyed := fake.destroyCount()
	if result.Status != job.StatusCancelled || len(result.Data) != 0 || destroyed != 1 || savedID.get() == "" {
		fmt.Println("failed: unexpected cancelled result")
		return
	}

	fmt.Println(result.Status)
	fmt.Println("no artifact")
	fmt.Printf("destroyed=%d\n", destroyed)
	// Output:
	// cancelled
	// no artifact
	// destroyed=1
}
