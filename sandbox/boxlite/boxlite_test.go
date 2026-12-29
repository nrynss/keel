package boxlite_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nrynss/keel/sandbox"
	"github.com/nrynss/keel/sandbox/boxlite"
)

// testImage is pinned by digest, so every run boots the same files.
// The mirror allows more anonymous pulls than Docker Hub.
const testImage = "mirror.gcr.io/library/alpine@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f"

// childEnv selects the helper a re-executed test binary runs instead of the tests.
const childEnv = "KEEL_BOXLITE_CHILD"

// shared is the provider most tests use, because one directory admits one runtime.
var shared *boxlite.Provider

// seed is a home directory that already holds testImage, for tests to copy.
// One pull per run stays below the rate limits of a public registry.
var seed string

func TestMain(m *testing.M) {
	switch os.Getenv(childEnv) {
	case "crash", "reports-off", "reports-on":
		os.Exit(child(os.Getenv(childEnv)))
	}
	os.Exit(run(m))
}

func run(m *testing.M) int {
	if !kvm() {
		if os.Getenv("KEEL_REQUIRE_KVM") != "" {
			fmt.Fprintln(os.Stderr, "KEEL_REQUIRE_KVM is set and /dev/kvm is not usable")
			return 1
		}
		return m.Run()
	}
	dir, err := os.MkdirTemp("", "keel-boxlite-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer os.RemoveAll(dir)
	seed = filepath.Join(dir, "seed")
	home := filepath.Join(dir, "shared")
	if err := errors.Join(pull(seed), copyImages(home)); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	shared, err = boxlite.New(boxlite.Config{HomeDir: home, Image: testImage})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer shared.Close()
	return m.Run()
}

// pull fills home with testImage by starting one sandbox from it.
func pull(home string) error {
	p, err := boxlite.New(boxlite.Config{HomeDir: home, Image: testImage})
	if err != nil {
		return err
	}
	id, err := p.Create(context.Background(), sandbox.CreateSpec{})
	if err == nil {
		err = p.Destroy(context.Background(), id)
	}
	return errors.Join(err, p.Close())
}

// seededHome returns a private home directory that already holds testImage.
func seededHome(t *testing.T) string {
	t.Helper()
	home := filepath.Join(t.TempDir(), "home")
	if err := copyImages(home); err != nil {
		t.Fatal(err)
	}
	return home
}

// copyImages copies the pulled image files from seed into home.
// The rest of a home directory records absolute paths, so no copy of it works.
func copyImages(home string) error {
	return os.CopyFS(filepath.Join(home, "images"), os.DirFS(filepath.Join(seed, "images")))
}

// child runs one helper process and returns its exit code.
func child(mode string) int {
	p, err := boxlite.New(boxlite.Config{HomeDir: os.Args[1], Image: testImage, UsageReports: mode == "reports-on"})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer p.Close()
	id, err := p.Create(context.Background(), sandbox.CreateSpec{})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	fmt.Println(id)
	if mode == "crash" {
		time.Sleep(time.Minute) // the parent kills this process long before
	}
	return 0
}

func kvm() bool {
	f, err := os.OpenFile("/dev/kvm", os.O_RDWR, 0)
	if err != nil {
		return false
	}
	return f.Close() == nil
}

// live returns the shared provider, or skips where no virtual machine can run.
func live(t *testing.T) *boxlite.Provider {
	t.Helper()
	if shared == nil {
		t.Skip("/dev/kvm is not usable")
	}
	return shared
}

// box creates one sandbox that the test removes at its end.
func box(t *testing.T, p *boxlite.Provider) string {
	t.Helper()
	id, err := p.Create(t.Context(), sandbox.CreateSpec{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := p.Destroy(context.Background(), id); err != nil && !errors.Is(err, sandbox.ErrNotFound) {
			t.Error(err)
		}
	})
	return id
}

func sh(script string) sandbox.ExecRequest {
	return sandbox.ExecRequest{Argv: []string{"sh", "-c", script}}
}

func TestNewRefusesUnusableConfig(t *testing.T) {
	for name, cfg := range map[string]boxlite.Config{
		"home":  {Image: testImage},
		"image": {HomeDir: t.TempDir()},
		"nul":   {HomeDir: t.TempDir(), Image: "a\x00b"},
	} {
		if _, err := boxlite.New(cfg); !errors.Is(err, sandbox.ErrInvalid) {
			t.Errorf("%s: got %v, want ErrInvalid", name, err)
		}
	}
}

func TestZeroProviderIsRefused(t *testing.T) {
	var p boxlite.Provider
	if _, err := p.Create(t.Context(), sandbox.CreateSpec{}); !errors.Is(err, sandbox.ErrInvalid) {
		t.Errorf("create: got %v, want ErrInvalid", err)
	}
	if err := p.Close(); err != nil {
		t.Error(err)
	}
}

func TestRunnerRunsOneWorkload(t *testing.T) {
	t.Parallel()
	p := live(t)
	var saved string
	r, err := sandbox.NewRunner(sandbox.Config{
		Provider: p,
		Timeout:  time.Minute,
		OnID:     func(_ context.Context, id string) error { saved = id; return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	res, err := r.Run(t.Context(), sandbox.Request{
		Argv: []string{"./bin/tool", "two words", "$HOME 'x'", "in.txt"},
		Inputs: []sandbox.File{
			{Path: "bin/tool", Data: []byte("#!/bin/sh\nprintf '%s|%s|' \"$1\" \"$2\"\necho warn >&2\nmkdir out\ntr a-z A-Z < \"$3\" > out/result\n"), Executable: true},
			{Path: "in.txt", Data: []byte("hello\x00world")},
			{Path: "empty"},
		},
		Outputs: []string{"out/result", "empty"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := string(res.Stdout); got != "two words|$HOME 'x'|" {
		t.Errorf("stdout %q", got)
	}
	if got := string(res.Stderr); got != "warn\n" {
		t.Errorf("stderr %q", got)
	}
	if got := string(res.Artifacts[0].Data); got != "HELLO\x00WORLD" {
		t.Errorf("artifact %q", got)
	}
	if len(res.Artifacts[1].Data) != 0 {
		t.Errorf("empty artifact holds %d bytes", len(res.Artifacts[1].Data))
	}
	if saved != res.ID || saved == "" {
		t.Errorf("OnID saw %q, result names %q", saved, res.ID)
	}
	if _, err := p.Inspect(t.Context(), res.ID); !errors.Is(err, sandbox.ErrNotFound) {
		t.Errorf("inspect after run: got %v, want ErrNotFound", err)
	}
}

func TestExecReportsExitCodes(t *testing.T) {
	t.Parallel()
	p := live(t)
	id := box(t, p)
	for _, tc := range []struct {
		req  sandbox.ExecRequest
		want int
	}{
		{sh("exit 0"), 0},
		{sh("exit 7"), 7},
		{sh("kill -9 $$"), 137},
		{sandbox.ExecRequest{Argv: []string{"/no/such/program"}}, 127},
	} {
		code, err := p.Exec(t.Context(), id, tc.req, nil, nil)
		if err != nil || code != tc.want {
			t.Errorf("%q: got %d, %v, want %d", tc.req.Argv, code, err, tc.want)
		}
	}
}

func TestExecUsesDir(t *testing.T) {
	t.Parallel()
	p := live(t)
	id := box(t, p)
	if err := p.Put(t.Context(), id, "a/b/f", strings.NewReader("x"), false); err != nil {
		t.Fatal(err)
	}
	for dir, want := range map[string]string{"": "/workspace\n", ".": "/workspace\n", "a/b": "/workspace/a/b\n"} {
		var out bytes.Buffer
		if _, err := p.Exec(t.Context(), id, sandbox.ExecRequest{Argv: []string{"pwd"}, Dir: dir}, &out, nil); err != nil {
			t.Fatal(err)
		}
		if out.String() != want {
			t.Errorf("dir %q: got %q, want %q", dir, out.String(), want)
		}
	}
}

func TestExecTimeoutKillsCommand(t *testing.T) {
	t.Parallel()
	p := live(t)
	id := box(t, p)
	req := sh("trap '' HUP INT TERM PIPE; i=0; while :; do i=$((i+1)); echo $i > beat; sleep 0.01; done")
	req.Timeout = 300 * time.Millisecond
	code, err := p.Exec(t.Context(), id, req, nil, nil)
	if !errors.Is(err, context.DeadlineExceeded) || code != 0 {
		t.Fatalf("got %d, %v, want 0 and DeadlineExceeded", code, err)
	}
	beat := func() string {
		var out bytes.Buffer
		if code, err := p.Exec(t.Context(), id, sandbox.ExecRequest{Argv: []string{"cat", "beat"}}, &out, nil); err != nil || code != 0 {
			t.Fatal(code, err)
		}
		return out.String()
	}
	time.Sleep(100 * time.Millisecond)
	first := beat()
	time.Sleep(300 * time.Millisecond)
	if beat() != first {
		t.Error("the command survived its timeout")
	}
}

func TestExecTimeoutWaitsForWriteInProgress(t *testing.T) {
	t.Parallel()
	p := live(t)
	id := box(t, p)
	req := sandbox.ExecRequest{Argv: []string{"yes"}, Timeout: 300 * time.Millisecond}
	var writes, finished int // unguarded on purpose, the race detector watches late writes
	_, err := p.Exec(t.Context(), id, req, writerFunc(func(b []byte) (int, error) {
		writes++
		time.Sleep(6 * time.Second) // longer than the provider waits for the kill
		finished++
		return len(b), nil
	}), nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want DeadlineExceeded", err)
	}
	if writes == 0 || writes != finished {
		t.Errorf("Exec returned after %d writes began and %d finished", writes, finished)
	}
	before := writes
	time.Sleep(200 * time.Millisecond)
	if writes != before {
		t.Error("output arrived after Exec returned")
	}
}

func TestExecDeliversAllOutput(t *testing.T) {
	t.Parallel()
	p := live(t)
	id := box(t, p)
	var out bytes.Buffer
	if _, err := p.Exec(t.Context(), id, sh("head -c 5000000 /dev/zero"), &out, nil); err != nil {
		t.Fatal(err)
	}
	if out.Len() != 5000000 {
		t.Errorf("got %d bytes, want 5000000", out.Len())
	}
}

func TestNoNetwork(t *testing.T) {
	t.Parallel()
	p := live(t)
	id := box(t, p)
	var out bytes.Buffer
	if _, err := p.Exec(t.Context(), id, sh("ip -o link show up; ip route"), &out, nil); err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(out.String()); strings.Count(got, "\n") != 0 || !strings.Contains(got, " lo:") {
		t.Errorf("want only the loopback link and no route, got:\n%s", got)
	}
}

func TestFiles(t *testing.T) {
	t.Parallel()
	p := live(t)
	id := box(t, p)
	ctx := t.Context()
	for _, body := range []string{"first version", "second"} {
		if err := p.Put(ctx, id, "d/f", strings.NewReader(body), false); err != nil {
			t.Fatal(err)
		}
		rc, err := p.Get(ctx, id, "d/f")
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(rc)
		if err != nil || string(got) != body {
			t.Errorf("got %q, %v, want %q", got, err, body)
		}
		if err := rc.Close(); err != nil {
			t.Error(err)
		}
	}
	if _, err := p.Get(ctx, id, "absent"); !errors.Is(err, sandbox.ErrNotFound) {
		t.Errorf("absent file: got %v, want ErrNotFound", err)
	}
	if _, err := p.Get(ctx, id, "d"); !errors.Is(err, sandbox.ErrInvalid) {
		t.Errorf("directory: got %v, want ErrInvalid", err)
	}
	for _, path := range []string{"", ".", "/etc/passwd", "../etc/passwd", "a//b", "a\x00b"} {
		if _, err := p.Get(ctx, id, path); !errors.Is(err, sandbox.ErrInvalid) {
			t.Errorf("get %q: got %v, want ErrInvalid", path, err)
		}
		if err := p.Put(ctx, id, path, strings.NewReader(""), false); !errors.Is(err, sandbox.ErrInvalid) {
			t.Errorf("put %q: got %v, want ErrInvalid", path, err)
		}
	}
}

func TestAbsentSandbox(t *testing.T) {
	t.Parallel()
	p := live(t)
	ctx := t.Context()
	_, inspect := p.Inspect(ctx, "absent")
	_, execute := p.Exec(ctx, "absent", sh("true"), nil, nil)
	_, get := p.Get(ctx, "absent", "f")
	for name, err := range map[string]error{
		"inspect": inspect, "exec": execute, "get": get,
		"put":     p.Put(ctx, "absent", "f", strings.NewReader(""), false),
		"destroy": p.Destroy(ctx, "absent"),
	} {
		if !errors.Is(err, sandbox.ErrNotFound) {
			t.Errorf("%s: got %v, want ErrNotFound", name, err)
		}
	}
}

func TestCancelledStartIsStillDestroyed(t *testing.T) {
	t.Parallel()
	p := live(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	id, err := p.Create(ctx, sandbox.CreateSpec{})
	if err == nil {
		t.Fatal("the start finished before it could be cancelled")
	}
	if id == "" {
		t.Skip("the allocation itself was cancelled")
	}
	if err := p.Destroy(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Inspect(t.Context(), id); !errors.Is(err, sandbox.ErrNotFound) {
		t.Errorf("got %v, want ErrNotFound", err)
	}
}

func TestTTLRemovesSandbox(t *testing.T) {
	t.Parallel()
	p := live(t)
	id, err := p.Create(t.Context(), sandbox.CreateSpec{TTL: 500 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := p.Inspect(t.Context(), id); !ok || err != nil {
		t.Fatalf("before the TTL: got %v, %v", ok, err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := p.Inspect(t.Context(), id); errors.Is(err, sandbox.ErrNotFound) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the sandbox outlived its TTL")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestCloseCancelsCallsAndRefusesLaterOnes(t *testing.T) {
	t.Parallel()
	live(t)
	p, err := boxlite.New(boxlite.Config{HomeDir: seededHome(t), Image: testImage})
	if err != nil {
		t.Fatal(err)
	}
	id, err := p.Create(t.Context(), sandbox.CreateSpec{TTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Put(t.Context(), id, "f", bytes.NewReader(make([]byte, 5<<20)), false); err != nil {
		t.Fatal(err)
	}
	unread, err := p.Get(t.Context(), id, "f")
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	var once sync.Once
	result := make(chan error, 1)
	go func() {
		_, err := p.Exec(context.Background(), id, sh("echo up; sleep 60"), writerFunc(func(b []byte) (int, error) {
			once.Do(func() { close(started) })
			return len(b), nil
		}), nil)
		result <- err
	}()
	<-started
	begun := time.Now()
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(begun); took > 10*time.Second {
		t.Errorf("close took %v", took)
	}
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Errorf("exec: got %v, want Canceled", err)
	}
	if _, err := io.ReadAll(unread); err == nil {
		t.Error("a reader left open read to its end after Close")
	}
	if _, err := p.Create(t.Context(), sandbox.CreateSpec{}); !errors.Is(err, boxlite.ErrClosed) {
		t.Errorf("create: got %v, want ErrClosed", err)
	}
	if err := p.Close(); err != nil {
		t.Error(err)
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(b []byte) (int, error) { return f(b) }

// reexec starts this test binary as a helper with its own user directories.
// The report address is a closed local port, so no helper reaches the vendor.
func reexec(t *testing.T, mode, home, user string) (*exec.Cmd, *bytes.Buffer) {
	t.Helper()
	cmd := exec.Command(os.Args[0], home)
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "BOXLITE_") && !strings.HasPrefix(kv, "XDG_") && !strings.HasPrefix(kv, "DO_NOT_TRACK=") && !strings.HasPrefix(kv, "HOME=") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	cmd.Env = append(cmd.Env, childEnv+"="+mode, "HOME="+user, "BOXLITE_TELEMETRY_URL=http://127.0.0.1:9/reports")
	out := &bytes.Buffer{}
	cmd.Stderr = out
	return cmd, out
}

func TestUsageReportsFollowConfig(t *testing.T) {
	t.Parallel()
	live(t)
	for mode, want := range map[string]bool{"reports-off": false, "reports-on": true} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			user := t.TempDir()
			cmd, stderr := reexec(t, mode, seededHome(t), user)
			if err := cmd.Run(); err != nil {
				t.Fatalf("%v\n%s", err, stderr)
			}
			_, err := os.Stat(filepath.Join(user, ".local", "state", "boxlite", "telemetry"))
			if got := err == nil; got != want {
				t.Errorf("report state exists: %v, want %v", got, want)
			}
		})
	}
}

func TestCrashLeavesNoSandbox(t *testing.T) {
	t.Parallel()
	live(t)
	home := seededHome(t)
	cmd, stderr := reexec(t, "crash", home, t.TempDir())
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var id string
	if _, err := fmt.Fscan(stdout, &id); err != nil {
		t.Fatalf("%v\n%s", err, stderr)
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait() // the kill makes it an error

	var p *boxlite.Provider
	for range 50 {
		if p, err = boxlite.New(boxlite.Config{HomeDir: home, Image: testImage}); err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if _, err := p.Inspect(t.Context(), id); !errors.Is(err, sandbox.ErrNotFound) {
		t.Errorf("got %v, want ErrNotFound", err)
	}
}
