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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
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
	case "crash", "flood", "reports-off", "reports-on":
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
	if mode == "flood" {
		return flood(p)
	}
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

// flood ends commands by their timeout while a child of each still prints at full speed.
func flood(p *boxlite.Provider) int {
	var failed atomic.Bool
	var boxes sync.WaitGroup
	for range 4 {
		boxes.Go(func() {
			for range 8 {
				id, err := p.Create(context.Background(), sandbox.CreateSpec{})
				if err == nil {
					for i := range 12 {
						// The first process has exited in one shape and still runs in the other.
						req := sh([]string{"yes & exit 0", "yes & sleep 100"}[i%2])
						req.Timeout = 100 * time.Millisecond
						_, execErr := p.Exec(context.Background(), id, req, nil, nil)
						if !errors.Is(execErr, context.DeadlineExceeded) && !errors.Is(execErr, boxlite.ErrOutputLost) {
							err = errors.Join(err, fmt.Errorf("exec: got %v, want a timeout or lost output", execErr))
						}
					}
					err = errors.Join(err, p.Destroy(context.Background(), id))
				}
				if err != nil {
					fmt.Fprintln(os.Stderr, err)
					failed.Store(true)
				}
			}
		})
	}
	boxes.Wait()
	if failed.Load() {
		return 1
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
		{sh("kill -1 $$"), 129},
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

// TestExecDeliversAllOutput prints less than BoxLite buffers, which must arrive whole.
func TestExecDeliversAllOutput(t *testing.T) {
	t.Parallel()
	p := live(t)
	id := box(t, p)
	var out bytes.Buffer
	if _, err := p.Exec(t.Context(), id, sh("head -c 1000000 /dev/zero"), &out, nil); err != nil {
		t.Fatal(err)
	}
	if out.Len() != 1000000 {
		t.Errorf("got %d bytes, want 1000000", out.Len())
	}
}

// TestExecNeverHidesLostOutput prints more than BoxLite buffers.
// A busy machine may lose some of it, but not without an error.
func TestExecNeverHidesLostOutput(t *testing.T) {
	t.Parallel()
	p := live(t)
	id := box(t, p)
	var out bytes.Buffer
	_, err := p.Exec(t.Context(), id, sh("head -c 20000000 /dev/zero"), &out, nil)
	if err != nil && !errors.Is(err, boxlite.ErrOutputLost) {
		t.Fatal(err)
	}
	if err == nil && out.Len() != 20000000 {
		t.Errorf("got %d of 20000000 bytes and no error", out.Len())
	}
}

// TestExecRefusesBadRequests checks what must not reach the program changed.
func TestExecRefusesBadRequests(t *testing.T) {
	t.Parallel()
	p := live(t)
	id := box(t, p)
	for name, req := range map[string]sandbox.ExecRequest{
		"no command":       {},
		"empty command":    {Argv: []string{""}},
		"NUL argument":     {Argv: []string{"echo", "a\x00b"}},
		"non-UTF-8":        {Argv: []string{"echo", "\xff"}},
		"absolute dir":     {Argv: []string{"true"}, Dir: "/etc"},
		"dir above":        {Argv: []string{"true"}, Dir: "../etc"},
		"negative timeout": {Argv: []string{"true"}, Timeout: -1},
	} {
		if code, err := p.Exec(t.Context(), id, req, nil, nil); !errors.Is(err, sandbox.ErrInvalid) || code != 0 {
			t.Errorf("%s: got %d, %v, want 0 and ErrInvalid", name, code, err)
		}
	}
	if _, err := p.Create(t.Context(), sandbox.CreateSpec{TTL: -1}); !errors.Is(err, sandbox.ErrInvalid) {
		t.Errorf("negative TTL: got %v, want ErrInvalid", err)
	}
}

func TestExecEndsStandardInput(t *testing.T) {
	t.Parallel()
	p := live(t)
	id := box(t, p)
	code, err := p.Exec(t.Context(), id, sandbox.ExecRequest{Argv: []string{"cat"}, Timeout: 20 * time.Second}, nil, nil)
	if code != 0 || err != nil {
		t.Errorf("got %d, %v, want 0", code, err)
	}
}

// TestExecTimeoutHoldsWithABackgroundChild leaves a child that keeps the output open.
func TestExecTimeoutHoldsWithABackgroundChild(t *testing.T) {
	t.Parallel()
	p := live(t)
	id := box(t, p)
	req := sh("sleep 600 & echo ok")
	req.Timeout = time.Second
	var out bytes.Buffer
	begun := time.Now()
	code, err := p.Exec(t.Context(), id, req, &out, nil)
	if !errors.Is(err, context.DeadlineExceeded) || code != 0 {
		t.Errorf("got %d, %v, want 0 and DeadlineExceeded", code, err)
	}
	if took := time.Since(begun); took > 5*time.Second {
		t.Errorf("a timeout of one second took %v", took)
	}
	if out.String() != "ok\n" {
		t.Errorf("output before the timeout: %q", out.String())
	}
}

// TestSlowWriterLeavesOtherCommandsAlone blocks one writer while others stream.
func TestSlowWriterLeavesOtherCommandsAlone(t *testing.T) {
	t.Parallel()
	p := live(t)
	slow, fast := box(t, p), box(t, p)
	held, release := make(chan struct{}), make(chan struct{})
	result := make(chan error, 1)
	go func() {
		var once sync.Once
		_, err := p.Exec(context.Background(), slow, sh("echo up"), writerFunc(func(b []byte) (int, error) {
			once.Do(func() { close(held) })
			<-release
			return len(b), nil
		}), nil)
		result <- err
	}()
	<-held
	req := sh("seq 100000") // less than BoxLite buffers, so nothing may be lost
	req.Timeout = 30 * time.Second
	var out bytes.Buffer
	_, err := p.Exec(t.Context(), fast, req, &out, nil)
	close(release)
	if err != nil {
		t.Errorf("the other command: %v", err)
	}
	if !strings.HasSuffix(out.String(), "\n100000\n") {
		t.Errorf("the other command delivered %d bytes without its last line", out.Len())
	}
	if err := <-result; err != nil {
		t.Errorf("the slow command: %v", err)
	}
}

func TestExecReturnsAWriterError(t *testing.T) {
	t.Parallel()
	p := live(t)
	id := box(t, p)
	full := errors.New("disk full")
	req := sandbox.ExecRequest{Argv: []string{"yes"}, Timeout: 20 * time.Second}
	code, err := p.Exec(t.Context(), id, req, writerFunc(func([]byte) (int, error) { return 0, full }), nil)
	if !errors.Is(err, full) || code != 0 {
		t.Errorf("got %d, %v, want 0 and the writer error", code, err)
	}
}

// TestRemovalUnderACommandIsNoExit removes a sandbox while a command still prints.
func TestRemovalUnderACommandIsNoExit(t *testing.T) {
	t.Parallel()
	p := live(t)
	for name, script := range map[string]string{
		"running": "trap '' HUP TERM; while :; do echo up; sleep 0.05; done",
		"exited":  "while :; do echo up; sleep 0.05; done & exit 0",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			id := box(t, p)
			started, removed := make(chan struct{}), make(chan error, 1)
			var removing atomic.Bool
			go func() {
				<-started
				time.Sleep(200 * time.Millisecond) // lets the first process exit
				removing.Store(true)
				removed <- p.Destroy(context.Background(), id)
			}()
			var once sync.Once
			req := sh(script)
			req.Timeout = 20 * time.Second
			code, err := p.Exec(t.Context(), id, req, writerFunc(func(b []byte) (int, error) {
				once.Do(func() { close(started) })
				return len(b), nil
			}), nil)
			if !removing.Load() {
				t.Errorf("exec ended before the removal began: %d, %v", code, err)
			}
			once.Do(func() { close(started) }) // a command that never printed left the removal waiting
			if err == nil || errors.Is(err, context.DeadlineExceeded) || code != 0 {
				t.Errorf("got %d, %v, want 0 and an error about the removal", code, err)
			}
			if err := <-removed; err != nil {
				t.Errorf("destroy: %v", err)
			}
		})
	}
}

// machines returns the processes that run a virtual machine out of home.
func machines(t *testing.T, home string) []int {
	t.Helper()
	files, err := filepath.Glob("/proc/[0-9]*/cmdline")
	if err != nil {
		t.Fatal(err)
	}
	var pids []int
	for _, name := range files {
		line, err := os.ReadFile(name)
		if err != nil {
			continue // the process ended
		}
		program, _, _ := strings.Cut(string(line), "\x00")
		if strings.HasPrefix(program, home) && filepath.Base(program) == "boxlite-shim" {
			pid, err := strconv.Atoi(filepath.Base(filepath.Dir(name)))
			if err != nil {
				t.Fatal(err)
			}
			pids = append(pids, pid)
		}
	}
	return pids
}

// TestDeadMachineFailsItsCommands kills the machine under two commands.
// One has exited already, and only its child still prints.
func TestDeadMachineFailsItsCommands(t *testing.T) {
	t.Parallel()
	live(t)
	home := seededHome(t)
	p, err := boxlite.New(boxlite.Config{HomeDir: home, Image: testImage})
	if err != nil {
		t.Fatal(err)
	}
	id, err := p.Create(t.Context(), sandbox.CreateSpec{})
	if err != nil {
		t.Fatal(err)
	}
	var printing, returned sync.WaitGroup
	for name, script := range map[string]string{
		"running": "while :; do echo up; sleep 0.05; done",
		"exited":  "while :; do echo up; sleep 0.05; done & exit 0",
	} {
		printing.Add(1)
		returned.Go(func() {
			var once sync.Once
			code, err := p.Exec(context.Background(), id, sh(script), writerFunc(func(b []byte) (int, error) {
				once.Do(printing.Done)
				return len(b), nil
			}), nil)
			if err == nil || code != 0 {
				t.Errorf("%s: got %d, %v, want 0 and an error", name, code, err)
			}
		})
	}
	printing.Wait()
	time.Sleep(200 * time.Millisecond) // lets the first process exit
	pids := machines(t, home)
	if len(pids) == 0 {
		t.Fatal("no machine found")
	}
	for _, pid := range pids {
		if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
			t.Fatal(err)
		}
	}
	begun := time.Now()
	returned.Wait()
	if took := time.Since(begun); took > 20*time.Second {
		t.Errorf("the commands returned %v after the machine died", took)
	}
	if err := p.Close(); err != nil {
		t.Errorf("close: %v", err)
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

func TestGetReadsHolesAndRefusesPipes(t *testing.T) {
	t.Parallel()
	p := live(t)
	id := box(t, p)
	ctx := t.Context()
	if code, err := p.Exec(ctx, id, sh("truncate -s 3000000 holes && printf end >> holes && mkfifo pipe"), nil, nil); code != 0 || err != nil {
		t.Fatal(code, err)
	}
	rc, err := p.Get(ctx, id, "holes")
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	got, err := io.ReadAll(rc)
	if want := append(make([]byte, 3000000), "end"...); err != nil || !bytes.Equal(got, want) {
		t.Errorf("got %d bytes, %v, want %d", len(got), err, len(want))
	}
	if _, err := p.Get(ctx, id, "pipe"); !errors.Is(err, sandbox.ErrInvalid) {
		t.Errorf("pipe: got %v, want ErrInvalid", err)
	}
}

func TestPutLeavesDirectoriesAlone(t *testing.T) {
	t.Parallel()
	p := live(t)
	id := box(t, p)
	ctx := t.Context()
	if code, err := p.Exec(ctx, id, sh("chmod 1777 . && mkdir open && chmod 777 open && ln -s open link"), nil, nil); code != 0 || err != nil {
		t.Fatal(code, err)
	}
	for _, path := range []string{"open/f", "link/g"} {
		if err := p.Put(ctx, id, path, strings.NewReader("x"), false); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
	}
	var out bytes.Buffer
	if _, err := p.Exec(ctx, id, sh("stat -c %a . open; ls open"), &out, nil); err != nil {
		t.Fatal(err)
	}
	if want := "1777\n777\nf\ng\n"; out.String() != want {
		t.Errorf("got %q, want %q", out.String(), want)
	}
}

func TestIDPrefixNamesNoSandbox(t *testing.T) {
	t.Parallel()
	p := live(t)
	id := box(t, p)
	if _, err := p.Inspect(t.Context(), id[:5]); !errors.Is(err, sandbox.ErrNotFound) {
		t.Errorf("inspect: got %v, want ErrNotFound", err)
	}
	if err := p.Destroy(t.Context(), id[:5]); !errors.Is(err, sandbox.ErrNotFound) {
		t.Errorf("destroy: got %v, want ErrNotFound", err)
	}
	if ok, err := p.Inspect(t.Context(), id); !ok || err != nil {
		t.Errorf("the sandbox is gone: %v, %v", ok, err)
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

// cutStart cancels Create later and later until it hits the start, and returns the id.
func cutStart(t *testing.T, p *boxlite.Provider, spec sandbox.CreateSpec) string {
	t.Helper()
	for bound := 4 * time.Millisecond; ; bound += bound / 4 {
		ctx, cancel := context.WithTimeout(t.Context(), bound)
		id, err := p.Create(ctx, spec)
		cancel()
		if err == nil {
			_ = p.Destroy(context.Background(), id) // the test already failed
			t.Fatalf("no bound up to %v cancelled a start and returned an id", bound)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		if id != "" {
			return id
		}
	}
}

// TestCancelledCreateAllocatesNothing watches the database, because Create answers at once
// either way and an allocation would go on behind it.
func TestCancelledCreateAllocatesNothing(t *testing.T) {
	t.Parallel()
	live(t)
	home := seededHome(t)
	p, err := boxlite.New(boxlite.Config{HomeDir: home, Image: testImage})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	size := func() int64 {
		info, err := os.Stat(filepath.Join(home, "db", "boxlite.db-wal"))
		if err != nil {
			t.Fatal(err)
		}
		return info.Size()
	}
	before := size()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := p.Create(ctx, sandbox.CreateSpec{}); !errors.Is(err, context.Canceled) {
		t.Errorf("got %v, want context.Canceled", err)
	}
	time.Sleep(500 * time.Millisecond) // an allocation writes its record within a few milliseconds
	if after := size(); after != before {
		t.Errorf("a cancelled Create wrote %d bytes to the database", after-before)
	}
}

func TestCancelledStartIsStillDestroyed(t *testing.T) {
	t.Parallel()
	p := live(t)
	id := cutStart(t, p, sandbox.CreateSpec{})
	if err := p.Destroy(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Inspect(t.Context(), id); !errors.Is(err, sandbox.ErrNotFound) {
		t.Errorf("got %v, want ErrNotFound", err)
	}
}

// TestCloseLeavesTheHomeDirectoryFree closes right after a Create that ctx cut short.
func TestCloseLeavesTheHomeDirectoryFree(t *testing.T) {
	t.Parallel()
	live(t)
	home := seededHome(t)
	for _, bound := range []time.Duration{0, 2 * time.Millisecond, 10 * time.Millisecond, 40 * time.Millisecond, time.Minute} {
		p, err := boxlite.New(boxlite.Config{HomeDir: home, Image: testImage})
		if err != nil {
			t.Fatalf("open before a bound of %v: %v", bound, err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), bound)
		_, _ = p.Create(ctx, sandbox.CreateSpec{}) // the bound decides the outcome, and Close must handle each
		cancel()
		if err := p.Close(); err != nil {
			t.Errorf("close after a bound of %v: %v", bound, err)
		}
		left, err := os.ReadDir(filepath.Join(home, "boxes"))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Error(err)
		}
		if len(left) != 0 {
			t.Errorf("a bound of %v left %d sandbox disks after Close", bound, len(left))
		}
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
	cut := cutStart(t, p, sandbox.CreateSpec{TTL: 500 * time.Millisecond})
	deadline := time.Now().Add(10 * time.Second)
	for name, id := range map[string]string{"started": id, "cut short": cut} {
		for {
			_, err := p.Inspect(t.Context(), id)
			if errors.Is(err, sandbox.ErrNotFound) {
				break
			}
			if time.Now().After(deadline) {
				_ = p.Destroy(context.Background(), id) // the test already failed
				t.Errorf("%s: the sandbox outlived its TTL", name)
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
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
			time.Sleep(2 * time.Second) // Exec waits for this write, so Close must too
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
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("exec: got %v, want Canceled", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Close returned before the call in progress did")
	}
	if err := p.Destroy(t.Context(), id); !errors.Is(err, sandbox.ErrNotFound) {
		t.Errorf("destroy after Close: got %v, want ErrNotFound", err)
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
	// The helper must end before the test binary does, or its machines would outlive both.
	ctx, cancel := context.WithCancel(context.Background())
	if deadline, ok := t.Deadline(); ok {
		ctx, cancel = context.WithDeadline(context.Background(), deadline.Add(-15*time.Second))
	}
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, os.Args[0], home)
	cmd.WaitDelay = 5 * time.Second // a machine may hold the error output for a moment longer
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

// TestFloodDoesNotCrashTheProcess runs in a helper, because the failure it guards
// against is a panic inside the SDK that ends the process.
// The race detector slows the SDK so much that the panic hides, so tools/boxlite.sh
// runs this test in a plain build as well.
func TestFloodDoesNotCrashTheProcess(t *testing.T) {
	t.Parallel()
	live(t)
	cmd, stderr := reexec(t, "flood", seededHome(t), t.TempDir())
	if err := cmd.Run(); err != nil {
		t.Fatalf("%v\n%.2000s", err, stderr)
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
	for deadline := time.Now().Add(10 * time.Second); len(machines(t, home)) > 0; time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the machine outlived the process that made it")
		}
	}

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
	if left, err := os.ReadDir(filepath.Join(home, "boxes")); err != nil || len(left) != 0 {
		t.Errorf("the next New left %d sandbox disks, %v", len(left), err)
	}
	if _, err := p.Inspect(t.Context(), id); !errors.Is(err, sandbox.ErrNotFound) {
		t.Errorf("got %v, want ErrNotFound", err)
	}
}
