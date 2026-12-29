package boxlite

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(b []byte) (int, error) { return f(b) }

func TestRelayReportsLostOutput(t *testing.T) {
	for _, notice := range []string{
		"[boxlite] stdout output dropped 1048576 bytes\r\n",
		"[boxlite] stderr output dropped 1 bytes\r\n",
		"Attach stream error: status: 'Internal error', self: \"reader failed\"",
		"Attach failed: code: 'The service is currently unavailable'",
		"ExecStream failed: status: Unknown, message: \"transport error\"",
		"ExecStream ended without a final exit frame",
		"ExecStream received an unexpected frame",
	} {
		r := newRelay()
		var out bytes.Buffer
		w := r.writer(&out)
		for _, chunk := range []string{"before", notice, "after"} {
			if _, err := io.WriteString(w, chunk); err != nil {
				t.Fatal(err)
			}
		}
		<-r.failed
		if err := r.flush(t.Context()); !errors.Is(err, ErrOutputLost) {
			t.Errorf("%q: got %v, want ErrOutputLost", notice, err)
		}
		r.stop()
		if strings.Contains(out.String(), "after") || strings.Contains(out.String(), notice) {
			t.Errorf("%q: output after the loss reached the writer: %q", notice, out.String())
		}
	}
}

func TestRelayPassesOutputThatMentionsALoss(t *testing.T) {
	r := newRelay()
	defer r.stop()
	want := "log: [boxlite] stdout output dropped 5 bytes\r\n|[boxlite] stdout output dropped 5 bytes\r\nmore|Attach failed: no disk\n"
	var out bytes.Buffer
	w := r.writer(&out)
	for chunk := range strings.SplitAfterSeq(want, "|") {
		if _, err := io.WriteString(w, chunk); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.flush(t.Context()); err != nil || out.String() != want {
		t.Errorf("got %q, %v", out.String(), err)
	}
}

func TestRelayBoundsItsBacklog(t *testing.T) {
	r := newRelay()
	release := make(chan struct{})
	w := r.writer(writerFunc(func(b []byte) (int, error) { <-release; return len(b), nil }))
	chunk := make([]byte, 1<<20)
	for range maxBacklog>>20 + 1 {
		if _, err := w.Write(chunk); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-r.failed:
	default:
		t.Error("a full backlog is no failure")
	}
	if err := r.failure(); !errors.Is(err, ErrOutputLost) {
		t.Errorf("got %v, want ErrOutputLost", err)
	}
	close(release)
	r.stop()
}

// TestRelayFreesItsBacklog sends more than the bound in total to a writer that keeps up.
func TestRelayFreesItsBacklog(t *testing.T) {
	r := newRelay()
	defer r.stop()
	written := make(chan int, 1)
	w := r.writer(writerFunc(func(b []byte) (int, error) { written <- len(b); return len(b), nil }))
	chunk := make([]byte, maxBacklog/2)
	for range 5 {
		if _, err := w.Write(chunk); err != nil {
			t.Fatal(err)
		}
		<-written
	}
	if err := r.flush(t.Context()); err != nil {
		t.Error(err)
	}
}

func TestRelayFlushHonoursContext(t *testing.T) {
	r := newRelay()
	release := make(chan struct{})
	w := r.writer(writerFunc(func(b []byte) (int, error) { <-release; return len(b), nil }))
	if _, err := io.WriteString(w, "x"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if err := r.flush(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("got %v, want DeadlineExceeded", err)
	}
	close(release)
	r.stop()
}
