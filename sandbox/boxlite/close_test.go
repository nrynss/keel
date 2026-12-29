package boxlite

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/nrynss/keel/sandbox"
)

// TestCloseWaitsForBackgroundWork frees the runtime only after the work a call left behind.
// BoxLite can crash when an abandoned allocation outlives its runtime.
func TestCloseWaitsForBackgroundWork(t *testing.T) {
	if _, err := os.Stat("/dev/kvm"); err != nil {
		t.Skip("/dev/kvm is not usable")
	}
	p, err := New(Config{HomeDir: t.TempDir(), Image: "unused"})
	if err != nil {
		t.Fatal(err)
	}
	finished := make(chan struct{})
	p.background.Go(func() {
		time.Sleep(300 * time.Millisecond)
		close(finished)
	})
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-finished:
	default:
		t.Error("Close returned before the background work ended")
	}
}

func TestExpiryRetriesUntilTheSandboxIsGone(t *testing.T) {
	for name, last := range map[string]error{"removed": nil, "absent": sandbox.ErrNotFound} {
		attempts := 0
		untilGone(t.Context(), func(context.Context) error {
			attempts++
			if attempts < 2 {
				return errors.New("still starting")
			}
			return last
		})
		if attempts != 2 {
			t.Errorf("%s: %d attempts, want 2", name, attempts)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	attempts := 0
	untilGone(ctx, func(context.Context) error {
		attempts++
		cancel()
		return errors.New("still starting")
	})
	if attempts != 1 {
		t.Errorf("%d attempts after the provider closed, want 1", attempts)
	}
}
