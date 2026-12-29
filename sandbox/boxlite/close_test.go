package boxlite

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	sdk "github.com/boxlite-ai/boxlite/sdks/go"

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

func TestOnlyARefusedRemovalStopsCounting(t *testing.T) {
	refused := fmt.Errorf("%w: %w", context.DeadlineExceeded, &sdk.Error{Code: sdk.ErrInvalidState})
	for name, tc := range map[string]struct {
		active int
		err    error
		want   bool
	}{
		"refused":                {1, refused, false},
		"refused beside another": {2, refused, true},
		"cut short":              {1, context.DeadlineExceeded, true},
	} {
		p := &Provider{live: map[string]*instance{"id": {removing: tc.active}}}
		p.settle("id", tc.err)
		if got := p.removing("id"); got != tc.want {
			t.Errorf("%s: removing is %v, want %v", name, got, tc.want)
		}
	}
}

// TestCloseGivesUpOnARuntimeThatNeverEnds stands in for output that never stops.
func TestCloseGivesUpOnARuntimeThatNeverEnds(t *testing.T) {
	p := &Provider{freed: make(chan struct{})}
	end := make(chan struct{})
	if err := p.free(func() error { <-end; return nil }, 20*time.Millisecond); err == nil {
		t.Error("got nil for a runtime that did not end")
	}
	select {
	case <-p.freed:
		t.Error("the runtime counts as gone while it still runs")
	default:
	}
	close(end)
	<-p.freed // commands may release their handles only now
}
