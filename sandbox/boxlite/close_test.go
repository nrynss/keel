package boxlite

import (
	"os"
	"testing"
	"time"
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
