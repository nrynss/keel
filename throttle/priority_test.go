package throttle

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// priorityOrder records call starts in the order the calls entered.
type priorityOrder struct {
	mu    sync.Mutex
	order []string
}

func (o *priorityOrder) add(name string) {
	o.mu.Lock()
	o.order = append(o.order, name)
	o.mu.Unlock()
}

func (o *priorityOrder) snapshot() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.order...)
}

func assertPriorityOrder(t *testing.T, rec *priorityOrder, want []string) {
	t.Helper()
	got := rec.snapshot()
	if len(got) != len(want) {
		t.Fatalf("start order = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("start order = %v, want %v", got, want)
		}
	}
}

// priorityBlocked is one call that signals its start and then holds its place
// until the test opens it. The start signal is buffered, so it stays readable
// by the not-started check and by the later started wait.
type priorityBlocked struct {
	name     string
	started  chan struct{}
	hold     chan struct{}
	done     chan error
	openOnce sync.Once
}

func (b *priorityBlocked) open() {
	b.openOnce.Do(func() { close(b.hold) })
}

func startPriorityBlocked(gate *PriorityGate, cfg Config, rec *priorityOrder, name string, class Class) *priorityBlocked {
	b := &priorityBlocked{
		name:    name,
		started: make(chan struct{}, 1),
		hold:    make(chan struct{}),
		done:    make(chan error, 1),
	}
	go func() {
		b.done <- gate.Retry(context.Background(), cfg, nil, func() error {
			rec.add(name)
			select {
			case b.started <- struct{}{}:
			default:
			}
			<-b.hold
			return nil
		}, class)
	}()
	return b
}

func waitPriorityCondition(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func waitPriorityQueues(t *testing.T, gate *PriorityGate, background, interactive int) {
	t.Helper()
	waitPriorityCondition(t, "queued waiters", func() bool {
		gate.mu.Lock()
		defer gate.mu.Unlock()
		return len(gate.background) == background && len(gate.interactive) == interactive
	})
}

func waitPriorityStarted(t *testing.T, b *priorityBlocked) {
	t.Helper()
	select {
	case <-b.started:
	case <-time.After(5 * time.Second):
		t.Fatalf("%s never started", b.name)
	}
}

func assertPriorityNotStarted(t *testing.T, b *priorityBlocked, rec *priorityOrder) {
	t.Helper()
	select {
	case <-b.started:
		t.Fatalf("%s started when it should still be queued", b.name)
	default:
	}
	for _, name := range rec.snapshot() {
		if name == b.name {
			t.Fatalf("%s is in the start order %v while still queued", b.name, rec.snapshot())
		}
	}
}

func waitPriorityDone(t *testing.T, b *priorityBlocked) error {
	t.Helper()
	select {
	case err := <-b.done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatalf("%s never finished", b.name)
		return nil
	}
}

func requirePriorityDone(t *testing.T, b *priorityBlocked) {
	t.Helper()
	if err := waitPriorityDone(t, b); err != nil {
		t.Fatalf("%s: %v", b.name, err)
	}
}

func priorityCounts(gate *PriorityGate) (running, background, interactive int) {
	gate.mu.Lock()
	defer gate.mu.Unlock()
	return gate.running, gate.runningBackground, gate.runningInteractive
}

var priorityOnce = Config{Attempts: 1}

func TestNewPriorityGateValidation(t *testing.T) {
	for _, tc := range []struct {
		name         string
		limit        int
		reserved     int
		burst        int
		wantErr      bool
		wantBurst    int
		wantLimit    int
		wantReserved int
	}{
		{name: "zero limit", limit: 0, wantErr: true},
		{name: "negative limit", limit: -1, wantErr: true},
		{name: "negative reserved", limit: 3, reserved: -1, wantErr: true},
		{name: "reserved equals limit", limit: 3, reserved: 3, wantErr: true},
		{name: "reserved above limit", limit: 3, reserved: 4, wantErr: true},
		{name: "negative burst", limit: 3, reserved: 1, burst: -1, wantErr: true},
		{name: "limit one forces zero reserved", limit: 1, wantBurst: defaultBurst, wantLimit: 1},
		{name: "zero burst takes the default", limit: 3, reserved: 1, wantBurst: defaultBurst, wantLimit: 3, wantReserved: 1},
		{name: "explicit burst is kept", limit: 3, reserved: 1, burst: 2, wantBurst: 2, wantLimit: 3, wantReserved: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gate, err := NewPriorityGate(tc.limit, tc.reserved, tc.burst)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("NewPriorityGate(%d, %d, %d) = nil error, want an error", tc.limit, tc.reserved, tc.burst)
				}
				if gate != nil {
					t.Fatalf("an invalid gate returned %v alongside its error", gate)
				}
				return
			}
			if err != nil {
				t.Fatalf("NewPriorityGate(%d, %d, %d): %v", tc.limit, tc.reserved, tc.burst, err)
			}
			if gate.limit != tc.wantLimit || gate.reserved != tc.wantReserved || gate.burst != tc.wantBurst {
				t.Fatalf("gate = limit %d reserved %d burst %d, want %d %d %d", gate.limit, gate.reserved, gate.burst, tc.wantLimit, tc.wantReserved, tc.wantBurst)
			}
		})
	}
}

// TestPriorityGateInteractivePassesQueuedBackground pins the choice at a freed
// place. Background work queued first still waits behind later interactive
// work. Background work keeps its own first-in-first-out order after that.
func TestPriorityGateInteractivePassesQueuedBackground(t *testing.T) {
	gate, err := NewPriorityGate(1, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	rec := &priorityOrder{}
	holder := startPriorityBlocked(gate, priorityOnce, rec, "bg0", Background)
	waitPriorityStarted(t, holder)

	bg2 := startPriorityBlocked(gate, priorityOnce, rec, "bg2", Background)
	waitPriorityQueues(t, gate, 1, 0)
	bg3 := startPriorityBlocked(gate, priorityOnce, rec, "bg3", Background)
	waitPriorityQueues(t, gate, 2, 0)
	interactive := startPriorityBlocked(gate, priorityOnce, rec, "interactive", Interactive)
	waitPriorityQueues(t, gate, 2, 1)
	assertPriorityNotStarted(t, interactive, rec)

	holder.open()
	waitPriorityStarted(t, interactive)
	interactive.open()
	waitPriorityStarted(t, bg2)
	bg2.open()
	waitPriorityStarted(t, bg3)
	bg3.open()

	requirePriorityDone(t, holder)
	requirePriorityDone(t, interactive)
	requirePriorityDone(t, bg2)
	requirePriorityDone(t, bg3)
	assertPriorityOrder(t, rec, []string{"bg0", "interactive", "bg2", "bg3"})
}

// TestPriorityGateKeepsReservedPlacesForInteractive pins the strict reserve.
// Background work stops at the unreserved places even while a reserved place
// sits idle. Interactive work takes that place. Background work refills a
// freed unreserved place, and a queued background attempt still cannot take
// the reserved place after interactive work leaves it idle.
func TestPriorityGateKeepsReservedPlacesForInteractive(t *testing.T) {
	gate, err := NewPriorityGate(3, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	rec := &priorityOrder{}
	bg1 := startPriorityBlocked(gate, priorityOnce, rec, "bg1", Background)
	waitPriorityStarted(t, bg1)
	bg2 := startPriorityBlocked(gate, priorityOnce, rec, "bg2", Background)
	waitPriorityStarted(t, bg2)

	bg3 := startPriorityBlocked(gate, priorityOnce, rec, "bg3", Background)
	waitPriorityQueues(t, gate, 1, 0)
	assertPriorityNotStarted(t, bg3, rec)
	if running, background, _ := priorityCounts(gate); running != 2 || background != 2 {
		t.Fatalf("counts = %d running and %d background, want 2 and 2", running, background)
	}

	interactive := startPriorityBlocked(gate, priorityOnce, rec, "interactive", Interactive)
	waitPriorityStarted(t, interactive)
	assertPriorityNotStarted(t, bg3, rec)

	// The place bg1 frees is an unreserved place, so bg3 refills it while the
	// reserved place stays with interactive work.
	bg1.open()
	waitPriorityStarted(t, bg3)
	if running, background, interactiveRunning := priorityCounts(gate); running != 3 || background != 2 || interactiveRunning != 1 {
		t.Fatalf("counts = %d total, %d background and %d interactive, want 3, 2 and 1", running, background, interactiveRunning)
	}

	bg4 := startPriorityBlocked(gate, priorityOnce, rec, "bg4", Background)
	waitPriorityQueues(t, gate, 1, 0)
	assertPriorityNotStarted(t, bg4, rec)

	interactive.open()
	requirePriorityDone(t, interactive)
	assertPriorityNotStarted(t, bg4, rec)

	bg2.open()
	waitPriorityStarted(t, bg4)
	bg3.open()
	bg4.open()
	requirePriorityDone(t, bg1)
	requirePriorityDone(t, bg2)
	requirePriorityDone(t, bg3)
	requirePriorityDone(t, bg4)
	assertPriorityOrder(t, rec, []string{"bg1", "bg2", "interactive", "bg3", "bg4"})
}

// TestPriorityGateBurstStopsInteractiveOvertaking pins the starvation bound.
// Two consecutive interactive grants pass the queued background attempt. The
// next freed place goes to that background attempt before more interactive
// work runs.
func TestPriorityGateBurstStopsInteractiveOvertaking(t *testing.T) {
	gate, err := NewPriorityGate(1, 0, 2)
	if err != nil {
		t.Fatal(err)
	}
	rec := &priorityOrder{}
	holder := startPriorityBlocked(gate, priorityOnce, rec, "bg0", Background)
	waitPriorityStarted(t, holder)

	bg := startPriorityBlocked(gate, priorityOnce, rec, "bg1", Background)
	waitPriorityQueues(t, gate, 1, 0)
	int1 := startPriorityBlocked(gate, priorityOnce, rec, "int1", Interactive)
	waitPriorityQueues(t, gate, 1, 1)
	int2 := startPriorityBlocked(gate, priorityOnce, rec, "int2", Interactive)
	waitPriorityQueues(t, gate, 1, 2)
	int3 := startPriorityBlocked(gate, priorityOnce, rec, "int3", Interactive)
	waitPriorityQueues(t, gate, 1, 3)

	holder.open()
	waitPriorityStarted(t, int1)
	int1.open()
	waitPriorityStarted(t, int2)
	int2.open()
	waitPriorityStarted(t, bg)
	bg.open()
	waitPriorityStarted(t, int3)
	int3.open()

	requirePriorityDone(t, holder)
	requirePriorityDone(t, int1)
	requirePriorityDone(t, int2)
	requirePriorityDone(t, bg)
	requirePriorityDone(t, int3)
	assertPriorityOrder(t, rec, []string{"bg0", "int1", "int2", "bg1", "int3"})
}

// priorityPeak tracks how many calls sit inside their call at once.
type priorityPeak struct {
	mu      sync.Mutex
	current int
	bg      int
	peak    int
	peakBG  int
	entered atomic.Int32
	hold    chan struct{}
}

func (p *priorityPeak) call(class Class) Call {
	return func() error {
		p.mu.Lock()
		p.current++
		if class == Background {
			p.bg++
		}
		if p.current > p.peak {
			p.peak = p.current
		}
		if p.bg > p.peakBG {
			p.peakBG = p.bg
		}
		p.mu.Unlock()
		p.entered.Add(1)
		<-p.hold
		p.mu.Lock()
		p.current--
		if class == Background {
			p.bg--
		}
		p.mu.Unlock()
		return nil
	}
}

func (p *priorityPeak) peaks() (peak, peakBG int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.peak, p.peakBG
}

// TestPriorityGateNeverExceedsTheSharedCap forces both classes to overlap and
// pins both caps at once. The total peak reaches the shared limit. The
// background peak stops at the unreserved places.
func TestPriorityGateNeverExceedsTheSharedCap(t *testing.T) {
	gate, err := NewPriorityGate(4, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	peak := &priorityPeak{hold: make(chan struct{})}
	var dones []chan error
	launch := func(class Class) {
		done := make(chan error, 1)
		dones = append(dones, done)
		go func() { done <- gate.Retry(context.Background(), priorityOnce, nil, peak.call(class), class) }()
	}
	for i := 0; i < 3; i++ {
		launch(Background)
	}
	waitPriorityCondition(t, "three background calls inside", func() bool { return peak.entered.Load() == 3 })
	launch(Interactive)
	waitPriorityCondition(t, "four calls inside", func() bool { return peak.entered.Load() == 4 })
	for i := 0; i < 4; i++ {
		launch(Background)
	}
	for i := 0; i < 4; i++ {
		launch(Interactive)
	}
	waitPriorityQueues(t, gate, 4, 4)
	if got, gotBG := peak.peaks(); got != 4 || gotBG != 3 {
		t.Fatalf("peaks = %d total and %d background, want 4 and 3", got, gotBG)
	}
	close(peak.hold)
	for i, done := range dones {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("call %d: %v", i, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("call %d never finished", i)
		}
	}
	if got, gotBG := peak.peaks(); got != 4 || gotBG != 3 {
		t.Fatalf("final peaks = %d total and %d background, want 4 and 3", got, gotBG)
	}
	if running, background, interactive := priorityCounts(gate); running != 0 || background != 0 || interactive != 0 {
		t.Fatalf("counts after all calls = %d total, %d background and %d interactive, want zero", running, background, interactive)
	}
}

// TestPriorityGateCancelledWaiterTakesNoPlace pins cancellation while queued.
// The cancelled attempt never runs. The next waiter still gets the next place.
func TestPriorityGateCancelledWaiterTakesNoPlace(t *testing.T) {
	gate, err := NewPriorityGate(1, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	rec := &priorityOrder{}
	holder := startPriorityBlocked(gate, priorityOnce, rec, "holder", Background)
	waitPriorityStarted(t, holder)

	ctx, cancel := context.WithCancel(context.Background())
	var ran atomic.Int32
	cancelledDone := make(chan error, 1)
	go func() {
		cancelledDone <- gate.Retry(ctx, priorityOnce, nil, func() error {
			ran.Add(1)
			rec.add("cancelled")
			return nil
		}, Background)
	}()
	waitPriorityQueues(t, gate, 1, 0)
	next := startPriorityBlocked(gate, priorityOnce, rec, "next", Background)
	waitPriorityQueues(t, gate, 2, 0)

	cancel()
	select {
	case err := <-cancelledDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled waiter err = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the cancelled waiter never returned")
	}
	if ran.Load() != 0 {
		t.Fatal("the cancelled waiter ran its call")
	}
	waitPriorityQueues(t, gate, 1, 0)

	holder.open()
	waitPriorityStarted(t, next)
	next.open()
	requirePriorityDone(t, holder)
	requirePriorityDone(t, next)

	if err := gate.Retry(context.Background(), priorityOnce, nil, func() error { return nil }, Background); err != nil {
		t.Fatalf("a fresh call after the cancellation: %v", err)
	}
	assertPriorityOrder(t, rec, []string{"holder", "next"})
}

// TestPriorityGateCancelledGrantHandsThePlaceBack races a cancellation with a
// grant in both orders. Either order may run the waiter once or cancel it
// before it runs. Both orders must agree on the outcome and return every
// place, so fresh work can still fill the whole cap.
func TestPriorityGateCancelledGrantHandsThePlaceBack(t *testing.T) {
	for _, order := range []string{"cancel then release", "release then cancel"} {
		t.Run(order, func(t *testing.T) {
			gate, err := NewPriorityGate(2, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			rec := &priorityOrder{}
			holder1 := startPriorityBlocked(gate, priorityOnce, rec, "holder1", Background)
			waitPriorityStarted(t, holder1)
			holder2 := startPriorityBlocked(gate, priorityOnce, rec, "holder2", Background)
			waitPriorityStarted(t, holder2)

			ctx, cancel := context.WithCancel(context.Background())
			var ran atomic.Int32
			waiterDone := make(chan error, 1)
			go func() {
				waiterDone <- gate.Retry(ctx, priorityOnce, nil, func() error {
					ran.Add(1)
					return nil
				}, Background)
			}()
			waitPriorityQueues(t, gate, 1, 0)

			if order == "cancel then release" {
				cancel()
			} else {
				holder1.open()
				cancel()
			}
			select {
			case werr := <-waiterDone:
				if werr == nil {
					if ran.Load() != 1 {
						t.Fatalf("the waiter returned nil after %d runs, want exactly one run", ran.Load())
					}
				} else {
					if !errors.Is(werr, context.Canceled) {
						t.Fatalf("waiter err = %v, want context.Canceled", werr)
					}
					if ran.Load() != 0 {
						t.Fatalf("the cancelled waiter ran %d times, want no run", ran.Load())
					}
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the waiter never returned")
			}
			holder1.open()
			holder2.open()
			requirePriorityDone(t, holder1)
			requirePriorityDone(t, holder2)

			probe1 := startPriorityBlocked(gate, priorityOnce, rec, "probe1", Background)
			waitPriorityStarted(t, probe1)
			probe2 := startPriorityBlocked(gate, priorityOnce, rec, "probe2", Interactive)
			waitPriorityStarted(t, probe2)
			probe1.open()
			probe2.open()
			requirePriorityDone(t, probe1)
			requirePriorityDone(t, probe2)
			if running, background, interactive := priorityCounts(gate); running != 0 || background != 0 || interactive != 0 {
				t.Fatalf("counts after both orders = %d total, %d background and %d interactive, want zero", running, background, interactive)
			}
		})
	}
}

// TestPriorityGateClassesShareOnePacer pins that both classes draw on one
// rate window. The second and third starts wait behind the first, whichever
// class each start carries.
func TestPriorityGateClassesShareOnePacer(t *testing.T) {
	clk := &fixedClock{t: time.Unix(1_000_000, 0)}
	rec := &sleepRecorder{}
	reg := &pacerRegistry{}
	cfg := Config{
		Attempts:  1,
		PerMinute: 2,
		Name:      "priority-shared",
		Now:       clk.now,
		Sleep:     rec.sleep,
		registry:  reg,
	}
	gate, err := NewPriorityGate(10, 2, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, class := range []Class{Background, Interactive, Background} {
		if err := gate.Retry(context.Background(), cfg, nil, func() error { return nil }, class); err != nil {
			t.Fatal(err)
		}
	}
	want := []time.Duration{interval2, 2 * interval2}
	got := rec.waits()
	if len(got) != len(want) {
		t.Fatalf("pacer waits = %v, want %v across both classes", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("pacer waits = %v, want %v across both classes", got, want)
		}
	}
}

// TestPriorityGateRetryRejoinsAfterBackoffOutsideThePlace pins the place
// during a backoff. The first attempt fails and waits outside the place. A
// second call runs in that place. The retry then rejoins admission and runs.
func TestPriorityGateRetryRejoinsAfterBackoffOutsideThePlace(t *testing.T) {
	gate, err := NewPriorityGate(1, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	rec := &priorityOrder{}
	var attempts atomic.Int32
	backoffEntered := make(chan struct{}, 1)
	backoffRelease := make(chan struct{})
	cfg := Config{
		Attempts: 3,
		Backoff:  time.Second,
		Max:      time.Second,
		randN:    zero,
		Sleep: func(ctx context.Context, _ time.Duration) error {
			select {
			case backoffEntered <- struct{}{}:
			default:
			}
			select {
			case <-backoffRelease:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}
	doneA := make(chan error, 1)
	go func() {
		doneA <- gate.Retry(context.Background(), cfg, retryable, func() error {
			n := attempts.Add(1)
			if n == 1 {
				rec.add("A1")
				return errLimited
			}
			rec.add("A2")
			return nil
		}, Background)
	}()
	select {
	case <-backoffEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("the first attempt never reached its backoff")
	}

	other := startPriorityBlocked(gate, priorityOnce, rec, "B", Background)
	waitPriorityStarted(t, other)
	other.open()
	requirePriorityDone(t, other)

	close(backoffRelease)
	select {
	case err := <-doneA:
		if err != nil {
			t.Fatalf("the retrying call: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the retrying call never finished")
	}
	if attempts.Load() != 2 {
		t.Fatalf("attempts = %d, want 2", attempts.Load())
	}
	assertPriorityOrder(t, rec, []string{"A1", "B", "A2"})
}

func TestPriorityGateRejectsAnInvalidClass(t *testing.T) {
	gate, err := NewPriorityGate(2, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, class := range []Class{-1, 2, 99} {
		calls := 0
		err := gate.Retry(context.Background(), priorityOnce, nil, func() error {
			calls++
			return nil
		}, class)
		if err == nil {
			t.Fatalf("class %d returned no error, want an error before any attempt", int(class))
		}
		if calls != 0 {
			t.Fatalf("class %d ran %d calls, want none", int(class), calls)
		}
	}
	var nilGate *PriorityGate
	calls := 0
	if err := nilGate.Retry(context.Background(), priorityOnce, nil, func() error {
		calls++
		return nil
	}, Class(99)); err == nil || calls != 0 {
		t.Fatalf("a nil gate with an invalid class = err %v and %d calls, want an error and no call", err, calls)
	}
}

func TestPriorityGateNilGateIsUncapped(t *testing.T) {
	var gate *PriorityGate
	for _, class := range []Class{Background, Interactive} {
		calls := 0
		if err := gate.Retry(context.Background(), priorityOnce, nil, func() error {
			calls++
			return nil
		}, class); err != nil || calls != 1 {
			t.Fatalf("class %d on a nil gate = err %v and %d calls, want nil and one call", int(class), err, calls)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := 0
	err := gate.Retry(ctx, priorityOnce, nil, func() error {
		calls++
		return nil
	}, Interactive)
	if !errors.Is(err, context.Canceled) || calls != 0 {
		t.Fatalf("a cancelled call on a nil gate = err %v and %d calls, want context.Canceled and no call", err, calls)
	}
}

func TestPriorityGateCancelledContextTakesNoPlace(t *testing.T) {
	gate, err := NewPriorityGate(1, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := 0
	err = gate.Retry(ctx, priorityOnce, nil, func() error {
		calls++
		return nil
	}, Interactive)
	if !errors.Is(err, context.Canceled) || calls != 0 {
		t.Fatalf("a cancelled call = err %v and %d calls, want context.Canceled and no call", err, calls)
	}
	if err := gate.Retry(context.Background(), priorityOnce, nil, func() error { return nil }, Background); err != nil {
		t.Fatalf("a fresh call after the cancellation: %v", err)
	}
}
