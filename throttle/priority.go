package throttle

import (
	"context"
	"fmt"
	"sync"
)

// defaultBurst is how many consecutive interactive grants may pass a waiting
// background attempt when the caller passes a burst of zero.
const defaultBurst = 4

// Class names the admission class of one attempt on a PriorityGate.
//
// Background is the zero value, so an unset class admits as background work.
// Interactive work may use every place in the shared cap.
type Class int

const (
	// Background names work that yields reserved places to interactive work.
	Background Class = iota
	// Interactive names work that may use every place in the shared cap.
	Interactive
)

// PriorityGate caps how many calls run at once and chooses which waiting
// attempt takes the next free place.
//
// A reserved count of places stays closed to background work even while those
// places sit idle. Interactive work may still use them. A burst bound stops a
// steady stream of interactive work from starving background work forever.
// Each class waits in first-in-first-out order inside its own queue.
//
// The zero value is not usable. Build a gate with NewPriorityGate. A nil
// PriorityGate imposes no cap and behaves as an uncapped gate on every call.
//
// No goroutine decides admission. A short lock guards the queues and the grant
// counts. The lock is never held while a caller waits, calls, paces or sleeps.
// Admission granted before pacing keeps its place, so later interactive work
// cannot preempt a caller already admitted to pacing. The backoff between
// attempts holds no place. Every retry rejoins admission for its class.
type PriorityGate struct {
	limit    int
	reserved int
	burst    int

	mu                     sync.Mutex
	running                int
	runningBackground      int
	runningInteractive     int
	background             []*priorityWaiter
	interactive            []*priorityWaiter
	consecutiveInteractive int
}

// priorityWaiter is one queued attempt. The gate grants it by setting granted
// under the lock and sending on ch. The channel holds one grant at most.
type priorityWaiter struct {
	class   Class
	ch      chan struct{}
	granted bool
}

// NewPriorityGate returns a PriorityGate with a shared cap of limit calls.
// The reserved count must sit below limit, so a limit of one forces zero
// reserved places. A burst of zero means defaultBurst consecutive interactive
// grants. Running work is never interrupted to make room for queued work.
func NewPriorityGate(limit, reserved, burst int) (*PriorityGate, error) {
	if limit < 1 {
		return nil, fmt.Errorf("throttle: new priority gate: limit must be at least 1")
	}
	if reserved < 0 || reserved >= limit {
		return nil, fmt.Errorf("throttle: new priority gate: reserved must be at least 0 and less than limit")
	}
	if burst < 0 {
		return nil, fmt.Errorf("throttle: new priority gate: burst must be at least 0")
	}
	if burst == 0 {
		burst = defaultBurst
	}
	return &PriorityGate{limit: limit, reserved: reserved, burst: burst}, nil
}

// Retry is Retry with this gate holding one place for the class of each
// attempt. A nil gate imposes no cap, as a nil Gate does.
//
// An invalid class returns an error before any attempt runs. Admission is
// taken for every attempt, including retries. The first attempt paces inside
// its place, as with a Gate. The backoff waits outside the place, so another
// queued attempt may run while this call waits to retry.
func (g *PriorityGate) Retry(ctx context.Context, cfg Config, retryable Retryable, call Call, class Class) error {
	if class != Background && class != Interactive {
		return fmt.Errorf("throttle: priority gate: invalid class %d", int(class))
	}
	return retryLoop(ctx, cfg, retryable, call, func(ctx context.Context) (func(), error) {
		return g.acquire(ctx, class)
	})
}

// acquire takes one place for class, or returns at once when the gate is nil.
// A cancelled context reports the context error and takes no place. The
// returned release is safe to call more than once and gives the place back
// only on the first call. No waiter goroutine exists to clean up. A granted
// place whose context ends before the caller wakes is handed back here.
func (g *PriorityGate) acquire(ctx context.Context, class Class) (func(), error) {
	if g == nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return func() {}, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	w := &priorityWaiter{class: class, ch: make(chan struct{}, 1)}
	g.mu.Lock()
	if class == Interactive {
		g.interactive = append(g.interactive, w)
	} else {
		g.background = append(g.background, w)
	}
	g.tryGrantLocked()
	g.mu.Unlock()

	select {
	case <-w.ch:
		if err := ctx.Err(); err != nil {
			g.mu.Lock()
			g.decrementLocked(class)
			g.tryGrantLocked()
			g.mu.Unlock()
			return nil, err
		}
		var once sync.Once
		return func() {
			once.Do(func() { g.releaseClass(class) })
		}, nil
	case <-ctx.Done():
		g.mu.Lock()
		if w.granted {
			g.decrementLocked(class)
			g.tryGrantLocked()
			g.mu.Unlock()
			return nil, ctx.Err()
		}
		g.removeLocked(w)
		g.mu.Unlock()
		return nil, ctx.Err()
	}
}

// releaseClass gives one place of class back and grants queued work. It runs
// at most once per granted place because the release closure guards it.
func (g *PriorityGate) releaseClass(class Class) {
	g.mu.Lock()
	g.decrementLocked(class)
	g.tryGrantLocked()
	g.mu.Unlock()
}

// decrementLocked drops one running count of class. The caller holds the lock.
func (g *PriorityGate) decrementLocked(class Class) {
	g.running--
	if class == Interactive {
		g.runningInteractive--
	} else {
		g.runningBackground--
	}
}

// removeLocked drops w from its queue. The caller holds the lock and has
// already checked that w holds no grant.
func (g *PriorityGate) removeLocked(w *priorityWaiter) {
	if w.class == Interactive {
		g.interactive = removeWaiter(g.interactive, w)
	} else {
		g.background = removeWaiter(g.background, w)
	}
}

// removeWaiter drops w from queue by identity, keeping the rest in order.
func removeWaiter(queue []*priorityWaiter, w *priorityWaiter) []*priorityWaiter {
	for i, queued := range queue {
		if queued == w {
			return append(queue[:i], queue[i+1:]...)
		}
	}
	return queue
}

// tryGrantLocked grants places while the shared cap has room. Interactive
// work wins over eligible background work until the burst bound runs out.
// Background work then wins once and resets the count. An interactive grant
// that passes no eligible background work does not spend the bound. The
// caller holds the lock. Sends never block because each channel holds one.
func (g *PriorityGate) tryGrantLocked() {
	for g.running < g.limit {
		backgroundEligible := len(g.background) > 0 && g.runningBackground < g.limit-g.reserved
		interactiveEligible := len(g.interactive) > 0
		if !backgroundEligible && !interactiveEligible {
			return
		}
		var w *priorityWaiter
		switch {
		case backgroundEligible && interactiveEligible && g.consecutiveInteractive >= g.burst:
			w = popFront(&g.background)
			g.consecutiveInteractive = 0
		case interactiveEligible:
			w = popFront(&g.interactive)
			if backgroundEligible {
				g.consecutiveInteractive++
			} else if len(g.background) == 0 {
				g.consecutiveInteractive = 0
			}
		default:
			w = popFront(&g.background)
			g.consecutiveInteractive = 0
		}
		w.granted = true
		g.running++
		if w.class == Interactive {
			g.runningInteractive++
		} else {
			g.runningBackground++
		}
		w.ch <- struct{}{}
	}
}

// popFront drops and returns the oldest waiter in queue.
func popFront(queue *[]*priorityWaiter) *priorityWaiter {
	w := (*queue)[0]
	(*queue)[0] = nil
	*queue = (*queue)[1:]
	return w
}
