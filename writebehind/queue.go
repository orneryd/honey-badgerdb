// Package writebehind coordinates an ordered queue of opaque write generations.
package writebehind

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"
)

// Lock is shared with the consumer's visibility state. Rotation and retirement
// use the same critical section as publication and reads of the pending data.
type Lock interface {
	Lock()
	Unlock()
	RLock()
	RUnlock()
	LockContext(context.Context) error
	RLockContext(context.Context) error
}

// Hooks bind the queue to the consumer's data and apply lifecycle. The queue
// invokes Seal under the shared lock. Retire acquires that lock and calls
// RetireFrontLocked before updating visibility. Apply and Dispatch run outside
// the lock. IsApplied and Claimed can be called concurrently with apply.
type Hooks[T comparable] struct {
	New         func() T
	Seal        func(T, int)
	Apply       func(T) (int, error)
	Dispatch    func()
	IsApplied   func(T) bool
	Claimed     func(T) bool
	Claim       func(T) bool
	Release     func(T)
	MarkApplied func(T)
	Retire      func(T)
	Settle      func(T)
	ObserveWait func(context.Context)
}

// Queue owns the active generation, FIFO, drain worker and flush frontiers.
// Do not copy it after initialization.
type Queue[T comparable] struct {
	mu       Lock
	hooks    Hooks[T]
	active   T
	draining []T
	opCount  int
	interval time.Duration
	maxOps   int
	// Rotation follows the measured apply rate and duration, within the
	// configured size and delay bounds. The shared lock guards these fields.
	drainRate   float64       // EWMA ops/sec of successful applies
	drainDur    time.Duration // EWMA duration of successful applies (disk delay)
	curInterval time.Duration // adaptive rotation delay; interval until first drain
	minDelay    time.Duration
	maxDelay    time.Duration

	// warn, when set, receives sizing-mismatch diagnostics. Called at most
	// once per state change: cap-binding, cap-idle, back to balanced.
	warn      func(string)
	warnState int // 0 balanced/unset, 1 cap binds, 2 cap never binds, 3 delay pinned

	flushCh  chan struct{}
	drainCh  chan struct{}
	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
	errMu    sync.Mutex
	lastErr  error
}

// Init sets up a queue with an active generation before it becomes visible.
// Existing sealed generations may be supplied oldest first. Start enables
// background drain and timer rotation after initialization.
func (w *Queue[T]) Init(mu Lock, hooks Hooks[T], active T, sealed []T, interval, minDelay, maxDelay time.Duration, maxOps int) {
	w.mu = mu
	w.hooks = hooks
	w.active = active
	w.draining = sealed
	w.interval = interval
	w.curInterval = interval
	w.minDelay = minDelay
	w.maxDelay = maxDelay
	w.maxOps = maxOps
	w.flushCh = make(chan struct{}, 1)
	w.drainCh = make(chan struct{}, 1)
	if w.minDelay > interval {
		w.minDelay = interval
	}
	if w.maxDelay < interval {
		w.maxDelay = interval
	}
}

// Start launches the queue's single worker. Call once before publishing the queue.
func (w *Queue[T]) Start() {
	w.stop = make(chan struct{})
	w.done = make(chan struct{})
	go w.run()
}

// ActiveLocked returns the writable generation under the shared lock.
func (w *Queue[T]) ActiveLocked() T { return w.active }

// DrainingLocked returns a borrowed, read-only FIFO view under the shared lock.
func (w *Queue[T]) DrainingLocked() []T { return w.draining }

// ActiveOpsLocked returns the pending weight of the active generation.
func (w *Queue[T]) ActiveOpsLocked() int { return w.opCount }

// AddOpsLocked accounts for a publication already made under the shared lock.
func (w *Queue[T]) AddOpsLocked(ops int) bool {
	w.opCount += ops
	if w.opCount < 1 {
		w.opCount = 1
	}
	target := w.targetSizeLocked()
	return target > 0 && w.opCount >= target
}

// RetireFrontLocked drops the applied head while the consumer updates its
// visibility overlay. It reports whether the head matched.
func (w *Queue[T]) RetireFrontLocked(generation T) bool {
	if len(w.draining) == 0 || w.draining[0] != generation {
		return false
	}
	var zero T
	w.draining[0] = zero
	w.draining = w.draining[1:]
	return true
}

const (
	minAdaptiveOps           = 1000
	defaultWriteBehindMaxOps = 100_000
)

// SetDelayBounds updates positive bounds and keeps the initial interval in range.
func (w *Queue[T]) SetDelayBounds(minDelay, maxDelay time.Duration) {
	w.mu.Lock()
	if minDelay > 0 {
		w.minDelay = minDelay
	}
	if maxDelay > 0 {
		w.maxDelay = maxDelay
	}
	if w.minDelay > w.interval {
		w.minDelay = w.interval
	}
	if w.maxDelay < w.interval {
		w.maxDelay = w.interval
	}
	if w.curInterval < w.minDelay {
		w.curInterval = w.minDelay
	}
	if w.curInterval > w.maxDelay {
		w.curInterval = w.maxDelay
	}
	w.mu.Unlock()
}

// SignalRotation asks the worker to rotate and drain at the size threshold.
func (w *Queue[T]) SignalRotation() {
	select {
	case w.flushCh <- struct{}{}:
	default:
	}
}

// SignalDrain wakes replay for a generation a caller has already rotated.
// A slow worker can receive this wake after the caller returned and another
// generation started. Do not rotate that generation or postpone its timer.
// Keep the threshold wake independent so neither signal can mask the other.
func (w *Queue[T]) SignalDrain() {
	select {
	case w.drainCh <- struct{}{}:
	default:
	}
}

// Rotate seals the active generation and optionally captures the flush frontier.
func (w *Queue[T]) Rotate(ctx context.Context, capture bool) ([]T, error) {
	if err := w.mu.LockContext(ctx); err != nil {
		return nil, err
	}
	defer w.mu.Unlock()
	// Prepare the optional captured frontier before changing ownership. Once
	// rotation is applied, accepted replay owns the generation independently.
	var generations []T
	if capture {
		count := len(w.draining)
		if w.opCount != 0 {
			count++
		}
		if count > 0 {
			generations = make([]T, count)
			for i, generation := range w.draining {
				if err := checkContext(ctx, i); err != nil {
					return nil, err
				}
				generations[i] = generation
			}
			if w.opCount != 0 {
				generations[count-1] = w.active
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if w.opCount != 0 {
		w.hooks.Seal(w.active, w.opCount)
		w.draining = append(w.draining, w.active)
		w.active = w.hooks.New()
		w.opCount = 0
	}
	return generations, nil
}

// targetSizeLocked returns the current size threshold. Caller holds w.mu.
func (w *Queue[T]) targetSizeLocked() int {
	if w.drainRate <= 0 {
		return w.effectiveMaxLocked() // no measured throughput yet: trust the cap
	}
	target := int(w.drainRate * w.curInterval.Seconds())
	if target < minAdaptiveOps {
		target = minAdaptiveOps
	}
	if max := w.effectiveMaxLocked(); target > max {
		target = max
	}
	return target
}

// effectiveMaxLocked returns the generation size cap: the manual max when
// configured, otherwise the auto default. Caller holds w.mu.
func (w *Queue[T]) effectiveMaxLocked() int {
	if w.maxOps > 0 {
		return w.maxOps
	}
	return defaultWriteBehindMaxOps
}

func (w *Queue[T]) run() {
	defer close(w.done)
	var zero T
	timer := time.NewTimer(w.interval)
	defer timer.Stop()
	reset := func() {
		w.mu.RLock()
		d := w.curInterval
		w.mu.RUnlock()
		timer.Reset(d)
	}
	for {
		select {
		case <-w.stop:
			return
		case <-timer.C:
			_, _ = w.Rotate(context.Background(), false) // accepted worker rotation cannot cancel
			w.DrainOne(true, zero)
			reset()
		case <-w.drainCh:
			w.DrainOne(true, zero)
		case <-w.flushCh:
			_, _ = w.Rotate(context.Background(), false) // accepted worker rotation cannot cancel
			w.DrainOne(true, zero)
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			reset()
		}
	}
}

// DrainOne replays the oldest draining generation, if any, and none once
// until (when set) is retired. dispatch delivers the notifications the
// replay queued once the generation is retired and the claim released, so a
// listener that writes back never waits on a writer that waits for this
// generation.
func (w *Queue[T]) DrainOne(dispatch bool, until T) {
	w.mu.RLock()
	var zero T
	buf := zero
	if len(w.draining) > 0 && (until == zero || slices.Contains(w.draining, until)) {
		buf = w.draining[0]
	}
	w.mu.RUnlock()
	if buf == zero {
		return
	}
	if w.hooks.IsApplied(buf) {
		w.hooks.Retire(buf)
		// Applied with no drain holding its claim (outside the drain loop,
		// its claim released): no drain will deliver or settle it, and a
		// flush delivers what it queued before it waits on it. A drain still
		// holding the claim settles it once its notifications are delivered.
		if !w.hooks.Claimed(buf) {
			w.hooks.Settle(buf)
		}
		return
	}
	if !w.hooks.Claim(buf) {
		return // another flusher (or Flush) is applying it
	}
	settled := false
	defer func() {
		if dispatch && w.hooks.Dispatch != nil {
			w.hooks.Dispatch()
		}
		// The generation settles after the notifications it queued are
		// delivered; a drain that does not dispatch hands them to its
		// caller, which holds them until its own publication point.
		if settled {
			w.hooks.Settle(buf)
		}
	}()
	if w.hooks.Apply != nil {
		start := time.Now()
		ops, err := w.hooks.Apply(buf)
		if err != nil {
			w.setLastErr(err)
			w.hooks.Release(buf) // retry on the next cycle
			return
		}
		// Throughput feedback, under mu only for the few value writes: a
		// drain of size S taking T seconds implies a sustainable generation
		// size of S/T × delay, and the delay itself moves toward the
		// measured drain latency.
		var warnMsg string
		w.mu.Lock()
		warn := w.warn
		if ops > 0 {
			dur := time.Since(start)
			inst := float64(ops) / dur.Seconds()
			if w.drainRate <= 0 {
				w.drainRate = inst
				w.drainDur = dur
			} else {
				w.drainRate = 0.5*w.drainRate + 0.5*inst
				w.drainDur = time.Duration(0.5*float64(w.drainDur) + 0.5*float64(dur))
			}
			w.curInterval = w.drainDur
			if w.curInterval < w.minDelay {
				w.curInterval = w.minDelay
			}
			if w.curInterval > w.maxDelay {
				w.curInterval = w.maxDelay
			}
			warnMsg = w.sizingWarningLocked()
		}
		w.mu.Unlock()
		if warnMsg != "" && warn != nil {
			warn(warnMsg)
		}
	}
	w.setLastErr(nil) // this generation applied; a prior failure is resolved
	w.hooks.MarkApplied(buf)
	w.hooks.Retire(buf)
	settled = true
}

func (w *Queue[T]) setLastErr(err error) {
	w.errMu.Lock()
	w.lastErr = err
	w.errMu.Unlock()
}

// Flush rotates and waits for replay. A cancellable waiter can leave while replay proceeds.
func (w *Queue[T]) Flush(ctx context.Context, dispatch, frontier bool) error {
	if _, err := w.Rotate(ctx, false); err != nil {
		return err
	}
	w.SignalDrain()
	var last, zero T
	if frontier {
		if err := w.mu.RLockContext(ctx); err != nil {
			return err
		}
		if n := len(w.draining); n > 0 {
			last = w.draining[n-1]
		}
		w.mu.RUnlock()
		if last == zero {
			return nil
		}
	}
	noncancellable := ctx.Done() == nil
	lastPending := -1
	stalls := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if noncancellable {
			w.DrainOne(dispatch, last)
		} else {
			// A cancellable waiter never becomes the accepted replay
			// owner. Wake the existing worker for the next generation;
			// cancellation can leave this wait while that worker keeps
			// the same claim, application and settlement lifetime.
			w.SignalDrain()
		}
		if err := w.mu.RLockContext(ctx); err != nil {
			return err
		}
		pending := len(w.draining)
		done := pending == 0
		if last != zero && !done {
			found := false
			for i, generation := range w.draining {
				if err := checkContext(ctx, i); err != nil {
					w.mu.RUnlock()
					return err
				}
				if generation == last {
					found = true
					break
				}
			}
			done = !found
		}
		w.mu.RUnlock()
		if done {
			return nil
		}
		if pending == lastPending {
			stalls++
		} else {
			stalls = 0
		}
		lastPending = pending
		if stalls > 2000 {
			if err := w.LastErr(); err != nil {
				return err
			}
			// Another drain may still be applying a claimed generation:
			// without an apply error, its absence is not completion.
			stalls = 0
		}
		if w.hooks.ObserveWait != nil {
			w.hooks.ObserveWait(ctx)
		}
		if noncancellable {
			time.Sleep(time.Millisecond)
			continue
		}
		timer := time.NewTimer(time.Millisecond)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}

// LastErr returns the most recent apply error, if any.
func (w *Queue[T]) LastErr() error {
	w.errMu.Lock()
	defer w.errMu.Unlock()
	return w.lastErr
}

// Close stops the background flusher and joins its actual return; every
// caller joins the same stop. Callers must Flush first to drain.
func (w *Queue[T]) Close() {
	if w.stop != nil {
		w.stopOnce.Do(func() { close(w.stop) })
		<-w.done
	}
}

// TargetSize returns the adaptive size threshold that rotates the active
// generation: measured drain throughput × interval, clamped to the
// configured maximum. It equals the effective cap until the first
// successful apply.
func (w *Queue[T]) TargetSize() int {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.targetSizeLocked()
}

// DrainOpsPerSecond returns the EWMA drain throughput in operations per
// second; zero until the first successful apply.
func (w *Queue[T]) DrainOpsPerSecond() float64 {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.drainRate
}

// CurrentInterval returns the adaptive rotation delay: the EWMA measured
// drain latency, clamped to [minDelay, maxDelay]. It equals the configured
// interval until the first successful apply.
func (w *Queue[T]) CurrentInterval() time.Duration {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.curInterval
}

// SetWarn installs the sizing-mismatch reporter. The engine wires it to its
// logger at construction; the callback runs outside the buffer lock.
func (w *Queue[T]) SetWarn(warn func(string)) {
	w.mu.Lock()
	w.warn = warn
	w.mu.Unlock()
}

// sizingWarningLocked reports a configuration whose relationship with the
// measured throughput changed since the last drain: 1 when the manual max
// binds (natural interval size exceeds it, so the size rotation effectively
// shortens the delay), 2 when it never binds (it has no sizing effect),
// 3 when the adaptive delay is pinned at its bound because the measured
// drain latency keeps exceeding it. Returns "" when there is nothing new to
// say. Caller holds w.mu.
func (w *Queue[T]) sizingWarningLocked() string {
	if w.drainRate <= 0 {
		return ""
	}
	natural := int(w.drainRate * w.curInterval.Seconds())
	state := 0
	switch {
	case w.maxOps > 0 && natural > w.maxOps:
		state = 1
	case w.maxOps > 0 && natural < w.maxOps/4:
		state = 2
	case w.drainDur > w.maxDelay:
		state = 3
	}
	if state == w.warnState {
		return ""
	}
	w.warnState = state
	switch state {
	case 1:
		effectiveDelay := w.curInterval.Seconds() * float64(w.maxOps) / float64(natural)
		return fmt.Sprintf(
			"write-behind sizing: fixed max %d ops binds at ~%d ops per flush interval (%v); effective flush delay ~%.1fms — a smaller max increases flush frequency and per-flush overhead",
			w.maxOps, natural, w.curInterval, effectiveDelay*1000)
	case 2:
		return fmt.Sprintf(
			"write-behind sizing: fixed max %d ops never binds at ~%d ops per flush interval (%v); the configured max currently has no sizing effect",
			w.maxOps, natural, w.curInterval)
	case 3:
		return fmt.Sprintf(
			"write-behind flush delay pinned at %v: measured drain latency %v exceeds the bound; the flusher cannot keep up with the write rate",
			w.maxDelay, w.drainDur)
	}
	return ""
}

// Poll cancellation periodically while holding the shared lock.
func checkContext(ctx context.Context, i int) error {
	if i%256 == 0 {
		return ctx.Err()
	}
	return nil
}
