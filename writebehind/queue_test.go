package writebehind

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"
)

type testLock struct{ sync.RWMutex }

func (m *testLock) LockContext(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.Lock()
	return nil
}

func (m *testLock) RLockContext(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.RLock()
	return nil
}

type testGeneration struct {
	id      int
	ops     int
	claimed bool
	applied bool
	settled bool
}

func TestQueueRetriesHeadBeforeReplayingLaterGenerations(t *testing.T) {
	ctx := context.Background()
	var q Queue[*testGeneration]
	var mu testLock
	var attempts []int
	injected := errors.New("first apply failed")
	next := 0
	newGeneration := func() *testGeneration {
		next++
		return &testGeneration{id: next}
	}
	hooks := Hooks[*testGeneration]{
		New:  newGeneration,
		Seal: func(g *testGeneration, ops int) { g.ops = ops },
		Apply: func(g *testGeneration) (int, error) {
			attempts = append(attempts, g.id)
			if len(attempts) == 1 {
				return 0, injected
			}
			return g.ops, nil
		},
		IsApplied: func(g *testGeneration) bool { return g.applied },
		Claimed:   func(g *testGeneration) bool { return g.claimed },
		Claim: func(g *testGeneration) bool {
			if g.claimed {
				return false
			}
			g.claimed = true
			return true
		},
		Release:     func(g *testGeneration) { g.claimed = false },
		MarkApplied: func(g *testGeneration) { g.applied = true },
		Retire: func(g *testGeneration) {
			mu.Lock()
			defer mu.Unlock()
			if !q.RetireFrontLocked(g) {
				t.Fatalf("generation %d retired out of order", g.id)
			}
		},
		Settle: func(g *testGeneration) { g.settled = true },
	}
	q.Init(&mu, hooks, newGeneration(), nil, time.Second, time.Millisecond, time.Second, 1)

	mu.Lock()
	first := q.ActiveLocked()
	rotate := q.AddOpsLocked(1)
	mu.Unlock()
	if !rotate {
		t.Fatal("one operation should reach the configured cap")
	}
	if _, err := q.Rotate(ctx, false); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	second := q.ActiveLocked()
	q.AddOpsLocked(1)
	mu.Unlock()
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := q.Rotate(cancelled, true); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled rotation error = %v", err)
	}
	mu.RLock()
	if q.ActiveLocked() != second || q.ActiveOpsLocked() != 1 || len(q.DrainingLocked()) != 1 {
		mu.RUnlock()
		t.Fatal("canceled rotation changed the queue")
	}
	mu.RUnlock()
	frontier, err := q.Rotate(ctx, true)
	if err != nil || !reflect.DeepEqual(frontier, []*testGeneration{first, second}) {
		t.Fatalf("captured frontier = %v, %v", frontier, err)
	}
	q.DrainOne(false, nil)
	if !errors.Is(q.LastErr(), injected) || first.claimed || first.applied || first.settled {
		t.Fatal("failed head should be pending, unclaimed and eligible for retry")
	}
	q.DrainOne(false, first)
	q.DrainOne(false, first)
	if !reflect.DeepEqual(attempts, []int{1, 1}) || !first.settled || second.applied {
		t.Fatalf("drain crossed its frontier: %v", attempts)
	}
	if err := q.Flush(ctx, false, false); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(attempts, []int{1, 1, 2}) || !second.settled || q.LastErr() != nil {
		t.Fatalf("unexpected replay outcome: %v, last error %v", attempts, q.LastErr())
	}
}
