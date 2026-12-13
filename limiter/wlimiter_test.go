package limiter

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// WLimiter semantics (see wlimiter.go):
//   - capacity: max requests in the system (running + waiting); checked without blocking, overflow fails at once
//   - concurrent: max requests running at the same time; Enter waits for a slot until ctx is done

func TestNewWLimiterSelection(t *testing.T) {
	require.IsType(t, NoopLimiter{}, NewWLimiter(0, 0, false, "", ""))
	require.IsType(t, NoopLimiter{}, NewWLimiter(-1, -1, false, "", ""))
	// without a concurrent limit it degrades to the plain limiter
	require.IsType(t, &Limiter{}, NewWLimiter(3, 0, false, "", ""))
	require.IsType(t, &Limiter{}, NewWLimiter(3, -1, false, "", ""))
	require.IsType(t, &WLimiter{}, NewWLimiter(3, 2, false, "", ""))
	// concurrent only: no queue limit
	require.IsType(t, &WLimiter{}, NewWLimiter(0, 2, false, "", ""))
}

func TestWLimiterConcurrentBlocksCapacityOverflows(t *testing.T) {
	const (
		capacity   = 4
		concurrent = 2
	)

	l := NewWLimiter(capacity, concurrent, true, "test_wlimiter_cc", "x").(*WLimiter)
	t.Cleanup(l.Unregiter)

	require.True(t, l.Enabled())
	require.Equal(t, capacity, l.Capacity())

	ctx := context.Background()

	// `concurrent` requests run
	for i := 0; i < concurrent; i++ {
		require.NoError(t, l.Enter(ctx, "t"))
	}

	// the next ones wait for a concurrent slot until ctx is done
	// and hand their capacity slot back
	for i := 0; i < capacity; i++ {
		require.ErrorIs(t, l.Enter(shortCtx(t), "t"), ErrTimeout)
	}

	require.Equal(t, uint64(concurrent+capacity), l.metrics.Requests.Count())
	require.Equal(t, uint64(capacity), l.metrics.WaitErrors.Count())

	// TryEnter does not wait for a concurrent slot
	require.ErrorIs(t, l.TryEnter(ctx, "t"), ErrTimeout)

	// Leave frees exactly one concurrent slot
	l.Leave(ctx, "t")
	require.NoError(t, l.Enter(ctx, "t"))
	require.ErrorIs(t, l.Enter(shortCtx(t), "t"), ErrTimeout)
}

func TestWLimiterCapacityOverflow(t *testing.T) {
	const (
		capacity   = 3
		concurrent = 1
	)

	l := NewWLimiter(capacity, concurrent, true, "test_wlimiter_cap", "x").(*WLimiter)
	t.Cleanup(l.Unregiter)

	ctx := context.Background()
	require.NoError(t, l.Enter(ctx, "t"))

	// park capacity-1 waiters: they hold capacity slots while waiting for the concurrent slot
	results := make(chan error, capacity)
	waitCtx, cancelWaiters := context.WithCancel(ctx)

	defer cancelWaiters()

	for i := 0; i < capacity-1; i++ {
		go func() { results <- l.Enter(waitCtx, "t") }()
	}

	require.Eventually(t, func() bool { return len(l.limiter.ch) == capacity }, 10*time.Second, time.Millisecond)

	// capacity exhausted: fails immediately with ErrOverflow, even with a context that never expires
	require.ErrorIs(t, l.Enter(ctx, "t"), ErrOverflow)
	require.ErrorIs(t, l.TryEnter(ctx, "t"), ErrOverflow)

	// cancelled waiters release their capacity slots
	cancelWaiters()

	for i := 0; i < capacity-1; i++ {
		select {
		case err := <-results:
			require.ErrorIs(t, err, ErrTimeout)
		case <-time.After(10 * time.Second):
			t.Fatal("waiter was not released")
		}
	}

	require.Equal(t, 1, len(l.limiter.ch))
	require.Equal(t, 1, len(l.concurrentLimiter.ch))

	l.Leave(ctx, "t")
	require.Equal(t, 0, len(l.limiter.ch))
	require.Equal(t, 0, len(l.concurrentLimiter.ch))
}

func TestWLimiterBlockedEnterWakesOnLeave(t *testing.T) {
	l := NewWLimiter(2, 1, false, "", "")
	ctx := context.Background()
	require.NoError(t, l.Enter(ctx, "t"))

	entered := make(chan error, 1)

	go func() { entered <- l.Enter(ctx, "t") }()

	select {
	case err := <-entered:
		t.Fatalf("Enter must block while all concurrent slots are taken, got %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	l.Leave(ctx, "t")

	select {
	case err := <-entered:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("Enter was not released by Leave")
	}
}

func TestWLimiterConcurrentOnly(t *testing.T) {
	// capacity <= 0 with concurrent > 0: no queue limit, only concurrency is limited
	l := NewWLimiter(0, 2, false, "", "").(*WLimiter)
	ctx := context.Background()

	require.Equal(t, 0, l.Capacity())
	require.NoError(t, l.Enter(ctx, "t"))
	require.NoError(t, l.Enter(ctx, "t"))
	require.ErrorIs(t, l.Enter(shortCtx(t), "t"), ErrTimeout)
	require.ErrorIs(t, l.TryEnter(ctx, "t"), ErrTimeout)

	l.Leave(ctx, "t")
	require.NoError(t, l.TryEnter(ctx, "t"))
}

func TestWLimiterConcurrentStress(t *testing.T) {
	const (
		capacity   = 100
		concurrent = 5
		goroutines = 50
		rounds     = 20
	)

	l := NewWLimiter(capacity, concurrent, false, "", "")
	ctx := context.Background()

	var inside, maxInside, entered int64

	var wg sync.WaitGroup

	for g := 0; g < goroutines; g++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for r := 0; r < rounds; r++ {
				if err := l.Enter(ctx, "t"); err != nil {
					t.Error(err)
					return
				}

				n := atomic.AddInt64(&inside, 1)
				for {
					m := atomic.LoadInt64(&maxInside)
					if n <= m || atomic.CompareAndSwapInt64(&maxInside, m, n) {
						break
					}
				}

				atomic.AddInt64(&entered, 1)
				time.Sleep(time.Microsecond * 100)
				atomic.AddInt64(&inside, -1)
				l.Leave(ctx, "t")
			}
		}()
	}

	wg.Wait()

	require.Equal(t, int64(goroutines*rounds), atomic.LoadInt64(&entered))
	require.LessOrEqual(t, atomic.LoadInt64(&maxInside), int64(concurrent))

	w := l.(*WLimiter)
	require.Equal(t, 0, len(w.limiter.ch))
	require.Equal(t, 0, len(w.concurrentLimiter.ch))
}
