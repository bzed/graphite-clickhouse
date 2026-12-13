package limiter

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// shortCtx returns a context that expires quickly, used to assert that Enter blocks.
func shortCtx(t *testing.T) context.Context {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	t.Cleanup(cancel)

	return ctx
}

func TestNewLimiterDisabled(t *testing.T) {
	for _, capacity := range []int{0, -1} {
		l := NewLimiter(capacity, false, "", "")
		require.IsType(t, NoopLimiter{}, l)
		require.False(t, l.Enabled())
		require.Equal(t, 0, l.Capacity())
		require.NoError(t, l.Enter(context.Background(), "t"))
		require.NoError(t, l.TryEnter(context.Background(), "t"))
		l.Leave(context.Background(), "t")
	}
}

func TestLimiterEnterBlocksWhenFull(t *testing.T) {
	const capacity = 3

	l := NewLimiter(capacity, true, "test_limiter_block", "x").(*Limiter)
	t.Cleanup(l.Unregiter)

	require.True(t, l.Enabled())
	require.Equal(t, capacity, l.Capacity())

	ctx := context.Background()
	for i := 0; i < capacity; i++ {
		require.NoError(t, l.Enter(ctx, "t"))
	}

	require.Equal(t, uint64(capacity), l.metrics.Requests.Count())
	require.Equal(t, uint64(0), l.metrics.WaitErrors.Count())

	// the N+1-th Enter blocks until its context is done
	require.ErrorIs(t, l.Enter(shortCtx(t), "t"), ErrTimeout)
	require.Equal(t, capacity, l.Capacity())
	require.Equal(t, uint64(capacity+1), l.metrics.Requests.Count())
	require.Equal(t, uint64(1), l.metrics.WaitErrors.Count())

	// a cancelled context fails too, even without a deadline
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, l.Enter(cctx, "t"), ErrTimeout)

	// the failed Enters did not take a slot: one Leave frees exactly one
	l.Leave(ctx, "t")
	require.NoError(t, l.Enter(ctx, "t"))
	require.ErrorIs(t, l.Enter(shortCtx(t), "t"), ErrTimeout)
}

func TestLimiterBlockedEnterWakesOnLeave(t *testing.T) {
	l := NewLimiter(1, false, "", "")
	ctx := context.Background()
	require.NoError(t, l.Enter(ctx, "t"))

	entered := make(chan error, 1)

	go func() { entered <- l.Enter(ctx, "t") }()

	select {
	case err := <-entered:
		t.Fatalf("Enter must block while the limiter is full, got %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	l.Leave(ctx, "t")

	select {
	case err := <-entered:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("Enter was not released by Leave")
	}

	// the released waiter now owns the only slot
	require.ErrorIs(t, l.TryEnter(ctx, "t"), ErrOverflow)
}

func TestLimiterTryEnter(t *testing.T) {
	l := NewLimiter(2, true, "test_limiter_try", "x").(*Limiter)
	t.Cleanup(l.Unregiter)

	ctx := context.Background()
	require.NoError(t, l.TryEnter(ctx, "t"))
	require.NoError(t, l.TryEnter(ctx, "t"))
	require.ErrorIs(t, l.TryEnter(ctx, "t"), ErrOverflow)
	require.Equal(t, uint64(3), l.metrics.Requests.Count())
	require.Equal(t, uint64(1), l.metrics.WaitErrors.Count())

	// TryEnter does not wait, even with a live context
	require.ErrorIs(t, l.TryEnter(shortCtx(t), "t"), ErrOverflow)

	l.Leave(ctx, "t")
	require.NoError(t, l.TryEnter(ctx, "t"))
	require.ErrorIs(t, l.TryEnter(ctx, "t"), ErrOverflow)
}

func TestLimiterConcurrentStress(t *testing.T) {
	const (
		capacity   = 5
		goroutines = 50
		rounds     = 20
	)

	l := NewLimiter(capacity, false, "", "")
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
	require.LessOrEqual(t, atomic.LoadInt64(&maxInside), int64(capacity))
	require.Equal(t, int64(0), atomic.LoadInt64(&inside))

	// everything was released: the full capacity is available again
	for i := 0; i < capacity; i++ {
		require.NoError(t, l.TryEnter(ctx, "t"))
	}

	require.ErrorIs(t, l.TryEnter(ctx, "t"), ErrOverflow)
}
