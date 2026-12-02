package cosmoguard

import (
	"context"
	"math"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"
	"github.com/voluzi/olric"

	"github.com/voluzi/cosmoguard/v6/internal/boundedcall"
)

type limiterTestDecision struct {
	allowed bool
	retry   time.Duration
	err     error
}

func callTestLimiter(ctx context.Context, l RateLimiter, key string, results chan<- limiterTestDecision) {
	allowed, retry, err := l.Allow(ctx, key)
	results <- limiterTestDecision{allowed, retry, err}
}

func (l *olricRateLimiter) testPending(key string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	if q := l.queues[l.keyspace+":"+key]; q != nil {
		return len(q.pending)
	}
	return 0
}

func TestOlricRateLimiterTake(t *testing.T) {
	l := &olricRateLimiter{burst: 5, rate: 2}
	for _, tc := range []struct {
		name    string
		state   bucketState
		n       int
		tokens  float64
		granted int
		retry   time.Duration
	}{
		{name: "cold single", n: 1, tokens: 4, granted: 1},
		{name: "single denied", state: bucketState{Tokens: 0.125, Last: 4000}, n: 1, tokens: 0.125, retry: 438 * time.Millisecond},
		{name: "refill capped", state: bucketState{Tokens: 1, Last: 1000}, n: 2, tokens: 3, granted: 2},
		{name: "partial grant", state: bucketState{Tokens: 1.25, Last: 3500}, n: 4, tokens: 0.25, granted: 2, retry: 375 * time.Millisecond},
		{name: "clock moved back", state: bucketState{Tokens: 1.5, Last: 4500}, n: 2, tokens: 0.5, granted: 1, retry: 250 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state, granted, retry := l.take(tc.state, 4000, tc.n)
			require.Equal(t, tc.granted, granted)
			require.Equal(t, tc.retry, retry)
			require.Equal(t, bucketState{Tokens: tc.tokens, Last: 4000}, state)
		})
	}
}

func TestOlricRateLimiterCoalescesQueuedCallers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const burst, followers, key = 40, 60, "key"
		first, unblock := boundedTestRelease(t)
		defer unblock()
		dm := &batchTestDMap{get: func(_ context.Context, call int32) error {
			if call == 1 {
				<-first
			}
			return olric.ErrKeyNotFound
		}}
		l := &olricRateLimiter{locks: dm, dm: dm, burst: burst, rate: 0.001}
		leader, results := make(chan limiterTestDecision, 1), make(chan limiterTestDecision, followers)
		go callTestLimiter(t.Context(), l, key, leader)
		synctest.Wait()
		for range followers {
			go callTestLimiter(t.Context(), l, key, results)
		}
		synctest.Wait()
		unblock()
		synctest.Wait()
		res := <-leader
		require.NoError(t, res.err)
		require.True(t, res.allowed)
		require.EqualValues(t, 2, dm.locks.Load(), "queued callers use one shared lock attempt")
		require.Len(t, results, followers)
		admitted := 0
		var retry time.Duration
		for range followers {
			res := <-results
			require.NoError(t, res.err)
			if res.allowed {
				admitted++
				require.Zero(t, res.retry)
				continue
			}
			require.Positive(t, res.retry)
			if retry == 0 {
				retry = res.retry
			}
			require.Equal(t, retry, res.retry)
		}
		require.Equal(t, burst, admitted)
		require.Empty(t, l.queues)
	})
}

func TestOlricRateLimiterQueuedCallerCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const key = "key"
		first, unblock := boundedTestRelease(t)
		defer unblock()
		dm := &batchTestDMap{get: func(ctx context.Context, call int32) error {
			if call == 1 {
				select {
				case <-first:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return olric.ErrKeyNotFound
		}}
		l := &olricRateLimiter{locks: dm, dm: dm, burst: 2, rate: 0.001}
		leaderCtx, cancelLeader := context.WithCancel(t.Context())
		defer cancelLeader()
		queuedCtx, cancelQueued := context.WithCancel(t.Context())
		defer cancelQueued()
		leader, queued, survivor := make(chan limiterTestDecision, 1), make(chan limiterTestDecision, 1), make(chan limiterTestDecision, 1)
		go callTestLimiter(leaderCtx, l, key, leader)
		synctest.Wait()
		go callTestLimiter(t.Context(), l, key, survivor)
		go callTestLimiter(queuedCtx, l, key, queued)
		synctest.Wait()
		cancelQueued()
		synctest.Wait()
		require.Len(t, queued, 1, "cancellation does not wait for the in-flight batch")
		require.ErrorIs(t, (<-queued).err, context.Canceled)
		require.Equal(t, 1, l.testPending(key), "only the survivor remains queued")
		cancelLeader()
		synctest.Wait()
		require.Empty(t, leader, "the shared transaction outlives leader cancellation")
		unblock()
		require.ErrorIs(t, (<-leader).err, context.Canceled)
		res := <-survivor
		require.NoError(t, res.err)
		require.True(t, res.allowed)
		require.EqualValues(t, 2, dm.puts.Load())
		require.Empty(t, l.queues)
	})
}

func TestClusterLimiterConcurrentBurstOnOneKey(t *testing.T) {
	a, b := newTwoNodeClusterForTest(t)
	cfg := RateLimitConfig{Rate: Rate{PerSecond: 0.001}, Burst: 1000}
	const keyspace, key = "concurrent-burst", "key"
	const perNode, rounds = 60, 3
	cacheCfg := &CacheGlobalConfig{Cluster: &ClusterConfig{}}
	var limiters []RateLimiter
	for _, cr := range []*clusterRuntime{a, b} {
		l, err := newRuleRateLimiter(cfg, cacheCfg, cr.Client(), keyspace, cr.limiterOperations)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, l.Close()) })
		limiters = append(limiters, l)
	}
	for round := range rounds {
		start := make(chan struct{})
		results := make(chan limiterTestDecision, len(limiters)*perNode)
		for _, l := range limiters {
			for range perNode {
				go func() {
					<-start
					callTestLimiter(t.Context(), l, key, results)
				}()
			}
		}
		close(start)
		admitted := 0
		for range cap(results) {
			res := <-results
			require.NoError(t, res.err)
			if res.allowed {
				admitted++
			}
		}
		require.Equal(t, cap(results), admitted, "round %d", round+1)
	}
	dm, err := a.Client().NewDMap(rateLimitDMap)
	require.NoError(t, err)
	stored, err := dm.Get(t.Context(), keyspace+":"+key)
	require.NoError(t, err)
	blob, err := stored.Byte()
	require.NoError(t, err)
	var shared bucketState
	require.NoError(t, msgpack.Unmarshal(blob, &shared))
	want := cfg.Burst - rounds*perNode*len(limiters)
	// The refill rate contributes less than one spendable token during the test.
	require.Equal(t, float64(want), math.Floor(shared.Tokens), "every admitted call must spend a shared token")
}

type batchTestDMap struct {
	stalledDMap
	get    func(context.Context, int32) error
	unlock func(int32)
}

func (d *batchTestDMap) Get(ctx context.Context, _ string) (*olric.GetResponse, error) {
	return nil, d.get(ctx, d.gets.Add(1))
}

func (d *batchTestDMap) LockWithTimeout(context.Context, string, time.Duration, time.Duration) (olric.LockContext, error) {
	return batchTestLock{stalledLock{&d.stalledDMap}, d, d.locks.Add(1)}, nil
}

type batchTestLock struct {
	stalledLock
	dm   *batchTestDMap
	call int32
}

func (l batchTestLock) Unlock(ctx context.Context) error {
	if l.dm.unlock != nil {
		l.dm.unlock(l.call)
	}
	return l.stalledLock.Unlock(ctx)
}

func newTestBatchLimiter(t *testing.T, dm olric.DMap, gate *boundedcall.Gate) *boundedRateLimiter {
	t.Helper()
	cfg := RateLimitConfig{Rate: Rate{PerSecond: 0.001}, Burst: 12}
	local, err := NewRateLimiter(cfg, nil, "batch-test")
	require.NoError(t, err)
	l := &boundedRateLimiter{
		RateLimiter:   &olricRateLimiter{locks: dm, dm: dm, rate: cfg.Rate.PerSecond, burst: float64(cfg.Burst), refillExp: time.Minute},
		local:         local,
		operationGate: gate,
		ownsGate:      true,
	}
	t.Cleanup(func() { require.NoError(t, l.Close()) })
	return l
}

func TestOlricRateLimiterHotKeyStallOpensOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release, unblock := boundedTestRelease(t)
		defer unblock()
		dm := &stalledDMap{release: release, stage: "get"}
		var timeouts atomic.Int32
		var open atomic.Bool
		gate := boundedcall.NewRecovering(8, limiterOperationBudget, func(outcome string) {
			if outcome == "timeout" {
				timeouts.Add(1)
			}
		}, func(unavailable bool) { open.Store(unavailable) })
		l := newTestBatchLimiter(t, dm, gate)
		results := make(chan limiterTestDecision, 3)
		for range cap(results) {
			go callTestLimiter(t.Context(), l, "hot", results)
			synctest.Wait()
		}
		for range cap(results) {
			res := <-results
			require.NoError(t, res.err)
			require.True(t, res.allowed)
		}
		require.Equal(t, int32(3), timeouts.Load(), "both queue stalls and the active attempt are timeouts")
		require.True(t, open.Load(), "the stalled hot key must open the outage breaker")
		allowed, _, err := l.Allow(t.Context(), "other")
		require.NoError(t, err)
		require.True(t, allowed)
		require.EqualValues(t, 1, dm.gets.Load(), "the open breaker skips the backend")
	})
}

func TestOlricRateLimiterSharedTimeoutCountsOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release, unblock := boundedTestRelease(t)
		defer unblock()
		dm := &batchTestDMap{get: func(_ context.Context, call int32) error {
			if call == 1 {
				<-release
				return olric.ErrKeyNotFound
			}
			return olric.ErrOperationTimeout
		}}
		var timeouts atomic.Int32
		var open atomic.Bool
		gate := boundedcall.NewRecovering(8, limiterOperationBudget, func(outcome string) {
			if outcome == "timeout" {
				timeouts.Add(1)
			}
		}, func(unavailable bool) { open.Store(unavailable) })
		l := newTestBatchLimiter(t, dm, gate)
		fallback := limiterFallbackCounter.WithLabelValues("timeout", "allowed")
		before := testutil.ToFloat64(fallback)
		results := make(chan limiterTestDecision, 5)
		for range cap(results) {
			go callTestLimiter(t.Context(), l, "hot", results)
			synctest.Wait()
		}
		unblock()
		for range cap(results) {
			res := <-results
			require.NoError(t, res.err)
			require.True(t, res.allowed)
		}
		require.EqualValues(t, 2, dm.gets.Load())
		require.Equal(t, int32(1), timeouts.Load())
		require.False(t, open.Load(), "one shared timeout must not open the breaker")
		require.Equal(t, before+4, testutil.ToFloat64(fallback))
	})
}

func TestOlricRateLimiterRecordsTimeoutAfterLeaderDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, unblockFirst := boundedTestRelease(t)
		defer unblockFirst()
		batch, unblockBatch := boundedTestRelease(t)
		defer unblockBatch()
		dm := &batchTestDMap{get: func(_ context.Context, call int32) error {
			if call == 1 {
				<-first
				return olric.ErrKeyNotFound
			}
			<-batch
			return olric.ErrOperationTimeout
		}}
		var timeouts atomic.Int32
		gate := boundedcall.NewRecovering(8, limiterOperationBudget, func(outcome string) {
			if outcome == "timeout" {
				timeouts.Add(1)
			}
		}, nil)
		l := newTestBatchLimiter(t, dm, gate)
		short, cancelShort := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancelShort()
		long, cancelLong := context.WithTimeout(t.Context(), 750*time.Millisecond)
		defer cancelLong()
		firstResult := make(chan limiterTestDecision, 1)
		shortResults, longResults := make(chan limiterTestDecision, 2), make(chan limiterTestDecision, 2)
		go callTestLimiter(t.Context(), l, "hot", firstResult)
		synctest.Wait()
		for range cap(shortResults) {
			go callTestLimiter(short, l, "hot", shortResults)
			synctest.Wait()
		}
		for range cap(longResults) {
			go callTestLimiter(long, l, "hot", longResults)
			synctest.Wait()
		}
		unblockFirst()
		require.NoError(t, (<-firstResult).err)
		for range cap(shortResults) {
			require.ErrorIs(t, (<-shortResults).err, context.DeadlineExceeded)
		}
		unblockBatch()
		for range cap(longResults) {
			res := <-longResults
			require.NoError(t, res.err)
			require.True(t, res.allowed)
		}
		require.EqualValues(t, 2, dm.gets.Load())
		require.EqualValues(t, 1, timeouts.Load(), "one surviving follower records the batch timeout")
	})
}

func TestOlricRateLimiterCountsLeaderGateTimeoutOnce(t *testing.T) {
	for _, followerExpires := range []bool{false, true} {
		name := "follower receives timeout"
		if followerExpires {
			name = "follower gate also expires"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				first, unblockFirst := boundedTestRelease(t)
				defer unblockFirst()
				batch, unblockBatch := boundedTestRelease(t)
				defer unblockBatch()
				dm := &batchTestDMap{get: func(_ context.Context, call int32) error {
					if call == 1 {
						<-first
						return olric.ErrKeyNotFound
					}
					<-batch
					return olric.ErrOperationTimeout
				}}
				var timeouts atomic.Int32
				gate := boundedcall.NewRecovering(8, limiterOperationBudget, func(outcome string) {
					if outcome == "timeout" {
						timeouts.Add(1)
					}
				}, nil)
				l := newTestBatchLimiter(t, dm, gate)
				firstResult, leader, follower := make(chan limiterTestDecision, 1), make(chan limiterTestDecision, 1), make(chan limiterTestDecision, 1)
				go callTestLimiter(t.Context(), l, "hot", firstResult)
				synctest.Wait()
				go callTestLimiter(t.Context(), l, "hot", leader)
				synctest.Wait()
				time.Sleep(limiterQueueWait / 2)
				go callTestLimiter(t.Context(), l, "hot", follower)
				synctest.Wait()
				unblockFirst()
				require.NoError(t, (<-firstResult).err)
				res := <-leader
				require.NoError(t, res.err)
				require.True(t, res.allowed)
				require.EqualValues(t, 1, timeouts.Load(), "the leader's gate timed out")
				if !followerExpires {
					unblockBatch()
				}
				res = <-follower
				require.NoError(t, res.err)
				require.True(t, res.allowed)
				require.EqualValues(t, 2, dm.gets.Load())
				require.EqualValues(t, 1, timeouts.Load(), "the batch must not record a second timeout")
			})
		})
	}
}

func TestOlricRateLimiterBatchedFollowerWaitsForDecision(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, unblockFirst := boundedTestRelease(t)
		defer unblockFirst()
		batch, unblockBatch := boundedTestRelease(t)
		defer unblockBatch()
		var batchDeadline time.Time
		dm := &batchTestDMap{get: func(ctx context.Context, call int32) error {
			switch call {
			case 1:
				<-first
			case 2:
				batchDeadline, _ = ctx.Deadline()
				<-batch
			}
			return olric.ErrKeyNotFound
		}}
		l := newTestBatchLimiter(t, dm, boundedcall.New(8, limiterOperationBudget, nil))
		start := time.Now()
		results := make(chan limiterTestDecision, 3)
		for range cap(results) {
			go callTestLimiter(t.Context(), l, "hot", results)
			synctest.Wait()
		}
		time.Sleep(limiterQueueWait / 2)
		unblockFirst()
		synctest.Wait()
		require.NoError(t, (<-results).err)
		time.Sleep(limiterQueueWait)
		synctest.Wait()
		require.Empty(t, results, "a batched follower must not fall back at the queue deadline")
		require.Equal(t, start.Add(limiterOperationBudget), batchDeadline)
		unblockBatch()
		for range 2 {
			res := <-results
			require.NoError(t, res.err)
			require.True(t, res.allowed)
		}
		require.EqualValues(t, 2, dm.puts.Load(), "both batches charge the shared bucket")
	})
}

func TestOlricRateLimiterStuckLeaderTakeover(t *testing.T) {
	for _, live := range []bool{true, false} {
		name := "replacement finished"
		if live {
			name = "replacement active"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				first, unblockFirst := boundedTestRelease(t)
				defer unblockFirst()
				second, unblockSecond := boundedTestRelease(t)
				defer unblockSecond()
				dm := &batchTestDMap{get: func(_ context.Context, call int32) error {
					switch call {
					case 1:
						<-first
					case 2:
						if live {
							<-second
						}
					}
					return olric.ErrKeyNotFound
				}}
				l := &olricRateLimiter{locks: dm, dm: dm, rate: 1, burst: 1}
				old, replacement := make(chan limiterTestDecision, 1), make(chan limiterTestDecision, 1)
				earlier, later := make(chan limiterTestDecision, 1), make(chan limiterTestDecision, 1)
				go callTestLimiter(t.Context(), l, "hot", old)
				synctest.Wait()
				time.Sleep(limiterLockLease - limiterQueueWait/2)
				go callTestLimiter(t.Context(), l, "hot", earlier)
				synctest.Wait()
				go callTestLimiter(t.Context(), l, "hot", later)
				synctest.Wait()
				time.Sleep(limiterQueueWait / 2)
				go callTestLimiter(t.Context(), l, "hot", replacement)
				synctest.Wait()
				require.EqualValues(t, 2, dm.gets.Load(), "a new leader starts despite the stuck worker")
				if !live {
					require.NoError(t, (<-replacement).err)
				}
				unblockFirst()
				synctest.Wait()
				require.ErrorIs(t, (<-old).err, context.DeadlineExceeded)
				if live {
					require.EqualValues(t, 2, dm.gets.Load(), "the old waiter must queue behind the replacement leader")
					unblockSecond()
					require.NoError(t, (<-replacement).err)
				}
				a, b := <-earlier, <-later
				require.NoError(t, a.err, "the old waiters must still get a decision")
				require.NoError(t, b.err)
				require.True(t, a.allowed, "the migrated waiters keep arrival order")
				require.False(t, b.allowed)
				require.EqualValues(t, 3, dm.gets.Load())
				require.EqualValues(t, 2, dm.puts.Load(), "the stale leader must not write after its Get returns")
				require.Empty(t, l.queues)
			})
		})
	}
}

func TestOlricRateLimiterShortLeaderDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, unblockFirst := boundedTestRelease(t)
		defer unblockFirst()
		batch, unblockBatch := boundedTestRelease(t)
		defer unblockBatch()
		dm := &batchTestDMap{get: func(ctx context.Context, call int32) error {
			if call == 1 {
				<-first
			} else {
				select {
				case <-batch:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return olric.ErrKeyNotFound
		}}
		l := &olricRateLimiter{locks: dm, dm: dm, burst: 2, rate: 1}
		short, cancelShort := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancelShort()
		long, cancelLong := context.WithTimeout(t.Context(), 750*time.Millisecond)
		defer cancelLong()
		firstResult, leader, follower := make(chan limiterTestDecision, 1), make(chan limiterTestDecision, 1), make(chan limiterTestDecision, 1)
		go callTestLimiter(t.Context(), l, "hot", firstResult)
		synctest.Wait()
		go callTestLimiter(short, l, "hot", leader)
		synctest.Wait()
		go callTestLimiter(long, l, "hot", follower)
		synctest.Wait()
		unblockFirst()
		time.Sleep(200 * time.Millisecond)
		unblockBatch()
		require.NoError(t, (<-firstResult).err)
		require.ErrorIs(t, (<-leader).err, context.DeadlineExceeded)
		res := <-follower
		require.NoError(t, res.err)
		require.True(t, res.allowed)
		require.EqualValues(t, 2, dm.puts.Load(), "the batch must charge the shared bucket")
	})
}

func TestOlricRateLimiterDecisionsPrecedeUnlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, unblockFirst := boundedTestRelease(t)
		defer unblockFirst()
		unlock, unblockUnlock := boundedTestRelease(t)
		defer unblockUnlock()
		dm := &batchTestDMap{
			get: func(_ context.Context, call int32) error {
				if call == 1 {
					<-first
				}
				return olric.ErrKeyNotFound
			},
			unlock: func(call int32) {
				if call == 2 {
					<-unlock
				}
			},
		}
		l := &olricRateLimiter{locks: dm, dm: dm, burst: 2, rate: 1}
		firstResult, leader, follower, next := make(chan limiterTestDecision, 1), make(chan limiterTestDecision, 1), make(chan limiterTestDecision, 1), make(chan limiterTestDecision, 1)
		go callTestLimiter(t.Context(), l, "hot", firstResult)
		synctest.Wait()
		go callTestLimiter(t.Context(), l, "hot", leader)
		synctest.Wait()
		go callTestLimiter(t.Context(), l, "hot", follower)
		synctest.Wait()
		unblockFirst()
		synctest.Wait()
		require.Len(t, follower, 1, "the follower receives its decision while unlock is blocked")
		res := <-follower
		require.NoError(t, res.err)
		require.True(t, res.allowed)
		go callTestLimiter(t.Context(), l, "hot", next)
		synctest.Wait()
		require.EqualValues(t, 2, dm.locks.Load(), "the next batch waits for unlock")
		unblockUnlock()
		for _, result := range []chan limiterTestDecision{firstResult, leader, next} {
			require.NoError(t, (<-result).err)
		}
		require.EqualValues(t, 3, dm.locks.Load())
	})
}

type parkedLimiterContext struct {
	context.Context
	release <-chan struct{}
}

func (c parkedLimiterContext) Done() <-chan struct{} {
	<-c.release
	return c.Context.Done()
}

func TestOlricRateLimiterCancelledPromotionHandsOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, unblockFirst := boundedTestRelease(t)
		defer unblockFirst()
		parked, unpark := boundedTestRelease(t)
		defer unpark()
		dm := &batchTestDMap{get: func(_ context.Context, call int32) error {
			if call == 1 {
				<-first
			}
			return olric.ErrKeyNotFound
		}}
		l := &olricRateLimiter{locks: dm, dm: dm, burst: 1, rate: 1}
		ctxA, cancelA := context.WithCancel(t.Context())
		defer cancelA()
		firstResult, a, b := make(chan limiterTestDecision, 1), make(chan limiterTestDecision, 1), make(chan limiterTestDecision, 1)
		go callTestLimiter(t.Context(), l, "hot", firstResult)
		synctest.Wait()
		go callTestLimiter(parkedLimiterContext{ctxA, parked}, l, "hot", a)
		synctest.Wait()
		time.Sleep(limiterQueueWait / 2)
		go callTestLimiter(t.Context(), l, "hot", b)
		synctest.Wait()
		unblockFirst()
		synctest.Wait()
		require.NoError(t, (<-firstResult).err)
		q := l.queues[":hot"]
		require.NotNil(t, q)
		require.Len(t, q.pending, 2)
		require.Equal(t, limiterPromoted, q.pending[0].state)
		time.Sleep(limiterQueueWait / 2)
		cancelA()
		unpark()
		synctest.Wait()
		require.ErrorIs(t, (<-a).err, context.Canceled)
		require.Len(t, b, 1, "B leads without waiting for its queue timer")
		res := <-b
		require.NoError(t, res.err)
		require.True(t, res.allowed)
		require.EqualValues(t, 2, dm.locks.Load(), "only B runs a batch after the initial leader")
		require.Empty(t, l.queues)
	})
}
