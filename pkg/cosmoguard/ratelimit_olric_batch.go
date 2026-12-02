package cosmoguard

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/voluzi/olric"

	"github.com/voluzi/cosmoguard/v6/internal/boundedcall"
)

const (
	limiterLockLease   = 2 * time.Second
	limiterLockWait    = 250 * time.Millisecond
	limiterQueueWait   = 2 * limiterLockWait
	limiterBatchBudget = limiterOperationBudget
)

var errLimiterLockContention = errors.New("rate limiter: bucket lock not acquired")
var errLimiterBatchInterrupted = errors.New("rate limiter: batch interrupted")

type limiterSignal struct {
	lead    bool
	allowed bool
	retry   time.Duration
	err     error
}

type limiterWaiterState uint8

const (
	limiterQueued limiterWaiterState = iota
	limiterPromoted
	limiterBatched
)

type limiterWaiter struct {
	ch       chan limiterSignal
	deadline time.Time
	queue    *limiterQueue
	state    limiterWaiterState
	claim    *boundedcall.OutcomeClaim
}

type limiterQueue struct {
	started time.Time // zero during handoff
	pending []*limiterWaiter
}

func (l *olricRateLimiter) Allow(ctx context.Context, key string) (bool, time.Duration, error) {
	if err := ctx.Err(); err != nil {
		return false, 0, err
	}
	deadline, _ := ctx.Deadline()
	fullKey := l.keyspace + ":" + key
	l.mu.Lock()
	q := l.queues[fullKey]
	now := time.Now()
	if q == nil || (!q.started.IsZero() && now.Sub(q.started) >= limiterLockLease) {
		if l.queues == nil {
			l.queues = make(map[string]*limiterQueue)
		}
		q = &limiterQueue{started: now}
		l.queues[fullKey] = q
		l.mu.Unlock()
		return l.lead(ctx, fullKey, q, nil)
	}
	w := &limiterWaiter{ch: make(chan limiterSignal, 1), deadline: deadline, queue: q, claim: boundedcall.OutcomeClaimFromContext(ctx)}
	q.pending = append(q.pending, w)
	l.mu.Unlock()

	timer := time.NewTimer(limiterQueueWait)
	defer timer.Stop()
	timeout := timer.C
	for {
		select {
		case signal := <-w.ch:
			if signal.lead {
				return l.lead(ctx, fullKey, nil, w)
			}
			if err := ctx.Err(); err != nil {
				return false, 0, err
			}
			return signal.allowed, signal.retry, signal.err
		case <-ctx.Done():
			l.mu.Lock()
			l.abandonLocked(fullKey, w)
			l.mu.Unlock()
			return false, 0, ctx.Err()
		case <-timeout:
			l.mu.Lock()
			queued := w.state == limiterQueued
			if queued {
				w.queue.remove(w)
			}
			l.mu.Unlock()
			if queued {
				if err := ctx.Err(); err != nil {
					return false, 0, err
				}
				return false, 0, boundedcall.ErrTimeout
			}
			timeout = nil
		}
	}
}

func (l *olricRateLimiter) lead(ctx context.Context, fullKey string, q *limiterQueue, w *limiterWaiter) (bool, time.Duration, error) {
	var followers []*limiterWaiter
	if w != nil {
		l.mu.Lock()
		if err := ctx.Err(); err != nil {
			l.abandonLocked(fullKey, w)
			l.mu.Unlock()
			return false, 0, err
		}
		q = w.queue
		q.started = time.Now()
		w.state = limiterBatched
		claim := w.claim
		followers = slices.DeleteFunc(q.pending[1:], func(next *limiterWaiter) bool {
			next.state = limiterBatched
			if next.claim == nil {
				return false
			}
			if claim == nil {
				claim = &boundedcall.OutcomeClaim{}
			}
			return !next.claim.Join(claim)
		})
		q.pending = nil
		l.mu.Unlock()
	}

	defer func() {
		l.mu.Lock()
		l.finishBatchLocked(fullKey, q)
		l.mu.Unlock()
	}()

	// A caller can cancel its wait without cancelling the shared transaction.
	deadline := time.Now().Add(limiterBatchBudget)
	if latest, ok := ctx.Deadline(); ok {
		for _, follower := range followers {
			if follower.deadline.IsZero() {
				latest = deadline
				break
			}
			if follower.deadline.After(latest) {
				latest = follower.deadline
			}
		}
		if latest.Before(deadline) {
			deadline = latest
		}
	}
	bctx, cancel := context.WithDeadline(context.WithoutCancel(ctx), deadline)
	defer cancel()

	var lock olric.LockContext
	var granted int
	var retry time.Duration
	err := errLimiterBatchInterrupted
	defer func() {
		for i, follower := range followers {
			follower.ch <- limiterDecision(i+1, granted, retry, err)
		}
		if lock != nil {
			uctx, cancel := context.WithTimeout(context.WithoutCancel(bctx), 500*time.Millisecond)
			defer cancel()
			_ = lock.Unlock(uctx)
		}
	}()
	lock, lockErr := l.lockBucket(bctx, fullKey)
	if lockErr != nil {
		err = lockErr
	} else {
		granted, retry, err = l.decide(bctx, fullKey, 1+len(followers))
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return false, 0, ctxErr
	}
	res := limiterDecision(0, granted, retry, err)
	return res.allowed, res.retry, res.err
}

func limiterDecision(i, granted int, retry time.Duration, err error) limiterSignal {
	if err != nil {
		return limiterSignal{err: err}
	}
	if i < granted {
		return limiterSignal{allowed: true}
	}
	return limiterSignal{retry: retry}
}

func (q *limiterQueue) remove(w *limiterWaiter) {
	i := slices.Index(q.pending, w)
	q.pending = slices.Delete(q.pending, i, i+1)
}

func (l *olricRateLimiter) abandonLocked(fullKey string, w *limiterWaiter) {
	if w.state == limiterBatched {
		return
	}
	w.queue.remove(w)
	if w.state == limiterPromoted {
		l.finishBatchLocked(fullKey, w.queue)
	}
}

func (l *olricRateLimiter) finishBatchLocked(fullKey string, q *limiterQueue) {
	if current := l.queues[fullKey]; current != q {
		if len(q.pending) == 0 {
			return
		}
		if current != nil {
			for _, w := range q.pending {
				w.queue = current
			}
			current.pending = append(current.pending, q.pending...)
			q.pending = nil
			return
		}
		l.queues[fullKey] = q
	}
	if len(q.pending) == 0 {
		delete(l.queues, fullKey)
		return
	}
	q.started = time.Time{}
	next := q.pending[0]
	next.state = limiterPromoted
	next.ch <- limiterSignal{lead: true}
}
