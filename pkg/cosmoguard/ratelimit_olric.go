package cosmoguard

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/vmihailenco/msgpack/v5"
	"github.com/voluzi/olric"

	"github.com/voluzi/cosmoguard/v6/internal/boundedcall"
)

// olricRateLimiter coalesces same-key calls per pod and updates each batch under a distributed lock.
type olricRateLimiter struct {
	dm        olric.DMap
	locks     olric.DMap    // separate DMap for distributed locks — see comment below
	rate      float64       // tokens per second
	burst     float64       // max bucket size
	keyspace  string        // prefix so multiple cosmoguards don't collide
	refillExp time.Duration // bucket TTL, so idle keys fall out of memory
	mu        sync.Mutex
	queues    map[string]*limiterQueue
}

// bucketState is the msgpack value stored for each bucket.
type bucketState struct {
	Tokens float64 `msgpack:"t"`
	Last   int64   `msgpack:"l"` // unix millis at last update
}

// newOlricRateLimiter wires up the limiter against an existing olric
// embedded client. The DMap is acquired up front so we don't pay the
// (cheap, but non-zero) discovery cost on every request.
func newOlricRateLimiter(client *olric.EmbeddedClient, cfg RateLimitConfig, keyspace string) (*olricRateLimiter, error) {
	if client == nil {
		return nil, errors.New("rate limiter: olric client is nil")
	}
	if math.IsNaN(cfg.Rate.PerSecond) || math.IsInf(cfg.Rate.PerSecond, 0) {
		return nil, fmt.Errorf("rate limit: rate must be a finite number (got %v)", cfg.Rate.PerSecond)
	}
	if cfg.Rate.PerSecond <= 0 {
		return nil, errors.New("rate limit: non-positive rate")
	}
	burst := cfg.Burst
	if burst <= 0 {
		burst = int(cfg.Rate.PerSecond)
		if burst < 1 {
			burst = 1
		}
	}

	// DMap name must be stable across pods so all members converge on
	// the same partition map. The keyspace lives inside the key, not
	// the DMap name, so a single DMap holds every rule's buckets — fewer
	// olric internal structures than one DMap per rule.
	dm, err := client.NewDMap(rateLimitDMap)
	if err != nil {
		return nil, fmt.Errorf("rate limiter: dmap: %w", err)
	}

	// A separate DMap keeps Olric lock tokens from colliding with bucket values.
	locks, err := client.NewDMap(rateLimitLocksDMap)
	if err != nil {
		return nil, fmt.Errorf("rate limiter: locks dmap: %w", err)
	}

	// Mirror the upstream-Redis refillExp cap: 24h ceiling guards against
	// an operator who configures burst:1e9 rate:0.001 ("trickle one a day")
	// from blowing past int64 when the multiplication overflows.
	refill := 2*float64(time.Second)*float64(burst)/cfg.Rate.PerSecond + float64(time.Minute)
	if refill > float64(24*time.Hour) || math.IsInf(refill, 0) {
		refill = float64(24 * time.Hour)
	}

	return &olricRateLimiter{
		dm:        dm,
		locks:     locks,
		rate:      cfg.Rate.PerSecond,
		burst:     float64(burst),
		keyspace:  keyspace,
		refillExp: time.Duration(refill),
	}, nil
}

func (l *olricRateLimiter) lockBucket(ctx context.Context, fullKey string) (olric.LockContext, error) {
	lock, err := l.locks.LockWithTimeout(ctx, fullKey, limiterLockLease, limiterLockWait)
	if errors.Is(err, olric.ErrLockNotAcquired) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return nil, errLimiterLockContention
	}
	return lock, err
}

func (l *olricRateLimiter) decide(ctx context.Context, fullKey string, n int) (int, time.Duration, error) {
	nowMs := time.Now().UnixMilli()

	var st bucketState
	resp, err := l.dm.Get(ctx, fullKey)
	switch {
	case err == nil:
		blob, berr := resp.Byte()
		if berr != nil {
			return 0, 0, fmt.Errorf("rate limiter: decode response: %w", berr)
		}
		if uerr := msgpack.Unmarshal(blob, &st); uerr != nil {
			st = bucketState{}
		}
	case errors.Is(err, olric.ErrKeyNotFound):
	default:
		return 0, 0, fmt.Errorf("rate limiter: get: %w", err)
	}

	st, granted, retry := l.take(st, nowMs, n)
	blob, err := msgpack.Marshal(&st)
	if err != nil {
		return 0, 0, fmt.Errorf("rate limiter: encode: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	if err := l.dm.Put(ctx, fullKey, blob, olric.EX(l.refillExp)); err != nil {
		return 0, 0, fmt.Errorf("rate limiter: put: %w", err)
	}
	return granted, retry, nil
}

func (l *olricRateLimiter) take(st bucketState, nowMs int64, n int) (bucketState, int, time.Duration) {
	if st.Last == 0 {
		st.Tokens = l.burst
		st.Last = nowMs
	}

	// Ignore negative elapsed time from clock skew between pods.
	elapsed := float64(nowMs-st.Last) / 1000.0
	if elapsed > 0 {
		st.Tokens = math.Min(l.burst, st.Tokens+elapsed*l.rate)
	}

	granted := 0
	if st.Tokens >= 1 {
		granted = int(min(float64(n), math.Floor(st.Tokens)))
		st.Tokens -= float64(granted)
	}
	var retryAfter time.Duration
	if granted < n {
		retryAfter = time.Duration(math.Ceil((1-st.Tokens)/l.rate*1000)) * time.Millisecond
	}
	st.Last = nowMs
	return st, granted, retryAfter
}

// Close is a no-op: the olric client is owned by the surrounding
// clusterRuntime, not by the limiter. Closing it here would yank the
// daemon out from under the cache + observability replication too.
func (l *olricRateLimiter) Close() error { return nil }

const limiterOperationBudget = time.Second
const limiterOperationCapacity = 2048

func newLimiterOperations() *boundedcall.Gate {
	return boundedcall.NewRecovering(limiterOperationCapacity, limiterOperationBudget, func(outcome string) {
		recordBackendOperationFailure("limiter", outcome)
	}, func(unavailable bool) { recordBackendUnavailable("limiter", unavailable) })
}

type boundedRateLimiter struct {
	RateLimiter
	local         RateLimiter
	operationGate *boundedcall.Gate
	ownsGate      bool
}

func (l *boundedRateLimiter) Allow(ctx context.Context, key string) (bool, time.Duration, error) {
	if err := ctx.Err(); err != nil {
		return false, 0, err
	}
	type decision struct {
		allowed bool
		retry   time.Duration
	}
	res, err := boundedcall.Do(ctx, l.operationGate, func(opCtx context.Context) (decision, error) {
		allowed, retry, err := l.RateLimiter.Allow(opCtx, key)
		return decision{allowed, retry}, limiterOperationError(err)
	})
	if ctx.Err() != nil {
		return false, 0, ctx.Err()
	}
	if err == nil {
		return res.allowed, res.retry, nil
	}
	reason := "backend_error"
	if errors.Is(err, errLimiterLockContention) {
		reason = "lock_contention"
	} else if errors.Is(err, boundedcall.ErrUnavailable) {
		reason = "backend_unavailable"
	} else if errors.Is(err, boundedcall.ErrTimeout) {
		reason = "timeout"
	} else if errors.Is(err, boundedcall.ErrRejected) {
		reason = "capacity"
	}
	return localLimiterDecision(ctx, l.local, key, reason, err)
}

func newRuleRateLimiter(cfg RateLimitConfig, cacheCfg *CacheGlobalConfig, client *olric.EmbeddedClient, keyspace string, gates ...*boundedcall.Gate) (RateLimiter, error) {
	limiter, err := NewRateLimiter(cfg, client, keyspace)
	if err != nil {
		return nil, err
	}
	local := cfg.local
	if local == nil {
		local, err = NewRateLimiter(cfg, nil, keyspace)
		if err != nil {
			_ = limiter.Close()
			return nil, err
		}
	}
	var gate *boundedcall.Gate
	ownsGate := false
	if client != nil && cacheCfg != nil && cacheCfg.Cluster != nil {
		if len(gates) > 0 {
			gate = gates[0]
		}
		if gate == nil {
			gate = newLimiterOperations()
			ownsGate = true
		}
	}
	return &boundedRateLimiter{RateLimiter: limiter, local: local, operationGate: gate, ownsGate: ownsGate}, nil
}

func localLimiterDecision(ctx context.Context, local RateLimiter, key, reason string, backendErr error) (bool, time.Duration, error) {
	allowed, retry, err := local.Allow(ctx, key)
	outcome := "denied"
	if allowed {
		outcome = "allowed"
	}
	limiterFallbackCounter.WithLabelValues(reason, outcome).Inc()
	slog.Debug("rate limiter local fallback", "reason", reason, "allowed", allowed, "error", backendErr)
	return allowed, retry, err
}

func (l *boundedRateLimiter) Close() error {
	if l.ownsGate {
		l.operationGate.Close()
	}
	return errors.Join(l.RateLimiter.Close(), l.local.Close())
}

func limiterOperationError(err error) error {
	switch {
	case errors.Is(err, olric.ErrOperationTimeout), errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("%w: %w", boundedcall.ErrTimeout, err)
	case errors.Is(err, errLimiterLockContention), errors.Is(err, olric.ErrKeyTooLarge), errors.Is(err, olric.ErrEntryTooLarge):
		return boundedcall.HealthyError(err)
	default:
		return err
	}
}
