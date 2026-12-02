package cosmoguard

import (
	"net/http"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	jsonRPCMetricMethodOther = "other"
	httpMetricMethodOther    = "OTHER"
)

func jsonRPCMetricMethod(method string, rule *JsonRpcRule) string {
	if rule == nil {
		return jsonRPCMetricMethodOther
	}
	for _, configured := range rule.Methods {
		if configured == method {
			return configured
		}
	}
	for i, methodGlob := range rule.MethodGlobs {
		if methodGlob.Match(method) && i < len(rule.Methods) {
			return rule.Methods[i]
		}
	}
	return jsonRPCMetricMethodOther
}

func httpMetricMethod(method string) string {
	switch method {
	case http.MethodConnect,
		http.MethodDelete,
		http.MethodGet,
		http.MethodHead,
		http.MethodOptions,
		http.MethodPatch,
		http.MethodPost,
		http.MethodPut,
		http.MethodTrace:
		return method
	default:
		return httpMetricMethodOther
	}
}

// responseTimeBuckets is the shared histogram bucket spec for every
// per-request response-time histogram (HTTP / JSON-RPC single & batch
// / WS). Extends the legacy Prometheus default low end down to 100µs
// so cache hits don't all collapse to "<=0.005" — the previous floor
// at 5ms made p50 read as "5ms" for cached endpoints whose real value
// is 0.3-2ms (Redis hits) or sub-100µs (in-memory hits). Keeps the
// upper end out to 10s for slow upstreams.
var responseTimeBuckets = []float64{
	0.0001, 0.00025, 0.0005, 0.001, 0.0025,
	0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10,
}

// upstreamHealthyGauge exposes a per-upstream 0/1 gauge so operators can
// see pool state from /metrics even when traffic is idle. Without this
// the only signal that an upstream is healthy is the per-request
// histogram's `upstream` label — useless when nothing is currently
// flowing. Labels:
//   - pool: the proxy this upstream belongs to ("lcd", "rpc", "grpc",
//     "evm_rpc", "evm_rpc_ws"). Bounded, comes from the proxy
//     constructor.
//   - upstream: the node's configured name. Bounded, comes from
//     NodeConfig.
//
// Value semantics: 1 when the active healthcheck's last verdict was
// healthy (or when no healthcheck is configured — the optimistic
// default). 0 when the healthcheck has flipped the upstream out of the
// picker after UnhealthyAfter consecutive failures. Circuit-breaker
// state is NOT folded in — operators wanting that signal can use a
// separate metric in a future slice.
var upstreamHealthyGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "cosmoguard_upstream_healthy",
	Help: "1 when the upstream is in the pool's healthy set, 0 otherwise. Pool + upstream identify the node.",
}, []string{"pool", "upstream"})

// cacheEvictionsCounter counts entries dropped from an in-process (L1)
// response cache because it hit its byte/item budget (issue #15) — NOT
// ordinary TTL expiry. A rising rate is the operator's signal that the L1
// budget is undersized for the workload (raise cache.memory.maxBytes or the
// pod's memory limit). Labelled by `cache` (the proxy name).
var cacheEvictionsCounter = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "cosmoguard_cache_evictions_total",
	Help: "Entries evicted from an in-process response cache because it hit its byte/item budget (excludes TTL expiry), by cache.",
}, []string{"cache"})

// upstreamRequestsCounter counts requests cosmoguard actually forwarded to an
// upstream — i.e. the real network fetch, NOT the client request. A cache hit
// and a coalesced single-flight waiter never reach the upstream, so they are
// NOT counted here. That makes this the counterpart to the per-request
// histogram's cache="miss" count: the difference
//
//	rpc_request_duration_seconds_count{cache="miss",rule_id=R,upstream=U}
//	  − cosmoguard_upstream_requests_total{rule_id=R,upstream=U}
//
// is the number of misses that single-flight collapsed onto a shared fetch
// (exact when stale-while-revalidate is off; background refreshes also count
// here since they are genuine upstream calls). Labels:
//   - pool: the proxy/service ("lcd", "rpc", "grpc", "evm_rpc", …). Bounded.
//   - upstream: the node the request was dispatched to. Bounded.
//   - rule_id: the matched rule's tag ("default" when none). Bounded.
//
// Scope note: covers the HTTP transport family (LCD / RPC / JSON-RPC-over-HTTP,
// which all fetch through the HTTP upstream pool) and gRPC. WebSocket upstream
// calls are not yet counted (tracked separately).
var upstreamRequestsCounter = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "cosmoguard_upstream_requests_total",
	Help: "Upstream fetches cosmoguard performed, by pool, upstream, and rule. Excludes cache hits and coalesced single-flight waiters; internal HTTP retries within one request collapse to a single logical fetch (so misses − this = coalesced-away calls).",
}, []string{"pool", "upstream", "rule_id"})

var backendOperationFailuresCounter = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "cosmoguard_backend_operation_failures_total",
	Help: "Request-path backend operations abandoned on timeout, rejected at capacity, or skipped during an outage.",
}, []string{"backend", "outcome"})

var backendUnavailableGates = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Name: "cosmoguard_backend_unavailable_gates",
	Help: "Backend gates suppressing calls during an outage, including recovery probes.",
}, []string{"backend"})

func recordBackendUnavailable(backend string, unavailable bool) {
	delta := -1.0
	if unavailable {
		delta = 1
	}
	backendUnavailableGates.WithLabelValues(backend).Add(delta)
}

func recordBackendOperationFailure(backend, outcome string) {
	backendOperationFailuresCounter.WithLabelValues(backend, outcome).Inc()
}

var limiterFallbackCounter = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "cosmoguard_rate_limit_local_fallback_total",
	Help: "Per-replica rate limiter decisions when the primary limiter does not return a decision, including lock contention.",
}, []string{"reason", "outcome"})

var configReloadsCounter = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "cosmoguard_config_reloads_total",
	Help: "Config reload attempts by outcome: applied, restart_required, or invalid (read, parse, or validation failure).",
}, []string{"outcome"})

// registerSharedMetricsOnce guards the process-wide registration so
// multiple cosmoguards in one process (the test harness builds several)
// don't panic on duplicate Register.
var registerSharedMetricsOnce sync.Once

// registerSharedMetrics is idempotent — safe to call from every pool
// constructor. The gauge itself is package-global so all pools push to
// the same metric, with `pool` distinguishing them.
func registerSharedMetrics() {
	registerSharedMetricsOnce.Do(func() {
		// Register (not MustRegister) so a re-registration from another
		// cosmoguard instance is a no-op rather than a panic.
		_ = prometheus.Register(upstreamHealthyGauge)
		_ = prometheus.Register(cacheEvictionsCounter)
		_ = prometheus.Register(upstreamRequestsCounter)
		_ = prometheus.Register(configReloadsCounter)
		_ = prometheus.Register(backendOperationFailuresCounter)
		_ = prometheus.Register(backendUnavailableGates)
		_ = prometheus.Register(limiterFallbackCounter)
		_ = prometheus.Register(l2Metrics)
		_ = prometheus.Register(l2StorageRejections)
		_ = prometheus.Register(l2StoragePressureEvictions)
		_ = prometheus.Register(l2ImportDrops)
		_ = prometheus.Register(l2WriteSkips)
		for _, reason := range []string{"timeout", "capacity", "backend_error", "backend_unavailable", "lock_contention"} {
			for _, outcome := range []string{"allowed", "denied"} {
				limiterFallbackCounter.WithLabelValues(reason, outcome)
			}
		}
		for _, backend := range []string{"l2", "limiter", "replay"} {
			backendUnavailableGates.WithLabelValues(backend)
			for _, outcome := range []string{"timeout", "rejected", "unavailable"} {
				if backend == "replay" && outcome != "timeout" {
					continue
				}
				backendOperationFailuresCounter.WithLabelValues(backend, outcome)
			}
		}
		// A zero baseline lets rate/increase observe the first reload outcome.
		for _, outcome := range []string{"applied", "restart_required", "invalid"} {
			configReloadsCounter.WithLabelValues(outcome)
		}
	})
}

// recordUpstreamRequest bumps the upstream-request counter for one real fetch.
// No-op when no upstream was selected (empty upstream), so failed selections
// don't create a meaningless unlabelled series.
func recordUpstreamRequest(pool, upstream, ruleID string) {
	if upstream == "" {
		return
	}
	if ruleID == "" {
		ruleID = "default"
	}
	upstreamRequestsCounter.WithLabelValues(pool, upstream, ruleID).Inc()
}

// recordCacheEviction bumps the eviction counter for the named cache. Wired
// into the L1 cache via cache.OnEvict in newResponseCache.
func recordCacheEviction(name string) {
	cacheEvictionsCounter.WithLabelValues(name).Inc()
}

// setUpstreamHealthy is a small wrapper so the call site reads cleanly
// at the probe-result update points in each pool.
func setUpstreamHealthy(pool, upstream string, healthy bool) {
	if pool == "" || upstream == "" {
		return
	}
	v := 0.0
	if healthy {
		v = 1
	}
	upstreamHealthyGauge.WithLabelValues(pool, upstream).Set(v)
}

// deleteUpstreamHealthy removes the gauge series for an upstream that
// no longer exists in the pool. Called from RemoveUpstream so an
// auto-scaled-down pod doesn't permanently haunt /metrics as an
// unhealthy upstream — without this, Prometheus would keep scraping
// the stale label set forever (the gauge value of 0 is correct, but
// the time series itself shouldn't exist anymore once the upstream
// is gone). Idempotent and no-op for empty labels.
func deleteUpstreamHealthy(pool, upstream string) {
	if pool == "" || upstream == "" {
		return
	}
	upstreamHealthyGauge.DeleteLabelValues(pool, upstream)
}
