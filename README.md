# CosmoGuard

[![Test](https://github.com/voluzi/cosmoguard/actions/workflows/test.yml/badge.svg)](https://github.com/voluzi/cosmoguard/actions/workflows/test.yml)
[![GoReleaser](https://github.com/voluzi/cosmoguard/actions/workflows/goreleaser.yml/badge.svg)](https://github.com/voluzi/cosmoguard/actions/workflows/goreleaser.yml)
[![Docker Builds](https://github.com/voluzi/cosmoguard/actions/workflows/docker.yml/badge.svg)](https://github.com/voluzi/cosmoguard/actions/workflows/docker.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](https://github.com/voluzi/cosmoguard/blob/main/LICENSE.md)

CosmoGuard is a security-focused proxy + cache + auth gateway in front of
Cosmos-SDK nodes. It gates access at the API-endpoint level (not just by
port), caches deterministic responses, throttles abusive traffic, fans
out to multiple upstream nodes with active healthchecks, and authenticates
clients via API keys / JWT / external validators.

The v6 module path is `github.com/voluzi/cosmoguard/v6`. See the
[v6 upgrade notes](docs/upgrade-v6.md) for Go API changes, bounded L2 behavior
and rolling replacement/rollback requirements. The configuration schema retains
v5 compatibility; v3 configurations can use `cosmoguard migrate-config`.

## Highlights

- **Endpoint-level access control** across every Cosmos surface:
  Tendermint RPC (HTTP + JSON-RPC + WebSocket), Cosmos LCD/REST, gRPC
  (Query), and EVM RPC + WS.
- **Expressive rule schema** (v4): combine `all`/`any`/`none` predicates
  over method, path, query, headers, source IP/CIDR. Globs supported on
  every value.
- **Response caching** with per-rule namespacing, content-type
  preservation, configurable header allowlists. Backed by an embedded
  olric distributed cache with an in-process L1 — single binary,
  no external dependency, shared automatically across replicas when
  cluster mode is on. L2 waits are bounded at 100ms in every deployment mode and fall
  back upstream on timeout or saturation; 128 slots bound outstanding
  L2 calls and a shared byte gate bounds controlled copies. Response slabs share
  one replica-inclusive node cap, with a separate security pool. All protocols,
  including EVM, share one global L1 LRU and the full response L2 budget;
  pressure eviction can reclaim at most 32 fragment-local victims per write,
  while fragmentation or an empty incoming fragment can still cause rejection.
  Responses still populate L1 during L2 timeout or rejection, and HTTP misses
  retain coalescing; L1 hits bypass L2.
- **Rate limiting** with `per-ip`, `global`, and (post-auth) `per-
  identity` scopes. Buckets are sharded across replicas through the
  same olric runtime in cluster mode, so configured rates stay correct
  under HPA without an external store. The 1s clustered caller budget includes
  up to 500ms in the queue, with 2,048 outstanding slots per runtime. Each batch
  has an operation budget of at most 1s. Timeout, saturation, lock contention,
  or backend errors use one bounded local limiter per rule with the same rate, burst, and scope.
  When shared and local decisions coexist, the aggregate rate can reach the
  shared rate plus one local rate per replica, or (N + 1) times the configured
  rate, plus local bursts around transitions. The embedded limiter uses the
  same per-key queue and batch limits and local fallback without adding an
  admission pool.
  `rateLimit.failureMode` is deprecated and ignored; the per-replica limiter
  decides on backend failure. The key remains accepted and validated in v6.
  See [cluster behavior](CONFIG.md#cluster-mode) for limits and metrics.
- **Authentication**: api-key, JWT (HMAC + RSA/ECDSA/Ed25519), RFC 7662
  token introspection, and an external-validator method for
  developer-portal style credential checks. Credential headers are
  always stripped before forwarding upstream. Clustered JWT replay checks
  use 512 slots and separate 100ms admission and Put budgets; store failures retain the
  verified-identity fail-open policy and warning.
- **CORS** owned by cosmoguard, not the upstream — preflight handled
  directly; upstream's CORS headers are stripped and replaced.
- **Multi-upstream nodes** with active healthchecks, weighted round-
  robin, and per-upstream circuit breakers. `/readyz` reflects pool
  health.
- **Hardened defaults**: HTTP timeouts, request body caps, JSON-RPC
  batch size caps, WS origin allowlist, atomic-fail-safe config reload,
  no `glob.MustCompile` panics.
- **Production polish**: graceful shutdown on SIGTERM, `cosmoguard
  validate` for CI gates, `cosmoguard migrate-config` for v3→v4 rewrites,
  `/healthz` / `/readyz` / `/info` / `/metrics` for k8s probes and
  Prometheus.
- **Hot-reload** of config rules without dropping in-flight requests;
  WebSocket subscriptions the new rules deny are revoked.
- **Live observability dashboard**: a read-only UI with per-protocol
  traffic, cache hit rates, rule/identity views, recent denials,
  unmatched endpoints, a live request feed, and a WebSocket
  connection/subscription panel. In cluster mode it fans out across
  peers for a single cluster-wide view. OpenTelemetry tracing and
  Prometheus metrics round out the surface.

The enabled metrics/ops listener starts during construction: `/healthz` answers
while Olric bootstraps, and `/readyz` remains unavailable until the proxy
listeners serve and their upstream pools are healthy. Discovery and daemon start
have a 45s default budget. A joiner keeps waiting for routing while its cluster
has quorum and the coordinator answers authenticated PINGs; 45s without that
evidence aborts startup. Total bootstrap waiting is capped at ten minutes from
each runtime constructor's start. SIGTERM cancels startup and shuts down the daemon, so
it can announce its leave. Tiered writes fill L1 before L2 and retain that entry
on every L2 failure. The deprecated rate-limit key is ignored
in every deployment mode.

Go embedders can cancel construction with `NewContext` or `NewFromFileContext`.
`New` and `NewFromFile` now start the enabled metrics/ops listener; call `Shutdown`
even when you have not called `Run`.

## Installation

### Install script (Linux / macOS)

The quickest way to grab the latest release binary. The trailing `!`
tells the installer (jpillora/installer) to move the binary into your
`PATH` rather than just dropping it in the current directory:

```bash
curl -s https://get.voluzi.com/cosmoguard! | bash
```

### Prerequisites
- Go 1.27.4+ (for building from source).

### Docker

```bash
docker run -it --name cosmoguard \
  -v /path/to/cosmoguard.yaml:/etc/cosmoguard/cosmoguard.yaml \
  ghcr.io/voluzi/cosmoguard \
  --config /etc/cosmoguard/cosmoguard.yaml
```

Image tags: `X.Y.Z` for each release, `latest` for the newest stable
release, and `edge` for the current `main` branch (unreleased, may break).

### Helm (k8s)

Each release publishes the chart as `oci://ghcr.io/voluzi/helm/cosmoguard`,
versioned with cosmoguard itself (chart X.Y.Z deploys image X.Y.Z):

```bash
kubectl create secret generic cosmoguard-cluster-key \
  --from-literal=encryptionKey="$(head -c32 /dev/urandom | base64)"

helm upgrade --install cosmoguard oci://ghcr.io/voluzi/helm/cosmoguard \
  --set config.nodes[0].host=cosmos-node.default.svc \
  --set cluster.existingEncryptionKeySecret=cosmoguard-cluster-key
```

Create the shared key Secret once; do not regenerate it on each deploy. The
Secret and Helm release must use the same namespace (both commands above use
`default`).

Installing from a checkout (`./helm/cosmoguard`) deploys the floating
`latest` image, because the chart's version fields are only stamped at
release. Pin the image for anything but local testing, e.g.
`--set image.tag=4.0.3` (no `v` prefix).

See `helm/cosmoguard/README.md` for cluster-mode + HPA setup.

### Build from source

```bash
git clone https://github.com/voluzi/cosmoguard.git
cd cosmoguard
make install
```

## Quick start

Minimal config — allow `/status` on Tendermint RPC and cache for 10s:

```yaml
nodes:
  - host: 127.0.0.1
    rpcPort: 26657
    lcdPort: 1317
    grpcPort: 9090

cache:
  ttl: 10s

rpc:
  rules:
    - action: allow
      match:
        path: /status
        methods: [GET]
      cache:
        enable: true

  jsonrpc:
    rules:
      - action: allow
        methods: [status]
        cache:
          enable: true
```

A fuller example with multi-upstream, auth, CORS, and rate limiting is
in [`example.config.yml`](./example.config.yml).

See [CONFIG.md](./CONFIG.md) for the complete reference.

## Validate + run

```sh
# Pre-deploy / CI check: parse + compile the config without binding ports.
cosmoguard validate --config /etc/cosmoguard/cosmoguard.yaml

# Rewrite a v3 config in v4 form (the original is backed up to .v3.bak).
cosmoguard migrate-config --config /etc/cosmoguard/cosmoguard.yaml

# Run cosmoguard.
cosmoguard --config /etc/cosmoguard/cosmoguard.yaml
```

## Compatibility

CosmoGuard is designed as a drop-in stand-in for a direct Cosmos node
connection. Any request that worked against a bare Tendermint/Cosmos/
EVM node returns a byte-identical response through cosmoguard when
allowed. There are six intentional v4 behavioral changes to review
before upgrading (default-deny on WS cross-origin, cosmoguard-owned
CORS, content-type fidelity on cache hits, Prometheus label cleanup,
no force-allowed gRPC reflection, and mandatory positive rates in
configured rate-limit blocks).

A compatibility test suite recordable via `scripts/record-golden.sh`
captures live-node responses and replays them through cosmoguard,
asserting byte-identical relay.

### Checking a live node

`cmd/cosmoguard-compat` calls the read endpoints it can find on a node,
both directly and through cosmoguard, and reports where the answers
differ. It finds the endpoints itself: gRPC query methods through server
reflection (only `*.Query` / `*.QueryService` services and the SDK's
known read-only services are called; others are listed as skipped), the LCD routes
annotated on them, every read-only CometBFT RPC
method (URI and JSON-RPC forms, plus a batch), a fixed set of read-only
EVM JSON-RPC methods, and the NewBlock / newHeads WebSocket subscriptions.
Queries that take a height are pinned to one, so their answers compare
byte for byte; answers about the latest state or the answering node
(status, latest block, node info, gas price and the like) are compared by
JSON shape only, and a WebSocket event is compared as a JSON value for the
same block. Each cosmoguard answer is fetched twice so cached answers are
checked too. The status, body and Content-Type are compared; other
response headers are not. A few `cross-height` probes also ask for the
same query at two heights, so a cache that ignores the requested height
is caught.

The node side must be a raw node, not one already behind cosmoguard; a
chain's public endpoints usually are, and comparing against them tests
cosmoguard against itself. By default the tool expects the node on
localhost at the standard ports, so with a Cosmopilot node forward them
first:

```sh
kubectl port-forward svc/<chainnode> 1317 26657 9090   # add 8545 8546 for an EVM chain
make compat
```

`make compat` builds cosmoguard, starts it in front of the node, compares
and stops it. A chain without EVM leaves ports 8545 and 8546 closed; its
EVM checks are reported as skipped. `--node-lcd`, `--node-rpc`,
`--node-grpc` (`http://` for plaintext, `https://` for TLS), `--node-evm`
and `--node-evm-ws` override each default, and an EVM URL given this way
must be reachable. To check a cosmoguard you already run:

```sh
go run ./cmd/cosmoguard-compat \
  --guard-lcd http://cosmoguard:11317 --guard-rpc http://cosmoguard:16657 \
  --guard-grpc http://cosmoguard:19090 --report compat.json
```

Use repeatable `--exclude-method` flags to omit reflected gRPC methods:

```sh
make compat COMPAT_ARGS="--exclude-method '/eth.evm.v1.Query/TraceCall' --exclude-method '/example.v1.Query/Unsafe*'"
```

Patterns are exact fully qualified paths or prefixes with one trailing `*`;
the leading slash is optional. Invalid patterns fail before contacting the
node. An exclusion also skips the method's annotated LCD routes and its
cross-height probes (including ABCI), before any comparison request is built.
Progress and the JSON report retain the matched pattern as a `skipped` reason;
unmatched user-supplied patterns produce warnings. Exclusions do not cover unrelated parameter
discovery requests or ordinary CometBFT/EVM JSON-RPC methods.

`/eth.evm.v1.Query/Trace*` is excluded by default: an empty `TraceCall`
request can panic Nibiru 2.9.0 during decoding. This precaution does not imply
that every trace method is affected. `--allow-unsafe-methods` disables this
built-in exclusion and may crash the node under test; explicit
`--exclude-method` flags still apply.

Each endpoint is reported as `identical`, `differs` (cosmoguard answered
differently), `denied` (cosmoguard refused a request the node answered),
`failed` (the node itself did not answer), `unstable` or `skipped` (a path
parameter has no live value; `--param name=value` supplies chain-specific
ones). An endpoint is `unstable` when the node disagrees with itself
between two calls, or answers at a different height despite the pin. A
node behind a load balancer can do both, so a differing endpoint is
compared again, up to three rounds, and only reported as `differs` when no
round matched. Rounds and height retries are `--round-delay` apart (3s
with `make compat`, whose cosmoguard caches for 2s), so each reaches the
node rather than cosmoguard's cache; set it above your cache TTL when
checking a running deployment.

The run exits 1 when any endpoint differs, when nothing could be compared,
or, with `make compat` (whose config allows everything), when any request
was denied. With `make compat` the cosmoguard log is kept after a failing
run and its path is printed.

The tool needs network access and is not part of `make test`.

## License

Unless a file notes otherwise, it falls under the
[MIT License](./LICENSE.md).
