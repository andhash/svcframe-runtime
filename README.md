# SvcFrame Runtime

[Русский](docs/ru.md) · [HTTP services](docs/http.md) · [Outbound requests](docs/egress.md) · [Local control API](docs/control.md) · [Telemetry](docs/telemetry.md)

SvcFrame Runtime adds liveness and readiness probes, bearer-token access rules
and graceful shutdown to a Go `net/http` service. Its optional `egress` package
runs outbound requests with a shared deadline, bounded retries, optional
hedging, adaptive concurrency, bounded queues, HTTP circuit breaking and failover between
**local source IPs**.

Both packages use only the Go standard library. You can use either one on its
own. No management agent is required. [Prometheus and OpenTelemetry](docs/telemetry.md)
are available in a separate Go module.

## Install

Add the dependency to your Go module. It requires Go 1.26 or later.

```sh
go get github.com/andhash/svcframe-runtime@v0.7.1
```

| Import path | Go package | Use for |
| --- | --- | --- |
| [`github.com/andhash/svcframe-runtime`](https://pkg.go.dev/github.com/andhash/svcframe-runtime) | `svcframe` | Serving HTTP, registering routes and decoding JSON |
| [`github.com/andhash/svcframe-runtime/egress`](https://pkg.go.dev/github.com/andhash/svcframe-runtime/egress) | `egress` | Selecting source addresses, retrying requests and inspecting route health |

## Try a service on loopback

Run the [example service](examples/service/main.go) from the root of a
checkout of this repository. The tokens below are for this local demo only.

```sh
SERVICE_READ_TOKEN=reader SERVICE_ADMIN_TOKEN=operator go run ./examples/service
```

In a second terminal, check the service and ask it to drain.

```sh
base=http://127.0.0.1:18080
curl -sS "$base/readyz"
curl -isS "$base/status"
curl -isS -H 'Authorization: Bearer reader' "$base/status"
curl -isS -X POST -H 'Authorization: Bearer operator' "$base/drain"
curl -isS "$base/readyz"
curl -isS "$base/livez"
```

The first request returns `{"ok":true,"version":"1.0.0"}`. The two
`/status` requests return `401` without a token and `204` with the reader
token. The admin request to `/drain` returns `204`.

Now `/readyz` returns **503** while `/livez` still returns **200**.
A load balancer can stop sending new traffic. Direct requests to the
application still work. Press **Ctrl+C** in the first terminal to stop accepting
connections and give active requests up to ten seconds to finish.

## Add probes to an existing handler

`Runtime.Handler` wraps any `http.Handler`. Keep using your own server or
pass the wrapped handler to `svcframe.Server` and `svcframe.Serve`.

```go
package service

import (
    "net/http"

    "github.com/andhash/svcframe-runtime"
)

func Handler(app http.Handler, ready func() bool) http.Handler {
    rt := svcframe.Runtime{Version: "1.0.0", Ready: ready}
    return rt.Handler(app)
}
```

With `ready == nil`, both probes return `200` immediately. The probes sit
outside your application's route policies. See the [HTTP guide](docs/http.md)
for authentication, JSON validation and server timeouts.

## Test outbound retries locally

Run the [outbound example](egress/example_test.go) from this checkout.

```sh
go test -v -count=1 -run '^ExampleManager_Run$' ./egress
```

A loopback server returns `503` once, then `200`. The example checks that
one operation made exactly two requests. Replays require explicit opt-in.
See the [outbound guide](docs/egress.md) to choose between system
routing, a fixed source IP and failover. To change a running service's
policies, follow the [Unix socket walkthrough](docs/control.md).

By default the circuit breaker opens after two consecutive route failures.
A policy can opt into a [sliding failure window](docs/egress.md#sliding-failure-windows)
to detect intermittent outages. For example, count up to 100 attempts
in the last 30 seconds and open at 50% failures after at least 20 samples.

Starting in v0.7.0, add `"service_breaker": {"enabled": true}` to opt
into a [service-level circuit breaker](docs/egress.md#service-level-circuit-breaker).
Five consecutive HTTP 5xx responses pause calls to that host and port
across all source IPs. New calls return `egress.ErrServiceOpen`. After
one second a single live request can probe recovery. The existing route
breaker continues to track network failures independently.
For periodic outages, `"jitter_percent": 50` inside `service_breaker`
spreads probes over the second half of each pause.
From v0.7.1, opening the circuit also interrupts slot waits and retry
delays that started before a live update to the service breaker.

Add `"aimd": {"enabled": true}` to the egress configuration
to enable [adaptive concurrency](docs/egress.md#adaptive-concurrency).
By default a `429` halves the limit for that host and port. Every ten
successful attempts restore one slot up to `max_parallel_per_host`.
Existing configurations keep fixed limits and Go struct literals work unchanged.

In v0.6.0, add `"aimd_recovery": {"enabled": true}` alongside `aimd`
to [recover faster after overload](docs/egress.md#faster-aimd-recovery).
With the defaults, a limit that fell from 16 to 1 regains a slot every
two successes up to 8, then every ten up to 16. A new overload during
recovery immediately cuts the limit and suspends the faster pace for
one second. Leave this option out to keep the original AIMD behavior.

## Hedge a slow read

[`egress.RunHedged`](docs/egress.md#hedge-a-slow-read) can
start one delayed copy of a request and return the first successful result.
Use it only for operations safe to run concurrently. Set `ReplaySafe: true`
and allow at least two attempts in the policy. `Manager.Run` remains
sequential. Try the [loopback example](egress/example_test.go).

```sh
go test -v -count=1 -run '^ExampleRunHedged$' ./egress
```

[Relative budgets](docs/egress.md#relative-budgets) can give
retries and hedges separate shares of primary traffic. For example, a 5%
hedge budget earns one copy per 20 primary attempts. Existing configurations
keep the shared per-minute budget. If the retry budget is
exhausted, `Run` returns the last error without waiting for backoff or
`Retry-After`.

## Limit waiting and shed excess load

Since v0.5.0, [admission settings](docs/egress.md#bounded-queues-and-load-shedding)
let you cap the FIFO for each destination and across the manager. For example,
allow up to 16 waiters per host, 100 in total and 75 ms to acquire slots.
Reclaim destinations after five idle minutes.

```go
rev, _ := m.Admission()
a := egress.AdmissionConfig{
    MaxQueuedPerHost: 16, MaxQueued: 100,
    MaxQueueWaitMS: 75, IdleTTLSeconds: 300,
}
if err := m.ApplyAdmission(rev, a); err != nil {
    return err
}
```

Handle `errors.Is(err, egress.ErrOverloaded)` locally. To reject work
immediately when busy, use [ShedWhenBusy](https://pkg.go.dev/github.com/andhash/svcframe-runtime/egress#example-Manager.ApplyAdmission)
with zero queue limits. Existing configurations keep deadline-only
waiting and retain idle destinations.

## Metrics and tracing

Starting in v0.5.1, [`manager.Metrics()`](https://pkg.go.dev/github.com/andhash/svcframe-runtime/egress#Manager.Metrics)
returns an aggregate snapshot without any external dependencies. It includes
breaker states, AIMD limits and adjustments, hedges started and won, separate
retry and hedge budgets, queue depth, load shedding and idle expiry.

The optional [telemetry module](https://pkg.go.dev/github.com/andhash/svcframe-runtime/telemetry) instruments HTTP handlers,
outbound operations and individual attempts. It accepts OpenTelemetry
providers and can expose a [Prometheus scrape handler](https://pkg.go.dev/github.com/andhash/svcframe-runtime/telemetry/prometheus)
on a route you choose. Installing telemetry v0.3.0 selects a [core revision
after v0.7.1](https://github.com/andhash/svcframe-runtime/commit/6d15a2f11fc986698ef4f534f43885881cb59cec)
with recovery counters and queue timing. If you need to keep exactly
`v0.7.1`, use telemetry `v0.2.0`.

```sh
go get github.com/andhash/svcframe-runtime/telemetry@v0.3.0
```

Register `inst.ObserveEgress(manager)` once per meter provider to export
the [manager metrics](docs/telemetry.md#manager-metrics), including service
circuit states, route and service probe outcomes, AIMD recovery and a histogram
of actual slot waits. Direct calls to `manager.Run` and `egress.RunHedged`
are included. Labels omit destination names, IP addresses and policy names.

The [loopback example](telemetry/examples/service/main.go) returns a temporary
error on the first outbound request, retries it and prints the trace.
Run it from the repository root.

```sh
cd telemetry
SERVICE_READ_TOKEN=reader go run ./examples/service
```

See the [telemetry guide](docs/telemetry.md) to install the module, query
the protected endpoint and interpret the metrics.

## Development

[CI](.github/workflows/ci.yml) runs vet and the race detector on Go 1.26
and 1.27 for pull requests and pushes to `main`. To run the same checks
locally, use a checkout with full history and tags.

```sh
go vet ./...
go test -race -count=1 ./...
(cd telemetry && go vet ./... && go test -race -count=1 ./...)
bash scripts/check-api.sh
```

CI also verifies that the root module has no external dependencies. It
tests telemetry against the published core and uses a temporary Go workspace
to exercise it against the current checkout.

The tests run on loopback and use a local Unix socket. The failover tests
require both `127.0.0.1` and `::1`. No database or external provider is needed.

The [API check](scripts/check-api.sh) compares each module with its own
highest stable tag reachable from the first parent of `HEAD`. The root
module uses `vX.Y.Z` and the optional module uses `telemetry/vX.Y.Z`.
This checks a newly tagged commit against the previous release and covers
both `telemetry` and `telemetry/prometheus`.
The script installs a pinned version of `apidiff` in a temporary directory.
It rejects removed or renamed packages and incompatible exported declarations.
Additions are allowed. Commands and `internal` packages are excluded.
Wire formats and runtime behavior are covered separately by tests.

### Vulnerability checks, fuzzing and benchmarks

CI uses the latest Go 1.27 patch to run `govulncheck` on each module,
including tests. Regular `go test` runs the fuzz seeds. CI also generates
inputs for five seconds per target. To run longer checks locally, use
the following commands from the repository root.

```sh
export GOWORK=off
go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 -test ./...
(cd telemetry && go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 -test ./...)

go test -run='^$' -fuzz='^FuzzDecodeJSON$' -fuzztime=30s .
go test -run='^$' -fuzz='^FuzzConfig$' -fuzztime=30s ./egress
go test -run='^$' -fuzz='^FuzzRelativeBudgets$' -fuzztime=30s ./egress
go test -run='^$' -fuzz='^FuzzAIMD$' -fuzztime=30s ./egress
go test -run='^$' -fuzz='^FuzzAIMDRecovery$' -fuzztime=30s ./egress
go test -run='^$' -fuzz='^FuzzServiceBreaker$' -fuzztime=30s ./egress
go test -run='^$' -fuzz='^FuzzFailureWindow$' -fuzztime=30s ./egress
(cd telemetry && go test -run='^$' -fuzz='^FuzzHandler$' -fuzztime=30s .)
```

Benchmarks measure readiness and protected requests, serial and parallel
egress calls with fixed limits, adaptive limits and relative budgets,
service circuit checks, a fast primary with hedging
enabled, and OpenTelemetry collection
with 1 and 512 destinations.
CI logs timings and allocations without imposing a timing threshold.
Use a temporary workspace to benchmark both modules from this checkout.

```sh
(
  export GOWORK="$(mktemp -d)/go.work"
  go work init . ./telemetry
  go test -run='^$' -bench=. -benchmem -count=5 . ./egress ./telemetry
)
```

## License

[Apache License 2.0](LICENSE).
