# Prometheus and OpenTelemetry

[Overview](../README.md) · [HTTP](http.md) · [Outbound requests](egress.md) · [Runnable example](../telemetry/examples/service/main.go)

The optional [telemetry module](https://pkg.go.dev/github.com/andhash/svcframe-runtime/telemetry)
requires Go 1.26+. Telemetry v0.2.0 reads [`manager.Metrics()`](https://pkg.go.dev/github.com/andhash/svcframe-runtime/egress#Manager.Metrics),
first available in a stable core release in v0.5.1. The root module and
`egress` still use only the standard library. To select both stable releases
in your application, run the following command.

```sh
go get github.com/andhash/svcframe-runtime@v0.7.1 github.com/andhash/svcframe-runtime/telemetry@v0.2.0
```

After importing the packages you use, run `go mod tidy` to record their
transitive dependencies. Installing telemetry v0.2.0 alone may select its
minimum core pseudo-version. If you must keep the core pinned to exactly
v0.5.0, use telemetry v0.1.0 until you can upgrade both.

With core v0.6.0, [faster AIMD recovery](egress.md#faster-aimd-recovery)
uses the same limit and adjustment metrics. Compare increases, decreases,
queue timeouts and end-to-end latency over the same interval. The aggregate
metrics do not identify individual hosts or report cooldown state.

With core v0.7.0, the [service-level circuit breaker](egress.md#service-level-circuit-breaker)
has separate diagnostics in `manager.ServiceCircuits()` and `GET /egress`.
Telemetry v0.2.0 reports `ErrServiceOpen` as the generic `error` outcome
in `Instrumentation.Run`. Route circuit metrics continue to count only
network routes.

## Trace a retry on loopback

From the repository root, start the example. It prints JSON spans to stdout
and uses a local test server as the upstream. Use this token only for the demo.

```sh
cd telemetry
SERVICE_READ_TOKEN=reader go run ./examples/service
```

In a second terminal, call the application and scrape its metrics.

```sh
base=http://127.0.0.1:18081
curl -i "$base/items/42"
curl -i "$base/metrics"
curl -fsS -H 'Authorization: Bearer reader' "$base/metrics" |
  grep -E '^(http_server_request_duration_seconds_count|svcframe_egress_attempts_total|svcframe_egress_routes|svcframe_egress_aimd_adjustments_total|svcframe_egress_budget_spent_total|svcframe_egress_queue_wait_limit_seconds)'
```

The first call returns `204` after the upstream responds with `503` and
then `200`. The next two calls return `401` and `200`. Look for two attempt
spans, one operation span and a server span named `GET /items/{id}` with
the same trace ID. Only the first call to the upstream fails. Press
**Ctrl+C** to stop the demo.

## Connect an application

Import `github.com/andhash/svcframe-runtime/telemetry` and, for Prometheus,
`github.com/andhash/svcframe-runtime/telemetry/prometheus`. The following
code belongs in the function that runs the server. It takes an application
handler `app`, a configured `svcframe.AccessPolicy` named `access`,
a shutdown context `ctx` and an OpenTelemetry `trace.TracerProvider` named
`tp`. Use `nil` for `tp` if you only need metrics.

```go
reader, scrape, err := prometheus.New()
if err != nil {
    return err
}
mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
defer mp.Shutdown(context.Background())

inst, err := telemetry.New(mp, tp)
if err != nil {
    return err
}
root := http.NewServeMux()
access.Register(root, "GET /metrics", svcframe.Internal, scrape.ServeHTTP)
root.Handle("/", inst.Handler(svcframe.Runtime{}.Handler(app)))
return svcframe.Serve(ctx, svcframe.Server("127.0.0.1:8080", root), 10*time.Second)
```

- `sdkmetric` refers to `go.opentelemetry.io/otel/sdk/metric`. Each call to
  `prometheus.New` creates a private registry. The handler exposes all metrics
  from its meter provider. Mount it behind an access policy on a trusted
  listener. The example keeps scrapes outside HTTP instrumentation and includes
  `/livez` and `/readyz`.
- For OpenTelemetry alone, pass your existing meter and tracer providers to
  `telemetry.New`. Either may be nil to disable recording that signal. To
  export metrics to both Prometheus and an OTLP collector, configure both
  readers when building the same meter provider. See the
  [OpenTelemetry Go exporter guide](https://opentelemetry.io/docs/languages/go/exporters/).
- The application owns the providers. Shut them down after requests drain.
  No global provider or registry is changed. Install the HTTP middleware once
  to avoid duplicate server spans and metrics.

## Trace outbound attempts

Use `inst.Run(ctx, manager, policy, url, opts, fn)` in place of
`manager.Run(ctx, policy, url, opts, fn)`. Pass the inbound request context
to preserve the server span. Rebuild the HTTP request with the callback
context on every attempt. The [example](../telemetry/examples/service/main.go)
shows the complete call and [egress](egress.md) explains retry rules.

The HTTP middleware reads W3C Trace Context. For trusted destinations use
`telemetry.Do(client, req)` to inject it into a copy of the request and record
the response status on the attempt. This delegates to `egress.Do` with the
original transport. Keep using `egress.Do` to omit automatic propagation.
Filtering incoming trace headers at an external trust boundary is up to the
service.

The operation spans the wait for slots, callbacks and backoff. Each invocation
of the callback has a child client span. Attempt outcomes follow the callback's
return value, so return an error for an unacceptable status. An operation
rejected before the callback runs records zero attempts.

## Metrics

### Manager metrics

Register one manager per meter provider. Keep the registration across policy
updates and unregister before replacing the manager. Existing registrations
pick up these instruments when you update the module.

```go
reg, err := inst.ObserveEgress(manager)
if err != nil {
    return err
}
defer reg.Unregister()
```

Each reader collects one `manager.Metrics()` snapshot per collection. It covers
`manager.Run` and `egress.RunHedged` even when you don't use `inst.Run`.
Only `inst.Run` creates operation spans and records the operation and attempt
instruments. A scrape can reclaim expired idle destinations, just like
`manager.View()`. It never consumes budget or advances the refill clock.

The table omits the common OpenTelemetry prefix `svcframe.egress.` and the
Prometheus prefix `svcframe_egress_`. Prometheus names ending in `_total` are
counters. All other entries in this table are gauges. Counters start when
the manager opens and survive configuration updates and destination expiry.

| OpenTelemetry suffix | Prometheus suffix | Meaning and attributes |
| --- | --- | --- |
| `routes` | `routes` | Route count by `state` of `closed`, `open` or `half_open` |
| `destinations` | `destinations` | Retained host and port pairs across policies |
| `in_flight` | `in_flight` | Occupied destination slots including waits for application slots |
| `aimd.enabled` | `aimd_enabled` | Adaptive concurrency enabled (1 or 0) |
| `aimd.limit` | `aimd_limit` | Current limits across destinations by `stat` of `min`, `max` or `sum` |
| `aimd.limited_destinations` | `aimd_limited_destinations` | Destinations below the configured ceiling |
| `aimd.adjustments` | `aimd_adjustments_total` | Actual limit changes from feedback by `direction` of `increase` or `decrease` |
| `hedges.started` | `hedges_started_total` | Speculative attempts started, including copies later canceled |
| `hedges.won` | `hedges_won_total` | Speculative attempts whose result won |
| `budget.spent` | `budget_spent_total` | Token charges by `kind` of `retry` or `hedge` |
| `budget.denied` | `budget_denied_total` | Budget refusals by `kind`, counted once even when both levels lack credit |
| `suppressed_retries` | `suppressed_retries_total` | Legacy sum of both `budget.denied` counts |
| `budget.available` | `budget_available` | Current manager tokens including fractional credit, by `kind` and `mode` |
| `budget.capacity` | `budget_capacity` | Manager token cap by `kind` and `mode` |
| `budget.exhausted_destinations` | `budget_exhausted_destinations` | Destinations with less than one local token, by `kind` and `mode` |
| `budget.ratio` | `budget_ratio` | Credit per admitted primary, by `kind` with `mode="relative"` only (25% gives 0.25) |
| `queue.waiting` | `queue_waiting` | Attempts waiting in destination FIFOs |
| `queue.limit` | `queue_limit` | Maximum waiters by `scope` of `manager` or `destination` |
| `queue.wait_limit` | `queue_wait_limit_seconds` | Configured time limit for destination and application slot acquisition in seconds |
| `shed_when_busy` | `shed_when_busy` | Immediate shedding enabled (1 or 0) |
| `load_shed` | `load_shed_total` | Locally rejected attempts by `reason` of `queue_full` (includes immediate shedding) or `queue_timeout` |
| `idle_ttl` | `idle_ttl_seconds` | Configured idle lifetime in seconds |
| `evictions` | `evictions_total` | Destinations removed after idle expiry |

When AIMD is off or no destinations remain, all three current limits read
zero. A queue limit, wait limit or TTL of zero disables that specific bound.
Check `shed_when_busy` separately. Caller cancellations and operation
deadlines do not count as load shedding.

A budget has `mode="fixed"` or `mode="relative"`. When both kinds use fixed
budgets they draw from **one shared pool**. Read either balance without
adding them. An extra attempt needs a whole token at both the manager and the
destination. The fixed budget can charge a retry before it waits for a slot.
For the exact admission rules see [outbound requests](egress.md).

Use these PromQL queries to compare local overload with budget pressure.
The first reports rejected attempts per second by cause. The second reports
budget refusals per second by attempt type.

```promql
sum by (reason) (rate(svcframe_egress_load_shed_total[5m]))
```

```promql
sum by (kind) (rate(svcframe_egress_budget_denied_total[5m]))
```

### HTTP and wrapped operation metrics

| OpenTelemetry instrument | Prometheus series | Meaning |
| --- | --- | --- |
| `http.server.active_requests` | `http_server_active_requests` | In-flight requests by method and scheme |
| `http.server.request.duration` | `http_server_request_duration_seconds` | Server histogram by method, scheme, matched route and status when available |
| `svcframe.egress.operation.duration` | `svcframe_egress_operation_duration_seconds` | End-to-end operation histogram by `outcome` |
| `svcframe.egress.attempts` | `svcframe_egress_attempts_total` | Callback count by `outcome` and `retry` |

Use `_count` on either histogram for request or operation counts. For example,
the following PromQL expressions show the p95 HTTP latency per route in
seconds and outbound retries per second.

```promql
histogram_quantile(0.95, sum by (le, http_route) (rate(http_server_request_duration_seconds_bucket[5m])))
```

```promql
sum(rate(svcframe_egress_attempts_total{retry="true"}[5m]))
```

HTTP labels use `Request.Pattern` from `net/http`. Keep custom patterns static.
Unknown methods become `_OTHER`. CONNECT requests omit the route. HTTP 5xx
responses and panics mark server spans as errors. Panics continue to the
caller. The adapters omit raw URLs, host and source addresses, policy names,
bodies, credentials and error messages. Outbound outcomes are `success`,
`error`, `policy`, `busy`, `open`, `queue_full`, `queue_timeout`, `canceled`,
`timeout` or `panic`.
