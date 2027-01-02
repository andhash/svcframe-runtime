# Prometheus and OpenTelemetry

[Overview](../README.md) · [HTTP](http.md) · [Outbound requests](egress.md) · [Runnable example](../telemetry/examples/service/main.go)

The optional [telemetry module](https://pkg.go.dev/github.com/andhash/svcframe-runtime/telemetry)
requires Go 1.26+. Install it in your application and run `go mod tidy` after
importing the packages you use.

```sh
go get github.com/andhash/svcframe-runtime/telemetry@v0.3.0
```

Telemetry v0.3.0 uses `manager.MetricsWithRecovery()` and
`manager.ObserveQueueWait`. Go automatically selects the [core revision
providing these methods](https://github.com/andhash/svcframe-runtime/commit/6d15a2f11fc986698ef4f534f43885881cb59cec)
or a newer one. The minimum version is `v0.7.2-0.20270102185412-6d15a2f11fc9`.
The root module and `egress` still use only the standard library.
If you must keep core v0.7.1, keep telemetry v0.2.0. Core v0.5.0 requires
telemetry v0.1.0 for the earlier instrument set.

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

Each reader takes one `manager.MetricsWithRecovery()` snapshot per collection. It covers
`manager.Run` and `egress.RunHedged` even when you don't use `inst.Run`.
Only `inst.Run` creates operation spans and records the operation and attempt
instruments. A scrape can reclaim expired idle destinations, just like
`manager.View()`. It never consumes budget or advances the refill clock.

The table omits the common OpenTelemetry prefix `svcframe.egress.` and the
Prometheus prefix `svcframe_egress_`. Prometheus names ending in `_total` are
counters. These start when the manager opens and survive configuration updates
and destination expiry. The queue wait duration is a histogram. All other
entries are gauges.

| OpenTelemetry suffix | Prometheus suffix | Meaning and attributes |
| --- | --- | --- |
| `routes` | `routes` | Route count by `state` of `closed`, `open` or `half_open` |
| `service_breaker.enabled` | `service_breaker_enabled` | HTTP service breaker enabled (1 or 0) |
| `service_breaker.circuits` | `service_breaker_circuits` | Destinations by `state` of `closed`, `open` or `half_open` |
| `service_breaker.failures` | `service_breaker_failures_total` | Eligible HTTP failures, including failed probes |
| `service_breaker.openings` | `service_breaker_openings_total` | Openings, including reopening after a failed probe |
| `service_breaker.rejected` | `service_breaker_rejected_total` | Operations blocked before their first attempt |
| `service_breaker.recoveries` | `service_breaker_recoveries_total` | Transitions from half-open to closed |
| `probes.in_flight` | `probes_in_flight` | Running probes by `scope` of `service` or `route` |
| `probes.started` | `probes_started_total` | Half-open probes started by `scope` |
| `probes.completed` | `probes_completed_total` | Completed probes by `scope` and `outcome` |
| `destinations` | `destinations` | Retained host and port pairs across policies |
| `in_flight` | `in_flight` | Occupied destination slots including waits for application slots |
| `aimd.enabled` | `aimd_enabled` | Adaptive concurrency enabled (1 or 0) |
| `aimd.limit` | `aimd_limit` | Current limits across destinations by `stat` of `min`, `max` or `sum` |
| `aimd.limited_destinations` | `aimd_limited_destinations` | Destinations below the configured ceiling |
| `aimd.adjustments` | `aimd_adjustments_total` | Actual limit changes from feedback by `direction` of `increase` or `decrease` |
| `aimd.recovery.enabled` | `aimd_recovery_enabled` | AIMD and accelerated recovery both enabled (1 or 0) |
| `aimd.recovery.active` | `aimd_recovery_active` | Destinations still below their pre-overload limit during recovery |
| `aimd.recovery.accelerating` | `aimd_recovery_accelerating` | Destinations currently eligible for a lower success threshold |
| `aimd.recovery.cooling_down` | `aimd_recovery_cooling_down` | Destinations under relapse protection, even if already restored |
| `aimd.recovery.started` | `aimd_recovery_started_total` | New recovery periods after a reduction |
| `aimd.recovery.accelerated_increases` | `aimd_recovery_accelerated_increases_total` | Limit increases using the lower threshold, a subset of all increases |
| `aimd.recovery.cooldowns` | `aimd_recovery_cooldowns_total` | Entries into protection, excluding extensions |
| `aimd.recovery.completed` | `aimd_recovery_completed_total` | Returns to the pre-overload limit |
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
| `queue.wait_duration` | `queue_wait_duration_seconds` | Histogram of actual slot waits in seconds by `outcome` |
| `queue.limit` | `queue_limit` | Maximum waiters by `scope` of `manager` or `destination` |
| `queue.wait_limit` | `queue_wait_limit_seconds` | Configured time limit for destination and application slot acquisition in seconds |
| `shed_when_busy` | `shed_when_busy` | Immediate shedding enabled (1 or 0) |
| `load_shed` | `load_shed_total` | Locally rejected attempts by `reason` of `queue_full` (includes immediate shedding) or `queue_timeout` |
| `idle_ttl` | `idle_ttl_seconds` | Configured idle lifetime in seconds |
| `evictions` | `evictions_total` | Destinations removed after idle expiry |

#### Interpreting recovery

The [service breaker](egress.md#service-level-circuit-breaker) counts HTTP
responses independently of physical routes. A half-open attempt may probe
both layers. Compare them by scope and avoid adding the counts together.
A successful probe can leave the circuit half-open until the configured
recovery threshold is reached. A circuit may also be half-open between probes.
Use `probes.in_flight` for work currently in progress.

Probe outcomes are `success`, `failure`, `neutral` (no usable signal for this
circuit), `canceled` or `discarded` (invalidated by a rule change). A probe
that outlives a change to the service rule stays in flight until it finishes.
A service rejection produces `service_open` in wrapped operations and spans.
The existing `open` outcome identifies route unavailability.

```promql
sum by (scope, outcome) (rate(svcframe_egress_probes_completed_total[5m]))
```

During [accelerated AIMD recovery](egress.md#faster-aimd-recovery), repeated
reductions retain the original target. A relapse after progress can trigger
a cooldown. Compare the rate of accelerated increases with cooldown entries
and local queue timeouts. Expiry or reconfiguration may end a recovery period
without incrementing the completion counter.

#### Measuring queue latency

One observation covers a blocked attempt's combined destination FIFO and
`Options.Slots` wait. Outcomes are `acquired`, `queue_timeout` (local wait
limit), `timeout` (operation or caller deadline), `canceled` or `service_open`.
Immediate admission and immediate rejection produce no samples. Callback time,
retry backoff and connection pool waits are excluded.

Recording starts at registration. The histogram appears after the first
observed wait. Multiple readers and repeated scrapes do not add samples.
Unregister stops future recordings. A cumulative provider can retain earlier
histogram samples for its lifetime. For p95 wait in seconds per outcome use

```promql
histogram_quantile(0.95, sum by (le, outcome) (rate(svcframe_egress_queue_wait_duration_seconds_bucket[5m])))
```

#### Admission and budgets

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
`error`, `policy`, `busy`, `open`, `service_open`, `queue_full`, `queue_timeout`, `canceled`,
`timeout` or `panic`.
