# Prometheus and OpenTelemetry

[Overview](../README.md) · [HTTP](http.md) · [Outbound requests](egress.md) · [Runnable example](../telemetry/examples/service/main.go)

The optional [telemetry module](https://pkg.go.dev/github.com/andhash/svcframe-runtime/telemetry)
requires Go 1.26+ and supports SvcFrame Runtime v0.1.3 through v0.5.0.
The root module and `egress` still use only the standard library.
Install telemetry separately in your application.

```sh
go get github.com/andhash/svcframe-runtime/telemetry@v0.1.0
```

After importing the packages you use, run `go mod tidy` to record their
transitive dependencies.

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
  grep -E '^(http_server_request_duration_seconds_count|svcframe_egress_attempts_total|svcframe_egress_routes)'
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

To include live breaker and budget diagnostics, register one manager per
meter provider. Keep the registration across policy updates.

```go
reg, err := inst.ObserveEgress(manager)
if err != nil {
    return err
}
defer reg.Unregister()
```

For [queue and eviction counters](egress.md#bounded-queues-and-load-shedding),
read `manager.AdmissionStats()` or `admission_stats` on the control socket.
The telemetry v0.1.0 exporter does not expose these counters.

Each collection reads one `manager.View()` snapshot, including operations
started with the original `manager.Run`. No polling goroutine is needed.

## Metrics

| OpenTelemetry instrument | Prometheus series | Meaning |
| --- | --- | --- |
| `http.server.active_requests` | `http_server_active_requests` | In-flight requests by method and scheme |
| `http.server.request.duration` | `http_server_request_duration_seconds` | Server histogram by method, scheme, matched route and status when available |
| `svcframe.egress.operation.duration` | `svcframe_egress_operation_duration_seconds` | End-to-end operation histogram by `outcome` |
| `svcframe.egress.attempts` | `svcframe_egress_attempts_total` | Callback count by `outcome` and `retry` |
| `svcframe.egress.routes` | `svcframe_egress_routes` | Current number of routes by `state`, including zero counts |
| `svcframe.egress.suppressed_retries` | `svcframe_egress_suppressed_retries_total` | Cumulative retries and hedges denied by a fixed or relative budget |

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
`error`, `policy`, `busy`, `open`, `canceled`, `timeout` or `panic`.
