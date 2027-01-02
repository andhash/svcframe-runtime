# SvcFrame Telemetry

[OpenTelemetry instrumentation](https://pkg.go.dev/github.com/andhash/svcframe-runtime/telemetry) · [Prometheus adapter](https://pkg.go.dev/github.com/andhash/svcframe-runtime/telemetry/prometheus) · [Guide and PromQL examples](https://github.com/andhash/svcframe-runtime/blob/telemetry/v0.3.0/docs/telemetry.md)

This optional module adds HTTP metrics, distributed tracing and outbound
request diagnostics to [SvcFrame Runtime](https://pkg.go.dev/github.com/andhash/svcframe-runtime).
It requires Go 1.26 or later. Go selects the [core revision with recovery
metrics and queue timing](https://github.com/andhash/svcframe-runtime/commit/6d15a2f11fc986698ef4f534f43885881cb59cec)
automatically. This revision follows core v0.7.1. Applications pinned to
exactly v0.7.1 can keep telemetry v0.2.0.

```sh
go get github.com/andhash/svcframe-runtime/telemetry@v0.3.0
```

## Try it locally

Start the [example service](examples/service/main.go) from any directory.
The token below is for this loopback demo only.

```sh
SERVICE_READ_TOKEN=reader go run github.com/andhash/svcframe-runtime/telemetry/examples/service@v0.3.0
```

In another terminal, trigger a retry and read the metrics.

```sh
curl -i http://127.0.0.1:18081/items/42
curl -fsS -H 'Authorization: Bearer reader' http://127.0.0.1:18081/metrics
```

The first request returns `204` after the local upstream responds with
`503` and then `200`. The terminal prints four spans with one trace ID.
Look for `svcframe_egress_attempts_total` with `retry="true"` in the scrape.
The 503 also reduces the AIMD limit. Look for an increase in
`svcframe_egress_aimd_adjustments_total{direction="decrease"}` and
`svcframe_egress_budget_spent_total{kind="retry"}`.
The service breaker counts the single failure and stays closed. The retry
restores one slot. Check `svcframe_egress_service_breaker_failures_total`
and `svcframe_egress_aimd_recovery_accelerated_increases_total` for a value
of 1 each.
Press **Ctrl+C** to stop the service.

## Connect your service

- Pass your meter and tracer providers to `telemetry.New`. The application
  owns their configuration and shutdown.
- Wrap the HTTP handler with `inst.Handler`. Use `inst.Run` for outbound
  operations and `telemetry.Do` for trace propagation to trusted destinations.
- Register one manager per meter provider with `inst.ObserveEgress` and
  unregister the callback when the manager is retired.
- To expose metrics, attach the reader from `prometheus.New` to the meter
  provider. Protect its scrape handler with an internal access policy.

## Manager metrics

A single registration provides both OpenTelemetry and Prometheus with
[manager metrics](https://github.com/andhash/svcframe-runtime/blob/telemetry/v0.3.0/docs/telemetry.md#manager-metrics).
It also observes direct calls to `manager.Run` and `egress.RunHedged`.

```go
reg, err := inst.ObserveEgress(manager)
if err != nil {
    return err
}
defer reg.Unregister()
```

- Monitor HTTP service circuits independently of route health. Compare
  half-open probes by `scope` and `outcome` with actual service recoveries.
- Track AIMD limits, accelerated increases and cooldown after a relapse.
- Compare speculative attempts started and won.
- Check retry and hedge balances, spending and denials separately. Two
  fixed budgets report the same shared balance.
- Track queue depth, slot wait durations, local rejections, timeouts, idle TTL
  and evictions without host, IP or policy labels. The wait histogram records
  one sample per blocked attempt while registered.

For example, show local rejections per second by reason in Prometheus.

```promql
sum by (reason) (rate(svcframe_egress_load_shed_total[5m]))
```

For p95 wait time in seconds among attempts that obtained their slots, use
the following query. The histogram appears after the first actual wait.

```promql
histogram_quantile(0.95, sum by (le) (rate(svcframe_egress_queue_wait_duration_seconds_bucket{outcome="acquired"}[5m])))
```
