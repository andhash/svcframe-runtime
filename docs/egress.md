# Outbound HTTP policies

[README](../README.md) · [Runnable Go example](../egress/example_test.go) · [Local control API](control.md)

Use `github.com/andhash/svcframe-runtime/egress` when the application
needs to choose a local source address or limit attempts across calls.
A policy belongs to one operation. The destination URL still comes from
the application.

## Make the first request

Open one manager for the service and reuse it across calls. An empty path
keeps the settings in memory. A fresh manager starts with policies disabled.

```go
m, err := egress.Open("", nil)
if err != nil {
    return err
}
v := m.View()
v.Config.Enabled = true
v.Config.Policies["catalog"] = egress.Policy{Mode: "system", Attempts: 2}
if err := m.Apply(v.Revision, v.Config); err != nil {
    return err
}
```

This creates a policy that lets the OS select the source IP. The following
function uses it to fetch a small text response. The application considers
an empty response temporary, so it asks the manager to retry within the
same budget.

```go
package catalog

import (
    "context"
    "errors"
    "fmt"
    "io"
    "net/http"

    "github.com/andhash/svcframe-runtime/egress"
)

func Fetch(ctx context.Context, m *egress.Manager, url string) ([]byte, error) {
    var data []byte
    opts := egress.Options{ReplaySafe: true}
    err := m.Run(ctx, "catalog", url, opts, func(attempt context.Context) error {
        req, err := http.NewRequestWithContext(attempt, http.MethodGet, url, nil)
        if err != nil {
            return err
        }
        resp, err := egress.Do(nil, req)
        if err != nil {
            return err
        }
        defer resp.Body.Close()
        if resp.StatusCode != http.StatusOK {
            return fmt.Errorf("catalog returned %s", resp.Status)
        }
        const limit = 1 << 20
        body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
        if err != nil {
            egress.BodyError(attempt, err)
            return err
        }
        if len(body) > limit {
            return errors.New("catalog exceeds 1 MiB")
        }
        if len(body) == 0 {
            egress.Retry(attempt)
            return errors.New("empty catalog")
        }
        data = body
        return nil
    })
    if err != nil {
        return nil, err
    }
    return data, nil
}
```

**Use the callback's context.** It carries the selected route and deadline.
Build the request, body and any signatures anew on each call. Call
`egress.Do` once per attempt and close the response inside the callback.
Without an attempt in the request context, `Do` delegates directly to the
HTTP client, bypassing policy handling.

`m.Names()` lists available policies in sorted order. `m.Has("")` is
true so an application can accept an unset preference. Handle that case
in your own code with an ordinary client. `Run` requires a named enabled
policy, including when you want `system` routing.

## Choose a source address

| Mode | `addresses` in the policy | Selection | Default `max_attempts` |
| --- | --- | --- | --- |
| `system` | Omit or leave empty | OS routing with the transport's proxy settings | 1 |
| `fixed` | Exactly one alias | Bind to that local IP | 1 |
| `failover` | Two or more distinct aliases | Try eligible local IPs in list order | 2 |

Binding a source IP does not configure interfaces or change OS routing.
Use `egress.LocalIPs()` or the `local_ips` field in the
[control API](control.md) to find addresses in the service's network
namespace. The addresses must be able to reach the destination.

This is a complete **configuration file**. Replace both illustrative IPs
with assigned local addresses before applying it.

```json
{
  "enabled": true,
  "addresses": {
    "primary": {"ip": "192.0.2.10", "enabled": true},
    "backup": {"ip": "192.0.2.11", "enabled": true}
  },
  "policies": {
    "catalog": {
      "mode": "failover",
      "addresses": ["primary", "backup"],
      "deadline_ms": 4000,
      "connect_timeout_ms": 500,
      "max_attempts": 2
    }
  }
}
```

Names must match `^[a-z][a-z0-9_-]{0,47}$`. A configuration can contain
up to 32 unique IPs and 64 policies. Use canonical IP literals without a
zone, port or CIDR suffix. Every referenced alias must be enabled.

## Decide when to replay

`Run` owns the retry loop. Leave `ReplaySafe` false for any operation
whose repetition could duplicate a side effect. A timeout can occur
after a server has accepted a write. The manager does not infer safety
from the HTTP method.

Check `resp.StatusCode` yourself, just as you would with `http.Client.Do`.
Returning nil ends the operation even for an HTTP error status. For a retry,
the callback must return an error, the outcome must be retryable and
`ReplaySafe` must be true. The manager also needs time, an eligible
route and budget for another attempt.

| Outcome | What the manager can do on a replay-safe call |
| --- | --- |
| Connection refused or reset, unreachable network or host, unavailable local address, dial timeout, timeout waiting for response headers | Count a route failure. In `failover`, skip that IP for this operation and try the next eligible one. |
| HTTP `408`, `429` or `5xx` | Retry on the same address with backoff. Respect a longer `Retry-After` delay if it fits the remaining time. |
| Temporary DNS failure or incomplete response | Retry without changing the address. Report body read failures with `BodyError(attempt, err)` before returning the error. |
| Temporary application failure | Call `Retry(attempt)` and return an error. This marks an otherwise unclassified outcome for a same-address retry. |
| Certificate verification failure, ordinary `4xx` such as `401`, cancellation or an unmarked application error | Stop. |

Before waiting for backoff or `Retry-After`, `Run` checks the global and
destination retry budgets. If either lacks a token, `Run` returns the
last error immediately, even if a refill would occur during the delay.
This applies to both per-minute and relative budgets, including
sequential retries in `RunHedged`.
The wait reserves no tokens. After the delay, the manager checks the live
budget again because another operation may have spent the last token.

A route failure can switch the **current** operation to a backup before
the circuit breaker opens. Later operations start at the first eligible
address again. A successful backup is not a permanent preference.

## Hedge a slow read

Hedging can reduce tail latency when an occasional slow request holds up
an otherwise healthy service. It also adds load. Only hedge operations
that are safe to execute **twice at the same time**. Cancellation cannot
undo work the server has already accepted.

Use [RunHedged](https://pkg.go.dev/github.com/andhash/svcframe-runtime/egress#RunHedged)
with the `catalog` policy from the [first request](#make-the-first-request).
The following example allows a second GET if the first is still pending
after 100 ms. Choose the delay from measured latency for your operation.

```go
read := func(ctx context.Context) ([]byte, error) {
    req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
    if err != nil {
        return nil, err
    }
    resp, err := egress.Do(client, req)
    if err != nil {
        return nil, err
    }
    defer resp.Body.Close()
    if resp.StatusCode != http.StatusOK {
        return nil, fmt.Errorf("catalog returned %s", resp.Status)
    }
    data, err := io.ReadAll(resp.Body)
    if err != nil {
        egress.BodyError(ctx, err)
    }
    return data, err
}
opt := egress.Options{ReplaySafe: true}
return egress.RunHedged(ctx, m, "catalog", url, opt, 100*time.Millisecond, read)
```

Each callback owns its request and result. Keep mutable buffers local.
Return an error for any response you would reject. A nil error wins even
for an HTTP error status. Honor cancellation promptly because the function
waits for both callbacks to exit. Read and close the body inside the callback.

### When a copy can start

- The delay must be positive. It starts after the primary acquires the
  host and application slots. Both attempts share the operation deadline.
  `ReplaySafe` must be true and `max_attempts` must be at least two.
- The timer checks once. If `Do` has returned or the transport is waiting
  for a free connection, the manager skips the copy. A response that has
  already returned `429` cannot trigger a hedge while you process its body.
- The copy needs immediate space under the fixed or [adaptive limit](#adaptive-concurrency)
  and in `Options.Slots`. It never queues for those slots. It consumes one
  token at both manager and destination level under the applicable
  [budget](#relative-budgets). A denied slot costs no tokens.
- In `system` and `fixed` mode both attempts use the same source. In
  `failover` the copy requires another eligible source. Both circuits must
  be closed. Recovery probes always run without a hedge.

### What the caller receives

The first success cancels the outstanding copy or primary. A canceled
loser leaves the circuit breaker, failure window and AIMD unchanged.
An error that arrives first leaves the other attempt running. If both
fail, use `errors.Is` or `errors.As` on the joined errors. The operation
deadline and parent cancellation take precedence when both attempts fail.

Once a copy starts, the pair ends the operation even if `max_attempts` is
higher than two. If no copy starts, an early failure can still use the
[ordinary retry rules](#decide-when-to-replay). `Manager.Run` always stays
sequential. Existing files and settings need no changes.

Track `m.HedgeStats().Started` and `m.HedgeStats().Won` to compare extra
requests with winning copies. These per-manager counters survive configuration
updates and reset on process restart. See the [runnable example](../egress/example_test.go).

## Relative budgets

By default retries and hedges share time-based token buckets. Use
`relative_budgets` to scale extra attempts with primary traffic instead.
Enable either rule or both. The example below earns one sequential retry
per ten primary attempts and one concurrent hedge per twenty.

```json
{
  "enabled": true,
  "policies": {"catalog": {"mode": "system", "max_attempts": 2}},
  "relative_budgets": {
    "retry": {"percent": 10, "burst": 4},
    "hedge": {"percent": 5, "burst": 2}
  }
}
```

Each primary attempt admitted to a route earns credit for both configured
rules, even if the call itself cannot be replayed. The manager tracks
credit globally and separately for each host and port across policies.
A retry or hedge costs one full token at both levels. Neither earns more
credit. A refusal at either level leaves both balances intact and increments
`suppressed_retries` once.

| Setting | Meaning |
| --- | --- |
| `percent` | Integer 0–100. Each primary earns this many hundredths of a token. Zero or omission inside a supplied rule blocks that kind of attempt |
| `burst` | Maximum whole tokens saved at each level, 1–3600. Zero or omission selects 10 |
| Omitted rule | Use the original shared per-minute budget for that kind |

Credit starts empty, accumulates exactly and never grows with idle time.
At 5% the twentieth primary can fund the first hedge. Saving credit
permits short bursts, so the percentage bounds cumulative traffic from
startup under unchanged rules. It is not a rolling time window.
Each configured rule replaces the per-minute cap for its kind, including
the ten-token destination cap. Retry and hedge percentages add together.
The example allows at most 15 extra attempts per 100 primaries starting
from empty balances. Replay safety, attempt limits, deadlines, circuit
breakers and concurrency checks still apply.

To change only hedging from Go, read the current rules before editing.

```go
rev, budgets := m.RelativeBudgets()
budgets.Hedge = &egress.RelativeBudget{Percent: 5, Burst: 2}
if err := m.ApplyRelativeBudgets(rev, budgets); err != nil {
    return err
}
```

[ApplyRelativeBudgets](https://pkg.go.dev/github.com/andhash/svcframe-runtime/egress#Manager.ApplyRelativeBudgets)
replaces both rules. Set one pointer to `nil` to restore its fixed budget,
or apply `egress.RelativeBudgets{}` to restore both. Before downgrading to
v0.4.0 or earlier, remove `relative_budgets` from the saved settings.
See [control updates](control.md#wire-contract) for JSON replacement rules.

## Configure limits and recovery

Zero selects the default for the request limits and policy timeouts below.
The deadline covers slot waits, attempts and backoff. An earlier parent
deadline still wins. Replay-safe failover can shorten an individual
attempt to reserve time for another address.

If `deadline_ms` expires after the request was written and before response
headers arrive, `Run` returns `context.DeadlineExceeded` and records a
`response_timeout` route failure. There is no time left for a retry.
With the default failure threshold, two consecutive such failures open
the circuit. A subsequent call with no eligible route returns `ErrOpen`.

Cancellation or expiry of the parent context does not penalize the route.
The same applies when the policy deadline expires while waiting for a slot,
before the request is written or while reading the body after headers.

The HTTP transport can also queue requests when `MaxConnsPerHost` is
lower than the manager's parallelism limit. If a failover attempt or
`http.Client.Timeout` expires in that queue, `Run` returns the timeout.
The wait leaves route counters and health unchanged and does not trigger
a retry or a switch to another source IP. A timeout waiting for response
headers after a successful write still counts as a route failure.

| Scope | JSON field | Default | Accepted values |
| --- | --- | --- | --- |
| Config | `retries_per_minute` | 60 | 1–3600 |
| Config | `max_parallel_per_host` | 8 | 1–128 |
| Policy | `deadline_ms` | 8000 | 50–120000 |
| Policy | `connect_timeout_ms` | Smaller of 2000 and `deadline_ms` | 10 through `deadline_ms` |
| Policy | `max_attempts` | 1 or 2 by mode | 1–6, including the first attempt |
| Policy → `circuit_breaker` | `failure_threshold` | 2 | 1–100 |
| Policy → `circuit_breaker` | `recovery_threshold` | 2 | 1–10 |
| Policy → `circuit_breaker` | `cooldown_seconds` | 30 | 1 through `max_cooldown_seconds` |
| Policy → `circuit_breaker` | `max_cooldown_seconds` | 1800 | `cooldown_seconds` through 86400 |

Omit `circuit_breaker` for all defaults. If you override any threshold
or cooldown, supply **all four** fields. The defaults apply to the
all-zero breaker as a unit.

- By default, retry tokens refill at the configured rate for the manager and at most
  10 per minute per destination. First attempts use no retry tokens.
- A destination is a lowercase hostname plus port. Policies share its
  parallelism limit. Pass a shared, buffered `chan struct{}` as
  `Options.Slots` to impose another concurrency limit across operations.
- Route health is shared by destination and source IP. A `closed` route
  accepts traffic. Enough link failures open the circuit for a bounded,
  exponentially increasing cooldown with jitter. Once eligible, a
  `half_open` route accepts one probe from live traffic at a time.
  Successful probes separated by cooldowns close the circuit at the
  recovery threshold. There is no background polling.

Limits and route health are shared across live configuration updates.
See [what survives a live update](control.md#what-survives-a-live-update)
for details on queued attempts, rate changes and address replacement.

## Bounded queues and load shedding

The host FIFO holds attempts waiting for a concurrency slot. By default
there is no queue size cap or extra timer. Set the optional `admission`
object in the settings file or use [Manager.ApplyAdmission](https://pkg.go.dev/github.com/andhash/svcframe-runtime/egress#Manager.ApplyAdmission).

```json
{
  "enabled": true,
  "policies": {"catalog": {"mode": "system", "max_attempts": 2}},
  "max_parallel_per_host": 4,
  "admission": {
    "max_queued_per_host": 12,
    "max_queued": 100,
    "max_queue_wait_ms": 75,
    "idle_ttl_seconds": 300
  }
}
```

If 100 calls arrive at one idle destination before any finish, four
acquire slots, twelve queue and the other 84 receive `ErrQueueFull`.
The host and port share one FIFO across all policies and source addresses.
The global cap applies to the sum of those queues.

| Field | Allowed values | Effect |
| --- | --- | --- |
| `max_queued_per_host` | 0–1000000 | Maximum FIFO depth per destination |
| `max_queued` | 0–1000000 | Maximum total FIFO depth |
| `max_queue_wait_ms` | 0–120000 | Combined slot wait per attempt |
| `shed_when_busy` | Boolean | Reject immediately if either slot is unavailable |
| `idle_ttl_seconds` | 0–604800 | Reclaim idle destinations after this many seconds |

Zero disables each numeric setting independently. Use `"shed_when_busy": true`
with all three queue limits at zero. It can be combined with idle expiry.
Queue depth excludes running attempts and attempts that already hold a host
slot while waiting for `Options.Slots`. The wait timer covers both stages.
It finishes before the callback and excludes retry backoff and the HTTP
transport's connection queue. An earlier caller or policy deadline wins.

Use `errors.Is(err, egress.ErrOverloaded)` to handle both local rejection
errors. `ErrQueueFull` indicates a full queue or immediate shedding.
`ErrQueueTimeout` means the configured wait elapsed. Avoid immediately
retrying these errors. A shed attempt runs no callback and leaves the
breaker, AIMD feedback and retry balances unchanged. On a shed sequential
retry, `errors.Is` also matches the previous attempt's error. A speculative
hedge still requires immediate capacity and never joins the FIFO.

`m.AdmissionStats()` reports live `Destinations` and `Waiting`. The cumulative
`Rejected`, `TimedOut` and `Evicted` counters survive configuration changes
and reset on restart. Caller cancellation and operation deadlines do not
count as shedding. New queue settings apply to new admission decisions.
Existing waiters keep their positions and original wait deadlines.

## Idle destination expiry

The manager tracks up to 512 host and port pairs. With `idle_ttl_seconds`
enabled, the clock starts when the last operation exits. Requests in a
queue, waiting for an application slot, sleeping between retries or running
a hedge keep their destination alive across configuration updates.
Enabling expiry starts the idle clock for already inactive destinations.
Changing a positive TTL keeps elapsed idle time.

New operations reclaim expired entries before checking the 512 limit.
`View`, `Metrics`, `AdaptiveLimits`, `ServiceCircuits`, `AdmissionStats` and control reads also trigger
cleanup. There is no background timer. An active breaker cooldown delays
eviction until its end. If no entry can be reclaimed, a new destination
still returns `ErrBusy`.

Eviction drops that destination's service circuit, routes, active selections, failure windows,
learned concurrency and local budgets. A returning host starts with fresh
state, including a full per-minute bucket and empty relative credit.
Global budgets, counters and recent events survive. Choose a TTL long
enough to retain the history your service needs. Idle HTTP connections
follow the transport's own settings.

To restore the legacy behavior, apply `egress.AdmissionConfig{}` or send
`"admission": {}` in a [full control update](control.md#wire-contract).
Clear the field before rolling a saved file back to v0.4.x.

## Adaptive concurrency

The default is a fixed `max_parallel_per_host`. Enable additive increase
and multiplicative decrease (AIMD) to reduce concurrency when a destination
is overloaded and restore it gradually as requests succeed. One rule
applies to the manager. Each host and port learns its own limit across
policies, source IPs and retries.

```json
{
  "enabled": true,
  "policies": {"catalog": {"mode": "system"}},
  "max_parallel_per_host": 8,
  "aimd": {"enabled": true, "success_threshold": 2, "target_latency_ms": 500}
}
```

The limit starts at eight. A `429` reduces it to four. Two successful
attempts taking at most 500 ms each raise it to five. A subsequent `503`
reduces it to two. Requests already admitted can finish. The FIFO queue
resumes when there is room.

| Field under `aimd` | Default | Meaning |
| --- | --- | --- |
| `enabled` | `false` | Enable adaptation for all destinations |
| `min_limit` | 1 | Floor from 1 through `max_parallel_per_host` |
| `success_threshold` | 10 | Successful attempts per extra slot, 1–10000 |
| `decrease_percent` | 50 | Percentage removed on overload, 1–99. Round the remaining limit down |
| `target_latency_ms` | 0 | Optional threshold for slow successes, 1–120000 ms. Zero disables it |

Zero selects the default for each numeric field. Each completed attempt
can affect the limit independently of the retry decision.

- HTTP `408`, `429`, `503` and `504`, connect and response timeouts, and
  successes slower than the optional threshold reduce the limit and clear
  the success count. A reduction discards further feedback from attempts
  already running, so one burst of timeouts cuts the limit once.
- A success within the target counts toward the next increase. The timer
  covers the callback, including HTTP transport and body processing. It
  excludes the manager's queue, `Options.Slots` wait and retry backoff.
- Other results leave the limit and success count unchanged. These include
  application failures, caller cancellation and timeouts waiting for a
  connection in `net/http`. HTTP overload responses affect concurrency
  independently of route health and do not trigger IP rotation.

To enable the same rule on an existing manager in Go, use
[Manager.ApplyConfiguration](https://pkg.go.dev/github.com/andhash/svcframe-runtime/egress#Manager.ApplyConfiguration).

```go
rev, c := m.Configuration()
c.Parallel = 8
c.AIMD = egress.AIMDConfig{Enabled: true, SuccessThreshold: 2, TargetLatencyMS: 500}
if err := m.ApplyConfiguration(rev, c); err != nil {
    return err
}
```

Inspect `m.AdaptiveLimits()` or `adaptive_limits` in [GET /egress](control.md#wire-contract)
for each host's limit, admitted attempts and queue depth. Only configuration
changes affect the revision. To restore fixed limits, apply a fresh snapshot
with `c.AIMD = egress.AIMDConfig{}`. Before downgrading to v0.2.x or earlier,
ensure the saved file omits `aimd` so the older strict JSON decoder accepts it.

## Faster AIMD recovery

From v0.6.0, `aimd_recovery` can shorten the initial climb after a
destination loses capacity. Use this when the queue can time out before
ordinary AIMD has reopened enough slots. Keep the ordinary threshold
for the final approach to the old limit.

```json
{
  "enabled": true,
  "policies": {"catalog": {"mode": "system"}},
  "max_parallel_per_host": 16,
  "aimd": {"enabled": true},
  "aimd_recovery": {"enabled": true, "success_threshold": 2, "cooldown_ms": 1000}
}
```

| Field under `aimd_recovery` | Default | Meaning |
| --- | --- | --- |
| `enabled` | `false` | Enable the faster phase when AIMD is active |
| `success_threshold` | 2 | Successful attempts per extra slot in the faster phase, 1–10000. The smaller of this and the ordinary threshold applies |
| `cooldown_ms` | 1000 | Use ordinary growth for this long after a relapse, 1–120000 ms |

Zero selects the numeric default. An enabled recovery rule can be saved
while AIMD is off. It has no effect on a fixed concurrency limit.

**How the limit changes.** Suppose a series of `503` responses drives the
limit from 16 to 8, 4, 2 and 1. The manager remembers 16 across these
reductions. The faster phase ends at the midpoint of 1 and 16 rounded
down to 8. Fourteen successful attempts restore seven slots. The next 80
restore the last eight at the ordinary threshold. A single drop from 16
to 8 instead allows faster growth up to 12. One lost slot always uses
ordinary growth. No new request is sent to probe capacity.

**If overload returns.** Any successful attempt below the remembered
limit counts as progress, even before a slot is added. An overload signal
after progress applies the usual multiplicative decrease and clears
partial credit immediately. Further overload during cooldown restarts
the interval, including at the floor. Successes still count toward
ordinary growth. At expiry the next success uses the faster threshold
only below the new midpoint. The success count carries over, and each
success adds at most one slot. Overload without intervening success on
the initial descent does not start a cooldown. Neutral outcomes and late
feedback from before a reduction cannot start or extend it.

Reaching the remembered limit ends that recovery episode. Any active
cooldown is still honored. Each destination has independent state.
Admission, deadlines, retry and hedge budgets, and breaker rules keep
their existing behavior. Use `AdaptiveLimits` and the existing AIMD
adjustment and queue metrics to watch for overload during recovery.

To change only this rule on a running manager with AIMD enabled, use
the revision returned by `AIMDRecovery`.

```go
rev, recovery := m.AIMDRecovery()
recovery.Enabled = true
if err := m.ApplyAIMDRecovery(rev, recovery); err != nil {
    return err
}
```

An actual edit to AIMD, recovery or the ceiling resets partial credit
and recovery history. Learned limits stay within the new bounds.
Unrelated edits preserve the recovery episode. A restart or idle
eviction discards it. See the [control contract](control.md#wire-contract)
for atomic updates to both rules. To return to ordinary AIMD, apply
`egress.AIMDRecoveryConfig{}` or send `"aimd_recovery": {}` in a full
PUT. Clear the field before rolling a saved file back to v0.5.x.

## Sliding failure windows

The default breaker uses `failure_threshold`. To catch intermittent
failures, add an entry in the top-level `failure_windows` map for an
existing policy. The following file enables a window for `catalog` only.

```json
{
  "enabled": true,
  "policies": {
    "catalog": {"mode": "system"},
    "billing": {"mode": "system"}
  },
  "failure_windows": {
    "catalog": {"size": 100, "seconds": 30, "min_samples": 20, "failure_percent": 50}
  }
}
```

For each destination and source IP, `catalog` retains the last 100
eligible attempts younger than 30 seconds. Once at least 20 remain,
the circuit opens when at least half failed. Ten failures in twenty
observations meet this threshold even if successes alternate with failures.
The comparison uses exact counts, with no percentage rounding.

| Field | Range | Meaning |
| --- | --- | --- |
| `size` | 1–1024 | Maximum eligible attempts retained per policy and route |
| `seconds` | 0–86400 | Optional age limit. Zero or omission uses count only |
| `min_samples` | 1–`size` | Minimum sample before evaluating the rate |
| `failure_percent` | 1–100 | Inclusive threshold for opening the circuit |

Attempts enter the window in completion order while the route is closed.
Each successful attempt or network route failure contributes one sample.
Cancellation, waiting for a connection, HTTP error statuses and application
errors contribute none. A success that completes the minimum sample can
open the circuit for subsequent calls. The successful result still returns
to the caller. Look for `open_failure_rate` in `View.Events`.

Each policy calculates its own rate, even when two policies use the same
source. An open circuit protects that physical route across policies.
The window replaces only the opening threshold. Recovery probes and
cooldowns still follow `circuit_breaker`. After recovery, sampling starts
from an empty window. Live edits to other settings preserve the sample.

To enable the same window on an existing policy in Go, use
[Manager.ApplySettings](https://pkg.go.dev/github.com/andhash/svcframe-runtime/egress#Manager.ApplySettings).

```go
rev, settings := m.Settings()
settings.FailureWindows["catalog"] = egress.FailureWindow{
    Size: 100, Seconds: 30, MinSamples: 20, FailurePercent: 50,
}
if err := m.ApplySettings(rev, settings); err != nil {
    return err
}
```

To restore the consecutive-failure rule, fetch a fresh snapshot, call
`delete(settings.FailureWindows, "catalog")` and apply it. Before rolling
back to v0.1.x, clear all window entries so the older strict JSON decoder
can load the file.

## Service-level circuit breaker

A destination can return persistent HTTP errors over a healthy connection.
From v0.7.0, enable `service_breaker` at the top level of the egress file
to pause traffic across **all policies and source IPs** for that lowercase
host and effective port. Paths and query parameters share a circuit.
Use separate managers if unrelated APIs on one host need isolation.
The option is off by default and works independently of AIMD.

```json
{
  "enabled": true,
  "policies": {"catalog": {"mode": "system", "max_attempts": 2}},
  "service_breaker": {
    "enabled": true,
    "failure_threshold": 5,
    "recovery_threshold": 1,
    "cooldown_ms": 1000,
    "max_cooldown_ms": 30000
  }
}
```

| Field in `service_breaker` | Default | Meaning |
| --- | --- | --- |
| `enabled` | false | Enable HTTP circuit breaking |
| `failure_threshold` | 5 | Consecutive eligible failures to open, 1–10000 |
| `recovery_threshold` | 1 | Successful probes to close, 1–100 |
| `cooldown_ms` | 1000 | First pause, 1–86400000 ms |
| `max_cooldown_ms` | Larger of 30000 and `cooldown_ms` | Cap between `cooldown_ms` and 86400000 ms |
| `jitter_percent` | 0 | Reduce each pause by a uniformly random fraction up to this percentage, 0–50 |
| `include_408`, `include_429` | false | Also count the corresponding status. Enable only if it signals a destination-wide failure |
| `window` | disabled | A [sliding window](#sliding-failure-windows) over HTTP outcomes, replacing `failure_threshold` |

For example, set `"window":{"size":100,"seconds":30,"min_samples":20,"failure_percent":50}`
inside `service_breaker` to open when half the eligible attempts fail.
A successful response can complete the minimum sample. The caller still
receives its result. A fresh sample starts after recovery.

1. In `closed`, every managed `Do` returning 500–599 counts, including
   retries and completed hedges, even when the callback returns nil. A
   2xx response with a successful callback breaks the streak. Other
   statuses, application errors on 2xx, cancellations, canceled losing
   copies and attempts without an HTTP response are neutral. Keep checking
   status in the callback. A nil return still ends the operation successfully.
2. When the threshold is reached, the destination becomes `open`.
   New operations return `egress.ErrServiceOpen` before queueing. Pending
   slot waits and retry backoff on the circuit are interrupted. A blocked
   retry returns the previous error without spending a retry token.
   Already executing callbacks can finish. Late results cannot undo the trip.
   No new speculative copy starts while the circuit is open.
3. After the cooldown, one live primary on an eligible route becomes
   the `half_open` probe. Other operations fail fast while it runs.
   Probes use normal capacity and deadlines, without retries or hedging.
   A neutral result releases the probe for another call. Successful probes
   can follow immediately until the recovery threshold is met. A failure
   reopens the circuit and doubles the backoff. A longer `Retry-After` on
   the triggering error can extend the pause up to `max_cooldown_ms`.
   Short pauses detect recovery sooner at the cost of more probes.

From v0.7.1, pending waits follow the destination across live changes to
`service_breaker`. Replacing, enabling or disabling the rule alone leaves
waiters in place. The next opening interrupts the destination FIFO,
`Options.Slots` waits and retry delays (including `Retry-After`), even
for calls that started while the breaker was disabled. Results of attempts
already running under a replaced rule cannot trip the new circuit.

When outages recur at regular intervals, a fixed schedule can keep probes
in the unavailable phase. Set `"jitter_percent":50` to spread probes.
A nominal pause of 1 s then lasts between 500 ms and 1 s. Each draw is
independent. The next exponential step uses the nominal pause. Jitter
never shortens the capped `Retry-After` delay.

Use `m.ServiceCircuits()` to see states, next probe times, failures,
openings, probes and first-attempt rejections. Route metrics and `ErrOpen`
still describe network paths. HTTP failures alone never cause failover.
AIMD still observes admitted attempts. A service rejection has no AIMD
feedback. See the [control API](control.md#wire-contract) for live updates.

```go
rev, rule := m.ServiceBreaker()
rule.Enabled = true
rule.FailureThreshold = 5
if err := m.ApplyServiceBreaker(rev, rule); err != nil {
    return err
}
```

Run the [loopback example](../egress/example_test.go) with
`go test -run '^ExampleManager_ApplyServiceBreaker$' -v ./egress`.
To disable the rule before downgrading to v0.6.x or earlier, apply
`egress.ServiceBreakerConfig{}` or send `"service_breaker":{}` in a
full control update.

## HTTP client requirements

Use nil for `http.DefaultClient` or reuse a client backed by a standard
`*http.Transport`. The manager clones the transport, replaces
`DialContext` and pools connections by base transport, source and connect
timeout. Custom round trippers and `DialTLS` or `DialTLSContext` hooks
are rejected. Bound policies require direct connections and reject a
proxy selected for the request.

Use the same URL for `Run` and the request. The manager checks the
hostname and effective port. It only follows redirects from a GET within
the same scheme and destination, up to four redirects, subject to your
client's `CheckRedirect`. Check the returned status for unfollowed redirects.

For `ErrPolicy`, `ErrOpen`, `ErrServiceOpen`, `ErrBusy` or suppressed retries, see
[diagnosing an operation](control.md#diagnose-an-operation).
