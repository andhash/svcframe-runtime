# Manage policies over a Unix socket

[README](../README.md) · [Outbound policies](egress.md) · [Control example](../examples/control/main.go)

A service owns its `egress.Manager`. Use `View` and `Apply` directly from
Go, or call `Listen` to let a local process inspect and update the same
manager over HTTP. The service continues using its current configuration
when the controller disconnects.

## Try a live update

This walkthrough uses a Unix host, Go, `curl` with Unix socket support
and `jq`. The [example](../examples/control/main.go) serves the control API
without making outbound requests. Start it from the repository root in
a fresh directory.

```sh
dir=$(mktemp -d /tmp/svcframe.XXXXXX)
printf 'socket=%s/control.sock\n' "$dir"
go run ./examples/control "$dir"
```

Copy the printed `socket=...` assignment into a second terminal. Once
the server logs `Listening`, read its initial state.

```sh
url=http://localhost/egress
view=$(curl --noproxy '*' -fsS --unix-socket "$socket" "$url")
printf '%s\n' "$view" | jq '{revision, config, local_ips}'
```

The fresh configuration has `enabled: false`. Enable a system policy using
the revision you just read. The request keeps existing configuration
fields and discards read-only diagnostics.

```sh
update=$(printf '%s\n' "$view" | jq '{
  revision,
  config: (.config | .enabled = true | .policies.catalog = {mode: "system"})
}')
curl --noproxy '*' -sS --unix-socket "$socket" -X PUT \
  -H 'Content-Type: application/json' --data-binary "$update" "$url" |
  jq '{revision, policy: .config.policies.catalog, error}'
```

The response contains a new revision and a policy with defaults filled
in, including `deadline_ms: 8000` and `max_attempts: 1`. Send the **same**
update again to simulate a stale editor.

```sh
curl --noproxy '*' -isS --unix-socket "$socket" -X PUT \
  -H 'Content-Type: application/json' --data-binary "$update" "$url"
```

Expect `409 Conflict` and `{"error":"egress_changed"}`. The first update
is still active. Press **Ctrl+C** in the first terminal, restart with
`go run ./examples/control "$dir"` and repeat the GET. The saved policy
and revision survive the restart. Stop the example with **Ctrl+C**.

## Wire contract

| Method and path | Request | Success |
| --- | --- | --- |
| `GET /egress` | No body | `200` and the current `View` |
| `PUT /egress` | One `Update` JSON object containing `revision` and the full `config` | `200` and the resulting `View` |

Both responses use `application/json` and `Cache-Control: no-store`.
The PUT body has a 64 KiB limit including the wrapper. Unknown struct
fields and additional JSON values are rejected.

**PUT replaces the base configuration.** Keep the revision and config
from the same GET. Edit that config and submit both fields. Omitted
policies can disappear. A normalized configuration identical to the
current one leaves its revision unchanged. Treat the revision as an opaque
string, independent of the application's `Runtime.Revision`.

From v0.2.0, `config.failure_windows` optionally contains
[failure windows](egress.md#sliding-failure-windows) keyed by policy.
An omitted map preserves windows for retained policies so existing clients
can still edit limits. A supplied object replaces the map. Send `{}` to
disable all windows. A window for an unknown policy returns `400`.
Window settings participate in the revision. The field is absent from
responses and saved files when no windows are enabled.

From v0.3.0, `config.aimd` controls [adaptive concurrency](egress.md#adaptive-concurrency).
Omit it on PUT to preserve the rule, supply `{"enabled":true}` to enable
defaults, or supply `{}` to restore fixed limits. A supplied object replaces
the whole rule. The normalized rule participates in the revision. When
enabled, responses include a read-only `adaptive_limits` array once the
manager has seen traffic. Each row has `host`, `limit`, `in_flight` and
`waiting`. Exclude these diagnostics from PUT. With fixed limits both
`aimd` and `adaptive_limits` are omitted.

From v0.4.1, `config.relative_budgets` optionally sets separate
[retry and hedge budgets](egress.md#relative-budgets). Omit the field on
PUT to preserve both rules. Supplying an object replaces the entire pair.
An omitted kind reverts to the shared fixed budget. For example,
`{"hedge":{"percent":0}}` blocks hedges and selects fixed retries.
Send `"relative_budgets": {}` to restore both fixed budgets. GET and saved
files omit the field in that mode. Only the rules enter the revision.

From v0.5.0, `config.admission` controls [queue limits, load shedding](egress.md#bounded-queues-and-load-shedding)
and [idle destination expiry](egress.md#idle-destination-expiry). Omission
on PUT preserves all five settings. A supplied object replaces them. Send
`"admission": {}` to restore the original behavior and omit the field from
saved files. While enabled, responses include read-only `admission_stats`
with live `destinations` and `waiting` counts and cumulative `rejected`,
`timed_out` and `evicted` counts. These do not enter the revision.

From v0.6.0, `config.aimd_recovery` optionally enables
[faster recovery](egress.md#faster-aimd-recovery). Include `"aimd":{"enabled":true}`
and `"aimd_recovery":{"enabled":true}` in the same full PUT to turn on
both defaults atomically. Omission preserves each rule independently.
Supplying an object replaces the corresponding rule. A recovery rule
remains configured while AIMD is disabled. Send `"aimd_recovery":{}`
to clear it and omit it from the saved file and GET response. The
normalized rule enters the revision. Live credit and cooldown do not.

From v0.7.0, `config.service_breaker` controls the
[service-level circuit breaker](egress.md#service-level-circuit-breaker).
Omission preserves the rule. Supply an object to replace it or `{}` to
disable it. `m.ServiceBreaker()` and `m.ApplyServiceBreaker(rev, rule)`
use the same revision. Changing the normalized rule resets HTTP circuits.
Other updates preserve HTTP health, cooldowns and running probes.
As of v0.7.1, changing the rule leaves existing waits in place.
If the updated circuit opens, it interrupts FIFO and application slot
waits, retry backoff and `Retry-After` for that destination.
The read-only `service_circuits` array reports `host`, `state`, `retry_at`
when applicable, `probing`, `openings`, `probes`, `rejected`, `failures`
and `last_failure_status` when present. It is omitted when empty.
These process-local values never enter the saved file or revision.

| HTTP status | JSON `error` | What to check |
| --- | --- | --- |
| `400` | `invalid_egress` | Check the JSON shape, size, [policy limits](egress.md#configure-limits-and-recovery) and assigned local IPs. |
| `409` | `egress_changed` | Fetch a fresh view and reconcile your edit with the current configuration. |
| `409` | `egress_in_use` | Move application bindings off the affected policies before removing them or disabling egress. |
| `500` | `egress_storage` | Check the configuration directory and file permissions. The manager encountered a filesystem path error. |

## Embed the manager

- `egress.Open("", used)` stores settings in memory. A non-empty path
  points to a JSON [settings file](egress.md#choose-a-source-address).
  A missing file starts with an empty disabled configuration. Create
  the parent directory before saving. An invalid existing file makes
  `Open` fail.
- `Open` allows interfaces to come up after startup. `Apply` verifies
  that enabled IPs are assigned locally. A bound route never silently
  falls back to system routing.
- `m.Apply(view.Revision, config)` checks for a stale revision
  (`ErrConflict`) and keeps existing windows for retained policies.
  Use `m.Settings()` and `m.ApplySettings(rev, settings)` to edit windows.
  Both APIs preserve AIMD. Use `m.Configuration()` and
  `m.ApplyConfiguration(rev, config)` to edit AIMD. All three APIs preserve
  recovery settings and relative budgets. Use `m.AIMDRecovery()` and
  `m.ApplyAIMDRecovery(rev, recovery)` for recovery. Edit budgets with `m.RelativeBudgets()` and
  `m.ApplyRelativeBudgets(rev, rules)`. For a changed
  file-backed config, it writes and syncs a temporary file before renaming
  it into place and publishing the change. The file stores only settings
  and has a 64 KiB limit. Editing it externally does not reload the manager.
- The optional `used func() []string` returns policy names referenced
  by the application. `Apply` returns `ErrInUse` if the replacement
  would make a non-empty reference unavailable. For concurrent binding
  edits, call `m.GuardBindings(&mu)` once before serving and use the same
  mutex when checking and saving a new binding. `used` runs with that
  lock held and must not acquire it again.
- `m.Listen(ctx, path)` starts serving in the background. Cancel `ctx`
  to close the listener. Use an absolute socket path of at most 100
  bytes in an existing private directory, typically mode `0700`.
  Group and other permission bits must be zero. The socket is mode
  `0600`. Access relies on filesystem permissions. No bearer token is
  checked on this socket.

## Diagnose an operation

Read `m.View()` or `GET /egress`. A control-only example has no route
history. Inspect the manager that actually runs the outbound requests.

| Symptom | Interpretation and next step |
| --- | --- |
| `ErrPolicy` | Check `config.enabled` and the exact policy name. `Run` requires a name. |
| `ErrOpen` | No eligible route was available for the first attempt. Inspect `routes[].state` and `retry_at`. Recovery probes use real traffic. |
| `ErrServiceOpen` | The HTTP circuit blocks this host and port across policies. Check `service_circuits` or `m.ServiceCircuits()` for the last failure and probe time. |
| `ErrBusy` | All 512 destination entries are in use or retained. Check host selection and `admission.idle_ttl_seconds`. |
| `ErrQueueFull` | The host or global FIFO has reached its cap, or `shed_when_busy` prevented waiting. Inspect `admission_stats.rejected`. |
| `ErrQueueTimeout` | A host or application slot was unavailable within `max_queue_wait_ms`. Inspect `admission_stats.timed_out`. |
| `suppressed_retries` increases | A retry or hedge lacked a manager or destination token. Inspect `relative_budgets` and `retries_per_minute`. |
| `egress attempt endpoint mismatch` | Match the hostname and effective port passed to `Run` and make only one `Do` call per callback. |
| `bound egress cannot use a proxy` | Check the client's proxy function and environment for this URL. A bound route needs a direct connection. |

`routes` groups attempts, successes, retries and switches by destination
and source. `p95_ms` uses up to 128 recent samples. `active` records the
last selected successful source per host and policy. `events` retains up
to 100 recent transitions, including `switched`, `recovered`, `service_open`, `service_recovered` and
`configuration_changed`. Events expose destination hosts and source
addresses but omit paths, query strings, headers and bodies.

## What survives a live update

When `Apply` or `PUT /egress` changes the configuration, the manager
publishes a new revision.
In-flight operations keep their original policy, deadline and transport
pools. They share the following state with new operations.

- **Route health** follows the destination and actual source IP (or
  `system`). Renaming an alias preserves the circuit, cooldown, outstanding
  recovery probe and counters. Removing the last policy reference to a
  source drops its routes from the current view. An IP added later starts
  with fresh health. Active selections survive while the named policy
  still includes the selected source.
- **Failure windows** keep samples when the policy name, physical source
  and window settings are unchanged. Changing a window starts a new sample
  for that policy while preserving route counters and any open circuit.
  Restarting the process clears samples.
- **Concurrency** includes attempts admitted before the update. Lowering
  `max_parallel_per_host` lets existing work finish and queues new attempts
  until usage falls below the limit. With fixed limits, raising it admits
  waiting attempts immediately, up to the new limit.
- **Admission** changes affect new attempts. Existing waiters keep their
  deadlines and position. Lowering a queue limit can temporarily leave
  more waiters than the new cap. Expiration never removes an active operation.
- **AIMD** retains the learned limit, success count and recovery state on
  unrelated edits. Changing either AIMD rule or the ceiling clamps the
  current limit, resets credit and recovery state and ignores feedback from attempts already
  running. Disabling AIMD restores the fixed ceiling immediately. A restart
  starts each destination at the configured ceiling.
- **Retry budgets** and `suppressed_retries` survive updates. Changing
  `retries_per_minute` accounts for time elapsed at the previous rate and
  caps remaining credit at the new capacity. Increasing the rate does not
  grant extra tokens immediately.
- **Relative budgets** preserve fractional credit. A new percentage applies
  to future primary attempts. Lowering `burst` caps saved credit. Raising
  it adds no tokens. Removing a rule or setting its percentage to zero
  clears that kind's relative balance.

For example, adding a policy while a route is cooling down leaves its
`retry_at` unchanged. The next request still needs an eligible route.
The manager retains recent events and unexpired destinations across updates.
After a process restart, a file-backed manager reloads the configured
limits and policies. Route history and relative balances start empty.
Time-based buckets start full.
