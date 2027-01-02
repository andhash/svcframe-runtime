// SPDX-License-Identifier: Apache-2.0

package telemetry

import (
	"github.com/andhash/svcframe-runtime/egress"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Build the two bounded sets of probe attributes once per registration.
type probeLabels struct {
	scope, success, failure, neutral, canceled, discarded metric.ObserveOption
}

func newProbeLabels(scope string) probeLabels {
	result := func(outcome string) metric.ObserveOption {
		return metric.WithAttributeSet(attribute.NewSet(attribute.String("scope", scope), attribute.String("outcome", outcome)))
	}
	return probeLabels{label("scope", scope), result("success"), result("failure"), result("neutral"), result("canceled"), result("discarded")}
}

func (g *metricGroup) recovery() func(metric.Observer, *egress.RecoveryMetrics) {
	enabled := g.gauge("service_breaker.enabled", "Whether HTTP service circuit breaking is enabled.")
	circuits := g.gauge("service_breaker.circuits", "HTTP service circuits by state across destinations.")
	failures := g.counter("service_breaker.failures", "HTTP responses counted as failures by the service breaker.")
	openings := g.counter("service_breaker.openings", "Service circuit openings, including failed probes.")
	rejected := g.counter("service_breaker.rejected", "Operations refused by the service breaker before the first attempt.")
	recoveries := g.counter("service_breaker.recoveries", "Service circuits closed after successful probes.")

	probing := g.gauge("probes.in_flight", "Half-open probes currently running by circuit scope.")
	started := g.counter("probes.started", "Half-open probes started by circuit scope.")
	completed := g.counter("probes.completed", "Half-open probes completed by circuit scope and outcome.")

	recovery := g.gauge("aimd.recovery.enabled", "Whether AIMD and accelerated recovery are both enabled.")
	active := g.gauge("aimd.recovery.active", "Destinations recovering toward their previous concurrency limit.")
	accelerating := g.gauge("aimd.recovery.accelerating", "Destinations eligible for a lower AIMD success threshold.")
	cooling := g.gauge("aimd.recovery.cooling_down", "Destinations protected against repeated overload.")
	episodes := g.counter("aimd.recovery.started", "Recovery periods started after an AIMD reduction.")
	fast := g.counter("aimd.recovery.accelerated_increases", "AIMD increases using a lower recovery threshold.")
	cooldowns := g.counter("aimd.recovery.cooldowns", "Entries into AIMD recovery cooldown, excluding extensions.")
	restored := g.counter("aimd.recovery.completed", "Recoveries reaching the pre-overload limit.")

	closed, open, halfOpen := label("state", "closed"), label("state", "open"), label("state", "half_open")
	route, service := newProbeLabels("route"), newProbeLabels("service")
	probes := func(o metric.Observer, p egress.ProbeMetrics, l probeLabels) {
		o.ObserveInt64(probing, int64(p.InFlight), l.scope)
		o.ObserveInt64(started, int64(p.Started), l.scope)
		o.ObserveInt64(completed, int64(p.Succeeded), l.success)
		o.ObserveInt64(completed, int64(p.Failed), l.failure)
		o.ObserveInt64(completed, int64(p.Neutral), l.neutral)
		o.ObserveInt64(completed, int64(p.Canceled), l.canceled)
		o.ObserveInt64(completed, int64(p.Discarded), l.discarded)
	}
	return func(o metric.Observer, v *egress.RecoveryMetrics) {
		s := v.ServiceBreaker
		o.ObserveInt64(enabled, flag(s.Enabled))
		o.ObserveInt64(circuits, int64(s.Closed), closed)
		o.ObserveInt64(circuits, int64(s.Open), open)
		o.ObserveInt64(circuits, int64(s.HalfOpen), halfOpen)
		o.ObserveInt64(failures, int64(s.Failures))
		o.ObserveInt64(openings, int64(s.Openings))
		o.ObserveInt64(rejected, int64(s.Rejected))
		o.ObserveInt64(recoveries, int64(s.Recoveries))
		probes(o, s.Probes, service)
		probes(o, v.RouteProbes, route)

		a := v.AIMDRecovery
		o.ObserveInt64(recovery, flag(a.Enabled))
		o.ObserveInt64(active, int64(a.Active))
		o.ObserveInt64(accelerating, int64(a.Accelerating))
		o.ObserveInt64(cooling, int64(a.CoolingDown))
		o.ObserveInt64(episodes, int64(a.Started))
		o.ObserveInt64(fast, int64(a.AcceleratedIncreases))
		o.ObserveInt64(cooldowns, int64(a.Cooldowns))
		o.ObserveInt64(restored, int64(a.Completed))
	}
}
