// SPDX-License-Identifier: Apache-2.0

package telemetry

import (
	"context"
	"errors"
	"time"

	"github.com/andhash/svcframe-runtime/egress"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const egressPrefix = "svcframe.egress."

// metricGroup collects the instruments for one callback. A failed
// instrument creation prevents registration of a partial snapshot.
type metricGroup struct {
	meter metric.Meter
	all   []metric.Observable
	err   error
}

func (g *metricGroup) gauge(name, description string) metric.Int64ObservableGauge {
	if g.err != nil {
		return nil
	}
	var gauge metric.Int64ObservableGauge
	gauge, g.err = g.meter.Int64ObservableGauge(egressPrefix+name, metric.WithDescription(description))
	g.all = append(g.all, gauge)
	return gauge
}

func (g *metricGroup) decimal(name, description string, opts ...metric.Float64ObservableGaugeOption) metric.Float64ObservableGauge {
	if g.err != nil {
		return nil
	}
	var gauge metric.Float64ObservableGauge
	gauge, g.err = g.meter.Float64ObservableGauge(egressPrefix+name, append(opts, metric.WithDescription(description))...)
	g.all = append(g.all, gauge)
	return gauge
}

func (g *metricGroup) counter(name, description string) metric.Int64ObservableCounter {
	if g.err != nil {
		return nil
	}
	var counter metric.Int64ObservableCounter
	counter, g.err = g.meter.Int64ObservableCounter(egressPrefix+name, metric.WithDescription(description))
	g.all = append(g.all, counter)
	return counter
}

func label(key, value string) metric.ObserveOption {
	return metric.WithAttributeSet(attribute.NewSet(attribute.String(key, value)))
}

func flag(enabled bool) int64 {
	if enabled {
		return 1
	}
	return 0
}

type budgetLabels struct {
	kind, fixed, relative metric.ObserveOption
}

func newBudgetLabels(kind string) budgetLabels {
	mode := func(value string) metric.ObserveOption {
		return metric.WithAttributeSet(attribute.NewSet(attribute.String("kind", kind), attribute.String("mode", value)))
	}
	return budgetLabels{label("kind", kind), mode("fixed"), mode("relative")}
}

// ObserveEgress exports route and service circuits, recovery probes, AIMD,
// hedging, budgets, queueing, load shedding and idle expiry. Each collection
// reads [egress.Manager.MetricsWithRecovery] once, including operations outside
// [Instrumentation.Run]. No destination, policy or address becomes an attribute.
// The queue wait histogram records actual waits while registered. Unregister
// stops new recordings. The provider may retain previous histogram samples.
//
// Register once per meter and call Unregister before replacing the manager.
// Fixed retry and hedge budgets report the same shared balance.
func (i *Instrumentation) ObserveEgress(manager *egress.Manager) (metric.Registration, error) {
	if manager == nil {
		return nil, errors.New("telemetry: nil egress manager")
	}
	g := metricGroup{meter: i.meter}
	observeRecovery := g.recovery()
	routes := g.gauge("routes", "Current outbound routes by circuit breaker state.")
	suppressed := g.counter("suppressed_retries", "Retries and hedges denied by the manager or destination budget.")
	destinations := g.gauge("destinations", "Destinations retained by the manager.")
	inFlight := g.gauge("in_flight", "Occupied destination slots, including waits for application slots.")

	enabled := g.gauge("aimd.enabled", "Whether adaptive concurrency is enabled.")
	limit := g.gauge("aimd.limit", "Minimum, maximum and sum of current AIMD concurrency limits across destinations.")
	limited := g.gauge("aimd.limited_destinations", "Destinations with an AIMD limit below the configured ceiling.")
	adjustments := g.counter("aimd.adjustments", "Changes to destination limits from AIMD feedback.")

	started := g.counter("hedges.started", "Speculative attempts started.")
	won := g.counter("hedges.won", "Speculative attempts that won the race.")
	spent := g.counter("budget.spent", "Tokens charged for additional attempts.")
	denied := g.counter("budget.denied", "Additional attempts refused by either budget level.")
	available := g.decimal("budget.available", "Manager tokens available, including fractional credit. Fixed balances are shared.")
	capacity := g.gauge("budget.capacity", "Maximum manager tokens. Fixed capacity is shared.")
	exhausted := g.gauge("budget.exhausted_destinations", "Destinations with less than one local token.")
	ratio := g.decimal("budget.ratio", "Configured relative credit per admitted primary attempt.")

	waiting := g.gauge("queue.waiting", "Current FIFO waiters for destination slots.")
	queueLimit := g.gauge("queue.limit", "Maximum FIFO waiters by scope. Zero disables the bound.")
	waitLimit := g.decimal("queue.wait_limit", "Configured slot wait timeout. Zero disables this timeout.", metric.WithUnit("s"))
	shed := g.gauge("shed_when_busy", "Whether attempts requiring a wait are rejected immediately.")
	rejected := g.counter("load_shed", "Attempts rejected locally by queue capacity, immediate shedding or queue timeout.")
	ttl := g.decimal("idle_ttl", "Idle destination lifetime. Zero disables expiry.", metric.WithUnit("s"))
	evictions := g.counter("evictions", "Idle destinations removed after expiry.")
	if g.err != nil {
		return nil, g.err
	}

	waitDuration, err := i.meter.Float64Histogram(egressPrefix+"queue.wait_duration",
		metric.WithDescription("Combined destination and application slot wait per blocked attempt."),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(.0001, .00025, .0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120))
	if err != nil {
		return nil, err
	}

	closed, open, halfOpen := label("state", "closed"), label("state", "open"), label("state", "half_open")
	minimum, maximum, sum := label("stat", "min"), label("stat", "max"), label("stat", "sum")
	increase, decrease := label("direction", "increase"), label("direction", "decrease")
	retry, hedge := newBudgetLabels("retry"), newBudgetLabels("hedge")
	global, local := label("scope", "manager"), label("scope", "destination")
	full, timeout := label("reason", "queue_full"), label("reason", "queue_timeout")

	observeBudget := func(o metric.Observer, b egress.BudgetMetrics, labels budgetLabels) {
		// Totals span configuration changes. Only gauges describe a current mode.
		o.ObserveInt64(spent, int64(b.Spent), labels.kind)
		o.ObserveInt64(denied, int64(b.Denied), labels.kind)
		attrs := labels.fixed
		if b.Relative {
			attrs = labels.relative
			o.ObserveFloat64(ratio, float64(b.Percent)/100, attrs)
		}
		o.ObserveFloat64(available, b.Available, attrs)
		o.ObserveInt64(capacity, int64(b.Capacity), attrs)
		o.ObserveInt64(exhausted, int64(b.ExhaustedDestinations), attrs)
	}
	reg, err := i.meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		v := manager.MetricsWithRecovery()
		observeRecovery(o, &v)
		o.ObserveInt64(routes, int64(v.Closed), closed)
		o.ObserveInt64(routes, int64(v.Open), open)
		o.ObserveInt64(routes, int64(v.HalfOpen), halfOpen)
		o.ObserveInt64(suppressed, int64(v.RetryBudget.Denied+v.HedgeBudget.Denied))
		o.ObserveInt64(destinations, int64(v.Load.Destinations))
		o.ObserveInt64(inFlight, int64(v.InFlight))

		o.ObserveInt64(enabled, flag(v.AIMDEnabled))
		o.ObserveInt64(limit, int64(v.MinLimit), minimum)
		o.ObserveInt64(limit, int64(v.MaxLimit), maximum)
		o.ObserveInt64(limit, int64(v.TotalLimit), sum)
		o.ObserveInt64(limited, int64(v.LimitedDestinations))
		o.ObserveInt64(adjustments, int64(v.Increases), increase)
		o.ObserveInt64(adjustments, int64(v.Decreases), decrease)

		o.ObserveInt64(started, int64(v.Hedges.Started))
		o.ObserveInt64(won, int64(v.Hedges.Won))
		observeBudget(o, v.RetryBudget, retry)
		observeBudget(o, v.HedgeBudget, hedge)

		a := v.Admission
		o.ObserveInt64(waiting, int64(v.Load.Waiting))
		o.ObserveInt64(queueLimit, int64(a.MaxQueued), global)
		o.ObserveInt64(queueLimit, int64(a.MaxQueuedPerHost), local)
		o.ObserveFloat64(waitLimit, float64(a.MaxQueueWaitMS)/1000)
		o.ObserveInt64(shed, flag(a.ShedWhenBusy))
		o.ObserveInt64(rejected, int64(v.Load.Rejected), full)
		o.ObserveInt64(rejected, int64(v.Load.TimedOut), timeout)
		o.ObserveFloat64(ttl, float64(a.IdleTTLSeconds))
		o.ObserveInt64(evictions, int64(v.Load.Evicted))
		return nil
	}, g.all...)
	if err != nil {
		return nil, err
	}
	// Record once at admission, independent of the number of readers.
	stop := manager.ObserveQueueWait(func(ctx context.Context, d time.Duration, err error) {
		result := "acquired"
		if err != nil {
			result = classify(err)
		}
		waitDuration.Record(ctx, d.Seconds(), metric.WithAttributes(attribute.String("outcome", result)))
	})
	return &egressRegistration{Registration: reg, stop: stop}, nil
}

type egressRegistration struct {
	metric.Registration
	stop func()
}

func (r *egressRegistration) Unregister() error {
	r.stop()
	return r.Registration.Unregister()
}
