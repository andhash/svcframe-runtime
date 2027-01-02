// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"context"
	"errors"
	"time"
)

// HedgeStats counts speculative attempts across all destinations. Started
// includes copies later canceled by the primary. Won counts copies whose
// result was selected. Both counters survive live configuration updates.
type HedgeStats struct {
	Started uint64
	Won     uint64
}

// HedgeStats returns a snapshot of the manager's hedging counters.
func (m *Manager) HedgeStats() HedgeStats {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	return m.state.hedges
}

// RunHedged runs a typed operation under the same policy as [Manager.Run].
// If the first attempt is still pending after a positive delay, the manager
// may start one concurrent copy. This requires [Options.ReplaySafe], at least
// two allowed attempts, spare capacity, retry budget and a closed circuit.
// The delay starts after slot admission. A copy is skipped if [Do] has
// returned or is waiting for a connection in the transport queue.
// Failover uses another eligible source. System and fixed reuse the source.
//
// Each invocation of fn must build a fresh request with its own context,
// call [Do], check the HTTP status, and read and close the response body.
// The invocations may overlap. Return independent values and honor context
// cancellation promptly. A nil error wins even for an HTTP error status.
//
// The first success cancels the other attempt. RunHedged waits for both
// callbacks to exit before returning. If both fail it returns a zero value
// and [errors.Join] of their errors. A pair ends the operation. When no
// copy starts, ordinary sequential retry rules apply.
func RunHedged[T any](parent context.Context, m *Manager, name, rawURL string, opt Options, delay time.Duration, fn func(context.Context) (T, error)) (T, error) {
	if delay <= 0 {
		var zero T
		return zero, errors.New("egress hedge delay must be positive")
	}
	first := func(ctx context.Context, a *attempt, l lease) attemptResult[T] {
		if !opt.ReplaySafe || a.p.Attempts < 2 || l.probe || l.serviceProbe || !fits(ctx, delay) {
			return serialAttempt(parent, ctx, name, opt, a, l, 0, 0, fn)
		}
		return raceAttempts(parent, ctx, name, opt, delay, a, l, fn)
	}
	return run(parent, m, name, rawURL, opt, fn, first)
}

// A speculative request must never queue, displace normal work or act
// as a recovery probe. Charge both budgets only after all checks pass.
func (a *attempt) tryHedge(ctx context.Context, name string, first lease, slots chan struct{}) lease {
	g, d := a.g, first.dest
	g.mu.Lock()
	defer g.mu.Unlock()
	if ctx.Err() != nil || a.completed.Load() || a.waiting.Load() ||
		first.serviceEpoch != d.serviceEpoch || d.service.blocked(true) ||
		d.inFlight >= d.limit || d.waiters.Len() > 0 || first.route.State != "closed" || first.route.epoch != first.epoch {
		return lease{}
	}
	for _, addr := range g.paths[name].sources {
		if a.p.Mode == "failover" && addr == a.addr {
			continue
		}
		if r := g.routes[addr][a.host]; r != nil && r.State != "closed" {
			continue
		}
		if slots != nil {
			select {
			case slots <- struct{}{}:
			default:
				return lease{}
			}
		}
		if !g.spendHedge(d) {
			if slots != nil {
				<-slots
			}
			return lease{}
		}
		d.inFlight++
		g.hedges.Started++
		return g.reserve(d, a.host, addr)
	}
	return lease{}
}

type completion[T any] struct {
	attemptResult[T]
	lease      lease
	start      time.Time
	hedge      bool
	panicValue any
}

// The coordinator owns both leases. Only it updates route health, so
// a late result cannot undo a winning response or penalize a canceled request.
func raceAttempts[T any](parent, ctx context.Context, name string, opt Options, delay time.Duration, a *attempt, first lease, fn func(context.Context) (T, error)) attemptResult[T] {
	pair, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan *completion[T], 2)
	elapsed := make(chan struct{})
	launch := func(at *attempt, l lease, hedge bool) {
		go func() {
			c := &completion[T]{lease: l, start: time.Now(), hedge: hedge}
			defer func() {
				at.completed.Store(true)
				c.panicValue = recover()
				done <- c
			}()
			c.outcome.reason = "canceled"
			if err := pair.Err(); err != nil {
				c.err = err
				return
			}
			if !hedge {
				timer := time.AfterFunc(delay, func() { close(elapsed) })
				defer timer.Stop()
			}
			c.attemptResult = invoke(parent, ctx, pair, at, fn)
		}()
	}
	finish := func(c *completion[T]) {
		a.g.finish(c.lease, name, a.p.Breaker, c.start, c.hedge, c.outcome)
		a.g.releaseSlots(c.lease.dest, opt.Slots)
	}

	launch(a, first, false)
	var firstDone *completion[T]
	var second lease
	select {
	case firstDone = <-done:
	case <-elapsed:
		second = a.tryHedge(pair, name, first, opt.Slots)
		if second.route != nil {
			other := &attempt{g: a.g, p: a.p, host: a.host, addr: second.route.Address}
			launch(other, second, true)
		}
		firstDone = <-done
	}
	stop := firstDone.err == nil || firstDone.panicValue != nil
	if stop {
		cancel()
	}
	finish(firstDone)
	if second.route == nil {
		if firstDone.panicValue != nil {
			panic(firstDone.panicValue)
		}
		return firstDone.attemptResult
	}

	lastDone := <-done
	if stop {
		lastDone.outcome = outcome{reason: "canceled"}
	}
	finish(lastDone)
	if firstDone.panicValue != nil {
		panic(firstDone.panicValue)
	}
	if lastDone.panicValue != nil {
		panic(lastDone.panicValue)
	}
	winner := firstDone
	if winner.err != nil {
		winner = lastDone
	}
	if winner.err == nil {
		if winner.hedge {
			a.g.mu.Lock()
			a.g.hedges.Won++
			a.g.mu.Unlock()
		}
		return winner.attemptResult
	}
	if err := ctx.Err(); err != nil {
		return attemptResult[T]{err: err}
	}
	// Report errors in launch order regardless of scheduling.
	if firstDone.hedge {
		firstDone, lastDone = lastDone, firstDone
	}
	return attemptResult[T]{err: errors.Join(firstDone.err, lastDone.err)}
}
