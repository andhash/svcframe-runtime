// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

func TestQueueWaitCombinedAndUnregister(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		edit(t, m, func(c *Config) { c.Parallel = 1 })
		setAdmission(t, m, AdmissionConfig{MaxQueueWaitMS: 100})
		type sample struct {
			elapsed time.Duration
			err     error
		}
		var got []sample
		stop := m.ObserveQueueWait(func(_ context.Context, elapsed time.Duration, err error) {
			m.MetricsWithRecovery() // observers must run outside the manager lock
			got = append(got, sample{elapsed, err})
		})
		var other int
		remove := m.ObserveQueueWait(func(context.Context, time.Duration, error) { other++ })
		release := make(chan struct{})
		held := startBlocked(t, m, t.Context(), example, release, nil)
		slots := make(chan struct{}, 1)
		slots <- struct{}{}
		time.AfterFunc(40*time.Millisecond, func() { close(release); remove(); remove() })
		run := func(ctx context.Context) error {
			return m.Run(ctx, "peer", example, Options{Slots: slots}, func(context.Context) error { time.Sleep(200 * time.Millisecond); return nil })
		}
		if err := run(t.Context()); err != ErrQueueTimeout {
			t.Fatal(err)
		}
		if err := <-held; err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		defer cancel()
		if err := run(ctx); err != context.DeadlineExceeded {
			t.Fatal(err)
		}
		time.AfterFunc(30*time.Millisecond, func() { <-slots })
		if err := run(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := run(t.Context()); err != nil {
			t.Fatal(err)
		} // immediate
		stop()
		stop()
		slots <- struct{}{}
		if err := run(t.Context()); err != ErrQueueTimeout {
			t.Fatal(err)
		}
		want := []sample{{100 * time.Millisecond, ErrQueueTimeout}, {10 * time.Millisecond, context.DeadlineExceeded}, {30 * time.Millisecond, nil}}
		if !slices.Equal(got, want) || other != 0 {
			t.Fatal(got, other)
		}
	})
}

func TestQueueWaitServiceTrip(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		var got error
		var elapsed time.Duration
		stop := m.ObserveQueueWait(func(_ context.Context, d time.Duration, err error) { got, elapsed = err, d })
		defer stop()
		done := make(chan error, 1)
		go func() {
			done <- m.Run(t.Context(), "peer", example, Options{Slots: make(chan struct{})}, serviceResponse(200))
		}()
		synctest.Wait()
		setService(t, m, ServiceBreakerConfig{Enabled: true, FailureThreshold: 1})
		time.Sleep(50 * time.Millisecond)
		serviceCall(t, m, 503)
		if err := <-done; err != ErrServiceOpen || got != err || elapsed != 50*time.Millisecond {
			t.Fatal(err, got, elapsed)
		}
		if v := m.MetricsWithRecovery(); v.ServiceBreaker.Rejected != 1 || v.Load.TimedOut != 0 || v.InFlight != 0 {
			t.Fatal(v)
		}
	})
}

func TestQueueWaitObserverPanicReleasesSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := hedgeManager(t)
		stop := m.ObserveQueueWait(func(context.Context, time.Duration, error) { panic("observer") })
		defer stop()
		slots := make(chan struct{}, 1)
		slots <- struct{}{}
		time.AfterFunc(time.Millisecond, func() { <-slots })
		defer func() {
			if recover() != "observer" || len(slots) != 0 || m.Metrics().InFlight != 0 {
				t.Fatal("leaked slot or swallowed panic")
			}
		}()
		m.Run(t.Context(), "peer", example, Options{Slots: slots}, serviceResponse(200))
	})
}
