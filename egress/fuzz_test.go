// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"encoding/json"
	"testing"
	"time"
)

// Validation fills in defaults. A saved policy must still validate and
// have the same revision after a reload.
func FuzzConfig(f *testing.F) {
	f.Add([]byte(`{"service_breaker":{"enabled":true,"window":{"size":16,"min_samples":8,"failure_percent":75}}}`))
	f.Add([]byte(`{"aimd":{"enabled":true},"aimd_recovery":{"enabled":true,"success_threshold":2,"cooldown_ms":1000}}`))
	f.Add([]byte(`{"admission":{"max_queued":64,"max_queued_per_host":4,"max_queue_wait_ms":100,"idle_ttl_seconds":300}}`))
	f.Add([]byte(`{"admission":{"shed_when_busy":true}}`))
	f.Add([]byte(`{"relative_budgets":{"retry":{"percent":10,"burst":3},"hedge":{"percent":5}}}`))
	f.Add([]byte(`{"aimd":{"enabled":true,"min_limit":2,"success_threshold":5,"decrease_percent":25,"target_latency_ms":500}}`))
	f.Add([]byte(`{"policies":{"api":{"mode":"system"}},"failure_windows":{"api":{"size":100,"seconds":30,"min_samples":20,"failure_percent":50}}}`))
	f.Add([]byte(`{}`))
	f.Add([]byte(`{"enabled":true,"policies":{"api":{"mode":"system","deadline_ms":50}}}`))
	f.Add([]byte(`{"addresses":{"a":{"ip":"127.0.0.1","enabled":true},"b":{"ip":"::1","enabled":true}},"policies":{"api":{"mode":"failover","addresses":["a","b"]}}}`))
	f.Add([]byte(`{"policies":{"api":{"mode":"fixed","addresses":["missing"]}}}`))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 64<<10 {
			return
		}
		var c configFile
		if json.Unmarshal(data, &c) != nil || c.validate(nil) != nil {
			return
		}
		for name, p := range c.Policies {
			if p.Attempts < 1 || p.Attempts > 6 || p.Connect < 10 || p.Connect > p.Deadline || p.Breaker.Failure < 1 {
				t.Fatalf("invalid normalized policy %q: %+v", name, p)
			}
		}
		raw, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		var next configFile
		if err = json.Unmarshal(raw, &next); err != nil {
			t.Fatal(err)
		}
		if err = next.validate(nil); err != nil {
			t.Fatalf("saved config rejected: %v", err)
		}
		if revision(c) != revision(next) {
			t.Fatal("normalization changed the revision on reload")
		}
	})
}

// Check bounds, rounding, credit and stale feedback across arbitrary waves.
func FuzzAIMD(f *testing.F) {
	f.Add([]byte{7, 0, 1, 49, 1, 0, 0, 2, 3, 1, 1, 0, 0})
	f.Add([]byte{127, 2, 0, 0, 1, 3, 0, 1, 0, 2})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 5 || len(data) > 1024 {
			return
		}
		maxLimit := 1 + int(data[0])%128
		a := AIMDConfig{Enabled: true, MinLimit: 1 + int(data[1])%maxLimit, SuccessThreshold: 1 + int(data[2])%20, DecreasePercent: 1 + int(data[3])%99}
		s := managerState{parallel: maxLimit, aimd: a}
		d := destination{limit: maxLimit}
		want, credit := maxLimit, 0
		for i, b := range data[4:] {
			l := lease{dest: &d, limitEpoch: d.epoch}
			reason := ""
			switch b % 4 {
			case 0:
				if want < maxLimit {
					credit++
					if credit == a.SuccessThreshold {
						want++
						credit = 0
					}
				}
			case 1:
				reason = "http_429"
				// Round the amount to remove up to a whole slot.
				want = max(a.MinLimit, want-(want*a.DecreasePercent+99)/100)
				credit = 0
			case 2:
				reason = "application"
			case 3:
				l.limitEpoch--
				reason = "response_timeout"
			}
			s.observe(l, reason, 0, time.Time{})
			if d.limit != want || d.successes != credit {
				t.Fatalf("step %d: limit=%d credit=%d, want %d and %d", i, d.limit, d.successes, want, credit)
			}
		}
	})
}

// Compare the ring with a plain log scanned from newest to oldest.
func FuzzFailureWindow(f *testing.F) {
	f.Add([]byte{3, 0, 2, 49, 1, 0, 1, 0, 0, 1})
	f.Add([]byte{2, 5, 1, 99, 1, 11, 3, 0, 1, 9})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 5 || len(data) > 1024 {
			return
		}
		size := 1 + int(data[0])%64
		w := FailureWindow{
			Size: size, Seconds: int(data[1]) % 31,
			MinSamples: 1 + int(data[2])%size, FailurePercent: 1 + int(data[3])%100,
		}
		var h failureHistory
		var log []windowSample
		now := time.Unix(0, 0)
		for i, b := range data[4:] {
			now = now.Add(time.Duration(b>>1) * time.Second)
			failed := b&1 != 0
			got := h.add(w, now, failed)
			log = append(log, windowSample{now, failed})
			n, failures := 0, 0
			for j := i; j >= 0 && n < w.Size; j-- {
				if w.Seconds > 0 && now.Unix()-log[j].at.Unix() >= int64(w.Seconds) {
					break
				}
				n++
				if log[j].failed {
					failures++
				}
			}
			want := n >= w.MinSamples && failures*100/n >= w.FailurePercent
			if got != want || h.failures != failures || h.count != n || len(h.samples) > w.Size {
				t.Fatalf("step %d: ring %d/%d trip=%v, log %d/%d trip=%v", i, h.failures, h.count, got, failures, n, want)
			}
		}
	})
}

// Exercise the controller with a deterministic clock. Compare the lower
// and upper bounds of each step, including stale, neutral and slow results.
func FuzzAIMDRecovery(f *testing.F) {
	f.Add([]byte{15, 0, 9, 1, 1, 1, 1, 1, 0, 0, 1, 0, 0, 240, 240, 240, 0})
	f.Add([]byte{7, 1, 2, 0, 1, 0, 3, 4, 0, 2, 1, 0})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 5 || len(data) > 1024 {
			return
		}
		ceiling := int(data[0]%128) + 1
		floor := int(data[1])%ceiling + 1
		normal, fast := 1+int(data[2]%20), 1+int(data[3]%20)
		s := managerState{parallel: ceiling, aimd: AIMDConfig{Enabled: true, MinLimit: floor, DecreasePercent: 50, SuccessThreshold: normal, TargetLatencyMS: 10},
			recovery: AIMDRecoveryConfig{Enabled: true, SuccessThreshold: fast, CooldownMS: 100}}
		d := destination{limit: ceiling}
		now := time.Unix(1, 0)
		for i, b := range data[4:] {
			now = now.Add(time.Duration(b>>3) * time.Millisecond)
			before, credit, epoch, guard := d.limit, d.successes, d.epoch, d.recovery
			l := lease{dest: &d, limitEpoch: epoch}
			reason, elapsed := "", time.Millisecond
			kind := b % 8
			switch kind {
			case 1:
				reason = "http_503"
			case 2:
				elapsed = 11 * time.Millisecond
			case 3:
				reason = "application"
			case 4:
				l.limitEpoch--
				reason = "connect_timeout"
			}
			s.observe(l, reason, elapsed, now)
			if d.limit < floor || d.limit > ceiling || d.limit > before+1 || d.successes >= normal {
				t.Fatalf("step %d: invalid limit %d or credit %d", i, d.limit, d.successes)
			}
			switch kind {
			case 1, 2:
				if d.limit != max(floor, before/2) || d.successes != 0 || d.epoch != epoch+1 {
					t.Fatal("reduction", i)
				}
				if (guard.progress || now.Before(guard.blockedUntil)) && d.recovery.blockedUntil != now.Add(100*time.Millisecond) {
					t.Fatal("cooldown", i)
				}
			case 3, 4:
				if d.limit != before || d.successes != credit || d.epoch != epoch || d.recovery != guard {
					t.Fatal("non-feedback changed state", i)
				}
			default:
				if d.limit < before || d.epoch != epoch {
					t.Fatal("success decreased limit", i)
				}
				if d.limit > before && credit+1 < normal && (now.Before(guard.blockedUntil) || before >= guard.midpoint || credit+1 < fast) {
					t.Fatal("unprotected increase", i)
				}
			}
		}
	})
}

// Compare consecutive-failure detection and recovery with a simple model.
// Advance directly to the next eligible probe when the circuit is open.
func FuzzServiceBreaker(f *testing.F) {
	f.Add([]byte{1, 1, 1, 1, 0, 1, 1, 0, 0, 0, 0})
	f.Add([]byte{0, 0, 1, 2, 3, 4, 5, 1, 1, 0, 1})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 3 || len(data) > 2048 {
			return
		}
		c := ServiceBreakerConfig{Enabled: true, FailureThreshold: 1 + int(data[0])%10, RecoveryThreshold: 1 + int(data[1])%5, CooldownMS: 100, MaxCooldownMS: 800}
		m := managerState{serviceBreaker: c}
		s := newService("peer:443", true)
		d := destination{service: s}
		now := time.Unix(0, 0)
		state := "closed"
		var successes, failures int
		var openings, probes uint64
		for _, v := range data[2:] {
			if state != "closed" {
				state = "half_open"
				probes++
			}
			l := lease{dest: &d, serviceEpoch: d.serviceEpoch, serviceProbe: s.reserve()}
			var result outcome
			switch v % 6 {
			case 0:
				result.status = 200
				failures = 0
				if state == "half_open" {
					successes++
					if successes == c.RecoveryThreshold {
						state = "closed"
						successes = 0
					}
				}
			case 1:
				result = outcome{reason: "http_500", status: 500}
				failures++
				if state == "half_open" || failures == c.FailureThreshold {
					state = "open"
					successes, failures = 0, 0
					openings++
				}
			case 2:
				result = outcome{reason: "canceled", status: 503}
			case 3:
				result = outcome{reason: "http_429", status: 429}
			case 4:
				result = outcome{reason: "connection", link: true}
			case 5:
				result = outcome{status: 200, reason: "application"}
			}
			m.finishService(l, "peer", result, now)
			if s.State != state || s.Openings != openings || s.Probes != probes || s.Probing ||
				(state == "closed" && !s.Until.IsZero()) || (state == "open" && (!s.Until.After(now) || s.Until.After(now.Add(800*time.Millisecond)))) {
				t.Fatalf("expected %s, %d openings, %d probes, got %+v", state, openings, probes, s.ServiceCircuit)
			}
			if state == "open" {
				// A stale completion must never count as a successful probe.
				before := s.ServiceCircuit
				m.finishService(l, "peer", outcome{status: 200}, now)
				if s.ServiceCircuit != before {
					t.Fatal("late completion", before, s.ServiceCircuit)
				}
			}
			now = now.Add(time.Second)
		}
	})
}
