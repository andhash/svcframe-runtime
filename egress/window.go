// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"errors"
	"time"
)

// FailureWindow opens a closed circuit once at least MinSamples eligible
// attempts have completed and the percentage of link failures reaches
// FailurePercent. Only successes and route failures enter the sample.
// Each policy tracks each destination/source pair independently. An open
// circuit still protects the route across policies.
//
// Size bounds the number of samples (1..1024). Seconds optionally limits
// their age (0..86400, zero disables expiration). MinSamples must be in
// 1..Size and FailurePercent in 1..100. Use [Manager.ApplySettings] to opt in.
type FailureWindow struct {
	Size           int `json:"size"`
	Seconds        int `json:"seconds,omitempty"`
	MinSamples     int `json:"min_samples"`
	FailurePercent int `json:"failure_percent"`
}

func (w FailureWindow) validate() error {
	switch {
	case w.Size < 1 || w.Size > 1024:
		return errors.New("size must be in 1..1024")
	case w.Seconds < 0 || w.Seconds > 86400:
		return errors.New("seconds must be in 0..86400")
	case w.MinSamples < 1 || w.MinSamples > w.Size:
		return errors.New("min_samples must be in 1..size")
	case w.FailurePercent < 1 || w.FailurePercent > 100:
		return errors.New("failure_percent must be in 1..100")
	}
	return nil
}

// One set per policy and actual source IP. Like routeState, it is protected
// by managerState.mu and shared across unrelated configuration changes.
type sourceWindows struct {
	spec  FailureWindow
	hosts map[string]*failureHistory
}

func (w *sourceWindows) observe(r *routeState, now time.Time, failed bool) bool {
	h := w.hosts[r.Host]
	if h == nil || h.epoch != r.epoch {
		// A recovery starts a new sample, even if a different policy tripped.
		h = &failureHistory{epoch: r.epoch}
		w.hosts[r.Host] = h
	}
	return h.add(w.spec, now, failed)
}

type windowSample struct {
	at     time.Time
	failed bool
}

// Grow only as traffic arrives. An observation enters and leaves the ring
// at most once. Aging needs no background work or scan of other routes.
type failureHistory struct {
	epoch                 uint64
	samples               []windowSample
	head, count, failures int
}

func (h *failureHistory) add(w FailureWindow, now time.Time, failed bool) bool {
	age := time.Duration(w.Seconds) * time.Second
	for h.count > 0 {
		oldest := h.samples[h.head]
		if h.count < w.Size && (age == 0 || now.Sub(oldest.at) < age) {
			break
		}
		if oldest.failed {
			h.failures--
		}
		h.head = (h.head + 1) % w.Size
		h.count--
	}
	tail := (h.head + h.count) % w.Size
	sample := windowSample{at: now, failed: failed}
	if tail == len(h.samples) {
		h.samples = append(h.samples, sample)
	} else {
		h.samples[tail] = sample
	}
	h.count++
	if failed {
		h.failures++
	}
	return h.count >= w.MinSamples && h.failures*100 >= w.FailurePercent*h.count
}
