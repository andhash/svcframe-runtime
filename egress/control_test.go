// SPDX-License-Identifier: Apache-2.0

package egress_test

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/andhash/svcframe-runtime/egress"
)

// Use the wire format independently of the Go Update type so field renames
// cannot silently break an already installed agent. An unrelated policy edit
// must preserve live route state. A stale PUT must leave the file untouched.
func TestLocalControlContract(t *testing.T) {
	// MkdirTemp creates a private directory and keeps the socket path short
	// even on systems whose temporary directory already has a long name.
	dir, err := os.MkdirTemp("", "eg-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	socket := filepath.Join(dir, "ctl")
	file := filepath.Join(dir, "egress.json")
	m, err := egress.Open(file, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = m.Listen(t.Context(), socket); err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socket)
		},
	}}
	defer client.CloseIdleConnections()
	type config struct {
		Service egress.ServiceBreakerConfig `json:"service_breaker"`
		egress.Configuration
		Budgets   egress.RelativeBudgets    `json:"relative_budgets"`
		Admission egress.AdmissionConfig    `json:"admission"`
		Recovery  egress.AIMDRecoveryConfig `json:"aimd_recovery"`
	}
	var settings config
	var services []egress.ServiceCircuit
	var limits []egress.AdaptiveLimit
	var admissionStats *egress.AdmissionStats
	call := func(method, body string, status int) string {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, "http://local/egress", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var data struct {
			Services []egress.ServiceCircuit `json:"service_circuits"`
			Revision string                  `json:"revision"`
			Error    string                  `json:"error"`
			Config   config                  `json:"config"`
			Limits   []egress.AdaptiveLimit  `json:"adaptive_limits"`
			Stats    *egress.AdmissionStats  `json:"admission_stats"`
		}
		if err = json.NewDecoder(resp.Body).Decode(&data); err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != status || (status == 409 && data.Error != "egress_changed") || (status == 200 && data.Revision == "") {
			t.Fatalf("%s returned %d %+v", method, resp.StatusCode, data)
		}
		settings = data.Config
		services = data.Services
		limits = data.Limits
		admissionStats = data.Stats
		return data.Revision
	}
	old := call("GET", "", 200)
	update := `{"revision":"` + old + `","config":{"enabled":true,"policies":{"web":{"mode":"system"}}}}`
	rev := call("PUT", update, 200)
	if err := m.Run(t.Context(), "web", "https://example.test", egress.Options{}, func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	change := `{"revision":"` + rev + `","config":{"enabled":true,"policies":{"web":{"mode":"system"},"other":{"mode":"system"}}}}`
	rev = call("PUT", change, 200)
	call("PUT", update, 409)
	if v := m.View(); len(v.Routes) != 1 || v.Routes[0].Success != 1 || len(v.Active) != 1 || v.Active[0].Policy != "web" {
		t.Fatal("local control update lost route state")
	}
	saved, err := egress.Open(file, nil)
	if err != nil {
		t.Fatal(err)
	}
	if rev == old || !saved.Has("web") || !saved.Has("other") || saved.View().Revision != rev {
		t.Fatal("policy did not survive reload")
	}
	if len(saved.View().Routes) != 0 {
		t.Fatal("process-local counters leaked into the saved configuration")
	}

	// Window settings round-trip through the wire contract and the file.
	put := func(options string, status int) string {
		return call("PUT", `{"revision":"`+rev+`","config":{"enabled":true,"policies":{"web":{"mode":"system"}}`+options+`}}`, status)
	}
	put(`,"failure_windows":{"web":{"size":2,"min_samples":3,"failure_percent":50}}`, 400)
	put(`,"failure_windows":{"web":{"size":3,"min_samples":2,"failure_percent":50,"typo":1}}`, 400)
	rev = put(`,"failure_windows":{"web":{"size":3,"min_samples":2,"failure_percent":50}}`, 200)
	if call("GET", "", 200) != rev || settings.FailureWindows["web"].Size != 3 || !settings.Enabled {
		t.Fatal("GET lost window or base settings")
	}
	saved, err = egress.Open(file, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, s := saved.Settings(); got != rev || s.FailureWindows["web"] != settings.FailureWindows["web"] {
		t.Fatal("window settings did not survive restart")
	}
	if put("", 200) != rev || len(settings.FailureWindows) != 1 {
		t.Fatal("legacy PUT dropped the window")
	}
	before := rev
	put(`,"aimd":{"enabled":true,"min_limit":9}`, 400)
	put(`,"aimd":{"enabled":true,"typo":1}`, 400)
	rev = put(`,"aimd":{"enabled":true}`, 200)
	if rev == before || !settings.AIMD.Enabled || settings.AIMD.DecreasePercent != 50 || len(settings.FailureWindows) != 1 {
		t.Fatal("AIMD update lost settings", settings)
	}
	if err := m.Run(t.Context(), "web", "https://example.test/secret", egress.Options{}, func(ctx context.Context) error {
		egress.BodyError(ctx, context.DeadlineExceeded)
		return context.DeadlineExceeded
	}); err != context.DeadlineExceeded {
		t.Fatal(err)
	}
	if put("", 200) != rev || call("GET", "", 200) != rev || !settings.AIMD.Enabled || len(limits) != 1 || limits[0] != (egress.AdaptiveLimit{Host: "example.test:443", Limit: 4}) {
		t.Fatal("legacy PUT or GET lost AIMD", settings, limits)
	}
	saved, err = egress.Open(file, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, c := saved.Configuration(); got != rev || c.AIMD != settings.AIMD || len(saved.AdaptiveLimits()) != 0 {
		t.Fatal("restart must restore settings only", got, c)
	}
	withoutBudgets := rev
	put(`,"relative_budgets":{"retry":{"percent":101}}`, 400)
	put(`,"relative_budgets":{"hedge":{"percent":5,"typo":1}}`, 400)
	rev = put(`,"relative_budgets":{"retry":{"percent":10,"burst":2},"hedge":{"percent":5}}`, 200)
	if rev == withoutBudgets || call("GET", "", 200) != rev || settings.Budgets.Retry == nil || settings.Budgets.Hedge == nil ||
		settings.Budgets.Retry.Burst != 2 || settings.Budgets.Hedge.Percent != 5 || !settings.AIMD.Enabled || len(settings.FailureWindows) != 1 {
		t.Fatal("GET lost relative budgets or existing settings", settings)
	}
	if put("", 200) != rev || settings.Budgets.Retry == nil || settings.Budgets.Hedge == nil {
		t.Fatal("legacy update dropped budgets")
	}
	saved, err = egress.Open(file, nil)
	if err != nil {
		t.Fatal(err)
	}
	if r, b := saved.RelativeBudgets(); r != rev || b.Retry == nil || b.Hedge == nil || *b.Retry != *settings.Budgets.Retry || *b.Hedge != *settings.Budgets.Hedge {
		t.Fatal("restart lost relative budgets")
	}
	rev = put(`,"relative_budgets":{"hedge":{"percent":0}}`, 200)
	if settings.Budgets.Retry != nil || settings.Budgets.Hedge == nil || settings.Budgets.Hedge.Percent != 0 {
		t.Fatal("rule replacement", settings)
	}
	rev = put(`,"relative_budgets":{}`, 200)
	if rev != withoutBudgets || settings.Budgets != (egress.RelativeBudgets{}) {
		t.Fatal("failed to restore fixed budgets")
	}
	rev = put(`,"aimd":{}`, 200)
	if rev != before || settings.AIMD.Enabled || limits != nil {
		t.Fatal("failed to restore v0.2.0", settings, limits)
	}
	before = rev
	rev = put(`,"failure_windows":{}`, 200)
	if rev == before || len(settings.FailureWindows) != 0 || admissionStats != nil {
		t.Fatal("explicit empty map did not clear the window")
	}
	before = rev
	put(`,"admission":{"max_queued":-1}`, 400)
	put(`,"admission":{"unknown":true}`, 400)
	rev = put(`,"admission":{"max_queued":10,"max_queued_per_host":2,"max_queue_wait_ms":40,"idle_ttl_seconds":60}`, 200)
	want := egress.AdmissionConfig{MaxQueued: 10, MaxQueuedPerHost: 2, MaxQueueWaitMS: 40, IdleTTLSeconds: 60}
	if rev == before || call("GET", "", 200) != rev || settings.Admission != want || admissionStats == nil || admissionStats.Destinations != 1 {
		t.Fatal("admission GET", settings, admissionStats)
	}
	if put("", 200) != rev || settings.Admission != want {
		t.Fatal("legacy update dropped admission")
	}
	saved, err = egress.Open(file, nil)
	if err != nil {
		t.Fatal(err)
	}
	if r, a := saved.Admission(); r != rev || a != want || saved.AdmissionStats() != (egress.AdmissionStats{}) {
		t.Fatal("restart", r, a)
	}
	rev = put(`,"admission":{"shed_when_busy":true}`, 200)
	if settings.Admission != (egress.AdmissionConfig{ShedWhenBusy: true}) {
		t.Fatal("admission replacement", settings)
	}
	rev = put(`,"admission":{}`, 200)
	if rev != before || admissionStats != nil {
		t.Fatal("admission reset changed legacy contract")
	}

	put(`,"service_breaker":{"enabled":true,"cooldown_ms":-1}`, 400)
	put(`,"service_breaker":{"unknown":true}`, 400)
	rev = put(`,"service_breaker":{"enabled":true,"failure_threshold":3,"include_429":true}`, 200)
	if rev == before || call("GET", "", 200) != rev || !settings.Service.Enabled || !settings.Service.Include429 || settings.Service.FailureThreshold != 3 || len(services) != 1 || services[0].Host != "example.test:443" {
		t.Fatal(settings, services)
	}
	if put("", 200) != rev || !settings.Service.Enabled {
		t.Fatal("legacy PUT dropped service breaker")
	}
	saved, err = egress.Open(file, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, rule := saved.ServiceBreaker(); got != rev || rule != settings.Service || len(saved.ServiceCircuits()) != 0 {
		t.Fatal(got, rule)
	}
	rev = put(`,"service_breaker":{}`, 200)
	if rev != before || services != nil || settings.Service != (egress.ServiceBreakerConfig{}) {
		t.Fatal("reset did not restore legacy format")
	}

	// The option can be staged before AIMD is enabled. Older controllers
	// must not erase the rule by omitting it from a full PUT.
	put(`,"aimd_recovery":{"enabled":true,"cooldown_ms":-1}`, 400)
	put(`,"aimd_recovery":{"unknown":true}`, 400)
	rev = put(`,"aimd_recovery":{"enabled":true,"cooldown_ms":350}`, 200)
	recovery := egress.AIMDRecoveryConfig{Enabled: true, SuccessThreshold: 2, CooldownMS: 350}
	if rev == before || call("GET", "", 200) != rev || settings.Recovery != recovery || settings.AIMD.Enabled || limits != nil {
		t.Fatal("staged recovery", settings, limits)
	}
	if put("", 200) != rev || settings.Recovery != recovery {
		t.Fatal("legacy PUT dropped recovery")
	}
	rev = put(`,"aimd":{"enabled":true}`, 200)
	if settings.Recovery != recovery || !settings.AIMD.Enabled {
		t.Fatal(settings)
	}
	saved, err = egress.Open(file, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, rule := saved.AIMDRecovery(); got != rev || rule != recovery || len(saved.AdaptiveLimits()) != 0 {
		t.Fatal("restart", got, rule)
	}
	rev = put(`,"aimd":{},"aimd_recovery":{}`, 200)
	if rev != before || settings.Recovery != (egress.AIMDRecoveryConfig{}) || settings.AIMD.Enabled {
		t.Fatal("recovery reset changed legacy contract", settings)
	}
}
