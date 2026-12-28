// SPDX-License-Identifier: Apache-2.0

package svcframe_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/andhash/svcframe-runtime"
)

// Readiness can change while the process remains live. Application routes
// must continue to be delegated, including during a readiness transition.
func TestProbeContract(t *testing.T) {
	ready := false
	h := svcframe.Runtime{Version: "1.2.3", Revision: "abc", Ready: func() bool { return ready }}.Handler(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) }))
	for _, step := range []struct {
		path   string
		ready  bool
		status int
	}{
		{"/readyz", false, 503}, {"/livez", false, 200}, {"/app", false, 204},
		{"/readyz", true, 200}, {"/readyz", false, 503},
	} {
		ready = step.ready
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", step.path, nil))
		if w.Code != step.status {
			t.Fatalf("%s returned %d, want %d", step.path, w.Code, step.status)
		}
		if step.path == "/app" {
			continue
		}
		var probe svcframe.Probe
		if err := json.Unmarshal(w.Body.Bytes(), &probe); err != nil {
			t.Fatal(err)
		}
		if probe.OK != (step.status == 200) || probe.Version != "1.2.3" || probe.Revision != "abc" || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("%s returned %+v, headers %v", step.path, probe, w.Header())
		}
	}
}

// Exercise the public middleware as a consumer would. The internal role can
// read internal resources, while admin can also invoke administrative routes.
func TestAccessContract(t *testing.T) {
	p := svcframe.AccessPolicy{AdminToken: "admin", InternalToken: "internal"}
	mux := http.NewServeMux()
	ok := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) }
	p.Register(mux, "GET /internal", svcframe.Internal, ok)
	p.Register(mux, "GET /admin", svcframe.Admin, ok)
	p.Register(mux, "GET /disabled", svcframe.Public, ok)
	mux.HandleFunc("GET /wrapped", p.Wrap(svcframe.Public, ok))
	svcframe.AccessPolicy{EnablePublic: true}.Register(mux, "GET /public", svcframe.Public, ok)
	svcframe.AccessPolicy{}.Register(mux, "GET /unconfigured", svcframe.Admin, ok)
	for _, tc := range []struct {
		path, token string
		want        int
	}{
		{"/disabled", "", 404}, {"/wrapped", "", 404}, {"/public", "", 204}, {"/unconfigured", "", 503},
		{"/internal", "", 401}, {"/internal", "internal", 204}, {"/internal", "admin", 204},
		{"/admin", "internal", 401}, {"/admin", "admin", 204},
	} {
		req := httptest.NewRequest("GET", tc.path, nil)
		if tc.token != "" {
			req.Header.Set("Authorization", "Bearer "+tc.token)
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		if w.Code != tc.want {
			t.Errorf("%s returned %d, want %d", tc.path, w.Code, tc.want)
		}
	}
}

// A config file must contain one complete object within the byte limit.
// In particular an exact fit is valid even if the decoder reads ahead.
func TestDecodeJSON(t *testing.T) {
	const input = `{"ok":true}`
	for _, tc := range []struct {
		input string
		limit int64
		valid bool
	}{
		{input, int64(len(input)), true}, {input, int64(len(input) - 1), false},
		{input + " {}", 64, false}, {`{"extra":1}`, 64, false},
	} {
		var p svcframe.Probe
		err := svcframe.DecodeJSON(strings.NewReader(tc.input), &p, tc.limit)
		if (err == nil) != tc.valid || (tc.valid && !p.OK) {
			t.Errorf("input %q limit %d: %v", tc.input, tc.limit, err)
		}
	}
}
