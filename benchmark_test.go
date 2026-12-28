// SPDX-License-Identifier: Apache-2.0

package svcframe_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/andhash/svcframe-runtime"
)

func BenchmarkRuntimeHandler(b *testing.B) {
	app := http.NewServeMux()
	access := svcframe.AccessPolicy{InternalToken: "reader"}
	access.Register(app, "GET /status", svcframe.Internal, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	h := svcframe.Runtime{Version: "1.0.0"}.Handler(app)
	for _, tc := range []struct {
		path string
		want int
	}{
		{"/readyz", http.StatusOK},
		{"/status", http.StatusNoContent},
	} {
		b.Run(tc.path[1:], func(b *testing.B) {
			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			req.Header.Set("Authorization", "Bearer reader")
			b.ReportAllocs()
			for b.Loop() {
				w := httptest.NewRecorder()
				h.ServeHTTP(w, req)
				if w.Code != tc.want {
					b.Fatalf("status %d, want %d", w.Code, tc.want)
				}
			}
		})
	}
}
