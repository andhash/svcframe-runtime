// SPDX-License-Identifier: Apache-2.0

package svcframe_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"

	"github.com/andhash/svcframe-runtime"
)

func ExampleRuntime_Handler() {
	var ready atomic.Bool
	rt := svcframe.Runtime{Version: "1.0.0", Ready: ready.Load}
	h := rt.Handler(http.NotFoundHandler())
	check := func(path string) {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		fmt.Println(path, w.Code, strings.TrimSpace(w.Body.String()))
	}

	check("/livez")
	check("/readyz")
	ready.Store(true)
	check("/readyz")
	// Output:
	// /livez 200 {"ok":true,"version":"1.0.0"}
	// /readyz 503 {"ok":false,"version":"1.0.0"}
	// /readyz 200 {"ok":true,"version":"1.0.0"}
}

func ExampleAccessPolicy_Register() {
	mux := http.NewServeMux()
	policy := svcframe.AccessPolicy{InternalToken: "reader", AdminToken: "operator"}
	policy.Register(mux, "GET /status", svcframe.Internal, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	for _, token := range []string{"", "reader", "operator"} {
		r := httptest.NewRequest(http.MethodGet, "/status", nil)
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		fmt.Println(w.Code)
	}
	// Output:
	// 401
	// 204
	// 204
}
