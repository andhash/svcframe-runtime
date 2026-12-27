// SPDX-License-Identifier: Apache-2.0

// Command service demonstrates independent readiness and route access on loopback.
package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/andhash/svcframe-runtime"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var draining atomic.Bool
	rt := svcframe.Runtime{
		Version:  "1.0.0",
		Revision: os.Getenv("SVCFRAME_REVISION"),
		Ready:    func() bool { return !draining.Load() },
	}
	policy := svcframe.AccessPolicy{
		InternalToken: os.Getenv("SERVICE_READ_TOKEN"),
		AdminToken:    os.Getenv("SERVICE_ADMIN_TOKEN"),
	}
	app := http.NewServeMux()
	policy.Register(app, "GET /status", svcframe.Internal, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	policy.Register(app, "POST /drain", svcframe.Admin, func(w http.ResponseWriter, _ *http.Request) {
		draining.Store(true)
		w.WriteHeader(http.StatusNoContent)
	})

	srv := svcframe.Server("127.0.0.1:18080", rt.Handler(app))
	log.Printf("Listening on http://%s", srv.Addr)
	if err := svcframe.Serve(ctx, srv, 10*time.Second); err != nil {
		log.Fatal(err)
	}
}
