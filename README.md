# SvcFrame Runtime

A Go library for HTTP service lifecycle, access policies and outbound HTTP failover.
The runtime uses only the Go standard library. It runs independently of a management agent.

## Install

Go 1.26 or later. While the module is private, configure Git read access and
include `github.com/andhash/svcframe-runtime` in `GOPRIVATE` before downloading.

```sh
go get github.com/andhash/svcframe-runtime@v0.1.0
```

The root package is named `svcframe`. Import `github.com/andhash/svcframe-runtime/egress`
for outbound network policies.

## Start a service

```go
package main

import (
    "context"
    "log"
    "net/http"
    "os"
    "os/signal"
    "syscall"
    "time"

    "github.com/andhash/svcframe-runtime"
)

func main() {
    ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
    defer stop()

    routes := http.NewServeMux()
    policy := svcframe.AccessPolicy{InternalToken: os.Getenv("SERVICE_READ_TOKEN")}
    policy.Register(routes, "GET /status", svcframe.Internal, func(w http.ResponseWriter, _ *http.Request) {
        w.WriteHeader(http.StatusNoContent)
    })

    runtime := svcframe.Runtime{
        Version: "1.0.0",
        Revision: os.Getenv("SVCFRAME_REVISION"),
        Ready: func() bool { return ctx.Err() == nil },
    }
    server := svcframe.Server("127.0.0.1:8080", runtime.Handler(routes))
    if err := svcframe.Serve(ctx, server, 10*time.Second); err != nil {
        log.Fatal(err)
    }
}
```

- `GET /livez` reports process liveness. `GET /readyz` returns 503 while the readiness callback returns false.
  Both endpoints expose the application version and optional deployment revision.
- Public routes require `EnablePublic`. Internal routes accept an internal or admin bearer token.
  Administrative routes require the admin token. An unconfigured protected route returns 503.
- `LoadConfig[T]` decodes one JSON document up to 64 KiB, rejects unknown struct fields
  and runs the supplied validation function.

## Optional outbound policies

Open a manager with `egress.Open(path, used)`. An empty path keeps settings in memory.
The optional callback returns the names of policies currently referenced by the application.
Use `View` to read the current revision and `Apply` to submit the full replacement configuration.

Policies select the system default, one fixed address or a failover list of local addresses.
For a named policy, call `Manager.Run` and construct a fresh request with the callback
context on each attempt. Use `egress.Do` for the HTTP exchange. Enable `Options.ReplaySafe`
only for operations that can safely be repeated. Let the manager own the retry budget.
See [the loopback tests](egress/egress_test.go) for examples.

On Unix, `Manager.Listen` optionally exposes `GET /egress` and `PUT /egress` on a local socket
in a private directory (0700). The update body contains `revision` and `config`.
A stale revision returns 409. File-backed policies survive restarts without a controller.

## Development

```sh
go vet ./...
go test -race -count=1 ./...
```

Tests use loopback networking and a local Unix socket. No external API or database is required.
