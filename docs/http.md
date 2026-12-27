# HTTP services

[README](../README.md) · [Runnable service](../examples/service/main.go) · [Go examples](../example_test.go)

The root import is `"github.com/andhash/svcframe-runtime"`. Its package
name is `svcframe`. Build your application handler first, wrap it with
`Runtime.Handler` and pass the result to your server.

## Liveness and readiness

| Request | When to use it | Response |
| --- | --- | --- |
| `GET /livez` | Check whether the HTTP process responds | Always `200` with `ok: true` |
| `GET /readyz` | Decide whether to send traffic | `200` if `Ready` is nil or returns true, otherwise `503` with `ok: false` |

Both handlers also match `HEAD`. They set `Content-Type: application/json`
and `Cache-Control: no-store`. For a service still loading its data, a
readiness response might look like this.

```json
{"ok":false,"version":"1.0.0","revision":"build-42"}
```

`version` is always present. An empty `Revision` omits `revision`. The
application supplies both strings. The [example](../examples/service/main.go)
reads `SVCFRAME_REVISION` itself. Keep these values suitable for callers
who can reach the probes.

`Ready` runs on each readiness request and can run concurrently. Keep it
cheap, for example by reading an `atomic.Bool` updated by a background
worker. A failed check only changes the probe response. If you need to
reject application requests during warm-up, add a guard to your handler.

The probe mux runs before the app. Middleware mounted inside the app
cannot authenticate or log these probes. Wrap the result of `rt.Handler(app)`
if the middleware needs to see every request.

## Register routes and choose credentials

```go
policy := svcframe.AccessPolicy{
    EnablePublic:  true,
    InternalToken: os.Getenv("SERVICE_READ_TOKEN"),
    AdminToken:    os.Getenv("SERVICE_ADMIN_TOKEN"),
}
mux := http.NewServeMux()
policy.Register(mux, "GET /about", svcframe.Public, about)
policy.Register(mux, "GET /status", svcframe.Internal, status)
policy.Register(mux, "POST /drain", svcframe.Admin, drain)
```

Here `about`, `status` and `drain` are your `http.HandlerFunc` handlers.
Use `policy.Wrap(access, handler)` to mount a handler in another router.
Only routes you register or wrap receive the policy.

| Access | What allows the request | When credentials or access are disabled |
| --- | --- | --- |
| `Public` | `EnablePublic: true`, no token needed | `Register` skips the pattern, so a catch-all may still match. `Wrap` returns `404`. |
| `Internal` | Internal **or** admin token | `503` if both tokens are empty |
| `Admin` | Admin token only | `503` if the admin token is empty |

Send `Authorization: Bearer <token>`. Use distinct tokens for the two roles.
A configured route with a missing or wrong token returns `401`, including
an internal token on an admin route. The policy never emits `403`.
Look for `WWW-Authenticate: Bearer`
and `{"error":"unauthorized"}`. A `503` with `{"error":"unconfigured"}`
means the service needs credentials. Protected handlers set
`Cache-Control: no-store` before calling the application.

The policy is copied when handlers are built. To rotate credentials,
rebuild the handlers with the new policy. `svcframe.Bearer(r, token)`
checks a single non-empty token if you need custom middleware.

## Load and validate a JSON file

`LoadConfig[T]` opens a file, decodes a single JSON value into `T` and
then calls your validator. Use a struct to catch unknown fields. Validate
required fields explicitly because absent fields can keep their zero values.

For a file containing `{"listen":"127.0.0.1:18080"}`, this loader also
rejects an empty address.

```go
package service

import (
    "errors"
    "strings"

    "github.com/andhash/svcframe-runtime"
)

type Config struct {
    Listen string `json:"listen"`
}

func Load(path string) (Config, error) {
    return svcframe.LoadConfig(path, func(c Config) error {
        if strings.TrimSpace(c.Listen) == "" {
            return errors.New("listen is required")
        }
        return nil
    })
}
```

Check the error before using the returned value. Use
`svcframe.LoadConfig[Config](path, nil)` to skip validation. The file
limit is **64 KiB** including whitespace. For an `io.Reader` and your own
byte limit, use `svcframe.DecodeJSON(r, &cfg, limit)`. Both paths reject
trailing JSON values and unknown struct fields.

## Start and stop the server

```go
ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
defer stop()
srv := svcframe.Server("127.0.0.1:18080", rt.Handler(mux))
return svcframe.Serve(ctx, srv, 10*time.Second)
```

`Server` returns a configurable `*http.Server`. It sets `ReadHeaderTimeout`
to 5 seconds, `ReadTimeout` to 10 seconds and `IdleTimeout` to 60 seconds.
`WriteTimeout` remains zero. Set any additional limits before calling
`Serve`, which uses `ListenAndServe` for plain HTTP. For a TLS listener,
use the wrapped handler with your own server lifecycle.

On cancellation, `Serve` calls `Shutdown` with a fresh timeout. If that
fails, it calls `Close` and returns the shutdown and close errors together.
A clean stop returns nil. A listen failure such as a port already in use
is returned to the caller.

For graceful draining behind a load balancer, signal unready first, allow
the balancer to observe it, then cancel the server context. The
[example service](../examples/service/main.go) separates those steps into
`POST /drain` and **Ctrl+C**.
