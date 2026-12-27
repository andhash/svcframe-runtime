// SPDX-License-Identifier: Apache-2.0

// Package svcframe defines the application side of the SvcFrame contract.
package svcframe

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

// Probe is the JSON contract of /readyz and /livez.
type Probe struct {
	OK       bool   `json:"ok"`
	Version  string `json:"version"`
	Revision string `json:"revision,omitempty"`
}

// Runtime adds probes to an existing application. Ready may be nil if
// initialization finishes before the caller starts accepting requests.
type Runtime struct {
	Version  string
	Revision string
	Ready    func() bool
}

// Handler reserves the two probe endpoints and delegates all other requests to app.
func (rt Runtime) Handler(app http.Handler) http.Handler {
	mux := http.NewServeMux()
	probe := func(w http.ResponseWriter, ok bool) {
		w.Header().Set("Cache-Control", "no-store")
		status := http.StatusOK
		if !ok {
			status = http.StatusServiceUnavailable
		}
		writeJSON(w, status, Probe{OK: ok, Version: rt.Version, Revision: rt.Revision})
	}
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) {
		probe(w, true)
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		probe(w, rt.Ready == nil || rt.Ready())
	})
	mux.Handle("/", app)
	return mux
}

// Server constructs a server with bounded header, request and idle times.
func Server(address string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr: address, Handler: handler, ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second,
	}
}

// Serve stops accepting traffic on cancellation and gives active requests time to finish.
func Serve(ctx context.Context, srv *http.Server, timeout time.Duration) error {
	listening := make(chan error, 1)
	go func() { listening <- srv.ListenAndServe() }()
	select {
	case err := <-listening:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		if err := srv.Shutdown(shutdown); err != nil {
			return errors.Join(err, srv.Close())
		}
		return nil
	}
}

// LoadConfig loads versioned, typed JSON configuration. validate runs before
// the caller may start serving. Other configuration sources can use the same validation.
func LoadConfig[T any](path string, validate func(T) error) (T, error) {
	var config T
	file, err := os.Open(path)
	if err != nil {
		return config, err
	}
	defer file.Close()
	if err := DecodeJSON(file, &config, 64<<10); err != nil {
		return config, err
	}
	if validate != nil {
		err = validate(config)
	}
	return config, err
}

// DecodeJSON accepts one JSON value within limit bytes and rejects unknown struct fields.
func DecodeJSON(r io.Reader, target any, limit int64) error {
	limited := &io.LimitedReader{R: r, N: limit + 1}
	dec := json.NewDecoder(limited)
	dec.DisallowUnknownFields()
	if err := dec.Decode(target); err != nil {
		return err
	}
	if err := dec.Decode(new(json.RawMessage)); err != io.EOF || limited.N == 0 {
		return fmt.Errorf("expected a single JSON value within %d bytes", limit)
	}
	return nil
}

// Access identifies the credentials required for an application route.
type Access uint8

const (
	Public Access = iota
	Internal
	Admin
)

// AccessPolicy registers public routes explicitly and gates internal and admin
// routes by role. Admin credentials may also use internal routes.
type AccessPolicy struct {
	EnablePublic  bool
	InternalToken string
	AdminToken    string
}

// Register attaches a protected handler and omits disabled public routes.
func (p AccessPolicy) Register(mux *http.ServeMux, pattern string, access Access, handler http.HandlerFunc) {
	if access == Public && !p.EnablePublic {
		return
	}
	mux.HandleFunc(pattern, p.Wrap(access, handler))
}

// Wrap applies the route policy to a handler mounted by the application.
func (p AccessPolicy) Wrap(access Access, handler http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if access == Public {
			if p.EnablePublic {
				handler(w, r)
			} else {
				http.NotFound(w, r)
			}
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		if p.AdminToken == "" && (access != Internal || p.InternalToken == "") {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "unconfigured"})
			return
		}
		if !Bearer(r, p.AdminToken) && !(access == Internal && Bearer(r, p.InternalToken)) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		handler(w, r)
	}
}

// Bearer compares a request bearer credential with a non-empty configured token.
func Bearer(r *http.Request, token string) bool {
	scheme, got, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	return token != "" && ok && strings.EqualFold(scheme, "Bearer") &&
		subtle.ConstantTimeCompare([]byte(strings.TrimSpace(got)), []byte(token)) == 1
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
