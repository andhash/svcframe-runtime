// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/andhash/svcframe-runtime"
)

// Update is the PUT /egress request body. Pair the revision from GET /egress
// with the entire replacement configuration.
type Update struct {
	Revision string `json:"revision"`
	Config   Config `json:"config"`
}

type controlView struct {
	View
	Config          configFile       `json:"config"`
	AdaptiveLimits  []AdaptiveLimit  `json:"adaptive_limits,omitempty"`
	AdmissionStats  *AdmissionStats  `json:"admission_stats,omitempty"`
	ServiceCircuits []ServiceCircuit `json:"service_circuits,omitempty"`
}

// Listen starts serving GET and PUT /egress on a mode 0600 Unix socket and
// returns after startup. Use an absolute path of at most 100 bytes in an
// existing directory with no group or other permissions. Cancel ctx to stop
// the listener. Both methods return a [View] on success. PUT takes an [Update].
// The config field in either direction can also include failure_windows
// and aimd from [Configuration], relative_budgets from [RelativeBudgets],
// admission from [AdmissionConfig], aimd_recovery from [AIMDRecoveryConfig]
// and service_breaker from [ServiceBreakerConfig].
// Omit any of these fields to preserve it or send
// {} to clear it. With AIMD enabled, adaptive_limits shows live limits.
func (m *Manager) Listen(ctx context.Context, path string) error {
	if !filepath.IsAbs(path) || len(path) > 100 {
		return errors.New("invalid egress socket path")
	}
	info, err := os.Stat(filepath.Dir(path))
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return errors.New("egress socket requires a private directory")
	}
	if st, err := os.Lstat(path); err == nil {
		if st.Mode()&os.ModeSocket == 0 {
			return errors.New("egress socket path occupied")
		}
		conn, err := net.DialTimeout("unix", path, time.Second)
		if err == nil {
			conn.Close()
			return errors.New("egress already running")
		}
		if err = os.Remove(path); err != nil {
			return err
		}
	}
	l, err := net.Listen("unix", path)
	if err != nil {
		return err
	}
	if err = os.Chmod(path, 0600); err != nil {
		l.Close()
		return err
	}
	mux := http.NewServeMux()
	for _, method := range []string{"GET", "PUT"} {
		mux.HandleFunc(method+" /egress", m.control)
	}
	srv := svcframe.Server("", mux)
	go func() { <-ctx.Done(); srv.Close() }()
	go srv.Serve(l)
	return nil
}
func (m *Manager) control(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	if r.Method == http.MethodPut {
		var update struct {
			Revision string `json:"revision"`
			Config   struct {
				Settings
				AIMD            *AIMDConfig           `json:"aimd"`
				RelativeBudgets *RelativeBudgets      `json:"relative_budgets"`
				Admission       *AdmissionConfig      `json:"admission"`
				AIMDRecovery    *AIMDRecoveryConfig   `json:"aimd_recovery"`
				ServiceBreaker  *ServiceBreakerConfig `json:"service_breaker"`
			} `json:"config"`
		}
		err := svcframe.DecodeJSON(r.Body, &update, 64<<10)
		if err == nil {
			// Preserve optional settings omitted by legacy controllers.
			c := update.Config
			err = m.apply(update.Revision, func(next *configFile) {
				if c.FailureWindows == nil {
					next.replaceConfig(c.Config)
				} else {
					next.Settings = c.Settings
				}
				if c.AIMD != nil {
					next.AIMD = *c.AIMD
				}
				if c.RelativeBudgets != nil {
					next.RelativeBudgets = *c.RelativeBudgets
				}
				if c.AIMDRecovery != nil {
					next.AIMDRecovery = *c.AIMDRecovery
				}
				if c.ServiceBreaker != nil {
					next.ServiceBreaker = *c.ServiceBreaker
				}
				if c.Admission != nil {
					next.Admission = *c.Admission
				}
			})
		}
		if err != nil {
			status, code := 400, "invalid_egress"
			if errors.Is(err, ErrConflict) {
				status, code = 409, "egress_changed"
			}
			if errors.Is(err, ErrInUse) {
				status, code = 409, "egress_in_use"
			}
			var fs *os.PathError
			if errors.As(err, &fs) {
				status, code = 500, "egress_storage"
			}
			w.WriteHeader(status)
			json.NewEncoder(w).Encode(map[string]string{"error": code})
			return
		}
	}
	var v controlView
	v.View = m.view(&v)
	if len(v.Config.FailureWindows) == 0 && !v.Config.AIMD.Enabled && !v.Config.AIMDRecovery.Enabled &&
		v.Config.RelativeBudgets == (RelativeBudgets{}) && v.AdmissionStats == nil && !v.Config.ServiceBreaker.Enabled {
		json.NewEncoder(w).Encode(v.View)
		return
	}
	json.NewEncoder(w).Encode(v)
}
