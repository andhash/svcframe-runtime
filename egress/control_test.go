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
	var settings egress.Settings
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
			Revision string          `json:"revision"`
			Error    string          `json:"error"`
			Config   egress.Settings `json:"config"`
		}
		if err = json.NewDecoder(resp.Body).Decode(&data); err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != status || (status == 409 && data.Error != "egress_changed") || (status == 200 && data.Revision == "") {
			t.Fatalf("%s returned %d %+v", method, resp.StatusCode, data)
		}
		settings = data.Config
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
	put := func(windows string, status int) string {
		return call("PUT", `{"revision":"`+rev+`","config":{"enabled":true,"policies":{"web":{"mode":"system"}}`+windows+`}}`, status)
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
	if put(`,"failure_windows":{}`, 200) == rev || len(settings.FailureWindows) != 0 {
		t.Fatal("explicit empty map did not clear the window")
	}
}
