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
// cannot silently break an already installed agent. The second PUT uses a
// stale revision, which must leave the accepted file untouched.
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
			Revision string `json:"revision"`
			Error    string `json:"error"`
		}
		if err = json.NewDecoder(resp.Body).Decode(&data); err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != status || (status == 409 && data.Error != "egress_changed") || (status == 200 && data.Revision == "") {
			t.Fatalf("%s returned %d %+v", method, resp.StatusCode, data)
		}
		return data.Revision
	}
	old := call("GET", "", 200)
	update := `{"revision":"` + old + `","config":{"enabled":true,"policies":{"web":{"mode":"system"}}}}`
	rev := call("PUT", update, 200)
	call("PUT", update, 409)
	saved, err := egress.Open(file, nil)
	if err != nil {
		t.Fatal(err)
	}
	if rev == old || !saved.Has("web") || saved.View().Revision != rev {
		t.Fatal("policy did not survive reload")
	}
}
