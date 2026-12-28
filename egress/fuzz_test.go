// SPDX-License-Identifier: Apache-2.0

package egress

import (
	"encoding/json"
	"testing"
)

// Validation fills in defaults. A saved policy must still validate and
// have the same revision after a reload.
func FuzzConfig(f *testing.F) {
	f.Add([]byte(`{}`))
	f.Add([]byte(`{"enabled":true,"policies":{"api":{"mode":"system","deadline_ms":50}}}`))
	f.Add([]byte(`{"addresses":{"a":{"ip":"127.0.0.1","enabled":true},"b":{"ip":"::1","enabled":true}},"policies":{"api":{"mode":"failover","addresses":["a","b"]}}}`))
	f.Add([]byte(`{"policies":{"api":{"mode":"fixed","addresses":["missing"]}}}`))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 64<<10 {
			return
		}
		var c Config
		if json.Unmarshal(data, &c) != nil || c.validate(nil) != nil {
			return
		}
		for name, p := range c.Policies {
			if p.Attempts < 1 || p.Attempts > 6 || p.Connect < 10 || p.Connect > p.Deadline || p.Breaker.Failure < 1 {
				t.Fatalf("invalid normalized policy %q: %+v", name, p)
			}
		}
		raw, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		var next Config
		if err = json.Unmarshal(raw, &next); err != nil {
			t.Fatal(err)
		}
		if err = next.validate(nil); err != nil {
			t.Fatalf("saved config rejected: %v", err)
		}
		if revision(c) != revision(next) {
			t.Fatal("normalization changed the revision on reload")
		}
	})
}
