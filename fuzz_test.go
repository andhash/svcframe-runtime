// SPDX-License-Identifier: Apache-2.0

package svcframe_test

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/andhash/svcframe-runtime"
)

// RawMessage isolates the single-value and byte-limit contract from the
// application schema. Whitespace counts toward the limit too.
func FuzzDecodeJSON(f *testing.F) {
	for _, s := range []string{`{"ok":true}`, "null ", "[] {}", "1e20", "{", ""} {
		f.Add([]byte(s), uint16(len(s)))
		if len(s) > 0 {
			f.Add([]byte(s), uint16(len(s)-1))
		}
	}
	f.Fuzz(func(t *testing.T, data []byte, limit uint16) {
		var raw json.RawMessage
		err := svcframe.DecodeJSON(bytes.NewReader(data), &raw, int64(limit))
		want := len(data) <= int(limit) && json.Valid(data)
		if (err == nil) != want {
			t.Fatalf("length %d, limit %d: want success=%v, got %v", len(data), limit, want, err)
		}
	})
}
