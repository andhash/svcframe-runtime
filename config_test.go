// SPDX-License-Identifier: Apache-2.0

package svcframe_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/andhash/svcframe-runtime"
)

func TestLoadConfig(t *testing.T) {
	type config struct{ Name string }
	file := filepath.Join(t.TempDir(), "service.json")
	if _, err := svcframe.LoadConfig[config](file, nil); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing file: %v", err)
	}
	write := func(data string) {
		t.Helper()
		if err := os.WriteFile(file, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	data := `{"Name":"catalog"}`
	limit := data + strings.Repeat(" ", (64<<10)-len(data))
	write(limit)
	if got, err := svcframe.LoadConfig[config](file, nil); err != nil || got.Name != "catalog" {
		t.Fatalf("64 KiB: %+v, %v", got, err)
	}
	invalid := errors.New("invalid service")
	validate := func(c config) error {
		if c.Name != "catalog" {
			t.Fatalf("validator received %+v", c)
		}
		return invalid
	}
	if _, err := svcframe.LoadConfig(file, validate); !errors.Is(err, invalid) {
		t.Fatalf("validation: %v", err)
	}
	unexpected := func(config) error {
		t.Fatal("validated invalid JSON")
		return nil
	}
	for _, input := range []string{limit + " ", data + " {}", `{"extra":true}`, `{`} {
		write(input)
		if _, err := svcframe.LoadConfig(file, unexpected); err == nil {
			t.Fatalf("accepted invalid file of %d bytes", len(input))
		}
	}
}
