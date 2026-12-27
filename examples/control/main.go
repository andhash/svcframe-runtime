// SPDX-License-Identifier: Apache-2.0

// Command control serves the egress management API in a private directory.
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/andhash/svcframe-runtime/egress"
)

func main() {
	if len(os.Args) != 2 {
		log.Fatal("usage: control /absolute/private/directory")
	}
	dir := os.Args[1]
	m, err := egress.Open(filepath.Join(dir, "egress.json"), nil)
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	socket := filepath.Join(dir, "control.sock")
	if err := m.Listen(ctx, socket); err != nil {
		log.Fatal(err)
	}
	log.Printf("Listening on %s", socket)
	<-ctx.Done()
}
