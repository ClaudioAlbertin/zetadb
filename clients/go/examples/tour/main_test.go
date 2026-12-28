package main

import (
	"bytes"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ClaudioAlbertin/zetadb/clients/go/internal/testserver"
)

// The tour works, also a second time on the same data.
func TestTour(t *testing.T) {
	bin := os.Getenv("ZETA_SERVER")
	if bin == "" {
		t.Skip("ZETA_SERVER is not set: run scripts/test-go.sh")
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	l.Close()
	server := testserver.Command(bin, "--listen", addr, "--admin", "off", "--data", filepath.Join(t.TempDir(), "data"))
	var log bytes.Buffer
	server.Stdout, server.Stderr = &log, &log
	require.NoError(t, server.Start())
	t.Cleanup(func() {
		server.Process.Kill()
		server.Wait()
		if t.Failed() {
			t.Log(log.String())
		}
	})
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		nc, err := net.Dial("tcp", addr)
		if err == nil {
			nc.Close()
			break
		}
		require.False(t, time.Now().After(deadline), "cannot connect: %v", err)
	}
	for range 2 {
		require.NoError(t, tour(t.Context(), addr))
	}
}
