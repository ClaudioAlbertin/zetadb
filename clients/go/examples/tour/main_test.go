package main

import (
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/ClaudioAlbertin/zetadb/clients/go/internal/testserver"
)

// The tour works, also a second time on the same data.
func TestTour(t *testing.T) {
	bin := os.Getenv("ZETA_SERVER")
	if bin == "" {
		t.Skip("ZETA_SERVER is not set: run scripts/test-go.sh")
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	server := exec.Command(bin, "--listen", addr, "--admin", "off", "--data", filepath.Join(t.TempDir(), "data"))
	if err := testserver.Start(server); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Process.Kill(); server.Wait() })
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		nc, err := net.Dial("tcp", addr)
		if err == nil {
			nc.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
	}
	for range 2 {
		if err := tour(t.Context(), addr); err != nil {
			t.Fatal(err)
		}
	}
}
