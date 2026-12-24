package zeta_test

import (
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	zeta "github.com/ClaudioAlbertin/zetadb/clients/go"
	"github.com/ClaudioAlbertin/zetadb/clients/go/internal/testserver"
)

// TestMain runs a server for the examples, which cannot start or skip one
// themselves. Without ZETA_SERVER it skips them, as the tests that need a
// server skip themselves.
func TestMain(m *testing.M) {
	flag.Parse()
	bin := os.Getenv("ZETA_SERVER")
	if bin == "" {
		skip := flag.Lookup("test.skip").Value
		pattern := "^Example"
		if given := skip.String(); given != "" {
			pattern = given + "|" + pattern
		}
		if err := skip.Set(pattern); err != nil {
			panic(err)
		}
		os.Exit(m.Run())
	}
	stop, err := serveExamples(bin)
	code := 1
	if err != nil {
		fmt.Fprintln(os.Stderr, "the examples' server:", err)
	} else {
		code = m.Run()
	}
	stop()
	os.Exit(code)
}

// serveExamples starts a server, connects db to it and stores what the
// examples read. Call stop in any case.
func serveExamples(bin string) (stop func(), err error) {
	stop = func() {}
	dir, err := os.MkdirTemp("", "zeta-examples")
	if err != nil {
		return stop, err
	}
	stop = func() { os.RemoveAll(dir) }
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return stop, err
	}
	addr := l.Addr().String()
	l.Close()
	server := exec.Command(bin, "--listen", addr, "--data", filepath.Join(dir, "data"), "--admin", "off")
	if err := testserver.Start(server); err != nil {
		return stop, err
	}
	stop = func() {
		if db != nil {
			db.Close()
		}
		server.Process.Kill()
		server.Wait()
		os.RemoveAll(dir)
	}
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if db, err = zeta.Connect(ctx, addr); err == nil {
			break
		}
		if time.Now().After(deadline) {
			return stop, err
		}
	}
	patient := db.WithTimeout(20 * time.Second)
	err = errors.Join(
		patient.CreateKeyspace(ctx, "users", zeta.UniqueIndex("email")),
		patient.CreateKeyspace(ctx, "orders", zeta.Index("status")),
		patient.CreateKeyspace(ctx, "stock"),
		patient.CreateKeyspace(ctx, "carts"),
		patient.CreateKeyspace(ctx, "notes"),
		patient.CreateKeyspace(ctx, "prices"),
	)
	if err != nil {
		return stop, err
	}
	_, err = patient.Txn(ctx,
		zeta.PutOp("users", zeta.Key(1), []byte("Ada"), zeta.IndexKey("email", "ada@example.com")),
		zeta.PutOp("users", zeta.Key(2), []byte("Grace"), zeta.IndexKey("email", "grace@example.com")),
		zeta.PutOp("orders", zeta.Key(1, 1001), []byte("lamp"), zeta.IndexKey("status", "shipped")),
		zeta.PutOp("orders", zeta.Key(1, 1002), []byte("desk"), zeta.IndexKey("status", "open")),
		zeta.PutOp("orders", zeta.Key(1, 1003), []byte("rug"), zeta.IndexKey("status", "shipped")),
		zeta.PutOp("stock", zeta.Key("lamp"), zeta.EncodeNumber(3)),
		zeta.PutOp("stock", zeta.Key("rug"), zeta.EncodeNumber(1000)),
		zeta.PutOp("notes", zeta.Key("todo"), []byte("buy milk")),
	)
	return stop, err
}
