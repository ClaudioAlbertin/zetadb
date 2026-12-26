package zeta_test

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	zeta "github.com/ClaudioAlbertin/zetadb/clients/go"
	"github.com/ClaudioAlbertin/zetadb/clients/go/internal/testserver"
	pb "github.com/ClaudioAlbertin/zetadb/clients/go/internal/zetapb"
)

// These tests run against real servers: ZETA_SERVER names the binary, as
// scripts/test-go.sh sets it. Without it they are skipped.

type cluster struct {
	addrs []string
	nodes []*exec.Cmd
	args  [][]string // of each node, to start it again
}

// start runs a cluster of n nodes with this many ranges, for the test.
func start(t *testing.T, n, ranges int) *cluster {
	t.Helper()
	bin := os.Getenv("ZETA_SERVER")
	if bin == "" {
		t.Skip("ZETA_SERVER is not set: run scripts/test-go.sh")
	}
	cl := &cluster{}
	var peers []string
	for i := range n {
		// A port the system just gave out: free, and not given out again
		// soon.
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		cl.addrs = append(cl.addrs, l.Addr().String())
		peers = append(peers, fmt.Sprintf("%d=%s", i+1, cl.addrs[i]))
		l.Close()
	}
	for i, addr := range cl.addrs {
		args := []string{"--listen", addr, "--data", filepath.Join(t.TempDir(), "data"),
			"--admin", "off", "--ranges", fmt.Sprint(ranges),
		}
		if n > 1 {
			args = append(args, "--id", fmt.Sprint(i+1), "--peers", strings.Join(peers, ","))
		}
		cmd := testserver.Command(bin, args...)
		cl.args = append(cl.args, args)
		log := &strings.Builder{}
		cmd.Stdout, cmd.Stderr = log, log
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		cl.nodes = append(cl.nodes, cmd)
		t.Cleanup(func() {
			cmd.Process.Kill()
			cmd.Wait()
			if t.Failed() {
				t.Logf("node %d:\n%s", i+1, log)
			}
		})
	}
	return cl
}

func (cl *cluster) connect(t *testing.T) *zeta.Client {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		c, err := zeta.Connect(t.Context(), cl.addrs...)
		if err == nil {
			t.Cleanup(c.Close)
			return c.WithTimeout(20 * time.Second)
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
	}
}

func must[T any](v T, err error) func(*testing.T) T {
	return func(t *testing.T) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

func ok(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func is(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("got %v, want %v", err, want)
	}
}

// spec: R-API-1, R-API-2, R-API-7, R-API-9, R-DATA-4, R-DATA-9
func TestRecords(t *testing.T) {
	t.Parallel()
	c, ctx := start(t, 1, 3).connect(t), t.Context()
	by := []zeta.KeyspaceOption{zeta.Index("tenant"), zeta.UniqueIndex("email")}
	ok(t, c.CreateKeyspace(ctx, "users", by...))
	ok(t, c.CreateKeyspace(ctx, "users", by...))
	is(t, c.CreateKeyspace(ctx, "users"), zeta.ErrAlreadyExists)
	ok(t, c.CreateKeyspace(ctx, "quiet", zeta.NoChangeFeed()))
	ok(t, c.CreateIndex(ctx, "quiet", zeta.Index("late")))

	// Every type of key component survives the trip.
	pk := zeta.Key(nil, []byte{0, 255}, "é", int64(-1), uint64(1), 2.5, true, zeta.UUID{9}, time.Now().UTC().Truncate(time.Microsecond))
	email, tenant := zeta.IndexKey("email", "a@x"), zeta.IndexKey("tenant", uint64(7), uint64(1))
	v := must(c.Insert(ctx, "users", pk, []byte("alice"), tenant, email))(t)
	_, err := c.Insert(ctx, "users", pk, nil)
	is(t, err, zeta.ErrAlreadyExists)
	var e *zeta.Error
	_, err = c.Put(ctx, "users", pk, nil, zeta.IfVersion(v+1))
	if !errors.As(err, &e) || !errors.Is(err, zeta.ErrConditionFailed) || e.CurrentVersion == nil || *e.CurrentVersion != v {
		t.Fatal(err)
	}
	want := &zeta.Record{PK: pk, Value: []byte("alice"), Version: v, IndexKeys: []zeta.IndexedKey{email, tenant}}
	for _, key := range []zeta.RecordKey{pk, email} {
		if r := must(c.Get(ctx, "users", key))(t); !reflect.DeepEqual(r, want) {
			t.Fatalf("%+v", r)
		}
	}
	_, err = c.Put(ctx, "users", zeta.Key(2), nil, email)
	is(t, err, zeta.ErrUniqueViolation)

	// Index keys: added, removed, left alone by an update, and cleared by a
	// put that sets none.
	alias := zeta.IndexKey("email", "b@x")
	must(c.AddIndexKeys(ctx, "users", pk, alias))(t)
	must(c.RemoveIndexKeys(ctx, "users", pk, email))(t)
	must(c.Update(ctx, "users", pk, []byte("al")))(t)
	r := must(c.Get(ctx, "users", alias))(t)
	if string(r.Value) != "al" || len(r.IndexKeys) != 2 {
		t.Fatalf("%+v", r)
	}
	must(c.Put(ctx, "users", pk, nil, zeta.IfVersion(r.Version)))(t)
	_, err = c.Get(ctx, "users", alias)
	is(t, err, zeta.ErrNotFound)
	_, err = c.AddIndexKeys(ctx, "users", zeta.Key(404), alias)
	is(t, err, zeta.ErrNotFound)

	_, err = c.Delete(ctx, "users", pk, zeta.IfVersion(v))
	is(t, err, zeta.ErrConditionFailed)
	for _, existed := range []bool{true, false} {
		if got := must(c.Delete(ctx, "users", pk))(t); got != existed {
			t.Fatal(got)
		}
	}
	_, err = c.Get(ctx, "nope", pk)
	is(t, err, zeta.ErrKeyspaceNotFound)

	// Numbers.
	n := zeta.Key("n")
	_, err = c.Increment(ctx, "users", n, 1, zeta.IfExists())
	is(t, err, zeta.ErrConditionFailed)
	if v := must(c.Increment(ctx, "users", n, 5))(t); v != 5 {
		t.Fatal(v)
	}
	_, err = c.Increment(ctx, "users", n, -6, zeta.Min(0))
	if !errors.As(err, &e) || !errors.Is(err, zeta.ErrOutOfRange) || e.Value != 5 {
		t.Fatal(err)
	}
	_, err = c.Increment(ctx, "users", n, 2, zeta.Max(6))
	is(t, err, zeta.ErrOutOfRange)
	if v, ok := zeta.DecodeNumber(must(c.Get(ctx, "users", n))(t).Value); !ok || v != 5 {
		t.Fatal(v, ok)
	}

	// Expiry.
	s := zeta.Key("s")
	must(c.Put(ctx, "users", s, nil, zeta.TTL(300*time.Millisecond)))(t)
	r = must(c.Get(ctx, "users", s))(t)
	if time.Until(r.ExpiresAt) > 300*time.Millisecond {
		t.Fatalf("%+v", r)
	}
	time.Sleep(time.Until(r.ExpiresAt) + 10*time.Millisecond)
	_, err = c.Get(ctx, "users", s)
	is(t, err, zeta.ErrNotFound)
}

// The client learns the largest request a node takes, and learns it again
// when it has changed: a larger one goes through once it may, and one that
// may not fails at once, and alone.
// spec: R-DATA-8, R-WIRE-1, R-API-5
func TestRequestSizeFollowsTheSetting(t *testing.T) {
	t.Parallel()
	cl, ctx := start(t, 1, 1), t.Context()
	c := cl.connect(t)
	ok(t, c.CreateKeyspace(ctx, "k"))
	large := make([]byte, 16<<20)
	put := func(pk int, v []byte) zeta.WriteOp { return zeta.PutOp("k", zeta.Key(pk), v) }
	restart := func(args ...string) {
		old := cl.nodes[0]
		old.Process.Kill()
		old.Wait()
		cmd := testserver.Command(os.Getenv("ZETA_SERVER"), slices.Concat(cl.args[0], args)...)
		ok(t, cmd.Start())
		t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
		cl.nodes[0] = cmd
	}
	begin := time.Now()
	out := c.Batch(ctx, put(1, nil), put(2, large), put(3, nil))
	ok(t, out[0].Err)
	is(t, out[1].Err, zeta.ErrLimitExceeded)
	ok(t, out[2].Err)
	if d := time.Since(begin); d > 2*time.Second {
		t.Error("took", d)
	}
	restart("--max-value-size", "16MiB")
	must(c.Put(ctx, "k", zeta.Key(2), large))(t)
	must(c.Put(ctx, "k", zeta.Key(2), large, zeta.IfValue(large)))(t)
	if r := must(c.Get(ctx, "k", zeta.Key(2)))(t); len(r.Value) != len(large) {
		t.Error(len(r.Value))
	}
}

// Put replaces a record whole, Insert only creates, and Update changes the
// value and keeps the index keys.
// spec: R-API-11
func TestPutInsertUpdate(t *testing.T) {
	t.Parallel()
	c, ctx, pk := start(t, 1, 1).connect(t), t.Context(), zeta.Key(1)
	ok(t, c.CreateKeyspace(ctx, "k", zeta.Index("email")))
	email := zeta.IndexKey("email", "a@x")
	check := func(value string, keys int, expires bool) {
		t.Helper()
		r := must(c.Get(ctx, "k", pk))(t)
		if string(r.Value) != value || len(r.IndexKeys) != keys || r.ExpiresAt.IsZero() == expires {
			t.Errorf("%+v", r)
		}
	}
	_, err := c.Update(ctx, "k", pk, []byte("x"))
	is(t, err, zeta.ErrNotFound)
	_, err = c.Update(ctx, "k", pk, []byte("x"), zeta.IfVersion(1))
	is(t, err, zeta.ErrNotFound)
	must(c.Insert(ctx, "k", pk, []byte("i"), email, zeta.TTL(time.Hour)))(t)
	check("i", 1, true)
	_, err = c.Insert(ctx, "k", pk, []byte("x"))
	is(t, err, zeta.ErrAlreadyExists)
	check("i", 1, true)
	v := must(c.Update(ctx, "k", pk, []byte("u")))(t)
	check("u", 1, false)
	_, err = c.Update(ctx, "k", pk, []byte("x"), zeta.IfVersion(v-1))
	is(t, err, zeta.ErrConditionFailed)
	must(c.Update(ctx, "k", pk, []byte("v"), zeta.IfValue([]byte("u")), zeta.TTL(time.Hour)))(t)
	check("v", 1, true)
	must(c.Put(ctx, "k", pk, []byte("p")))(t)
	check("p", 0, false)
	must(c.Put(ctx, "k", pk, []byte("q"), email))(t)
	check("q", 1, false)

	// The errors have the same names in a batch and in a transaction.
	insert, update := zeta.InsertOp("k", pk, nil), zeta.UpdateOp("k", zeta.Key(2), nil)
	out := c.Batch(ctx, insert, update, zeta.GetOp("k", pk), zeta.GetOp("k", zeta.Key("no such record")))
	if r := out[2]; r.Err != nil || string(r.Record.Value) != "q" {
		t.Errorf("%+v", r)
	}
	is(t, out[3].Err, zeta.ErrNotFound)
	is(t, out[0].Err, zeta.ErrAlreadyExists)
	is(t, out[1].Err, zeta.ErrNotFound)
	_, err = c.Txn(ctx, insert)
	is(t, err, zeta.ErrAlreadyExists)
	_, err = c.Txn(ctx, zeta.DeleteOp("k", pk), update)
	is(t, err, zeta.ErrNotFound)
	check("q", 1, false)
}

// Adding an index, then creating the keyspace with all of them, works on a
// new database and an old one, however often, as the guides say.
// spec: R-API-4
func TestAddingAnIndexAtStartup(t *testing.T) {
	t.Parallel()
	c, ctx := start(t, 1, 3).connect(t), t.Context()
	user, status := zeta.Index("user"), zeta.Index("status")
	ok(t, c.CreateKeyspace(ctx, "old", user))
	for range 2 {
		for _, k := range []string{"old", "new"} {
			if err := c.CreateIndex(ctx, k, status); err != nil {
				is(t, err, zeta.ErrKeyspaceNotFound)
			}
			ok(t, c.CreateKeyspace(ctx, k, user, status))
		}
	}
	is(t, c.CreateKeyspace(ctx, "old", user), zeta.ErrAlreadyExists)
}

// A time to live changes on its own: by the client's call, in a batch and in
// a transaction. The feed reports it under the version the record had.
// spec: R-API-10, R-API-8, R-TXN-1, R-CDC-2
func TestSetTTL(t *testing.T) {
	t.Parallel()
	c, ctx := start(t, 1, 3).connect(t), t.Context()
	ok(t, c.CreateKeyspace(ctx, "k"))
	pk := zeta.Key("s")
	version := must(c.Put(ctx, "k", pk, []byte("x")))(t)
	// Checks when the record expires, to a minute, and that nothing else
	// about it changed.
	expires := func(r *zeta.Record, in time.Duration) {
		t.Helper()
		if r == nil || r.Version != version || string(r.Value) != "x" || r.ExpiresAt.IsZero() != (in == 0) ||
			in != 0 && (time.Until(r.ExpiresAt)-in).Abs() > time.Minute {
			t.Fatalf("%+v, not in %v", r, in)
		}
	}
	if v := must(c.SetTTL(ctx, "k", pk, time.Hour))(t); v != version {
		t.Fatal(v, version)
	}
	expires(must(c.Get(ctx, "k", pk))(t), time.Hour)

	sub := c.Subscribe(ctx, []string{"k"}, zeta.FromBeginning())
	reported := func() *zeta.Record {
		t.Helper()
		for ev, err := range sub.Events(ctx) {
			ok(t, err)
			if ch, is := ev.(*zeta.Change); is {
				return ch.Record
			}
		}
		return nil
	}
	expires(reported(), time.Hour)

	set := func(ttl time.Duration) zeta.WriteOp { return zeta.SetTTLOp("k", pk, ttl, zeta.IfVersion(version)) }
	missing := zeta.SetTTLOp("k", zeta.Key("none"), time.Hour)
	out := c.Batch(ctx, set(24*time.Hour), missing)
	ok(t, out[0].Err)
	is(t, out[1].Err, zeta.ErrNotFound)
	expires(reported(), 24*time.Hour)

	o := must(c.Txn(ctx, set(zeta.NoTTL)))(t)
	if o[0].Version != version {
		t.Fatal(o)
	}
	expires(reported(), 0)

	must(c.SetTTL(ctx, "k", pk, time.Hour))(t)
	expires(reported(), time.Hour)
	must(c.SetTTL(ctx, "k", pk, zeta.NoTTL))(t)
	expires(reported(), 0)

	must(c.SetTTL(ctx, "k", pk, 50*time.Millisecond))(t)
	time.Sleep(60 * time.Millisecond)
	_, err := c.SetTTL(ctx, "k", pk, time.Hour)
	is(t, err, zeta.ErrNotFound)
}

// A write can depend on a record's exact value: alone, in a batch and in a
// transaction.
// spec: R-API-1, R-API-8, R-TXN-1
func TestIfValue(t *testing.T) {
	t.Parallel()
	c, ctx := start(t, 1, 3).connect(t), t.Context()
	ok(t, c.CreateKeyspace(ctx, "k"))
	pk := zeta.Key("order")
	put := func(value, when string) error {
		_, err := c.Put(ctx, "k", pk, []byte(value), zeta.IfValue([]byte(when)))
		return err
	}
	is(t, put("open", ""), zeta.ErrConditionFailed) // No record has no value.
	must(c.Put(ctx, "k", pk, []byte("open")))(t)
	ok(t, put("paid", "open"))
	for _, v := range []string{"open", "pai", "paid ", ""} {
		is(t, put("sent", v), zeta.ErrConditionFailed)
	}
	out := c.Batch(ctx, zeta.PutOp("k", pk, nil, zeta.IfValue([]byte("open"))))
	is(t, out[0].Err, zeta.ErrConditionFailed)
	remove := func(when string) error {
		_, err := c.Txn(ctx, zeta.Require("k", pk, zeta.IfValue([]byte(when))), zeta.DeleteOp("k", pk))
		return err
	}
	is(t, remove("open"), zeta.ErrConditionFailed)
	ok(t, remove("paid"))
}

// spec: R-TXN-1, R-TXN-4, R-TXN-6
func TestTransactions(t *testing.T) {
	t.Parallel()
	c, ctx := start(t, 1, 3).connect(t), t.Context()
	ks := []string{"a", "b", "c", "d"} // Spread over the ranges.
	for _, k := range ks {
		ok(t, c.CreateKeyspace(ctx, k, zeta.UniqueIndex("u")))
	}
	x := zeta.IndexKey("u", "x")
	var txn []zeta.TxnPart
	for i, k := range ks {
		txn = append(txn, zeta.PutOp(k, zeta.Key(1), []byte{byte(i)}, x), zeta.Require(k, zeta.Key(1), zeta.IfNotExists()))
	}
	txn = append(txn, zeta.IncrementOp("a", zeta.Key(2), 3))
	out := must(c.Txn(ctx, txn...))(t)
	if len(out) != 5 || out[0].Version == 0 || out[4].Value != 3 {
		t.Fatalf("%+v", out)
	}
	_, err := c.Txn(ctx, txn...)
	var aborted *zeta.AbortedError
	if !errors.As(err, &aborted) || len(aborted.Failed) != 4 || !aborted.Failed[3].Requirement || aborted.Failed[3].Position != 3 {
		t.Fatal(err)
	}
	is(t, err, zeta.ErrConditionFailed)
	// By a unique key, and an operation that fails.
	_, err = c.Txn(ctx, zeta.Require("b", x, zeta.IfExists()),
		zeta.DeleteOp("c", zeta.Key(1)), zeta.IncrementOp("a", zeta.Key(2), -4, zeta.Min(0)),
	)
	is(t, err, zeta.ErrOutOfRange)
	if !errors.As(err, &aborted) || aborted.Failed[0].Requirement || aborted.Failed[0].Position != 1 {
		t.Fatal(err)
	}
	must(c.Get(ctx, "c", zeta.Key(1)))(t) // An aborted transaction deleted nothing.
}

// load writes n records with this value, in batches.
func load(t *testing.T, c *zeta.Client, n int, value []byte) {
	t.Helper()
	var ops []zeta.BatchOp
	for i := range n {
		ops = append(ops, zeta.PutOp([]string{"x", "y"}[i%2], zeta.Key(uint64(i%3), uint64(i)), value))
	}
	for part := range slices.Chunk(ops, 1000) {
		for _, r := range c.Batch(t.Context(), part...) {
			ok(t, r.Err)
		}
	}
}

// spec: R-API-8, R-DATA-6, R-CONS-3
func TestBulkAndScans(t *testing.T) {
	t.Parallel()
	c, ctx := start(t, 1, 3).connect(t), t.Context()
	ok(t, c.CreateKeyspace(ctx, "x"))
	ok(t, c.CreateKeyspace(ctx, "y"))
	// 6000 records of 2 KiB.
	load(t, c, 6000, make([]byte, 2<<10))
	// More than a request holds, in large values.
	load(t, c, 40, make([]byte, 512<<10))

	// More than one response holds: the first 20 are large.
	var pks []zeta.Tuple
	for i := 0; i < 2500; i++ {
		i := i % 1000
		pks = append(pks, zeta.Key(uint64(2*i%3), uint64(2*i)))
	}
	pks = append(pks, zeta.Key("none"))
	got := must(c.GetMany(ctx, "x", pks))(t)
	if len(got) != len(pks) {
		t.Fatal(len(got))
	}
	for i, r := range got {
		if (i == 2500) != (r == nil) || r != nil && !reflect.DeepEqual(r.PK, pks[i]) {
			t.Fatalf("%d: %+v", i, r)
		}
	}

	scan := func(c *zeta.Client, what zeta.Span, opts ...zeta.ScanOption) (keys []uint64) {
		t.Helper()
		for item, err := range c.Scan(ctx, "x", what, opts...) {
			ok(t, err)
			keys = append(keys, item.Key[1].(uint64))
		}
		return keys
	}
	one := zeta.KeyPrefix(uint64(1))
	var want []uint64
	for i := uint64(4); i < 6000; i += 6 {
		want = append(want, i)
	}
	modes := []zeta.ReadMode{zeta.ReadStrong(), zeta.ReadSession(), zeta.ReadBounded(time.Minute), zeta.ReadAsOf(c.SessionTS())}
	for _, m := range modes {
		if got := scan(c.WithReadMode(m), one); !slices.Equal(got, want) {
			t.Fatal(m, len(got))
		}
	}
	if got := scan(c, one, zeta.Limit(300)); !slices.Equal(got, want[:300]) {
		t.Fatal(got)
	}
	low := zeta.KeyRange(zeta.Included(zeta.Key(uint64(1))), zeta.Excluded(zeta.Key(uint64(1), uint64(28))))
	if got := scan(c, low, zeta.Reverse()); !slices.Equal(got, []uint64{22, 16, 10, 4}) {
		t.Fatal(got)
	}
	// By page, all of one snapshot, whatever is written in between.
	first := must(c.ScanPage(ctx, "x", one, nil, zeta.Limit(600)))(t)
	must(c.Delete(ctx, "x", zeta.Key(uint64(1), uint64(5998))))(t)
	second := must(c.ScanPage(ctx, "x", one, first.Cursor, zeta.Limit(600)))(t)
	if len(first.Items) != 600 || len(second.Items) != 400 || second.Cursor != nil || first.TS != second.TS {
		t.Fatal(len(first.Items), len(second.Items), second.Cursor, first.TS, second.TS)
	}
	_, err := c.WithReadMode(zeta.ReadAsOf(zeta.TimestampAt(time.Now().Add(-time.Hour)))).Get(ctx, "x", pks[0])
	is(t, err, zeta.ErrSnapshotExpired)

	if n := must(c.DeleteRange(ctx, "x", zeta.KeyPrefix(uint64(1))))(t); n != 999 {
		t.Fatal(n)
	}
	if n := must(c.DeleteRange(ctx, "x", zeta.KeyRange(zeta.Unbounded(), zeta.Unbounded())))(t); n != 2000 {
		t.Fatal(n)
	}
}

// A read says on request which snapshot it read, whether it found a record or
// not, and a read at that timestamp finds the same.
// spec: R-CONS-4, R-CONS-6
func TestReadReportsItsTimestamp(t *testing.T) {
	t.Parallel()
	c, ctx := start(t, 1, 1).connect(t), t.Context()
	ok(t, c.CreateKeyspace(ctx, "k", zeta.UniqueIndex("email")))
	pk, email := zeta.Key(1), zeta.IndexKey("email", "a@x")
	var before, byPK, byIndex, ofMany, deleted zeta.Timestamp
	_, err := c.Get(ctx, "k", pk, zeta.WithTS(&before))
	is(t, err, zeta.ErrNotFound)
	must(c.Put(ctx, "k", pk, []byte("old"), email))(t)
	written := c.SessionTS()

	// Whether read by its key, by an index or among many. The last are more
	// than one request has.
	pks := slices.Repeat([]zeta.Tuple{pk}, 2500)
	old := must(c.Get(ctx, "k", pk, zeta.WithTS(&byPK)))(t)
	if r := must(c.Get(ctx, "k", email, zeta.WithTS(&byIndex)))(t); !reflect.DeepEqual(r, old) {
		t.Fatal(r)
	}
	many := must(c.GetMany(ctx, "k", pks, zeta.WithTS(&ofMany)))(t)
	if len(many) != len(pks) || !reflect.DeepEqual(many[2499], old) {
		t.Fatal(len(many))
	}
	must(c.Delete(ctx, "k", pk))(t)
	_, err = c.Get(ctx, "k", email, zeta.WithTS(&deleted))
	is(t, err, zeta.ErrNotFound)
	stamps := []zeta.Timestamp{before, written, byPK, byIndex, ofMany, deleted}
	if before == 0 || before == written || ofMany == deleted || !slices.IsSorted(stamps) {
		t.Fatal(stamps)
	}

	for _, at := range []struct {
		ts   zeta.Timestamp
		want *zeta.Record
	}{{before, nil}, {byPK, old}, {byIndex, old}, {ofMany, old}, {deleted, nil}} {
		then := c.WithReadMode(zeta.ReadAsOf(at.ts))
		var one, two zeta.Timestamp
		r, err := then.Get(ctx, "k", pk, zeta.WithTS(&one))
		if at.want == nil {
			is(t, err, zeta.ErrNotFound)
		} else {
			ok(t, err)
		}
		many := must(then.GetMany(ctx, "k", pks[:2], zeta.WithTS(&two)))(t)
		if !reflect.DeepEqual(r, at.want) || !reflect.DeepEqual(many, []*zeta.Record{at.want, at.want}) {
			t.Errorf("as of %d: %+v, %+v", at.ts, r, many)
		}
		if one != at.ts || two != at.ts {
			t.Errorf("as of %d: reported %d and %d", at.ts, one, two)
		}
	}

	// In a mode that any replica may serve, too.
	for _, mode := range []zeta.ReadMode{zeta.ReadSession(), zeta.ReadBounded(time.Minute)} {
		must(c.Put(ctx, "k", pk, []byte("new")))(t)
		var ts, again zeta.Timestamp
		r, err := c.WithReadMode(mode).Get(ctx, "k", pk, zeta.WithTS(&ts))
		then, errThen := c.WithReadMode(zeta.ReadAsOf(ts)).Get(ctx, "k", pk, zeta.WithTS(&again))
		if ts == 0 || again != ts || !reflect.DeepEqual(r, then) || errors.Is(err, zeta.ErrNotFound) != errors.Is(errThen, zeta.ErrNotFound) {
			t.Errorf("%v: %+v at %d (%v), then %+v at %d (%v)", mode, r, ts, err, then, again, errThen)
		}
	}

	// Of no keys, the session's; and none of a read that fails.
	ts := zeta.Timestamp(0)
	must(c.GetMany(ctx, "k", nil, zeta.WithTS(&ts)))(t)
	if ts != c.SessionTS() {
		t.Error(ts, c.SessionTS())
	}
	ts = 7
	_, err = c.Get(ctx, "none", pk, zeta.WithTS(&ts))
	if err == nil || errors.Is(err, zeta.ErrNotFound) || ts != 7 {
		t.Error(err, ts)
	}
}

// losingAnswers starts a proxy in front of a node that loses the first n
// answers that lose picks: it closes the connection instead, once the node
// has done what it was asked. It returns its address, and how many answers it
// has yet to lose.
func losingAnswers(t *testing.T, node string, n int64, lose func(*pb.Response) bool) (string, *atomic.Int64) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	ok(t, err)
	t.Cleanup(func() { l.Close() })
	left := new(atomic.Int64)
	left.Store(n)
	serve := func(client net.Conn) {
		defer client.Close()
		server, err := net.Dial("tcp", node)
		if err != nil {
			return
		}
		defer server.Close()
		go func() {
			io.Copy(server, client)
			server.Close()
		}()
		r := bufio.NewReader(server)
		for {
			tag, err := r.ReadByte()
			if err != nil {
				return
			}
			size, err := binary.ReadUvarint(r)
			if err != nil {
				return
			}
			body := make([]byte, size)
			if _, err := io.ReadFull(r, body); err != nil {
				return
			}
			var f pb.Frame
			if err := proto.Unmarshal(body, &f); err != nil {
				t.Error(err)
				return
			}
			if resp := f.GetResponse(); resp != nil && lose(resp) && left.Add(-1) >= 0 {
				return
			}
			if _, err := client.Write(append(binary.AppendUvarint([]byte{tag}, size), body...)); err != nil {
				return
			}
		}
	}
	go func() {
		for {
			client, err := l.Accept()
			if err != nil {
				return
			}
			go serve(client)
		}
	}()
	return l.Addr().String(), left
}

// A batch whose answer is lost goes again, more than once if need be, and
// each of its writes has run once: every one has the result, and leaves the
// record, that a single run gives. A step of a range delete whose answer is
// lost goes again too: nothing is missed, only the count is too low.
// spec: R-API-8, R-API-6, R-API-5
func TestBatchSentAgain(t *testing.T) {
	t.Parallel()
	cl := start(t, 1, 1)
	direct, ctx := cl.connect(t), t.Context()
	ok(t, direct.CreateKeyspace(ctx, "k"))
	seven := zeta.EncodeNumber(7)
	fill := func(from, to int) {
		t.Helper()
		var ops []zeta.BatchOp
		for i := from; i < to; i++ {
			ops = append(ops, zeta.PutOp("k", zeta.Key(i), seven))
		}
		for _, r := range direct.Batch(ctx, ops...) {
			ok(t, r.Err)
		}
	}
	// A third each to insert, to count up and to delete, and one that must
	// fail each time.
	fill(200, 301)
	var ops []zeta.BatchOp
	for i := range 100 {
		ops = append(ops, zeta.InsertOp("k", zeta.Key(i), seven))
	}
	for i := 100; i < 200; i++ {
		ops = append(ops, zeta.IncrementOp("k", zeta.Key(i), 1))
	}
	for i := 200; i < 300; i++ {
		ops = append(ops, zeta.DeleteOp("k", zeta.Key(i)))
	}
	ops = append(ops, zeta.InsertOp("k", zeta.Key(300), seven))
	addr, left := losingAnswers(t, cl.addrs[0], 3, func(r *pb.Response) bool { return r.GetBatch() != nil })
	c := must(zeta.Connect(ctx, addr))(t)
	defer c.Close()
	results := c.Batch(ctx, ops...)
	if left.Load() > 0 {
		t.Fatal("not every answer was lost")
	}
	for i, r := range results {
		once := r.Err == nil
		switch i / 100 {
		case 0:
			once = once && r.Version > 0
		case 1:
			once = once && r.Value == 1
		case 2:
			once = once && r.Existed
		case 3:
			once = errors.Is(r.Err, zeta.ErrAlreadyExists)
		}
		if !once {
			t.Errorf("write %d: %+v", i, r)
		}
		rec, err := direct.Get(ctx, "k", zeta.Key(i))
		if i/100 == 2 {
			is(t, err, zeta.ErrNotFound)
			continue
		}
		ok(t, err)
		if n, _ := zeta.DecodeNumber(rec.Value); n != []int64{7, 1, 0, 7}[i/100] {
			t.Errorf("record %d holds %d", i, n)
		}
	}

	// Two steps' worth of records, and one past the end.
	fill(1000, 2501)
	addr, left = losingAnswers(t, cl.addrs[0], 1, func(r *pb.Response) bool { return r.GetDeleteRange() != nil })
	again := must(zeta.Connect(ctx, addr))(t)
	defer again.Close()
	from, to := zeta.Included(zeta.Key(1000)), zeta.Excluded(zeta.Key(2500))
	n := must(again.DeleteRange(ctx, "k", zeta.KeyRange(from, to)))(t)
	if left.Load() > 0 || n != 500 {
		t.Fatalf("deleted %d, not counting those of the lost answer", n)
	}
	var rest []zeta.Tuple
	for item, err := range direct.Scan(ctx, "k", zeta.KeyRange(from, zeta.Unbounded())) {
		ok(t, err)
		rest = append(rest, item.Record.PK)
	}
	if len(rest) != 1 || !rest[0].Equal(zeta.Key(2500)) {
		t.Fatal(rest)
	}
}

// Batches in flight while a node that leads crashes: the client sends each
// again, so that every write succeeds, and none runs twice. One that did would
// fail as a second insert, or count twice. Range deletes go on too, and miss
// nothing.
// spec: R-API-8, R-API-6, R-API-5, R-HA-3
func TestBatchFailover(t *testing.T) {
	t.Parallel()
	cl := start(t, 3, 3)
	c, ctx := cl.connect(t), t.Context()
	// In a range each, which three nodes lead between them.
	ks := []string{"a", "b", "c"}
	for _, k := range ks {
		ok(t, c.CreateKeyspace(ctx, k))
	}
	const writers, batches, each = 8, 40, 50
	var wg sync.WaitGroup
	quarter := make(chan struct{}, writers)
	for w := range writers {
		wg.Go(func() {
			for b := range batches {
				if b == batches/4 {
					quarter <- struct{}{}
				}
				var ops []zeta.BatchOp
				for i := range each {
					ops = append(ops, zeta.InsertOp(ks[i%len(ks)], zeta.Key(w, b, i), nil))
				}
				for _, k := range ks {
					ops = append(ops, zeta.IncrementOp(k, zeta.Key("count"), 1))
				}
				for i, r := range c.Batch(ctx, ops...) {
					if r.Err != nil {
						t.Errorf("writer %d, batch %d, write %d: %v", w, b, i, r.Err)
					}
				}
			}
		})
	}
	// Three steps each, one delete after another until the writers are done.
	stop, deleted := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(deleted)
		for round := 0; ; round++ {
			k, old := ks[round%len(ks)], zeta.KeyPrefix("old", round)
			var ops []zeta.BatchOp
			for i := range 2500 {
				ops = append(ops, zeta.PutOp(k, zeta.Key("old", round, i), nil))
			}
			for _, r := range c.Batch(ctx, ops...) {
				if r.Err != nil {
					t.Errorf("round %d: %v", round, r.Err)
					return
				}
			}
			if _, err := c.DeleteRange(ctx, k, old); err != nil {
				t.Errorf("round %d: %v", round, err)
				return
			}
			for item, err := range c.Scan(ctx, k, old) {
				t.Errorf("round %d: left %+v, %v", round, item, err)
				return
			}
			select {
			case <-stop:
				return
			default:
			}
		}
	}()
	for range writers {
		<-quarter
	}
	cl.nodes[0].Process.Kill()
	wg.Wait()
	close(stop)
	<-deleted
	records := 0
	for _, k := range ks {
		r := must(c.Get(ctx, k, zeta.Key("count")))(t)
		if n, _ := zeta.DecodeNumber(r.Value); n != writers*batches {
			t.Errorf("%s counts %d, want %d", k, n, writers*batches)
		}
		for _, err := range c.Scan(ctx, k, zeta.KeyRange(zeta.Unbounded(), zeta.Unbounded())) {
			ok(t, err)
			records++
		}
	}
	if want := writers*batches*each + len(ks); records != want {
		t.Errorf("%d records, want %d", records, want)
	}
}

// follow applies a subscription to a copy until a watermark at or past ts,
// and returns that event's cursor.
func follow(t *testing.T, sub *zeta.Subscription, mirror map[string]string, ts zeta.Timestamp) zeta.Cursor {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	for ev, err := range sub.Events(ctx) {
		ok(t, err)
		switch e := ev.(type) {
		case *zeta.Change:
			k := fmt.Sprint(e.Keyspace, e.PK)
			if e.Record == nil {
				delete(mirror, k)
			} else {
				mirror[k] = string(e.Record.Value)
			}
		case *zeta.Watermark:
			if e.TS >= ts {
				return e.Cursor
			}
		}
	}
	return nil
}

// spec: R-CDC-1, R-CDC-2, R-CDC-3, R-CDC-4
func TestSubscription(t *testing.T) {
	t.Parallel()
	c, ctx := start(t, 1, 3).connect(t), t.Context()
	ks := []string{"b", "a"}
	want := map[string]string{}
	put := func(k string, i int, v string) {
		must(c.Put(ctx, k, zeta.Key(i), []byte(v)))(t)
		want[fmt.Sprint(k, zeta.Key(int64(i)))] = v
	}
	for _, k := range ks {
		ok(t, c.CreateKeyspace(ctx, k))
		for i := range 400 { // More than a page.
			put(k, i, "old")
		}
	}
	sub := c.Subscribe(ctx, ks, zeta.FromBeginning())
	mirror := map[string]string{}
	cursorTS := c.SessionTS()
	cursor := follow(t, sub, mirror, cursorTS)
	if !reflect.DeepEqual(mirror, want) {
		t.Fatalf("%d records, want %d", len(mirror), len(want))
	}
	now := c.Subscribe(ctx, ks, zeta.FromNow())
	put("a", 3, "new")
	must(c.Delete(ctx, "b", zeta.Key(4)))(t)
	delete(want, fmt.Sprint("b", zeta.Key(4)))
	// Resumed from the cursor, the copy catches up.
	sub = c.Subscribe(ctx, ks, zeta.FromCursor([]byte(string(cursor))))
	follow(t, sub, mirror, c.SessionTS())
	if !reflect.DeepEqual(mirror, want) {
		t.Fatal("the copy differs after a resume")
	}
	fresh := map[string]string{}
	follow(t, now, fresh, c.SessionTS())
	if !reflect.DeepEqual(fresh, map[string]string{fmt.Sprint("a", zeta.Key(3)): "new"}) {
		t.Fatal(fresh)
	}
	// Bounds narrow it, and a timestamp starts it after what came before.
	narrow := map[string]string{fmt.Sprint("b", zeta.Key(4)): "old"}
	follow(t, c.Subscribe(ctx, ks, zeta.FromTimestamp(cursorTS), zeta.KeyPrefix(4)), narrow, c.SessionTS())
	if len(narrow) != 0 {
		t.Fatal(narrow)
	}
	// The loop ends with its context, and can be started again.
	short, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	var err error
	for _, err = range now.Events(short) {
	}
	is(t, err, zeta.ErrDeadlineExceeded)
	put("a", 5, "newer")
	follow(t, now, fresh, c.SessionTS())
	if len(fresh) != 2 {
		t.Fatal(fresh)
	}
}

// Writers go on through the loss of a node, and each write counts exactly
// once, retries included.
// spec: R-API-5, R-API-6, R-CONS-3, R-REPL-4b
func TestFailover(t *testing.T) {
	t.Parallel()
	cl := start(t, 3, 3)
	c, ctx := cl.connect(t), t.Context()
	ks := []string{"a", "b", "c"}
	for _, k := range ks {
		ok(t, c.CreateKeyspace(ctx, k))
	}
	// The leader places the replicas a moment after the cluster has formed.
	for i := 0; ; i++ {
		n := must(c.Admin().Nodes(ctx))(t)
		if len(n) == 3 && n[0].Replicas > 0 {
			break
		}
		if i == 3000 {
			t.Fatalf("%+v", n)
		}
		time.Sleep(10 * time.Millisecond)
	}
	ok(t, c.Admin().SetReplicationFactor(ctx, 4))
	if n := must(c.Admin().ReplicationFactor(ctx))(t); n != 4 {
		t.Fatalf("a replication factor of %d", n)
	}
	const writers, each = 24, 100
	var wg sync.WaitGroup
	half := make(chan struct{}, writers)
	for w := range writers {
		wg.Go(func() {
			session := c.WithReadMode(zeta.ReadSession())
			k, own := ks[w%len(ks)], zeta.Key("own", w)
			for i := range each {
				if i == each/4 {
					half <- struct{}{}
				}
				if _, err := c.Increment(ctx, k, zeta.Key("n"), 1); err != nil {
					t.Errorf("increment: %v", err)
					return
				}
				if _, err := c.Put(ctx, k, own, zeta.EncodeNumber(int64(i))); err != nil {
					t.Errorf("put: %v", err)
					return
				}
				r, err := session.Get(ctx, k, own)
				if err != nil {
					t.Errorf("session read: %v %v", r, err)
					return
				}
				if n, _ := zeta.DecodeNumber(r.Value); n != int64(i) {
					t.Errorf("a session read returned %d after writing %d", n, i)
					return
				}
			}
		})
	}
	for range writers {
		<-half
	}
	cl.nodes[0].Process.Kill()
	wg.Wait()
	for _, k := range ks {
		r := must(c.Get(ctx, k, zeta.Key("n")))(t)
		if n, _ := zeta.DecodeNumber(r.Value); n != writers/int64(len(ks))*each {
			t.Errorf("%s counts %d, want %d", k, n, writers/len(ks)*each)
		}
	}
}
