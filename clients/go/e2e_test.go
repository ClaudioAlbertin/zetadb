package zeta_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	zeta "github.com/ClaudioAlbertin/zetadb/clients/go"
)

// These tests run against real servers: ZETA_SERVER names the binary, as
// scripts/test-go.sh sets it. Without it they are skipped.

type cluster struct {
	addrs []string
	nodes []*exec.Cmd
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
			"--admin", "off", "--ranges", fmt.Sprint(ranges)}
		if n > 1 {
			args = append(args, "--id", fmt.Sprint(i+1), "--peers", strings.Join(peers, ","))
		}
		cmd := exec.Command(bin, args...)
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
	by := []zeta.IndexDef{{Name: "by_tenant"}, {Name: "by_email", Unique: true}}
	ok(t, c.CreateKeyspace(ctx, "users", by...))
	ok(t, c.CreateKeyspace(ctx, "users", by...))
	is(t, c.CreateKeyspace(ctx, "users"), zeta.ErrAlreadyExists)
	ok(t, c.CreateKeyspaceWith(ctx, "quiet", nil, new(false)))
	ok(t, c.CreateIndex(ctx, "quiet", zeta.IndexDef{Name: "late"}))

	// Every type of key component survives the trip.
	pk := zeta.Tuple{nil, []byte{0, 255}, "é", int64(-1), uint64(1), 2.5, true, zeta.UUID{9}, time.Now().UTC().Truncate(time.Microsecond)}
	keys := []zeta.IndexKey{
		{Index: "by_email", Key: zeta.Tuple{"a@x"}}, {Index: "by_tenant", Key: zeta.Tuple{uint64(7), uint64(1)}}}
	put := zeta.Put{Keyspace: "users", PK: pk, Value: []byte("alice"), Keys: zeta.Keys(keys...), Cond: zeta.NotExists()}
	v := must(c.Write(ctx, put))(t).Version
	_, err := c.Write(ctx, put)
	var e *zeta.Error
	if !errors.As(err, &e) || !errors.Is(err, zeta.ErrConditionFailed) || e.CurrentVersion == nil || *e.CurrentVersion != v {
		t.Fatal(err)
	}
	want := &zeta.Record{PK: pk, Value: []byte("alice"), Version: v, Keys: keys}
	if r := must(c.Get(ctx, "users", pk))(t); !reflect.DeepEqual(r, want) {
		t.Fatalf("%+v", r)
	}
	if r := must(c.GetBy(ctx, "users", "by_email", zeta.Tuple{"a@x"}))(t); !reflect.DeepEqual(r, want) {
		t.Fatalf("%+v", r)
	}
	_, err = c.Write(ctx, zeta.Put{Keyspace: "users", PK: zeta.Tuple{2}, Keys: zeta.Keys(keys[0])})
	is(t, err, zeta.ErrUniqueViolation)

	// Index keys: added, removed, left alone by an update, and cleared by a
	// put that sets none.
	alias := []zeta.IndexKey{{Index: "by_email", Key: zeta.Tuple{"b@x"}}}
	must(c.Write(ctx, &zeta.AddKeys{Keyspace: "users", PK: pk, Keys: alias}))(t)
	must(c.Write(ctx, zeta.RemoveKeys{Keyspace: "users", PK: pk, Keys: keys[:1]}))(t)
	must(c.Update(ctx, "users", pk, []byte("al")))(t)
	r := must(c.GetBy(ctx, "users", "by_email", zeta.Tuple{"b@x"}))(t)
	if r == nil || string(r.Value) != "al" || len(r.Keys) != 2 {
		t.Fatalf("%+v", r)
	}
	must(c.Write(ctx, zeta.Put{Keyspace: "users", PK: pk, Keys: zeta.Keys(), Cond: zeta.VersionIs(r.Version)}))(t)
	if r := must(c.GetBy(ctx, "users", "by_email", zeta.Tuple{"b@x"}))(t); r != nil {
		t.Fatalf("%+v", r)
	}
	_, err = c.Write(ctx, zeta.AddKeys{Keyspace: "users", PK: zeta.Tuple{404}, Keys: alias})
	is(t, err, zeta.ErrNotFound)

	for _, existed := range []bool{true, false} {
		if o := must(c.Write(ctx, zeta.Delete{Keyspace: "users", PK: pk}))(t); o.Existed != existed {
			t.Fatalf("%+v", o)
		}
	}
	_, err = c.Get(ctx, "nope", pk)
	is(t, err, zeta.ErrKeyspaceNotFound)

	// Adds.
	n := zeta.Tuple{"n"}
	if _, v, err := c.Add(ctx, "users", n, 5, nil, nil); err != nil || v != 5 {
		t.Fatal(v, err)
	}
	_, _, err = c.Add(ctx, "users", n, -6, new(int64(0)), nil)
	if !errors.As(err, &e) || !errors.Is(err, zeta.ErrOutOfRange) || e.Value != 5 {
		t.Fatal(err)
	}
	if v, ok := zeta.DecodeNumber(must(c.Get(ctx, "users", n))(t).Value); !ok || v != 5 {
		t.Fatal(v, ok)
	}

	// Expiry.
	must(c.PutWithTTL(ctx, "users", zeta.Tuple{"s"}, nil, 300*time.Millisecond))(t)
	r = must(c.Get(ctx, "users", zeta.Tuple{"s"}))(t)
	if r == nil || time.Until(r.ExpiresAt) > 300*time.Millisecond {
		t.Fatalf("%+v", r)
	}
	time.Sleep(time.Until(r.ExpiresAt) + 10*time.Millisecond)
	if r := must(c.Get(ctx, "users", zeta.Tuple{"s"}))(t); r != nil {
		t.Fatalf("expired: %+v", r)
	}
	_, err = c.PutWithTTL(ctx, "users", zeta.Tuple{"s"}, nil, time.Microsecond)
	is(t, err, zeta.ErrInvalidArgument)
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
	put := func(pk int, v []byte) zeta.Put { return zeta.Put{Keyspace: "k", PK: zeta.Tuple{pk}, Value: v} }
	restart := func(args ...string) {
		old := cl.nodes[0]
		old.Process.Kill()
		old.Wait()
		cmd := exec.Command(old.Path, append(old.Args[1:len(old.Args):len(old.Args)], args...)...)
		ok(t, cmd.Start())
		t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
		cl.nodes[0] = cmd
	}
	begin := time.Now()
	out := must(c.WriteMany(ctx, []zeta.WriteOp{put(1, nil), put(2, large), put(3, nil)}))(t)
	ok(t, out[0].Err)
	is(t, out[1].Err, zeta.ErrLimitExceeded)
	ok(t, out[2].Err)
	if d := time.Since(begin); d > 2*time.Second {
		t.Error("took", d)
	}
	restart("--max-value-size", "16MiB")
	must(c.Write(ctx, put(2, large)))(t)
	replace := put(2, large)
	replace.Cond = zeta.ValueIs(large)
	must(c.Write(ctx, replace))(t)
	if r := must(c.Get(ctx, "k", zeta.Tuple{2}))(t); len(r.Value) != len(large) {
		t.Error(len(r.Value))
	}
}

// Put replaces a record whole, Insert only creates, and Update changes the
// value and keeps the index keys.
// spec: R-API-11
func TestPutInsertUpdate(t *testing.T) {
	t.Parallel()
	c, ctx, pk := start(t, 1, 1).connect(t), t.Context(), zeta.Tuple{1}
	ok(t, c.CreateKeyspace(ctx, "k", zeta.IndexDef{Name: "email"}))
	keyed := func() {
		must(c.Write(ctx, zeta.Put{Keyspace: "k", PK: pk, Value: []byte("a"),
			Keys: zeta.Keys(zeta.IndexKey{Index: "email", Key: zeta.Tuple{"a@x"}}), TTL: time.Hour}))(t)
	}
	check := func(value string, keys int, expires bool) {
		t.Helper()
		r := must(c.Get(ctx, "k", pk))(t)
		if string(r.Value) != value || len(r.Keys) != keys || r.ExpiresAt.IsZero() == expires {
			t.Errorf("%+v", r)
		}
	}
	_, err := c.Update(ctx, "k", pk, []byte("x"))
	is(t, err, zeta.ErrNotFound)
	must(c.Insert(ctx, "k", pk, []byte("i")))(t)
	check("i", 0, false)
	keyed()
	_, err = c.Insert(ctx, "k", pk, []byte("x"))
	is(t, err, zeta.ErrAlreadyExists)
	check("a", 1, true)
	must(c.Update(ctx, "k", pk, []byte("u")))(t)
	check("u", 1, false)
	must(c.PutWithTTL(ctx, "k", pk, []byte("t"), time.Hour))(t)
	check("t", 0, true)
	keyed()
	must(c.Put(ctx, "k", pk, []byte("p")))(t)
	check("p", 0, false)
}

// Adding an index, then creating the keyspace with all of them, works on a
// new database and an old one, however often, as the guides say.
// spec: R-API-4
func TestAddingAnIndexAtStartup(t *testing.T) {
	t.Parallel()
	c, ctx := start(t, 1, 3).connect(t), t.Context()
	user, status := zeta.IndexDef{Name: "by_user"}, zeta.IndexDef{Name: "by_status"}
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
	pk := zeta.Tuple{"s"}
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

	sub := must(c.Subscribe(ctx, zeta.SubscribeRequest{Keyspaces: []string{"k"}, From: zeta.FromBeginning()}))(t)
	reported := func() *zeta.Record {
		t.Helper()
		for {
			if ch, is := must(sub.Next(ctx))(t).(*zeta.Change); is {
				return ch.Record
			}
		}
	}
	expires(reported(), time.Hour)

	set := func(ttl time.Duration) zeta.SetTTL {
		return zeta.SetTTL{Keyspace: "k", PK: pk, TTL: ttl, Cond: zeta.VersionIs(version)}
	}
	missing := zeta.SetTTL{Keyspace: "k", PK: zeta.Tuple{"none"}, TTL: time.Hour}
	out := must(c.WriteMany(ctx, []zeta.WriteOp{set(24 * time.Hour), missing}))(t)
	ok(t, out[0].Err)
	is(t, out[1].Err, zeta.ErrNotFound)
	expires(reported(), 24*time.Hour)

	o := must(c.Txn(ctx, zeta.Txn{Ops: []zeta.WriteOp{set(0)}}))(t)
	if o[0].Version != version {
		t.Fatal(o)
	}
	expires(reported(), 0)

	must(c.SetTTL(ctx, "k", pk, 50*time.Millisecond))(t)
	time.Sleep(60 * time.Millisecond)
	_, err := c.SetTTL(ctx, "k", pk, time.Hour)
	is(t, err, zeta.ErrNotFound)
}

// A write can depend on a record's exact value: alone, in a batch and in a
// transaction.
// spec: R-API-1, R-API-8, R-TXN-1
func TestValueIs(t *testing.T) {
	t.Parallel()
	c, ctx := start(t, 1, 3).connect(t), t.Context()
	ok(t, c.CreateKeyspace(ctx, "k"))
	pk := zeta.Tuple{"order"}
	put := func(value, when string) zeta.Put {
		return zeta.Put{Keyspace: "k", PK: pk, Value: []byte(value), Cond: zeta.ValueIs([]byte(when))}
	}
	_, err := c.Write(ctx, put("open", "")) // No record has no value.
	is(t, err, zeta.ErrConditionFailed)
	must(c.Put(ctx, "k", pk, []byte("open")))(t)
	must(c.Write(ctx, put("paid", "open")))(t)
	for _, v := range []string{"open", "pai", "paid ", ""} {
		_, err := c.Write(ctx, put("sent", v))
		is(t, err, zeta.ErrConditionFailed)
	}
	out := must(c.WriteMany(ctx, []zeta.WriteOp{put("sent", "open")}))(t)
	is(t, out[0].Err, zeta.ErrConditionFailed)
	when := func(v string) []zeta.TxnCondition {
		return []zeta.TxnCondition{{Keyspace: "k", PK: pk, Cond: zeta.ValueIs([]byte(v))}}
	}
	_, err = c.Txn(ctx, zeta.Txn{Conditions: when("open"), Ops: []zeta.WriteOp{zeta.Delete{Keyspace: "k", PK: pk}}})
	is(t, err, zeta.ErrConditionFailed)
	must(c.Txn(ctx, zeta.Txn{Conditions: when("paid"), Ops: []zeta.WriteOp{zeta.Delete{Keyspace: "k", PK: pk}}}))(t)
}

// spec: R-TXN-1, R-TXN-4, R-TXN-6
func TestTransactions(t *testing.T) {
	t.Parallel()
	c, ctx := start(t, 1, 3).connect(t), t.Context()
	ks := []string{"a", "b", "c", "d"} // Spread over the ranges.
	for _, k := range ks {
		ok(t, c.CreateKeyspace(ctx, k, zeta.IndexDef{Name: "u", Unique: true}))
	}
	var txn zeta.Txn
	for i, k := range ks {
		txn.Conditions = append(txn.Conditions, zeta.TxnCondition{Keyspace: k, PK: zeta.Tuple{1}, Cond: zeta.NotExists()})
		txn.Ops = append(txn.Ops, zeta.Put{Keyspace: k, PK: zeta.Tuple{1}, Value: []byte{byte(i)},
			Keys: zeta.Keys(zeta.IndexKey{Index: "u", Key: zeta.Tuple{"x"}})})
	}
	txn.Ops = append(txn.Ops, zeta.Add{Keyspace: "a", PK: zeta.Tuple{2}, Delta: 3})
	out := must(c.Txn(ctx, txn))(t)
	if len(out) != 5 || out[0].Version == 0 || out[4].Value != 3 {
		t.Fatalf("%+v", out)
	}
	_, err := c.Txn(ctx, txn)
	var aborted *zeta.AbortedError
	if !errors.As(err, &aborted) || len(aborted.Failed) != 4 || !aborted.Failed[3].Condition || aborted.Failed[3].Position != 3 {
		t.Fatal(err)
	}
	is(t, err, zeta.ErrConditionFailed)
	// By a unique key, and an operation that fails.
	_, err = c.Txn(ctx, zeta.Txn{
		Conditions: []zeta.TxnCondition{{Keyspace: "b", Unique: &zeta.IndexKey{Index: "u", Key: zeta.Tuple{"x"}}, Cond: zeta.Exists()}},
		Ops: []zeta.WriteOp{
			zeta.Delete{Keyspace: "c", PK: zeta.Tuple{1}},
			zeta.Add{Keyspace: "a", PK: zeta.Tuple{2}, Delta: -4, Min: new(int64(0))}},
	})
	is(t, err, zeta.ErrOutOfRange)
	if r := must(c.Get(ctx, "c", zeta.Tuple{1}))(t); r == nil {
		t.Fatal("an aborted transaction deleted a record")
	}
}

func rows(n int, value []byte) iter.Seq[zeta.WriteOp] {
	return func(yield func(zeta.WriteOp) bool) {
		for i := range n {
			if !yield(zeta.Put{Keyspace: []string{"x", "y"}[i%2], PK: zeta.Tuple{uint64(i % 3), uint64(i)}, Value: value}) {
				return
			}
		}
	}
}

// spec: R-API-8, R-DATA-6, R-CONS-3
func TestBulkAndScans(t *testing.T) {
	t.Parallel()
	c, ctx := start(t, 1, 3).connect(t), t.Context()
	ok(t, c.CreateKeyspace(ctx, "x"))
	ok(t, c.CreateKeyspace(ctx, "y"))
	// 6000 records of 2 KiB: a batch of 1000 fits no single small frame.
	if n := must(c.Load(ctx, rows(6000, make([]byte, 2<<10))))(t); n != 6000 {
		t.Fatal(n)
	}
	// Batches that exceed a frame, with large values.
	if n := must(c.Load(ctx, rows(40, make([]byte, 512<<10))))(t); n != 40 {
		t.Fatal(n)
	}
	// A failed write ends a load.
	_, err := c.Load(ctx, slices.Values([]zeta.WriteOp{zeta.Delete{Keyspace: "x", PK: zeta.Tuple{"z"}, Cond: zeta.Exists()}}))
	is(t, err, zeta.ErrConditionFailed)

	// More than one response holds: the first 20 are large.
	var pks []zeta.Tuple
	for i := 0; i < 1000; i++ {
		pks = append(pks, zeta.Tuple{uint64(2 * i % 3), uint64(2 * i)})
	}
	pks = append(pks[:999], zeta.Tuple{"none"})
	got := must(c.GetMany(ctx, "x", pks))(t)
	for i, r := range got {
		if (i == 999) != (r == nil) || r != nil && !reflect.DeepEqual(r.PK, pks[i]) {
			t.Fatalf("%d: %+v", i, r)
		}
	}
	_, err = c.GetMany(ctx, "x", make([]zeta.Tuple, zeta.MaxBatchOps+1))
	is(t, err, zeta.ErrLimitExceeded)

	scan := func(c *zeta.Client, req zeta.ScanRequest) (n int) {
		t.Helper()
		var last uint64
		for ts := zeta.Timestamp(0); ; {
			page := must(c.Scan(ctx, req))(t)
			if ts != 0 && page.TS != ts {
				t.Fatal("pages of different snapshots")
			}
			ts = page.TS
			for _, i := range page.Items {
				k := i.Key[1].(uint64)
				if n > 0 && (k > last) == req.Reverse {
					t.Fatal("out of order")
				}
				last = k
				n++
			}
			if page.Cursor == nil {
				return n
			}
			req.Cursor = page.Cursor
		}
	}
	req := zeta.ScanPrefix("x", "", zeta.Tuple{uint64(1)}, 300)
	modes := []zeta.ReadMode{zeta.ReadStrong(), zeta.ReadSession(), zeta.ReadBounded(time.Minute), zeta.ReadAsOf(c.SessionTS())}
	for _, m := range modes {
		if n := scan(c.WithReadMode(m), req); n != 1000 {
			t.Fatal(m, n)
		}
	}
	req.Reverse, req.End = true, zeta.Excluded(zeta.Tuple{uint64(1), uint64(100)})
	if n := scan(c, req); n != 16 { // 94, 88, ... 4
		t.Fatal(n)
	}
	_, err = c.WithReadMode(zeta.ReadAsOf(zeta.TimestampAt(time.Now().Add(-time.Hour)))).Get(ctx, "x", pks[0])
	is(t, err, zeta.ErrSnapshotExpired)

	if n := must(c.DeletePrefix(ctx, "x", zeta.Tuple{uint64(1)}))(t); n != 1000 {
		t.Fatal(n)
	}
	if n := must(c.DeleteRange(ctx, "x", zeta.Bound{}, zeta.Bound{}))(t); n != 2000 {
		t.Fatal(n)
	}
}

// follow applies a subscription to a copy until a watermark at or past ts,
// and returns that event's cursor.
func follow(t *testing.T, sub *zeta.Subscription, mirror map[string]string, ts zeta.Timestamp) zeta.Cursor {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	for {
		switch e := must(sub.Next(ctx))(t).(type) {
		case *zeta.Change:
			k := fmt.Sprint(e.Keyspace, e.PK)
			if e.Record == nil {
				delete(mirror, k)
			} else {
				mirror[k] = string(e.Record.Value)
			}
		case *zeta.Watermark:
			if e.TS >= ts {
				return e.Cursor()
			}
		}
	}
}

// spec: R-CDC-1, R-CDC-2, R-CDC-3, R-CDC-4
func TestSubscription(t *testing.T) {
	t.Parallel()
	c, ctx := start(t, 1, 3).connect(t), t.Context()
	ks := []string{"b", "a"}
	want := map[string]string{}
	put := func(k string, i int, v string) {
		must(c.Put(ctx, k, zeta.Tuple{i}, []byte(v)))(t)
		want[fmt.Sprint(k, zeta.Tuple{int64(i)})] = v
	}
	for _, k := range ks {
		ok(t, c.CreateKeyspace(ctx, k))
		for i := range 400 { // More than a page.
			put(k, i, "old")
		}
	}
	from := func(f zeta.From) zeta.SubscribeRequest {
		return zeta.SubscribeRequest{Keyspaces: ks, From: f}
	}
	sub := must(c.Subscribe(ctx, from(zeta.FromBeginning())))(t)
	mirror := map[string]string{}
	cursorTS := c.SessionTS()
	cursor := follow(t, sub, mirror, cursorTS)
	if !reflect.DeepEqual(mirror, want) {
		t.Fatalf("%d records, want %d", len(mirror), len(want))
	}
	now := must(c.Subscribe(ctx, from(zeta.FromNow())))(t)
	put("a", 3, "new")
	must(c.Write(ctx, zeta.Delete{Keyspace: "b", PK: zeta.Tuple{4}}))(t)
	delete(want, fmt.Sprint("b", zeta.Tuple{4}))
	// Resumed from the cursor, the copy catches up.
	sub = must(c.Subscribe(ctx, from(zeta.FromCursor([]byte(string(cursor))))))(t)
	follow(t, sub, mirror, c.SessionTS())
	if !reflect.DeepEqual(mirror, want) {
		t.Fatal("the copy differs after a resume")
	}
	fresh := map[string]string{}
	follow(t, now, fresh, c.SessionTS())
	if !reflect.DeepEqual(fresh, map[string]string{fmt.Sprint("a", zeta.Tuple{3}): "new"}) {
		t.Fatal(fresh)
	}
	// Bounds narrow it, and a timestamp starts it after what came before.
	one := from(zeta.FromTimestamp(cursorTS))
	one.Start, one.End = zeta.Included(zeta.Tuple{4}), zeta.Included(zeta.Tuple{4})
	narrow := map[string]string{fmt.Sprint("b", zeta.Tuple{4}): "old"}
	follow(t, must(c.Subscribe(ctx, one))(t), narrow, c.SessionTS())
	if len(narrow) != 0 {
		t.Fatal(narrow)
	}
	// Next ends with its context, and goes on after it.
	short, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	for {
		if _, err := now.Next(short); err != nil {
			is(t, err, zeta.ErrDeadlineExceeded)
			break
		}
	}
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
	if n := must(c.Nodes(ctx))(t); len(n) != 3 {
		t.Fatalf("%+v", n)
	}
	const writers, each = 24, 100
	var wg sync.WaitGroup
	half := make(chan struct{}, writers)
	for w := range writers {
		wg.Go(func() {
			session := c.WithReadMode(zeta.ReadSession())
			k, own := ks[w%len(ks)], zeta.Tuple{"own", w}
			for i := range each {
				if i == each/4 {
					half <- struct{}{}
				}
				if _, _, err := c.Add(ctx, k, zeta.Tuple{"n"}, 1, nil, nil); err != nil {
					t.Errorf("add: %v", err)
					return
				}
				if _, err := c.Put(ctx, k, own, zeta.EncodeNumber(int64(i))); err != nil {
					t.Errorf("put: %v", err)
					return
				}
				r, err := session.Get(ctx, k, own)
				if err != nil || r == nil {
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
		r := must(c.Get(ctx, k, zeta.Tuple{"n"}))(t)
		if n, _ := zeta.DecodeNumber(r.Value); n != writers/int64(len(ks))*each {
			t.Errorf("%s counts %d, want %d", k, n, writers/len(ks)*each)
		}
	}
}
