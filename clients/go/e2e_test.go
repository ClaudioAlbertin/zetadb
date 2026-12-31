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
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

// start runs a cluster of n nodes with this many groups, for the test.
func start(t *testing.T, n, groups int, regions ...string) *cluster {
	t.Helper()
	bin := os.Getenv("ZETA_SERVER")
	if bin == "" {
		t.Skip("ZETA_SERVER is not set: run scripts/test-go.sh")
	}
	cl := &cluster{}
	var peers []string
	for i := range n {
		cl.addrs = append(cl.addrs, testserver.Addr())
		peers = append(peers, fmt.Sprintf("%d=%s", i+1, cl.addrs[i]))
	}
	for i, addr := range cl.addrs {
		args := []string{"--listen", addr, "--data", filepath.Join(t.TempDir(), "data"),
			"--admin", "off", "--groups", fmt.Sprint(groups),
		}
		if n > 1 {
			args = append(args, "--id", fmt.Sprint(i+1), "--peers", strings.Join(peers, ","))
		}
		cmd := testserver.Command(bin, args...)
		if len(regions) > 0 {
			cmd.Env = append(os.Environ(), "ZETA_REGION="+regions[i])
		}
		cl.args = append(cl.args, args)
		log := &strings.Builder{}
		cmd.Stdout, cmd.Stderr = log, log
		require.NoError(t, cmd.Start())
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
		require.False(t, time.Now().After(deadline), "cannot connect: %v", err)
	}
}

func must[T any](v T, err error) func(*testing.T) T {
	return func(t *testing.T) T {
		t.Helper()
		require.NoError(t, err)
		return v
	}
}

// A shard moves to another group while it is written to, and every client finds
// it there. The Rust client's test of the same is
// `a_shard_is_moved_and_clients_find_it`.
// spec: R-PART-8, R-WIRE-2
func TestAShardIsMoved(t *testing.T) {
	t.Parallel()
	cl := start(t, 3, 3)
	c, other, ctx := cl.connect(t), cl.connect(t), t.Context()
	names := []string{"a", "b", "c"}
	for _, ks := range names {
		require.NoError(t, c.CreateKeyspace(ctx, ks))
		must(other.Increment(ctx, ks, zeta.Key(1), 1))(t)
	}
	shards := must(c.Admin().Shards(ctx))(t)
	require.Len(t, shards, 3)
	require.NotEqual(t, shards[0].Group, shards[1].Group)
	for i := range 30 {
		require.NoError(t, c.Admin().MoveShard(ctx, "a", shards[(i+1)%3].Group))
		var ops []zeta.BatchOp
		var parts []zeta.TxnPart
		for _, ks := range names {
			ops = append(ops, zeta.IncrementOp(ks, zeta.Key(1), 1))
			parts = append(parts, zeta.IncrementOp(ks, zeta.Key(1), 1))
		}
		for _, r := range other.Batch(ctx, ops...) {
			require.NoError(t, r.Err)
		}
		must(other.Txn(ctx, parts...))(t)
	}
	for _, ks := range names {
		require.Equal(t, int64(62), must(other.Increment(ctx, ks, zeta.Key(1), 1))(t))
	}
	require.ErrorIs(t, c.Admin().MoveShard(ctx, "nowhere", 1), zeta.ErrKeyspaceNotFound)
	require.ErrorIs(t, c.Admin().MoveShard(ctx, "a", 0), zeta.ErrInvalidArgument)
	now := must(c.Admin().Shards(ctx))(t)
	require.Equal(t, shards[0].Group, now[0].Group)
	require.Nil(t, now[0].MovingTo)
}

// spec: R-API-1, R-API-2, R-API-7, R-API-9, R-DATA-4, R-DATA-9
func TestRecords(t *testing.T) {
	t.Parallel()
	c, ctx := start(t, 1, 3).connect(t), t.Context()
	by := []zeta.KeyspaceOption{zeta.Index("tenant"), zeta.UniqueIndex("email")}
	require.NoError(t, c.CreateKeyspace(ctx, "users", by...))
	require.NoError(t, c.CreateKeyspace(ctx, "users", by...))
	require.ErrorIs(t, c.CreateKeyspace(ctx, "users"), zeta.ErrAlreadyExists)
	require.NoError(t, c.CreateKeyspace(ctx, "quiet", zeta.NoChangeFeed()))
	require.NoError(t, c.CreateIndex(ctx, "quiet", zeta.Index("late")))

	// Every type of key component survives the trip.
	pk := zeta.Key(nil, []byte{0, 255}, "é", int64(-1), uint64(1), 2.5, true, zeta.UUID{9}, time.Now().UTC().Truncate(time.Microsecond))
	email, tenant := zeta.IndexKey("email", "a@x"), zeta.IndexKey("tenant", uint64(7), uint64(1))
	v := must(c.Insert(ctx, "users", pk, []byte("alice"), tenant, email))(t)
	_, err := c.Insert(ctx, "users", pk, nil)
	require.ErrorIs(t, err, zeta.ErrAlreadyExists)
	var e *zeta.Error
	_, err = c.Put(ctx, "users", pk, nil, zeta.IfVersion(v+1))
	require.ErrorAs(t, err, &e)
	require.ErrorIs(t, err, zeta.ErrConditionFailed)
	require.NotNil(t, e.CurrentVersion)
	require.Equal(t, v, *e.CurrentVersion)
	want := &zeta.Record{PK: pk, Value: []byte("alice"), Version: v, IndexKeys: []zeta.IndexedKey{email, tenant}}
	for _, key := range []zeta.RecordKey{pk, email} {
		require.Equal(t, want, must(c.Get(ctx, "users", key))(t))
	}
	_, err = c.Put(ctx, "users", zeta.Key(2), nil, email)
	require.ErrorIs(t, err, zeta.ErrUniqueViolation)

	// Index keys: added, removed, left alone by an update, and cleared by a
	// put that sets none.
	alias := zeta.IndexKey("email", "b@x")
	must(c.AddIndexKeys(ctx, "users", pk, alias))(t)
	must(c.RemoveIndexKeys(ctx, "users", pk, email))(t)
	must(c.Update(ctx, "users", pk, []byte("al")))(t)
	r := must(c.Get(ctx, "users", alias))(t)
	require.Equal(t, "al", string(r.Value))
	require.Len(t, r.IndexKeys, 2)
	must(c.Put(ctx, "users", pk, nil, zeta.IfVersion(r.Version)))(t)
	_, err = c.Get(ctx, "users", alias)
	require.ErrorIs(t, err, zeta.ErrNotFound)
	_, err = c.AddIndexKeys(ctx, "users", zeta.Key(404), alias)
	require.ErrorIs(t, err, zeta.ErrNotFound)

	_, err = c.Delete(ctx, "users", pk, zeta.IfVersion(v))
	require.ErrorIs(t, err, zeta.ErrConditionFailed)
	for _, existed := range []bool{true, false} {
		require.Equal(t, existed, must(c.Delete(ctx, "users", pk))(t))
	}
	_, err = c.Get(ctx, "nope", pk)
	require.ErrorIs(t, err, zeta.ErrKeyspaceNotFound)

	// Numbers.
	n := zeta.Key("n")
	_, err = c.Increment(ctx, "users", n, 1, zeta.IfExists())
	require.ErrorIs(t, err, zeta.ErrConditionFailed)
	require.EqualValues(t, 5, must(c.Increment(ctx, "users", n, 5))(t))
	_, err = c.Increment(ctx, "users", n, -6, zeta.Min(0))
	require.ErrorAs(t, err, &e)
	require.ErrorIs(t, err, zeta.ErrOutOfRange)
	require.EqualValues(t, 5, e.Value)
	_, err = c.Increment(ctx, "users", n, 2, zeta.Max(6))
	require.ErrorIs(t, err, zeta.ErrOutOfRange)
	number, ok := zeta.DecodeNumber(must(c.Get(ctx, "users", n))(t).Value)
	require.True(t, ok)
	require.EqualValues(t, 5, number)

	// Expiry.
	s := zeta.Key("s")
	must(c.Put(ctx, "users", s, nil, zeta.TTL(300*time.Millisecond)))(t)
	r = must(c.Get(ctx, "users", s))(t)
	require.LessOrEqual(t, time.Until(r.ExpiresAt), 300*time.Millisecond)
	time.Sleep(time.Until(r.ExpiresAt) + 10*time.Millisecond)
	_, err = c.Get(ctx, "users", s)
	require.ErrorIs(t, err, zeta.ErrNotFound)
}

// The client learns the largest request a node takes, and learns it again
// when it has changed: a larger one goes through once it may, and one that
// may not fails at once, and alone.
// spec: R-DATA-8, R-WIRE-1, R-API-5
func TestRequestSizeFollowsTheSetting(t *testing.T) {
	t.Parallel()
	cl, ctx := start(t, 1, 1), t.Context()
	c := cl.connect(t)
	require.NoError(t, c.CreateKeyspace(ctx, "k"))
	large := make([]byte, 16<<20)
	put := func(pk int, v []byte) zeta.WriteOp { return zeta.PutOp("k", zeta.Key(pk), v) }
	restart := func(args ...string) {
		old := cl.nodes[0]
		old.Process.Kill()
		old.Wait()
		cmd := testserver.Command(os.Getenv("ZETA_SERVER"), slices.Concat(cl.args[0], args)...)
		require.NoError(t, cmd.Start())
		t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
		cl.nodes[0] = cmd
	}
	begin := time.Now()
	out := c.Batch(ctx, put(1, nil), put(2, large), put(3, nil))
	require.NoError(t, out[0].Err)
	require.ErrorIs(t, out[1].Err, zeta.ErrLimitExceeded)
	require.NoError(t, out[2].Err)
	assert.LessOrEqual(t, time.Since(begin), 2*time.Second)
	restart("--max-value-size", "16MiB")
	must(c.Put(ctx, "k", zeta.Key(2), large))(t)
	must(c.Put(ctx, "k", zeta.Key(2), large, zeta.IfValue(large)))(t)
	assert.Equal(t, len(large), len(must(c.Get(ctx, "k", zeta.Key(2)))(t).Value))
}

// Put replaces a record whole, Insert only creates, and Update changes the
// value and keeps the index keys.
// spec: R-API-11
func TestPutInsertUpdate(t *testing.T) {
	t.Parallel()
	c, ctx, pk := start(t, 1, 1).connect(t), t.Context(), zeta.Key(1)
	require.NoError(t, c.CreateKeyspace(ctx, "k", zeta.Index("email")))
	email := zeta.IndexKey("email", "a@x")
	check := func(value string, keys int, expires bool) {
		t.Helper()
		r := must(c.Get(ctx, "k", pk))(t)
		assert.Equal(t, value, string(r.Value))
		assert.Len(t, r.IndexKeys, keys)
		assert.Equal(t, expires, !r.ExpiresAt.IsZero(), "expires at %v", r.ExpiresAt)
	}
	_, err := c.Update(ctx, "k", pk, []byte("x"))
	require.ErrorIs(t, err, zeta.ErrNotFound)
	_, err = c.Update(ctx, "k", pk, []byte("x"), zeta.IfVersion(1))
	require.ErrorIs(t, err, zeta.ErrNotFound)
	must(c.Insert(ctx, "k", pk, []byte("i"), email, zeta.TTL(time.Hour)))(t)
	check("i", 1, true)
	_, err = c.Insert(ctx, "k", pk, []byte("x"))
	require.ErrorIs(t, err, zeta.ErrAlreadyExists)
	check("i", 1, true)
	v := must(c.Update(ctx, "k", pk, []byte("u")))(t)
	check("u", 1, false)
	_, err = c.Update(ctx, "k", pk, []byte("x"), zeta.IfVersion(v-1))
	require.ErrorIs(t, err, zeta.ErrConditionFailed)
	must(c.Update(ctx, "k", pk, []byte("v"), zeta.IfValue([]byte("u")), zeta.TTL(time.Hour)))(t)
	check("v", 1, true)
	must(c.Put(ctx, "k", pk, []byte("p")))(t)
	check("p", 0, false)
	must(c.Put(ctx, "k", pk, []byte("q"), email))(t)
	check("q", 1, false)

	// The errors have the same names in a batch and in a transaction.
	insert, update := zeta.InsertOp("k", pk, nil), zeta.UpdateOp("k", zeta.Key(2), nil)
	out := c.Batch(ctx, insert, update, zeta.GetOp("k", pk), zeta.GetOp("k", zeta.Key("no such record")))
	if r := out[2]; assert.NoError(t, r.Err) {
		assert.Equal(t, "q", string(r.Record.Value))
	}
	require.ErrorIs(t, out[3].Err, zeta.ErrNotFound)
	require.ErrorIs(t, out[0].Err, zeta.ErrAlreadyExists)
	require.ErrorIs(t, out[1].Err, zeta.ErrNotFound)
	_, err = c.Txn(ctx, insert)
	require.ErrorIs(t, err, zeta.ErrAlreadyExists)
	_, err = c.Txn(ctx, zeta.DeleteOp("k", pk), update)
	require.ErrorIs(t, err, zeta.ErrNotFound)
	check("q", 1, false)
}

// Adding an index, then creating the keyspace with all of them, works on a
// new database and an old one, however often, as the guides say.
// spec: R-API-4
func TestAddingAnIndexAtStartup(t *testing.T) {
	t.Parallel()
	c, ctx := start(t, 1, 3).connect(t), t.Context()
	user, status := zeta.Index("user"), zeta.Index("status")
	require.NoError(t, c.CreateKeyspace(ctx, "old", user))
	for range 2 {
		for _, k := range []string{"old", "new"} {
			if err := c.CreateIndex(ctx, k, status); err != nil {
				require.ErrorIs(t, err, zeta.ErrKeyspaceNotFound)
			}
			require.NoError(t, c.CreateKeyspace(ctx, k, user, status))
		}
	}
	require.ErrorIs(t, c.CreateKeyspace(ctx, "old", user), zeta.ErrAlreadyExists)
}

// A time to live changes on its own: by the client's call, in a batch and in
// a transaction. The feed reports it under the version the record had.
// spec: R-API-10, R-API-8, R-TXN-1, R-CDC-2
func TestSetTTL(t *testing.T) {
	t.Parallel()
	c, ctx := start(t, 1, 3).connect(t), t.Context()
	require.NoError(t, c.CreateKeyspace(ctx, "k"))
	pk := zeta.Key("s")
	version := must(c.Put(ctx, "k", pk, []byte("x")))(t)
	// Checks when the record expires, to a minute, and that nothing else
	// about it changed.
	expires := func(r *zeta.Record, in time.Duration) {
		t.Helper()
		require.NotNil(t, r)
		require.Equal(t, version, r.Version)
		require.Equal(t, "x", string(r.Value))
		if in == 0 {
			require.True(t, r.ExpiresAt.IsZero(), "expires at %v", r.ExpiresAt)
		} else {
			require.WithinDuration(t, time.Now().Add(in), r.ExpiresAt, time.Minute)
		}
	}
	require.Equal(t, version, must(c.SetTTL(ctx, "k", pk, time.Hour))(t))
	expires(must(c.Get(ctx, "k", pk))(t), time.Hour)

	sub := c.Subscribe(ctx, []string{"k"}, zeta.FromBeginning())
	reported := func() *zeta.Record {
		t.Helper()
		for ev, err := range sub.Events(ctx) {
			require.NoError(t, err)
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
	require.NoError(t, out[0].Err)
	require.ErrorIs(t, out[1].Err, zeta.ErrNotFound)
	expires(reported(), 24*time.Hour)

	o := must(c.Txn(ctx, set(zeta.NoTTL)))(t)
	require.Equal(t, version, o[0].Version)
	expires(reported(), 0)

	must(c.SetTTL(ctx, "k", pk, time.Hour))(t)
	expires(reported(), time.Hour)
	must(c.SetTTL(ctx, "k", pk, zeta.NoTTL))(t)
	expires(reported(), 0)

	must(c.SetTTL(ctx, "k", pk, 50*time.Millisecond))(t)
	time.Sleep(60 * time.Millisecond)
	_, err := c.SetTTL(ctx, "k", pk, time.Hour)
	require.ErrorIs(t, err, zeta.ErrNotFound)
}

// A write can depend on a record's exact value: alone, in a batch and in a
// transaction.
// spec: R-API-1, R-API-8, R-TXN-1
func TestIfValue(t *testing.T) {
	t.Parallel()
	c, ctx := start(t, 1, 3).connect(t), t.Context()
	require.NoError(t, c.CreateKeyspace(ctx, "k"))
	pk := zeta.Key("order")
	put := func(value, when string) error {
		_, err := c.Put(ctx, "k", pk, []byte(value), zeta.IfValue([]byte(when)))
		return err
	}
	require.ErrorIs(t, put("open", ""), zeta.ErrConditionFailed) // No record has no value.
	must(c.Put(ctx, "k", pk, []byte("open")))(t)
	require.NoError(t, put("paid", "open"))
	for _, v := range []string{"open", "pai", "paid ", ""} {
		require.ErrorIs(t, put("sent", v), zeta.ErrConditionFailed)
	}
	out := c.Batch(ctx, zeta.PutOp("k", pk, nil, zeta.IfValue([]byte("open"))))
	require.ErrorIs(t, out[0].Err, zeta.ErrConditionFailed)
	remove := func(when string) error {
		_, err := c.Txn(ctx, zeta.Require("k", pk, zeta.IfValue([]byte(when))), zeta.DeleteOp("k", pk))
		return err
	}
	require.ErrorIs(t, remove("open"), zeta.ErrConditionFailed)
	require.NoError(t, remove("paid"))
}

// spec: R-TXN-1, R-TXN-4, R-TXN-6
func TestTransactions(t *testing.T) {
	t.Parallel()
	c, ctx := start(t, 1, 3).connect(t), t.Context()
	ks := []string{"a", "b", "c", "d"} // Spread over the groups.
	for _, k := range ks {
		require.NoError(t, c.CreateKeyspace(ctx, k, zeta.UniqueIndex("u")))
	}
	x := zeta.IndexKey("u", "x")
	var txn []zeta.TxnPart
	for i, k := range ks {
		txn = append(txn, zeta.PutOp(k, zeta.Key(1), []byte{byte(i)}, x), zeta.Require(k, zeta.Key(1), zeta.IfNotExists()))
	}
	txn = append(txn, zeta.IncrementOp("a", zeta.Key(2), 3))
	out := must(c.Txn(ctx, txn...))(t)
	require.Len(t, out, 5)
	require.NotZero(t, out[0].Version)
	require.EqualValues(t, 3, out[4].Value)
	_, err := c.Txn(ctx, txn...)
	var aborted *zeta.AbortedError
	require.ErrorAs(t, err, &aborted)
	require.Len(t, aborted.Failed, 4)
	require.True(t, aborted.Failed[3].Requirement)
	require.Equal(t, 3, aborted.Failed[3].Position)
	require.ErrorIs(t, err, zeta.ErrConditionFailed)
	// By a unique key, and an operation that fails.
	_, err = c.Txn(ctx, zeta.Require("b", x, zeta.IfExists()),
		zeta.DeleteOp("c", zeta.Key(1)), zeta.IncrementOp("a", zeta.Key(2), -4, zeta.Min(0)),
	)
	require.ErrorIs(t, err, zeta.ErrOutOfRange)
	require.ErrorAs(t, err, &aborted)
	require.False(t, aborted.Failed[0].Requirement)
	require.Equal(t, 1, aborted.Failed[0].Position)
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
			require.NoError(t, r.Err)
		}
	}
}

// spec: R-API-8, R-DATA-6, R-CONS-3
func TestBulkAndScans(t *testing.T) {
	t.Parallel()
	c, ctx := start(t, 1, 3).connect(t), t.Context()
	require.NoError(t, c.CreateKeyspace(ctx, "x"))
	require.NoError(t, c.CreateKeyspace(ctx, "y"))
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
	require.Equal(t, len(pks), len(got))
	for i, r := range got {
		if i == 2500 {
			require.Nil(t, r)
			continue
		}
		require.NotNil(t, r, "%d", i)
		require.Equal(t, pks[i], r.PK, "%d", i)
	}

	scan := func(c *zeta.Client, what zeta.Span, opts ...zeta.ScanOption) (keys []uint64) {
		t.Helper()
		for item, err := range c.Scan(ctx, "x", what, opts...) {
			require.NoError(t, err)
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
		require.Equal(t, want, scan(c.WithReadMode(m), one), "%v", m)
	}
	require.Equal(t, want[:300], scan(c, one, zeta.Limit(300)))
	low := zeta.KeyRange(zeta.Included(zeta.Key(uint64(1))), zeta.Excluded(zeta.Key(uint64(1), uint64(28))))
	require.Equal(t, []uint64{22, 16, 10, 4}, scan(c, low, zeta.Reverse()))
	// By page, all of one snapshot, whatever is written in between.
	first := must(c.ScanPage(ctx, "x", one, nil, zeta.Limit(600)))(t)
	must(c.Delete(ctx, "x", zeta.Key(uint64(1), uint64(5998))))(t)
	second := must(c.ScanPage(ctx, "x", one, first.Cursor, zeta.Limit(600)))(t)
	require.Equal(t, 600, len(first.Items))
	require.Equal(t, 400, len(second.Items))
	require.Nil(t, second.Cursor)
	require.Equal(t, first.TS, second.TS)
	_, err := c.WithReadMode(zeta.ReadAsOf(zeta.TimestampAt(time.Now().Add(-time.Hour)))).Get(ctx, "x", pks[0])
	require.ErrorIs(t, err, zeta.ErrSnapshotExpired)

	require.EqualValues(t, 999, must(c.DeleteRange(ctx, "x", zeta.KeyPrefix(uint64(1))))(t))
	require.EqualValues(t, 2000, must(c.DeleteRange(ctx, "x", zeta.KeyRange(zeta.Unbounded(), zeta.Unbounded())))(t))
}

// A filter leaves out what scanning its span would not return.
// spec: R-API-12, R-WIRE-6
func TestScanFilters(t *testing.T) {
	t.Parallel()
	c, ctx := start(t, 1, 1).connect(t), t.Context()
	require.NoError(t, c.CreateKeyspace(ctx, "k", zeta.Index("by"), zeta.Index("tag")))
	for i := range 3000 {
		keys := []zeta.PutOption{zeta.IndexKey("by", i%2), zeta.IndexKey("tag", i%1000)}
		must(c.Put(ctx, "k", zeta.Key(i), nil, keys...))(t)
	}
	scan := func(what zeta.Span, opts ...zeta.ScanOption) (pks []int64) {
		t.Helper()
		for item, err := range c.Scan(ctx, "k", what, opts...) {
			require.NoError(t, err)
			pks = append(pks, item.Record.PK[0].(int64))
		}
		return pks
	}
	even, low := zeta.IndexPrefix("by", 0), zeta.KeyRange(zeta.Unbounded(), zeta.Excluded(zeta.Key(2000)))
	seven, eight := zeta.IndexPrefix("tag", 7), zeta.IndexPrefix("tag", 8)
	all := zeta.KeyPrefix()
	require.Equal(t, []int64{8, 1008, 2008}, scan(even, zeta.WhereAny(seven, eight)))
	require.Equal(t, []int64{8, 1008}, scan(even, zeta.Where(eight, low)))
	require.Equal(t, []int64{8, 1008}, scan(all, zeta.Where(eight), zeta.Where(low)))
	require.Equal(t, []int64{2008, 1008}, scan(all, zeta.Where(eight), zeta.Reverse(), zeta.Limit(2)))
	require.Equal(t, []int64{7, 1007, 2007}, scan(all, zeta.WhereAny(seven, eight), zeta.WhereNot(even)))
	page := must(c.ScanPage(ctx, "k", all, nil, zeta.Where(eight), zeta.Limit(3)))(t)
	require.Len(t, page.Items, 3)
	_, err := c.ScanPage(ctx, "k", all, nil, zeta.Where(zeta.IndexPrefix("none", 1)))
	require.ErrorIs(t, err, zeta.ErrIndexNotFound)
}

// A read says on request which snapshot it read, whether it found a record or
// not, and a read at that timestamp finds the same.
// spec: R-CONS-4, R-CONS-6
func TestReadReportsItsTimestamp(t *testing.T) {
	t.Parallel()
	c, ctx := start(t, 1, 1).connect(t), t.Context()
	require.NoError(t, c.CreateKeyspace(ctx, "k", zeta.UniqueIndex("email")))
	pk, email := zeta.Key(1), zeta.IndexKey("email", "a@x")
	var before, byPK, byIndex, ofMany, deleted zeta.Timestamp
	_, err := c.Get(ctx, "k", pk, zeta.WithTS(&before))
	require.ErrorIs(t, err, zeta.ErrNotFound)
	must(c.Put(ctx, "k", pk, []byte("old"), email))(t)
	written := c.SessionTS()

	// Whether read by its key, by an index or among many. The last are more
	// than one request has.
	pks := slices.Repeat([]zeta.Tuple{pk}, 2500)
	old := must(c.Get(ctx, "k", pk, zeta.WithTS(&byPK)))(t)
	require.Equal(t, old, must(c.Get(ctx, "k", email, zeta.WithTS(&byIndex)))(t))
	many := must(c.GetMany(ctx, "k", pks, zeta.WithTS(&ofMany)))(t)
	require.Equal(t, len(pks), len(many))
	require.Equal(t, old, many[2499])
	must(c.Delete(ctx, "k", pk))(t)
	_, err = c.Get(ctx, "k", email, zeta.WithTS(&deleted))
	require.ErrorIs(t, err, zeta.ErrNotFound)
	stamps := []zeta.Timestamp{before, written, byPK, byIndex, ofMany, deleted}
	require.NotZero(t, before)
	require.NotEqual(t, before, written)
	require.NotEqual(t, ofMany, deleted)
	require.IsNonDecreasing(t, stamps)

	for _, at := range []struct {
		ts   zeta.Timestamp
		want *zeta.Record
	}{{before, nil}, {byPK, old}, {byIndex, old}, {ofMany, old}, {deleted, nil}} {
		then := c.WithReadMode(zeta.ReadAsOf(at.ts))
		var one, two zeta.Timestamp
		r, err := then.Get(ctx, "k", pk, zeta.WithTS(&one))
		if at.want == nil {
			require.ErrorIs(t, err, zeta.ErrNotFound)
		} else {
			require.NoError(t, err)
		}
		many := must(then.GetMany(ctx, "k", pks[:2], zeta.WithTS(&two)))(t)
		assert.Equal(t, at.want, r, "as of %d", at.ts)
		assert.Equal(t, []*zeta.Record{at.want, at.want}, many, "as of %d", at.ts)
		assert.Equal(t, at.ts, one)
		assert.Equal(t, at.ts, two)
	}

	// In a mode that any replica may serve, too.
	for _, mode := range []zeta.ReadMode{zeta.ReadSession(), zeta.ReadBounded(time.Minute)} {
		must(c.Put(ctx, "k", pk, []byte("new")))(t)
		var ts, again zeta.Timestamp
		r, err := c.WithReadMode(mode).Get(ctx, "k", pk, zeta.WithTS(&ts))
		then, errThen := c.WithReadMode(zeta.ReadAsOf(ts)).Get(ctx, "k", pk, zeta.WithTS(&again))
		assert.NotZero(t, ts, "%v", mode)
		assert.Equal(t, ts, again, "%v", mode)
		assert.Equal(t, r, then, "%v at %d", mode, ts)
		assert.Equal(t, errors.Is(err, zeta.ErrNotFound), errors.Is(errThen, zeta.ErrNotFound), "%v at %d: %v, then %v", mode, ts, err, errThen)
	}

	// Of no keys, the session's; and none of a read that fails.
	ts := zeta.Timestamp(0)
	must(c.GetMany(ctx, "k", nil, zeta.WithTS(&ts)))(t)
	assert.Equal(t, c.SessionTS(), ts)
	ts = 7
	_, err = c.Get(ctx, "none", pk, zeta.WithTS(&ts))
	assert.Error(t, err)
	assert.NotErrorIs(t, err, zeta.ErrNotFound)
	assert.EqualValues(t, 7, ts)
}

// losingAnswers starts a proxy in front of a node that loses the first n
// answers that lose picks: it closes the connection instead, once the node
// has done what it was asked. It returns its address, and how many answers it
// has yet to lose.
func losingAnswers(t *testing.T, node string, n int64, lose func(*pb.Response) bool) (string, *atomic.Int64) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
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
			if !assert.NoError(t, proto.Unmarshal(body, &f)) {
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
	require.NoError(t, direct.CreateKeyspace(ctx, "k"))
	seven := zeta.EncodeNumber(7)
	fill := func(from, to int) {
		t.Helper()
		var ops []zeta.BatchOp
		for i := from; i < to; i++ {
			ops = append(ops, zeta.PutOp("k", zeta.Key(i), seven))
		}
		for _, r := range direct.Batch(ctx, ops...) {
			require.NoError(t, r.Err)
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
	require.LessOrEqual(t, left.Load(), int64(0), "not every answer was lost")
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
		assert.True(t, once, "write %d: %+v", i, r)
		rec, err := direct.Get(ctx, "k", zeta.Key(i))
		if i/100 == 2 {
			require.ErrorIs(t, err, zeta.ErrNotFound)
			continue
		}
		require.NoError(t, err)
		number, _ := zeta.DecodeNumber(rec.Value)
		assert.Equal(t, []int64{7, 1, 0, 7}[i/100], number, "record %d", i)
	}

	// Two steps' worth of records, and one past the end.
	fill(1000, 2501)
	addr, left = losingAnswers(t, cl.addrs[0], 1, func(r *pb.Response) bool { return r.GetDeleteRange() != nil })
	again := must(zeta.Connect(ctx, addr))(t)
	defer again.Close()
	from, to := zeta.Included(zeta.Key(1000)), zeta.Excluded(zeta.Key(2500))
	n := must(again.DeleteRange(ctx, "k", zeta.KeyRange(from, to)))(t)
	require.LessOrEqual(t, left.Load(), int64(0), "the answer was not lost")
	require.EqualValues(t, 500, n, "deleted, not counting those of the lost answer")
	var rest []zeta.Tuple
	for item, err := range direct.Scan(ctx, "k", zeta.KeyRange(from, zeta.Unbounded())) {
		require.NoError(t, err)
		rest = append(rest, item.Record.PK)
	}
	require.Len(t, rest, 1)
	require.True(t, rest[0].Equal(zeta.Key(2500)), "%v", rest)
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
	// In a group each, which three nodes lead between them.
	ks := []string{"a", "b", "c"}
	for _, k := range ks {
		require.NoError(t, c.CreateKeyspace(ctx, k))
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
					assert.NoError(t, r.Err, "writer %d, batch %d, write %d", w, b, i)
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
				if !assert.NoError(t, r.Err, "round %d", round) {
					return
				}
			}
			if _, err := c.DeleteRange(ctx, k, old); !assert.NoError(t, err, "round %d", round) {
				return
			}
			for item, err := range c.Scan(ctx, k, old) {
				assert.Failf(t, "a record is left", "round %d: %+v, %v", round, item, err)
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
		n, _ := zeta.DecodeNumber(r.Value)
		assert.EqualValues(t, writers*batches, n, "the count of %s", k)
		for _, err := range c.Scan(ctx, k, zeta.KeyRange(zeta.Unbounded(), zeta.Unbounded())) {
			require.NoError(t, err)
			records++
		}
	}
	assert.Equal(t, writers*batches*each+len(ks), records)
}

// follow applies a subscription to a copy until a watermark at or past ts,
// and returns that event's cursor.
func follow(t *testing.T, sub *zeta.Subscription, mirror map[string]string, ts zeta.Timestamp) zeta.Cursor {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	for ev, err := range sub.Events(ctx) {
		require.NoError(t, err)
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
		require.NoError(t, c.CreateKeyspace(ctx, k))
		for i := range 400 { // More than a page.
			put(k, i, "old")
		}
	}
	sub := c.Subscribe(ctx, ks, zeta.FromBeginning())
	mirror := map[string]string{}
	cursorTS := c.SessionTS()
	cursor := follow(t, sub, mirror, cursorTS)
	require.Equal(t, want, mirror)
	now := c.Subscribe(ctx, ks, zeta.FromNow())
	put("a", 3, "new")
	must(c.Delete(ctx, "b", zeta.Key(4)))(t)
	delete(want, fmt.Sprint("b", zeta.Key(4)))
	// Resumed from the cursor, the copy catches up.
	sub = c.Subscribe(ctx, ks, zeta.FromCursor([]byte(string(cursor))))
	follow(t, sub, mirror, c.SessionTS())
	require.Equal(t, want, mirror, "the copy differs after a resume")
	fresh := map[string]string{}
	follow(t, now, fresh, c.SessionTS())
	require.Equal(t, map[string]string{fmt.Sprint("a", zeta.Key(3)): "new"}, fresh)
	// Bounds narrow it, and a timestamp starts it after what came before.
	narrow := map[string]string{fmt.Sprint("b", zeta.Key(4)): "old"}
	follow(t, c.Subscribe(ctx, ks, zeta.FromTimestamp(cursorTS), zeta.KeyPrefix(4)), narrow, c.SessionTS())
	require.Empty(t, narrow)
	// The loop ends with its context, and can be started again.
	short, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	var err error
	for _, err = range now.Events(short) {
	}
	require.ErrorIs(t, err, zeta.ErrDeadlineExceeded)
	put("a", 5, "newer")
	follow(t, now, fresh, c.SessionTS())
	require.Len(t, fresh, 2)
}

// Groups get a home, and a keyspace goes to a group with the home it names.
// spec: R-PART-9
func TestHomes(t *testing.T) {
	t.Parallel()
	cl := start(t, 3, 2, "a", "b", "c")
	c, ctx := cl.connect(t), t.Context()
	admin := c.Admin()
	for i := 0; ; i++ {
		n := must(admin.Nodes(ctx))(t)
		if len(n) == 3 && n[0].Region == "a" && n[1].Region == "b" && n[2].Region == "c" && n[0].Replicas > 0 {
			break
		}
		require.Less(t, i, 3000, "%+v", n)
		time.Sleep(10 * time.Millisecond)
	}
	assert.Empty(t, must(admin.Homes(ctx))(t).Cluster)
	require.ErrorIs(t, admin.SetHome(ctx, "a"), zeta.ErrInvalidArgument, "every write waits for a second region")
	require.ErrorIs(t, admin.SetGroupHome(ctx, 0, "a", "b"), zeta.ErrInvalidArgument)
	require.NoError(t, admin.SetHome(ctx, "a", "b"))
	require.NoError(t, admin.SetGroupHome(ctx, 2, "b", "a"))
	want := zeta.Homes{Cluster: []string{"a", "b"}, Groups: map[uint32][]string{2: {"b", "a"}}}
	assert.Equal(t, want, must(admin.Homes(ctx))(t))

	require.NoError(t, c.CreateKeyspace(ctx, "here"))
	require.NoError(t, c.CreateKeyspace(ctx, "there", zeta.Home("b")))
	require.ErrorIs(t, c.CreateKeyspace(ctx, "nowhere", zeta.Home("c")), zeta.ErrInvalidArgument)
	shards := must(admin.Shards(ctx))(t)
	require.Len(t, shards, 2)
	assert.EqualValues(t, []uint32{1, 2}, []uint32{shards[0].Group, shards[1].Group})

	// Which region requests come from: a sample, but of this many there are always some.
	far := cl.connect(t).WithRegion("b")
	var writers sync.WaitGroup
	for w := range 50 {
		writers.Go(func() {
			for i := range 40 {
				_, err := far.Put(ctx, "here", zeta.Key(w, i), []byte("v"))
				assert.NoError(t, err)
			}
		})
	}
	writers.Wait()
	from := must(admin.ShardReport(ctx))(t).From
	// Its leader may still be on its way home.
	for i := 0; len(from) == 1 && from[0].LedIn != "a"; i++ {
		require.Less(t, i, 3000, "%+v", from)
		time.Sleep(10 * time.Millisecond)
		from = must(admin.ShardReport(ctx))(t).From
	}
	require.Len(t, from, 1)
	assert.Equal(t, "here", from[0].Keyspace)
	require.Len(t, from[0].Regions, 1)
	assert.Equal(t, "b", from[0].Regions[0].Region)
	assert.Equal(t, new(uint32(2)), from[0].Nearer, "%+v", from[0])
	assert.Equal(t, "a", from[0].LedIn)

	require.NoError(t, admin.SetGroupHome(ctx, 2))
	require.NoError(t, admin.SetHome(ctx))
	assert.Equal(t, zeta.Homes{Groups: map[uint32][]string{}}, must(admin.Homes(ctx))(t))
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
		require.NoError(t, c.CreateKeyspace(ctx, k))
	}
	// The leader places the replicas a moment after the cluster has formed.
	for i := 0; ; i++ {
		n := must(c.Admin().Nodes(ctx))(t)
		if len(n) == 3 && n[0].Replicas > 0 {
			break
		}
		require.Less(t, i, 3000, "%+v", n)
		time.Sleep(10 * time.Millisecond)
	}
	require.NoError(t, c.Admin().SetReplicationFactor(ctx, 4))
	require.EqualValues(t, 4, must(c.Admin().ReplicationFactor(ctx))(t))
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
				if _, err := c.Increment(ctx, k, zeta.Key("n"), 1); !assert.NoError(t, err, "increment") {
					return
				}
				if _, err := c.Put(ctx, k, own, zeta.EncodeNumber(int64(i))); !assert.NoError(t, err, "put") {
					return
				}
				r, err := session.Get(ctx, k, own)
				if !assert.NoError(t, err, "session read") {
					return
				}
				if n, _ := zeta.DecodeNumber(r.Value); !assert.EqualValues(t, i, n, "a session read after writing") {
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
		n, _ := zeta.DecodeNumber(r.Value)
		assert.EqualValues(t, writers/len(ks)*each, n, "the count of %s", k)
	}
}
