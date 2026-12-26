package zeta

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"net"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	pb "github.com/ClaudioAlbertin/zetadb/clients/go/internal/zetapb"
)

// fakeServer is a server that answers topology and session requests, and
// every other one with what answer returns; nil: no answer. Of its two
// ranges, 1 holds the keyspace "far", and 0 the others. It is busy the first
// three times it is asked for "late". It returns its address, and a count of the connections it accepted.
func fakeServer(t *testing.T, answer func(*pb.Request) *pb.Response) (addr string, conns func() int) {
	t.Helper()
	return fakeNode(t, answer, func(*pb.TopologyResponse) bool { return true })
}

// fakeNode starts a fake server whose topology edit changes, or returns
// false for no answer at all.
func fakeNode(t *testing.T, answer func(*pb.Request) *pb.Response, edit func(*pb.TopologyResponse) bool) (addr string, conns func() int) {
	t.Helper()
	return fakeNodeSeeing(t, func(req *pb.Request) *pb.Response {
		if req.GetRegisterSession() != nil {
			return registered()
		}
		return answer(req)
	}, edit)
}

// registered is the answer to a session's registration.
func registered() *pb.Response {
	return &pb.Response{Result: &pb.Response_Ok{Ok: &pb.Empty{}}}
}

// fakeNodeSeeing is fakeNode, but answer is given the requests that register
// a session too.
func fakeNodeSeeing(t *testing.T, answer func(*pb.Request) *pb.Response, edit func(*pb.TopologyResponse) bool) (addr string, conns func() int) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	addr = l.Addr().String()
	var mu sync.Mutex
	accepted, late := 0, 0
	go func() {
		for {
			nc, err := l.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			accepted++
			mu.Unlock()
			go func() {
				defer nc.Close()
				r := bufio.NewReader(nc)
				for {
					req := readRequest(r)
					if req == nil {
						return
					}
					var resp *pb.Response
					switch op := req.Op.(type) {
					case *pb.Request_Topology:
						top := &pb.TopologyResponse{Ranges: 2, Leaders: []string{addr, addr}, Leads: []bool{true, true}}
						resp = &pb.Response{Result: &pb.Response_Topology{Topology: top}}
						for _, k := range op.Topology.Keyspaces {
							p := &pb.Placement{Keyspace: k, Range: new(uint32(0))}
							if k == "far" {
								p.Range = new(uint32(1))
							}
							top.Placements = append(top.Placements, p)
							mu.Lock()
							if k == "late" && late < 3 {
								late++
								resp = refused(pb.ErrorCode_UNAVAILABLE)
							}
							mu.Unlock()
						}
						mu.Lock()
						if !edit(top) {
							resp = nil
						}
						mu.Unlock()
					default:
						mu.Lock()
						resp = answer(req)
						mu.Unlock()
					}
					if resp == nil {
						continue
					}
					resp.Id = req.Id
					body, _ := proto.Marshal(&pb.Frame{Body: &pb.Frame_Response{Response: resp}})
					nc.Write(append(protowire.AppendVarint([]byte{frameTag}, uint64(len(body))), body...))
				}
			}()
		}
	}()
	return addr, func() int { mu.Lock(); defer mu.Unlock(); return accepted }
}

func readRequest(r *bufio.Reader) *pb.Request {
	if b, err := r.ReadByte(); err != nil || b != frameTag {
		return nil
	}
	n, err := binary.ReadUvarint(r)
	if err != nil {
		return nil
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil
	}
	var f pb.Frame
	if proto.Unmarshal(body, &f) != nil {
		return nil
	}
	return f.GetRequest()
}

func refused(code pb.ErrorCode) *pb.Response {
	return &pb.Response{Result: &pb.Response_Error{Error: &pb.Error{Code: code}}}
}

func wrote(version uint64) *pb.Response {
	return &pb.Response{Result: &pb.Response_Write{Write: &pb.WriteResult{Version: version}}}
}

func batch(results ...*pb.Response) *pb.Response {
	return &pb.Response{Result: &pb.Response_Batch{Batch: &pb.BatchResponse{Results: results}}}
}

func connect(t *testing.T, addrs ...string) *Client {
	t.Helper()
	c, err := Connect(t.Context(), addrs...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func deletes(n int) []WriteOp {
	ops := make([]WriteOp, n)
	for i := range ops {
		ops[i] = DeleteOp("k", Key(uint64(i)))
	}
	return ops
}

// Each write of a batch ends as one sent alone would: one refused before it
// ran goes again, in a new session once the old one has expired; one that
// may have run when the session expired has an unknown outcome.
// spec: R-API-5, R-API-6, R-API-8
func TestBatchedWriteEndsAsASingleOneWould(t *testing.T) {
	calls := 0
	addr, _ := fakeServer(t, func(req *pb.Request) *pb.Response {
		calls++
		n := len(req.GetBatch().GetOps())
		switch {
		case calls == 1 && n == 4:
			return batch(wrote(1), refused(pb.ErrorCode_UNAVAILABLE),
				refused(pb.ErrorCode_NOT_LEADER), refused(pb.ErrorCode_SESSION_EXPIRED),
			)
		case calls == 2 && n == 2:
			return batch(refused(pb.ErrorCode_SESSION_EXPIRED), refused(pb.ErrorCode_SESSION_EXPIRED))
		case calls == 3 && n == 2:
			return batch(wrote(2), wrote(3))
		}
		t.Errorf("unexpected call %d of %d writes", calls, n)
		return batch()
	})
	out := connect(t, addr).Batch(t.Context(), batchOf(deletes(4))...)
	if out[0].Err != nil || !errors.Is(out[1].Err, ErrUnknownOutcome) || out[2].Err != nil || out[3].Err != nil {
		t.Fatalf("%+v", out)
	}
}

// A keyspace no node knew yet is looked up again once a session is refused:
// its writes went to the meta range, which holds the session, and ran where
// the keyspace is, which does not.
// spec: R-API-6, R-API-8, R-PART-6
func TestRefusedSessionLooksTheRangeUpAgain(t *testing.T) {
	for _, batched := range []bool{false, true} {
		var lookups, writes atomic.Int32
		addr, _ := fakeNode(t, func(req *pb.Request) *pb.Response {
			writes.Add(1)
			one := wrote(1)
			if lookups.Load() < 2 {
				one = refused(pb.ErrorCode_SESSION_EXPIRED)
			}
			if n := len(req.GetBatch().GetOps()); n > 0 {
				return batch(slices.Repeat([]*pb.Response{one}, n)...)
			}
			return one
		}, func(top *pb.TopologyResponse) bool {
			// Only the second lookup finds the keyspace.
			for _, p := range top.Placements {
				if lookups.Add(1) == 1 {
					p.Range = nil
				}
			}
			return true
		})
		c := connect(t, addr)
		if batched {
			for _, r := range c.Batch(t.Context(), batchOf([]WriteOp{DeleteOp("far", Key(1)), DeleteOp("far", Key(2))})...) {
				if r.Err != nil {
					t.Fatal(r.Err)
				}
			}
		} else if _, err := c.Delete(t.Context(), "far", Key(1)); err != nil {
			t.Fatal(err)
		}
		if lookups.Load() != 2 || writes.Load() != 2 {
			t.Errorf("batched %v: %d lookups, %d writes", batched, lookups.Load(), writes.Load())
		}
		// The refused session is forgotten, the new one is in its range.
		c.shared.mu.Lock()
		if len(c.shared.sessions) != 1 || c.shared.sessions[1] == nil {
			t.Errorf("batched %v: sessions %v", batched, c.shared.sessions)
		}
		c.shared.mu.Unlock()
	}
}

// While no lookup finds the keyspace, refused writes go again after a growing
// pause, and at the deadline are known not to have run.
// spec: R-API-5, R-API-6, R-API-8
func TestRefusedSessionsAreNotReplacedInAHurry(t *testing.T) {
	for _, batched := range []bool{false, true} {
		var writes atomic.Int32
		addr, _ := fakeNode(t, func(req *pb.Request) *pb.Response {
			writes.Add(1)
			if req.GetBatch() != nil {
				return batch(refused(pb.ErrorCode_SESSION_EXPIRED))
			}
			return refused(pb.ErrorCode_SESSION_EXPIRED)
		}, func(top *pb.TopologyResponse) bool {
			for _, p := range top.Placements {
				p.Range = nil
			}
			return true
		})
		c := connect(t, addr).WithTimeout(300 * time.Millisecond)
		var err error
		if batched {
			err = c.Batch(t.Context(), batchOf([]WriteOp{DeleteOp("far", Key(1))})...)[0].Err
		} else {
			_, err = c.Delete(t.Context(), "far", Key(1))
		}
		if !errors.Is(err, ErrDeadlineExceeded) || errors.Is(err, ErrUnknownOutcome) {
			t.Errorf("batched %v: %v", batched, err)
		}
		// After 0, 5, 15, 35, 75, 155 ms, and perhaps at the deadline.
		if n := writes.Load(); n < 2 || n > 7 {
			t.Errorf("batched %v: %d writes", batched, n)
		}
	}
}

// A batch that is refused as a whole when part of it is sent again keeps
// the answers it already has.
// spec: R-API-6, R-API-8
func TestBatchKeepsTheAnswersItHas(t *testing.T) {
	first := true
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response {
		if !first {
			return refused(pb.ErrorCode_OVERLOADED)
		}
		first = false
		return batch(wrote(1), refused(pb.ErrorCode_OVERLOADED), refused(pb.ErrorCode_UNAVAILABLE))
	})
	out := connect(t, addr).Batch(t.Context(), batchOf(deletes(3))...)
	// The second was refused both times: it did not run. The third may have
	// run the first time.
	if out[0].Err != nil || !errors.Is(out[1].Err, ErrOverloaded) || !errors.Is(out[2].Err, ErrUnknownOutcome) {
		t.Fatalf("%+v", out)
	}
}

// A schema change is sent again after a lost answer, and the first use of a
// keyspace waits for a node that can say where it is.
// spec: R-API-4, R-API-5
func TestSchemaChangesAndLookupsAreRetried(t *testing.T) {
	calls := 0
	addr, _ := fakeServer(t, func(req *pb.Request) *pb.Response {
		if req.GetPut() != nil {
			return wrote(1)
		}
		if calls++; calls%2 == 1 {
			return refused(pb.ErrorCode_UNAVAILABLE)
		}
		return &pb.Response{Result: &pb.Response_Ok{Ok: &pb.Empty{}}}
	})
	c := connect(t, addr)
	if err := c.CreateKeyspace(t.Context(), "k"); err != nil {
		t.Error(err)
	}
	if err := c.CreateIndex(t.Context(), "k", Index("i")); err != nil {
		t.Error(err)
	}
	if _, err := c.Put(t.Context(), "late", Key(1), nil); err != nil {
		t.Error(err)
	}
}

// A transaction across ranges is sent once: after a lost answer its outcome
// is unknown, as sent again it could be applied twice. One within a range is
// sent again in its session.
// spec: R-API-5, R-API-6, R-PART-5
func TestTransactionAcrossRangesIsNotSentAgain(t *testing.T) {
	var calls atomic.Int32
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response {
		if calls.Add(1) <= 2 {
			return refused(pb.ErrorCode_UNAVAILABLE)
		}
		return &pb.Response{Result: &pb.Response_Txn{Txn: &pb.TxnResponse{Committed: true}}}
	})
	c := connect(t, addr)
	txn := func(other string) error {
		_, err := c.Txn(t.Context(), DeleteOp("k", Key(1)), DeleteOp(other, Key(1)))
		return err
	}
	if err := txn("far"); !errors.Is(err, ErrUnknownOutcome) || calls.Load() != 1 {
		t.Fatal(err, calls.Load())
	}
	if err := txn("near"); err != nil || calls.Load() != 3 {
		t.Fatal(err, calls.Load())
	}
}

// A change to the nodes is not sent again after a lost answer; listing them
// is.
// spec: R-API-5
func TestNodeChangesAreNotSentAgain(t *testing.T) {
	var calls atomic.Int32
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response {
		if calls.Add(1) <= 2 {
			return refused(pb.ErrorCode_UNAVAILABLE)
		}
		return &pb.Response{Result: &pb.Response_Nodes{Nodes: &pb.NodesResponse{}}}
	})
	c := connect(t, addr)
	if _, err := c.Admin().RemoveNodes(t.Context(), 1); !errors.Is(err, ErrUnknownOutcome) || calls.Load() != 1 {
		t.Fatal(err, calls.Load())
	}
	if _, err := c.Admin().Nodes(t.Context()); err != nil || calls.Load() != 3 {
		t.Fatal(err, calls.Load())
	}
}

// Of a batch that takes two requests, only the writes of the one that was
// sent have an unknown outcome.
// spec: R-API-5, R-API-8
func TestUnsentWritesOfABatchAreKnownNotToHaveRun(t *testing.T) {
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response { return refused(pb.ErrorCode_UNAVAILABLE) })
	c := connect(t, addr).WithTimeout(500 * time.Millisecond)
	big := make([]byte, 3<<20)
	out := c.Batch(t.Context(),
		PutOp("k", Key(1), big), PutOp("k", Key(2), big),
	)
	if !errors.Is(out[0].Err, ErrUnknownOutcome) || !errors.Is(out[1].Err, ErrDeadlineExceeded) {
		t.Fatal(out)
	}
}

// A server's hint to wait does not keep a call past its deadline.
// spec: R-API-3
func TestRetryHintDoesNotOutlastTheDeadline(t *testing.T) {
	calls := 0
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response {
		if calls++; calls == 1 {
			return refused(pb.ErrorCode_UNAVAILABLE)
		}
		r := refused(pb.ErrorCode_OVERLOADED)
		r.GetError().RetryAfterMs = new(uint32(60_000))
		return r
	})
	c := connect(t, addr).WithTimeout(200 * time.Millisecond)
	start := time.Now()
	if _, err := c.Put(t.Context(), "k", Key(1), nil); !errors.Is(err, ErrUnknownOutcome) {
		t.Error(err)
	}
	if d := time.Since(start); d > 900*time.Millisecond {
		t.Error("took", d)
	}
}

// A node checks limits before it looks for a remembered reply, and may have a
// lower one than the node that ran an earlier attempt: such a write has an
// unknown outcome. One refused at first has not run.
// spec: R-API-5, R-API-6, R-DATA-8
func TestRetryOverALimitMayHaveBeenApplied(t *testing.T) {
	calls := 0
	addr, _ := fakeServer(t, func(req *pb.Request) *pb.Response {
		calls++
		r := refused(pb.ErrorCode_LIMIT_EXCEEDED)
		if calls == 1 || calls == 5 {
			r = refused(pb.ErrorCode_UNAVAILABLE)
		}
		if req.GetBatch() != nil {
			return &pb.Response{Result: &pb.Response_Batch{Batch: &pb.BatchResponse{Results: []*pb.Response{r}}}}
		}
		return r
	})
	c, op := connect(t, addr), DeleteOp("k", Key(1))
	for _, want := range []error{ErrUnknownOutcome, ErrLimitExceeded} {
		if _, err := c.write(t.Context(), op); !errors.Is(err, want) {
			t.Error(err)
		}
	}
	for _, want := range []error{ErrLimitExceeded, ErrUnknownOutcome} {
		if out := c.Batch(t.Context(), op); !errors.Is(out[0].Err, want) {
			t.Error(out)
		}
	}
}

// Closing the client ends a read under way with ErrClosed.
func TestCloseEndsReads(t *testing.T) {
	asked := make(chan struct{}, 1)
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response { asked <- struct{}{}; return nil })
	c := connect(t, addr)
	go func() { <-asked; c.Close() }()
	if _, err := c.Get(t.Context(), "k", Key(1)); !errors.Is(err, ErrClosed) {
		t.Error(err)
	}
}

// A batch of large values is split so that no request exceeds a frame.
// spec: R-API-8, R-WIRE-1
func TestLargeBatchIsSplit(t *testing.T) {
	seen := 0
	addr, _ := fakeServer(t, func(req *pb.Request) *pb.Response {
		var results []*pb.Response
		for range req.GetBatch().GetOps() {
			seen++
			results = append(results, wrote(uint64(seen)))
		}
		return batch(results...)
	})
	ops := make([]WriteOp, 20)
	for i := range ops {
		ops[i] = PutOp("k", Key(i), make([]byte, 1<<20))
	}
	out := connect(t, addr).Batch(t.Context(), batchOf(ops)...)
	for i, r := range out {
		if r.Err != nil || r.Version != uint64(i+1) {
			t.Fatalf("write %d: %+v", i, r)
		}
	}
}

// A write whose answer is lost with its connection is sent again under the
// same number; one refused for its session, under a new session's.
// spec: R-API-5, R-API-6
func TestWriteIsRetriedInItsSession(t *testing.T) {
	var origins []*pb.Origin
	addr, _ := fakeServer(t, func(req *pb.Request) *pb.Response {
		origins = append(origins, req.Origin)
		switch len(origins) {
		case 1:
			return refused(pb.ErrorCode_SESSION_EXPIRED)
		case 2:
			return refused(pb.ErrorCode_UNAVAILABLE)
		case 3:
			return refused(pb.ErrorCode_OVERLOADED) // Only a retry can tell.
		}
		return wrote(9)
	})
	v, err := connect(t, addr).Put(t.Context(), "k", Key(1), nil)
	if err != nil || v != 9 {
		t.Fatal(v, err)
	}
	if proto.Equal(origins[0], origins[1]) || !proto.Equal(origins[1], origins[2]) || !proto.Equal(origins[2], origins[3]) {
		t.Fatalf("%v", origins)
	}
}

// A write that may have run says so, however its call ends; a read never
// does; and one refused at once by an overloaded server did not run.
// spec: R-API-3, R-API-5
func TestHowCallsEnd(t *testing.T) {
	var answer atomic.Pointer[pb.Response] // nil: no answer
	addr, conns := fakeServer(t, func(*pb.Request) *pb.Response { return proto.CloneOf(answer.Load()) })
	c := connect(t, addr)
	put := func(ctx context.Context, c *Client) error {
		_, err := c.Put(ctx, "k", Key(1), nil)
		return err
	}
	get := func(ctx context.Context, c *Client) error {
		_, err := c.Get(ctx, "k", Key(1))
		return err
	}
	answer.Store(refused(pb.ErrorCode_OVERLOADED))
	if err := put(t.Context(), c); !errors.Is(err, ErrOverloaded) {
		t.Error(err)
	}
	answer.Store(nil)

	short, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := put(short, c); !errors.Is(err, ErrUnknownOutcome) || !errors.Is(err, context.DeadlineExceeded) {
		t.Error(err)
	}
	if err := get(short, c); !errors.Is(err, ErrDeadlineExceeded) || !errors.Is(err, context.DeadlineExceeded) {
		t.Error(err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	time.AfterFunc(50*time.Millisecond, cancel)
	if err := put(canceled, c); !errors.Is(err, ErrUnknownOutcome) || !errors.Is(err, context.Canceled) {
		t.Error(err)
	}
	if err := get(canceled, c); err != context.Canceled {
		t.Error(err)
	}
	// Giving up early says nothing about the connection; an answer that is
	// late by the client's own timeout does.
	if n := conns(); n != 1 {
		t.Errorf("%d connections", n)
	}
	if err := put(t.Context(), c.WithTimeout(50*time.Millisecond)); !errors.Is(err, ErrUnknownOutcome) {
		t.Error(err)
	}
	answer.Store(wrote(1))
	if err := put(t.Context(), c); err != nil {
		t.Error(err)
	}
	if n := conns(); n != 2 {
		t.Errorf("%d connections", n)
	}
	c.Close()
	start := time.Now()
	if err := put(t.Context(), c); !errors.Is(err, ErrClosed) || time.Since(start) > time.Second {
		t.Error(err)
	}
	for _, err := range c.Subscribe(t.Context(), []string{"k"}, FromNow()).Events(t.Context()) {
		if !errors.Is(err, ErrClosed) {
			t.Error(err)
		}
	}
}

// A timeout too long to add to is as good as none.
func TestEndlessTimeout(t *testing.T) {
	addr, conns := fakeServer(t, func(*pb.Request) *pb.Response {
		time.Sleep(20 * time.Millisecond)
		return wrote(1)
	})
	if _, err := connect(t, addr).WithTimeout(math.MaxInt64).Put(t.Context(), "k", Key(1), nil); err != nil {
		t.Fatal(err)
	}
	if n := conns(); n != 1 {
		t.Errorf("%d connections", n)
	}
}

// The context's error shows even when no node can be reached.
func TestUnreachableUntilTheContextEnds(t *testing.T) {
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response { return nil })
	c := connect(t, addr)
	c.shared.mu.Lock()
	c.shared.placements["k"] = 0
	c.shared.seeds, c.shared.leaders = []string{"127.0.0.1:1"}, []string{"127.0.0.1:1"}
	c.shared.mu.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	c.shared.dropConn(c.shared.conns[addr])
	if _, err := c.Get(ctx, "k", Key(1)); !errors.Is(err, context.DeadlineExceeded) {
		t.Error(err)
	}
	// Nor can it be asked where another keyspace is.
	ctx, cancel = context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if _, err := c.Get(ctx, "new", Key(1)); !errors.Is(err, context.DeadlineExceeded) {
		t.Error(err)
	}
	// A write that was never sent is known not to have run.
	// spec: R-API-5
	_, err := c.WithTimeout(100*time.Millisecond).Put(t.Context(), "k", Key(1), nil)
	if !errors.Is(err, ErrUnavailable) && !errors.Is(err, ErrDeadlineExceeded) {
		t.Error(err)
	}
}

// A write too large for any request fails alone, and at once; so does a
// transaction.
// spec: R-API-8, R-WIRE-1
func TestOversizedRequests(t *testing.T) {
	addr, _ := fakeServer(t, func(req *pb.Request) *pb.Response {
		var results []*pb.Response
		for range req.GetBatch().GetOps() {
			results = append(results, wrote(1))
		}
		return batch(results...)
	})
	c := connect(t, addr)
	huge := PutOp("k", Key(1), make([]byte, defaultRequestBytes))
	out := c.Batch(t.Context(), DeleteOp("k", Key(1)), huge, DeleteOp("k", Key(1)))
	if out[0].Err != nil || !errors.Is(out[1].Err, ErrLimitExceeded) || out[2].Err != nil {
		t.Fatal(out[0].Err, out[1].Err, out[2].Err)
	}
	if _, err := c.Txn(t.Context(), huge); !errors.Is(err, ErrLimitExceeded) {
		t.Fatal(err)
	}
}

// A node that does not lead the range may take less than its leader: a large
// request goes on to the leader, once there is one, and only the leader
// refuses it.
// spec: R-DATA-8, R-WIRE-1
func TestOnlyTheLeaderRefusesALargeRequest(t *testing.T) {
	leader, _ := fakeNode(t, func(*pb.Request) *pb.Response { return wrote(1) },
		func(top *pb.TopologyResponse) bool { top.MaxRequestBytes = 12 << 20; return true },
	)
	asked := 0
	follower, _ := fakeNode(t, func(req *pb.Request) *pb.Response {
		t.Error("sent to the follower")
		return wrote(1)
	}, func(top *pb.TopologyResponse) bool {
		top.Leads = []bool{false, false}
		top.Leaders = []string{"", ""}
		// Known only after an election.
		if asked++; asked > 3 {
			top.Leaders = []string{leader, leader}
		}
		return true
	})
	c := connect(t, follower)
	put := func(size int) error {
		_, err := c.Put(t.Context(), "k", Key(1), make([]byte, size))
		return err
	}
	if err := put(11 << 20); err != nil {
		t.Fatal(err)
	}
	if err := put(13 << 20); !errors.Is(err, ErrLimitExceeded) {
		t.Fatal(err)
	}
}

// A node that does not say what it takes holds a large request up for its
// own deadline, not for that of another one that asked before.
// spec: R-API-3, R-API-5
func TestAskingForTheRequestLimitKeepsTheDeadline(t *testing.T) {
	var silent atomic.Bool
	addr, _ := fakeNode(t, func(*pb.Request) *pb.Response { return wrote(1) },
		func(*pb.TopologyResponse) bool { return !silent.Load() },
	)
	c := connect(t, addr)
	put := func(ctx context.Context, size int) error {
		_, err := c.Put(ctx, "k", Key(1), make([]byte, size))
		return err
	}
	if err := put(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	silent.Store(true)
	patient, stop := context.WithTimeout(t.Context(), time.Minute)
	done := make(chan error)
	go func() { done <- put(patient, 11<<20) }()
	time.Sleep(100 * time.Millisecond)
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := put(ctx, 11<<20)
	if errors.Is(err, ErrUnknownOutcome) || !errors.Is(err, context.DeadlineExceeded) {
		t.Error(err)
	}
	if time.Since(start) > 5*time.Second {
		t.Error("held up for", time.Since(start))
	}
	stop()
	<-done
}

// A batch canceled while a write is tried again reports what may have run,
// and why it ended.
// spec: R-API-5
func TestCanceledBatch(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	calls := 0
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response {
		if calls++; calls == 1 {
			return batch(wrote(1), refused(pb.ErrorCode_UNAVAILABLE), refused(pb.ErrorCode_OVERLOADED))
		}
		cancel()
		return nil
	})
	out := connect(t, addr).Batch(ctx, batchOf(deletes(3))...)
	if out[0].Err != nil || !errors.Is(out[1].Err, ErrUnknownOutcome) || !errors.Is(out[1].Err, context.Canceled) ||
		!errors.Is(out[2].Err, context.Canceled) {
		t.Fatalf("%+v", out)
	}
}

// A client whose calls all end sooner than a second still gives up on a
// node that has stopped answering.
func TestSilentConnectionIsReplaced(t *testing.T) {
	addr, conns := fakeServer(t, func(*pb.Request) *pb.Response { return nil })
	c := connect(t, addr)
	for range 8 {
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		c.Get(ctx, "k", Key(1))
		cancel()
	}
	if conns() < 2 {
		t.Error("still on the silent connection")
	}
}

// A redirect is followed to the node it names, and remembered.
// spec: R-API-5, R-WIRE-2
func TestRedirectIsFollowed(t *testing.T) {
	leader, _ := fakeServer(t, func(*pb.Request) *pb.Response { return wrote(4) })
	asked := 0
	seed, _ := fakeServer(t, func(req *pb.Request) *pb.Response {
		asked++
		if !req.NoForward {
			t.Error("asked to forward")
		}
		r := refused(pb.ErrorCode_NOT_LEADER)
		r.GetError().Message = leader
		return r
	})
	c := connect(t, seed)
	for range 3 {
		if v, err := c.Put(t.Context(), "k", Key(1), nil); err != nil || v != 4 {
			t.Fatal(v, err)
		}
	}
	if asked != 1 {
		t.Errorf("asked the seed %d times", asked)
	}
}

// A new number is never 1024 or more past one that may still be sent again.
// spec: R-API-6
func TestSessionWindow(t *testing.T) {
	s := &shared{sessions: map[uint32]*session{0: {}}}
	var held []seqHeld
	for range sessionWindow {
		h, ok := s.tryTakeSeq(0)
		if !ok {
			t.Fatal("no number free")
		}
		held = append(held, h)
	}
	full := func(when string) {
		if _, ok := s.tryTakeSeq(0); ok {
			t.Fatal("a number past the window", when)
		}
	}
	full("at first")
	for _, h := range held[1:] {
		s.release(h)
	}
	full("while the oldest is out")
	s.release(held[0])
	if h, ok := s.tryTakeSeq(0); !ok || h.seq != sessionWindow {
		t.Fatal(h.seq, ok)
	}
}

// More writes at once than the window holds wait for each other.
// spec: R-API-6
func TestWritesWaitForTheWindow(t *testing.T) {
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response { return wrote(1) })
	c := connect(t, addr)
	var wg sync.WaitGroup
	for range 5000 {
		wg.Go(func() {
			if _, err := c.Put(t.Context(), "k", Key(1), nil); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
}

// A subscription waits while its servers are busy or gone, without asking all
// the time, and ends with its context. An error that needs the caller ends it.
// spec: R-LAT-2, R-CDC-1, R-CDC-5
func TestSubscriptionWaitsOutErrors(t *testing.T) {
	var calls atomic.Int32
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response {
		switch n := calls.Add(1); {
		case n <= 3:
			return refused(pb.ErrorCode_OVERLOADED)
		case n <= 6:
			return refused(pb.ErrorCode_UNAVAILABLE)
		case n == 7:
			return &pb.Response{Result: &pb.Response_Changes{Changes: &pb.ChangesResponse{Watermark: new(uint64(5))}}}
		case n == 8:
			return refused(pb.ErrorCode_CURSOR_EXPIRED)
		}
		return refused(pb.ErrorCode_OVERLOADED)
	})
	// Too short to outlast the errors within one call.
	c := connect(t, addr).WithTimeout(30 * time.Millisecond)
	sub := c.Subscribe(t.Context(), []string{"k"}, FromBeginning())
	var got []error
	for ev, err := range sub.Events(t.Context()) {
		if w, is := ev.(*Watermark); err == nil && (!is || w.TS != 5) {
			t.Errorf("%+v", ev)
		}
		got = append(got, err)
	}
	if len(got) != 2 || got[0] != nil || !errors.Is(got[1], ErrCursorExpired) {
		t.Fatal(got)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	before := calls.Load()
	for _, err := range sub.Events(ctx) {
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Error(err)
		}
	}
	if n := calls.Load() - before; n > 20 {
		t.Errorf("asked busy servers %d times", n)
	}
}

// A context with a deadline of its own replaces the default timeout, but not
// one that was set.
func TestWhichDeadlineCounts(t *testing.T) {
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response { return nil })
	c := connect(t, addr)
	long, cancel := context.WithTimeout(t.Context(), time.Hour)
	defer cancel()
	for _, d := range []struct {
		c    *Client
		ctx  context.Context
		want time.Duration
	}{
		{c, t.Context(), defaultTimeout}, {c, long, time.Hour},
		{c.WithTimeout(time.Minute), long, time.Minute}, {c.WithTimeout(2 * time.Hour), long, time.Hour},
	} {
		if got := time.Until(d.c.deadline(d.ctx)); (got - d.want).Abs() > time.Second {
			t.Errorf("%v, want %v", got, d.want)
		}
	}
}

// A scan goes on through short and empty pages to its limit or its end, and a
// page is full unless it is the last.
// spec: R-DATA-6
func TestScansCrossShortPages(t *testing.T) {
	// Of ten records, one answer holds none, and the others at most two.
	addr, _ := fakeServer(t, func(req *pb.Request) *pb.Response {
		scan := req.GetScan()
		at := 0
		if c := scan.GetCursor(); len(c) > 0 {
			at = int(c[0])
		}
		resp := &pb.ScanResponse{Cursor: []byte{byte(at), 1}}
		if len(scan.GetCursor()) != 1 { // Every other one is empty.
			var e encoder
			for range min(2, scan.Limit) {
				pk := e.tuple(Key(at))
				resp.Items = append(resp.Items, &pb.ScanItem{Key: pk, Record: &pb.Record{Pk: pk}})
				at++
			}
			resp.Cursor = []byte{byte(at)}
			if at == 10 {
				resp.Cursor = nil
			}
		}
		return &pb.Response{Ts: 9, Result: &pb.Response_Scan{Scan: resp}}
	})
	c := connect(t, addr)
	for limit, want := range map[int]int{1: 1, 4: 4, 5: 5, 10: 10, 99: 10} {
		n := 0
		for item, err := range c.Scan(t.Context(), "k", KeyPrefix(), Limit(limit)) {
			if err != nil || !item.Key.Equal(Key(n)) {
				t.Fatal(item, err)
			}
			n++
		}
		if n != want {
			t.Errorf("limit %d: %d records", limit, n)
		}
		n = 0
		for cursor := ScanCursor(nil); ; {
			page, err := c.ScanPage(t.Context(), "k", KeyPrefix(), cursor, Limit(limit))
			if err != nil || page.TS != 9 || page.Cursor != nil && len(page.Items) != limit {
				t.Fatal(page, err)
			}
			n += len(page.Items)
			if cursor = page.Cursor; cursor == nil {
				break
			}
		}
		if n != 10 {
			t.Errorf("pages of %d: %d records", limit, n)
		}
	}
	for range c.Scan(t.Context(), "k", KeyPrefix()) {
		break // Leaving the loop is no error.
	}
}

// Keys are equal as the database sees them.
// spec: R-DATA-4
func TestTupleEqual(t *testing.T) {
	now := time.Now()
	same := [][2]Tuple{
		{Key(1, "a"), Key(int64(1), "a")}, {Key(uint(2)), Key(uint64(2))}, {nil, Key()},
		{Key([]byte("x"), nil), Key([]byte("x"), nil)}, {Key(math.NaN()), Key(math.NaN())},
		{Key(now), Key(now.UTC().Truncate(time.Microsecond))}, {Key(UUID{1}), Key(UUID{1})},
	}
	for _, p := range same {
		if !p[0].Equal(p[1]) {
			t.Errorf("%v is not %v", p[0], p[1])
		}
	}
	differ := [][2]Tuple{
		{Key(1), Key(uint(1))}, {Key("x"), Key([]byte("x"))}, {Key([]byte("x")), Key("x")}, {Key(1), Key(1, 2)},
		{Key(0.0), Key(math.Copysign(0, -1))}, {Key(now), Key(now.UnixMicro())}, {Key(nil), Key(false)},
		{Key(int8(1)), Key(int8(1))}, {Key([]int{1}), Key([]int{1})}, // No keys at all.
	}
	for _, p := range differ {
		if p[0].Equal(p[1]) {
			t.Errorf("%v is %v", p[0], p[1])
		}
	}
}

// A subscription cursor names its keyspaces and their positions; one for
// others, or a damaged one, is refused, never misread. The bytes are those
// of the Rust client's test, so a cursor of either resumes in the other.
// spec: R-CDC-4
func TestSubscriptionCursorIsChecked(t *testing.T) {
	names := []string{"a", "b"}
	// Its keys are from (1), a signed integer, on.
	good := []byte{2, 0, 2, 0, 1, 'a', 0, 0, 1, 'b', 2, 0, 0, 0, 0, 0, 0, 0, 7,
		0, 0, 0, 6, 18, 4, 10, 2, 32, 2, 0, 0, 0, 2, 10, 0,
	}
	var e encoder
	start, end := e.bound(Included(Key(1))), e.bound(Unbounded())
	froms, err := decodeSubscription(good, names, start, end)
	if err != nil || !reflect.DeepEqual(froms, []From{FromBeginning(), FromTimestamp(7)}) {
		t.Fatal(froms, err)
	}
	s := &Subscription{start: start, end: end, feeds: []*feed{{keyspace: "a", from: froms[0]}, {keyspace: "b", from: froms[1]}}}
	if got := s.cursorWith(nil, From{}); !bytes.Equal(got, good) {
		t.Fatal(got)
	}
	moved := s.cursorWith(s.feeds[0], FromCursor([]byte("xyz")))
	froms, err = decodeSubscription(moved, names, start, end)
	if err != nil || !reflect.DeepEqual(froms, []From{FromCursor([]byte("xyz")), FromTimestamp(7)}) {
		t.Fatal(froms, err)
	}
	bad := func(c []byte, names ...string) {
		t.Helper()
		if _, err := decodeSubscription(c, names, start, end); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%v: %v", c, err)
		}
	}
	bad(good, "a", "c")
	bad(good, "a")
	if _, err := decodeSubscription(good, names, end, end); !errors.Is(err, ErrInvalidArgument) {
		t.Error("other keys:", err)
	}
	for cut := range good {
		bad(good[:cut], names...)
	}
	for cut := range moved {
		bad(moved[:cut], names...)
	}
	bad(append(append([]byte{}, good...), 0), names...)
	for _, tag := range []byte{1, 4} { // `now`, and an unknown one.
		b := append([]byte{}, good...)
		b[6] = tag
		bad(b, names...)
	}
}

// spec: R-DATA-4
func TestTupleRoundTrip(t *testing.T) {
	in := Tuple{nil, []byte{0, 1}, "é", int64(math.MinInt64), uint64(math.MaxUint64), -0.5, true,
		UUID{1, 2}, time.UnixMicro(-3).UTC(),
	}
	var e encoder
	p := e.tuple(in)
	if e.err != nil {
		t.Fatal(e.err)
	}
	if out, err := tupleFromPB(p); err != nil || !reflect.DeepEqual(in, out) {
		t.Fatal(out, err)
	}
	p = e.tuple(Tuple{1, int32(2), uint(3), uint32(4)})
	if out, _ := tupleFromPB(p); !reflect.DeepEqual(out, Tuple{int64(1), int64(2), uint64(3), uint64(4)}) {
		t.Fatal(out)
	}
	for _, c := range []any{int8(1), float32(1), "\xff", time.Unix(1<<60, 0), Tuple{1}} {
		var e encoder
		if e.tuple(Tuple{c}); !errors.Is(e.err, ErrInvalidArgument) {
			t.Errorf("%T: %v", c, e.err)
		}
	}
}

// What a request cannot mean is refused before it is sent.
func TestBadRequestsAreRefused(t *testing.T) {
	addr, _ := fakeServer(t, func(r *pb.Request) *pb.Response { t.Errorf("sent %v", r); return nil })
	c, ctx := connect(t, addr), t.Context()
	check := func(_ any, err error) {
		t.Helper()
		if !errors.Is(err, ErrInvalidArgument) {
			t.Error(err)
		}
	}
	for _, ttl := range []time.Duration{0, -1, time.Microsecond, math.MinInt64} {
		check(c.Put(ctx, "k", Key(1), nil, TTL(ttl)))
		check(c.SetTTL(ctx, "k", Key(1), ttl))
	}
	check(c.Get(ctx, "k", nil))
	check(c.Txn(ctx))
	check(c.Txn(ctx, nil))
	check(c.Txn(ctx, WriteOp{}))
	check(c.Txn(ctx, Require("k", Key(1), nil)))
	check(c.Txn(ctx, Require("k", Key(1), MatchCondition{})))
	check(c.Txn(ctx, Require("k", nil, IfExists())))
	check(c.DeleteRange(ctx, "k", KeyPrefix()))
	check(c.DeleteRange(ctx, "k", KeySpan{}))
	check(c.ScanPage(ctx, "k", nil, nil))
	check(c.ScanPage(ctx, "k", KeyPrefix(), nil, Limit(0)))
	check(c.ScanPage(ctx, "k", IndexPrefix(""), nil)) // Not the primary key.
	for _, scan := range []iter.Seq2[ScanItem, error]{
		c.Scan(ctx, "k", KeyPrefix(int8(1))), c.Scan(ctx, "k", KeyPrefix(), Limit(-1)),
	} {
		for _, err := range scan {
			check(nil, err)
		}
	}
	for _, sub := range []*Subscription{
		c.Subscribe(ctx, []string{"k"}, From{}), c.Subscribe(ctx, []string{"k", "k"}, FromNow()),
		c.Subscribe(ctx, []string{"k"}, FromNow(), KeyPrefix(int8(1))),
	} {
		for _, err := range sub.Events(ctx) {
			check(nil, err)
		}
	}
}

// A write that cannot be sent fails alone.
// spec: R-API-8
func TestMalformedWriteFailsAlone(t *testing.T) {
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response { return batch(wrote(1), wrote(2)) })
	out := connect(t, addr).Batch(t.Context(),
		DeleteOp("k", Key(1)), DeleteOp("k", Key(int8(1))), WriteOp{}, DeleteOp("k", Key(2)),
	)
	if out[0].Err != nil || out[3].Version != 2 ||
		!errors.Is(out[1].Err, ErrInvalidArgument) || !errors.Is(out[2].Err, ErrInvalidArgument) {
		t.Fatalf("%+v", out)
	}
}

// Reads that need not be strong go to every live node, not only to the seeds,
// and with a zone to those in it; but to one holding the range before any
// other. All follow the cluster.
// spec: R-CONS-3, R-WIRE-2
func TestRelaxedReadsFollowTheLiveNodes(t *testing.T) {
	var mu sync.Mutex
	var list []*pb.Node
	var holders [2][]uint64
	var gets [3]int
	for i, zone := range []string{"a", "b", "b"} {
		addr, _ := fakeNode(t, func(r *pb.Request) *pb.Response {
			mu.Lock()
			defer mu.Unlock()
			if r.GetNodes() != nil {
				var nodes []*pb.Node
				for _, n := range list {
					nodes = append(nodes, proto.CloneOf(n))
				}
				return &pb.Response{Result: &pb.Response_Nodes{Nodes: &pb.NodesResponse{Nodes: nodes}}}
			}
			gets[i]++
			return &pb.Response{Result: &pb.Response_Get{Get: &pb.GetResponse{}}}
		}, func(top *pb.TopologyResponse) bool {
			mu.Lock()
			defer mu.Unlock()
			top.Holders = []*pb.Holders{{Slots: slices.Clone(holders[0])}, {Slots: slices.Clone(holders[1])}}
			return true
		})
		mu.Lock()
		list = append(list, &pb.Node{Slot: uint64(i + 1), Addr: addr, Zone: zone, Live: true})
		mu.Unlock()
	}
	c, err := Connect(t.Context(), list[0].Addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	c = c.WithReadMode(ReadSession())
	// The nodes that 30 reads of a keyspace reach, once the list has come.
	reachedFor := func(c *Client, ks string, want [3]int) {
		t.Helper()
		get := func(c *Client) {
			if _, err := c.Get(t.Context(), ks, Key(1)); !errors.Is(err, ErrNotFound) {
				t.Error(err)
			}
		}
		c.shared.mu.Lock()
		c.shared.listDue = time.Time{}
		c.shared.mu.Unlock()
		get(c)
		time.Sleep(100 * time.Millisecond)
		mu.Lock()
		gets = [3]int{}
		mu.Unlock()
		for range 30 {
			get(c)
		}
		mu.Lock()
		defer mu.Unlock()
		if gets != want {
			t.Errorf("reached %v, want %v", gets, want)
		}
	}
	reached := func(c *Client, want [3]int) {
		t.Helper()
		reachedFor(c, "k", want)
	}
	change := func(f func()) {
		mu.Lock()
		defer mu.Unlock()
		f()
	}
	reached(c, [3]int{10, 10, 10})
	near := c.WithZone("b")
	reached(near, [3]int{0, 15, 15})
	reached(c, [3]int{10, 10, 10}) // A zone is the handle's.
	change(func() { list[1].Live = false })
	reached(near, [3]int{0, 0, 30})
	change(func() { list[2].Removed = true })
	reached(near, [3]int{30, 0, 0}) // None near: any live one.
	change(func() { list[1].Live = true })
	reached(near, [3]int{0, 30, 0})
	change(func() {
		list[2].Removed = false
		holders = [2][]uint64{{1, 3}, {2}}
	})
	reached(c, [3]int{15, 0, 15})
	reached(near, [3]int{0, 0, 30})
	reachedFor(c, "far", [3]int{0, 30, 0}) // Another range.
	// Scans and change feeds too. What they answer does not matter.
	for range 5 {
		c.scan(t.Context(), &pb.ScanRequest{Keyspace: "far", Limit: 10})
		c.page(t.Context(), &pb.ChangesRequest{Keyspace: "far", Limit: 10})
	}
	mu.Lock()
	if want := [3]int{0, 40, 0}; gets != want {
		t.Errorf("scans and feeds: reached %v, want %v", gets, want)
	}
	mu.Unlock()
	change(func() { holders = [2][]uint64{} })
	reached(c, [3]int{15, 0, 15}) // A node that cannot tell.
	change(func() { holders = [2][]uint64{{1}, {2}} })
	reached(near, [3]int{30, 0, 0}) // Holding it before near.
	change(func() { list[0].Live = false })
	reached(near, [3]int{0, 15, 15}) // No holder: any near one.
}

// Times outside of what a timestamp holds become the nearest one.
func TestTimestampAt(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_123)
	for at, want := range map[time.Time]Timestamp{
		{}:                      0,
		time.UnixMilli(-1):      0,
		time.UnixMilli(1 << 50): (1<<48 - 1) << 16,
		now:                     1_700_000_000_123 << 16,
	} {
		if got := TimestampAt(at); got != want {
			t.Errorf("%v: %d", at, got)
		}
	}
}

// The zero value of a condition is refused, not taken for none.
func TestEmptyConditionIsRefused(t *testing.T) {
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response { return wrote(1) })
	c := connect(t, addr)
	if _, err := c.Put(t.Context(), "k", Key(1), nil, MatchCondition{}); !errors.Is(err, ErrInvalidArgument) {
		t.Error(err)
	}
	if _, err := c.Update(t.Context(), "k", Key(1), nil, MatchCondition{}); !errors.Is(err, ErrInvalidArgument) {
		t.Error(err)
	}
}

// Loops over a feed that end sooner than it is polled still get what comes.
// spec: R-CDC-1
func TestImpatientLoopsGetTheEvents(t *testing.T) {
	// An idle feed, whose watermark moves on after a second.
	begun := time.Now()
	var polls atomic.Int32
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response {
		polls.Add(1)
		ts := uint64(5)
		if time.Since(begun) > time.Second {
			ts = 6
		}
		return &pb.Response{Result: &pb.Response_Changes{Changes: &pb.ChangesResponse{Watermark: &ts}}}
	})
	sub := connect(t, addr).Subscribe(t.Context(), []string{"k"}, FromBeginning())
	var got []Timestamp
	for len(got) < 2 && time.Since(begun) < 10*time.Second {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		for ev, err := range sub.Events(ctx) {
			if err == nil {
				got = append(got, ev.(*Watermark).TS)
			} else if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(err)
			}
		}
		cancel()
	}
	if !slices.Equal(got, []Timestamp{5, 6}) {
		t.Fatal(got)
	}
	if n := polls.Load(); n >= 30 {
		t.Errorf("%d polls: it still pauses between them", n)
	}
}

// Loops over feeds that end sooner than the server answers still get what
// comes, each page for the keyspace it was asked for: a loop goes on with the
// page the last one asked for, and none asks for another meanwhile.
// spec: R-CDC-1, R-CDC-3
func TestImpatientLoopsGetSlowAnswers(t *testing.T) {
	var e encoder
	var polls atomic.Int32
	addr, _ := fakeServer(t, func(req *pb.Request) *pb.Response {
		page := req.GetChanges()
		if page == nil { // The client also lists the nodes.
			return refused(pb.ErrorCode_UNAVAILABLE)
		}
		n := uint64(polls.Add(1))
		time.Sleep(100 * time.Millisecond)
		watermark := uint64(1)
		if page.Upto != nil {
			watermark = *page.Upto
		}
		return &pb.Response{Result: &pb.Response_Changes{Changes: &pb.ChangesResponse{
			Changes:   []*pb.ChangeEvent{{Pk: e.tuple(Key(page.Keyspace)), Ts: n}},
			Watermark: &watermark,
			Resolved:  n + 1,
		}}}
	})
	sub := connect(t, addr).Subscribe(t.Context(), []string{"a", "b"}, FromBeginning())
	begun := time.Now()
	var got []string
	for len(got) < 6 && time.Since(begun) < 10*time.Second {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		for ev, err := range sub.Events(ctx) {
			if err != nil {
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal(err)
				}
				break
			}
			switch ev := ev.(type) {
			case *Change:
				if !reflect.DeepEqual(ev.PK, Key(ev.Keyspace)) {
					t.Fatalf("a change of %v in %s", ev.PK, ev.Keyspace)
				}
				got = append(got, fmt.Sprint(ev.Keyspace, " ", uint64(ev.TS)))
			case *Watermark:
				got = append(got, fmt.Sprint("to ", uint64(ev.TS)))
			}
			if len(got) == 6 {
				break
			}
		}
		cancel()
	}
	if want := []string{"a 1", "b 2", "to 1", "a 3", "b 4", "to 2"}; !slices.Equal(got, want) {
		t.Fatal(got)
	}
	if n := polls.Load(); n != 4 {
		t.Errorf("%d polls for 4 pages", n)
	}
}

// A loop that ends with its context or the client says so, whatever became of
// the page it waited for.
// spec: R-CDC-1
func TestAnEndedLoopSaysWhy(t *testing.T) {
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response { return nil }) // No answer.
	c := connect(t, addr)
	sub := c.Subscribe(t.Context(), []string{"k"}, FromBeginning())
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for range 20 { // Both are ready, and either may be seen first.
		sub.reading = make(chan pageRead, 1)
		sub.reading <- pageRead{err: unavailable("no node")}
		if _, err := sub.step(ctx); err != context.Canceled {
			t.Fatal(err)
		}
	}
	sub.reading = nil
	for sub.reading == nil {
		waitBriefly(t, sub)
	}
	c.Close()
	for _, err := range sub.Events(t.Context()) {
		if !errors.Is(err, ErrClosed) {
			t.Fatal(err)
		}
	}
}

// waitBriefly loops over a subscription that brings nothing for 20 ms.
func waitBriefly(t *testing.T, sub *Subscription) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	for _, err := range sub.Events(ctx) {
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	}
}

// The page being read ends with its subscription, once nothing refers to it.
// spec: R-CDC-1
func TestAPageEndsWithItsSubscription(t *testing.T) {
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response { return nil }) // No answer.
	// The page itself could wait for much longer than this test.
	c := connect(t, addr).WithTimeout(time.Hour)
	life := func() context.Context {
		sub := c.Subscribe(t.Context(), []string{"k"}, FromBeginning())
		for sub.reading == nil {
			waitBriefly(t, sub)
		}
		if sub.life.Err() != nil {
			t.Fatal("the page did not outlive the loop")
		}
		return sub.life
	}()
	for begun := time.Now(); life.Err() == nil; time.Sleep(time.Millisecond) {
		if time.Since(begun) > 10*time.Second {
			t.Fatal("the page is still being read")
		}
		runtime.GC()
	}
}

// Batch takes more writes than a session has numbers.
// spec: R-API-8
func TestBatchTakesAnyNumber(t *testing.T) {
	most := 0
	addr, _ := fakeServer(t, func(req *pb.Request) *pb.Response {
		results := make([]*pb.Response, len(req.GetBatch().GetOps()))
		most = max(most, len(results))
		for i := range results {
			results[i] = wrote(1)
		}
		return batch(results...)
	})
	out := connect(t, addr).Batch(t.Context(), batchOf(deletes(2500))...)
	if len(out) != 2500 || most > sessionWindow {
		t.Fatal(len(out), most)
	}
	for _, r := range out {
		if r.Err != nil || r.Version != 1 {
			t.Fatal(r)
		}
	}
}

func batchOf(writes []WriteOp) []BatchOp {
	var ops []BatchOp
	for _, w := range writes {
		ops = append(ops, w)
	}
	return ops
}

// Reads and writes in one batch each have the result they would have alone,
// in its place.
// spec: R-API-8
func TestBatchOfReadsAndWrites(t *testing.T) {
	var e encoder
	found := func(pk *pb.Tuple) *pb.GetResponse {
		if proto.Equal(pk, e.tuple(Key(404))) {
			return &pb.GetResponse{}
		}
		return &pb.GetResponse{Record: &pb.Record{Pk: pk}}
	}
	addr, _ := fakeServer(t, func(req *pb.Request) *pb.Response {
		switch op := req.Op.(type) {
		case *pb.Request_GetMany:
			many := &pb.GetManyResponse{}
			for _, pk := range op.GetMany.Pks {
				if proto.Equal(pk, e.tuple(Key("long"))) {
					return refused(pb.ErrorCode_LIMIT_EXCEEDED)
				}
				many.Records = append(many.Records, found(pk))
			}
			return &pb.Response{Result: &pb.Response_GetMany{GetMany: many}}
		case *pb.Request_Get:
			if proto.Equal(op.Get.Pk, e.tuple(Key("long"))) {
				return refused(pb.ErrorCode_LIMIT_EXCEEDED)
			}
			return &pb.Response{Result: &pb.Response_Get{Get: found(op.Get.Pk)}}
		case *pb.Request_GetBy:
			return &pb.Response{Result: &pb.Response_Get{Get: found(e.tuple(Key("indexed")))}}
		}
		return batch(wrote(7))
	})
	c := connect(t, addr)
	for _, bad := range []struct {
		key RecordKey
		err error
	}{{Key(1), nil}, {Key(int8(1)), ErrInvalidArgument}, {Key("long"), ErrLimitExceeded}, {nil, ErrInvalidArgument}} {
		out := c.Batch(t.Context(), GetOp("k", Key(2)), PutOp("k", Key(2), nil), GetOp("k", bad.key), nil,
			GetOp("k", Key(404)), GetOp("k", IndexKey("i", 1)), GetOp("far", Key(3)),
		)
		for i, want := range map[int]Tuple{0: Key(2), 5: Key("indexed"), 6: Key(3)} {
			if r := out[i]; r.Err != nil || !r.Record.PK.Equal(want) {
				t.Errorf("%v: %d: %+v", bad.key, i, r)
			}
		}
		if out[1].Err != nil || out[1].Version != 7 || !errors.Is(out[2].Err, bad.err) ||
			!errors.Is(out[3].Err, ErrInvalidArgument) || !errors.Is(out[4].Err, ErrNotFound) {
			t.Errorf("%v: %+v", bad.key, out)
		}
	}
	if out := c.Batch(t.Context()); len(out) != 0 {
		t.Error(out)
	}
}

// A range that does not answer holds up only its own operations.
// spec: R-API-8
func TestBatchGoesToAllRangesAtOnce(t *testing.T) {
	addr, _ := fakeServer(t, func(req *pb.Request) *pb.Response {
		if req.GetBatch().GetOps()[0].GetDelete().Keyspace == "k" {
			return nil
		}
		return batch(wrote(1))
	})
	c := connect(t, addr).WithTimeout(300 * time.Millisecond)
	out := c.Batch(t.Context(), DeleteOp("k", Key(1)), DeleteOp("far", Key(1)))
	if !errors.Is(out[0].Err, ErrUnknownOutcome) || out[1].Err != nil {
		t.Errorf("%+v", out)
	}
}

// Keyspaces that cannot be located hold up only their own writes.
// spec: R-API-8
func TestBatchDoesNotWaitForALookup(t *testing.T) {
	addr, _ := fakeNode(t, func(*pb.Request) *pb.Response { return batch(wrote(1)) },
		func(top *pb.TopologyResponse) bool {
			return !slices.ContainsFunc(top.Placements, func(p *pb.Placement) bool {
				return strings.HasPrefix(p.GetKeyspace(), "lost")
			})
		},
	)
	c := connect(t, addr).WithTimeout(300 * time.Millisecond)
	var ops []BatchOp
	for i := range 20 {
		ops = append(ops, DeleteOp(fmt.Sprint("lost", i), Key(1)))
	}
	out := c.Batch(t.Context(), append(ops, DeleteOp("k", Key(1)))...)
	for i, r := range out {
		if (r.Err != nil) != (i < 20) {
			t.Errorf("%d: %+v", i, r)
		}
	}
}

// Every request of a handle says what it is part of, those of a batch too, and
// the original handle's carry none.
// spec: R-OBS-5
func TestTraceIsSent(t *testing.T) {
	var mu sync.Mutex
	var got [][]byte
	addr, _ := fakeServer(t, func(req *pb.Request) *pb.Response {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, req.GetTrace())
		if req.GetGet() != nil {
			return &pb.Response{Result: &pb.Response_Get{Get: &pb.GetResponse{}}}
		}
		return wrote(1)
	})
	c := connect(t, addr)
	trace := TraceContext{TraceID: [16]byte{1, 2, 3}, SpanID: [8]byte{4}, Sampled: true}
	want := append(append(trace.TraceID[:], trace.SpanID[:]...), 1)
	traced := c.WithTrace(trace).WithTimeout(time.Second)
	if _, err := traced.Put(t.Context(), "k", Key(1), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if _, err := traced.Get(t.Context(), "k", Key(1)); err != nil && !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	if _, err := c.Put(t.Context(), "k", Key(1), []byte("v")); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 3 || !bytes.Equal(got[0], want) || !bytes.Equal(got[1], want) || len(got[2]) != 0 {
		t.Fatalf("got trace ids %v", got)
	}
}
