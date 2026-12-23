package zeta

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net"
	"reflect"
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
					case *pb.Request_RegisterSession:
						resp = &pb.Response{Result: &pb.Response_Ok{Ok: &pb.Empty{}}}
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
	return &pb.Response{Result: &pb.Response_WriteMany{WriteMany: &pb.WriteManyResponse{Results: results}}}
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
		ops[i] = Delete{Keyspace: "k", PK: Tuple{uint64(i)}}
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
		n := len(req.GetWriteMany().GetOps())
		switch {
		case calls == 1 && n == 4:
			return batch(wrote(1), refused(pb.ErrorCode_UNAVAILABLE),
				refused(pb.ErrorCode_NOT_LEADER), refused(pb.ErrorCode_SESSION_EXPIRED))
		case calls == 2 && n == 2:
			return batch(refused(pb.ErrorCode_SESSION_EXPIRED), refused(pb.ErrorCode_SESSION_EXPIRED))
		case calls == 3 && n == 2:
			return batch(wrote(2), wrote(3))
		}
		t.Errorf("unexpected call %d of %d writes", calls, n)
		return batch()
	})
	out, err := connect(t, addr).WriteMany(t.Context(), deletes(4))
	if err != nil {
		t.Fatal(err)
	}
	if out[0].Err != nil || !errors.Is(out[1].Err, ErrUnknownOutcome) || out[2].Err != nil || out[3].Err != nil {
		t.Fatalf("%+v", out)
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
	out, err := connect(t, addr).WriteMany(t.Context(), deletes(3))
	if err != nil {
		t.Fatal(err)
	}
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
	if err := c.CreateIndex(t.Context(), "k", IndexDef{Name: "i"}); err != nil {
		t.Error(err)
	}
	if _, err := c.Put(t.Context(), "late", Tuple{1}, nil); err != nil {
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
		_, err := c.Txn(t.Context(), Txn{Ops: []WriteOp{Delete{Keyspace: "k"}, Delete{Keyspace: other}}})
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
	if _, err := c.RemoveNodes(t.Context(), 1); !errors.Is(err, ErrUnknownOutcome) || calls.Load() != 1 {
		t.Fatal(err, calls.Load())
	}
	if _, err := c.Nodes(t.Context()); err != nil || calls.Load() != 3 {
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
	out, err := c.WriteMany(t.Context(), []WriteOp{
		Put{Keyspace: "k", PK: Tuple{1}, Value: big}, Put{Keyspace: "k", PK: Tuple{2}, Value: big}})
	if err != nil || !errors.Is(out[0].Err, ErrUnknownOutcome) || !errors.Is(out[1].Err, ErrDeadlineExceeded) {
		t.Fatal(out, err)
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
	if _, err := c.Put(t.Context(), "k", Tuple{1}, nil); !errors.Is(err, ErrUnknownOutcome) {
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
		if req.GetWriteMany() != nil {
			return &pb.Response{Result: &pb.Response_WriteMany{WriteMany: &pb.WriteManyResponse{Results: []*pb.Response{r}}}}
		}
		return r
	})
	c, op := connect(t, addr), Delete{Keyspace: "k"}
	for _, want := range []error{ErrUnknownOutcome, ErrLimitExceeded} {
		if _, err := c.Write(t.Context(), op); !errors.Is(err, want) {
			t.Error(err)
		}
	}
	for _, want := range []error{ErrLimitExceeded, ErrUnknownOutcome} {
		if out, err := c.WriteMany(t.Context(), []WriteOp{op}); err != nil || !errors.Is(out[0].Err, want) {
			t.Error(out, err)
		}
	}
}

// Closing the client ends a read under way with ErrClosed.
func TestCloseEndsReads(t *testing.T) {
	asked := make(chan struct{}, 1)
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response { asked <- struct{}{}; return nil })
	c := connect(t, addr)
	go func() { <-asked; c.Close() }()
	if _, err := c.Get(t.Context(), "k", Tuple{1}); !errors.Is(err, ErrClosed) {
		t.Error(err)
	}
}

// A batch of large values is split so that no request exceeds a frame.
// spec: R-API-8, R-WIRE-1
func TestLargeBatchIsSplit(t *testing.T) {
	seen := 0
	addr, _ := fakeServer(t, func(req *pb.Request) *pb.Response {
		var results []*pb.Response
		for range req.GetWriteMany().GetOps() {
			seen++
			results = append(results, wrote(uint64(seen)))
		}
		return batch(results...)
	})
	ops := make([]WriteOp, 20)
	for i := range ops {
		ops[i] = Put{Keyspace: "k", PK: Tuple{i}, Value: make([]byte, 1<<20)}
	}
	out, err := connect(t, addr).WriteMany(t.Context(), ops)
	if err != nil {
		t.Fatal(err)
	}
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
	v, err := connect(t, addr).Put(t.Context(), "k", Tuple{1}, nil)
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
		_, err := c.Put(ctx, "k", Tuple{1}, nil)
		return err
	}
	get := func(ctx context.Context, c *Client) error {
		_, err := c.Get(ctx, "k", Tuple{1})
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
	if _, err := c.Subscribe(t.Context(), SubscribeRequest{Keyspaces: []string{"k"}, From: FromNow()}); !errors.Is(err, ErrClosed) {
		t.Error(err)
	}
}

// A timeout too long to add to is as good as none.
func TestEndlessTimeout(t *testing.T) {
	addr, conns := fakeServer(t, func(*pb.Request) *pb.Response {
		time.Sleep(20 * time.Millisecond)
		return wrote(1)
	})
	if _, err := connect(t, addr).WithTimeout(math.MaxInt64).Put(t.Context(), "k", Tuple{1}, nil); err != nil {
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
	if _, err := c.Get(ctx, "k", Tuple{1}); !errors.Is(err, context.DeadlineExceeded) {
		t.Error(err)
	}
	// Nor can it be asked where another keyspace is.
	ctx, cancel = context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if _, err := c.Get(ctx, "new", Tuple{1}); !errors.Is(err, context.DeadlineExceeded) {
		t.Error(err)
	}
	// A write that was never sent is known not to have run.
	// spec: R-API-5
	_, err := c.WithTimeout(100*time.Millisecond).Put(t.Context(), "k", Tuple{1}, nil)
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
		for range req.GetWriteMany().GetOps() {
			results = append(results, wrote(1))
		}
		return batch(results...)
	})
	c := connect(t, addr)
	huge := Put{Keyspace: "k", PK: Tuple{1}, Value: make([]byte, defaultRequestBytes)}
	out, err := c.WriteMany(t.Context(), []WriteOp{Delete{Keyspace: "k"}, huge, Delete{Keyspace: "k"}})
	if err != nil {
		t.Fatal(err)
	}
	if out[0].Err != nil || !errors.Is(out[1].Err, ErrLimitExceeded) || out[2].Err != nil {
		t.Fatal(out[0].Err, out[1].Err, out[2].Err)
	}
	if _, err := c.Txn(t.Context(), Txn{Ops: []WriteOp{huge}}); !errors.Is(err, ErrLimitExceeded) {
		t.Fatal(err)
	}
}

// A node that does not lead the range may take less than its leader: a large
// request goes on to the leader, once there is one, and only the leader
// refuses it.
// spec: R-DATA-8, R-WIRE-1
func TestOnlyTheLeaderRefusesALargeRequest(t *testing.T) {
	leader, _ := fakeNode(t, func(*pb.Request) *pb.Response { return wrote(1) },
		func(top *pb.TopologyResponse) bool { top.MaxRequestBytes = 12 << 20; return true })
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
		_, err := c.Write(t.Context(), Put{Keyspace: "k", PK: Tuple{1}, Value: make([]byte, size)})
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
		func(*pb.TopologyResponse) bool { return !silent.Load() })
	c := connect(t, addr)
	put := func(ctx context.Context, size int) error {
		_, err := c.Write(ctx, Put{Keyspace: "k", PK: Tuple{1}, Value: make([]byte, size)})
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
	out, err := connect(t, addr).WriteMany(ctx, deletes(3))
	if err != nil {
		t.Fatal(err)
	}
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
		c.Get(ctx, "k", Tuple{1})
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
		if v, err := c.Put(t.Context(), "k", Tuple{1}, nil); err != nil || v != 4 {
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
			if _, err := c.Put(t.Context(), "k", Tuple{1}, nil); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
}

// A subscription whose servers stay busy says so once the client's timeout
// is past, rather than waiting on them for ever.
// spec: R-LAT-2, R-CDC-1
func TestSubscriptionGivesUpOnBusyServers(t *testing.T) {
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response { return refused(pb.ErrorCode_OVERLOADED) })
	c := connect(t, addr).WithTimeout(200 * time.Millisecond)
	sub, err := c.Subscribe(t.Context(), SubscribeRequest{Keyspaces: []string{"k"}, From: FromBeginning()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sub.Next(t.Context()); !errors.Is(err, ErrOverloaded) {
		t.Fatal(err)
	}
}

// A subscription cursor names its keyspaces and their positions; one for
// others, or a damaged one, is refused, never misread. The bytes are those
// of the Rust client's test, so a cursor of either resumes in the other.
// spec: R-CDC-4
func TestSubscriptionCursorIsChecked(t *testing.T) {
	names := []string{"a", "b"}
	good := []byte{1, 0, 2, 0, 1, 'a', 0, 0, 1, 'b', 2, 0, 0, 0, 0, 0, 0, 0, 7}
	froms, err := decodeSubscription(good, names)
	if err != nil || !reflect.DeepEqual(froms, []From{FromBeginning(), FromTimestamp(7)}) {
		t.Fatal(froms, err)
	}
	s := &Subscription{feeds: []*feed{{keyspace: "a", from: froms[0]}, {keyspace: "b", from: froms[1]}}}
	if got := s.cursorWith(nil, From{}); !bytes.Equal(got, good) {
		t.Fatal(got)
	}
	moved := s.cursorWith(s.feeds[0], FromCursor([]byte("xyz")))
	froms, err = decodeSubscription(moved, names)
	if err != nil || !reflect.DeepEqual(froms, []From{FromCursor([]byte("xyz")), FromTimestamp(7)}) {
		t.Fatal(froms, err)
	}
	bad := func(c []byte, names ...string) {
		t.Helper()
		if _, err := decodeSubscription(c, names); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%v: %v", c, err)
		}
	}
	bad(good, "a", "c")
	bad(good, "a")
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
		UUID{1, 2}, time.UnixMicro(-3).UTC()}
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
	check(c.Write(ctx, nil))
	check(c.Write(ctx, Put{Keyspace: "k", PK: Tuple{1}, TTL: -1}))
	check(c.PutWithTTL(ctx, "k", Tuple{1}, nil, 0))
	check(c.SetTTL(ctx, "k", Tuple{1}, 0))
	check(c.Txn(ctx, Txn{}))
	check(c.Txn(ctx, Txn{Conditions: []TxnCondition{{Keyspace: "k", PK: Tuple{1}}}}))
	check(c.Txn(ctx, Txn{Conditions: []TxnCondition{{Keyspace: "k", Cond: Exists()}}}))
	check(c.Subscribe(ctx, SubscribeRequest{Keyspaces: []string{"k"}}))
	check(c.Subscribe(ctx, SubscribeRequest{Keyspaces: []string{"k", "k"}, From: FromNow()}))
}
