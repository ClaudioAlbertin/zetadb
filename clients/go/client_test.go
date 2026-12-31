package zeta

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"net"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	pb "github.com/ClaudioAlbertin/zetadb/clients/go/internal/zetapb"
)

// fakeServer is a server that answers topology and session requests, and
// every other one with what answer returns; nil: no answer. Of its two
// groups, 1 holds the keyspace "far", and 0 the others. It is busy the first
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

// dies, as a fake server's answer, closes the connection and takes no other.
var dies = &pb.Response{}

// registered is the answer to a session's registration.
func registered() *pb.Response {
	return &pb.Response{Result: &pb.Response_Ok{Ok: &pb.Empty{}}}
}

// fakeNodeSeeing is fakeNode, but answer is given the requests that register
// a session too.
func fakeNodeSeeing(t *testing.T, answer func(*pb.Request) *pb.Response, edit func(*pb.TopologyResponse) bool) (addr string, conns func() int) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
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
						top := &pb.TopologyResponse{Groups: 2, Leaders: []string{addr, addr}, Leads: []bool{true, true}}
						resp = &pb.Response{Result: &pb.Response_Topology{Topology: top}}
						for _, k := range op.Topology.Keyspaces {
							p := &pb.Placement{Keyspace: k, Group: new(uint32(0))}
							if k == "far" {
								p.Group = new(uint32(1))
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
					if resp == dies {
						l.Close()
						return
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
	require.NoError(t, err)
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
		assert.Failf(t, "unexpected request", "call %d of %d writes", calls, n)
		return batch()
	})
	out := connect(t, addr).Batch(t.Context(), batchOf(deletes(4))...)
	require.NoError(t, out[0].Err)
	require.ErrorIs(t, out[1].Err, ErrUnknownOutcome)
	require.NoError(t, out[2].Err)
	require.NoError(t, out[3].Err)
}

// A keyspace no node knew yet is looked up again once a session is refused:
// its writes went to the meta group, which holds the session, and ran where
// the keyspace is, which does not.
// spec: R-API-6, R-API-8, R-PART-6
func TestRefusedSessionLooksTheGroupUpAgain(t *testing.T) {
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
					p.Group = nil
				}
			}
			return true
		})
		c := connect(t, addr)
		if batched {
			for _, r := range c.Batch(t.Context(), batchOf([]WriteOp{DeleteOp("far", Key(1)), DeleteOp("far", Key(2))})...) {
				require.NoError(t, r.Err)
			}
		} else {
			_, err := c.Delete(t.Context(), "far", Key(1))
			require.NoError(t, err)
		}
		assert.EqualValues(t, 2, lookups.Load(), "lookups, batched: %v", batched)
		assert.EqualValues(t, 2, writes.Load(), "writes, batched: %v", batched)
		// The refused session is forgotten.
		c.shared.mu.Lock()
		assert.Len(t, c.shared.sessions, 1, "batched: %v", batched)
		assert.NotNil(t, c.shared.sessions["far"], "batched: %v", batched)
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
				p.Group = nil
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
		assert.ErrorIs(t, err, ErrDeadlineExceeded, "batched: %v", batched)
		assert.NotErrorIs(t, err, ErrUnknownOutcome, "batched: %v", batched)
		// After 0, 5, 15, 35, 75, 155 ms, and perhaps at the deadline.
		n := writes.Load()
		assert.GreaterOrEqual(t, n, int32(2), "batched: %v", batched)
		assert.LessOrEqual(t, n, int32(7), "batched: %v", batched)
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
	require.NoError(t, out[0].Err)
	require.ErrorIs(t, out[1].Err, ErrOverloaded)
	require.ErrorIs(t, out[2].Err, ErrUnknownOutcome)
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
	assert.NoError(t, c.CreateKeyspace(t.Context(), "k"))
	assert.NoError(t, c.CreateIndex(t.Context(), "k", Index("i")))
	_, err := c.Put(t.Context(), "late", Key(1), nil)
	assert.NoError(t, err)
}

// A transaction that may have run is sent again with the same number of its
// first keyspace's session, also one across groups.
// spec: R-API-5, R-API-6, R-PART-5
func TestTransactionAcrossGroupsIsSentAgainInItsSession(t *testing.T) {
	var mu sync.Mutex
	var keyspaces []string
	var origins []numbered
	addr, _ := fakeNodeSeeing(t, func(req *pb.Request) *pb.Response {
		mu.Lock()
		defer mu.Unlock()
		if r := req.GetRegisterSession(); r != nil {
			keyspaces = append(keyspaces, r.Keyspace)
			return registered()
		}
		origins = append(origins, originOf(req))
		if len(origins) <= 2 {
			return refused(pb.ErrorCode_UNAVAILABLE)
		}
		return &pb.Response{Result: &pb.Response_Txn{Txn: &pb.TxnResponse{Committed: true}}}
	}, asIs)
	c := connect(t, addr)
	_, err := c.Txn(t.Context(), DeleteOp("far", Key(1)), DeleteOp("k", Key(1)))
	require.NoError(t, err)
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{"far"}, keyspaces)
	require.Len(t, origins, 3)
	require.Equal(t, origins[0], origins[1])
	require.Equal(t, origins[0], origins[2])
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
	_, err := c.Admin().RemoveNodes(t.Context(), 1)
	require.ErrorIs(t, err, ErrUnknownOutcome)
	require.EqualValues(t, 1, calls.Load())
	_, err = c.Admin().Nodes(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 3, calls.Load())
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
	require.ErrorIs(t, out[0].Err, ErrUnknownOutcome)
	require.ErrorIs(t, out[1].Err, ErrDeadlineExceeded)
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
	_, err := c.Put(t.Context(), "k", Key(1), nil)
	assert.ErrorIs(t, err, ErrUnknownOutcome)
	assert.LessOrEqual(t, time.Since(start), 900*time.Millisecond)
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
		_, err := c.write(t.Context(), op)
		assert.ErrorIs(t, err, want)
	}
	for _, want := range []error{ErrLimitExceeded, ErrUnknownOutcome} {
		assert.ErrorIs(t, c.Batch(t.Context(), op)[0].Err, want)
	}
}

// Closing the client ends a read under way with ErrClosed.
func TestCloseEndsReads(t *testing.T) {
	asked := make(chan struct{}, 1)
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response { asked <- struct{}{}; return nil })
	c := connect(t, addr)
	go func() { <-asked; c.Close() }()
	_, err := c.Get(t.Context(), "k", Key(1))
	assert.ErrorIs(t, err, ErrClosed)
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
		require.NoError(t, r.Err, "write %d", i)
		require.Equal(t, uint64(i+1), r.Version, "write %d", i)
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
	require.NoError(t, err)
	require.EqualValues(t, 9, v)
	require.False(t, proto.Equal(origins[0], origins[1]), "%v", origins)
	require.True(t, proto.Equal(origins[1], origins[2]), "%v", origins)
	require.True(t, proto.Equal(origins[2], origins[3]), "%v", origins)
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
	assert.ErrorIs(t, put(t.Context(), c), ErrOverloaded)
	answer.Store(nil)

	short, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	err := put(short, c)
	assert.ErrorIs(t, err, ErrUnknownOutcome)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	err = get(short, c)
	assert.ErrorIs(t, err, ErrDeadlineExceeded)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	canceled, cancel := context.WithCancel(t.Context())
	time.AfterFunc(50*time.Millisecond, cancel)
	err = put(canceled, c)
	assert.ErrorIs(t, err, ErrUnknownOutcome)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Same(t, context.Canceled, get(canceled, c))
	// Giving up early says nothing about the connection; an answer that is
	// late by the client's own timeout does.
	assert.Equal(t, 1, conns(), "connections")
	assert.ErrorIs(t, put(t.Context(), c.WithTimeout(50*time.Millisecond)), ErrUnknownOutcome)
	answer.Store(wrote(1))
	assert.NoError(t, put(t.Context(), c))
	assert.Equal(t, 2, conns(), "connections")
	c.Close()
	start := time.Now()
	assert.ErrorIs(t, put(t.Context(), c), ErrClosed)
	assert.LessOrEqual(t, time.Since(start), time.Second)
	for _, err := range c.Subscribe(t.Context(), []string{"k"}, FromNow()).Events(t.Context()) {
		assert.ErrorIs(t, err, ErrClosed)
	}
}

// A timeout too long to add to is as good as none.
func TestEndlessTimeout(t *testing.T) {
	addr, conns := fakeServer(t, func(*pb.Request) *pb.Response {
		time.Sleep(20 * time.Millisecond)
		return wrote(1)
	})
	_, err := connect(t, addr).WithTimeout(math.MaxInt64).Put(t.Context(), "k", Key(1), nil)
	require.NoError(t, err)
	assert.Equal(t, 1, conns(), "connections")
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
	_, err := c.Get(ctx, "k", Key(1))
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	// Nor can it be asked where another keyspace is.
	ctx, cancel = context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, err = c.Get(ctx, "new", Key(1))
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	// A write that was never sent is known not to have run.
	// spec: R-API-5
	_, err = c.WithTimeout(100*time.Millisecond).Put(t.Context(), "k", Key(1), nil)
	assert.True(t, errors.Is(err, ErrUnavailable) || errors.Is(err, ErrDeadlineExceeded), "%v", err)
}

// lateContext is one whose timer has not fired though its deadline passed, as
// on a busy machine.
type lateContext struct {
	context.Context
	deadline time.Time
}

func (c lateContext) Deadline() (time.Time, bool) { return c.deadline, true }

// A call that ends for its context's deadline says so, though the context has
// not ended yet: its timer is late, or the server or the client gives up a
// little before the deadline. One that ends for a timeout of the client's own
// does not.
// spec: R-API-5
func TestEndedByTheContextsDeadline(t *testing.T) {
	var code atomic.Int32
	addr, _ := fakeServer(t, func(req *pb.Request) *pb.Response {
		no := refused(pb.ErrorCode(code.Load()))
		if req.GetBatch() != nil {
			return batch(no)
		}
		return no
	})
	c := connect(t, addr)
	calls := map[string]func(ctx context.Context, c *Client) error{
		"get": func(ctx context.Context, c *Client) error {
			_, err := c.Get(ctx, "k", Key(1))
			return err
		},
		"put": func(ctx context.Context, c *Client) error {
			_, err := c.Put(ctx, "k", Key(1), nil)
			return err
		},
		"batch": func(ctx context.Context, c *Client) error {
			return c.Batch(ctx, DeleteOp("k", Key(1)))[0].Err
		},
	}
	for name, call := range calls {
		// No request is sent after the deadline.
		late := lateContext{t.Context(), time.Now().Add(-time.Millisecond)}
		err := call(late, c)
		assert.ErrorIs(t, err, ErrDeadlineExceeded, name)
		assert.ErrorIs(t, err, context.DeadlineExceeded, name)
		for answer, in := range map[pb.ErrorCode]time.Duration{
			pb.ErrorCode_DEADLINE_EXCEEDED: time.Minute, // Refused early.
			pb.ErrorCode_NOT_LEADER:        100 * time.Millisecond,
			pb.ErrorCode_UNAVAILABLE:       100 * time.Millisecond,
		} {
			code.Store(int32(answer))
			err = call(lateContext{t.Context(), time.Now().Add(in)}, c)
			assert.ErrorIs(t, err, context.DeadlineExceeded, "%s, %v", name, answer)
			later := lateContext{t.Context(), time.Now().Add(time.Hour)}
			err = call(later, c.WithTimeout(100*time.Millisecond))
			assert.NotErrorIs(t, err, context.DeadlineExceeded, "%s, %v", name, answer)
		}
	}
}

// A write that may have run, and whose node then stays away until the
// context's deadline, notes that deadline.
// spec: R-API-5
func TestTheNodeDiesUntilTheContextEnds(t *testing.T) {
	put := func(ctx context.Context, c *Client) error {
		_, err := c.Put(ctx, "k", Key(1), nil)
		return err
	}
	for name, test := range map[string]struct {
		answer func(n int32, req *pb.Request) *pb.Response // The nth request's.
		call   func(ctx context.Context, c *Client) error
		want   error
	}{
		"put": {func(_ int32, req *pb.Request) *pb.Response {
			if req.GetRegisterSession() != nil {
				return registered()
			}
			return dies
		}, put, ErrUnknownOutcome},
		// The write itself was never sent.
		"registration": {func(int32, *pb.Request) *pb.Response { return dies }, put, ErrDeadlineExceeded},
		"batch": {func(n int32, req *pb.Request) *pb.Response {
			switch {
			case req.GetRegisterSession() != nil:
				return registered()
			case n == 2:
				return batch(refused(pb.ErrorCode_UNAVAILABLE))
			}
			return dies
		}, func(ctx context.Context, c *Client) error {
			return c.Batch(ctx, DeleteOp("k", Key(1)))[0].Err
		}, ErrUnknownOutcome},
		// The server gives up a little before the deadline.
		"transaction": {func(_ int32, req *pb.Request) *pb.Response {
			if req.GetRegisterSession() != nil {
				return registered()
			}
			time.Sleep(time.Duration(max(req.TimeoutMs, 12)-12) * time.Millisecond)
			return refused(pb.ErrorCode_UNAVAILABLE)
		}, func(ctx context.Context, c *Client) error {
			_, err := c.Txn(ctx, DeleteOp("k", Key(1)), DeleteOp("far", Key(1)))
			return err
		}, ErrUnknownOutcome},
	} {
		var n atomic.Int32
		addr, _ := fakeNodeSeeing(t, func(req *pb.Request) *pb.Response {
			return test.answer(n.Add(1), req)
		}, func(*pb.TopologyResponse) bool { return true })
		c := connect(t, addr)
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		err := test.call(ctx, c)
		cancel()
		assert.ErrorIs(t, err, test.want, name)
		assert.ErrorIs(t, err, context.DeadlineExceeded, name)
	}
}

// A closed client says so, not that the context's deadline passed.
func TestClosedBeforeTheContextsDeadline(t *testing.T) {
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response { return refused(pb.ErrorCode_NOT_FOUND) })
	c := connect(t, addr)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	_, err := c.Get(ctx, "k", Key(1))
	require.ErrorIs(t, err, ErrNotFound)
	c.Close()
	_, err = c.Get(ctx, "k", Key(1))
	assert.ErrorIs(t, err, ErrClosed)
	assert.NotErrorIs(t, err, context.DeadlineExceeded)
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
	require.NoError(t, out[0].Err)
	require.ErrorIs(t, out[1].Err, ErrLimitExceeded)
	require.NoError(t, out[2].Err)
	_, err := c.Txn(t.Context(), huge)
	require.ErrorIs(t, err, ErrLimitExceeded)
}

// A node that does not lead the group may take less than its leader: a large
// request goes on to the leader, once there is one, and only the leader
// refuses it.
// spec: R-DATA-8, R-WIRE-1
func TestOnlyTheLeaderRefusesALargeRequest(t *testing.T) {
	leader, _ := fakeNode(t, func(*pb.Request) *pb.Response { return wrote(1) },
		func(top *pb.TopologyResponse) bool { top.MaxRequestBytes = 12 << 20; return true },
	)
	asked := 0
	follower, _ := fakeNode(t, func(req *pb.Request) *pb.Response {
		assert.Fail(t, "sent to the follower")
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
	require.NoError(t, put(11<<20))
	require.ErrorIs(t, put(13<<20), ErrLimitExceeded)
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
	require.NoError(t, put(t.Context(), 1))
	silent.Store(true)
	patient, stop := context.WithTimeout(t.Context(), time.Minute)
	done := make(chan error)
	go func() { done <- put(patient, 11<<20) }()
	time.Sleep(100 * time.Millisecond)
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := put(ctx, 11<<20)
	assert.NotErrorIs(t, err, ErrUnknownOutcome)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.LessOrEqual(t, time.Since(start), 5*time.Second, "held up")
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
	require.NoError(t, out[0].Err)
	require.ErrorIs(t, out[1].Err, ErrUnknownOutcome)
	require.ErrorIs(t, out[1].Err, context.Canceled)
	require.ErrorIs(t, out[2].Err, context.Canceled)
}

// A node that takes long to answer is waited for, as it still says that it is
// there. Once it falls silent, as if its machine were gone, a call goes to
// another node soon after a second, long before its deadline.
// spec: R-HA-3, R-API-5
func TestANodeThatFallsSilentIsLeftAtOnce(t *testing.T) {
	var silent atomic.Bool
	slow, _ := fakeNode(t, func(*pb.Request) *pb.Response { return nil },
		func(*pb.TopologyResponse) bool { return !silent.Load() },
	)
	other, _ := fakeServer(t, func(*pb.Request) *pb.Response {
		return &pb.Response{Result: &pb.Response_Get{Get: &pb.GetResponse{}}}
	})
	c := connect(t, slow, other)
	// The first seed says that it leads.
	get := func(timeout time.Duration) (error, time.Duration) {
		start := time.Now()
		_, err := c.WithTimeout(timeout).Get(t.Context(), "k", Key(1))
		return err, time.Since(start)
	}
	err, took := get(3 * time.Second)
	require.NotErrorIs(t, err, ErrNotFound)
	require.GreaterOrEqual(t, took, 3*time.Second, "given up")

	c.shared.setLeader(0, slow)
	time.AfterFunc(700*time.Millisecond, func() { silent.Store(true) })
	err, took = get(20 * time.Second)
	require.ErrorIs(t, err, ErrNotFound)
	require.GreaterOrEqual(t, took, time.Second)
	// It may be asked once more, over a new connection.
	require.Less(t, took, 5*time.Second)
}

// A sign of life that has to wait behind a large write gets the time that takes
// over a slow link, and one behind a write that is stuck does not wait forever.
// spec: R-HA-3
func TestALargeWriteGivesTheNodeLonger(t *testing.T) {
	start := time.Now()
	asked := func(unheard int) *conn {
		return &conn{
			silentSince: start,
			asked:       start.Add(maxSilence / 2),
			unheard:     unheard,
		}
	}
	end := func(c *conn) int {
		c.askedOutLocked()
		return int(c.nextLocked().Sub(start).Seconds())
	}
	require.Equal(t, 1, end(asked(200)))
	require.Equal(t, 4, end(asked(3*slowest+slowest/2)))
	require.Equal(t, 4, end(asked(1<<30)), "what cannot be buffered counts")

	c := asked(1 << 30)
	require.Equal(t, start.Add(maxSilence*3/2), c.nextLocked())
	c.wrote = start.Add(maxSilence * 5)
	require.Equal(t, start.Add(maxSilence*6), c.nextLocked())
	c.pending = map[uint64]chan *pb.Response{}
	c.heardLocked()
	require.True(t, c.silentSince.IsZero())
	require.Zero(t, c.unheard)
}

// A client whose calls all end sooner than a second still gives up on a
// node that has stopped answering.
func TestSilentConnectionIsReplaced(t *testing.T) {
	asked := 0
	addr, conns := fakeNode(t, func(*pb.Request) *pb.Response { return nil },
		func(*pb.TopologyResponse) bool { asked++; return asked == 1 },
	)
	c := connect(t, addr)
	for range 8 {
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		c.Get(ctx, "k", Key(1))
		cancel()
	}
	assert.GreaterOrEqual(t, conns(), 2, "still on the silent connection")
}

// A redirect is followed to the node it names, and remembered.
// spec: R-API-5, R-WIRE-2
func TestRedirectIsFollowed(t *testing.T) {
	leader, _ := fakeServer(t, func(*pb.Request) *pb.Response { return wrote(4) })
	asked := 0
	seed, _ := fakeServer(t, func(req *pb.Request) *pb.Response {
		asked++
		assert.True(t, req.NoForward, "asked to forward")
		r := refused(pb.ErrorCode_NOT_LEADER)
		r.GetError().Message = leader
		return r
	})
	c := connect(t, seed)
	for range 3 {
		v, err := c.Put(t.Context(), "k", Key(1), nil)
		require.NoError(t, err)
		require.EqualValues(t, 4, v)
	}
	assert.Equal(t, 1, asked, "times the seed was asked")
}

// A new number is never 1024 or more past one that may still be sent again.
// spec: R-API-6
func TestSessionWindow(t *testing.T) {
	s := &shared{sessions: map[string]*session{"k": {keyspace: "k"}}}
	var held []seqHeld
	for range sessionWindow {
		h, ok := s.tryTakeSeq("k")
		require.True(t, ok, "no number free")
		held = append(held, h)
	}
	full := func(when string) {
		_, ok := s.tryTakeSeq("k")
		require.False(t, ok, "a number past the window %s", when)
	}
	full("at first")
	for _, h := range held[1:] {
		s.release(h)
	}
	full("while the oldest is out")
	s.release(held[0])
	h, ok := s.tryTakeSeq("k")
	require.True(t, ok)
	require.EqualValues(t, sessionWindow, h.seq)
}

// More writes at once than the window holds wait for each other.
// spec: R-API-6
func TestWritesWaitForTheWindow(t *testing.T) {
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response { return wrote(1) })
	c := connect(t, addr)
	var wg sync.WaitGroup
	for range 5000 {
		wg.Go(func() {
			_, err := c.Put(t.Context(), "k", Key(1), nil)
			assert.NoError(t, err)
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
		if w, is := ev.(*Watermark); err == nil && assert.True(t, is, "%+v", ev) {
			assert.EqualValues(t, 5, w.TS)
		}
		got = append(got, err)
	}
	require.Len(t, got, 2)
	require.NoError(t, got[0])
	require.ErrorIs(t, got[1], ErrCursorExpired)
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	before := calls.Load()
	for _, err := range sub.Events(ctx) {
		assert.ErrorIs(t, err, context.DeadlineExceeded)
	}
	assert.LessOrEqual(t, calls.Load()-before, int32(20), "times busy servers were asked")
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
		assert.WithinDuration(t, time.Now().Add(d.want), d.c.deadline(d.ctx), time.Second)
	}
}

// A scan goes on through short and empty pages to its limit or its end, and a
// page is full unless it is the last.
// spec: R-DATA-6
func TestScansCrossShortPages(t *testing.T) {
	// Of ten records, one answer holds none, and the others at most two.
	addr, _ := fakeServer(t, func(req *pb.Request) *pb.Response {
		if req.GetNodes() != nil {
			return &pb.Response{Result: &pb.Response_Nodes{Nodes: &pb.NodesResponse{}}}
		}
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
			require.NoError(t, err)
			require.True(t, item.Key.Equal(Key(n)), "%v, not %d", item.Key, n)
			n++
		}
		assert.Equal(t, want, n, "records with limit %d", limit)
		n = 0
		for cursor := ScanCursor(nil); ; {
			page, err := c.ScanPage(t.Context(), "k", KeyPrefix(), cursor, Limit(limit))
			require.NoError(t, err)
			require.EqualValues(t, 9, page.TS)
			if page.Cursor != nil {
				require.Len(t, page.Items, limit)
			}
			n += len(page.Items)
			if cursor = page.Cursor; cursor == nil {
				break
			}
		}
		assert.Equal(t, 10, n, "records in pages of %d", limit)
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
		assert.True(t, p[0].Equal(p[1]), "%v is not %v", p[0], p[1])
	}
	differ := [][2]Tuple{
		{Key(1), Key(uint(1))}, {Key("x"), Key([]byte("x"))}, {Key([]byte("x")), Key("x")}, {Key(1), Key(1, 2)},
		{Key(0.0), Key(math.Copysign(0, -1))}, {Key(now), Key(now.UnixMicro())}, {Key(nil), Key(false)},
		{Key(int8(1)), Key(int8(1))}, {Key([]int{1}), Key([]int{1})}, // No keys at all.
	}
	for _, p := range differ {
		assert.False(t, p[0].Equal(p[1]), "%v is %v", p[0], p[1])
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
	require.NoError(t, err)
	require.Equal(t, []From{FromBeginning(), FromTimestamp(7)}, froms)
	s := &Subscription{start: start, end: end, feeds: []*feed{{keyspace: "a", from: froms[0]}, {keyspace: "b", from: froms[1]}}}
	require.EqualValues(t, good, s.cursorWith(nil, From{}))
	moved := s.cursorWith(s.feeds[0], FromCursor([]byte("xyz")))
	froms, err = decodeSubscription(moved, names, start, end)
	require.NoError(t, err)
	require.Equal(t, []From{FromCursor([]byte("xyz")), FromTimestamp(7)}, froms)
	bad := func(c []byte, names ...string) {
		t.Helper()
		_, err := decodeSubscription(c, names, start, end)
		assert.ErrorIs(t, err, ErrInvalidArgument, "%v", c)
	}
	bad(good, "a", "c")
	bad(good, "a")
	_, err = decodeSubscription(good, names, end, end)
	assert.ErrorIs(t, err, ErrInvalidArgument, "other keys")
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
	require.NoError(t, e.err)
	out, err := tupleFromPB(p)
	require.NoError(t, err)
	require.Equal(t, in, out)
	p = e.tuple(Tuple{1, int32(2), uint(3), uint32(4)})
	out, err = tupleFromPB(p)
	require.NoError(t, err)
	require.Equal(t, Tuple{int64(1), int64(2), uint64(3), uint64(4)}, out)
	for _, c := range []any{int8(1), float32(1), "\xff", time.Unix(1<<60, 0), Tuple{1}} {
		var e encoder
		e.tuple(Tuple{c})
		assert.ErrorIs(t, e.err, ErrInvalidArgument, "%T", c)
	}
}

// What a request cannot mean is refused before it is sent.
func TestBadRequestsAreRefused(t *testing.T) {
	addr, _ := fakeServer(t, func(r *pb.Request) *pb.Response { assert.Fail(t, "sent", "%v", r); return nil })
	c, ctx := connect(t, addr), t.Context()
	check := func(_ any, err error) {
		t.Helper()
		assert.ErrorIs(t, err, ErrInvalidArgument)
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
	check(c.ScanPage(ctx, "k", KeyPrefix(), nil, Where(IndexPrefix(""))))
	check(c.ScanPage(ctx, "k", KeyPrefix(), nil, Where(nil)))
	check(c.ScanPage(ctx, "k", KeyPrefix(), nil, WhereAny()))
	check(c.ScanPage(ctx, "k", KeyPrefix(), nil, WhereNot(KeyPrefix(int8(1)))))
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
	require.NoError(t, out[0].Err)
	require.ErrorIs(t, out[1].Err, ErrInvalidArgument)
	require.ErrorIs(t, out[2].Err, ErrInvalidArgument)
	require.EqualValues(t, 2, out[3].Version)
}

// A client that is told no zone or region takes those in its environment.
// spec: R-CONS-3
func TestTheZoneComesFromTheEnvironment(t *testing.T) {
	t.Setenv("ZETA_ZONE", "test-zone")
	t.Setenv("ZETA_REGION", "test-region")
	addr, _ := fakeNode(t, func(*pb.Request) *pb.Response { return nil },
		func(*pb.TopologyResponse) bool { return true })
	c, err := Connect(t.Context(), addr)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	assert.Equal(t, "test-zone", c.zone)
	assert.Equal(t, "b", c.WithZone("b").zone)
	assert.Empty(t, c.WithZone("").zone)
	assert.Equal(t, "test-region", c.region)
	assert.Equal(t, "r", c.WithRegion("r").region)
	assert.Empty(t, c.WithRegion("").region)
}

// Reads that need not be strong go to every live node, not only to the seeds,
// and with a zone to those in it; but to one holding the group before any
// other. All follow the cluster.
// spec: R-CONS-3, R-WIRE-2
func TestRelaxedReadsFollowTheLiveNodes(t *testing.T) {
	var mu sync.Mutex
	var list []*pb.Node
	var holders [2][]uint64
	leader := ""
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
			if leader != "" {
				top.Leaders = []string{leader, leader}
			}
			return true
		})
		mu.Lock()
		list = append(list, &pb.Node{Slot: uint64(i + 1), Addr: addr, Zone: zone, Live: true})
		mu.Unlock()
	}
	c, err := Connect(t.Context(), list[0].Addr)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	c = c.WithReadMode(ReadSession()).WithZone("").WithRegion("")
	// The nodes that 30 reads of a keyspace reach, once the list has come.
	reachedFor := func(c *Client, ks string, want [3]int) {
		t.Helper()
		get := func(c *Client) {
			_, err := c.Get(t.Context(), ks, Key(1))
			assert.ErrorIs(t, err, ErrNotFound)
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
		assert.Equal(t, want, gets, "reads that reached each node")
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
	reachedFor(c, "far", [3]int{0, 30, 0}) // Another group.
	// Scans and change feeds too. What they answer does not matter.
	for range 5 {
		c.scan(t.Context(), &pb.ScanRequest{Keyspace: "far", Limit: 10})
		c.page(t.Context(), &pb.ChangesRequest{Keyspace: "far", Limit: 10})
	}
	mu.Lock()
	assert.Equal(t, [3]int{0, 40, 0}, gets, "scans and feeds that reached each node")
	mu.Unlock()
	change(func() { holders = [2][]uint64{} })
	reached(c, [3]int{15, 0, 15}) // A node that cannot tell.
	change(func() { holders = [2][]uint64{{1}, {2}} })
	reached(near, [3]int{30, 0, 0}) // Holding it before near.
	change(func() { list[0].Live = false })
	reached(near, [3]int{0, 15, 15}) // No holder: any near one.

	// Zone a of region x, zone b there, and zone b of region y.
	change(func() {
		for i, region := range []string{"x", "x", "y"} {
			list[i].Live, list[i].Region = true, region
		}
		holders = [2][]uint64{{1, 2, 3}, {}}
		leader = list[0].Addr
	})
	x, y := c.WithRegion("x"), c.WithRegion("y")
	reached(x.WithZone("b"), [3]int{0, 30, 0})  // In the zone.
	reached(x.WithZone("c"), [3]int{15, 15, 0}) // The region.
	reached(y, [3]int{0, 0, 30})
	reached(y.WithZone("a"), [3]int{0, 0, 30}) // Another a.
	// In none of them: where the leader is.
	z := c.WithRegion("z").WithZone("c")
	reached(z, [3]int{15, 15, 0})
	reached(c, [3]int{15, 15, 0}) // It did not say where it is.
	change(func() { leader = list[2].Addr })
	reached(z, [3]int{0, 0, 30}) // It follows the leader.
	reached(x, [3]int{15, 15, 0})
	change(func() { holders = [2][]uint64{{3}, {}} })
	reached(x, [3]int{0, 0, 30}) // None in the region.
}

// A transaction across groups goes to a leader in the client's region, if one of
// them is led there, and otherwise to that of the first group it names.
// spec: R-WIRE-2, R-PART-9
func TestTransactionsGoToANearLeader(t *testing.T) {
	var mu sync.Mutex
	var list []*pb.Node
	var txns [3]int
	silent := make(chan struct{})
	t.Cleanup(func() { close(silent) })
	cutOff := false
	for i, region := range []string{"x", "y", "z"} {
		addr, _ := fakeNode(t, func(r *pb.Request) *pb.Response {
			mu.Lock()
			defer mu.Unlock()
			switch {
			case r.GetNodes() != nil:
				var nodes []*pb.Node
				for _, n := range list {
					nodes = append(nodes, proto.CloneOf(n))
				}
				return &pb.Response{Result: &pb.Response_Nodes{Nodes: &pb.NodesResponse{Nodes: nodes}}}
			case r.GetTxn() == nil:
				return &pb.Response{Result: &pb.Response_Ok{Ok: &pb.Empty{}}}
			}
			txns[i]++
			if cutOff && i == 1 {
				mu.Unlock()
				<-silent
				mu.Lock()
			}
			var results []*pb.WriteResult
			for range r.GetTxn().GetOps() {
				results = append(results, &pb.WriteResult{})
			}
			return &pb.Response{Result: &pb.Response_Txn{Txn: &pb.TxnResponse{Committed: true, Results: results}}}
		}, func(top *pb.TopologyResponse) bool {
			mu.Lock()
			defer mu.Unlock()
			if len(list) == 3 {
				top.Leaders = []string{list[0].Addr, list[1].Addr}
			}
			return true
		})
		mu.Lock()
		list = append(list, &pb.Node{Slot: uint64(i + 1), Addr: addr, Region: region, Live: true})
		mu.Unlock()
	}
	c, err := Connect(t.Context(), list[0].Addr)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	both := []TxnPart{PutOp("k", Key(1), []byte("v")), PutOp("far", Key(1), []byte("v"))}
	reached := func(c *Client, want [3]int, parts ...TxnPart) {
		t.Helper()
		mu.Lock()
		txns = [3]int{}
		mu.Unlock()
		for range 5 {
			_, err := c.Txn(t.Context(), parts...)
			require.NoError(t, err)
		}
		mu.Lock()
		defer mu.Unlock()
		assert.Equal(t, want, txns, "transactions that reached each node")
	}
	_, err = c.WithRegion("y").Txn(t.Context(), both...)
	require.NoError(t, err)
	time.Sleep(100 * time.Millisecond) // The nodes are listed.
	reached(c.WithRegion("y"), [3]int{0, 5, 0}, both...)
	reached(c.WithRegion("x"), [3]int{5, 0, 0}, both[1], both[0])
	reached(c.WithRegion("z"), [3]int{5, 0, 0}, both...) // None is led there.
	reached(c.WithRegion(""), [3]int{5, 0, 0}, both...)
	reached(c.WithRegion("y"), [3]int{5, 0, 0}, both[0]) // All in one group.
	elsewhere := append([]TxnPart{PutOp("k2", Key(1), nil)}, both...)
	reached(c.WithRegion("y"), [3]int{5, 0, 0}, elsewhere...) // One is not known yet.

	// After one that failed there, they go to the first group's. One that was
	// canceled did not fail.
	mu.Lock()
	cutOff = true
	mu.Unlock()
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(50*time.Millisecond, cancel)
	_, err = c.WithRegion("y").Txn(ctx, both...)
	require.ErrorIs(t, err, context.Canceled)
	assert.NotEmpty(t, c.WithRegion("y").nearLeader([]string{"k", "far"}))
	_, err = c.WithRegion("y").WithTimeout(100*time.Millisecond).Txn(t.Context(), both...)
	require.ErrorIs(t, err, ErrUnknownOutcome)
	reached(c.WithRegion("y"), [3]int{5, 0, 0}, both...)
}

// Strong scans go to every node in turn, all pages of one to the same, and none
// to a node that cannot be reached.
// spec: R-HA-7, R-CONS-2, R-WIRE-2
func TestScansGoToEveryNode(t *testing.T) {
	var mu sync.Mutex
	var list []*pb.Node
	var nodes []int
	var cursors [][]byte
	for i := range 3 {
		addr, _ := fakeServer(t, func(r *pb.Request) *pb.Response {
			mu.Lock()
			defer mu.Unlock()
			if r.GetNodes() != nil {
				var all []*pb.Node
				for _, n := range list {
					all = append(all, proto.CloneOf(n))
				}
				return &pb.Response{Result: &pb.Response_Nodes{Nodes: &pb.NodesResponse{Nodes: all}}}
			}
			at := r.GetScan().GetCursor()
			nodes, cursors = append(nodes, i), append(cursors, at)
			next := byte(1)
			if len(at) > 0 {
				next = at[0] + 1
			}
			page := &pb.ScanResponse{}
			if next < 4 {
				page.Cursor = []byte{next}
			}
			return &pb.Response{Result: &pb.Response_Scan{Scan: page}}
		})
		mu.Lock()
		list = append(list, &pb.Node{Slot: uint64(i + 1), Addr: addr, Live: true})
		mu.Unlock()
	}
	c, err := Connect(t.Context(), list[0].Addr)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	all := KeyRange(Unbounded(), Unbounded())
	_, err = c.ScanPage(t.Context(), "k", all, nil)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		c.shared.mu.Lock()
		defer c.shared.mu.Unlock()
		return len(c.shared.live) == 3
	}, 5*time.Second, 10*time.Millisecond)
	// The first page of one goes elsewhere if its node cannot be reached.
	scans := func(lost int) (got [3]int) {
		t.Helper()
		for range 12 {
			mu.Lock()
			nodes, cursors = nil, nil
			mu.Unlock()
			for _, err := range c.Scan(t.Context(), "k", all) {
				require.NoError(t, err)
			}
			mu.Lock()
			require.Equal(t, [][]byte{nil, {1}, {2}, {3}}, cursors)
			for _, n := range nodes[lost:] {
				require.Equal(t, nodes[lost], n, "pages of one scan went to %v", nodes)
			}
			got[nodes[lost]]++
			mu.Unlock()
		}
		return got
	}
	require.Equal(t, [3]int{4, 4, 4}, scans(0))
	// One that is gone gets no more than one of them, which goes on elsewhere.
	gone, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	gone.Close()
	c.shared.mu.Lock()
	c.shared.live = slices.Clone(c.shared.live)
	c.shared.live[2].Addr = gone.Addr().String()
	c.shared.mu.Unlock()
	got := scans(1)
	require.True(t, got[2] == 0 && got[0] >= 5 && got[1] >= 5, "%v", got)
	c.shared.mu.Lock()
	require.Len(t, c.shared.live, 2)
	c.shared.mu.Unlock()
	_, err = c.ScanPage(t.Context(), "k", all, ScanCursor{1})
	require.ErrorIs(t, err, ErrInvalidArgument)
}

// Times outside of what a timestamp holds become the nearest one.
func TestTimestampAt(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_123)
	for at, want := range map[time.Time]Timestamp{
		{}:                      0,
		time.UnixMilli(-1):      0,
		time.UnixMilli(1 << 50): (1<<44 - 1) << 20,
		now:                     1_700_000_000_123 << 20,
	} {
		assert.Equal(t, want, TimestampAt(at), "%v", at)
	}
}

// The zero value of a condition is refused, not taken for none.
func TestEmptyConditionIsRefused(t *testing.T) {
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response { return wrote(1) })
	c := connect(t, addr)
	_, err := c.Put(t.Context(), "k", Key(1), nil, MatchCondition{})
	assert.ErrorIs(t, err, ErrInvalidArgument)
	_, err = c.Update(t.Context(), "k", Key(1), nil, MatchCondition{})
	assert.ErrorIs(t, err, ErrInvalidArgument)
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
			} else {
				require.ErrorIs(t, err, context.DeadlineExceeded)
			}
		}
		cancel()
	}
	require.Equal(t, []Timestamp{5, 6}, got)
	assert.Less(t, polls.Load(), int32(30), "it still pauses between polls")
}

// Once a keyspace has nothing new, the node waits for something, and is asked
// again as soon as it answers.
// spec: R-CDC-6
func TestAQuietFeedLetsTheNodeWait(t *testing.T) {
	t.Parallel()
	asked := feedPolls(t, 300*time.Millisecond, "k")
	assert.Zero(t, asked[0], "the first watermark comes at once")
	for _, ms := range asked[1:] {
		require.EqualValues(t, 1000, ms)
	}
	// Two at once and then one every 300 ms, for 1.5 s.
	assert.GreaterOrEqual(t, len(asked), 3)
	assert.LessOrEqual(t, len(asked), 8)
}

// Several keyspaces with nothing new are asked for again after a pause, also if
// other writes to their groups keep moving their watermarks. So is one, if the
// node does not wait.
// spec: R-CDC-6
func TestAMovingWatermarkIsNothingNew(t *testing.T) {
	t.Parallel()
	asked := feedPolls(t, 0, "a", "b")
	for _, ms := range asked {
		require.Zero(t, ms)
	}
	assert.GreaterOrEqual(t, len(asked), 6)
	assert.Less(t, len(asked), 100)
	asked = feedPolls(t, 0, "k")
	assert.GreaterOrEqual(t, len(asked), 4)
	assert.Less(t, len(asked), 25)
}

// feedPolls returns how long each request let the node wait, over 1.5 s of
// subscribing to keyspaces that never change, though their watermarks do. The
// node answers one that it may wait for after held.
func feedPolls(t *testing.T, held time.Duration, keyspaces ...string) []uint32 {
	t.Helper()
	var mu sync.Mutex
	var asked []uint32
	addr, _ := fakeServer(t, func(req *pb.Request) *pb.Response {
		page := req.GetChanges()
		if page == nil { // The client also lists the nodes.
			return refused(pb.ErrorCode_UNAVAILABLE)
		}
		mu.Lock()
		asked = append(asked, page.WaitMs)
		now := uint64(len(asked))
		mu.Unlock()
		if page.WaitMs > 0 {
			time.Sleep(held)
		}
		watermark := now
		if page.Upto != nil {
			watermark = *page.Upto
		}
		return &pb.Response{Result: &pb.Response_Changes{Changes: &pb.ChangesResponse{
			Watermark: &watermark,
			Resolved:  now,
		}}}
	})
	sub := connect(t, addr).Subscribe(t.Context(), keyspaces, FromBeginning())
	ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
	defer cancel()
	for ev, err := range sub.Events(ctx) {
		if err != nil {
			require.ErrorIs(t, err, context.DeadlineExceeded)
			break
		}
		require.IsType(t, &Watermark{}, ev)
	}
	mu.Lock()
	defer mu.Unlock()
	return slices.Clone(asked)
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
				require.ErrorIs(t, err, context.DeadlineExceeded)
				break
			}
			switch ev := ev.(type) {
			case *Change:
				require.Equal(t, Key(ev.Keyspace), ev.PK)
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
	require.Equal(t, []string{"a 1", "b 2", "to 1", "a 3", "b 4", "to 2"}, got)
	assert.EqualValues(t, 4, polls.Load(), "polls for 4 pages")
}

// Keyspaces with nothing new do not hold up one that has: a subscription pauses
// after a round of all of them, not after each.
// spec: R-CDC-1
func TestQuietKeyspacesDoNotHoldUpABusyOne(t *testing.T) {
	t.Parallel()
	var e encoder
	var keyspaces []string
	for i := range 40 {
		keyspaces = append(keyspaces, fmt.Sprintf("k%02d", i))
	}
	var polls atomic.Uint64
	addr, _ := fakeServer(t, func(req *pb.Request) *pb.Response {
		page := req.GetChanges()
		if page == nil { // The client also lists the nodes.
			return refused(pb.ErrorCode_UNAVAILABLE)
		}
		watermark := uint64(1)
		r := &pb.ChangesResponse{Watermark: &watermark, Resolved: 1}
		// Later than the first few rounds, and so after some pauses.
		if polls.Add(1) > 300 && page.Keyspace == "k20" {
			r.Changes = []*pb.ChangeEvent{{Pk: e.tuple(Key(1)), Ts: 1}}
		}
		return &pb.Response{Result: &pb.Response_Changes{Changes: r}}
	})
	sub := connect(t, addr).Subscribe(t.Context(), keyspaces, FromBeginning())
	begun := time.Now()
	for ev, err := range sub.Events(t.Context()) {
		require.NoError(t, err)
		if ev, ok := ev.(*Change); ok {
			require.Equal(t, "k20", ev.Keyspace)
			break
		}
	}
	// Ten seconds and more with a pause after each.
	assert.Less(t, time.Since(begun), 5*time.Second)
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
		_, err := sub.step(ctx)
		require.Same(t, context.Canceled, err)
	}
	sub.reading = nil
	for sub.reading == nil {
		waitBriefly(t, sub)
	}
	c.Close()
	for _, err := range sub.Events(t.Context()) {
		require.ErrorIs(t, err, ErrClosed)
	}
}

// waitBriefly loops over a subscription that brings nothing for 20 ms.
func waitBriefly(t *testing.T, sub *Subscription) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	for _, err := range sub.Events(ctx) {
		require.ErrorIs(t, err, context.DeadlineExceeded)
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
		require.NoError(t, sub.life.Err(), "the page did not outlive the loop")
		return sub.life
	}()
	for begun := time.Now(); life.Err() == nil; time.Sleep(time.Millisecond) {
		require.LessOrEqual(t, time.Since(begun), 10*time.Second, "the page is still being read")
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
	require.Equal(t, 2500, len(out))
	require.LessOrEqual(t, most, sessionWindow)
	for _, r := range out {
		require.NoError(t, r.Err)
		require.EqualValues(t, 1, r.Version)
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
			if r := out[i]; assert.NoError(t, r.Err, "%v: %d", bad.key, i) {
				assert.True(t, r.Record.PK.Equal(want), "%v: %d: %+v", bad.key, i, r)
			}
		}
		assert.NoError(t, out[1].Err, "%v", bad.key)
		assert.EqualValues(t, 7, out[1].Version, "%v", bad.key)
		assert.ErrorIs(t, out[2].Err, bad.err, "%v", bad.key)
		assert.ErrorIs(t, out[3].Err, ErrInvalidArgument, "%v", bad.key)
		assert.ErrorIs(t, out[4].Err, ErrNotFound, "%v", bad.key)
	}
	assert.Empty(t, c.Batch(t.Context()))
}

// A group that does not answer holds up only its own operations.
// spec: R-API-8
func TestBatchGoesToAllGroupsAtOnce(t *testing.T) {
	addr, _ := fakeServer(t, func(req *pb.Request) *pb.Response {
		if req.GetBatch().GetOps()[0].GetDelete().Keyspace == "k" {
			return nil
		}
		return batch(wrote(1))
	})
	c := connect(t, addr).WithTimeout(300 * time.Millisecond)
	out := c.Batch(t.Context(), DeleteOp("k", Key(1)), DeleteOp("far", Key(1)))
	assert.ErrorIs(t, out[0].Err, ErrUnknownOutcome)
	assert.NoError(t, out[1].Err)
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
		assert.Equal(t, i < 20, r.Err != nil, "%d: %+v", i, r)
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
	_, err := traced.Put(t.Context(), "k", Key(1), []byte("v"))
	require.NoError(t, err)
	_, err = traced.Get(t.Context(), "k", Key(1))
	if err != nil {
		require.ErrorIs(t, err, ErrNotFound)
	}
	_, err = c.Put(t.Context(), "k", Key(1), []byte("v"))
	require.NoError(t, err)
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, got, 3)
	require.Equal(t, want, got[0])
	require.Equal(t, want, got[1])
	require.Empty(t, got[2])
}
