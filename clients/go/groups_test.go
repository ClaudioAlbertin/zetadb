package zeta

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pb "github.com/ClaudioAlbertin/zetadb/clients/go/internal/zetapb"
)

// What the client keeps for each group: its session, its leader, and which
// keyspaces it holds. The Rust client's tests of the same are in
// raw/session.rs and raw/route.rs.

func asIs(*pb.TopologyResponse) bool { return true }

func putIn(t *testing.T, c *Client, keyspace string) {
	t.Helper()
	_, err := c.Put(t.Context(), keyspace, Key(1), nil)
	require.NoError(t, err, keyspace)
}

func (s *shared) leadersNow() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.leaders)
}

// numbered is a write's session and its number in it.
type numbered struct {
	session string
	seq     uint64
}

func originOf(req *pb.Request) numbered {
	return numbered{string(req.GetOrigin().GetSession()), req.GetOrigin().GetSeq()}
}

// Each keyspace has a session of its own, with its own numbers, and one that
// expires is replaced without touching the others.
// spec: R-API-6, R-PART-5
func TestEachKeyspaceHasItsOwnSession(t *testing.T) {
	var mu sync.Mutex
	var keyspaces []string
	var sessions []string
	var origins []numbered
	addr, _ := fakeNodeSeeing(t, func(req *pb.Request) *pb.Response {
		mu.Lock()
		defer mu.Unlock()
		if r := req.GetRegisterSession(); r != nil {
			keyspaces = append(keyspaces, r.Keyspace)
			sessions = append(sessions, string(r.Session))
			return registered()
		}
		origins = append(origins, originOf(req))
		if len(origins) == 5 {
			return refused(pb.ErrorCode_SESSION_EXPIRED)
		}
		return wrote(1)
	}, asIs)
	c := connect(t, addr)
	for _, ks := range []string{"k", "far", "far", "k", "k", "far", "k"} {
		putIn(t, c, ks)
	}
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{"k", "far", "k"}, keyspaces, "registered for")
	near, far, renewed := sessions[0], sessions[1], sessions[2]
	require.NotEqual(t, near, far)
	require.NotEqual(t, near, renewed)
	require.NotEqual(t, far, renewed)
	want := []numbered{{near, 0}, {far, 0}, {far, 1}, {near, 1}, {near, 2}, {renewed, 0}, {far, 2}, {renewed, 1}}
	require.Equal(t, want, origins)
}

// A full window holds up the writes of its own keyspace only.
// spec: R-API-6
func TestSessionWindowIsItsKeyspacesOwn(t *testing.T) {
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response { return wrote(1) })
	c := connect(t, addr)
	putIn(t, c, "k")
	var held []seqHeld
	for range sessionWindow {
		h, ok := c.shared.tryTakeSeq("k")
		require.True(t, ok, "no number free")
		held = append(held, h)
	}
	putIn(t, c, "far")
	hasty := c.WithTimeout(100 * time.Millisecond)
	_, err := hasty.Put(t.Context(), "k", Key(1), nil)
	require.ErrorIs(t, err, ErrDeadlineExceeded)
	// One that waits goes on once the window moves.
	waiting := make(chan error, 1)
	go func() {
		_, err := c.WithTimeout(time.Minute).Put(t.Context(), "k", Key(1), nil)
		waiting <- err
	}()
	select {
	case err := <-waiting:
		require.Fail(t, "did not wait", "%v", err)
	case <-time.After(50 * time.Millisecond):
	}
	for _, h := range held {
		c.shared.release(h)
	}
	require.NoError(t, <-waiting)
}

// Several writes may learn that one session expired: the last to do so leaves
// the session that has replaced it alone.
// spec: R-API-6
func TestASessionExpiresOnce(t *testing.T) {
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response { return wrote(1) })
	c := connect(t, addr)
	putIn(t, c, "k")
	old, _ := c.shared.tryTakeSeq("k")
	c.shared.expire(old.s)
	_, ok := c.shared.tryTakeSeq("k")
	require.False(t, ok, "still a session")
	putIn(t, c, "k")
	renewed, ok := c.shared.tryTakeSeq("k")
	require.True(t, ok, "no new session")
	require.NotSame(t, old.s, renewed.s)
	c.shared.expire(old.s)
	h, ok := c.shared.tryTakeSeq("k")
	require.True(t, ok, "the new session is gone")
	require.Same(t, renewed.s, h.s)
	require.Equal(t, renewed.seq+1, h.seq)
}

// First writes to a keyspace at once register one session between them, and one
// that cannot register yet holds up no other.
// spec: R-API-6
func TestAKeyspaceRegistersOnceAndHoldsUpNoOther(t *testing.T) {
	var mu sync.Mutex
	electing := true
	sessions := make(map[string]bool)
	origins := make(map[numbered]bool)
	first := make(chan struct{})
	addr, _ := fakeNodeSeeing(t, func(req *pb.Request) *pb.Response {
		mu.Lock()
		defer mu.Unlock()
		if r := req.GetRegisterSession(); r != nil {
			if r.Keyspace == "k" {
				if len(sessions) == 0 {
					close(first)
				}
				sessions[string(r.Session)] = true
				if electing {
					return refused(pb.ErrorCode_UNAVAILABLE)
				}
			}
			return registered()
		}
		origins[originOf(req)] = true
		return wrote(1)
	}, asIs)
	c := connect(t, addr)
	patient := c.WithTimeout(time.Minute)
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			_, err := patient.Put(t.Context(), "k", Key(1), nil)
			assert.NoError(t, err)
		})
	}
	<-first
	putIn(t, c, "far")
	mu.Lock()
	assert.Len(t, origins, 1, "not only the other keyspace's write")
	electing = false
	mu.Unlock()
	wg.Wait()
	assert.Len(t, sessions, 1)
	assert.Len(t, origins, 11)
}

// A redirect is followed and remembered for its group alone, and so is a
// leader that steps down without naming another.
// spec: R-API-5, R-WIRE-2
func TestARedirectIsItsGroupsOwn(t *testing.T) {
	var mu sync.Mutex
	var asked []string
	var stepsDown atomic.Bool
	see := func(node string) {
		mu.Lock()
		defer mu.Unlock()
		asked = append(asked, node)
	}
	other, _ := fakeServer(t, func(*pb.Request) *pb.Response {
		see("other")
		if stepsDown.Swap(false) {
			return refused(pb.ErrorCode_NOT_LEADER)
		}
		return wrote(1)
	})
	seed, _ := fakeServer(t, func(req *pb.Request) *pb.Response {
		see("seed")
		if req.GetPut().GetKeyspace() != "far" {
			return wrote(1)
		}
		r := refused(pb.ErrorCode_NOT_LEADER)
		r.GetError().Message = other
		return r
	})
	c := connect(t, seed)
	led := func(want ...string) {
		t.Helper()
		require.Equal(t, want, c.shared.leadersNow())
	}
	// reaches checks which nodes a write reaches, in turn.
	reaches := func(keyspace string, want ...string) {
		t.Helper()
		mu.Lock()
		asked = nil
		mu.Unlock()
		putIn(t, c, keyspace)
		mu.Lock()
		defer mu.Unlock()
		require.Equal(t, want, asked)
	}
	led(seed, seed)
	reaches("k", "seed")
	reaches("far", "seed", "other")
	led(seed, other)
	reaches("far", "other")
	reaches("k", "seed")
	stepsDown.Store(true)
	// No one is named, so the seed is asked, which names it again.
	reaches("far", "other", "seed", "other")
	led(seed, other)
	// A group that does not exist has no leader to note.
	c.shared.setLeader(2, other)
	led(seed, other)
	c.shared.setLeader(1, "")
	led(seed, "")
}

// A keyspace that moved to another group is looked for there from then on, and
// the leaders of both groups stay known. Of a batch, only the writes to it go
// there.
// spec: R-PART-8, R-WIRE-2, R-API-8
func TestAKeyspaceThatMovedIsFound(t *testing.T) {
	var mu sync.Mutex
	var asked []string
	answer := func(name, other string) func(*pb.Request) *pb.Response {
		one := func(req *pb.Request) *pb.Response {
			if other == "" || !strings.HasPrefix(req.GetPut().GetKeyspace(), "moved") {
				return wrote(1)
			}
			// They are in group 1, which the other node leads.
			r := refused(pb.ErrorCode_NOT_LEADER)
			r.GetError().Message, r.GetError().Group = other, new(uint32(1))
			return r
		}
		return func(req *pb.Request) *pb.Response {
			mu.Lock()
			defer mu.Unlock()
			b := req.GetBatch()
			if b == nil {
				asked = append(asked, name)
				return one(req)
			}
			asked = append(asked, fmt.Sprintf("%s %d", name, len(b.Ops)))
			all := &pb.BatchResponse{}
			for _, w := range b.Ops {
				all.Results = append(all.Results, one(w))
			}
			return &pb.Response{Result: &pb.Response_Batch{Batch: all}}
		}
	}
	other, _ := fakeServer(t, answer("other", ""))
	seed, _ := fakeServer(t, answer("seed", other))
	c := connect(t, seed)
	placed := func(keyspace string) {
		t.Helper()
		group, _ := c.shared.placement(keyspace)
		assert.Equal(t, uint32(1), group)
	}
	for _, ks := range []string{"moved", "moved", "k"} {
		putIn(t, c, ks)
	}
	require.Equal(t, []string{"seed", "other", "other", "seed"}, asked)
	placed("moved")
	require.Equal(t, []string{seed, other}, c.shared.leadersNow())

	_, err := c.groupOf(t.Context(), c.deadline(t.Context()), "moved too")
	require.NoError(t, err)
	asked = nil
	var ops []BatchOp
	for _, ks := range []string{"moved too", "k", "k"} {
		ops = append(ops, PutOp(ks, Key(1), nil))
	}
	for _, r := range c.Batch(t.Context(), ops...) {
		require.NoError(t, r.Err)
	}
	require.Equal(t, []string{"seed 3", "other 1"}, asked)
	placed("moved too")
}

// A node that cannot be reached leads none of its groups any more; the others
// keep their leaders.
// spec: R-HA-3, R-WIRE-2
func TestALostNodeLeadsNoGroup(t *testing.T) {
	const gone = "127.0.0.1:1" // Nothing listens there.
	addr, _ := fakeNode(t, func(*pb.Request) *pb.Response { return wrote(1) }, func(t *pb.TopologyResponse) bool {
		t.Groups = 4
		// Of the last group, it does not say.
		t.Leaders = []string{t.Leaders[0], gone, gone}
		return true
	})
	c := connect(t, addr)
	require.Equal(t, []string{addr, gone, gone, ""}, c.shared.leadersNow())
	putIn(t, c, "far")
	require.Equal(t, []string{addr, "", "", ""}, c.shared.leadersNow())
}

// A keyspace that no node knows goes to the meta group, and is looked up again
// the next time; once found, it is not, though its group began after the client
// asked how many there are.
// spec: R-PART-5, R-PART-6
func TestOnlyAKnownPlacementIsRemembered(t *testing.T) {
	var lookups atomic.Int32
	addr, _ := fakeNode(t, func(*pb.Request) *pb.Response { return nil }, func(t *pb.TopologyResponse) bool {
		for _, p := range t.Placements {
			switch lookups.Add(1) {
			case 1:
				p.Group = nil
			case 2:
				p.Group = new(uint32(maxGroups)) // No cluster has such a group.
			default:
				p.Group = new(uint32(2))
			}
		}
		return true
	})
	c := connect(t, addr)
	for i, want := range []struct {
		group   uint32
		known   bool
		lookups int32
	}{{0, false, 1}, {0, false, 2}, {2, true, 3}, {2, true, 3}} {
		group, err := c.groupOf(t.Context(), c.deadline(t.Context()), "new")
		_, known := c.shared.placement("new")
		require.NoError(t, err, "%d", i)
		require.Equal(t, want.group, group, "%d", i)
		require.Equal(t, want.known, known, "%d", i)
		require.Equal(t, want.lookups, lookups.Load(), "%d", i)
	}
}

// A number of groups that no cluster can have is not taken in: the client
// keeps state for each.
// spec: R-PART-5
func TestAnImpossibleNumberOfGroupsIsRefused(t *testing.T) {
	for groups, ok := range map[uint32]bool{0: false, maxGroups: true, maxGroups + 1: false} {
		addr, _ := fakeNode(t, func(*pb.Request) *pb.Response { return nil }, func(t *pb.TopologyResponse) bool {
			t.Groups = groups
			return true
		})
		c, err := Connect(t.Context(), addr)
		if ok {
			assert.NoError(t, err, "%d groups", groups)
		} else {
			assert.ErrorIs(t, err, ErrUnavailable, "%d groups", groups)
		}
		if err == nil {
			assert.Equal(t, int(groups), len(c.shared.leadersNow()))
			c.Close()
		}
	}
}
