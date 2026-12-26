package zeta

import (
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/ClaudioAlbertin/zetadb/clients/go/internal/zetapb"
)

// What the client keeps for each range: its session, its leader, and which
// keyspaces it holds. The Rust client's tests of the same are in
// raw/session.rs and raw/route.rs.

func asIs(*pb.TopologyResponse) bool { return true }

func putIn(t *testing.T, c *Client, keyspace string) {
	t.Helper()
	if _, err := c.Put(t.Context(), keyspace, Key(1), nil); err != nil {
		t.Fatal(keyspace, err)
	}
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

// Each range has a session of its own, with its own numbers, and one that
// expires is replaced without touching the others.
// spec: R-API-6, R-PART-5
func TestEachRangeHasItsOwnSession(t *testing.T) {
	var mu sync.Mutex
	var ranges []uint32
	var sessions []string
	var origins []numbered
	addr, _ := fakeNodeSeeing(t, func(req *pb.Request) *pb.Response {
		mu.Lock()
		defer mu.Unlock()
		if r := req.GetRegisterSession(); r != nil {
			ranges = append(ranges, r.Range)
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
	if !slices.Equal(ranges, []uint32{0, 1, 0}) {
		t.Fatal("registered in ranges", ranges)
	}
	near, far, renewed := sessions[0], sessions[1], sessions[2]
	if near == far || near == renewed || far == renewed {
		t.Fatalf("%x", sessions)
	}
	want := []numbered{{near, 0}, {far, 0}, {far, 1}, {near, 1}, {near, 2}, {renewed, 0}, {far, 2}, {renewed, 1}}
	if !slices.Equal(origins, want) {
		t.Fatalf("%x, not %x", origins, want)
	}
}

// A full window holds up the writes of its own range only.
// spec: R-API-6
func TestSessionWindowIsItsRangesOwn(t *testing.T) {
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response { return wrote(1) })
	c := connect(t, addr)
	putIn(t, c, "k")
	var held []seqHeld
	for range sessionWindow {
		h, ok := c.shared.tryTakeSeq(0)
		if !ok {
			t.Fatal("no number free")
		}
		held = append(held, h)
	}
	putIn(t, c, "far")
	hasty := c.WithTimeout(100 * time.Millisecond)
	if _, err := hasty.Put(t.Context(), "k", Key(1), nil); !errors.Is(err, ErrDeadlineExceeded) {
		t.Fatal(err)
	}
	// One that waits goes on once the window moves.
	waiting := make(chan error, 1)
	go func() {
		_, err := c.WithTimeout(time.Minute).Put(t.Context(), "k", Key(1), nil)
		waiting <- err
	}()
	select {
	case err := <-waiting:
		t.Fatal("did not wait:", err)
	case <-time.After(50 * time.Millisecond):
	}
	for _, h := range held {
		c.shared.release(h)
	}
	if err := <-waiting; err != nil {
		t.Fatal(err)
	}
}

// Several writes may learn that one session expired: the last to do so leaves
// the session that has replaced it alone.
// spec: R-API-6
func TestASessionExpiresOnce(t *testing.T) {
	addr, _ := fakeServer(t, func(*pb.Request) *pb.Response { return wrote(1) })
	c := connect(t, addr)
	putIn(t, c, "k")
	old, _ := c.shared.tryTakeSeq(0)
	c.shared.expire(0, old.s)
	if _, ok := c.shared.tryTakeSeq(0); ok {
		t.Fatal("still a session")
	}
	putIn(t, c, "k")
	renewed, ok := c.shared.tryTakeSeq(0)
	if !ok || renewed.s == old.s {
		t.Fatal("no new session")
	}
	c.shared.expire(0, old.s)
	if h, ok := c.shared.tryTakeSeq(0); !ok || h.s != renewed.s || h.seq != renewed.seq+1 {
		t.Fatal("the new session is gone")
	}
}

// First writes to a range at once register one session between them, and one
// that cannot register yet holds up no other range.
// spec: R-API-6
func TestARangeRegistersOnceAndHoldsUpNoOther(t *testing.T) {
	var mu sync.Mutex
	electing := true
	sessions := make(map[string]bool)
	origins := make(map[numbered]bool)
	first := make(chan struct{})
	addr, _ := fakeNodeSeeing(t, func(req *pb.Request) *pb.Response {
		mu.Lock()
		defer mu.Unlock()
		if r := req.GetRegisterSession(); r != nil {
			if r.Range == 0 {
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
			if _, err := patient.Put(t.Context(), "k", Key(1), nil); err != nil {
				t.Error(err)
			}
		})
	}
	<-first
	putIn(t, c, "far")
	mu.Lock()
	if len(origins) != 1 {
		t.Error("not only the other range's write:", len(origins))
	}
	electing = false
	mu.Unlock()
	wg.Wait()
	if len(sessions) != 1 || len(origins) != 11 {
		t.Errorf("%d sessions, %d numbers", len(sessions), len(origins))
	}
}

// A redirect is followed and remembered for its range alone, and so is a
// leader that steps down without naming another.
// spec: R-API-5, R-WIRE-2
func TestARedirectIsItsRangesOwn(t *testing.T) {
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
		if got := c.shared.leadersNow(); !slices.Equal(got, want) {
			t.Fatalf("leaders %q, not %q", got, want)
		}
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
		if !slices.Equal(asked, want) {
			t.Fatalf("reached %q, not %q", asked, want)
		}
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
	// A range that does not exist has no leader to note.
	c.shared.setLeader(2, other)
	led(seed, other)
	c.shared.setLeader(1, "")
	led(seed, "")
}

// A node that cannot be reached leads none of its ranges any more; the others
// keep their leaders.
// spec: R-HA-3, R-WIRE-2
func TestALostNodeLeadsNoRange(t *testing.T) {
	const gone = "127.0.0.1:1" // Nothing listens there.
	addr, _ := fakeNode(t, func(*pb.Request) *pb.Response { return wrote(1) }, func(t *pb.TopologyResponse) bool {
		t.Ranges = 4
		// Of the last range, it does not say.
		t.Leaders = []string{t.Leaders[0], gone, gone}
		return true
	})
	c := connect(t, addr)
	if got := c.shared.leadersNow(); !slices.Equal(got, []string{addr, gone, gone, ""}) {
		t.Fatalf("%q", got)
	}
	putIn(t, c, "far")
	if got := c.shared.leadersNow(); !slices.Equal(got, []string{addr, "", "", ""}) {
		t.Fatalf("%q", got)
	}
}

// A keyspace that no node knows goes to the meta range, and is looked up again
// the next time; once found, it is not.
// spec: R-PART-5, R-PART-6
func TestOnlyAKnownPlacementIsRemembered(t *testing.T) {
	var lookups atomic.Int32
	addr, _ := fakeNode(t, func(*pb.Request) *pb.Response { return nil }, func(t *pb.TopologyResponse) bool {
		for _, p := range t.Placements {
			switch lookups.Add(1) {
			case 1:
				p.Range = nil
			case 2:
				p.Range = new(uint32(2)) // No such range.
			default:
				p.Range = new(uint32(1))
			}
		}
		return true
	})
	c := connect(t, addr)
	for i, want := range []struct {
		rng     uint32
		known   bool
		lookups int32
	}{{0, false, 1}, {0, false, 2}, {1, true, 3}, {1, true, 3}} {
		rng, err := c.rangeOf(t.Context(), c.deadline(t.Context()), "new")
		_, known := c.shared.placement("new")
		if err != nil || rng != want.rng || known != want.known || lookups.Load() != want.lookups {
			t.Fatalf("%d: range %d (known: %t) after %d lookups, %v", i, rng, known, lookups.Load(), err)
		}
	}
}

// A number of ranges that no cluster can have is not taken in: the client
// keeps state for each.
// spec: R-PART-5
func TestAnImpossibleNumberOfRangesIsRefused(t *testing.T) {
	for ranges, ok := range map[uint32]bool{0: false, maxRanges: true, maxRanges + 1: false} {
		addr, _ := fakeNode(t, func(*pb.Request) *pb.Response { return nil }, func(t *pb.TopologyResponse) bool {
			t.Ranges = ranges
			return true
		})
		c, err := Connect(t.Context(), addr)
		if ok != (err == nil) || !ok && !errors.Is(err, ErrUnavailable) {
			t.Errorf("%d ranges: %v", ranges, err)
		}
		if err == nil {
			if n := len(c.shared.leadersNow()); n != int(ranges) {
				t.Errorf("%d leaders of %d ranges", n, ranges)
			}
			c.Close()
		}
	}
}
