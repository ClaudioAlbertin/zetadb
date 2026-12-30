package zeta

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"iter"
	"runtime"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/ClaudioAlbertin/zetadb/clients/go/internal/zetapb"
)

const (
	// feedPage is how many feed entries a page visits at most.
	feedPage = 256
	// maxFeedPoll is the longest pause from asking for a page of a round that
	// brought no change to asking again.
	maxFeedPoll = 200 * time.Millisecond
	// feedWait is how long a node may wait for a change before it answers. A
	// quiet feed's watermark moves on about this often.
	feedWait = time.Second
	// subscriptionCursor is the format of a subscription's cursor.
	subscriptionCursor = 2
)

// Cursor is a position in a subscription, to resume from: see [FromCursor].
// It is opaque, and can be stored.
type Cursor []byte

// From is where a subscription starts. The zero value is refused.
type From struct {
	kind   fromKind
	ts     Timestamp
	cursor []byte
}

type fromKind uint8

const (
	fromNone fromKind = iota
	fromBeginning
	fromNow
	fromTimestamp
	fromCursor
)

// FromBeginning delivers every live record, then every change after them.
func FromBeginning() From { return From{kind: fromBeginning} }

// FromNow delivers only changes from now on. It starts with a watermark at
// once, which only marks the position: the consumer holds nothing yet.
func FromNow() From { return From{kind: fromNow} }

// FromTimestamp delivers every record that changed after ts, then every
// change after them.
func FromTimestamp(ts Timestamp) From { return From{kind: fromTimestamp, ts: ts} }

// FromCursor continues just after the event that gave the cursor. The
// subscription must be for the same keyspaces and primary keys; with others,
// which would miss what the first left out, it is refused.
func FromCursor(c Cursor) From { return From{kind: fromCursor, cursor: c} }

// SubscribeOption is a [KeyPrefix] or [KeyRange]: only the changes of records
// with these primary keys.
type SubscribeOption interface{ applySubscribe(*Subscription, *encoder) }

func (k KeySpan) applySubscribe(s *Subscription, e *encoder) {
	s.start, s.end = e.bound(k.start), e.bound(k.end)
}

// Event is what a subscription delivers: a [*Change] or a [*Watermark].
type Event interface{ event() }

// Change is a record's latest state, committed at TS.
type Change struct {
	Keyspace string
	PK       Tuple
	TS       Timestamp
	// Record is nil once the record is deleted.
	Record *Record
	// Cursor is where to resume from just after this change.
	Cursor Cursor
}

// Watermark says that once every event before it is applied, the subscribed
// keyspaces, within the keys subscribed to, are exactly as the database was
// at TS.
type Watermark struct {
	TS Timestamp
	// Cursor is where to resume from just after it.
	Cursor Cursor
}

func (*Change) event()    {}
func (*Watermark) event() {}

// Subscription is a stream of changes and watermarks over one or more
// keyspaces, read a page at a time from any replica. The server keeps no
// state for it: its position is the cursor of the last event taken, and it
// needs no closing. One goroutine at a time may use it.
//
// Each keyspace's feed advances in rounds. With several keyspaces, every
// round ends at one timestamp for all of them, so that a watermark holds
// across them all; it is delivered only when all have reached it.
type Subscription struct {
	client *Client
	// err is why it could not start.
	err        error
	start, end *pb.Bound
	feeds      []*feed
	events     []Event
	// reading brings the page being read, if any: of keyspace turn, or the
	// first after it not done. It outlives a loop that ends, for the next one
	// to take.
	reading chan pageRead
	// life is the context of those reads. It ends once the subscription is
	// no longer reachable.
	life context.Context
	// target is where the current round ends, for every keyspace.
	target *uint64
	// emitted is the last watermark delivered.
	emitted uint64
	// turn is the next keyspace to read a page of.
	turn int
	// news says whether the current round has brought a change so far.
	news bool
	// idle is the pause after a round that brought none.
	idle time.Duration
	// rested says whether the current round began after such a pause.
	rested bool
	// asked is when the page being read was asked for.
	asked time.Time
	// nextPoll is when to poll again. A point in time, not a pause: a caller
	// whose loops end early would start a pause over each time.
	nextPoll time.Time
}

// pageRead is the outcome of reading a page.
type pageRead struct {
	page *pb.ChangesResponse
	err  error
}

type feed struct {
	keyspace string
	from     From
	// watermark is that of its last round; nil before.
	watermark *uint64
	// resolved is the timestamp last reported for its group.
	resolved uint64
	// done says whether it finished the current round.
	done bool
}

// Subscribe subscribes to the change feeds of one or more keyspaces, each
// named once. If it cannot, the subscription's [Subscription.Events] say so.
// ctx is for this call only, which asks a node where [FromNow] is.
func (c *Client) Subscribe(ctx context.Context, keyspaces []string, from From, opts ...SubscribeOption) *Subscription {
	life, end := context.WithCancel(context.Background())
	s := &Subscription{client: c, life: life}
	runtime.AddCleanup(s, func(end context.CancelFunc) { end() }, end)
	s.err = s.begin(ctx, keyspaces, from, opts)
	return s
}

func (s *Subscription) begin(ctx context.Context, keyspaces []string, from From, opts []SubscribeOption) error {
	names := slices.Clone(keyspaces)
	slices.Sort(names)
	names = slices.Compact(names)
	if len(names) == 0 || len(names) != len(keyspaces) || len(names) > 1<<16-1 {
		return invalid("subscribe to one or more distinct keyspaces")
	}
	var e encoder
	KeyPrefix().applySubscribe(s, &e)
	for _, o := range opts {
		o.applySubscribe(s, &e)
	}
	if e.err != nil {
		return e.err
	}
	froms := slices.Repeat([]From{from}, len(names))
	switch from.kind {
	case fromNone:
		return invalid("a subscription needs a start")
	case fromCursor:
		var err error
		if froms, err = decodeSubscription(from.cursor, names, s.start, s.end); err != nil {
			return err
		}
	}
	for i, n := range names {
		s.feeds = append(s.feeds, &feed{keyspace: n, from: froms[i], done: true})
	}
	// Fix `now` before any event, so that every cursor handed out names a
	// point in time, not "now" again.
	for _, f := range s.feeds {
		if f.from.kind == fromNow {
			page, err := s.client.page(ctx, s.pageRequest(f, nil))
			if err != nil {
				return err
			}
			f.from = pageCursor(page.GetCursor())
			f.watermark = page.Watermark
			f.resolved = page.GetResolved()
		}
	}
	return nil
}

// Events returns the subscription's events from where it stands, as they come:
// each a [*Change] or a [*Watermark].
//
// While no node can be reached, or those that can are too busy, it waits. An
// error ends the loop: that of ctx once it ends, or one that needs the caller,
// such as [ErrCursorExpired], after which only a new subscription from the
// beginning has everything. A loop that was left can be started again, and
// goes on after the last event taken, and with the request the last loop waited
// for.
func (s *Subscription) Events(ctx context.Context) iter.Seq2[Event, error] {
	return func(yield func(Event, error) bool) {
		if s.err != nil {
			yield(nil, s.err)
			return
		}
		for {
			ev, err := s.next(ctx)
			if ctx.Err() == nil && !s.client.shared.isClosed() && passes(err) {
				s.nextPoll = time.Now().Add(maxFeedPoll)
				continue
			}
			if !yield(ev, err) || err != nil {
				return
			}
		}
	}
}

// passes reports whether an error of a read goes away by itself.
func passes(err error) bool {
	return errors.Is(err, ErrUnavailable) || errors.Is(err, ErrDeadlineExceeded) ||
		errors.Is(err, ErrOverloaded) || errors.Is(err, ErrSnapshotExpired)
}

// next returns the next event. It waits for one, polling the feeds, until
// ctx ends. After an error it can be called again: the subscription is
// where it was.
func (s *Subscription) next(ctx context.Context) (Event, error) {
	for {
		if len(s.events) > 0 {
			e := s.events[0]
			s.events[0] = nil
			s.events = s.events[1:]
			return e, nil
		}
		if wait := time.Until(s.nextPoll); wait > 0 {
			s.client.pause(ctx, wait)
		}
		if ctx.Err() != nil {
			return nil, s.client.notRun(ctx)
		}
		found, err := s.step(ctx)
		if err != nil {
			return nil, err
		}
		s.news = s.news || found
		var pause time.Duration
		switch {
		case s.news:
			s.idle = 0
			s.rested = false
		case !s.roundIsOver():
			// A busy feed may be next.
		case s.rested && s.target != nil && *s.target < s.resolved():
			// A round of several feeds ends where the one before it found that
			// it could. Before the pause, that was long ago: another looks at
			// what came during the pause.
			s.rested = false
		default:
			s.idle = min(max(2*s.idle, 5*time.Millisecond), maxFeedPoll)
			s.rested = true
			// Less what the node waited before it answered.
			pause = s.idle - time.Since(s.asked)
		}
		s.nextPoll = time.Now().Add(pause)
	}
}

func (s *Subscription) roundIsOver() bool {
	return !slices.ContainsFunc(s.feeds, func(f *feed) bool { return !f.done })
}

// step reads one page; it reports whether that brought changes, or there may
// be more.
func (s *Subscription) step(ctx context.Context) (bool, error) {
	if s.roundIsOver() {
		s.startRound()
	}
	i := s.turn
	for s.feeds[i].done { // A round has a keyspace left to read.
		i = (i + 1) % len(s.feeds)
	}
	f := s.feeds[i]
	if s.reading == nil {
		req := s.pageRequest(f, s.target)
		// Once there is nothing new, the node that is asked waits for
		// something. Not with several feeds: another may have it first.
		if len(s.feeds) == 1 && s.idle > 0 {
			has := time.Until(s.client.deadline(s.life))
			req.WaitMs = uint32(max(min(feedWait, has/2), 0).Milliseconds())
		}
		s.asked = time.Now()
		// It must not hold on to s, which would then stay reachable.
		client, life, reading := s.client, s.life, make(chan pageRead, 1)
		go func() {
			page, err := client.page(life, req)
			reading <- pageRead{page, err}
		}()
		s.reading = reading
	}
	// Nothing changes before the page is here: a loop that ends meanwhile
	// leaves the next one to find the same keyspace.
	var read pageRead
	select {
	case read = <-s.reading:
	case <-ctx.Done():
		return false, s.client.notRun(ctx)
	}
	s.reading = nil
	s.turn = (i + 1) % len(s.feeds)
	if passes(read.err) && (ctx.Err() != nil || s.client.shared.isClosed()) {
		return false, s.client.notRun(ctx) // That is why the loop ends.
	}
	if read.err != nil {
		return false, read.err
	}
	page := read.page
	// Without a watermark there are more entries, even if the bounds left out
	// those of this page. A later watermark alone is nothing new: any write to
	// the same group moves it.
	found := page.Watermark == nil || len(page.GetChanges()) > 0
	var events []Event
	for _, c := range page.GetChanges() {
		pk, err := tupleFromPB(c.GetPk())
		if err != nil {
			return false, err
		}
		record, err := recordFromPB(c.GetRecord())
		if err != nil {
			return false, err
		}
		events = append(events, &Change{Keyspace: f.keyspace, PK: pk, TS: Timestamp(c.GetTs()), Record: record,
			Cursor: s.cursorWith(f, pageCursor(c.GetCursor())),
		})
	}
	s.events = events
	f.from = pageCursor(page.GetCursor())
	f.resolved = page.GetResolved()
	if page.Watermark != nil {
		f.watermark = page.Watermark
		f.done = true
	}
	// A watermark once every keyspace stands at the same one.
	if w := s.feeds[0].watermark; w != nil && *w > s.emitted &&
		!slices.ContainsFunc(s.feeds, func(f *feed) bool {
			return !f.done || f.watermark == nil || *f.watermark != *w
		}) {
		s.emitted = *w
		s.events = append(s.events, &Watermark{TS: Timestamp(*w), Cursor: s.cursorWith(nil, From{})})
	}
	return found, nil
}

// resolved returns how far the groups of all keyspaces have resolved, as last
// reported.
func (s *Subscription) resolved() uint64 {
	resolved := s.feeds[0].resolved
	for _, f := range s.feeds {
		resolved = min(resolved, f.resolved)
	}
	return resolved
}

// startRound starts a round in every keyspace. Alone, a keyspace's round
// ends where its replica has resolved. Together, at one timestamp: at least
// every keyspace's last watermark (a round that outlived the history may
// have ended later than asked), and otherwise as far as all their groups
// have resolved.
func (s *Subscription) startRound() {
	s.news = false
	resolved := s.resolved()
	var ahead *uint64
	for _, f := range s.feeds {
		f.done = false
		if f.watermark != nil && (ahead == nil || *f.watermark > *ahead) {
			ahead = f.watermark
		}
	}
	s.target = nil
	// Before any round, each keyspace ends its first where it can; the next
	// brings them together.
	if len(s.feeds) > 1 && (ahead != nil || resolved != 0) {
		if ahead != nil {
			resolved = max(resolved, *ahead)
		}
		s.target = &resolved
	}
}

// pageRequest asks for the next page of f.
func (s *Subscription) pageRequest(f *feed, upto *uint64) *pb.ChangesRequest {
	req := &pb.ChangesRequest{Keyspace: f.keyspace, Start: s.start, End: s.end, Limit: feedPage, Upto: upto}
	switch f.from.kind {
	case fromBeginning:
		req.From = &pb.ChangesRequest_Beginning{Beginning: &pb.Empty{}}
	case fromNow:
		req.From = &pb.ChangesRequest_Now{Now: &pb.Empty{}}
	case fromTimestamp:
		req.From = &pb.ChangesRequest_Timestamp{Timestamp: uint64(f.from.ts)}
	case fromCursor:
		req.From = &pb.ChangesRequest_Cursor{Cursor: f.from.cursor}
	}
	return req
}

// page reads one page of a feed, from any replica, retrying while the servers
// are busy, for as long as the client lets a request take.
func (c *Client) page(ctx context.Context, req *pb.ChangesRequest) (*pb.ChangesResponse, error) {
	deadline := c.deadline(ctx)
	for {
		resp, err := c.sendRead(ctx, req.Keyspace, &pb.Request{Op: &pb.Request_Changes{Changes: req}})
		wait := retryPause
		var e *Error
		switch {
		case err == nil && resp.GetChanges() == nil:
			return nil, unexpectedResponse()
		// The history moved on as the round continued: again.
		case errors.Is(err, ErrSnapshotExpired):
		case errors.Is(err, ErrOverloaded) && errors.As(err, &e):
			wait = retryWait(e)
		default:
			return resp.GetChanges(), err
		}
		if time.Until(deadline) <= wait {
			return nil, err
		}
		c.pause(ctx, wait)
	}
}

// pageCursor is a position in one keyspace's feed, as a page gave it: not a
// subscription's.
func pageCursor(c []byte) From { return From{kind: fromCursor, cursor: c} }

// cursorWith returns the subscription's cursor, with keyspace `moved`, if
// any, at `at`. It has the same form as the Rust client's.
func (s *Subscription) cursorWith(moved *feed, at From) Cursor {
	be := binary.BigEndian
	v := be.AppendUint16([]byte{subscriptionCursor}, uint16(len(s.feeds)))
	for _, f := range s.feeds {
		from := f.from
		if f == moved {
			from = at
		}
		v = be.AppendUint16(v, uint16(len(f.keyspace)))
		v = append(v, f.keyspace...)
		switch from.kind {
		case fromBeginning:
			v = append(v, 0)
		case fromTimestamp:
			v = be.AppendUint64(append(v, 2), uint64(from.ts))
		case fromCursor:
			v = be.AppendUint32(append(v, 3), uint32(len(from.cursor)))
			v = append(v, from.cursor...)
		default:
			// Invariant: begin replaces `now` before any event, and
			// refuses no start at all.
			panic("zeta: a cursor taken at an unfixed position")
		}
	}
	for _, b := range []*pb.Bound{s.start, s.end} {
		b := boundBytes(b)
		v = append(be.AppendUint32(v, uint32(len(b))), b...)
	}
	return v
}

// boundBytes returns a bound's encoding, the same for equal ones.
func boundBytes(b *pb.Bound) []byte {
	// It has no text that could be invalid, the only error there is: the
	// encoder checked it, or it was decoded.
	v, _ := proto.MarshalOptions{Deterministic: true}.Marshal(b)
	return v
}

// decodeSubscription returns each keyspace's position in a subscription
// cursor, in the order of names (sorted), which must be the keyspaces it was
// taken for, as start and end must be its bounds.
func decodeSubscription(c []byte, names []string, start, end *pb.Bound) ([]From, error) {
	be := binary.BigEndian
	short := false
	// take returns the next n bytes, or zeros once there are too few.
	take := func(n int) []byte {
		if short || len(c) < n {
			short = true
			return make([]byte, min(n, 8))
		}
		b := c[:n]
		c = c[n:]
		return b
	}
	bad := invalid("bad subscription cursor")
	others := invalid("a subscription cursor for other keyspaces")
	if take(1)[0] != subscriptionCursor {
		return nil, bad
	}
	count := int(be.Uint16(take(2)))
	if short {
		return nil, bad
	}
	if count != len(names) {
		return nil, others
	}
	froms := make([]From, 0, count)
	for _, name := range names {
		got := take(int(be.Uint16(take(2))))
		if short {
			return nil, bad
		}
		if string(got) != name {
			return nil, others
		}
		switch tag := take(1)[0]; {
		case short:
			return nil, bad
		case tag == 0:
			froms = append(froms, FromBeginning())
		case tag == 2:
			froms = append(froms, FromTimestamp(Timestamp(be.Uint64(take(8)))))
		case tag == 3:
			froms = append(froms, pageCursor(slices.Clone(take(int(be.Uint32(take(4)))))))
		default:
			return nil, bad
		}
		if short {
			return nil, bad
		}
	}
	same := true
	for _, now := range []*pb.Bound{start, end} {
		var then pb.Bound
		if proto.Unmarshal(take(int(be.Uint32(take(4)))), &then) != nil || short {
			return nil, bad
		}
		same = same && bytes.Equal(boundBytes(&then), boundBytes(now))
	}
	if len(c) != 0 {
		return nil, bad
	}
	if !same {
		return nil, invalid("a subscription cursor for other primary keys")
	}
	return froms, nil
}
