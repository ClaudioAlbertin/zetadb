package zeta

import (
	"context"
	"crypto/rand"
	"errors"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/ClaudioAlbertin/zetadb/clients/go/internal/zetapb"
)

// Sessions (R-API-6): numbering writes so that a retry is never executed
// twice.

// sessionWindow is how many replies the server remembers per session, and
// so how many requests a client may have in flight in one.
const sessionWindow = 1024

// maxBatchBytes is about how much of a batch goes in one request, so
// that large values never fill a frame.
const maxBatchBytes = 4 << 20

// The first pause before writes that were refused go again, and the longest:
// it doubles.
const (
	firstPause = 5 * time.Millisecond
	maxPause   = 200 * time.Millisecond
)

// session is a client session of one keyspace, and the sequence numbers in
// flight in it. The client's lock guards it.
type session struct {
	keyspace string
	id       [16]byte
	next     uint64
	// oldest is the oldest number in flight, or next if there is none. A
	// new number is never sessionWindow or more past it, so its reply slot
	// is never reused while it may be retried.
	oldest   uint64
	inFlight [sessionWindow]bool
	// freed is closed when a number is released or the session expires;
	// nil while nobody waits.
	freed chan struct{}
}

// seqHeld is a sequence number in flight. It must be released.
type seqHeld struct {
	s   *session
	seq uint64
}

func (h seqHeld) origin() *pb.Origin {
	return &pb.Origin{Session: h.s.id[:], Seq: h.seq}
}

func (s *session) takeLocked() (seqHeld, bool) {
	if s.next >= s.oldest+sessionWindow {
		return seqHeld{}, false
	}
	seq := s.next
	s.next++
	s.inFlight[seq%sessionWindow] = true
	return seqHeld{s, seq}, true
}

func (s *session) wakeLocked() {
	if s.freed != nil {
		close(s.freed)
		s.freed = nil
	}
}

// release says that a number will not be sent again.
func (s *shared) release(h seqHeld) {
	s.mu.Lock()
	defer s.mu.Unlock()
	x := h.s
	x.inFlight[h.seq%sessionWindow] = false
	for x.oldest < x.next && !x.inFlight[x.oldest%sessionWindow] {
		x.oldest++
	}
	x.wakeLocked()
}

// expire forgets an expired session; the next write registers a new one.
func (s *shared) expire(x *session) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sessions[x.keyspace] == x {
		delete(s.sessions, x.keyspace)
	}
	x.wakeLocked()
}

// tryTakeSeq returns a number in the keyspace's session, if one is free now.
func (s *shared) tryTakeSeq(keyspace string) (seqHeld, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if x := s.sessions[keyspace]; x != nil {
		return x.takeLocked()
	}
	return seqHeld{}, false
}

// takeSeq returns a number in the keyspace's session, registering one with its
// group first if there is none.
func (c *Client) takeSeq(ctx context.Context, keyspace string, group uint32, deadline time.Time) (seqHeld, error) {
	s := c.shared
	for {
		s.mu.Lock()
		x := s.sessions[keyspace]
		if x == nil {
			s.mu.Unlock()
			if err := c.register(ctx, keyspace, group, deadline); err != nil {
				return seqHeld{}, err
			}
			continue
		}
		h, ok := x.takeLocked()
		if ok {
			s.mu.Unlock()
			return h, nil
		}
		// The window is full: wait for a request to finish.
		if x.freed == nil {
			x.freed = make(chan struct{})
		}
		freed := x.freed
		s.mu.Unlock()
		if err := c.waitFor(ctx, freed, deadline); err != nil {
			return seqHeld{}, err
		}
	}
}

func (c *Client) register(ctx context.Context, keyspace string, group uint32, deadline time.Time) error {
	s := c.shared
	// One registration at a time per keyspace; a group that elects a leader
	// holds up no other group's.
	s.mu.Lock()
	if s.sessions[keyspace] != nil {
		s.mu.Unlock()
		return nil
	}
	if other := s.registering[keyspace]; other != nil {
		s.mu.Unlock()
		// Then look again, and register if that one failed.
		return c.waitFor(ctx, other, deadline)
	}
	done := make(chan struct{})
	s.registering[keyspace] = done
	s.mu.Unlock()

	x := &session{keyspace: keyspace}
	rand.Read(x.id[:]) // It never fails.
	req := &pb.Request{Op: &pb.Request_RegisterSession{RegisterSession: &pb.RegisterSessionRequest{
		Session: x.id[:], Keyspace: keyspace,
	}}}
	// Registering is idempotent, so it is retried freely. Whether it
	// happened or not, the caller's write did not.
	_, err := c.send(ctx, req, group, deadline, new(bool))
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.registering, keyspace)
	close(done)
	if err == nil {
		s.sessions[keyspace] = x
	} else if errors.Is(err, ErrUnknownOutcome) {
		return c.dueTo(ctx, deadline, c.notRun(ctx))
	}
	return err
}

// waitFor waits for ch to close. An error means that the call is over.
func (c *Client) waitFor(ctx context.Context, ch <-chan struct{}, deadline time.Time) error {
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
	case <-timer.C:
	}
	return c.notRun(ctx)
}

// callInSession sends a write or a transaction in the client session of
// keyspace, the first that it names (R-API-6), to the node at `to` first if given:
// retried until it is answered or the deadline passes, and executed at most once.
func (c *Client) callInSession(ctx context.Context, keyspace, to string, req *pb.Request, deadline time.Time) (*pb.Response, error) {
	group, err := c.groupOf(ctx, deadline, keyspace)
	if err != nil {
		return nil, err
	}
	pause := firstPause
	for {
		h, err := c.takeSeq(ctx, keyspace, group, deadline)
		if err != nil {
			return nil, err
		}
		req.Origin = h.origin()
		maybeExecuted := false
		resp, err := c.sendTo(ctx, req, group, to, deadline, &maybeExecuted)
		c.shared.release(h)
		if !errors.Is(err, errSessionExpired) {
			if to != "" && err != nil {
				c.nearLeaderFailed(err)
			}
			return resp, err
		}
		c.shared.expire(h.s)
		if maybeExecuted {
			return nil, expiredUnanswered()
		}
		// Never executed: send it again in a new session.
		if group, err = c.groupAgain(ctx, keyspace, &pause, deadline); err != nil {
			return nil, err
		}
	}
}

// groupAgain returns the group of a write to keyspace that a session was
// refused for, after a growing pause (R-LAT-4). If no node knew the keyspace,
// it is looked up again (R-PART-6).
func (c *Client) groupAgain(ctx context.Context, keyspace string, pause *time.Duration, deadline time.Time) (uint32, error) {
	c.pause(ctx, min(*pause, time.Until(deadline)))
	*pause = min(2**pause, maxPause)
	return c.groupOf(ctx, deadline, keyspace)
}

// batchedWrite is a write of a batch that has no answer yet.
type batchedWrite struct {
	// at is its place in the caller's list.
	at       int
	keyspace string
	req      *pb.Request
	seq      seqHeld
	// maybeExecuted: an earlier send may have applied it.
	maybeExecuted bool
}

// writeBatchIn sends writes, all of group group, or all of one keyspace whose
// group is not known yet, as batches, each write in its keyspace's session,
// and puts each one's result in out. Each batch takes as many writes as there
// are free sequence numbers for and as fit in a request, at least one, so
// concurrent batches never wait on each other's (R-API-6, R-API-8). Each
// write is retried, and fails, as one sent alone would be. After an error,
// the writes without a result in out never ran. ops is the caller's list.
func (c *Client) writeBatchIn(ctx context.Context, group uint32, ops []WriteOp, rest []*batchedWrite, out []*BatchResult, deadline time.Time) error {
	pause := firstPause
	for len(rest) > 0 {
		h, err := c.takeSeq(ctx, ops[rest[0].at].keyspace, group, deadline)
		if err != nil {
			return err
		}
		n, size := 0, 0
		for ok := true; ok; h, ok = c.shared.tryTakeSeq(ops[rest[n].at].keyspace) {
			rest[n].seq = h
			rest[n].req.Origin = h.origin()
			size += proto.Size(rest[n].req)
			n++
			if n == len(rest) || n == sessionWindow || size+proto.Size(rest[n].req) > maxBatchBytes {
				break
			}
		}
		batch := rest[:n]
		expired := c.sendBatch(ctx, group, batch, out, deadline)
		for _, w := range batch {
			c.shared.release(w.seq)
		}
		rest = append(rest[n:], expired...)
		if len(expired) > 0 {
			if group, err = c.groupAgain(ctx, ops[rest[0].at].keyspace, &pause, deadline); err != nil {
				return err
			}
		}
	}
	return nil
}

// sendBatch sends one batch until each write has its result, except those
// it returns: their session expired before they ran.
func (c *Client) sendBatch(ctx context.Context, group uint32, batch []*batchedWrite, out []*BatchResult, deadline time.Time) (expired []*batchedWrite) {
	// Writes without an answer yet go again, with the same origins, after a
	// growing pause (R-LAT-4).
	pause := firstPause
	// Whether some are for another group than the others, as a shard moved.
	moved := false
	for len(batch) > 0 {
		var next []*batchedWrite
		if moved {
			// What is in another group than the first goes next.
			known := group
			at := func(w *batchedWrite) uint32 {
				if g, ok := c.shared.placement(w.keyspace); ok {
					return g
				}
				return known
			}
			group = at(batch[0])
			var now []*batchedWrite
			for _, w := range batch {
				if at(w) == group {
					now = append(now, w)
				} else {
					next = append(next, w)
				}
			}
			batch = now
		}
		reqs := make([]*pb.Request, len(batch))
		for i, w := range batch {
			reqs[i] = w.req
		}
		req := &pb.Request{Op: &pb.Request_Batch{Batch: &pb.BatchRequest{Ops: reqs}}}
		maybeExecuted := false
		resp, err := c.send(ctx, req, group, deadline, &maybeExecuted)
		results := resp.GetBatch().GetResults()
		if err == nil && len(results) != len(batch) {
			err = unexpectedAnswer()
		}
		if err != nil {
			// The later batches have not been sent, and go on: this one may
			// be too large, for example.
			for _, w := range batch {
				out[w.at] = &BatchResult{Err: err}
				if (maybeExecuted || w.maybeExecuted) && !errors.Is(err, ErrUnknownOutcome) {
					final := c.unanswered(ctx)
					if errors.Is(err, context.DeadlineExceeded) {
						final = c.dueTo(ctx, deadline, final)
					}
					out[w.at].Err = final
				}
			}
			batch = next
			continue
		}
		late := time.Until(deadline) <= pause
		var again []*batchedWrite
		for i, w := range batch {
			w.maybeExecuted = w.maybeExecuted || maybeExecuted
			if o := results[i].GetWrite(); o != nil {
				out[w.at] = &BatchResult{WriteOutcome: outcomeFromPB(o)}
				continue
			}
			if results[i].GetError() == nil {
				out[w.at] = &BatchResult{Err: unexpectedAnswer()}
				continue
			}
			e := errorFromPB(results[i].GetError())
			var final error = e
			switch e.kind {
			case errSessionExpired:
				c.shared.expire(w.seq.s)
				if !w.maybeExecuted {
					expired = append(expired, w)
					continue
				}
				final = expiredUnanswered()
			case ErrOverloaded, errNotLeader, ErrUnavailable:
				if !late {
					if e.kind == ErrUnavailable {
						w.maybeExecuted = true
					}
					if e.kind == errNotLeader {
						its := group
						if g := results[i].GetError().Group; g != nil {
							its = *g
							moved = moved || its != group
							c.shared.place(w.keyspace, its)
						}
						c.shared.setLeader(its, e.Message)
					}
					again = append(again, w)
					continue
				}
				// This attempt never ran, or may have, or an earlier one.
				if w.maybeExecuted || e.kind == ErrUnavailable {
					final = c.dueTo(ctx, deadline, c.unanswered(ctx))
				} else if e.kind == errNotLeader {
					final = c.dueTo(ctx, deadline, c.notRun(ctx))
				}
			case ErrDeadlineExceeded:
				if w.maybeExecuted {
					final = c.unanswered(ctx)
				}
				final = c.dueTo(ctx, deadline, final)
			case ErrLimitExceeded:
				if w.maybeExecuted {
					final = refusedUnanswered(e.Message)
				}
			}
			out[w.at] = &BatchResult{Err: final}
		}
		if len(again) > 0 {
			c.pause(ctx, pause)
			pause = min(2*pause, maxPause)
		}
		batch = append(next, again...)
	}
	return expired
}
