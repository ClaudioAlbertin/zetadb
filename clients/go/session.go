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

// session is a client session in one range, and the sequence numbers in
// flight in it. The client's lock guards it.
type session struct {
	id   [16]byte
	next uint64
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
func (s *shared) expire(rng uint32, x *session) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sessions[rng] == x {
		delete(s.sessions, rng)
	}
	x.wakeLocked()
}

// tryTakeSeq returns another number in the range's session, if one is free
// now.
func (s *shared) tryTakeSeq(rng uint32) (seqHeld, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if x := s.sessions[rng]; x != nil {
		return x.takeLocked()
	}
	return seqHeld{}, false
}

// takeSeq returns a number in the range's session, registering one first if
// there is none.
func (c *Client) takeSeq(ctx context.Context, rng uint32, deadline time.Time) (seqHeld, error) {
	s := c.shared
	for {
		s.mu.Lock()
		x := s.sessions[rng]
		if x == nil {
			s.mu.Unlock()
			if err := c.register(ctx, rng, deadline); err != nil {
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

func (c *Client) register(ctx context.Context, rng uint32, deadline time.Time) error {
	s := c.shared
	// One registration at a time per range; a range that elects a leader
	// holds up no other range's.
	s.mu.Lock()
	if s.sessions[rng] != nil {
		s.mu.Unlock()
		return nil
	}
	if other := s.registering[rng]; other != nil {
		s.mu.Unlock()
		// Then look again, and register if that one failed.
		return c.waitFor(ctx, other, deadline)
	}
	done := make(chan struct{})
	s.registering[rng] = done
	s.mu.Unlock()

	x := &session{}
	rand.Read(x.id[:]) // It never fails.
	req := &pb.Request{Op: &pb.Request_RegisterSession{RegisterSession: &pb.RegisterSessionRequest{
		Session: x.id[:], Range: rng,
	}}}
	// Registering is idempotent, so it is retried freely. Whether it
	// happened or not, the caller's write did not.
	_, err := c.send(ctx, req, rng, deadline, new(bool))
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.registering, rng)
	close(done)
	if err == nil {
		s.sessions[rng] = x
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

// callInSession sends a write of keyspace in the client session (R-API-6):
// retried until it is answered or the deadline passes, and executed at most
// once.
func (c *Client) callInSession(ctx context.Context, keyspace string, req *pb.Request, deadline time.Time) (*pb.Response, error) {
	rng, err := c.rangeOf(ctx, deadline, keyspace)
	if err != nil {
		return nil, err
	}
	pause := firstPause
	for {
		h, err := c.takeSeq(ctx, rng, deadline)
		if err != nil {
			return nil, err
		}
		req.Origin = h.origin()
		maybeExecuted := false
		resp, err := c.send(ctx, req, rng, deadline, &maybeExecuted)
		c.shared.release(h)
		if !errors.Is(err, errSessionExpired) {
			return resp, err
		}
		c.shared.expire(rng, h.s)
		if maybeExecuted {
			return nil, expiredUnanswered()
		}
		// Never executed: send it again in a new session.
		if rng, err = c.rangeAgain(ctx, keyspace, &pause, deadline); err != nil {
			return nil, err
		}
	}
}

// rangeAgain returns the range of a write to keyspace that a session was
// refused for, after a growing pause (R-LAT-4). If no node knew the keyspace,
// the write went to the meta range, and was refused where the keyspace is,
// which has no such session: look it up again, or every new session would be
// refused too (R-PART-6).
func (c *Client) rangeAgain(ctx context.Context, keyspace string, pause *time.Duration, deadline time.Time) (uint32, error) {
	c.pause(ctx, min(*pause, time.Until(deadline)))
	*pause = min(2**pause, maxPause)
	return c.rangeOf(ctx, deadline, keyspace)
}

// batchedWrite is a write of a batch that has no answer yet.
type batchedWrite struct {
	// at is its place in the caller's list.
	at  int
	req *pb.Request
	seq seqHeld
	// maybeExecuted: an earlier send may have applied it.
	maybeExecuted bool
}

// writeBatchIn sends writes, all of range rng, or all of one keyspace whose
// range is not known yet, as batches in its session,
// and puts each one's result in out. Each batch takes as many sequence
// numbers as are free and writes as fit in a request, at least one, so
// concurrent batches never wait on each other's (R-API-6, R-API-8). Each
// write is retried, and fails, as one sent alone would be. After an error,
// the writes without a result in out never ran. ops is the caller's list.
func (c *Client) writeBatchIn(ctx context.Context, rng uint32, ops []WriteOp, rest []*batchedWrite, out []*BatchResult, deadline time.Time) error {
	pause := firstPause
	for len(rest) > 0 {
		h, err := c.takeSeq(ctx, rng, deadline)
		if err != nil {
			return err
		}
		n, size := 0, 0
		for ok := true; ok; h, ok = c.shared.tryTakeSeq(rng) {
			rest[n].seq = h
			rest[n].req.Origin = h.origin()
			size += proto.Size(rest[n].req)
			n++
			if n == len(rest) || size+proto.Size(rest[n].req) > maxBatchBytes {
				break
			}
		}
		batch := rest[:n]
		expired := c.sendBatch(ctx, rng, batch, out, deadline)
		for _, w := range batch {
			c.shared.release(w.seq)
		}
		rest = append(rest[n:], expired...)
		if len(expired) > 0 {
			if rng, err = c.rangeAgain(ctx, ops[rest[0].at].keyspace, &pause, deadline); err != nil {
				return err
			}
		}
	}
	return nil
}

// sendBatch sends one batch until each write has its result, except those
// it returns: their session expired before they ran.
func (c *Client) sendBatch(ctx context.Context, rng uint32, batch []*batchedWrite, out []*BatchResult, deadline time.Time) (expired []*batchedWrite) {
	// Writes without an answer yet go again, with the same origins, after a
	// growing pause (R-LAT-4).
	pause := firstPause
	for {
		reqs := make([]*pb.Request, len(batch))
		for i, w := range batch {
			reqs[i] = w.req
		}
		req := &pb.Request{Op: &pb.Request_Batch{Batch: &pb.BatchRequest{Ops: reqs}}}
		maybeExecuted := false
		resp, err := c.send(ctx, req, rng, deadline, &maybeExecuted)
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
			return expired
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
				c.shared.expire(rng, w.seq.s)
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
						c.shared.setLeader(rng, e.Message)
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
		if len(again) == 0 {
			return expired
		}
		batch = again
		c.pause(ctx, pause)
		pause = min(2*pause, maxPause)
	}
}
