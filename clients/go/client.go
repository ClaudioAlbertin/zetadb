// Package zeta is the Go client for Zeta, a distributed key-value database.
//
// A [Client] holds one multiplexed connection to each node it talks to. It
// finds the node that leads the range holding each keyspace, follows the
// cluster through failovers, and retries what is safe to retry: a write is
// numbered in a session, so that a retry after a lost answer is never
// applied twice (except for a transaction across ranges).
//
// Every call ends with its context. One whose context has no deadline ends
// after 5 seconds, unless [Client.WithTimeout] sets another time.
//
// docs/client-go.md in Zeta's repository is the guide.
package zeta

import (
	"context"
	"iter"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/ClaudioAlbertin/zetadb/clients/go/internal/zetapb"
)

const (
	// MaxBatchOps is the most keys in one [Client.GetMany], and the most
	// writes in one [Client.WriteMany].
	MaxBatchOps = 1000

	defaultTimeout = 5 * time.Second
	// maxTimeout is the longest the protocol can carry, about 49 days.
	maxTimeout = (1<<32 - 1) * time.Millisecond
	// loadInFlight is how many batches of a Load are in flight at once.
	loadInFlight = 4
)

// Client is a handle to a Zeta cluster. Any number of goroutines can use it
// at once. Handles made from it with [Client.WithTimeout] and
// [Client.WithReadMode] share its connections and session.
type Client struct {
	shared *shared
	// timeout is nil unless WithTimeout set it.
	timeout *time.Duration
	mode    ReadMode
}

// shared is what a client's handles have in common.
type shared struct {
	seeds []string
	// sessionTS is the latest timestamp any request was served at
	// (R-CONS-6).
	sessionTS atomic.Uint64
	// closed is closed by Close.
	closed chan struct{}

	// mu guards the rest. It is never held while waiting.
	mu       sync.Mutex
	nextSeed uint32
	// near holds the live nodes in the client's zone, to which reads in
	// every mode but strong go (PreferZone); empty: any node.
	near []string
	// conns holds the open connections, and dials those being opened, by
	// node address.
	conns map[string]*conn
	dials map[string]*dial
	// leaders is each range's leader as last heard; empty: unknown. There
	// is one entry per range of the cluster.
	leaders []string
	// placements is each keyspace's range, as a node reported it. A
	// keyspace never moves until ranges split, so an entry never goes
	// stale. At most maxPlacements entries.
	placements map[string]uint32
	// sessions holds the client session in each range, once registered,
	// and registering the registrations under way.
	sessions    map[uint32]*session
	registering map[uint32]chan struct{}
}

// Connect connects to a cluster. The seeds are the client addresses
// ("host:port") of any of its nodes; the client finds the others by itself.
// It fails if no seed can be reached. Close the client when done.
func Connect(ctx context.Context, seeds ...string) (*Client, error) {
	if len(seeds) == 0 {
		return nil, invalid("no seed addresses")
	}
	c := &Client{
		shared: &shared{
			seeds:       append([]string(nil), seeds...),
			closed:      make(chan struct{}),
			conns:       make(map[string]*conn),
			dials:       make(map[string]*dial),
			leaders:     make([]string, 1),
			placements:  make(map[string]uint32),
			sessions:    make(map[uint32]*session),
			registering: make(map[uint32]chan struct{}),
		},
	}
	// Learn the ranges, and fail fast if no seed is reachable at all.
	var err error
	for range seeds {
		if err = c.topology(ctx, c.deadline(ctx)); err == nil {
			return c, nil
		}
		if ctx.Err() != nil {
			err = c.notRun(ctx)
			break
		}
	}
	c.Close()
	return nil, err
}

// Close closes the client's connections, for every handle that shares them.
// Calls under way fail; writes among them may or may not have been applied.
// Later ones fail with [ErrClosed].
func (c *Client) Close() {
	s := c.shared
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.isClosed() {
		return
	}
	close(s.closed)
	for _, cn := range s.conns {
		cn.close()
	}
	clear(s.conns)
}

// WithTimeout returns a handle whose calls take at most d, retries included,
// or less if their context ends sooner.
func (c *Client) WithTimeout(d time.Duration) *Client {
	h := *c
	h.timeout = new(min(d, maxTimeout))
	return &h
}

// WithReadMode returns a handle whose reads use mode. It shares this one's
// session: what either writes or reads, the other's session reads see.
func (c *Client) WithReadMode(mode ReadMode) *Client {
	h := *c
	h.mode = mode
	return &h
}

// SessionTS returns the latest timestamp any request of this client was
// served at: a write's commit, or a read's snapshot. It can go into
// [ReadAsOf].
func (c *Client) SessionTS() Timestamp { return Timestamp(c.shared.sessionTS.Load()) }

// toMeta sends a request that goes to the meta range.
func (c *Client) toMeta(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	return c.send(ctx, req, metaRange, c.deadline(ctx), new(bool))
}

// CreateKeyspace creates a keyspace with the indexes given:
//
//	db.CreateKeyspace(ctx, "users", zeta.UniqueIndex("email"), zeta.Index("status"))
//
// Creating one that exists with the same definition succeeds.
func (c *Client) CreateKeyspace(ctx context.Context, name string, opts ...KeyspaceOption) error {
	req := &pb.CreateKeyspaceRequest{Name: name}
	for _, o := range opts {
		o.applyKeyspace(req)
	}
	_, err := c.toMeta(ctx, &pb.Request{Op: &pb.Request_CreateKeyspace{CreateKeyspace: req}})
	return err
}

// CreateIndex adds an index to a keyspace. It starts empty: records already
// there are not in it until they are given keys in it: see
// [Client.AddIndexKeys].
func (c *Client) CreateIndex(ctx context.Context, keyspace string, index IndexDef) error {
	_, err := c.toMeta(ctx, &pb.Request{Op: &pb.Request_CreateIndex{CreateIndex: &pb.CreateIndexRequest{
		Keyspace: keyspace, Index: index.encode()}}})
	return err
}

// PreferZone sends reads in every mode but strong to the live nodes in
// zone, the zone this client runs in, rather than to any node. The nodes
// are listed once, now: call it again to see nodes that joined or left
// since. With an empty zone, or no live node in it, reads go to any node.
// It returns how many nodes are near, and applies to every handle that
// shares this client's connections.
func (c *Client) PreferZone(ctx context.Context, zone string) (int, error) {
	var near []string
	if zone != "" {
		nodes, err := c.Admin().Nodes(ctx)
		if err != nil {
			return 0, err
		}
		for _, n := range nodes {
			if n.Zone == zone && n.Live && !n.Removed && n.Addr != "" {
				near = append(near, n.Addr)
			}
		}
	}
	c.shared.mu.Lock()
	defer c.shared.mu.Unlock()
	c.shared.near = near
	return len(near), nil
}

// Put writes a record as given, whether it exists or not: this value, the
// index keys among opts and no others, and an expiry only with [TTL]. It
// returns the new version.
//
// [Client.Insert] only creates a record, and [Client.Update] changes the value
// of one and keeps its index keys.
func (c *Client) Put(ctx context.Context, keyspace string, pk Tuple, value []byte, opts ...PutOption) (version uint64, err error) {
	o, err := c.write(ctx, PutOp(keyspace, pk, value, opts...))
	return o.Version, err
}

// Insert creates a record and returns its version. It fails with
// [ErrAlreadyExists] if there is one with this primary key.
func (c *Client) Insert(ctx context.Context, keyspace string, pk Tuple, value []byte, opts ...InsertOption) (version uint64, err error) {
	o, err := c.write(ctx, InsertOp(keyspace, pk, value, opts...))
	return o.Version, err
}

// Update replaces an existing record's value and keeps its index keys. The
// record then never expires, unless given a [TTL]. Update returns the new
// version, and fails with [ErrNotFound] if there is no such record.
func (c *Client) Update(ctx context.Context, keyspace string, pk Tuple, value []byte, opts ...UpdateOption) (version uint64, err error) {
	o, err := c.write(ctx, UpdateOp(keyspace, pk, value, opts...))
	return o.Version, err
}

// Delete removes a record and all its index keys. It returns whether there
// was one.
func (c *Client) Delete(ctx context.Context, keyspace string, pk Tuple, opts ...DeleteOption) (existed bool, err error) {
	o, err := c.write(ctx, DeleteOp(keyspace, pk, opts...))
	return o.Existed, err
}

// Increment adds delta, which may be negative, to a record whose value is a
// number (see [EncodeNumber]), and returns the sum. A missing record counts as
// zero, and is created. If the sum would lie outside [Min] and [Max], nothing
// changes, and it fails with [ErrOutOfRange].
func (c *Client) Increment(ctx context.Context, keyspace string, pk Tuple, delta int64, opts ...IncrementOption) (value int64, err error) {
	o, err := c.write(ctx, IncrementOp(keyspace, pk, delta, opts...))
	return o.Value, err
}

// AddIndexKeys gives an existing record more index keys, and returns its new
// version. It fails with [ErrNotFound] if there is no such record.
func (c *Client) AddIndexKeys(ctx context.Context, keyspace string, pk Tuple, opts ...IndexKeysOption) (version uint64, err error) {
	o, err := c.write(ctx, AddIndexKeysOp(keyspace, pk, opts...))
	return o.Version, err
}

// RemoveIndexKeys takes index keys from an existing record, and returns its
// new version. It fails with [ErrNotFound] if there is no such record.
func (c *Client) RemoveIndexKeys(ctx context.Context, keyspace string, pk Tuple, opts ...IndexKeysOption) (version uint64, err error) {
	o, err := c.write(ctx, RemoveIndexKeysOp(keyspace, pk, opts...))
	return o.Version, err
}

// SetTTL has an existing record expire once ttl has passed from now, whenever
// it was to expire before, or never if it is [NoTTL]. As with [TTL], one under
// a millisecond is refused. The record's value, index keys and version stay.
// SetTTL returns the version, and fails with [ErrNotFound] if the record is
// missing or has expired.
func (c *Client) SetTTL(ctx context.Context, keyspace string, pk Tuple, ttl time.Duration, opts ...SetTTLOption) (version uint64, err error) {
	o, err := c.write(ctx, SetTTLOp(keyspace, pk, ttl, opts...))
	return o.Version, err
}

func (c *Client) write(ctx context.Context, op WriteOp) (WriteOutcome, error) {
	var e encoder
	req := e.write(op).alone
	if e.err != nil {
		return WriteOutcome{}, e.err
	}
	resp, err := c.callInSession(ctx, op.keyspace, req, c.deadline(ctx))
	if err != nil {
		return WriteOutcome{}, op.failure(err)
	}
	if resp.GetWrite() == nil {
		return WriteOutcome{}, unexpectedAnswer()
	}
	return outcomeFromPB(resp.GetWrite()), nil
}

// Txn runs a transaction: if everything it requires holds, its operations are
// applied in order, all or nothing.
//
//	_, err := db.Txn(ctx,
//		zeta.Require("users", zeta.Key(user), zeta.IfExists()),
//		zeta.IncrementOp("stock", zeta.Key(item), -1, zeta.Min(0)),
//		zeta.InsertOp("orders", zeta.Key(user, id), order))
//
// The requirements are checked before any operation, wherever they stand. Txn
// returns each operation's outcome. An aborted transaction fails with an
// [*AbortedError] that says which parts failed; nothing was applied.
//
// One whose keyspaces lie in several ranges is not sent again once it may
// have run, as it could then be applied twice: if its answer is lost, it
// fails with [ErrUnknownOutcome] at once.
func (c *Client) Txn(ctx context.Context, parts ...TxnPart) ([]WriteOutcome, error) {
	var e encoder
	txn := &pb.TxnRequest{}
	var ops []WriteOp
	var required, written []string // Their keyspaces.
	for _, p := range parts {
		switch p := p.(type) {
		case Requirement:
			txn.Conditions = append(txn.Conditions, e.require(p))
			required = append(required, p.keyspace)
		case WriteOp:
			txn.Ops = append(txn.Ops, e.write(p).inTxn)
			ops = append(ops, p)
			written = append(written, p.keyspace)
		default:
			e.fail(invalid("a nil part of a transaction"))
		}
	}
	if e.err != nil {
		return nil, e.err
	}
	keyspaces := append(required, written...)
	if len(keyspaces) == 0 {
		return nil, invalid("an empty transaction")
	}
	// It goes to its anchor's range: that of its first condition, or else
	// of its first operation (R-TXN-6).
	anchor := keyspaces[0]
	req := &pb.Request{Op: &pb.Request_Txn{Txn: txn}}
	deadline := c.deadline(ctx)
	crosses, err := c.crossesRanges(ctx, deadline, keyspaces)
	if err != nil {
		return nil, err
	}
	var resp *pb.Response
	if crosses {
		// The server does not know such a transaction again (T-059), so it
		// is not sent again once it may have run.
		var rng uint32
		if rng, err = c.rangeOf(ctx, deadline, anchor); err == nil {
			resp, err = c.send(ctx, req, rng, deadline, new(bool))
		}
	} else {
		resp, err = c.callInSession(ctx, anchor, req, deadline)
	}
	if err != nil {
		return nil, err
	}
	if resp.GetTxn() == nil {
		return nil, unexpectedAnswer()
	}
	return txnOutcomeFromPB(resp.GetTxn(), ops)
}

// WriteMany performs many single writes, in any keyspaces, and returns each
// one's result in the order of ops. They run in no particular order, not even
// two of the same record, and are not atomic as a group: use [Client.Txn] for
// either. Each write is applied at most once. At most [MaxBatchOps].
//
// An error in place of the results means that there were too many, and none of
// them was sent.
func (c *Client) WriteMany(ctx context.Context, ops []WriteOp) ([]WriteResult, error) {
	if len(ops) > MaxBatchOps {
		return nil, overLimit("batch size")
	}
	deadline := c.deadline(ctx)
	results := make([]*WriteResult, len(ops))
	byRange := make(map[uint32][]*batchedWrite)
	var ranges []uint32
	for i, op := range ops {
		var e encoder
		req := e.write(op).alone
		var rng uint32
		err := e.err
		if err == nil {
			rng, err = c.rangeOf(ctx, deadline, op.keyspace)
		}
		if err != nil {
			results[i] = &WriteResult{Err: err} // It alone.
			continue
		}
		if byRange[rng] == nil {
			ranges = append(ranges, rng)
		}
		byRange[rng] = append(byRange[rng], &batchedWrite{at: i, req: req})
	}
	for _, rng := range ranges {
		if err := c.writeManyIn(ctx, rng, byRange[rng], results, deadline); err != nil {
			// The writes answered before it keep their answers.
			for _, w := range byRange[rng] {
				if results[w.at] == nil {
					results[w.at] = &WriteResult{Err: err}
				}
			}
		}
	}
	out := make([]WriteResult, len(ops))
	for i, r := range results {
		out[i] = *r // Invariant: each write was answered, or failed above.
		out[i].Err = ops[i].failure(out[i].Err)
	}
	return out, nil
}

// Load performs any number of writes, in no particular order: batches of up to
// [MaxBatchOps] and a few megabytes, some in flight at once, each with the
// client's timeout. It stops at the first write that fails, with a
// [*LoadError]; the writes before it, and some after, may have been applied.
// It returns how many it knows were, whether it fails or not. What ops yields
// must not change until Load returns: a buffer used again for the next value
// would spoil the last.
func (c *Client) Load(ctx context.Context, ops iter.Seq[WriteOp]) (written uint64, err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	next, stop := iter.Pull(ops)
	defer stop()
	type result struct {
		written uint64
		err     error
	}
	results := make(chan result, loadInFlight)
	var taken uint64 // How many are in a batch.
	var op WriteOp   // Taken from ops, and in no batch yet, if waiting.
	more, waiting := true, false
	inFlight := 0
	for {
		for more && err == nil && inFlight < loadInFlight {
			var batch []WriteOp
			for size := 0; len(batch) < MaxBatchOps; waiting = false {
				if !waiting {
					if op, more = next(); !more {
						break
					}
					waiting = true
				}
				// Without the keys, as WriteMany splits what is too large.
				size += op.longestValue() + 128
				if len(batch) > 0 && size > maxBatchBytes {
					break // It begins the next batch.
				}
				batch = append(batch, op)
			}
			if len(batch) == 0 {
				break
			}
			first := taken
			taken += uint64(len(batch))
			inFlight++
			go func() {
				var r result
				each, err := c.WriteMany(ctx, batch)
				if err != nil {
					r.err = &LoadError{Position: first, Err: err}
				}
				for i, w := range each {
					if w.Err == nil {
						r.written++
					} else if r.err == nil {
						r.err = &LoadError{Position: first + uint64(i), Err: w.Err}
					}
				}
				results <- r
			}()
		}
		if inFlight == 0 {
			return written, err
		}
		r := <-results
		inFlight--
		written += r.written
		if r.err != nil && err == nil {
			err = r.err
			cancel()
		}
	}
}

// DeleteRange deletes every record of keyspace whose primary key is from start
// to end, as in a [KeyRange], in steps of at most 1000 records, each with the
// client's timeout. It is not atomic: a record written into the range behind
// the steps survives. It returns how many it deleted, too few if a step had to
// be tried again; after an error, how many before it.
func (c *Client) DeleteRange(ctx context.Context, keyspace string, start, end Bound) (deleted uint64, err error) {
	var e encoder
	from, to := e.bound(start), e.bound(end)
	if e.err != nil {
		return 0, e.err
	}
	for {
		deadline := c.deadline(ctx)
		rng, err := c.rangeOf(ctx, deadline, keyspace)
		if err != nil {
			return deleted, err
		}
		resp, err := c.send(ctx, &pb.Request{Op: &pb.Request_DeleteRange{DeleteRange: &pb.DeleteRangeRequest{
			Keyspace: keyspace, Start: from, End: to}}}, rng, deadline, new(bool))
		if err != nil {
			return deleted, err
		}
		d := resp.GetDeleteRange()
		if d == nil {
			return deleted, unexpectedAnswer()
		}
		deleted += uint64(d.GetDeleted())
		if d.GetNext() == nil {
			return deleted, nil
		}
		from = d.GetNext()
	}
}

// DeletePrefix deletes every record of keyspace whose primary key begins with
// prefix, as [Client.DeleteRange] does. It refuses an empty prefix, which
// every key begins with: to delete them all, use DeleteRange, [Unbounded].
func (c *Client) DeletePrefix(ctx context.Context, keyspace string, prefix Tuple) (deleted uint64, err error) {
	if len(prefix) == 0 {
		return 0, invalid("an empty prefix would delete every record")
	}
	return c.DeleteRange(ctx, keyspace, Included(prefix), Included(prefix))
}
