// Package zeta is the Go client for Zeta, a distributed key-value database.
//
// A [Client] holds one multiplexed connection to each node it talks to. It
// finds the node that leads the range holding each keyspace, follows the
// cluster through failovers, and retries what is safe to retry: a write is
// numbered in a session, so that a retry after a lost answer is never
// applied twice (except for a transaction across ranges).
//
// Every call takes a context and also has a deadline: the client's timeout,
// 5 seconds unless [Client.WithTimeout] sets another. Whichever ends first
// ends the call.
//
// docs/client-go.md in Zeta's repository is the guide.
package zeta

import (
	"context"
	"errors"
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
	shared  *shared
	timeout time.Duration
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
		timeout: defaultTimeout,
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

// WithTimeout returns a handle whose calls take at most d, retries
// included. A context can only make a call end sooner.
func (c *Client) WithTimeout(d time.Duration) *Client {
	h := *c
	h.timeout = min(d, maxTimeout)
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

// admin sends a request that goes to the meta range.
func (c *Client) admin(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	return c.send(ctx, req, metaRange, c.deadline(ctx), new(bool))
}

// CreateKeyspace creates a keyspace with these secondary indexes. Whether it
// keeps a change feed is the cluster's default. Creating one that exists
// with the same definition succeeds.
func (c *Client) CreateKeyspace(ctx context.Context, name string, indexes ...IndexDef) error {
	return c.CreateKeyspaceWith(ctx, name, indexes, nil)
}

// CreateKeyspaceWith is [Client.CreateKeyspace] for a keyspace that keeps a
// change feed or not, as changes says; nil: the cluster's default.
func (c *Client) CreateKeyspaceWith(ctx context.Context, name string, indexes []IndexDef, changes *bool) error {
	_, err := c.admin(ctx, &pb.Request{Op: &pb.Request_CreateKeyspace{CreateKeyspace: &pb.CreateKeyspaceRequest{
		Name: name, Indexes: indexDefsToPB(indexes), Changes: changes}}})
	return err
}

// CreateIndex adds an index to a keyspace. It starts empty: records already
// there are not in it until they are given keys in it, with [AddKeys].
func (c *Client) CreateIndex(ctx context.Context, keyspace string, index IndexDef) error {
	_, err := c.admin(ctx, &pb.Request{Op: &pb.Request_CreateIndex{CreateIndex: &pb.CreateIndexRequest{
		Keyspace: keyspace, Index: &pb.IndexDef{Name: index.Name, Unique: index.Unique}}}})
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
		nodes, err := c.Nodes(ctx)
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

// Nodes lists the cluster's nodes.
func (c *Client) Nodes(ctx context.Context) ([]Node, error) {
	return c.nodes(ctx, &pb.NodesRequest{Action: pb.NodesRequest_LIST})
}

// RemoveNodes removes nodes from the cluster for good: every range takes
// their replicas out, one change at a time, and never adds them back until
// they are admitted again. It is refused if the nodes left would not hold a
// live majority. It returns the nodes after the change.
func (c *Client) RemoveNodes(ctx context.Context, slots ...uint64) ([]Node, error) {
	return c.nodes(ctx, &pb.NodesRequest{Action: pb.NodesRequest_REMOVE, Slots: slots})
}

// AdmitNodes admits removed nodes again. A node comes back with empty data,
// as a new replica.
func (c *Client) AdmitNodes(ctx context.Context, slots ...uint64) ([]Node, error) {
	return c.nodes(ctx, &pb.NodesRequest{Action: pb.NodesRequest_ADMIT, Slots: slots})
}

// EvacuateZone removes every node of a zone, as [Client.RemoveNodes] does.
func (c *Client) EvacuateZone(ctx context.Context, zone string) ([]Node, error) {
	return c.nodes(ctx, &pb.NodesRequest{Action: pb.NodesRequest_EVACUATE, Zone: zone})
}

func (c *Client) nodes(ctx context.Context, req *pb.NodesRequest) ([]Node, error) {
	resp, err := c.admin(ctx, &pb.Request{Op: &pb.Request_Nodes{Nodes: req}})
	if err != nil {
		return nil, err
	}
	if resp.GetNodes() == nil && req.Action != pb.NodesRequest_LIST {
		return nil, unexpectedAnswer()
	}
	if resp.GetNodes() == nil {
		return nil, unexpectedResponse()
	}
	var out []Node
	for _, n := range resp.GetNodes().GetNodes() {
		out = append(out, Node{Slot: n.GetSlot(), Addr: n.GetAddr(), Zone: n.GetZone(),
			Removed: n.GetRemoved(), Member: n.GetMember(), Live: n.GetLive()})
	}
	return out, nil
}

// Write performs any single write.
func (c *Client) Write(ctx context.Context, op WriteOp) (WriteOutcome, error) {
	var e encoder
	req := e.write(op).alone
	if e.err != nil {
		return WriteOutcome{}, e.err
	}
	resp, err := c.callInSession(ctx, op.keyspace(), req, c.deadline(ctx))
	if err != nil {
		return WriteOutcome{}, err
	}
	if resp.GetWrite() == nil {
		return WriteOutcome{}, unexpectedAnswer()
	}
	return outcomeFromPB(resp.GetWrite()), nil
}

// Put writes a record as given, whether it exists or not: this value, no
// index keys and no expiry, whatever it had before. It returns the new
// version. [Client.Update] keeps the index keys.
func (c *Client) Put(ctx context.Context, keyspace string, pk Tuple, value []byte) (version uint64, err error) {
	o, err := c.Write(ctx, Put{Keyspace: keyspace, PK: pk, Value: value, Keys: Keys()})
	return o.Version, err
}

// Insert creates a record and returns its version. It fails with
// [ErrAlreadyExists] if there is one with this key.
func (c *Client) Insert(ctx context.Context, keyspace string, pk Tuple, value []byte) (version uint64, err error) {
	o, err := c.Write(ctx, Put{Keyspace: keyspace, PK: pk, Value: value, Cond: NotExists()})
	if errors.Is(err, ErrConditionFailed) {
		err = &Error{kind: ErrAlreadyExists, Message: "record"}
	}
	return o.Version, err
}

// Update replaces an existing record's value and keeps its index keys. It
// then never expires. It returns the new version, and fails with
// [ErrNotFound] if there is no such record.
func (c *Client) Update(ctx context.Context, keyspace string, pk Tuple, value []byte) (version uint64, err error) {
	o, err := c.Write(ctx, Put{Keyspace: keyspace, PK: pk, Value: value, Cond: Exists()})
	if errors.Is(err, ErrConditionFailed) {
		err = &Error{kind: ErrNotFound}
	}
	return o.Version, err
}

// PutWithTTL is [Client.Put] of a record that is gone once ttl has passed,
// to the millisecond. [Client.SetTTL] changes only the time to live.
func (c *Client) PutWithTTL(ctx context.Context, keyspace string, pk Tuple, value []byte, ttl time.Duration) (version uint64, err error) {
	if ttl == 0 { // In a Put, zero means never.
		return 0, invalid("a time to live of zero")
	}
	o, err := c.Write(ctx, Put{Keyspace: keyspace, PK: pk, Value: value, Keys: Keys(), TTL: ttl})
	return o.Version, err
}

// SetTTL lets an existing record expire once ttl has passed from now,
// whenever it was to expire before. Its value, index keys and version stay.
// It returns the version, and fails with [ErrNotFound] if the record is
// missing or has expired. To keep a record for good, [Client.Write] a [SetTTL]
// with no TTL.
func (c *Client) SetTTL(ctx context.Context, keyspace string, pk Tuple, ttl time.Duration) (version uint64, err error) {
	if ttl == 0 { // In a SetTTL, zero means never.
		return 0, invalid("a time to live of zero")
	}
	o, err := c.Write(ctx, SetTTL{Keyspace: keyspace, PK: pk, TTL: ttl})
	return o.Version, err
}

// Add adds delta to a record whose value is a number (see [EncodeNumber]),
// keeping the sum within min and max, inclusive; nil: no bound.
// A missing record counts as zero. It returns the record's new version and
// value.
func (c *Client) Add(ctx context.Context, keyspace string, pk Tuple, delta int64, min, max *int64) (version uint64, value int64, err error) {
	o, err := c.Write(ctx, Add{Keyspace: keyspace, PK: pk, Delta: delta, Min: min, Max: max})
	return o.Version, o.Value, err
}

// Txn runs a transaction: if every condition holds, its operations are
// applied in order, all or nothing. It returns each operation's outcome. An
// aborted transaction fails with an [*AbortedError] that says which parts
// failed; nothing was applied.
//
// One whose keyspaces lie in several ranges is not sent again once it may
// have run, as it could then be applied twice: if its answer is lost, it
// fails with [ErrUnknownOutcome] at once.
func (c *Client) Txn(ctx context.Context, txn Txn) ([]WriteOutcome, error) {
	var e encoder
	req := &pb.Request{Op: &pb.Request_Txn{Txn: e.txn(txn)}}
	if e.err != nil {
		return nil, e.err
	}
	// It goes to its anchor's range: that of its first condition, or else
	// of its first operation (R-TXN-6).
	var keyspace string
	switch {
	case len(txn.Conditions) > 0:
		keyspace = txn.Conditions[0].Keyspace
	case len(txn.Ops) > 0:
		keyspace = txn.Ops[0].keyspace()
	default:
		return nil, invalid("an empty transaction")
	}
	deadline := c.deadline(ctx)
	crosses, err := c.crossesRanges(ctx, deadline, txn)
	if err != nil {
		return nil, err
	}
	var resp *pb.Response
	if crosses {
		// The server does not know such a transaction again (T-059), so it
		// is not sent again once it may have run.
		var rng uint32
		if rng, err = c.rangeOf(ctx, deadline, keyspace); err == nil {
			resp, err = c.send(ctx, req, rng, deadline, new(bool))
		}
	} else {
		resp, err = c.callInSession(ctx, keyspace, req, deadline)
	}
	if err != nil {
		return nil, err
	}
	if resp.GetTxn() == nil {
		return nil, unexpectedAnswer()
	}
	return txnOutcomeFromPB(resp.GetTxn())
}

// Get returns a record by primary key, or nil if there is none.
func (c *Client) Get(ctx context.Context, keyspace string, pk Tuple) (*Record, error) {
	var e encoder
	req := &pb.Request{Op: &pb.Request_Get{Get: &pb.GetRequest{Keyspace: keyspace, Pk: e.tuple(pk)}}}
	return c.record(ctx, keyspace, req, e.err)
}

// GetBy returns the record with this key in a unique index, or nil if there
// is none.
func (c *Client) GetBy(ctx context.Context, keyspace, index string, key Tuple) (*Record, error) {
	var e encoder
	req := &pb.Request{Op: &pb.Request_GetBy{GetBy: &pb.GetByRequest{Keyspace: keyspace, Index: index, Key: e.tuple(key)}}}
	return c.record(ctx, keyspace, req, e.err)
}

// record sends a read of one record, unless encoding it failed.
func (c *Client) record(ctx context.Context, keyspace string, req *pb.Request, err error) (*Record, error) {
	if err != nil {
		return nil, err
	}
	resp, err := c.sendRead(ctx, keyspace, req)
	if err != nil {
		return nil, err
	}
	if resp.GetGet() == nil {
		return nil, unexpectedResponse()
	}
	return recordFromPB(resp.GetGet().GetRecord())
}

// GetMany returns many records of one keyspace, all at one snapshot, in the
// order of pks; nil where there is none. At most [MaxBatchOps].
func (c *Client) GetMany(ctx context.Context, keyspace string, pks []Tuple) ([]*Record, error) {
	if len(pks) > MaxBatchOps {
		return nil, overLimit("batch size")
	}
	var e encoder
	keys := make([]*pb.Tuple, len(pks))
	for i, pk := range pks {
		keys[i] = e.tuple(pk)
	}
	if e.err != nil {
		return nil, e.err
	}
	out := make([]*Record, 0, len(pks))
	at := c
	for len(out) < len(pks) {
		resp, err := at.sendRead(ctx, keyspace, &pb.Request{Op: &pb.Request_GetMany{GetMany: &pb.GetManyRequest{
			Keyspace: keyspace, Pks: keys[len(out):]}}})
		if err != nil {
			return nil, err
		}
		if resp.GetGetMany() == nil {
			return nil, unexpectedResponse()
		}
		records := resp.GetGetMany().GetRecords()
		if len(records) == 0 || len(records) > len(pks)-len(out) {
			return nil, unavailable("a batched read answered with the wrong count")
		}
		for _, g := range records {
			r, err := recordFromPB(g.GetRecord())
			if err != nil {
				return nil, err
			}
			out = append(out, r)
		}
		// The rest, once values filled a response, at the same snapshot.
		at = c.WithReadMode(ReadAsOf(Timestamp(resp.GetTs())))
	}
	return out, nil
}

// Scan returns a page of a scan. It can hold fewer records than the limit,
// or even none: only one without a cursor is the last. To continue, set
// req.Cursor to the page's.
func (c *Client) Scan(ctx context.Context, req ScanRequest) (*ScanPage, error) {
	var e encoder
	r := &pb.ScanRequest{Keyspace: req.Keyspace, Index: req.Index, Start: e.bound(req.Start), End: e.bound(req.End),
		Reverse: req.Reverse, Limit: req.Limit, Cursor: req.Cursor}
	if e.err != nil {
		return nil, e.err
	}
	resp, err := c.sendRead(ctx, req.Keyspace, &pb.Request{Op: &pb.Request_Scan{Scan: r}})
	if err != nil {
		return nil, err
	}
	s := resp.GetScan()
	if s == nil {
		return nil, unexpectedResponse()
	}
	page := &ScanPage{TS: Timestamp(resp.GetTs())}
	if len(s.GetCursor()) > 0 {
		page.Cursor = s.GetCursor()
	}
	for _, i := range s.GetItems() {
		key, err := tupleFromPB(i.GetKey())
		if err != nil {
			return nil, err
		}
		r, err := recordFromPB(i.GetRecord())
		if err != nil {
			return nil, err
		}
		if r == nil {
			return nil, unavailable("malformed response: a scan item without a record")
		}
		page.Items = append(page.Items, ScanItem{Key: key, Record: *r})
	}
	return page, nil
}

// WriteMany performs many single writes, in any keyspaces, and returns each
// one's result in the order of ops. They run in no particular order, not even
// two of the same record, and are not atomic as a group: use [Client.Txn] for
// either. Each write is applied at most once. At most [MaxBatchOps].
//
// An error in place of the results means that none of them was sent.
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
		if e.err != nil {
			return nil, e.err
		}
		rng, err := c.rangeOf(ctx, deadline, op.keyspace())
		if err != nil {
			return nil, err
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
	}
	return out, nil
}

// Load performs any number of writes, in no particular order: batches of up to
// [MaxBatchOps] and a few megabytes, some in flight at once, each with the
// client's timeout. It stops at the first
// write that fails, and returns its error; the writes before it, and some
// after, may have been applied. It returns how many it knows were. What ops
// yields must not change until Load returns: a buffer used again for the
// next value would spoil the last.
func (c *Client) Load(ctx context.Context, ops iter.Seq[WriteOp]) (uint64, error) {
	ctx, cancel := context.WithCancel(ctx)
	next, stop := iter.Pull(ops)
	defer stop()
	type result struct {
		written uint64
		err     error
	}
	results := make(chan result, loadInFlight)
	var total uint64
	var failed error
	more := true
	var op WriteOp // Taken from ops, and in no batch yet.
	inFlight := 0
	defer cancel()
	for {
		for more && failed == nil && inFlight < loadInFlight {
			var batch []WriteOp
			for size := 0; len(batch) < MaxBatchOps; op = nil {
				if op == nil {
					if op, more = next(); !more {
						break
					}
				}
				// Without the keys, as WriteMany splits what is too large.
				size += longestValue(op) + 128
				if len(batch) > 0 && size > maxBatchBytes {
					break // It begins the next batch.
				}
				batch = append(batch, op)
			}
			if len(batch) == 0 {
				break
			}
			inFlight++
			go func() {
				var r result
				var each []WriteResult
				each, r.err = c.WriteMany(ctx, batch)
				for _, w := range each {
					if w.Err == nil {
						r.written++
					} else if r.err == nil {
						r.err = w.Err
					}
				}
				results <- r
			}()
		}
		if inFlight == 0 {
			return total, failed
		}
		r := <-results
		inFlight--
		total += r.written
		if r.err != nil && failed == nil {
			failed = r.err
			cancel()
		}
	}
}

// DeleteRange deletes every record of keyspace whose primary key is within
// start and end, with the prefix semantics of a scan, in steps of at most
// 1000 records, each with the client's timeout. It is not atomic: a record
// written into the range behind the steps survives. It returns how many it
// deleted, too few if a step had to be tried again; after an error, how many
// before it.
func (c *Client) DeleteRange(ctx context.Context, keyspace string, start, end Bound) (uint64, error) {
	var e encoder
	from, to := e.bound(start), e.bound(end)
	if e.err != nil {
		return 0, e.err
	}
	var total uint64
	for {
		deadline := c.deadline(ctx)
		rng, err := c.rangeOf(ctx, deadline, keyspace)
		if err != nil {
			return total, err
		}
		resp, err := c.send(ctx, &pb.Request{Op: &pb.Request_DeleteRange{DeleteRange: &pb.DeleteRangeRequest{
			Keyspace: keyspace, Start: from, End: to}}}, rng, deadline, new(bool))
		if err != nil {
			return total, err
		}
		d := resp.GetDeleteRange()
		if d == nil {
			return total, unexpectedAnswer()
		}
		total += uint64(d.GetDeleted())
		if d.GetNext() == nil {
			return total, nil
		}
		from = d.GetNext()
	}
}

// DeletePrefix deletes every record of keyspace whose primary key starts
// with prefix: see [Client.DeleteRange].
func (c *Client) DeletePrefix(ctx context.Context, keyspace string, prefix Tuple) (uint64, error) {
	return c.DeleteRange(ctx, keyspace, Included(prefix), Included(prefix))
}
