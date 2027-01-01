// Package zeta is the Go client for Zeta, a distributed key-value database.
//
// A [Client] holds one multiplexed connection to each node it talks to. It
// finds the node that leads the group holding each keyspace, follows the
// cluster through failovers, and retries what is safe to retry: a write is
// numbered in a session, so that a retry after a lost answer is never
// applied twice.
//
// Every call ends with its context. One whose context has no deadline ends
// after 5 seconds, unless [Client.WithTimeout] sets another time.
//
// # Finding your way
//
//   - [Connect] returns a [Client], which has every operation as a method.
//   - [Key] makes a primary key, and [IndexKey] a key in an index. They say
//     which record is meant; [KeyPrefix], [KeyRange], [IndexPrefix] and
//     [IndexRange] say which part of a keyspace to scan.
//   - What follows the key and the value of a write are options: conditions
//     such as [IfVersion], a [TTL], or index keys.
//   - [Client.Txn] applies several writes all or nothing, and [Client.Batch]
//     runs independent operations in one call. Both take writes made by
//     [PutOp], [InsertOp] and the like.
//   - [Client.WithReadMode] lets reads be served by any replica that is fresh
//     enough. Reads are strong by default.
//   - [Client.Subscribe] follows a keyspace's changes.
//   - Errors are compared with [errors.Is], to [ErrNotFound] and the like. After
//     [ErrUnknownOutcome], a write may or may not have been applied.
//
// The [guide] explains all of this, with examples.
//
// [guide]: https://github.com/ClaudioAlbertin/zetadb/blob/main/docs/client-go.md
package zeta

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/ClaudioAlbertin/zetadb/clients/go/internal/zetapb"
)

const (
	// maxBatchOps is how many keys one request of a GetMany asks for, at
	// most.
	maxBatchOps = 1000

	defaultTimeout = 5 * time.Second
	// maxTimeout is the longest the protocol can carry, about 49 days.
	maxTimeout = (1<<32 - 1) * time.Millisecond
)

// Client is a handle to a Zeta cluster. Any number of goroutines can use it
// at once. Handles made from it with [Client.WithTimeout],
// [Client.WithReadMode], [Client.WithZone], [Client.WithRegion] and
// [Client.WithTrace] share its connections and session.
type Client struct {
	shared *shared
	// timeout is nil unless WithTimeout set it.
	timeout *time.Duration
	mode    ReadMode
	// zone and region are where the client runs, as ZETA_ZONE and ZETA_REGION or
	// WithZone and WithRegion said; empty: neither did.
	zone, region string
	// trace is what its requests are part of, or empty.
	trace []byte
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
	// live holds the cluster's live nodes, as last listed, to which scans and
	// reads that need not be strong go; none until they have been. listDue is
	// when to list them again.
	live []Node
	// leads is the address of the node that leads each group, for its region;
	// empty where nobody could tell.
	leads []string
	// holders are the nodes that hold each group; empty if unknown.
	holders []*pb.Holders
	// groups has the group of each keyspace that a transaction across several
	// named; nil until the nodes are listed the next time.
	groups  map[string]*uint32
	listDue time.Time
	// conns holds the open connections, and dials those being opened, by
	// node address.
	conns map[string]*conn
	dials map[string]*dial
	// leaders is each group's leader as last heard; empty: unknown. There
	// is one entry per group of the cluster.
	leaders []string
	// placements is each keyspace's group, as a node reported it. One that
	// moved since is noted once a node says so. At most maxPlacements
	// entries.
	placements map[string]uint32
	// sessions holds the client session of each keyspace, once registered,
	// and registering the registrations under way.
	sessions    map[string]*session
	registering map[string]chan struct{}
}

// Connect connects to a cluster. The seeds are the client addresses
// ("host:port") of any of its nodes; the client finds the others by itself.
// It fails if no seed can be reached. Close the client when done.
func Connect(ctx context.Context, seeds ...string) (*Client, error) {
	if len(seeds) == 0 {
		return nil, invalid("no seed addresses")
	}
	c := &Client{
		zone:   os.Getenv("ZETA_ZONE"),
		region: os.Getenv("ZETA_REGION"),
		shared: &shared{
			seeds:       append([]string(nil), seeds...),
			closed:      make(chan struct{}),
			conns:       make(map[string]*conn),
			dials:       make(map[string]*dial),
			leaders:     make([]string, 1),
			placements:  make(map[string]uint32),
			groups:      make(map[string]*uint32),
			sessions:    make(map[string]*session),
			registering: make(map[string]chan struct{}),
		},
	}
	// Learn the groups, and fail fast if no seed is reachable at all.
	var err error
	for range seeds {
		if err = c.topology(ctx, c.deadline(ctx)); err == nil {
			return c, nil
		}
		if contextErr(ctx) != nil {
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

// WithZone returns a handle whose scans, and reads in every mode but strong, go
// to the live nodes in zone, the zone this client runs in, which are nearest. While
// none there holds the data, they go to those in its region ([Client.WithRegion]),
// and otherwise to those in the region of the leader. In a cluster within one region those
// are all that hold it. A client that is told no zone takes it from the
// environment variable ZETA_ZONE, if set. An empty zone is none.
func (c *Client) WithZone(zone string) *Client {
	h := *c
	h.zone = zone
	return &h
}

// WithRegion returns a handle that knows its region, so that its scans, and reads
// in every mode but strong, stay there while a live node in it holds the data
// ([Client.WithZone]). A client that is told no region takes it from the
// environment variable ZETA_REGION, if set. An empty region is none. A transaction
// across groups that are led in several regions goes to a leader in this one. The nodes also
// report from which regions a keyspace is used ([Admin.ShardReport]).
func (c *Client) WithRegion(region string) *Client {
	h := *c
	h.region = region
	return &h
}

// TraceContext says where a request belongs in the application's own tracing,
// as W3C Trace Context and OpenTelemetry have it.
type TraceContext struct {
	TraceID [16]byte
	// SpanID is the span that the request is made in.
	SpanID [8]byte
	// Sampled says whether the application records this trace.
	Sampled bool
}

// WithTrace returns a handle whose requests are part of trace. If it is
// sampled and the cluster has a trace collector, what each request spent its
// time on is added to it. A node that logs one of them as slow names the
// trace, so that the line can be found from the trace, and the trace from the
// line.
func (c *Client) WithTrace(trace TraceContext) *Client {
	h := *c
	h.trace = append(trace.TraceID[:], trace.SpanID[:]...)
	if trace.Sampled {
		h.trace = append(h.trace, 1)
	} else {
		h.trace = append(h.trace, 0)
	}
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

// toMeta sends a request that goes to the meta group.
func (c *Client) toMeta(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	return c.send(ctx, req, metaGroup, c.deadline(ctx), new(bool))
}

// CreateKeyspace creates a keyspace with the indexes given. Creating one
// that exists with the same definition succeeds.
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
		Keyspace: keyspace, Index: index.encode(),
	}}})
	return err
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
	resp, err := c.callInSession(ctx, op.keyspace, "", req, c.deadline(ctx))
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
// The requirements are checked before any operation, wherever they stand. Txn
// returns each operation's outcome. An aborted transaction fails with an
// [*AbortedError] that says which parts failed; nothing was applied.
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
	// It goes to the group of its first condition, or else of its first
	// operation (R-PART-5), or to another of its groups if that is led nearer.
	req := &pb.Request{Op: &pb.Request_Txn{Txn: txn}}
	near := c.nearLeader(keyspaces)
	resp, err := c.callInSession(ctx, keyspaces[0], near, req, c.deadline(ctx))
	if err != nil {
		return nil, err
	}
	if resp.GetTxn() == nil {
		return nil, unexpectedAnswer()
	}
	return txnOutcomeFromPB(resp.GetTxn(), ops)
}

// writeBatch performs independent writes, and returns each one's result in the
// order of ops. Each is applied at most once. All share the client's timeout:
// the writes of each group go in requests of about 4 MiB, one after another,
// and those of all groups at once, so that none waits for another's leader.
// The writes of a keyspace this client has not met go on their own, once it is
// looked up.
func (c *Client) writeBatch(ctx context.Context, ops []WriteOp) []BatchResult {
	deadline := c.deadline(ctx)
	results := make([]*BatchResult, len(ops))
	type dest struct {
		group   uint32
		unknown string // The keyspace, if its group is not known yet.
	}
	groups := make(map[dest][]*batchedWrite)
	for i, op := range ops {
		var e encoder
		req := e.write(op).alone
		if e.err != nil {
			results[i] = &BatchResult{Err: e.err} // It alone.
			continue
		}
		var g dest
		var ok bool
		if g.group, ok = c.shared.placement(op.keyspace); !ok {
			g.unknown = op.keyspace
		}
		groups[g] = append(groups[g], &batchedWrite{at: i, keyspace: op.keyspace, req: req})
	}
	var wg sync.WaitGroup
	for _, writes := range groups {
		wg.Go(func() {
			group, err := c.groupOf(ctx, deadline, ops[writes[0].at].keyspace)
			if err == nil {
				err = c.writeBatchIn(ctx, group, ops, writes, results, deadline)
			}
			if err != nil {
				// The writes answered before it keep their answers.
				for _, w := range writes {
					if results[w.at] == nil {
						results[w.at] = &BatchResult{Err: err}
					}
				}
			}
		})
	}
	wg.Wait()
	out := make([]BatchResult, len(ops))
	for i, r := range results {
		out[i] = *r // Invariant: each write was answered, or failed above.
		out[i].Err = ops[i].failure(out[i].Err)
	}
	return out
}

// DeleteRange deletes the records of a part of a keyspace, which is a
// [KeyPrefix] or [KeyRange], as in a [Client.Scan].
//
// It deletes in steps of at most 1000 records, each with the client's timeout.
// It is not atomic: a record written into the range behind the steps survives.
// It returns how many it deleted, too few if a step had to be tried again;
// after an error, how many before it.
//
// It refuses an empty prefix, which every key begins with. To delete every
// record, use a KeyRange that is [Unbounded] at both ends.
func (c *Client) DeleteRange(ctx context.Context, keyspace string, keys KeySpan) (deleted uint64, err error) {
	if keys.everyKey() && !keys.isRange {
		return 0, invalid("an empty prefix would delete every record")
	}
	var e encoder
	from, to := e.bound(keys.start), e.bound(keys.end)
	if e.err != nil {
		return 0, e.err
	}
	for {
		deadline := c.deadline(ctx)
		group, err := c.groupOf(ctx, deadline, keyspace)
		if err != nil {
			return deleted, err
		}
		resp, err := c.send(ctx, &pb.Request{Op: &pb.Request_DeleteRange{DeleteRange: &pb.DeleteRangeRequest{
			Keyspace: keyspace, Start: from, End: to,
		}}}, group, deadline, new(bool))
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
