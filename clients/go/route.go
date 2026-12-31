package zeta

import (
	"context"
	"encoding/binary"
	"errors"
	"maps"
	"math/rand/v2"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/ClaudioAlbertin/zetadb/clients/go/internal/zetapb"
)

// Where a request goes: the group that holds its keyspace, the node that
// leads it, and trying again elsewhere.

const (
	// listNodesEvery is how often a client lists the live nodes, at most.
	listNodesEvery = 10 * time.Second
	// regionOneIn: a client that knows its region says so in one of so many
	// requests.
	regionOneIn = 16
	// metaGroup is the group that holds the directory of keyspaces.
	metaGroup = 0
	// maxGroups is the most groups a cluster can have.
	maxGroups = 1 << 16
	// askedAtOnce is how many keyspaces one topology request names: as many as
	// a node takes.
	askedAtOnce = 64
	// maxPlacements is how many keyspaces' groups a client remembers.
	maxPlacements = 1 << 16
	// retryPause comes before retrying when no leader is known or a node
	// is unreachable.
	retryPause = 20 * time.Millisecond
	// maxRetryWait is the longest pause a server's retry hint causes.
	maxRetryWait = time.Second
)

// topology asks the next seed how many groups the cluster has, and who
// leads them.
func (c *Client) topology(ctx context.Context, deadline time.Time) error {
	t, err := c.askTopology(ctx, deadline)
	if err != nil {
		return err
	}
	if t.GetGroups() == 0 || t.GetGroups() > maxGroups {
		return unavailable("a topology of %d groups cannot be right", t.GetGroups())
	}
	leaders := make([]string, t.GetGroups())
	copy(leaders, t.GetLeaders())
	c.shared.mu.Lock()
	defer c.shared.mu.Unlock()
	c.shared.leaders = leaders
	c.shared.learnPlaces(t.GetLeaders(), t.GetHolders())
	return nil
}

func (c *Client) askTopology(ctx context.Context, deadline time.Time, keyspaces ...string) (*pb.TopologyResponse, error) {
	cn, err := c.conn(ctx, deadline, metaGroup, "")
	if err != nil {
		return nil, err
	}
	left := time.Until(deadline)
	if left <= 0 {
		return nil, c.notRun(ctx)
	}
	req := &pb.Request{Op: &pb.Request_Topology{Topology: &pb.TopologyRequest{Keyspaces: keyspaces}}}
	resp, ce := cn.call(ctx, req, left)
	if ce != nil {
		if !ce.healthy {
			c.shared.forget(cn)
		}
		return nil, ce.err
	}
	if t := resp.GetTopology(); t != nil {
		return t, nil
	}
	return nil, unavailable("unexpected response to a topology request")
}

// placement returns the group that holds keyspace, if this client knows it.
func (s *shared) placement(keyspace string) (uint32, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.placements[keyspace]
	return r, ok
}

// groupOf returns the group that holds keyspace. One this client has not
// met yet is looked up first; one no node knows goes to the meta group,
// which answers for it (R-PART-6).
func (c *Client) groupOf(ctx context.Context, deadline time.Time, keyspace string) (uint32, error) {
	s := c.shared
	if r, ok := s.placement(keyspace); ok {
		return r, nil
	}
	// A node that cannot be asked is an error, so that the request is not
	// answered "keyspace not found" for one that exists. It is tried again
	// until the deadline, as the request itself would be; a failed
	// connection moves on to the next seed.
	var t *pb.TopologyResponse
	for {
		if ctx.Err() != nil || time.Until(deadline) <= 0 {
			return 0, c.notRun(ctx)
		}
		var err error
		if t, err = c.askTopology(ctx, deadline, keyspace); err == nil {
			break
		}
		if ctx.Err() != nil {
			return 0, c.notRun(ctx)
		}
		if !errors.Is(err, ErrUnavailable) {
			return 0, err
		}
		if s.isClosed() {
			return 0, c.notRun(ctx)
		}
		if time.Until(deadline) <= retryPause {
			return 0, c.dueTo(ctx, deadline, err)
		}
		c.pause(ctx, retryPause)
	}
	for _, p := range t.GetPlacements() {
		if p.Group != nil && *p.Group < maxGroups && p.GetKeyspace() == keyspace {
			s.place(keyspace, *p.Group)
			return *p.Group, nil
		}
	}
	return metaGroup, nil
}

// place notes that keyspace is in group, as a node said. It may be one that
// began since this client last asked how many there are.
func (s *shared) place(keyspace string, group uint32) {
	if group >= maxGroups {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if missing := int(group) + 1 - len(s.leaders); missing > 0 {
		s.leaders = append(s.leaders, make([]string, missing)...)
	}
	if len(s.placements) >= maxPlacements {
		clear(s.placements)
	}
	s.placements[keyspace] = group
}

// keyspacesOf returns the keyspace that decides where a request goes: the
// first it names. Of a batch, that of each write.
func keyspacesOf(req *pb.Request) []string {
	switch op := req.Op.(type) {
	case *pb.Request_Batch:
		var all []string
		for _, w := range op.Batch.GetOps() {
			all = append(all, keyspacesOf(w)...)
		}
		return all
	case *pb.Request_Txn:
		if c := op.Txn.GetConditions(); len(c) > 0 {
			return []string{c[0].GetKeyspace()}
		}
		if ops := op.Txn.GetOps(); len(ops) > 0 {
			return named(ops[0])
		}
		return nil
	}
	return named(req)
}

// named returns the keyspace of the operation in m, if it has one.
func named(m proto.Message) []string {
	r := m.ProtoReflect()
	op := r.WhichOneof(r.Descriptor().Oneofs().ByName("op"))
	if op == nil {
		return nil
	}
	of := r.Get(op).Message()
	keyspace := of.Descriptor().Fields().ByName("keyspace")
	if keyspace == nil {
		return nil
	}
	return []string{of.Get(keyspace).String()}
}

// dial is a connection being opened, which any number of calls wait for.
type dial struct {
	done chan struct{}
	conn *conn
	err  error
}

// conn returns a connection for group group: to the node at `to` (a leader
// hint) if given, else to the group's known leader, else to any node
// already connected, else to the next seed.
func (c *Client) conn(ctx context.Context, deadline time.Time, group uint32, to string) (*conn, error) {
	s := c.shared
	s.mu.Lock()
	if s.isClosed() {
		s.mu.Unlock()
		return nil, &Error{kind: ErrClosed}
	}
	addr := to
	if addr == "" && int(group) < len(s.leaders) {
		addr = s.leaders[group]
	}
	if addr != "" {
		if cn := s.conns[addr]; cn != nil && !cn.isClosed() {
			s.mu.Unlock()
			return cn, nil
		}
	} else {
		for _, cn := range s.conns {
			if !cn.isClosed() {
				s.mu.Unlock()
				return cn, nil
			}
		}
		addr = s.nextSeedLocked()
	}
	d := s.dials[addr]
	if d == nil {
		d = &dial{done: make(chan struct{})}
		s.dials[addr] = d
		go s.open(addr, d)
	}
	s.mu.Unlock()

	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case <-d.done:
		return d.conn, d.err
	case <-ctx.Done():
		return nil, unavailable("no connection to %s before the context ended", addr)
	case <-timer.C:
		return nil, unavailable("no connection to %s within the deadline", addr)
	}
}

// open connects to addr for everyone waiting on d.
func (s *shared) open(addr string, d *dial) {
	cn, err := openConn(addr)
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.dials, addr)
	switch {
	case err != nil:
		s.forgetLeaderLocked(addr)
		// No reads that others serve go there until the nodes are listed again.
		s.live = slices.DeleteFunc(slices.Clone(s.live), func(n Node) bool { return n.Addr == addr })
		d.err = err
	case s.isClosed():
		cn.close()
		d.err = &Error{kind: ErrClosed}
	default:
		s.conns[addr] = cn
		d.conn = cn
	}
	close(d.done)
}

func (s *shared) isClosed() bool {
	select {
	case <-s.closed:
		return true
	default:
		return false
	}
}

func (s *shared) nextSeedLocked() string {
	addr := s.seeds[s.nextSeed%uint32(len(s.seeds))]
	s.nextSeed++
	return addr
}

// forget drops a connection that failed, and forgets it led anything.
func (s *shared) forget(cn *conn) {
	s.mu.Lock()
	s.forgetLeaderLocked(cn.addr)
	s.mu.Unlock()
	s.dropConn(cn)
}

// dropConn closes a connection once the requests on it are done; the next
// one to its node opens another.
func (s *shared) dropConn(cn *conn) {
	s.mu.Lock()
	if s.conns[cn.addr] == cn {
		delete(s.conns, cn.addr)
	}
	s.mu.Unlock()
	cn.retire()
}

// forgetLeaderLocked forgets that the node at addr leads anything.
func (s *shared) forgetLeaderLocked(addr string) {
	for i, l := range s.leaders {
		if l == addr {
			s.leaders[i] = ""
		}
	}
}

// setLeader notes a group's leader as a node reported it; empty: unknown.
func (s *shared) setLeader(group uint32, leader string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if int(group) < len(s.leaders) {
		s.leaders[group] = leader
	}
}

func (s *shared) noteTS(ts uint64) {
	for {
		old := s.sessionTS.Load()
		if ts <= old || s.sessionTS.CompareAndSwap(old, ts) {
			return
		}
	}
}

// pause waits for d, or less if the call or the client ends first; the
// caller then finds out by itself.
func (c *Client) pause(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
	case <-c.shared.closed:
	}
}

// deadline is when a call that starts now ends: with ctx, or after the
// handle's timeout if that is sooner. The default timeout is for calls whose
// context sets no deadline.
func (c *Client) deadline(ctx context.Context) time.Time {
	cd, ok := ctx.Deadline()
	if c.timeout == nil && ok {
		return cd
	}
	timeout := defaultTimeout
	if c.timeout != nil {
		timeout = *c.timeout
	}
	if d := time.Now().Add(timeout); !ok || d.Before(cd) {
		return d
	}
	return cd
}

// readMode returns the handle's read mode as a request carries it; nil:
// strong.
func (c *Client) readMode() *pb.ReadMode {
	switch c.mode.kind {
	case readSession:
		return &pb.ReadMode{Mode: &pb.ReadMode_Session{Session: uint64(c.SessionTS())}}
	case readBounded:
		return &pb.ReadMode{Mode: &pb.ReadMode_BoundedMs{BoundedMs: millis32(c.mode.bound, 0)}}
	case readAsOf:
		return &pb.ReadMode{Mode: &pb.ReadMode_AsOf{AsOf: uint64(c.mode.ts)}}
	}
	return nil
}

// sendRead sends a read of keyspace in the handle's read mode. One that
// need not be strong goes to the next node in turn, spreading reads over
// the replicas; one that is not fresh enough redirects it to the leader
// (R-CONS-3, R-CONS-5).
func (c *Client) sendRead(ctx context.Context, keyspace string, req *pb.Request) (*pb.Response, error) {
	deadline := c.deadline(ctx)
	group, err := c.groupOf(ctx, deadline, keyspace)
	if err != nil {
		return nil, err
	}
	// Any replica serves a change feed (R-CDC-6), which has no mode.
	spread := req.GetChanges() != nil
	if !spread {
		req.Read = c.readMode()
		spread = req.Read != nil
	}
	to := ""
	if spread {
		_, to = c.pickNode(group, nil)
	}
	return c.sendTo(ctx, req, group, to, deadline, new(bool))
}

// sendScan reads a page of a scan, which any replica serves, whatever its mode
// (R-HA-7). Its cursor begins with the node that served it, or is empty after
// the last page: that node holds the snapshot's history while the scan runs
// (E-0152), so all its pages go there.
func (c *Client) sendScan(ctx context.Context, scan *pb.ScanRequest) (*pb.Response, error) {
	deadline := c.deadline(ctx)
	group, err := c.groupOf(ctx, deadline, scan.Keyspace)
	if err != nil {
		return nil, err
	}
	var node *uint64
	cursor := scan.Cursor
	if len(cursor) > 0 {
		if len(cursor) < 8 {
			return nil, invalid("bad scan cursor")
		}
		node, cursor = new(binary.LittleEndian.Uint64(cursor)), cursor[8:]
	}
	slot, to := c.pickNode(group, node)
	req := &pb.Request{Read: c.readMode(), Op: &pb.Request_Scan{Scan: &pb.ScanRequest{
		Keyspace: scan.Keyspace, Index: scan.Index, Start: scan.Start, End: scan.End,
		Reverse: scan.Reverse, Limit: scan.Limit, Cursor: cursor, Filters: scan.Filters,
	}}}
	resp, err := c.sendTo(ctx, req, group, to, deadline, new(bool))
	if s := resp.GetScan(); err == nil && len(s.GetCursor()) > 0 {
		s.Cursor = append(binary.LittleEndian.AppendUint64(nil, slot), s.Cursor...)
	}
	return resp, err
}

// pickNode returns a node for a read any replica of group group may serve, by
// slot and address: of the live ones holding it, those in the client's zone in
// turn, or if there are none, those in its region, those in the leader's region, or
// all. A replica elsewhere has to ask the leader, far away. If none is known to
// hold it, any live node, chosen in the same way, which passes the read on; a seed, whose slot is not known and given as 0, until
// they have been listed. It lists them again now and then, while there are such
// reads. It is the node with slot again, if given, while that is live.
func (c *Client) pickNode(group uint32, again *uint64) (uint64, string) {
	s := c.shared
	s.mu.Lock()
	defer s.mu.Unlock()
	c.keepListedLocked()
	if again != nil {
		for _, n := range s.live {
			if n.Slot == *again {
				return n.Slot, n.Addr
			}
		}
	}
	var holders []uint64
	if int(group) < len(s.holders) {
		holders = s.holders[group].GetSlots()
	}
	leads := ""
	if int(group) < len(s.leads) {
		for _, n := range s.live {
			if n.Addr == s.leads[group] {
				leads = n.Region
			}
		}
	}
	// The best nodes there are: first those that hold the group.
	var kinds [8][]Node
	for _, n := range s.live {
		// Two regions may have zones of the same name.
		other := c.region != "" && n.Region != "" && n.Region != c.region
		kind := 3
		switch {
		case c.zone != "" && n.Zone == c.zone && !other:
			kind = 0
		case c.region != "" && n.Region == c.region:
			kind = 1
		case leads != "" && n.Region == leads:
			kind = 2
		}
		if !slices.Contains(holders, n.Slot) {
			kind += 4
		}
		kinds[kind] = append(kinds[kind], n)
	}
	for _, nodes := range kinds {
		if len(nodes) > 0 {
			s.nextSeed++
			n := nodes[s.nextSeed%uint32(len(nodes))]
			return n.Slot, n.Addr
		}
	}
	return 0, s.nextSeedLocked()
}

// nearLeader returns a leader in the client's region for a transaction across
// groups whose first group is led elsewhere (R-WIRE-2). It sends each group its
// part at once, so this saves the way to the first one's leader. It returns ""
// if no group is led in the region, or that is not known. A keyspace named for the first
// time is looked up when the nodes are listed next: no transaction waits for that.
func (c *Client) nearLeader(keyspaces []string) string {
	other := func(k string) bool { return k != keyspaces[0] }
	if c.region == "" || !slices.ContainsFunc(keyspaces, other) {
		return ""
	}
	s := c.shared
	s.mu.Lock()
	defer s.mu.Unlock()
	defer c.keepListedLocked()
	var groups []uint32
	known, before := true, ""
	for _, k := range keyspaces {
		if k == before {
			continue
		}
		before = k
		g, named := s.groups[k]
		if !named {
			if len(s.groups) >= maxPlacements {
				clear(s.groups)
			}
			s.groups[k] = nil
		}
		if g == nil {
			known = false
		} else if !slices.Contains(groups, *g) {
			groups = append(groups, *g)
		}
	}
	if !known || len(groups) < 2 {
		return ""
	}
	for i, g := range groups {
		if int(g) >= len(s.leads) {
			continue
		}
		near := func(n Node) bool { return n.Addr == s.leads[g] && n.Region == c.region }
		if slices.ContainsFunc(s.live, near) {
			if i == 0 {
				return ""
			}
			return s.leads[g]
		}
	}
	return ""
}

// nearLeaderFailed takes in how a transaction sent to a near leader failed. Maybe that
// one is cut off from the others: they all go to the first group's until the nodes are
// listed again. One that the caller canceled says nothing.
func (c *Client) nearLeaderFailed(err error) {
	failed := errors.Is(err, ErrDeadlineExceeded) || errors.Is(err, ErrUnavailable) || errors.Is(err, ErrUnknownOutcome)
	if !failed || errors.Is(err, context.Canceled) {
		return
	}
	c.shared.mu.Lock()
	defer c.shared.mu.Unlock()
	for k := range c.shared.groups {
		c.shared.groups[k] = nil
	}
}

// keepListedLocked lists the nodes again if that is due.
func (c *Client) keepListedLocked() {
	if now := time.Now(); !now.Before(c.shared.listDue) {
		c.shared.listDue = now.Add(listNodesEvery)
		go c.listNodes()
	}
}

// listNodes learns which nodes are live, and what they hold. After an error,
// what was known stands.
func (c *Client) listNodes() {
	ctx, cancel := context.WithTimeout(context.Background(), listNodesEvery)
	defer cancel()
	nodes, err := c.Admin().Nodes(ctx)
	if err != nil {
		return
	}
	nodes = slices.DeleteFunc(nodes, func(n Node) bool { return !n.Live || n.Removed || n.Addr == "" })
	c.shared.mu.Lock()
	c.shared.live = nodes
	named := slices.Collect(maps.Keys(c.shared.groups))
	c.shared.mu.Unlock()
	for last := false; !last; {
		some := named[:min(len(named), askedAtOnce)]
		named = named[len(some):]
		last = len(some) < askedAtOnce
		t, err := c.askTopology(ctx, time.Now().Add(listNodesEvery), some...)
		if err != nil {
			return
		}
		c.shared.mu.Lock()
		c.shared.learnPlaces(t.GetLeaders(), t.GetHolders())
		for _, p := range t.GetPlacements() {
			if p.Group != nil {
				c.shared.groups[p.GetKeyspace()] = p.Group
			}
		}
		c.shared.mu.Unlock()
	}
}

// learnPlaces takes in which node leads each group and which hold it. Of a group
// the node asked could not tell, what was known stands. The caller holds the lock.
func (s *shared) learnPlaces(leads []string, holders []*pb.Holders) {
	leads = slices.Clone(leads)
	for r := range min(len(leads), len(s.leads)) {
		if leads[r] == "" {
			leads[r] = s.leads[r]
		}
	}
	s.leads = leads
	for r := range min(len(holders), len(s.holders)) {
		if len(holders[r].GetSlots()) == 0 {
			holders[r] = s.holders[r]
		}
	}
	s.holders = holders
}

// send sends a request to group group's leader: see sendTo.
func (c *Client) send(ctx context.Context, req *pb.Request, group uint32, deadline time.Time, maybeExecuted *bool) (*pb.Response, error) {
	return c.sendTo(ctx, req, group, "", deadline, maybeExecuted)
}

// sendTo sends one request, to the node at `to` first if given, following
// redirects and retrying until the deadline. A read, a registration or a
// write with an origin is retried even after a send whose outcome is
// unknown, and maybeExecuted notes that one was, and so is an idempotent
// schema change. Any other write is not: its unknown outcome is returned
// (R-API-5).
func (c *Client) sendTo(ctx context.Context, req *pb.Request, group uint32, to string, deadline time.Time, maybeExecuted *bool) (*pb.Response, error) {
	s := c.shared
	read, retryAfterSend := false, req.Origin != nil
	switch op := req.Op.(type) {
	case *pb.Request_Nodes:
		read = op.Nodes.GetAction() == pb.NodesRequest_LIST
		retryAfterSend = read
	case *pb.Request_Shards:
		read, retryAfterSend = op.Shards.GetMove() == nil, true
	case *pb.Request_Get, *pb.Request_GetBy, *pb.Request_GetMany, *pb.Request_Scan, *pb.Request_Changes:
		read, retryAfterSend = true, true
	// A batch's writes each carry an origin, a range delete's step only
	// deletes what is there, and creating what exists or moving what is there
	// already succeeds: safe to send again (R-API-4, R-API-8).
	case *pb.Request_RegisterSession, *pb.Request_Batch, *pb.Request_DeleteRange,
		*pb.Request_CreateKeyspace, *pb.Request_CreateIndex:
		retryAfterSend = true
	}
	// With room for what a request holds besides its operation.
	size := uint64(proto.Size(req)+len(c.region)) + 128
	gaveUp := func() error {
		if *maybeExecuted && !read {
			return c.unanswered(ctx)
		}
		return c.notRun(ctx)
	}
	for {
		left := time.Until(deadline)
		if left <= 0 || ctx.Err() != nil {
			return nil, gaveUp()
		}
		cn, err := c.conn(ctx, deadline, group, to)
		to = ""
		if err != nil {
			switch {
			case ctx.Err() != nil:
				return nil, gaveUp()
			case !s.isClosed() && time.Until(deadline) > retryPause:
				c.pause(ctx, retryPause)
				continue
			case *maybeExecuted:
				return nil, c.dueTo(ctx, deadline, gaveUp())
			}
			return nil, c.dueTo(ctx, deadline, err)
		}
		// What connecting left of it.
		if left = time.Until(deadline); left <= 0 {
			return nil, gaveUp()
		}
		var resp *pb.Response
		ce := cn.takes(ctx, size, group, left)
		if ce == nil {
			// What asking left of it.
			if left = time.Until(deadline); left <= 0 {
				return nil, gaveUp()
			}
			attempt := &pb.Request{Origin: req.Origin, Read: req.Read, Trace: c.trace, Op: req.Op}
			// The nodes report where requests come from (R-OBS-7).
			if c.region != "" && rand.Uint32N(regionOneIn) == 0 {
				attempt.Region = c.region
			}
			resp, ce = cn.call(ctx, attempt, left)
		}
		if ce == nil {
			s.noteTS(resp.GetTs())
			return resp, nil
		}
		switch ce.err.kind {
		case errNotLeader:
			if ce.err.Message != cn.addr {
				to = ce.err.Message
			}
			if ce.group != nil && *ce.group != group {
				// What it is about went there. All of a batch did.
				group = *ce.group
				for _, k := range keyspacesOf(req) {
					s.place(k, group)
				}
			}
			// The node is healthy; it just does not lead this group.
			s.setLeader(group, to)
			if to == "" {
				// An election or a leadership hand-off is in progress, or
				// this node is cut off or stopping: give it a moment, then
				// ask the next seed. A stopping node keeps answering this
				// way, so its connection is closed; the other groups it
				// leads keep their hints, and only reconnect.
				s.dropConn(cn)
				c.pause(ctx, retryPause)
				s.mu.Lock()
				to = s.nextSeedLocked()
				s.mu.Unlock()
			}
		case ErrUnavailable:
			if !ce.healthy {
				s.forget(cn)
			}
			if ce.sent {
				if !retryAfterSend {
					e := unknownOutcome(ce.err.Message)
					e.cause = contextErr(ctx)
					if time.Until(deadline) <= retryPause {
						// The server gives up a little before the deadline.
						return nil, c.dueTo(ctx, deadline, e)
					}
					return nil, e
				}
				*maybeExecuted = true
			}
			c.pause(ctx, retryPause)
		case ErrOverloaded:
			// This attempt never ran, but an earlier one may have, and only
			// a retry can tell.
			if !*maybeExecuted {
				return nil, ce.err
			}
			c.pause(ctx, min(retryWait(ce.err), left))
		case ErrDeadlineExceeded:
			// A server that refused it for its deadline never ran this
			// attempt, but an earlier one may have.
			return nil, c.dueTo(ctx, deadline, gaveUp())
		case ErrLimitExceeded:
			// As over a limit lower than the node had that may have run an
			// earlier attempt (R-DATA-8).
			if *maybeExecuted && !read {
				return nil, refusedUnanswered(ce.err.Message)
			}
			return nil, ce.err
		default:
			return nil, ce.err
		}
	}
}

// retryWait is how long to wait after an overloaded server's answer: as
// long as it asks, within reason.
func retryWait(e *Error) time.Duration {
	if e.RetryAfter == 0 {
		return retryPause
	}
	return min(e.RetryAfter, maxRetryWait)
}
