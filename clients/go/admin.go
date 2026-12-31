package zeta

import (
	"context"
	"time"

	pb "github.com/ClaudioAlbertin/zetadb/clients/go/internal/zetapb"
)

// Admin manages the cluster's nodes and shards: see [Client.Admin].
type Admin struct{ c *Client }

// Admin returns the calls that manage the cluster rather than its data.
func (c *Client) Admin() Admin { return Admin{c} }

// Node is one node of the cluster.
type Node struct {
	// Slot is its place among its peers.
	Slot uint64
	// Addr is where peers reach it; empty if unknown.
	Addr string
	// Zone is the zone it reported; empty if none.
	Zone string
	// Region is the region it reported; empty if none.
	Region string
	// Removed from the cluster: it is leaving while it has Replicas or is a
	// Member, and out after.
	Removed bool
	// Member: it has a replica of the meta group, as every node of the
	// cluster does once it has joined.
	Member bool
	// Live: the meta group's leader heard from it recently.
	Live bool
	// Replicas is how many replicas of the other groups it has, those on
	// their way in or out included.
	Replicas uint32
}

// Nodes lists the cluster's nodes.
func (a Admin) Nodes(ctx context.Context) ([]Node, error) {
	return a.nodes(ctx, &pb.NodesRequest{Action: pb.NodesRequest_LIST})
}

// RemoveNodes removes nodes from the cluster for good. It returns the nodes
// after the change, while their replicas still go to other nodes, one after
// the other: a node is out, and may be stopped, once it is no Member any more.
// Until then [Admin.AdmitNodes] takes the removal back. It is refused if the
// nodes left would not hold a live majority of the cluster, or of the nodes
// that vote in the meta group.
func (a Admin) RemoveNodes(ctx context.Context, slots ...uint64) ([]Node, error) {
	return a.nodes(ctx, &pb.NodesRequest{Action: pb.NodesRequest_REMOVE, Slots: slots})
}

// AdmitNodes admits removed nodes again. A node that was out comes back with
// empty data, as a new replica.
func (a Admin) AdmitNodes(ctx context.Context, slots ...uint64) ([]Node, error) {
	return a.nodes(ctx, &pb.NodesRequest{Action: pb.NodesRequest_ADMIT, Slots: slots})
}

// EvacuateZone removes every node of a zone, as [Admin.RemoveNodes] does.
func (a Admin) EvacuateZone(ctx context.Context, zone string) ([]Node, error) {
	return a.nodes(ctx, &pb.NodesRequest{Action: pb.NodesRequest_EVACUATE, Zone: zone})
}

// ReplicationFactor returns on how many nodes each group is kept, or on all of
// them if there are fewer.
func (a Admin) ReplicationFactor(ctx context.Context) (uint32, error) {
	list, err := a.request(ctx, &pb.NodesRequest{Action: pb.NodesRequest_LIST})
	if err != nil {
		return 0, err
	}
	if list.GetReplicationFactor() == 0 {
		return 0, unavailable("the cluster is still forming")
	}
	return list.GetReplicationFactor(), nil
}

// SetReplicationFactor changes the replication factor. It returns once that is
// decided: the groups then get replicas, or give them up, one after the other,
// which [Admin.Nodes] shows.
func (a Admin) SetReplicationFactor(ctx context.Context, replicas uint32) error {
	_, err := a.request(ctx, &pb.NodesRequest{
		Action:            pb.NodesRequest_REPLICATE,
		ReplicationFactor: replicas,
	})
	return err
}

// Groups returns in how many groups the keyspaces are, or are to be.
func (a Admin) Groups(ctx context.Context) (uint32, error) {
	list, err := a.request(ctx, &pb.NodesRequest{Action: pb.NodesRequest_LIST})
	if err != nil {
		return 0, err
	}
	if list.GetGroups() == 0 {
		return 0, unavailable("the cluster is still forming")
	}
	return list.GetGroups(), nil
}

// SetGroups changes how many groups the keyspaces are in: usually to the number
// of nodes, after nodes joined or left. It returns once that is decided.
// Missing groups then begin, empty: [Admin.ShardReport] tells what best moves
// there. With fewer, the keyspaces of those after the last go to the others,
// which [Admin.Shards] shows.
func (a Admin) SetGroups(ctx context.Context, groups uint32) error {
	_, err := a.request(ctx, &pb.NodesRequest{Action: pb.NodesRequest_GROUPS, Groups: groups})
	return err
}

// EvacuateRegion removes every node of a region, as [Admin.RemoveNodes] does.
func (a Admin) EvacuateRegion(ctx context.Context, region string) ([]Node, error) {
	return a.nodes(ctx, &pb.NodesRequest{Action: pb.NodesRequest_EVACUATE, Region: region})
}

// RegionRisk is a region whose loss would stop groups.
type RegionRisk struct {
	Region string
	// Groups are those it would stop. Group 0 is the one without which nothing
	// can be created or repaired.
	Groups []uint32
}

// RegionRisks returns the regions whose loss would stop groups, by where their
// replicas are and which are up. None if the nodes are not in several regions.
func (a Admin) RegionRisks(ctx context.Context) ([]RegionRisk, error) {
	list, err := a.request(ctx, &pb.NodesRequest{Action: pb.NodesRequest_LIST})
	if err != nil {
		return nil, err
	}
	var out []RegionRisk
	for _, r := range list.GetRisks() {
		out = append(out, RegionRisk{Region: r.GetRegion(), Groups: r.GetGroups()})
	}
	return out, nil
}

// Homes are the regions that groups are led in, the best first: the first with
// a node that is up and has what the others have.
type Homes struct {
	// Cluster is that of every group that has none of its own. Empty if it
	// does not matter where they are led: then leaders are spread over all
	// nodes.
	Cluster []string
	// Groups has those of the groups that have one of their own.
	Groups map[uint32][]string
}

// Homes returns in which regions the groups are led.
func (a Admin) Homes(ctx context.Context) (Homes, error) {
	list, err := a.request(ctx, &pb.NodesRequest{Action: pb.NodesRequest_LIST})
	if err != nil {
		return Homes{}, err
	}
	out := Homes{Groups: map[uint32][]string{}}
	for _, h := range list.GetHomes() {
		if h.GetGroup() == 0 {
			out.Cluster = h.GetRegions()
		} else {
			out.Groups[h.GetGroup()] = h.GetRegions()
		}
	}
	return out, nil
}

// SetHome has the groups led in these regions, the best first: in the first
// that has a node which is up and has what the others have. With three regions
// or more, name two, as every write waits for the second. No region at all
// spreads leaders over all nodes again. Groups with a home of their own keep
// it. It returns once that is decided; leaders then go there, within some
// seconds each.
func (a Admin) SetHome(ctx context.Context, regions ...string) error {
	_, err := a.request(ctx, &pb.NodesRequest{Action: pb.NodesRequest_HOME, Home: regions})
	return err
}

// SetGroupHome gives one group a home of its own, or with no region the
// cluster's again. One group in use has to keep that of the cluster.
func (a Admin) SetGroupHome(ctx context.Context, group uint32, regions ...string) error {
	if group == 0 {
		return invalid("group 0 is the meta group, which has the cluster's home")
	}
	_, err := a.request(ctx, &pb.NodesRequest{
		Action: pb.NodesRequest_HOME,
		Group:  group,
		Home:   regions,
	})
	return err
}

// Shard is a keyspace's shard: all that is in it.
type Shard struct {
	Keyspace string
	// Group is the group that has it, or had it last if it is just changing
	// hands.
	Group uint32
	// MovingTo is where it is to go, while it is on its way; else nil.
	MovingTo *uint32
}

// Shards lists every keyspace's shard, by name, and which group has it.
func (a Admin) Shards(ctx context.Context) ([]Shard, error) {
	var out []Shard
	req := &pb.ShardsRequest{}
	for {
		resp, err := a.c.toMeta(ctx, &pb.Request{Op: &pb.Request_Shards{Shards: req}})
		if err != nil {
			return nil, err
		}
		page := resp.GetShards()
		if page == nil {
			return nil, unexpectedResponse()
		}
		for _, s := range page.GetShards() {
			out = append(out, Shard{Keyspace: s.GetKeyspace(), Group: s.GetGroup(), MovingTo: s.MovingTo})
		}
		if !page.GetMore() || len(page.GetShards()) == 0 {
			return out, nil
		}
		req = &pb.ShardsRequest{After: out[len(out)-1].Keyspace}
	}
}

// ShardReport is what the shards are used for: see [Admin.ShardReport]. All
// rates are per second, estimated from a sample of the requests.
type ShardReport struct {
	// Over is how far back it goes: ten to twenty minutes, or since the nodes
	// started.
	Over time.Duration
	// Together has the keyspaces that transactions use together, most used
	// first, 100 at most.
	Together []Together
	Groups   []GroupUse
	// Moves are those of one shard that would save work, or take it off the
	// group that has the most: ten at most, the best first. Each supposes
	// that nothing else moves.
	Moves []ShardAdvice
	// Other counts requests on too many keyspaces, or combinations of them, to
	// tell apart: they are in none of the other figures.
	Other float64
	// Silent are the nodes that did not say what they counted, by slot.
	Silent []uint64
	// From is where requests come from that only a group's leader can answer, of
	// clients that know their region ([Client.WithRegion]): the keyspaces used
	// most first, 100 at most.
	From []KeyspaceUse
}

// KeyspaceUse is where a keyspace is used, and where it is led.
type KeyspaceUse struct {
	Keyspace string
	Group    uint32
	// LedIn is the region of the node that leads the group; empty if unknown.
	LedIn string
	// Regions has where requests come from, the most first.
	Regions []RegionUse
	// Nearer is set if more requests come from another region than from the one
	// it is led in: a group whose home begins with that region. That is its own
	// one if only that is led elsewhere for now.
	Nearer *uint32
	// Moving: it is on its way to another group, and Nearer says nothing.
	Moving bool
}

// RegionUse is how many requests per second come from a region.
type RegionUse struct {
	Region   string
	Requests float64
}

// Together is keyspaces that transactions use together.
type Together struct {
	Keyspaces    []string
	Transactions float64
	// Groups are those that have them. The transactions cross if there are
	// several.
	Groups []uint32
}

// GroupUse is what a group has to do.
type GroupUse struct {
	Group uint32
	Reads float64
	// Writes counts writes and transactions, and Crossing those of them that
	// cross to other groups.
	Writes, Crossing float64
	// Work is its part of the work that writes make for all groups, 0 to 1.
	// One that crosses counts twice in each of its groups.
	Work float64
}

// ShardAdvice is a move of a shard that would help, and what it changes.
type ShardAdvice struct {
	Keyspace string
	From, To uint32
	// Crossing is how many transactions cross groups in the whole cluster, now
	// and after it.
	Crossing, CrossingAfter float64
	// WorkAfter is the work that writes make for all groups after it, where 1
	// is what it is now.
	WorkAfter float64
	// Busiest is how much of that the group with the most has, now and after
	// it.
	Busiest, BusiestAfter float64
}

// ShardReport tells what the keyspaces are used for: how much each group has to
// do, which keyspaces transactions use together, and which moves would help.
// Nothing moves by itself.
func (a Admin) ShardReport(ctx context.Context) (*ShardReport, error) {
	resp, err := a.c.toMeta(ctx, &pb.Request{Op: &pb.Request_Shards{Shards: &pb.ShardsRequest{
		Use: pb.ShardUse_CLUSTER,
	}}})
	if err != nil {
		return nil, err
	}
	r := resp.GetShards().GetReport()
	if r == nil {
		return nil, unexpectedResponse()
	}
	out := &ShardReport{
		Over:   time.Duration(r.GetOverMs()) * time.Millisecond,
		Other:  r.GetOther(),
		Silent: r.GetSilent(),
	}
	for _, t := range r.GetTogether() {
		out.Together = append(out.Together, Together{
			Keyspaces:    t.GetKeyspaces(),
			Transactions: t.GetWrites(),
			Groups:       t.GetGroups(),
		})
	}
	for _, g := range r.GetGroups() {
		out.Groups = append(out.Groups, GroupUse{
			Group:    g.GetGroup(),
			Reads:    g.GetReads(),
			Writes:   g.GetWrites(),
			Crossing: g.GetCrossing(),
			Work:     g.GetWork(),
		})
	}
	for _, m := range r.GetMoves() {
		out.Moves = append(out.Moves, ShardAdvice{
			Keyspace:      m.GetKeyspace(),
			From:          m.GetFrom(),
			To:            m.GetTo(),
			Crossing:      m.GetCrossing(),
			CrossingAfter: m.GetCrossingAfter(),
			WorkAfter:     m.GetWorkAfter(),
			Busiest:       m.GetBusiest(),
			BusiestAfter:  m.GetBusiestAfter(),
		})
	}
	for _, u := range r.GetFrom() {
		use := KeyspaceUse{
			Keyspace: u.GetKeyspace(),
			Group:    u.GetGroup(),
			LedIn:    u.GetLedIn(),
			Nearer:   u.Nearer,
			Moving:   u.GetMoving(),
		}
		for _, r := range u.GetRegions() {
			use.Regions = append(use.Regions, RegionUse{Region: r.GetRegion(), Requests: r.GetRequests()})
		}
		out.From = append(out.From, use)
	}
	return out, nil
}

// MoveShard moves a keyspace's shard to another group. It returns once it is
// there. Between groups on the same nodes that takes some milliseconds, for
// which requests for it wait. To a group on other nodes, its data is copied
// there first, while it is used. A shard moves only while the nodes of both
// groups are up. If it is not there by the deadline, this fails with
// [ErrUnknownOutcome], and the move goes on: [Admin.Shards] tells where the
// shard is. It is safe to call again.
func (a Admin) MoveShard(ctx context.Context, keyspace string, group uint32) error {
	resp, err := a.c.toMeta(ctx, &pb.Request{Op: &pb.Request_Shards{Shards: &pb.ShardsRequest{
		Move: &pb.MoveShard{Keyspace: keyspace, Group: group},
	}}})
	if err == nil && resp.GetShards() == nil {
		err = unexpectedAnswer()
	}
	return err
}

func (a Admin) nodes(ctx context.Context, req *pb.NodesRequest) ([]Node, error) {
	list, err := a.request(ctx, req)
	if err != nil {
		return nil, err
	}
	var out []Node
	for _, n := range list.GetNodes() {
		out = append(out, Node{Slot: n.GetSlot(), Addr: n.GetAddr(), Zone: n.GetZone(),
			Region: n.GetRegion(), Removed: n.GetRemoved(), Member: n.GetMember(), Live: n.GetLive(),
			Replicas: n.GetReplicas(),
		})
	}
	return out, nil
}

func (a Admin) request(ctx context.Context, req *pb.NodesRequest) (*pb.NodesResponse, error) {
	resp, err := a.c.toMeta(ctx, &pb.Request{Op: &pb.Request_Nodes{Nodes: req}})
	if err != nil {
		return nil, err
	}
	if resp.GetNodes() == nil && req.Action != pb.NodesRequest_LIST {
		return nil, unexpectedAnswer()
	}
	if resp.GetNodes() == nil {
		return nil, unexpectedResponse()
	}
	return resp.GetNodes(), nil
}
