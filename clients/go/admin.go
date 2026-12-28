package zeta

import (
	"context"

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

// MoveShard moves a keyspace's shard to another group. It returns once it is
// there. Requests for it wait meanwhile, usually for some milliseconds. Both
// groups must have their replicas on the same nodes. While one of them
// is down, the shard stays, and this tries until the deadline, then fails with
// [ErrUnknownOutcome]: [Admin.Shards] tells where the shard is. It is safe to
// call again.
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
			Removed: n.GetRemoved(), Member: n.GetMember(), Live: n.GetLive(),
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
