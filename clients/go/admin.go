package zeta

import (
	"context"

	pb "github.com/ClaudioAlbertin/zetadb/clients/go/internal/zetapb"
)

// Admin manages the cluster's nodes: see [Client.Admin].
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
	// Removed from the cluster.
	Removed bool
	// Member: it has a replica of the meta range, as every node of the
	// cluster does once it has joined.
	Member bool
	// Live: the meta range's leader heard from it recently.
	Live bool
}

// Nodes lists the cluster's nodes.
func (a Admin) Nodes(ctx context.Context) ([]Node, error) {
	return a.nodes(ctx, &pb.NodesRequest{Action: pb.NodesRequest_LIST})
}

// RemoveNodes removes nodes from the cluster for good: every range takes
// their replicas out, one change at a time, and never adds them back until
// they are admitted again. It is refused while a range has no leader,
// or if the nodes left would not hold a live majority of the cluster or of a
// range. It returns the nodes after the change.
func (a Admin) RemoveNodes(ctx context.Context, slots ...uint64) ([]Node, error) {
	return a.nodes(ctx, &pb.NodesRequest{Action: pb.NodesRequest_REMOVE, Slots: slots})
}

// AdmitNodes admits removed nodes again. A node comes back with empty data,
// as a new replica.
func (a Admin) AdmitNodes(ctx context.Context, slots ...uint64) ([]Node, error) {
	return a.nodes(ctx, &pb.NodesRequest{Action: pb.NodesRequest_ADMIT, Slots: slots})
}

// EvacuateZone removes every node of a zone, as [Admin.RemoveNodes] does.
func (a Admin) EvacuateZone(ctx context.Context, zone string) ([]Node, error) {
	return a.nodes(ctx, &pb.NodesRequest{Action: pb.NodesRequest_EVACUATE, Zone: zone})
}

func (a Admin) nodes(ctx context.Context, req *pb.NodesRequest) ([]Node, error) {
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
	var out []Node
	for _, n := range resp.GetNodes().GetNodes() {
		out = append(out, Node{Slot: n.GetSlot(), Addr: n.GetAddr(), Zone: n.GetZone(),
			Removed: n.GetRemoved(), Member: n.GetMember(), Live: n.GetLive(),
		})
	}
	return out, nil
}
