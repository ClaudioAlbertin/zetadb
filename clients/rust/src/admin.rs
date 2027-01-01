//! Managing the cluster's nodes, and which group has what.

use crate::{Error, raw};

pub use crate::raw::{
    GroupUse, Homes, KeyspaceUse, Node, RegionRisk, Shard, ShardAdvice, ShardReport, Together,
};

/// Manages the cluster's nodes and shards: see [`Client::admin`](crate::Client::admin).
#[derive(Clone)]
pub struct Admin {
    pub(crate) raw: raw::Client,
}

impl Admin {
    /// The cluster's nodes.
    pub async fn nodes(&self) -> Result<Vec<Node>, Error> {
        Ok(self.raw.nodes().await?)
    }

    /// Remove nodes from the cluster for good. Returns the nodes after the
    /// change, while their replicas still go to other nodes, one after the
    /// other: a node is out, and may be stopped, once it is no `member` any
    /// more. Until then [`Admin::admit_nodes`] takes the removal back. Refused
    /// if the nodes left would not hold a live majority of the cluster, or of
    /// the nodes that vote in the meta group.
    pub async fn remove_nodes(&self, slots: &[u64]) -> Result<Vec<Node>, Error> {
        Ok(self.raw.remove_nodes(slots).await?)
    }

    /// Admit removed nodes again. A node that was out comes back with empty
    /// data, as a new replica.
    pub async fn admit_nodes(&self, slots: &[u64]) -> Result<Vec<Node>, Error> {
        Ok(self.raw.admit_nodes(slots).await?)
    }

    /// Remove every node of a zone, as [`Admin::remove_nodes`] does.
    pub async fn evacuate_zone(&self, zone: &str) -> Result<Vec<Node>, Error> {
        Ok(self.raw.evacuate_zone(zone).await?)
    }

    /// Remove every node of a region, as [`Admin::remove_nodes`] does.
    pub async fn evacuate_region(&self, region: &str) -> Result<Vec<Node>, Error> {
        Ok(self.raw.evacuate_region(region).await?)
    }

    /// The regions whose loss would stop groups, by where their replicas are and
    /// which are up. None if the nodes are not in several regions.
    pub async fn region_risks(&self) -> Result<Vec<RegionRisk>, Error> {
        Ok(self.raw.region_risks().await?)
    }

    /// On how many nodes each group is kept, or on all of them if there are
    /// fewer.
    pub async fn replication_factor(&self) -> Result<u32, Error> {
        Ok(self.raw.replication_factor().await?)
    }

    /// Change the replication factor. Returns once it is decided: the groups
    /// then get replicas, or give them up, one after the other, which
    /// [`Admin::nodes`] shows.
    pub async fn set_replication_factor(&self, replicas: u32) -> Result<(), Error> {
        Ok(self.raw.set_replication_factor(replicas).await?)
    }

    /// In how many groups the keyspaces are, or are to be.
    pub async fn groups(&self) -> Result<u32, Error> {
        Ok(self.raw.groups().await?)
    }

    /// Change how many groups the keyspaces are in: usually to the number of
    /// nodes, after nodes joined or left. Returns once it is decided. Missing
    /// groups then begin, empty: [`Admin::shard_report`] tells what best moves
    /// there. With fewer, the keyspaces of those after the last go to the
    /// others, which [`Admin::shards`] shows.
    pub async fn set_groups(&self, groups: u32) -> Result<(), Error> {
        Ok(self.raw.set_groups(groups).await?)
    }

    /// In which regions the groups are led.
    pub async fn homes(&self) -> Result<Homes, Error> {
        Ok(self.raw.homes().await?)
    }

    /// Lead the groups in these regions, the best first: in the first that has a
    /// node which is up and has what the others have. With three regions or
    /// more, name two, as every write waits for the second. No region at all
    /// spreads leaders over all nodes again. Groups with a home of their own
    /// keep it. Returns once it is decided; leaders then go there, within some
    /// seconds each.
    pub async fn set_home(&self, regions: &[&str]) -> Result<(), Error> {
        Ok(self.raw.set_home(None, regions).await?)
    }

    /// Give one group a home of its own, or with no region the cluster's again.
    /// One group in use has to keep that of the cluster.
    pub async fn set_group_home(&self, group: u32, regions: &[&str]) -> Result<(), Error> {
        Ok(self.raw.set_home(Some(group), regions).await?)
    }

    /// Every keyspace's shard, by name, and which group has it.
    pub async fn shards(&self) -> Result<Vec<Shard>, Error> {
        Ok(self.raw.shards().await?)
    }

    /// What the keyspaces are used for: how much each group has to do, which
    /// keyspaces transactions use together, and which moves would help. Nothing
    /// moves by itself.
    pub async fn shard_report(&self) -> Result<ShardReport, Error> {
        Ok(self.raw.shard_report().await?)
    }

    /// Move a keyspace's shard to another group. Returns once it is there.
    /// Between groups on the same nodes that takes some milliseconds, for which
    /// requests for it wait. To a group on other nodes, its data is copied there
    /// first, while it is used. A shard moves only while the nodes of both
    /// groups are up. If it is not there by the deadline, this fails with an
    /// unknown outcome, and the move goes on: [`Admin::shards`] tells where the
    /// shard is. It is safe to call again.
    pub async fn move_shard(&self, keyspace: &str, group: u32) -> Result<(), Error> {
        Ok(self.raw.move_shard(keyspace, group).await?)
    }
}
