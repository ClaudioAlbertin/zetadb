//! Managing the cluster's nodes.

use crate::{Error, raw};

pub use crate::raw::Node;

/// Manages the cluster's nodes: see [`Client::admin`](crate::Client::admin).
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
    /// the nodes that vote in the meta range.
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
}
