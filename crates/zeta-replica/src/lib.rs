//! Replication (SPEC §6.3): Raft groups whose log is the node's durable
//! write-ahead log, and a state machine on top of `zeta_core::Db`. A node
//! runs one group today; [`store::Store`] runs several over one shared
//! engine and log (step M2 of proposals/multi-raft.md).

pub mod log;
pub mod membership;
pub mod replica;
pub mod store;

pub use replica::{
    Durability, MemberChange, Output, Prepared, Proposal, ReadGate, Replica, ReplicaConfig, Reply,
    Token, Tuning, lease_until,
};

pub use raft;
