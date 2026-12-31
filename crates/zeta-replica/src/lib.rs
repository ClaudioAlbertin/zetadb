//! Replication (SPEC §6.3): Raft groups whose log is the node's durable
//! write-ahead log, and a state machine on top of `zeta_core::Db`. A node
//! runs several groups, all over one shared engine and log:
//! [`store::Store`] holds them, [`replica::Replica`] is one of them.
//! [`intake`] is what a write goes through before it reaches one.

pub mod intake;
pub mod log;
pub mod membership;
pub mod order;
pub mod placement;
pub mod replica;
pub mod sites;
pub mod store;

pub use replica::{
    Ack, MemberChange, OrderAnswers, Output, Prepared, Proposal, ReadGate, Replica, ReplicaConfig,
    Reply, Token, Tuning, lease_until,
};

pub use raft;
