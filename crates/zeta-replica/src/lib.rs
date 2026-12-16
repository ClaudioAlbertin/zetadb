//! Replication (SPEC §6.3): one Raft group whose log is the node's durable
//! write-ahead log, and a state machine on top of `zeta_core::Db`.

pub mod crc;
pub mod log;
pub mod replica;

pub use replica::{Output, Proposal, Replica, ReplicaConfig, Reply, Token, Tuning};

pub use raft;
