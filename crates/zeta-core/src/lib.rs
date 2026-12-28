//! Zeta core: key encoding, data model, storage engine and test support.
//!
//! This crate has no async runtime and does no I/O of its own except through
//! the [`vfs::Vfs`] handed to [`db::Db`]. That keeps it runnable under
//! deterministic simulation (SPEC R-EXEC-3).

pub mod catalog;
pub mod coord;
pub mod crc;
pub mod db;
pub mod error;
mod feed;
pub mod hlc;
pub mod layout;
pub mod limits;
pub mod linearize;
pub mod lsm;
pub mod map;
pub mod model;
pub mod record;
pub mod rng;
pub mod session;
pub mod simdisk;
pub mod tuple;
pub mod types;
pub mod vfs;
pub mod workers;

pub use db::shard::{Claim, Taken};
pub use db::{At, CatalogInstall, Db, DbOptions, Directory, NodeChange, NodeInfo};
pub use db::{Did, Job, Keep, OrderRow, Todo, Tried};
pub use db::{Place, Placed, PlacedReplica, Placement, PlacementChange, SLOT_BITS};
pub use error::{Error, Result};
pub use feed::{CDC_RETENTION_MS, MINUTE_MS};
pub use tuple::{Component, Tuple};
pub use types::*;
