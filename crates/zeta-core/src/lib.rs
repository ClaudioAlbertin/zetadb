//! Zeta core: key encoding, data model, storage engine and test support.
//!
//! This crate has no async runtime and does no I/O of its own except through
//! the storage backend handed to [`db::Db`]. That keeps it runnable under
//! deterministic simulation (SPEC R-EXEC-3).

pub mod catalog;
pub mod crc;
pub mod db;
pub mod error;
pub mod layout;
pub mod limits;
pub mod lsm;
pub mod model;
pub mod record;
pub mod rng;
pub mod simdisk;
pub mod store;
pub mod tuple;
pub mod types;
pub mod vfs;

pub use db::{Db, DbOptions, Engine};
pub use error::{Error, Result};
pub use tuple::{Component, Tuple};
pub use types::*;
