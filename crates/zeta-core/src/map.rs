//! The maps and sets of the whole server that need no order.

/// It hashes fast, and the same in every run (R-EXEC-3). Whoever chooses keys
/// that all have one hash slows it down, so it has a limit where clients choose
/// the keys, as everything has. Its order means nothing: never iterate over it
/// where that could show.
pub type Map<K, V> = std::collections::HashMap<K, V, foldhash::fast::FixedState>;
/// The same without values.
pub type Set<K> = std::collections::HashSet<K, foldhash::fast::FixedState>;
