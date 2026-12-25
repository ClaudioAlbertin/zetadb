//! What a memtable's writes really take from the allocator, against the
//! size it counts, which decides when it freezes (E-0291). In a test binary
//! of its own, as it allocates with jemalloc, like the server (E-0106).

use std::sync::Arc;

use tikv_jemalloc_ctl::{epoch, stats};
use zeta_core::lsm::{Lsm, LsmOptions};
use zeta_core::rng::SimRng;
use zeta_core::vfs::SimVfs;

#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// Bytes the process has allocated and not freed, rounded up to the
/// allocator's size classes. This binary has one test, so nothing else
/// allocates meanwhile.
fn live() -> u64 {
    epoch::advance().unwrap();
    stats::allocated::read().unwrap() as u64
}

/// The length of every key.
const KEY: usize = 16;

#[derive(Clone, Copy, Debug)]
enum Keys {
    Random,
    Ascending,
    Descending,
    /// Ascending, all before five larger keys written first, so that each
    /// split of a leaf leaves only five entries behind.
    BeforeFive,
    /// The same 2000 keys, written again and again.
    Rewritten,
}

/// Fill a memtable to its default size, `batch` entries to a commit.
/// Returns the entries written, the bytes counted and the bytes taken,
/// with all of the chunk being written to (up to 1 MiB not counted yet) and
/// without the memtable's filter, which is there from the start.
fn fill(keys: Keys, value: usize, batch: u64) -> (u64, u64, u64) {
    let opts = LsmOptions::default();
    let lsm = Lsm::open(Arc::new(SimVfs::new()), "s", opts).unwrap();
    let mut rng = SimRng::new(99);
    let value = vec![7u8; value];
    let before = live();
    let mut n = 0u64;
    while lsm.active_bytes() < lsm.memtable_bytes() {
        lsm.write(|w| {
            // The five larger keys are a commit of their own.
            let first = matches!(keys, Keys::BeforeFive) && n == 0;
            for _ in 0..if first { 5 } else { batch } {
                let k = match keys {
                    Keys::Random => rng.range(0, u64::MAX),
                    Keys::Ascending => n,
                    Keys::Descending => u64::MAX - n,
                    Keys::BeforeFive if n < 5 => u64::MAX - n,
                    Keys::BeforeFive => n,
                    Keys::Rewritten => n % 2000,
                };
                let mut key = [b'k'; KEY];
                key[8..].copy_from_slice(&k.to_be_bytes());
                w.insert(&key, &value)?;
                n += 1;
            }
            Ok(())
        })
        .unwrap();
    }
    (n, lsm.active_bytes() as u64, live() - before)
}

/// The counted size stays near the real one. Keys written once take 1.0 to
/// 1.7 times what is counted, most when entries are small and keys arrive
/// in order, which leaves the tree's nodes half full or less; a rewritten
/// key's versions take less than is counted.
// spec: R-EXEC-2
#[test]
fn memtables_take_about_what_they_count() {
    for keys in [
        Keys::Random,
        Keys::Ascending,
        Keys::Descending,
        Keys::BeforeFive,
        Keys::Rewritten,
    ] {
        for value in [0, 16, 100, 1000, 10_000, (128 << 10) + 1] {
            for batch in [1, 64] {
                let (n, counted, real) = fill(keys, value, batch);
                let ratio = real as f64 / counted as f64;
                let data = n * (KEY + value) as u64;
                let entry = (real as f64 - data as f64) / n as f64;
                let case = format!(
                    "{keys:?}, {value}-byte values, {batch} per commit: {n} entries, \
                     {counted} counted, {real} taken ({ratio:.3} times), \
                     {entry:.0} per entry besides its data"
                );
                println!("{case}");
                let least = if matches!(keys, Keys::Rewritten) {
                    0.4
                } else {
                    1.0
                };
                assert!((least..1.8).contains(&ratio), "{case}");
            }
        }
    }
}
