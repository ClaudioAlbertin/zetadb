//! Ports for nodes whose address must be known before they start.
//!
//! They come from below the range the system takes ports from by itself, for
//! `:0` and for outgoing connections, so that none of those is in the way
//! when a node starts, or starts again. Test processes that run at once
//! share them out in blocks: whoever listens on a block's first port has the
//! rest. The Go client's tests do the same (`internal/testserver`).

use std::net::TcpListener;
use std::ops::Range;
use std::sync::Mutex;

const PORTS: Range<u16> = 20_000..32_000;
const BLOCK: u16 = 100;

/// A port that is free, and that no other test is given while this process
/// runs.
pub fn free_port() -> u16 {
    struct Blocks {
        held: Vec<TcpListener>,
        left: Range<u16>,
    }
    static BLOCKS: Mutex<Blocks> = Mutex::new(Blocks {
        held: Vec::new(),
        left: 0..0,
    });
    let bind = |port| TcpListener::bind(("127.0.0.1", port)).ok();
    let mut blocks = BLOCKS.lock().unwrap();
    loop {
        // Something other than a test may listen on one.
        if let Some(port) = blocks.left.find(|&p| bind(p).is_some()) {
            return port;
        }
        let (first, guard) = PORTS
            .step_by(BLOCK.into())
            .find_map(|p| Some((p, bind(p)?)))
            .expect("a free block of ports");
        blocks.held.push(guard);
        blocks.left = first + 1..first + BLOCK;
    }
}

/// More than a block holds, taken by several threads: all differ, and the
/// system gives out none of them. Their blocks stay taken, so that other
/// processes keep away.
#[test]
fn ports_are_given_out_once() {
    let threads: Vec<_> = (0..4)
        .map(|_| std::thread::spawn(|| (0..BLOCK / 2).map(|_| free_port()).collect::<Vec<_>>()))
        .collect();
    let mut ports: Vec<u16> = threads
        .into_iter()
        .flat_map(|t| t.join().unwrap())
        .collect();
    ports.sort();
    assert!(ports.windows(2).all(|w| w[0] < w[1]), "{ports:?}");
    assert!(ports.iter().all(|p| PORTS.contains(p)), "{ports:?}");
    for port in ports {
        let first = port - port % BLOCK;
        let claim = TcpListener::bind(("127.0.0.1", first));
        assert!(claim.is_err(), "the block of {port} is free");
    }
    let system = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = system.local_addr().unwrap().port();
    assert!(!PORTS.contains(&port), "the system gave out {port}");
}
