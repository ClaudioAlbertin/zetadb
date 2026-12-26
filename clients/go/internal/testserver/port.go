package testserver

import (
	"fmt"
	"net"
	"sync"
)

// Ports come from below the range the system takes them from by itself, for
// ":0" and for outgoing connections, so that none of those is in the way when
// a node starts, or starts again. Test processes that run at once share them
// out in blocks: whoever listens on a block's first port has the rest. The
// server's tests do the same (crates/zeta-server/tests/ports).
const (
	firstPort = 20_000
	endPort   = 32_000
	blockSize = 100
)

var ports struct {
	sync.Mutex
	held      []net.Listener // the first port of each block, for as long as this process runs
	next, end int            // what is left of the last block
}

// Addr returns a local address whose port is free, and that no other test is
// given while this process runs.
func Addr() string {
	ports.Lock()
	defer ports.Unlock()
	for {
		for ports.next < ports.end {
			addr := local(ports.next)
			ports.next++
			// Something other than a test may listen there.
			if l, err := net.Listen("tcp", addr); err == nil {
				l.Close()
				return addr
			}
		}
		claimBlock()
	}
}

func claimBlock() {
	for first := firstPort; first < endPort; first += blockSize {
		if l, err := net.Listen("tcp", local(first)); err == nil {
			ports.held = append(ports.held, l)
			ports.next, ports.end = first+1, first+blockSize
			return
		}
	}
	panic("no free block of ports")
}

func local(port int) string { return fmt.Sprintf("127.0.0.1:%d", port) }
