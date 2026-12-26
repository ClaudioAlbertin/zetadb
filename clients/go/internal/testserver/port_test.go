package testserver

import (
	"net"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// More than a block holds, taken by several goroutines: all differ, and the
// system gives out none of them. Their blocks stay taken, so that other
// processes keep away.
func TestAddrsAreGivenOutOnce(t *testing.T) {
	var wg sync.WaitGroup
	var given sync.Map
	for range 4 {
		wg.Go(func() {
			for range blockSize / 2 {
				addr := Addr()
				_, twice := given.LoadOrStore(addr, true)
				assert.False(t, twice, "%s given out twice", addr)
				a, err := net.ResolveTCPAddr("tcp", addr)
				if assert.NoError(t, err) {
					_, err = net.Listen("tcp", local(a.Port-a.Port%blockSize))
					assert.Error(t, err, "the block of %s is free", addr)
				}
			}
		})
	}
	wg.Wait()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	port := l.Addr().(*net.TCPAddr).Port
	assert.False(t, firstPort <= port && port < endPort, "the system gave out %d", port)
}
