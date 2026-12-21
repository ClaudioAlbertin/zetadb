// Pebble on the workload of bench/engines (engine-compare), for the same
// comparison: the same keys, values, orders and seeds (xoshiro256**, as
// zeta-core's SimRng), the same phases, and the same output lines, so
// scripts/bench-engines.sh records it like the other engines.
//
//	pebble-compare pebble <keys> <dir>
//
// Settings match RocksDB's in engine-compare: no write-ahead log, no
// compression, a 256 MiB cache, a 64 MiB memtable (4 at most), 4 KiB
// blocks, bloom filters of 10 bits a key, up to 3 compactions at once.
// Pebble v2, as CockroachDB runs it; otherwise its defaults.
// ENGINE_VALUE sets the value size (default 1024), ENGINE_HOT adds the
// skewed read passes, ENGINE_SCANS the scan count.
package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/bloom"
	"github.com/cockroachdb/pebble/v2/sstable"
)

const (
	cacheBytes = 256 << 20
	batch      = 100
	perThread  = 400_000
)

// rng is zeta-core's SimRng: xoshiro256** seeded by splitmix64.
type rng struct{ s [4]uint64 }

func newRng(seed uint64) *rng {
	sm := seed
	next := func() uint64 {
		sm += 0x9E3779B97F4A7C15
		z := sm
		z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
		z = (z ^ (z >> 27)) * 0x94D049BB133111EB
		return z ^ (z >> 31)
	}
	return &rng{[4]uint64{next(), next(), next(), next()}}
}

func rotl(x uint64, k uint) uint64 { return (x << k) | (x >> (64 - k)) }

func (r *rng) next() uint64 {
	res := rotl(r.s[1]*5, 7) * 9
	t := r.s[1] << 17
	r.s[2] ^= r.s[0]
	r.s[3] ^= r.s[1]
	r.s[1] ^= r.s[2]
	r.s[0] ^= r.s[3]
	r.s[2] ^= t
	r.s[3] = rotl(r.s[3], 45)
	return res
}

func (r *rng) rangeU(lo, hi uint64) uint64 { return lo + r.next()%(hi-lo) }

func key(i uint64) []byte {
	k := make([]byte, 0, 24)
	k = append(k, 0, 1, 0, 1)
	k = binary.BigEndian.AppendUint64(k, i*0x9E3779B97F4A7C15)
	k = binary.BigEndian.AppendUint64(k, i)
	return append(k, 0, 0, 0, 0)
}

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return v
	}
	return def
}

func valueLen() int { return envInt("ENGINE_VALUE", 1024) }

func value(r *rng) []byte {
	v := make([]byte, valueLen())
	for i := 0; i < len(v); i += 8 {
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], r.rangeU(0, ^uint64(0)))
		copy(v[i:], b[:])
	}
	return v
}

// ioField reads a counter from /proc/self/io (Linux).
func ioField(name string) (uint64, bool) {
	b, err := os.ReadFile("/proc/self/io")
	if err != nil {
		return 0, false
	}
	for _, l := range strings.Split(string(b), "\n") {
		if v, ok := strings.CutPrefix(l, name+":"); ok {
			n, err := strconv.ParseUint(strings.TrimSpace(v), 10, 64)
			return n, err == nil
		}
	}
	return 0, false
}

func wrote(since uint64, ok bool, user uint64) string {
	now, ok2 := ioField("write_bytes")
	if !ok || !ok2 {
		return ""
	}
	return fmt.Sprintf("   wrote %d MiB (%.1fx)", (now-since)>>20, float64(now-since)/float64(user))
}

func report(name, label string, ops int, el time.Duration, lat []time.Duration) {
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	q := func(p float64) float64 {
		return float64(lat[int(p*float64(len(lat)-1))]) / 1e3
	}
	fmt.Printf("%-8s %-12s %10.0f ops/s   p50 %8.1fus  p99 %8.1fus  p99.9 %9.1fus  max %9.1fms\n",
		name, label, float64(ops)/el.Seconds(), q(0.5), q(0.99), q(0.999),
		float64(lat[len(lat)-1])/1e6)
}

func readPerOp(name, label string, since uint64, ok bool, ops int) {
	if now, ok2 := ioField("read_bytes"); ok && ok2 {
		fmt.Printf("%-8s %-12s    read %.1f KiB an op from the device\n",
			name, label, float64(now-since)/1024/float64(ops))
	}
}

func dirBytes(dir string) int64 {
	var n int64
	filepath.Walk(dir, func(_ string, fi os.FileInfo, err error) error {
		if err == nil && !fi.IsDir() {
			n += fi.Size()
		}
		return nil
	})
	return n
}

func writes(db *pebble.DB, name, label string, order []uint64, r *rng, p *probe) {
	w0, ok := ioField("write_bytes")
	var lat []time.Duration
	var paused time.Duration
	tenth := max((len(order)+9)/10, 1)
	t := time.Now()
	keys := make([][]byte, batch)
	vals := make([][]byte, batch)
	for i := 0; i < len(order); i += batch {
		chunk := order[i:min(i+batch, len(order))]
		for j, k := range chunk {
			keys[j], vals[j] = key(k), value(r)
		}
		// Timed as engine-compare times its engines: building the batch
		// and committing it.
		s := time.Now()
		b := db.NewBatch()
		for j := range chunk {
			b.Set(keys[j], vals[j], nil)
		}
		if err := b.Commit(pebble.NoSync); err != nil {
			panic(err)
		}
		lat = append(lat, time.Since(s))
		b.Close()
		if p != nil && (i+len(chunk))/tenth != i/tenth {
			s := time.Now()
			p.sample(db)
			paused += time.Since(s)
		}
	}
	report(name, label, len(order), time.Since(t)-paused, lat)
	user := uint64(len(order)) * uint64(24+valueLen())
	fmt.Printf("%-8s %-12s %s\n", name, label, wrote(w0, ok, user))
}

// probe samples reads while the writes go on, as engine-compare's Probe:
// at each tenth of the overwrite, 4 goroutines read 5,000 keys each and
// one scans 500 times.
type probe struct {
	keys              uint64
	r                 *rng
	gets, scans       []time.Duration
	getT, scanT       time.Duration
	getRead, scanRead uint64
}

func (p *probe) sample(db *pebble.DB) {
	seed := p.r.next()
	r0, ok0 := ioField("read_bytes")
	lats := make([][]time.Duration, 4)
	var wg sync.WaitGroup
	t := time.Now()
	for th := 0; th < 4; th++ {
		wg.Add(1)
		go func(th int) {
			defer wg.Done()
			r := newRng(seed ^ uint64(th))
			for n := 0; n < 5000; n++ {
				s := time.Now()
				v, closer, err := db.Get(key(r.rangeU(0, p.keys)))
				if err != nil {
					panic(err)
				}
				_ = v
				closer.Close()
				lats[th] = append(lats[th], time.Since(s))
			}
		}(th)
	}
	wg.Wait()
	p.getT += time.Since(t)
	for _, l := range lats {
		p.gets = append(p.gets, l...)
	}
	r1, ok1 := ioField("read_bytes")
	t = time.Now()
	for n := 0; n < 500; n++ {
		s := time.Now()
		scanOne(db, key(p.r.rangeU(0, p.keys)))
		p.scans = append(p.scans, time.Since(s))
	}
	p.scanT += time.Since(t)
	if r2, ok2 := ioField("read_bytes"); ok0 && ok1 && ok2 {
		p.getRead += r1 - r0
		p.scanRead += r2 - r1
	}
}

func (p *probe) report(name string) {
	_, ok := ioField("read_bytes")
	for _, x := range []struct {
		label string
		lat   []time.Duration
		t     time.Duration
		rd    uint64
	}{{"rw-get x4", p.gets, p.getT, p.getRead}, {"rw-scan100", p.scans, p.scanT, p.scanRead}} {
		n := len(x.lat)
		report(name, x.label, n, x.t, x.lat)
		if ok {
			fmt.Printf("%-8s %-12s    read %.1f KiB an op from the device\n",
				name, x.label, float64(x.rd)/1024/float64(n))
		}
	}
}

func scanOne(db *pebble.DB, lo []byte) {
	it, err := db.NewIter(nil)
	if err != nil {
		panic(err)
	}
	seen := 0
	for ok := it.SeekGE(lo); ok && seen < 100; ok = it.Next() {
		_ = bytes.Compare(it.Key(), lo)
		_ = it.Value()
		seen++
	}
	it.Close()
	if seen == 0 {
		panic("empty scan")
	}
}

type mode int

const (
	uniform mode = iota
	absent
	hot
)

func reads(db *pebble.DB, name string, threads int, keys uint64, m mode) {
	r0, ok := ioField("read_bytes")
	lats := make([][]time.Duration, threads)
	var wg sync.WaitGroup
	t := time.Now()
	for th := 0; th < threads; th++ {
		wg.Add(1)
		go func(th int) {
			defer wg.Done()
			r := newRng(uint64(100 + th))
			lat := make([]time.Duration, 0, perThread)
			for n := 0; n < perThread; n++ {
				s := time.Now()
				var i uint64
				if m == hot && r.rangeU(0, 10) < 9 {
					i = r.rangeU(0, max(keys/10, 1))
				} else {
					i = r.rangeU(0, keys)
				}
				if m == absent {
					i += keys
				}
				v, closer, err := db.Get(key(i))
				found := err == nil
				if found {
					_ = v
					closer.Close()
				} else if err != pebble.ErrNotFound {
					panic(err)
				}
				if found != (m != absent) {
					panic("wrong answer")
				}
				lat = append(lat, time.Since(s))
			}
			lats[th] = lat
		}(th)
	}
	wg.Wait()
	el := time.Since(t)
	var all []time.Duration
	for _, l := range lats {
		all = append(all, l...)
	}
	label := map[mode]string{uniform: "get", absent: "miss", hot: "hot"}[m] + fmt.Sprintf(" x%d", threads)
	report(name, label, perThread*threads, el, all)
	readPerOp(name, label, r0, ok, perThread*threads)
}

func scans(db *pebble.DB, name string, keys uint64) {
	n := envInt("ENGINE_SCANS", 50_000)
	r := newRng(7)
	r0, ok := ioField("read_bytes")
	lat := make([]time.Duration, 0, n)
	t := time.Now()
	for i := 0; i < n; i++ {
		s := time.Now()
		scanOne(db, key(r.rangeU(0, keys)))
		lat = append(lat, time.Since(s))
	}
	report(name, "scan100", n, time.Since(t), lat)
	readPerOp(name, "scan100", r0, ok, n)
}

func main() {
	name := "pebble"
	keys := uint64(1_000_000)
	base := os.TempDir()
	if len(os.Args) > 1 {
		name = os.Args[1]
	}
	if len(os.Args) > 2 {
		k, err := strconv.ParseUint(os.Args[2], 10, 64)
		if err != nil {
			panic(err)
		}
		keys = k
	}
	if len(os.Args) > 3 {
		base = os.Args[3]
	}
	dir := filepath.Join(base, "engine-compare-"+name)
	os.RemoveAll(dir)

	cache := pebble.NewCache(cacheBytes)
	defer cache.Unref()
	opts := &pebble.Options{
		Cache:                       cache,
		DisableWAL:                  true,
		MemTableSize:                64 << 20,
		MemTableStopWritesThreshold: 4,
		CompactionConcurrencyRange:  func() (int, int) { return 1, 3 },
	}
	opts.EnsureDefaults()
	for i := range opts.Levels {
		opts.Levels[i].BlockSize = 4096
		opts.Levels[i].Compression = func() *sstable.CompressionProfile { return sstable.NoCompression }
		opts.Levels[i].FilterPolicy = bloom.FilterPolicy(10)
	}
	db, err := pebble.Open(dir, opts)
	if err != nil {
		panic(err)
	}

	r := newRng(1)
	order := make([]uint64, keys)
	for i := range order {
		order[i] = uint64(i)
	}
	shuffle := func() {
		for i := len(order) - 1; i > 0; i-- {
			j := r.rangeU(0, uint64(i)+1)
			order[i], order[j] = order[j], order[i]
		}
	}
	w0, ok := ioField("write_bytes")
	shuffle()
	writes(db, name, "load", order, r, nil)
	shuffle()
	p := &probe{keys: keys, r: newRng(11)}
	writes(db, name, "overwrite", order, r, p)
	p.report(name)

	t := time.Now()
	if err := db.Flush(); err != nil {
		panic(err)
	}
	for start := time.Now(); time.Since(start) < 20*time.Second; time.Sleep(10 * time.Millisecond) {
		m := db.Metrics()
		if m.Compact.NumInProgress == 0 && m.Compact.EstimatedDebt == 0 {
			break
		}
	}
	m := db.Metrics()
	files := make([]string, 7)
	for l := range files {
		files[l] = strconv.FormatInt(m.Levels[l].TablesCount, 10)
	}
	fmt.Printf("%-8s settle       %8.2f s   on disk %d MiB   files by level %s\n",
		name, time.Since(t).Seconds(), dirBytes(dir)>>20, strings.Join(files, "/"))
	user := 2 * keys * uint64(24+valueLen())
	fmt.Printf("%-8s in all       %s\n", name, wrote(w0, ok, user))

	// What the engine writes while only reads run.
	r0, rok := ioField("write_bytes")
	reads(db, name, 1, keys, uniform)
	reads(db, name, 4, keys, uniform)
	reads(db, name, 1, keys, absent)
	if os.Getenv("ENGINE_TRACE") != "" {
		f := db.Metrics().Filter
		fmt.Fprintf(os.Stderr, "filter hits %d misses %d\n", f.Hits, f.Misses)
	}
	if os.Getenv("ENGINE_HOT") != "" {
		reads(db, name, 1, keys, hot)
		reads(db, name, 4, keys, hot)
	}
	scans(db, name, keys)
	fmt.Printf("%-8s reads        %s\n", name, wrote(r0, rok, user))
	if st, err := os.ReadFile("/proc/self/status"); err == nil {
		for _, l := range strings.Split(string(st), "\n") {
			if v, ok := strings.CutPrefix(l, "VmHWM:"); ok {
				kb, _ := strconv.ParseUint(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(v), "kB")), 10, 64)
				fmt.Printf("%-8s memory       peak %d MiB\n", name, kb>>10)
			}
		}
	}
	db.Close()
	os.RemoveAll(dir)
}
