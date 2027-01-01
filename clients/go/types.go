package zeta

import (
	"time"

	pb "github.com/ClaudioAlbertin/zetadb/clients/go/internal/zetapb"
)

// Timestamp is a point in the database's history: when a write was
// committed, or what a read saw. It is a wall-clock time in milliseconds
// with a counter within it, so timestamps compare in order.
type Timestamp uint64

// A timestamp's counter is its low 20 bits.
const logicalBits = 20

// TimestampAt returns the first timestamp of t's millisecond; for a time
// before 1970, the first of all.
func TimestampAt(t time.Time) Timestamp {
	const most = 1<<(64-logicalBits) - 1
	return Timestamp(min(max(t.UnixMilli(), 0), most)) << logicalBits
}

// Time returns the wall-clock time of ts, to the millisecond.
func (ts Timestamp) Time() time.Time { return time.UnixMilli(int64(ts >> logicalBits)) }

// IndexDef defines an index of a keyspace: see [Index] and [UniqueIndex].
type IndexDef struct {
	name   string
	unique bool
}

// Index defines an index in which any number of records can have the same key.
// An index holds additional keys of a keyspace's records under a name, which
// says what the keys are: "status", for example.
func Index(name string) IndexDef { return IndexDef{name: name} }

// UniqueIndex defines an index in which only one record can have a key. Its
// keys find a record in [Client.Get].
func UniqueIndex(name string) IndexDef { return IndexDef{name: name, unique: true} }

// KeyspaceOption is an [IndexDef], [ChangeFeed], [NoChangeFeed] or [Home].
type KeyspaceOption interface {
	applyKeyspace(*pb.CreateKeyspaceRequest)
}

func (d IndexDef) applyKeyspace(r *pb.CreateKeyspaceRequest) {
	r.Indexes = append(r.Indexes, d.encode())
}

func (d IndexDef) encode() *pb.IndexDef { return &pb.IndexDef{Name: d.name, Unique: d.unique} }

type changeFeed bool

func (f changeFeed) applyKeyspace(r *pb.CreateKeyspaceRequest) { r.Changes = new(bool(f)) }

// ChangeFeed has a keyspace keep a change feed, for [Client.Subscribe]. Without
// it or [NoChangeFeed], the cluster's default decides, which is to keep one.
func ChangeFeed() KeyspaceOption { return changeFeed(true) }

// NoChangeFeed has a keyspace keep no change feed.
func NoChangeFeed() KeyspaceOption { return changeFeed(false) }

type home string

func (h home) applyKeyspace(r *pb.CreateKeyspaceRequest) { r.Home = string(h) }

// Home names the region that a keyspace is mostly used in: it is led there, by
// a group whose home begins with that region ([Admin.SetHome]), and creating it
// fails if there is none. Without it, the keyspace goes to a group with the
// cluster's home. For a keyspace that exists already this says nothing:
// [Admin.MoveShard] moves it.
func Home(region string) KeyspaceOption { return home(region) }

// ReadMode is how fresh a read must be. Every mode but strong may be served
// by any replica that is fresh enough, and otherwise by the leader: a read
// never fails for freshness. The zero value is strong.
type ReadMode struct {
	kind  readKind
	bound time.Duration
	ts    Timestamp
}

type readKind uint8

const (
	readStrong readKind = iota
	readSession
	readBounded
	readAsOf
)

// ReadStrong sees every write acknowledged before the read began. It is the
// default.
func ReadStrong() ReadMode { return ReadMode{} }

// ReadSession sees this client's own writes, and never goes back in time
// from what it has read.
func ReadSession() ReadMode { return ReadMode{kind: readSession} }

// ReadBounded reads a consistent snapshot no older than d.
func ReadBounded(d time.Duration) ReadMode { return ReadMode{kind: readBounded, bound: d} }

// ReadAsOf reads a consistent snapshot at exactly ts.
func ReadAsOf(ts Timestamp) ReadMode { return ReadMode{kind: readAsOf, ts: ts} }
