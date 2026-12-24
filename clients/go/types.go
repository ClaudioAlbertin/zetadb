package zeta

import (
	"encoding/binary"
	"time"
)

// Tuple is a key, primary or secondary: one or more typed components. Keys
// sort component by component.
//
// A component is one of:
//
//	nil                    null
//	[]byte                 bytes
//	string                 string (valid UTF-8)
//	int64, int32, int      signed integer
//	uint64, uint32, uint   unsigned integer
//	float64                float
//	bool                   bool
//	UUID                   UUID
//	time.Time              timestamp, to the microsecond
//
// The type is part of the key: Tuple{uint64(1)} and Tuple{1} are different
// keys, since a plain 1 is a signed integer. A request with any other type
// in a key fails with [ErrInvalidArgument]. Keys that Zeta returns hold
// int64 and uint64 for integers, and times in UTC.
type Tuple []any

// UUID is a UUID as a key component. Other packages' 16-byte types convert
// to it: zeta.UUID(id).
type UUID [16]byte

// Timestamp is a point in the database's history: when a write was
// committed, or what a read saw. It is a wall-clock time in milliseconds
// with a counter within it, so timestamps compare in order.
type Timestamp uint64

// A timestamp's counter is its low 16 bits.
const logicalBits = 16

// TimestampAt returns the first timestamp of t's millisecond.
func TimestampAt(t time.Time) Timestamp { return Timestamp(t.UnixMilli()) << logicalBits }

// Time returns the wall-clock time of ts, to the millisecond.
func (ts Timestamp) Time() time.Time { return time.UnixMilli(int64(ts >> logicalBits)) }

// IndexDef defines a secondary index of a keyspace.
type IndexDef struct {
	Name string
	// Unique allows each key once in the whole keyspace.
	Unique bool
}

// IndexKey is a key in a secondary index.
type IndexKey struct {
	Index string
	Key   Tuple
}

// Record is a record as reads return it.
type Record struct {
	PK    Tuple
	Value []byte
	// Version changes with the value and the index keys, but not with the
	// expiry: see [VersionIs].
	Version uint64
	// Keys are its index keys, sorted by index name, then key.
	Keys []IndexKey
	// ExpiresAt is when the record is gone; the zero time: never.
	ExpiresAt time.Time
}

// Condition is a check on a record that a write or transaction depends on.
// The zero value is no condition.
type Condition struct {
	kind    condKind
	version uint64
	value   string
}

type condKind uint8

const (
	condNone condKind = iota
	condVersionIs
	condValueIs
	condExists
	condNotExists
)

// VersionIs holds if the record exists and its version is still v.
func VersionIs(v uint64) Condition { return Condition{kind: condVersionIs, version: v} }

// ValueIs holds if the record exists and its whole value is v, byte for byte.
// It does not notice that a value was changed and changed back.
func ValueIs(v []byte) Condition { return Condition{kind: condValueIs, value: string(v)} }

// Exists holds if the record exists.
func Exists() Condition { return Condition{kind: condExists} }

// NotExists holds if there is no such record.
func NotExists() Condition { return Condition{kind: condNotExists} }

// Bound is one end of a range of keys. It may be shorter than the keys it
// bounds, and then it acts on prefixes. The zero value is no bound.
type Bound struct {
	kind boundKind
	key  Tuple
}

type boundKind uint8

const (
	boundNone boundKind = iota
	boundIncluded
	boundExcluded
)

// Included admits, as a start, every key at or after t, and as an end every
// key at or before t and every key that extends t.
func Included(t Tuple) Bound { return Bound{kind: boundIncluded, key: t} }

// Excluded admits, as a start, every key after t and all keys that extend
// it, and as an end every key before t.
func Excluded(t Tuple) Bound { return Bound{kind: boundExcluded, key: t} }

// WriteOp is a single write: a [Put], [AddKeys], [RemoveKeys], [Delete],
// [Add] or [SetTTL]. Each is atomic, including its changes to indexes.
type WriteOp interface {
	keyspace() string
	encode(*encoder) writeRequest
}

// Put inserts a record or replaces its value.
type Put struct {
	Keyspace string
	PK       Tuple
	Value    []byte
	// Keys replaces the record's whole set of index keys: see [Keys]. Nil
	// leaves the set as it is (empty, for a new record).
	Keys *[]IndexKey
	Cond Condition
	// TTL is how long until the record is gone, to the millisecond. Zero:
	// it never expires, even if it would have before.
	TTL time.Duration
}

// Keys returns a set of index keys for [Put]; with no arguments, the empty
// set.
func Keys(keys ...IndexKey) *[]IndexKey { return &keys }

// AddKeys adds index keys to an existing record, leaving its value alone.
type AddKeys struct {
	Keyspace string
	PK       Tuple
	Keys     []IndexKey
	Cond     Condition
}

// RemoveKeys removes index keys from an existing record.
type RemoveKeys struct {
	Keyspace string
	PK       Tuple
	Keys     []IndexKey
	Cond     Condition
}

// Delete removes a record and all its index entries. Deleting a missing
// record succeeds.
type Delete struct {
	Keyspace string
	PK       Tuple
	Cond     Condition
}

// Add adds Delta to a record whose value is a number (see [EncodeNumber]);
// a missing record counts as zero.
type Add struct {
	Keyspace string
	PK       Tuple
	Delta    int64
	// Min and Max bound the sum, inclusively; nil: no bound.
	Min, Max *int64
	Cond     Condition
	// TTL is how long until the record is gone, if this creates it. Zero:
	// it never expires.
	TTL time.Duration
}

// SetTTL changes when an existing record expires. Its value, index keys and
// version stay as they are.
type SetTTL struct {
	Keyspace string
	PK       Tuple
	// TTL is how long from now until the record is gone, whenever it was to
	// expire before. Zero: it never expires.
	TTL  time.Duration
	Cond Condition
}

// WriteOutcome is what a write did.
type WriteOutcome struct {
	// Version is the record's version after it; 0 for a delete.
	Version uint64
	// Existed, for a delete: whether there was a record.
	Existed bool
	// Value, for an add: the number after it.
	Value int64
}

// WriteResult is what became of one write of a [Client.WriteMany].
type WriteResult struct {
	// WriteOutcome is what it did, if Err is nil.
	WriteOutcome
	Err error
}

// Txn is a non-interactive transaction: if every condition holds, the
// operations are applied in order, all or nothing.
type Txn struct {
	Conditions []TxnCondition
	Ops        []WriteOp
}

// TxnCondition is a condition of a transaction on any record: the one with
// primary key PK, or the one with key Unique in a unique index. Exactly one
// of the two must be set.
type TxnCondition struct {
	Keyspace string
	PK       Tuple
	Unique   *IndexKey
	Cond     Condition
}

// ScanRequest asks for the records between two bounds, in key order, a page
// at a time.
type ScanRequest struct {
	Keyspace string
	// Index is the index to scan; empty: the primary key.
	Index      string
	Start, End Bound
	Reverse    bool
	// Limit is the most records in a page, at least 1. A page also ends once
	// it holds about 4 MiB.
	Limit uint32
	// Cursor continues from the page that returned it.
	Cursor ScanCursor
}

// ScanCursor is where the next page of a scan starts.
type ScanCursor []byte

// ScanPrefix asks for all keys that start with prefix, in an index, or by
// primary key if index is empty.
func ScanPrefix(keyspace, index string, prefix Tuple, limit uint32) ScanRequest {
	return ScanRequest{Keyspace: keyspace, Index: index,
		Start: Included(prefix), End: Included(prefix), Limit: limit}
}

// ScanPage is one page of a scan.
type ScanPage struct {
	Items []ScanItem
	// TS is the timestamp of the snapshot read, the same for all pages.
	TS Timestamp
	// Cursor continues the scan; nil once it is done. A page may be short,
	// or empty, and still have one.
	Cursor ScanCursor
}

// ScanItem is a record that a scan found.
type ScanItem struct {
	// Key is the key that matched: the index key for an index scan, else
	// the primary key.
	Key    Tuple
	Record Record
}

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

// Node is one node of the cluster.
type Node struct {
	// Slot is its place among its peers.
	Slot uint64
	// Addr is where peers reach it; empty if unknown.
	Addr string
	// Zone is the zone it reported; empty if none.
	Zone string
	// Removed from the cluster.
	Removed bool
	// Member: a voter of the meta range.
	Member bool
	// Live: the meta range's leader heard from it recently.
	Live bool
}

// EncodeNumber returns n as an [Add] reads and writes it in a value: eight
// bytes, little-endian.
func EncodeNumber(n int64) []byte {
	return binary.LittleEndian.AppendUint64(nil, uint64(n))
}

// DecodeNumber returns the number a value holds, or false if it is not
// exactly eight bytes.
func DecodeNumber(value []byte) (int64, bool) {
	if len(value) != 8 {
		return 0, false
	}
	return int64(binary.LittleEndian.Uint64(value)), true
}
