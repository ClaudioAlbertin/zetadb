package zeta

import (
	"bytes"
	"math"
	"slices"
	"time"
)

// Tuple is a key, primary or secondary: one or more typed components. Keys
// sort component by component. [Key] makes one.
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
// The type is part of the key: Key(uint64(1)) and Key(1) are different keys,
// since a plain 1 is a signed integer. A request with any other type in a key
// fails with [ErrInvalidArgument]. Keys that Zeta returns hold int64 and
// uint64 for integers, and times in UTC.
type Tuple []any

// UUID is a UUID as a key component. Other packages' 16-byte types convert
// to it: zeta.UUID(id).
type UUID [16]byte

// Key returns the key with these components.
func Key(components ...any) Tuple { return components }

// Equal reports whether t and u are the same key. Integers of one signedness
// are, whatever their Go type.
func (t Tuple) Equal(u Tuple) bool {
	return slices.EqualFunc(t, u, func(a, b any) bool {
		a, b = plain(a), plain(b)
		if x, is := a.([]byte); is {
			y, is := b.([]byte)
			return is && bytes.Equal(x, y)
		}
		if _, is := b.([]byte); is {
			return false // Two of them cannot be compared with ==.
		}
		return a == b
	})
}

// plain returns a component in a form that == compares as the database does.
func plain(c any) any {
	type float uint64
	type micros int64
	switch v := c.(type) {
	case int32:
		return int64(v)
	case int:
		return int64(v)
	case uint32:
		return uint64(v)
	case uint:
		return uint64(v)
	case float64:
		return float(math.Float64bits(v))
	case time.Time:
		return micros(v.UnixMicro())
	case nil, []byte, string, int64, uint64, bool, UUID:
		return c
	}
	return new(byte) // No component, and equal to none.
}

// IndexedKey is a key in an index of a keyspace, by which a record can be
// found besides its primary key. [IndexKey] makes one.
type IndexedKey struct {
	Index string
	Key   Tuple
}

// IndexKey returns the key with these components in an index. It is an option
// of [Client.Put], [Client.Insert] and [Client.AddIndexKeys], which give a
// record the key, and says which record to [Client.Get], if the index is
// unique.
func IndexKey(index string, components ...any) IndexedKey {
	return IndexedKey{Index: index, Key: components}
}

// RecordKey says which record is meant: a [Tuple] is its primary key, and an
// [IndexedKey] its key in a unique index.
type RecordKey interface{ recordKey() }

func (Tuple) recordKey()      {}
func (IndexedKey) recordKey() {}

// Bound is one end of a range of keys: [Included], [Excluded] or [Unbounded].
// It may be shorter than the keys it bounds, and then it acts on prefixes.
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

// Included admits, as a start, every key at or after key, and as an end every
// key at or before it and every key that extends it.
func Included(key Tuple) Bound { return Bound{kind: boundIncluded, key: key} }

// Excluded admits, as a start, every key after key and all keys that extend
// it, and as an end every key before key.
func Excluded(key Tuple) Bound { return Bound{kind: boundExcluded, key: key} }

// Unbounded is no bound.
func Unbounded() Bound { return Bound{} }

// Span is a contiguous part of a keyspace in the order of one kind of key: a
// [KeySpan] or an [IndexSpan].
type Span interface {
	span() (index *string, start, end Bound)
}

// KeySpan is the records whose primary keys lie within bounds: see
// [KeyPrefix] and [KeyRange].
type KeySpan struct {
	start, end Bound
	// isRange says that KeyRange made it, so that having no bounds is meant.
	isRange bool
}

// everyKey reports whether it has no bounds.
func (s KeySpan) everyKey() bool { return s.start.kind == boundNone && s.end.kind == boundNone }

// IndexSpan is the keys of one index that lie within bounds: see
// [IndexPrefix] and [IndexRange].
type IndexSpan struct {
	index      string
	start, end Bound
}

func (s KeySpan) span() (*string, Bound, Bound)   { return nil, s.start, s.end }
func (s IndexSpan) span() (*string, Bound, Bound) { return &s.index, s.start, s.end }

// KeyPrefix is every primary key that begins with these components; with
// none, every one. A prefix is made of whole components: "open" is one of
// ("open", 7), but not of ("opened").
func KeyPrefix(components ...any) KeySpan {
	start, end := prefix(components)
	return KeySpan{start: start, end: end}
}

// KeyRange is every primary key from start to end.
func KeyRange(start, end Bound) KeySpan { return KeySpan{start, end, true} }

// IndexPrefix is every key of an index that begins with these components; with
// none, every one. A prefix is made of whole components, as in [KeyPrefix].
func IndexPrefix(index string, components ...any) IndexSpan {
	start, end := prefix(components)
	return IndexSpan{index, start, end}
}

// IndexRange is every key of an index from start to end.
func IndexRange(index string, start, end Bound) IndexSpan { return IndexSpan{index, start, end} }

func prefix(components Tuple) (start, end Bound) {
	if len(components) == 0 {
		return Unbounded(), Unbounded()
	}
	return Included(components), Included(components)
}
