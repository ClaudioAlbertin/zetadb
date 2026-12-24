package zeta

import (
	"encoding/binary"
	"errors"
	"math"
	"time"

	pb "github.com/ClaudioAlbertin/zetadb/clients/go/internal/zetapb"
)

// The writes, and the options each takes. An option says which kinds of write
// it applies to by the methods it has, so that the compiler refuses it on the
// others.

// WriteOp is one write, for [Client.Txn], [Client.WriteMany] and
// [Client.WriteAll]. [PutOp], [InsertOp] and the others make one from what the
// calls of the same names take. It is atomic, including its changes to
// indexes.
type WriteOp struct {
	kind     opKind
	keyspace string
	pk       Tuple
	value    []byte
	keys     []IndexedKey
	cond     condition
	ttl      time.Duration // NoTTL: none.
	delta    int64
	min, max *int64
}

type opKind uint8

const (
	opNone opKind = iota
	opPut
	opInsert
	opUpdate
	opDelete
	opIncrement
	opAddIndexKeys
	opRemoveIndexKeys
	opSetTTL
)

type option interface{ apply(*WriteOp) }

type (
	// PutOption is an [IndexedKey], a [TTL], or [IfVersion] or [IfValue].
	PutOption interface {
		option
		forPut()
	}
	// InsertOption is an [IndexedKey] or a [TTL].
	InsertOption interface {
		option
		forInsert()
	}
	// UpdateOption is a [TTL], or [IfVersion] or [IfValue].
	UpdateOption interface {
		option
		forUpdate()
	}
	// DeleteOption is [IfVersion] or [IfValue].
	DeleteOption interface {
		option
		forDelete()
	}
	// IncrementOption is [Min], [Max], a [TTL] or any [Condition].
	IncrementOption interface {
		option
		forIncrement()
	}
	// IndexKeysOption is an [IndexedKey], or [IfVersion] or [IfValue].
	IndexKeysOption interface {
		option
		forIndexKeys()
	}
	// SetTTLOption is [IfVersion] or [IfValue].
	SetTTLOption interface {
		option
		forSetTTL()
	}
)

func newOp[O option](kind opKind, keyspace string, pk Tuple, opts []O) WriteOp {
	op := WriteOp{kind: kind, keyspace: keyspace, pk: pk, ttl: NoTTL}
	for _, o := range opts {
		o.apply(&op)
	}
	return op
}

// PutOp is a [Client.Put].
func PutOp(keyspace string, pk Tuple, value []byte, opts ...PutOption) WriteOp {
	op := newOp(opPut, keyspace, pk, opts)
	op.value = value
	return op
}

// InsertOp is a [Client.Insert].
func InsertOp(keyspace string, pk Tuple, value []byte, opts ...InsertOption) WriteOp {
	op := newOp(opInsert, keyspace, pk, opts)
	op.value, op.cond = value, condition{kind: condNotExists}
	return op
}

// UpdateOp is a [Client.Update].
func UpdateOp(keyspace string, pk Tuple, value []byte, opts ...UpdateOption) WriteOp {
	op := newOp(opUpdate, keyspace, pk, opts)
	op.value = value
	if op.cond.kind == condNone { // The others hold only if it exists.
		op.cond.kind = condExists
	}
	return op
}

// DeleteOp is a [Client.Delete].
func DeleteOp(keyspace string, pk Tuple, opts ...DeleteOption) WriteOp {
	return newOp(opDelete, keyspace, pk, opts)
}

// IncrementOp is a [Client.Increment].
func IncrementOp(keyspace string, pk Tuple, delta int64, opts ...IncrementOption) WriteOp {
	op := newOp(opIncrement, keyspace, pk, opts)
	op.delta = delta
	return op
}

// AddIndexKeysOp is a [Client.AddIndexKeys].
func AddIndexKeysOp(keyspace string, pk Tuple, opts ...IndexKeysOption) WriteOp {
	return newOp(opAddIndexKeys, keyspace, pk, opts)
}

// RemoveIndexKeysOp is a [Client.RemoveIndexKeys].
func RemoveIndexKeysOp(keyspace string, pk Tuple, opts ...IndexKeysOption) WriteOp {
	return newOp(opRemoveIndexKeys, keyspace, pk, opts)
}

// SetTTLOp is a [Client.SetTTL].
func SetTTLOp(keyspace string, pk Tuple, ttl time.Duration, opts ...SetTTLOption) WriteOp {
	op := newOp(opSetTTL, keyspace, pk, opts)
	op.ttl = ttl
	return op
}

func (k IndexedKey) apply(op *WriteOp) { op.keys = append(op.keys, k) }
func (IndexedKey) forPut()             {}
func (IndexedKey) forInsert()          {}
func (IndexedKey) forIndexKeys()       {}

// NoTTL is the time to live of a record that never expires. It is the longest
// duration, which is also what time.Until gives for a time too far off to
// count, and never what it gives for one that has passed.
const NoTTL time.Duration = math.MaxInt64

// TTLOption is what [TTL] returns.
type TTLOption struct{ ttl time.Duration }

// TTL makes the written record expire once ttl has passed, to the
// millisecond. One under a millisecond, zero and negative ones included, is
// refused, so that a time to live that was computed and has run out does not
// go unnoticed. For [Client.Increment], it counts only if that creates the
// record.
func TTL(ttl time.Duration) TTLOption { return TTLOption{ttl} }

func (o TTLOption) apply(op *WriteOp) { op.ttl = o.ttl }
func (TTLOption) forPut()             {}
func (TTLOption) forInsert()          {}
func (TTLOption) forUpdate()          {}
func (TTLOption) forIncrement()       {}

type boundOption struct {
	max   bool
	bound int64
}

// Min has a [Client.Increment] fail if the sum would be less than n.
func Min(n int64) IncrementOption { return boundOption{bound: n} }

// Max has a [Client.Increment] fail if the sum would be more than n.
func Max(n int64) IncrementOption { return boundOption{max: true, bound: n} }

func (o boundOption) apply(op *WriteOp) {
	if o.max {
		op.max = &o.bound
	} else {
		op.min = &o.bound
	}
}
func (boundOption) forIncrement() {}

// Condition is a check on a record that a write or a transaction depends on:
// [IfVersion], [IfValue], [IfExists] or [IfNotExists]. If it does not hold,
// nothing changes, and the call fails with [ErrConditionFailed]. A write
// depends on its own record, and takes the last condition it is given.
type Condition interface{ condition() condition }

type condition struct {
	kind    condKind
	version uint64
	value   []byte
}

type condKind uint8

const (
	condNone condKind = iota
	condVersion
	condValue
	condExists
	condNotExists
	condEmpty // The zero value of a condition was given: refused.
)

// given returns a condition as a write takes it, which has none otherwise.
func (c condition) given() condition {
	if c.kind == condNone {
		c.kind = condEmpty
	}
	return c
}

// MatchCondition is what [IfVersion] and [IfValue] return.
type MatchCondition struct{ c condition }

// PresenceCondition is what [IfExists] and [IfNotExists] return.
type PresenceCondition struct{ c condition }

// IfVersion holds if the record exists and its version is still v.
func IfVersion(v uint64) MatchCondition {
	return MatchCondition{condition{kind: condVersion, version: v}}
}

// IfValue holds if the record exists and its whole value is v, byte for byte.
// It does not notice that a value was changed and changed back.
func IfValue(v []byte) MatchCondition { return MatchCondition{condition{kind: condValue, value: v}} }

// IfExists holds if the record exists.
func IfExists() PresenceCondition { return PresenceCondition{condition{kind: condExists}} }

// IfNotExists holds if there is no such record.
func IfNotExists() PresenceCondition { return PresenceCondition{condition{kind: condNotExists}} }

func (m MatchCondition) condition() condition { return m.c }
func (m MatchCondition) apply(op *WriteOp)    { op.cond = m.c.given() }
func (MatchCondition) forPut()                {}
func (MatchCondition) forUpdate()             {}
func (MatchCondition) forDelete()             {}
func (MatchCondition) forIncrement()          {}
func (MatchCondition) forIndexKeys()          {}
func (MatchCondition) forSetTTL()             {}

func (p PresenceCondition) condition() condition { return p.c }
func (p PresenceCondition) apply(op *WriteOp)    { op.cond = p.c.given() }
func (PresenceCondition) forIncrement()          {}

// TxnPart is a part of a transaction: a [Requirement] or a [WriteOp].
type TxnPart interface{ txnPart() }

// Requirement is a condition of a transaction on any record: see [Require].
type Requirement struct {
	keyspace string
	key      RecordKey
	cond     Condition
}

// Require has a transaction apply only if cond holds for a record, which it
// need not write.
func Require(keyspace string, key RecordKey, cond Condition) Requirement {
	return Requirement{keyspace, key, cond}
}

func (Requirement) txnPart() {}
func (WriteOp) txnPart()     {}

// WriteOutcome is what a write did.
type WriteOutcome struct {
	// Version is the record's version after it; 0 for a delete.
	Version uint64
	// Existed, for a delete: whether there was a record.
	Existed bool
	// Value, for an increment: the number after it.
	Value int64
}

// WriteResult is what became of one write of a [Client.WriteMany].
type WriteResult struct {
	// WriteOutcome is what it did, if Err is nil.
	WriteOutcome
	Err error
}

// EncodeNumber returns n as [Client.Increment] reads and writes it in a value:
// eight bytes, little-endian.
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

// writeRequest is a write in the two forms the protocol has for it: alone,
// and in a transaction.
type writeRequest struct {
	alone *pb.Request
	inTxn *pb.TxnOp
}

func (e *encoder) write(op WriteOp) writeRequest {
	if op.cond.kind == condEmpty {
		e.fail(invalid("an empty condition"))
	}
	pk, cond, ttl := e.tuple(op.pk), op.cond.encode(), e.ttl(op.ttl)
	switch op.kind {
	case opPut, opInsert, opUpdate:
		m := &pb.PutRequest{Keyspace: op.keyspace, Pk: pk, Value: op.value, Cond: cond, TtlMs: ttl}
		if op.kind != opUpdate {
			m.ReplaceKeys, m.Keys = true, e.keys(op.keys)
		}
		return writeRequest{&pb.Request{Op: &pb.Request_Put{Put: m}}, &pb.TxnOp{Op: &pb.TxnOp_Put{Put: m}}}
	case opDelete:
		m := &pb.DeleteRequest{Keyspace: op.keyspace, Pk: pk, Cond: cond}
		return writeRequest{&pb.Request{Op: &pb.Request_Delete{Delete: m}}, &pb.TxnOp{Op: &pb.TxnOp_Delete{Delete: m}}}
	case opIncrement:
		m := &pb.AddRequest{Keyspace: op.keyspace, Pk: pk, Delta: op.delta, Min: op.min, Max: op.max, Cond: cond, TtlMs: ttl}
		return writeRequest{&pb.Request{Op: &pb.Request_Add{Add: m}}, &pb.TxnOp{Op: &pb.TxnOp_Add{Add: m}}}
	case opAddIndexKeys:
		m := &pb.AddKeysRequest{Keyspace: op.keyspace, Pk: pk, Keys: e.keys(op.keys), Cond: cond}
		return writeRequest{&pb.Request{Op: &pb.Request_AddKeys{AddKeys: m}}, &pb.TxnOp{Op: &pb.TxnOp_AddKeys{AddKeys: m}}}
	case opRemoveIndexKeys:
		m := &pb.RemoveKeysRequest{Keyspace: op.keyspace, Pk: pk, Keys: e.keys(op.keys), Cond: cond}
		return writeRequest{&pb.Request{Op: &pb.Request_RemoveKeys{RemoveKeys: m}}, &pb.TxnOp{Op: &pb.TxnOp_RemoveKeys{RemoveKeys: m}}}
	case opSetTTL:
		m := &pb.SetTtlRequest{Keyspace: op.keyspace, Pk: pk, TtlMs: ttl, Cond: cond}
		return writeRequest{&pb.Request{Op: &pb.Request_SetTtl{SetTtl: m}}, &pb.TxnOp{Op: &pb.TxnOp_SetTtl{SetTtl: m}}}
	}
	e.fail(invalid("an empty WriteOp"))
	return writeRequest{}
}

// failure returns a server's error for op as its caller knows it: an insert
// and an update are puts with a condition that is theirs, not the caller's.
func (op WriteOp) failure(err error) error {
	var e *Error
	if !errors.As(err, &e) || e.kind != ErrConditionFailed {
		return err
	}
	named := *e
	switch {
	case op.kind == opInsert:
		named.kind = ErrAlreadyExists
		named.Message = "record"
	case op.kind == opUpdate && e.CurrentVersion == nil:
		named.kind = ErrNotFound
	}
	return &named
}

// longestValue is the length of the longest value that op carries, to write
// or to compare.
func (op WriteOp) longestValue() int { return max(len(op.value), len(op.cond.value)) }

// keysSize is about how many bytes the keys that op carries take.
func (op WriteOp) keysSize() int {
	size := op.pk.size()
	for _, k := range op.keys {
		size += len(k.Index) + 8 + k.Key.size()
	}
	return size
}

// size is about how many bytes t takes in a request.
func (t Tuple) size() int {
	size := 9 * len(t) // A component that is no string, at most about this.
	for _, c := range t {
		switch c := c.(type) {
		case string:
			size += len(c)
		case []byte:
			size += len(c)
		}
	}
	return size
}
