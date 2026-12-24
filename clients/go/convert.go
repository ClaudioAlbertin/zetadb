package zeta

import (
	"math"
	"time"
	"unicode/utf8"

	pb "github.com/ClaudioAlbertin/zetadb/clients/go/internal/zetapb"
)

// Between the API's types and the protocol's messages. The messages are not
// the API because generated ones are awkward to build (a key of two numbers
// takes five nested literals), and because they would tie the API to the
// wire.

// encoder makes messages. It keeps the first error, so that callers check
// once, at the end.
type encoder struct{ err error }

func (e *encoder) fail(err *Error) {
	if e.err == nil {
		e.err = err
	}
}

func (e *encoder) tuple(t Tuple) *pb.Tuple {
	out := &pb.Tuple{Components: make([]*pb.Component, len(t))}
	for i, c := range t {
		p := &pb.Component{}
		out.Components[i] = p
		switch v := c.(type) {
		case nil:
			p.Kind = &pb.Component_Null{Null: &pb.Empty{}}
		case []byte:
			p.Kind = &pb.Component_Bytes{Bytes: v}
		case string:
			if !utf8.ValidString(v) {
				e.fail(invalid("key component %d is not valid UTF-8; use []byte", i))
			}
			p.Kind = &pb.Component_String_{String_: v}
		case int64:
			p.Kind = &pb.Component_I64{I64: v}
		case int32:
			p.Kind = &pb.Component_I64{I64: int64(v)}
		case int:
			p.Kind = &pb.Component_I64{I64: int64(v)}
		case uint64:
			p.Kind = &pb.Component_U64{U64: v}
		case uint32:
			p.Kind = &pb.Component_U64{U64: uint64(v)}
		case uint:
			p.Kind = &pb.Component_U64{U64: uint64(v)}
		case float64:
			p.Kind = &pb.Component_F64{F64: v}
		case bool:
			p.Kind = &pb.Component_Bool{Bool: v}
		case UUID:
			p.Kind = &pb.Component_Uuid{Uuid: v[:]}
		case time.Time:
			micros := v.UnixMicro()
			// It wraps around for years that 64 bits cannot hold.
			if d := v.Sub(time.UnixMicro(micros)); d < 0 || d >= time.Microsecond {
				e.fail(invalid("key component %d is a time out of range", i))
			}
			p.Kind = &pb.Component_Timestamp{Timestamp: micros}
		default:
			e.fail(invalid("key component %d has type %T, which keys cannot hold", i, c))
		}
	}
	return out
}

func (e *encoder) keys(keys []IndexKey) []*pb.IndexKey {
	out := make([]*pb.IndexKey, len(keys))
	for i, k := range keys {
		out[i] = &pb.IndexKey{Index: k.Index, Key: e.tuple(k.Key)}
	}
	return out
}

func (e *encoder) bound(b Bound) *pb.Bound {
	switch b.kind {
	case boundIncluded:
		return &pb.Bound{Kind: &pb.Bound_Included{Included: e.tuple(b.key)}}
	case boundExcluded:
		return &pb.Bound{Kind: &pb.Bound_Excluded{Excluded: e.tuple(b.key)}}
	}
	return &pb.Bound{Kind: &pb.Bound_Unbounded{Unbounded: &pb.Empty{}}}
}

// ttl returns a time to live in milliseconds, nil if it is zero. One of less
// than a millisecond is refused, rather than taken for none.
func (e *encoder) ttl(ttl time.Duration) *uint64 {
	if ttl == 0 {
		return nil
	}
	if ttl < time.Millisecond {
		e.fail(invalid("a time to live under a millisecond"))
	}
	return new(uint64(ttl.Milliseconds()))
}

func (c Condition) encode() *pb.Condition {
	switch c.kind {
	case condVersionIs:
		return &pb.Condition{Kind: &pb.Condition_VersionIs{VersionIs: c.version}}
	case condValueIs:
		return &pb.Condition{Kind: &pb.Condition_ValueIs{ValueIs: []byte(c.value)}}
	case condExists:
		return &pb.Condition{Kind: &pb.Condition_Exists{Exists: &pb.Empty{}}}
	case condNotExists:
		return &pb.Condition{Kind: &pb.Condition_NotExists{NotExists: &pb.Empty{}}}
	}
	return nil
}

func indexDefsToPB(defs []IndexDef) []*pb.IndexDef {
	out := make([]*pb.IndexDef, len(defs))
	for i, d := range defs {
		out[i] = &pb.IndexDef{Name: d.Name, Unique: d.Unique}
	}
	return out
}

// writeRequest is a write in the two forms the protocol has for it: alone,
// and in a transaction.
type writeRequest struct {
	alone *pb.Request
	inTxn *pb.TxnOp
}

func (op Put) keyspace() string        { return op.Keyspace }
func (op AddKeys) keyspace() string    { return op.Keyspace }
func (op RemoveKeys) keyspace() string { return op.Keyspace }
func (op Delete) keyspace() string     { return op.Keyspace }
func (op Add) keyspace() string        { return op.Keyspace }
func (op SetTTL) keyspace() string     { return op.Keyspace }

func (op Put) encode(e *encoder) writeRequest {
	m := &pb.PutRequest{Keyspace: op.Keyspace, Pk: e.tuple(op.PK), Value: op.Value,
		Cond: op.Cond.encode(), TtlMs: e.ttl(op.TTL)}
	if op.Keys != nil {
		m.ReplaceKeys, m.Keys = true, e.keys(*op.Keys)
	}
	return writeRequest{&pb.Request{Op: &pb.Request_Put{Put: m}}, &pb.TxnOp{Op: &pb.TxnOp_Put{Put: m}}}
}

func (op AddKeys) encode(e *encoder) writeRequest {
	m := &pb.AddKeysRequest{Keyspace: op.Keyspace, Pk: e.tuple(op.PK), Keys: e.keys(op.Keys), Cond: op.Cond.encode()}
	return writeRequest{&pb.Request{Op: &pb.Request_AddKeys{AddKeys: m}}, &pb.TxnOp{Op: &pb.TxnOp_AddKeys{AddKeys: m}}}
}

func (op RemoveKeys) encode(e *encoder) writeRequest {
	m := &pb.RemoveKeysRequest{Keyspace: op.Keyspace, Pk: e.tuple(op.PK), Keys: e.keys(op.Keys), Cond: op.Cond.encode()}
	return writeRequest{&pb.Request{Op: &pb.Request_RemoveKeys{RemoveKeys: m}}, &pb.TxnOp{Op: &pb.TxnOp_RemoveKeys{RemoveKeys: m}}}
}

func (op Delete) encode(e *encoder) writeRequest {
	m := &pb.DeleteRequest{Keyspace: op.Keyspace, Pk: e.tuple(op.PK), Cond: op.Cond.encode()}
	return writeRequest{&pb.Request{Op: &pb.Request_Delete{Delete: m}}, &pb.TxnOp{Op: &pb.TxnOp_Delete{Delete: m}}}
}

func (op Add) encode(e *encoder) writeRequest {
	m := &pb.AddRequest{Keyspace: op.Keyspace, Pk: e.tuple(op.PK), Delta: op.Delta, Min: op.Min, Max: op.Max,
		Cond: op.Cond.encode(), TtlMs: e.ttl(op.TTL)}
	return writeRequest{&pb.Request{Op: &pb.Request_Add{Add: m}}, &pb.TxnOp{Op: &pb.TxnOp_Add{Add: m}}}
}

func (op SetTTL) encode(e *encoder) writeRequest {
	m := &pb.SetTtlRequest{Keyspace: op.Keyspace, Pk: e.tuple(op.PK), TtlMs: e.ttl(op.TTL), Cond: op.Cond.encode()}
	return writeRequest{&pb.Request{Op: &pb.Request_SetTtl{SetTtl: m}}, &pb.TxnOp{Op: &pb.TxnOp_SetTtl{SetTtl: m}}}
}

func (e *encoder) write(op WriteOp) writeRequest {
	if op == nil {
		e.fail(invalid("a nil write operation"))
		return writeRequest{}
	}
	return op.encode(e)
}

func (e *encoder) txn(t Txn) *pb.TxnRequest {
	out := &pb.TxnRequest{}
	for i, c := range t.Conditions {
		p := &pb.TxnCondition{Keyspace: c.Keyspace, Cond: c.Cond.encode()}
		if p.Cond == nil {
			e.fail(invalid("condition %d of the transaction checks nothing", i))
		}
		if (c.PK == nil) == (c.Unique == nil) {
			e.fail(invalid("condition %d of the transaction needs either PK or Unique", i))
		}
		if c.Unique == nil {
			p.Target = &pb.TxnCondition_Pk{Pk: e.tuple(c.PK)}
		} else {
			p.Target = &pb.TxnCondition_Unique{Unique: &pb.UniqueKey{
				Index: c.Unique.Index, Key: e.tuple(c.Unique.Key)}}
		}
		out.Conditions = append(out.Conditions, p)
	}
	for _, op := range t.Ops {
		out.Ops = append(out.Ops, e.write(op).inTxn)
	}
	return out
}

func tupleFromPB(t *pb.Tuple) (Tuple, error) {
	out := make(Tuple, len(t.GetComponents()))
	for i, c := range t.GetComponents() {
		switch k := c.GetKind().(type) {
		case *pb.Component_Null:
			out[i] = nil
		case *pb.Component_Bytes:
			out[i] = k.Bytes
		case *pb.Component_String_:
			out[i] = k.String_
		case *pb.Component_I64:
			out[i] = k.I64
		case *pb.Component_U64:
			out[i] = k.U64
		case *pb.Component_F64:
			out[i] = k.F64
		case *pb.Component_Bool:
			out[i] = k.Bool
		case *pb.Component_Uuid:
			if len(k.Uuid) != 16 {
				return nil, unavailable("malformed response: a UUID must be 16 bytes")
			}
			out[i] = UUID(k.Uuid)
		case *pb.Component_Timestamp:
			out[i] = time.UnixMicro(k.Timestamp).UTC()
		default:
			return nil, unavailable("malformed response: a key component without a known type")
		}
	}
	return out, nil
}

func outcomeFromPB(w *pb.WriteResult) WriteOutcome {
	return WriteOutcome{Version: w.GetVersion(), Existed: w.GetExisted(), Value: w.GetValue()}
}

func txnOutcomeFromPB(t *pb.TxnResponse) ([]WriteOutcome, error) {
	if !t.GetCommitted() {
		aborted := &AbortedError{}
		for _, f := range t.GetFailed() {
			aborted.Failed = append(aborted.Failed, TxnFailure{
				Condition: f.GetIsCondition(), Position: int(f.GetIndex()), Err: errorFromPB(f.GetError())})
		}
		return nil, aborted
	}
	out := make([]WriteOutcome, len(t.GetResults()))
	for i, r := range t.GetResults() {
		out[i] = outcomeFromPB(r)
	}
	return out, nil
}

// recordFromPB returns nil for no record.
func recordFromPB(r *pb.Record) (*Record, error) {
	if r == nil {
		return nil, nil
	}
	pk, err := tupleFromPB(r.GetPk())
	if err != nil {
		return nil, err
	}
	out := &Record{PK: pk, Value: r.GetValue(), Version: r.GetVersion()}
	for _, k := range r.GetKeys() {
		key, err := tupleFromPB(k.GetKey())
		if err != nil {
			return nil, err
		}
		out.Keys = append(out.Keys, IndexKey{Index: k.GetIndex(), Key: key})
	}
	if r.ExpiresAtMs != nil {
		// The latest there is, for one that lasts longer than any time.
		out.ExpiresAt = time.UnixMilli(int64(min(*r.ExpiresAtMs, math.MaxInt64)))
	}
	return out, nil
}

// longestValue is the length of the longest value that op carries, to write
// or to compare.
func longestValue(op WriteOp) int {
	switch op := op.(type) {
	case Put:
		return max(len(op.Value), len(op.Cond.value))
	case AddKeys:
		return len(op.Cond.value)
	case RemoveKeys:
		return len(op.Cond.value)
	case Delete:
		return len(op.Cond.value)
	case Add:
		return len(op.Cond.value)
	case SetTTL:
		return len(op.Cond.value)
	}
	return 0
}

// keysSize is about how many bytes the keys that op carries take.
func keysSize(op WriteOp) int {
	var size int
	add := func(t Tuple) {
		for _, c := range t {
			switch c := c.(type) {
			case string:
				size += len(c)
			case []byte:
				size += len(c)
			}
			size += 9 // Of any other kind, at most about this.
		}
	}
	var keys []IndexKey
	switch op := op.(type) {
	case Put:
		add(op.PK)
		if op.Keys != nil {
			keys = *op.Keys
		}
	case AddKeys:
		add(op.PK)
		keys = op.Keys
	case RemoveKeys:
		add(op.PK)
		keys = op.Keys
	case Delete:
		add(op.PK)
	case Add:
		add(op.PK)
	case SetTTL:
		add(op.PK)
	}
	for _, k := range keys {
		size += len(k.Index) + 8
		add(k.Key)
	}
	return size
}
