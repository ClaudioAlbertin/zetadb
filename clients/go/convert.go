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

func (e *encoder) keys(keys []IndexedKey) []*pb.IndexKey {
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

func (e *encoder) filter(f filter) *pb.Filter {
	if len(f.any) == 0 {
		e.fail(invalid("a filter without a span"))
	}
	out := &pb.Filter{Not: f.not}
	for _, s := range f.any {
		if s == nil {
			e.fail(invalid("a filter on nothing"))
			continue
		}
		index, start, end := s.span()
		span := &pb.KeySpan{Start: e.bound(start), End: e.bound(end)}
		if index != nil {
			if span.Index = *index; span.Index == "" { // It would mean the primary key.
				e.fail(invalid("a filter on an index without a name"))
			}
		}
		out.Any = append(out.Any, span)
	}
	return out
}

// ttl returns a time to live in milliseconds; nil for [NoTTL].
func (e *encoder) ttl(ttl time.Duration) *uint64 {
	if ttl == NoTTL {
		return nil
	}
	if ttl < time.Millisecond {
		e.fail(invalid("a time to live under a millisecond"))
	}
	return new(uint64(ttl.Milliseconds()))
}

func (c condition) encode() *pb.Condition {
	switch c.kind {
	case condVersion:
		return &pb.Condition{Kind: &pb.Condition_VersionIs{VersionIs: c.version}}
	case condValue:
		return &pb.Condition{Kind: &pb.Condition_ValueIs{ValueIs: c.value}}
	case condExists:
		return &pb.Condition{Kind: &pb.Condition_Exists{Exists: &pb.Empty{}}}
	case condNotExists:
		return &pb.Condition{Kind: &pb.Condition_NotExists{NotExists: &pb.Empty{}}}
	}
	return nil
}

func (e *encoder) require(r Requirement) *pb.TxnCondition {
	if r.cond == nil || r.cond.condition().kind == condNone {
		e.fail(invalid("a requirement without a condition"))
		return nil
	}
	p := &pb.TxnCondition{Keyspace: r.keyspace, Cond: r.cond.condition().encode()}
	switch k := r.key.(type) {
	case Tuple:
		p.Target = &pb.TxnCondition_Pk{Pk: e.tuple(k)}
	case IndexedKey:
		p.Target = &pb.TxnCondition_Unique{Unique: &pb.UniqueKey{Index: k.Index, Key: e.tuple(k.Key)}}
	default:
		e.fail(invalid("a requirement without a key"))
	}
	return p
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

// txnOutcomeFromPB takes the operations to name their failures.
func txnOutcomeFromPB(t *pb.TxnResponse, ops []WriteOp) ([]WriteOutcome, error) {
	if !t.GetCommitted() {
		aborted := &AbortedError{}
		for _, f := range t.GetFailed() {
			failure := TxnFailure{Requirement: f.GetIsCondition(), Position: int(f.GetIndex()), Err: errorFromPB(f.GetError())}
			if !failure.Requirement && failure.Position < len(ops) {
				failure.Err = ops[failure.Position].failure(failure.Err)
			}
			aborted.Failed = append(aborted.Failed, failure)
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
		out.IndexKeys = append(out.IndexKeys, IndexedKey{Index: k.GetIndex(), Key: key})
	}
	if r.ExpiresAtMs != nil {
		// The latest there is, for one that lasts longer than any time.
		out.ExpiresAt = time.UnixMilli(int64(min(*r.ExpiresAtMs, math.MaxInt64)))
	}
	return out, nil
}
