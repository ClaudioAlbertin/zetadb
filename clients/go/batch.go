package zeta

import (
	"context"
	"errors"
	"slices"
	"sync"
)

// readsInFlight is how many requests of a Batch that read are in flight at
// once.
const readsInFlight = 64

// BatchOp is an operation of a [Client.Batch]: a [ReadOp] or a [WriteOp].
type BatchOp interface{ batchOp() }

func (ReadOp) batchOp()  {}
func (WriteOp) batchOp() {}

// ReadOp is a read, for [Client.Batch]: see [GetOp].
type ReadOp struct {
	keyspace string
	key      RecordKey
}

// GetOp is a [Client.Get].
func GetOp(keyspace string, key RecordKey) ReadOp { return ReadOp{keyspace, key} }

// BatchResult is what became of one operation of a [Client.Batch].
type BatchResult struct {
	// Record is what a [GetOp] found, if Err is nil.
	Record *Record
	// WriteOutcome is what a write did, if Err is nil.
	WriteOutcome
	// Err is what the operation would have failed with alone, such as
	// [ErrNotFound] for a GetOp of a missing record.
	Err error
}

// Batch performs many independent operations, reads and writes of any records
// in any keyspaces, and returns each one's result in the order of ops:
//
//	results := db.Batch(ctx,
//		zeta.GetOp("users", zeta.Key(42)),
//		zeta.PutOp("orders", zeta.Key(42, 1), order),
//		zeta.IncrementOp("stats", zeta.Key("orders"), 1),
//	)
//
// Each does what it would do alone. None waits for another or sees its effect
// for sure, not even one of the same record. For that, use [Client.Txn]; and
// for many records as of one moment, [Client.GetMany].
//
// Any number, sent in as few requests as they fit in. The writes share the
// client's timeout; each request that reads has it. More writes than fit in that
// time need several batches.
//
// The call itself has no error to return, so look at each result's Err.
func (c *Client) Batch(ctx context.Context, ops ...BatchOp) []BatchResult {
	out := make([]BatchResult, len(ops))
	var writes []WriteOp
	var writesAt []int
	byKeyspace := make(map[string][]int) // The reads by primary key.
	var reads [][]int                    // Those that go in one request.
	for i, op := range ops {
		switch op := op.(type) {
		case WriteOp:
			writes, writesAt = append(writes, op), append(writesAt, i)
		case ReadOp:
			if _, ok := op.key.(Tuple); ok {
				byKeyspace[op.keyspace] = append(byKeyspace[op.keyspace], i)
			} else {
				reads = append(reads, []int{i})
			}
		default:
			out[i].Err = invalid("an empty BatchOp")
		}
	}
	for _, at := range byKeyspace {
		reads = slices.AppendSeq(reads, slices.Chunk(at, maxBatchOps))
	}

	var wg sync.WaitGroup
	wg.Go(func() {
		for i, r := range c.writeBatch(ctx, writes) {
			out[writesAt[i]] = r
		}
	})
	again := c.readAll(ctx, ops, reads, out)
	c.readAll(ctx, ops, again, out)
	wg.Wait()
	return out
}

// readAll performs reads, each entry being those of one request, and returns
// the ones to do again, one by one.
func (c *Client) readAll(ctx context.Context, ops []BatchOp, reads [][]int, out []BatchResult) (again [][]int) {
	var wg sync.WaitGroup
	var mu sync.Mutex // For again.
	slots := make(chan struct{}, readsInFlight)
	for _, at := range reads {
		slots <- struct{}{}
		wg.Go(func() {
			if !c.readMany(ctx, ops, at, out) {
				mu.Lock()
				again = slices.AppendSeq(again, slices.Chunk(at, 1))
				mu.Unlock()
			}
			<-slots
		})
	}
	wg.Wait()
	return again
}

// readMany performs the reads of ops at these places: one, or several by
// primary key in one keyspace. It returns false if one of several keys is at
// fault, and has failed them all.
func (c *Client) readMany(ctx context.Context, ops []BatchOp, at []int, out []BatchResult) bool {
	first := ops[at[0]].(ReadOp)
	if len(at) == 1 {
		out[at[0]].Record, out[at[0]].Err = c.Get(ctx, first.keyspace, first.key)
		return true
	}
	pks := make([]Tuple, len(at))
	for i, a := range at {
		pks[i] = ops[a].(ReadOp).key.(Tuple)
	}
	records, err := c.GetMany(ctx, first.keyspace, pks)
	if errors.Is(err, ErrInvalidArgument) || errors.Is(err, ErrLimitExceeded) {
		return false
	}
	for i, a := range at {
		if err != nil {
			out[a].Err = err
		} else if out[a].Record = records[i]; records[i] == nil {
			out[a].Err = &Error{kind: ErrNotFound}
		}
	}
	return true
}
