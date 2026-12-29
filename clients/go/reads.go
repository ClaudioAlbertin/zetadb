package zeta

import (
	"context"
	"iter"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/ClaudioAlbertin/zetadb/clients/go/internal/zetapb"
)

const (
	// scanPage is how many records a scan asks for at a time.
	scanPage = 256
	// maxScanPage is the most records the protocol has in one answer.
	maxScanPage = 1000
	// defaultPage is how many records a ScanPage holds unless told otherwise.
	defaultPage = 100
)

// Record is a record as reads return it.
type Record struct {
	PK    Tuple
	Value []byte
	// Version changes with the value and the index keys, but not with the
	// expiry: see [IfVersion].
	Version uint64
	// IndexKeys are sorted by index name, then key.
	IndexKeys []IndexedKey
	// ExpiresAt is when the record is gone; the zero time: never.
	ExpiresAt time.Time
}

// ReadOption is [WithTS].
type ReadOption interface{ served(Timestamp) }

type withTS struct{ ts *Timestamp }

func (o withTS) served(ts Timestamp) { *o.ts = ts }

// WithTS has a [Client.Get] or [Client.GetMany] also set *ts to the timestamp
// of the snapshot it read, whether there is such a record or not: also when it
// fails with [ErrNotFound], but with no other error. [ReadAsOf] reads on at the
// same moment.
//
// What was read is at most as old as that says, but for clock skew, and can be
// current: a strong read has the time of the last commit in its group, usually
// up to about a second ago if nothing is written there. So can a bounded one,
// even if that is further back than its bound.
func WithTS(ts *Timestamp) ReadOption { return withTS{ts} }

// report tells the options of a read its timestamp.
func report(ts Timestamp, opts []ReadOption) {
	for _, o := range opts {
		o.served(ts)
	}
}

// Get returns the record with a primary key, or with a key in a unique
// index: see [Key] and [IndexKey]. It fails with [ErrNotFound] if there is none.
func (c *Client) Get(ctx context.Context, keyspace string, key RecordKey, opts ...ReadOption) (*Record, error) {
	var e encoder
	var req *pb.Request
	switch k := key.(type) {
	case Tuple:
		req = &pb.Request{Op: &pb.Request_Get{Get: &pb.GetRequest{Keyspace: keyspace, Pk: e.tuple(k)}}}
	case IndexedKey:
		req = &pb.Request{Op: &pb.Request_GetBy{GetBy: &pb.GetByRequest{Keyspace: keyspace, Index: k.Index, Key: e.tuple(k.Key)}}}
	default:
		return nil, invalid("a read of no key")
	}
	if e.err != nil {
		return nil, e.err
	}
	resp, err := c.sendRead(ctx, keyspace, req)
	if err != nil {
		return nil, err
	}
	if resp.GetGet() == nil {
		return nil, unexpectedResponse()
	}
	r, err := recordFromPB(resp.GetGet().GetRecord())
	if err != nil {
		return nil, err
	}
	report(Timestamp(resp.GetTs()), opts)
	if r == nil {
		return nil, &Error{kind: ErrNotFound}
	}
	return r, nil
}

// GetMany returns many records of one keyspace by primary key, all at one
// snapshot, in the order of pks; nil where there is none. Any number:
// they are asked for in several requests, each with the client's timeout. For
// no pks, nothing is read, and [WithTS] gives [Client.SessionTS].
func (c *Client) GetMany(ctx context.Context, keyspace string, pks []Tuple, opts ...ReadOption) ([]*Record, error) {
	var e encoder
	keys := make([]*pb.Tuple, len(pks))
	for i, pk := range pks {
		keys[i] = e.tuple(pk)
	}
	if e.err != nil {
		return nil, e.err
	}
	out := make([]*Record, 0, len(pks))
	at, ts := c, c.SessionTS()
	for len(out) < len(pks) {
		batch, size := keys[len(out):], 0
		batch = batch[:min(len(batch), maxBatchOps)]
		for i, k := range batch {
			if size += proto.Size(k) + 16; size > maxBatchBytes && i > 0 {
				batch = batch[:i]
				break
			}
		}
		resp, err := at.sendRead(ctx, keyspace, &pb.Request{Op: &pb.Request_GetMany{GetMany: &pb.GetManyRequest{
			Keyspace: keyspace, Pks: batch,
		}}})
		if err != nil {
			return nil, err
		}
		if resp.GetGetMany() == nil {
			return nil, unexpectedResponse()
		}
		records := resp.GetGetMany().GetRecords()
		if len(records) == 0 || len(records) > len(batch) {
			return nil, unavailable("a batched read answered with the wrong count")
		}
		for _, g := range records {
			r, err := recordFromPB(g.GetRecord())
			if err != nil {
				return nil, err
			}
			out = append(out, r)
		}
		// The rest at the same snapshot.
		ts = Timestamp(resp.GetTs())
		at = c.WithReadMode(ReadAsOf(ts))
	}
	report(ts, opts)
	return out, nil
}

// ScanOption is [Reverse], [Limit], [Where], [WhereAny] or [WhereNot].
type ScanOption interface{ applyScan(*scanOptions) }

type scanOptions struct {
	reverse bool
	limit   *int
	filters []filter
}

// filter keeps the records in at least one of any, or with not those in none.
type filter struct {
	any []Span
	not bool
}

type scanOption func(*scanOptions)

func (o scanOption) applyScan(s *scanOptions) { o(s) }

// Reverse scans from the last key to the first.
func Reverse() ScanOption { return scanOption(func(s *scanOptions) { s.reverse = true }) }

// Limit ends a scan after n records.
func Limit(n int) ScanOption { return scanOption(func(s *scanOptions) { s.limit = &n }) }

// Where leaves out the records that are not in all of these spans: those that
// scanning one of them would not return. A record with several keys in an index
// is in a span if one of them is. Several of these options all have to hold.
//
// The scan still visits every record in its own span. If a filter leaves out
// most of them, an index with both keys, such as customer and status, is faster.
func Where(spans ...Span) ScanOption {
	return scanOption(func(s *scanOptions) {
		for _, span := range spans {
			s.filters = append(s.filters, filter{any: []Span{span}})
		}
	})
}

// WhereAny leaves out the records that are in none of these spans: see [Where].
func WhereAny(spans ...Span) ScanOption {
	return scanOption(func(s *scanOptions) { s.filters = append(s.filters, filter{any: spans}) })
}

// WhereNot leaves out the records that are in this span: see [Where].
func WhereNot(span Span) ScanOption {
	return scanOption(func(s *scanOptions) { s.filters = append(s.filters, filter{[]Span{span}, true}) })
}

// ScanItem is a record that a scan found.
type ScanItem struct {
	// Key is the key that matched: the index key in a scan of an index, else
	// the primary key.
	Key    Tuple
	Record *Record
}

// Scan returns the records of a part of a keyspace, in the order of its keys,
// all at one snapshot.
//
// What to scan is a [KeyPrefix], [KeyRange], [IndexPrefix] or [IndexRange].
// Records are fetched as the loop needs them, a page at a time, each within
// the client's timeout. An error ends the loop, and looping again starts the
// scan anew.
func (c *Client) Scan(ctx context.Context, keyspace string, what Span, opts ...ScanOption) iter.Seq2[ScanItem, error] {
	return func(yield func(ScanItem, error) bool) {
		req, limit, err := newScan(keyspace, what, opts)
		for left := limit; err == nil; {
			req.Limit = scanPage
			if limit != nil {
				req.Limit = uint32(min(*left, scanPage))
			}
			var page *ScanPage
			if page, err = c.scan(ctx, req); err != nil {
				break
			}
			for _, item := range page.Items {
				if !yield(item, nil) {
					return
				}
			}
			if left != nil {
				left = new(*left - len(page.Items))
			}
			if page.Cursor == nil || left != nil && *left <= 0 {
				return
			}
			req.Cursor = page.Cursor
		}
		yield(ScanItem{}, err)
	}
}

// ScanCursor is where the next page of a scan starts. It can be stored, and
// is good for as long as the scan's snapshot is kept.
type ScanCursor []byte

// ScanPage is one page of a scan.
type ScanPage struct {
	Items []ScanItem
	// TS is the timestamp of the snapshot read, the same for all pages.
	TS Timestamp
	// Cursor continues the scan; nil once it is done.
	Cursor ScanCursor
}

// ScanPage returns one page of a scan, for a caller that cannot keep a loop
// over [Client.Scan] running between pages, such as a web page that shows the
// next ones on request. Its cursor continues the scan, which must ask for the
// same; the first page takes nil. A page holds [Limit] records, 100 unless
// set, or fewer if it is the last.
func (c *Client) ScanPage(ctx context.Context, keyspace string, what Span, cursor ScanCursor, opts ...ScanOption) (*ScanPage, error) {
	req, limit, err := newScan(keyspace, what, opts)
	if err != nil {
		return nil, err
	}
	left := defaultPage
	if limit != nil {
		left = *limit
	}
	req.Cursor = cursor
	out := &ScanPage{}
	for {
		req.Limit = uint32(min(left, maxScanPage))
		page, err := c.scan(ctx, req)
		if err != nil {
			return nil, err
		}
		out.Items = append(out.Items, page.Items...)
		out.TS, out.Cursor = page.TS, page.Cursor
		left -= len(page.Items)
		if page.Cursor == nil || left <= 0 {
			return out, nil
		}
		req.Cursor = page.Cursor
	}
}

// newScan returns a scan's request, without a limit, and that limit.
func newScan(keyspace string, what Span, opts []ScanOption) (*pb.ScanRequest, *int, error) {
	if what == nil {
		return nil, nil, invalid("a scan of nothing")
	}
	var o scanOptions
	for _, opt := range opts {
		opt.applyScan(&o)
	}
	if o.limit != nil && *o.limit <= 0 {
		return nil, nil, invalid("a scan's limit must be positive")
	}
	var e encoder
	index, start, end := what.span()
	req := &pb.ScanRequest{Keyspace: keyspace, Start: e.bound(start), End: e.bound(end), Reverse: o.reverse}
	if index != nil {
		if req.Index = *index; req.Index == "" { // It would mean the primary key.
			return nil, nil, invalid("a scan of an index without a name")
		}
	}
	for _, f := range o.filters {
		req.Filters = append(req.Filters, e.filter(f))
	}
	return req, o.limit, e.err
}

// scan reads one page, which can be short, or even empty, and not the last.
func (c *Client) scan(ctx context.Context, req *pb.ScanRequest) (*ScanPage, error) {
	resp, err := c.sendRead(ctx, req.Keyspace, &pb.Request{Op: &pb.Request_Scan{Scan: req}})
	if err != nil {
		return nil, err
	}
	s := resp.GetScan()
	if s == nil {
		return nil, unexpectedResponse()
	}
	if len(s.GetItems()) > int(req.Limit) {
		return nil, unavailable("a scan answered with too much")
	}
	page := &ScanPage{TS: Timestamp(resp.GetTs())}
	if len(s.GetCursor()) > 0 {
		page.Cursor = s.GetCursor()
	}
	for _, i := range s.GetItems() {
		key, err := tupleFromPB(i.GetKey())
		if err != nil {
			return nil, err
		}
		r, err := recordFromPB(i.GetRecord())
		if err != nil {
			return nil, err
		}
		if r == nil {
			return nil, unavailable("malformed response: a scan item without a record")
		}
		page.Items = append(page.Items, ScanItem{Key: key, Record: r})
	}
	return page, nil
}
