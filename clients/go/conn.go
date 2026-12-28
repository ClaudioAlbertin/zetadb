package zeta

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/proto"

	pb "github.com/ClaudioAlbertin/zetadb/clients/go/internal/zetapb"
)

const (
	// maxMessageBytes is the longest any protobuf message can be.
	maxMessageBytes = math.MaxInt32
	// defaultRequestBytes is the largest request that every node takes. For
	// more, a node is asked.
	defaultRequestBytes = 10 << 20
	// frameTag comes before every frame: field 1 of Stream, length-delimited.
	frameTag = 0x0A
	// connectTimeout is the longest wait for a connection, so that a node
	// that drops packets costs a retry elsewhere rather than the whole
	// deadline.
	connectTimeout = time.Second
	// replySlack is how long past the deadline it sent to wait for the
	// server's answer, for the trip back.
	replySlack = 250 * time.Millisecond
	// maxSilence is how long a connection with requests on it may bring
	// nothing before a call given up by its context counts it as broken.
	maxSilence = time.Second
	// sendQueue is how many frames wait for a connection's writer at most.
	sendQueue = 4096
)

// conn is one multiplexed connection to one node: requests go out as they
// come, and answers are matched to them by id.
type conn struct {
	addr   string
	nc     net.Conn
	frames chan []byte
	// done is closed with the connection.
	done chan struct{}
	// maxRequest is the largest request the node takes; 0 until asked. It is
	// a setting, so it changes only with a restart, which ends the connection.
	maxRequest atomic.Uint64

	mu sync.Mutex
	// pending holds the requests waiting for an answer, by id; nil once
	// the connection is closed.
	pending map[uint64]chan *pb.Response
	nextID  uint64
	// retired: closes once nothing is pending.
	retired bool
	// silentSince is when the first request was sent since the last
	// answer; zero if none was.
	silentSince time.Time
}

// callError is a request's failure on one connection.
type callError struct {
	err *Error
	// sent: the request may have reached the server.
	sent bool
	// healthy: nothing says the connection is broken, because the server
	// answered, or because the caller gave up early.
	healthy bool
	// group is the one that the request is for, if the server says that it is
	// not to be answered there.
	group *uint32
}

func openConn(addr string) (*conn, error) {
	nc, err := net.DialTimeout("tcp", addr, connectTimeout)
	if err != nil {
		return nil, unavailable("%v", err)
	}
	c := &conn{
		addr:    addr,
		nc:      nc,
		frames:  make(chan []byte, sendQueue),
		done:    make(chan struct{}),
		pending: make(map[uint64]chan *pb.Response),
	}
	go c.write()
	go c.read()
	return c, nil
}

func (c *conn) write() {
	defer c.close()
	w := bufio.NewWriterSize(c.nc, 64<<10)
	for {
		select {
		case f := <-c.frames:
			if _, err := w.Write(f); err != nil {
				return
			}
		case <-c.done:
			return
		}
		// Flush once no more frames wait.
		if len(c.frames) == 0 {
			if err := w.Flush(); err != nil {
				return
			}
		}
	}
}

func (c *conn) read() {
	defer c.close()
	r := bufio.NewReaderSize(c.nc, 64<<10)
	for {
		resp, err := readResponse(r)
		if err != nil {
			return
		}
		c.mu.Lock()
		c.silentSince = time.Time{}
		// Before removing it, which may close the connection. It has room:
		// each request gets one answer.
		if reply := c.pending[resp.GetId()]; reply != nil {
			reply <- resp
			c.removeLocked(resp.GetId())
		}
		c.mu.Unlock()
	}
}

// readResponse reads the next frame, which must hold a response. An error
// ends the connection.
func readResponse(r *bufio.Reader) (*pb.Response, error) {
	if tag, err := r.ReadByte(); err != nil || tag != frameTag {
		return nil, errors.Join(err, errors.New("no frame"))
	}
	n, err := binary.ReadUvarint(r)
	if err != nil {
		return nil, err
	}
	if n > maxMessageBytes {
		return nil, errors.New("frame too long")
	}
	// Grow the buffer as bytes arrive, rather than trusting the length for
	// the allocation.
	body := bytes.NewBuffer(make([]byte, 0, min(n, 1<<20)+bytes.MinRead))
	if _, err := io.CopyN(body, r, int64(n)); err != nil {
		return nil, err
	}
	var f pb.Frame
	if err := proto.Unmarshal(body.Bytes(), &f); err != nil {
		return nil, err
	}
	resp := f.GetResponse()
	if resp == nil {
		return nil, errors.New("not a response")
	}
	return resp, nil
}

// encodeFrame returns req as a frame.
func encodeFrame(req *pb.Request) ([]byte, *Error) {
	f := &pb.Frame{Body: &pb.Frame_Request{Request: req}}
	var buf bytes.Buffer
	buf.WriteByte(frameTag)
	if _, err := protodelim.MarshalTo(&buf, f); err != nil {
		return nil, invalid("%v", err)
	}
	return buf.Bytes(), nil
}

func (c *conn) isClosed() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

// close fails everything still waiting.
func (c *conn) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closeLocked()
}

func (c *conn) closeLocked() {
	if c.pending != nil {
		c.pending = nil
		close(c.done)
		c.nc.Close()
	}
}

// retire closes the connection once the requests on it are done.
func (c *conn) retire() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.retired = true
	if len(c.pending) == 0 {
		c.closeLocked()
	}
}

func (c *conn) removeLocked(id uint64) {
	delete(c.pending, id)
	if len(c.pending) == 0 && c.retired {
		c.closeLocked()
	}
}

// takes checks that the node takes a request of size bytes. It would close
// the connection on a larger one (R-WIRE-1), failing whatever else waits
// there. Every node takes defaultRequestBytes; for more, it is asked. Its
// settings may differ from the other nodes', so only the leader of the
// request's group group refuses for good: another node redirects to it, as it
// would have with a smaller request.
func (c *conn) takes(ctx context.Context, size uint64, group uint32, timeout time.Duration) *callError {
	if size <= defaultRequestBytes || size <= c.maxRequest.Load() {
		return nil
	}
	resp, ce := c.call(ctx, &pb.Request{Op: &pb.Request_Topology{Topology: &pb.TopologyRequest{}}}, timeout)
	if ce != nil {
		ce.sent = false // Asking is not sending the request itself.
		return ce
	}
	t := resp.GetTopology()
	if t == nil {
		return &callError{err: unexpectedResponse(), healthy: true}
	}
	c.maxRequest.Store(t.MaxRequestBytes)
	if size <= t.MaxRequestBytes {
		return nil
	}
	if int(group) < len(t.Leads) && t.Leads[group] {
		return &callError{err: overLimit("request size"), healthy: true}
	}
	leader := ""
	if int(group) < len(t.Leaders) {
		leader = t.Leaders[group]
	}
	return &callError{err: &Error{kind: errNotLeader, Message: leader}, healthy: true}
}

// call sends req, which it completes with an id and a deadline of `timeout`
// from now, and waits for the answer.
func (c *conn) call(ctx context.Context, req *pb.Request, timeout time.Duration) (*pb.Response, *callError) {
	reply := make(chan *pb.Response, 1)
	c.mu.Lock()
	if c.pending == nil {
		c.mu.Unlock()
		return nil, &callError{err: unavailable("connection closed")}
	}
	c.nextID++
	id := c.nextID
	c.pending[id] = reply
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.removeLocked(id)
		c.mu.Unlock()
	}()

	req.Id = id
	// This client follows leaders itself: redirect it, never forward.
	req.NoForward = true
	req.TimeoutMs = millis32(timeout, 1)
	frame, err := encodeFrame(req)
	if err != nil {
		return nil, &callError{err: err, healthy: true}
	}
	timer := time.NewTimer(timeout + replySlack)
	defer timer.Stop()
	select {
	case c.frames <- frame:
	case <-c.done:
		return nil, &callError{err: unavailable("connection closed")}
	case <-ctx.Done():
		return nil, &callError{err: unavailable("not sent in time"), healthy: !c.silent()}
	case <-timer.C:
		return nil, &callError{err: unavailable("not sent in time")}
	}
	c.mu.Lock()
	if c.silentSince.IsZero() && len(reply) == 0 {
		c.silentSince = time.Now()
	}
	c.mu.Unlock()

	var resp *pb.Response
	select {
	case resp = <-reply:
	case <-c.done:
		// The answer may have come just before the end.
		select {
		case resp = <-reply:
		default:
			return nil, &callError{err: unavailable("connection closed"), sent: true}
		}
	// We stop waiting, but the server may still execute it: the outcome is
	// unknown, never "not executed" (R-API-5).
	case <-ctx.Done():
		return nil, &callError{err: unavailable("no response before the context ended"),
			sent: true, healthy: !c.silent(),
		}
	case <-timer.C:
		return nil, &callError{err: unavailable("no response within the deadline"), sent: true}
	}
	switch r := resp.GetResult().(type) {
	case nil:
		return nil, &callError{err: unavailable("empty response"), sent: true}
	case *pb.Response_Error:
		return nil, &callError{err: errorFromPB(r.Error), sent: true, healthy: true, group: r.Error.Group}
	}
	return resp, nil
}

// silent reports whether the connection has left requests without any
// answer for so long that it is probably broken.
func (c *conn) silent() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.silentSince.IsZero() && time.Since(c.silentSince) >= maxSilence
}

// millis32 returns d in milliseconds, at least `least` and at most what 32
// bits hold.
func millis32(d time.Duration, least int64) uint32 {
	return uint32(min(max(d.Milliseconds(), least), 1<<32-1))
}
