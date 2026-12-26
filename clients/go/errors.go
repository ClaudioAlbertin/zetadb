package zeta

import (
	"context"
	"errors"
	"fmt"
	"time"

	pb "github.com/ClaudioAlbertin/zetadb/clients/go/internal/zetapb"
)

// The kinds of error a call can fail with: compare with [errors.Is]. The
// details, for the kinds that have any, are in an [*Error].
var (
	ErrKeyspaceNotFound = errors.New("keyspace not found")
	ErrIndexNotFound    = errors.New("index not found")
	// ErrAlreadyExists: a keyspace or index of that name exists with
	// another definition, or the record to insert exists.
	ErrAlreadyExists = errors.New("already exists")
	// ErrNotFound: no such record, for a Get or for a write that needs one:
	// Update, AddIndexKeys, RemoveIndexKeys or SetTTL.
	ErrNotFound = errors.New("record not found")
	// ErrConditionFailed: a condition did not hold; nothing changed.
	ErrConditionFailed = errors.New("condition failed")
	// ErrUniqueViolation: another record has the key in a unique index;
	// nothing changed.
	ErrUniqueViolation = errors.New("unique index violation")
	ErrLimitExceeded   = errors.New("limit exceeded")
	ErrInvalidArgument = errors.New("invalid argument")
	// ErrOverloaded: the server is over capacity and did not run the
	// request; retry later.
	ErrOverloaded = errors.New("overloaded")
	// ErrDeadlineExceeded: the deadline passed. A write was not applied.
	ErrDeadlineExceeded = errors.New("deadline exceeded")
	// ErrUnavailable: the cluster could not be reached in time. A write was
	// not applied.
	ErrUnavailable = errors.New("unavailable")
	// ErrUnknownOutcome: a write may or may not have been applied: it was
	// sent, and no answer came. After any other error it was not, except in
	// part by DeleteRange.
	ErrUnknownOutcome = errors.New("outcome unknown: the write may or may not have been applied")
	// ErrClosed: the client was closed before the call had any effect.
	ErrClosed     = errors.New("client closed")
	ErrStorage    = errors.New("storage error")
	ErrCorruption = errors.New("corruption")
	// ErrOutOfRange: an increment would leave its bounds; nothing changed.
	ErrOutOfRange = errors.New("increment out of range")
	// ErrConflict: a transaction gave way to another one and did nothing;
	// retrying is safe.
	ErrConflict = errors.New("conflict with another transaction")
	// ErrSnapshotExpired: a read at a timestamp older than the history
	// kept.
	ErrSnapshotExpired = errors.New("snapshot expired")
	// ErrCursorExpired: a change feed cursor or start older than the
	// deletions kept; subscribe again from the beginning.
	ErrCursorExpired = errors.New("change feed cursor expired")

	// Handled within the client, or sent between nodes only: these never
	// reach the application.
	errNotLeader      = errors.New("not the leader")
	errSessionExpired = errors.New("session expired")
	errLocked         = errors.New("locked by a transaction")
	errNotResolved    = errors.New("timestamp not resolved yet")
)

// Error is an error with its details. Every call fails with one, except
// that a context canceled before it had any effect ends it with
// [context.Canceled], and an aborted transaction with an [*AbortedError].
type Error struct {
	// Message is the keyspace, index or limit concerned, or what went
	// wrong.
	Message string
	// CurrentVersion, for ErrConditionFailed: the record's version now, or
	// nil if it does not exist.
	CurrentVersion *uint64
	// Value, for ErrOutOfRange: the number, which has not changed.
	Value int64
	// RetryAfter, for ErrOverloaded: about how long to wait before
	// retrying, or 0 if the server could not tell.
	RetryAfter time.Duration

	kind error
	// cause is the context's error, if that is what ended the call.
	cause error
}

func (e *Error) Error() string {
	s := "zeta: " + e.kind.Error()
	if e.Message != "" {
		s += ": " + e.Message
	}
	switch {
	case e.CurrentVersion != nil:
		s += fmt.Sprintf(" (current version: %d)", *e.CurrentVersion)
	case e.kind == ErrOutOfRange:
		s += fmt.Sprintf(" (the value is %d)", e.Value)
	case e.RetryAfter != 0:
		s += fmt.Sprintf(" (retry after %v)", e.RetryAfter)
	}
	return s
}

// Unwrap returns the kind of error and, if the context ended the call, the
// context's error.
func (e *Error) Unwrap() []error {
	if e.cause != nil {
		return []error{e.kind, e.cause}
	}
	return []error{e.kind}
}

// AbortedError is what [Client.Txn] fails with when the transaction was
// aborted: nothing of it was applied. errors.Is and errors.As look through
// it at each failure.
type AbortedError struct {
	// Failed lists every requirement that failed; if they all held, the
	// operation that failed first.
	Failed []TxnFailure
}

// TxnFailure is a part of a transaction that failed, and why.
type TxnFailure struct {
	// Requirement says whether Position counts the transaction's
	// requirements, from 0; if not, it counts its operations.
	Requirement bool
	Position    int
	Err         error
}

func (e *AbortedError) Error() string {
	s := "zeta: transaction aborted"
	for _, f := range e.Failed {
		part := "operation"
		if f.Requirement {
			part = "requirement"
		}
		s += fmt.Sprintf("; %s %d: %v", part, f.Position, f.Err)
	}
	return s
}

// Unwrap returns the failures' errors.
func (e *AbortedError) Unwrap() []error {
	errs := make([]error, len(e.Failed))
	for i, f := range e.Failed {
		errs[i] = f.Err
	}
	return errs
}

func unavailable(format string, args ...any) *Error {
	return &Error{kind: ErrUnavailable, Message: fmt.Sprintf(format, args...)}
}

func invalid(format string, args ...any) *Error {
	return &Error{kind: ErrInvalidArgument, Message: fmt.Sprintf(format, args...)}
}

func overLimit(name string) *Error {
	return &Error{kind: ErrLimitExceeded, Message: name}
}

func unexpectedResponse() *Error { return unavailable("unexpected response type") }

func unknownOutcome(why string) *Error {
	return &Error{kind: ErrUnknownOutcome, Message: why}
}

// unexpectedAnswer is the error of a write answered with something that is
// no answer to it.
func unexpectedAnswer() *Error { return unknownOutcome("unexpected response") }

// contextErr is why ctx ended, or nil. Its timer may fire a little after its
// deadline, and until then ctx.Err() is nil, so this looks at the clock too.
func contextErr(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d, ok := ctx.Deadline(); ok && !time.Now().Before(d) {
		return context.DeadlineExceeded
	}
	return nil
}

// notRun is the error of a request that had no effect, and ended with ctx,
// with its deadline or with the client.
func (c *Client) notRun(ctx context.Context) error {
	cause := contextErr(ctx)
	switch {
	case cause == context.Canceled:
		return context.Canceled
	case cause == nil && c.shared.isClosed():
		return &Error{kind: ErrClosed}
	}
	return &Error{kind: ErrDeadlineExceeded, cause: cause}
}

// unanswered is the error of a write that may have been applied, and ended
// likewise.
func (c *Client) unanswered(ctx context.Context) error {
	e := unknownOutcome("no answer within the deadline")
	e.cause = contextErr(ctx)
	switch {
	case e.cause == context.Canceled:
		e.Message = "canceled"
	case e.cause == nil && c.shared.isClosed():
		e.Message = "the client was closed"
	}
	return e
}

// dueTo is err, of a call that was given up for its deadline, maybe a
// little before it: no node was reached, say, or the server refused it. It
// notes if that deadline was the context's. A closed client ends calls too,
// whatever their deadline.
func (c *Client) dueTo(ctx context.Context, deadline time.Time, err error) error {
	if c.shared.isClosed() {
		return err
	}
	var e *Error
	if cd, ok := ctx.Deadline(); ok && !cd.After(deadline) && errors.As(err, &e) && e.cause == nil {
		late := *e // Other calls may have been given e too.
		late.cause = context.DeadlineExceeded
		return &late
	}
	return err
}

// refusedUnanswered is the error of a write that may have been applied, and
// is over a limit of the node now asked about it (R-DATA-8).
func refusedUnanswered(limit string) error {
	return unknownOutcome("a retry was over the " + limit + " limit")
}

// expiredUnanswered is the error of a write that may have been applied,
// and can no longer be asked about.
func expiredUnanswered() error {
	return unknownOutcome("the session expired before an answer came")
}

// errorKinds has the kind of each error code of the protocol. A test checks
// that none is missing.
var errorKinds = map[pb.ErrorCode]error{
	pb.ErrorCode_KEYSPACE_NOT_FOUND: ErrKeyspaceNotFound,
	pb.ErrorCode_INDEX_NOT_FOUND:    ErrIndexNotFound,
	pb.ErrorCode_ALREADY_EXISTS:     ErrAlreadyExists,
	pb.ErrorCode_NOT_FOUND:          ErrNotFound,
	pb.ErrorCode_CONDITION_FAILED:   ErrConditionFailed,
	pb.ErrorCode_UNIQUE_VIOLATION:   ErrUniqueViolation,
	pb.ErrorCode_LIMIT_EXCEEDED:     ErrLimitExceeded,
	pb.ErrorCode_INVALID_ARGUMENT:   ErrInvalidArgument,
	pb.ErrorCode_OVERLOADED:         ErrOverloaded,
	pb.ErrorCode_DEADLINE_EXCEEDED:  ErrDeadlineExceeded,
	pb.ErrorCode_UNAVAILABLE:        ErrUnavailable,
	pb.ErrorCode_STORAGE:            ErrStorage,
	pb.ErrorCode_CORRUPTION:         ErrCorruption,
	pb.ErrorCode_NOT_LEADER:         errNotLeader,
	pb.ErrorCode_SESSION_EXPIRED:    errSessionExpired,
	pb.ErrorCode_OUT_OF_RANGE:       ErrOutOfRange,
	pb.ErrorCode_CONFLICT:           ErrConflict,
	pb.ErrorCode_LOCKED:             errLocked,
	pb.ErrorCode_SNAPSHOT_EXPIRED:   ErrSnapshotExpired,
	pb.ErrorCode_NOT_RESOLVED:       errNotResolved,
	pb.ErrorCode_CURSOR_EXPIRED:     ErrCursorExpired,
}

func errorFromPB(e *pb.Error) *Error {
	kind, ok := errorKinds[e.GetCode()]
	if !ok {
		return unavailable("unknown error code %d: %s", e.GetCode(), e.GetMessage())
	}
	return &Error{
		kind:           kind,
		Message:        e.GetMessage(),
		CurrentVersion: e.CurrentVersion,
		Value:          e.GetValue(),
		RetryAfter:     time.Duration(e.GetRetryAfterMs()) * time.Millisecond,
	}
}
