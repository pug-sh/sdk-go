package pug

import (
	"context"
	"errors"

	"connectrpc.com/connect"

	"github.com/pug-sh/sdk-go/internal/ingest"
)

var (
	// ErrClosed is reported to OnError for events and identifies that arrived after Close or
	// were still undelivered when it finished.
	ErrClosed = ingest.ErrClosed
	// ErrQueueOverflow is reported to OnError for the oldest events or identifies, dropped to
	// make room when their queue is full.
	ErrQueueOverflow = ingest.ErrQueueOverflow
	// ErrIncompatible matches the error a read returns, and the one OnError gets for events and
	// identifies still held at Close, when the server can't serve a package this release calls
	// at the version it needs. It comes as an [*Error] with code Unimplemented, whose message
	// says why and links to the package's or the SDK's entry on https://compat.pugs.dev.
	ErrIncompatible = ingest.ErrIncompatible
)

// Error is the error returned by the read methods and handed to [OnError] when a send fails or
// the server refuses events or identifies. Ingestion never returns errors. Under [errors.Is] it
// matches the sentinel for its Code, such as [ErrNotFound].
type Error struct {
	// Code is the Connect status code, or zero when the failure did not come from the RPC
	// layer.
	Code connect.Code
	// Message describes the failure, without the code.
	Message string
	// Err is the underlying error.
	Err error
}

func (e *Error) Error() string {
	msg := "pug: "
	if e.Code != 0 {
		msg += e.Code.String()
		if e.Message == "" {
			return msg
		}
		msg += ": "
	}
	return msg + e.Message
}

func (e *Error) Unwrap() error { return e.Err }

// Is reports whether target is the sentinel for e's Code, such as [ErrNotFound]. An Error
// without a Code matches none.
func (e *Error) Is(target error) bool {
	c, ok := target.(codeError)
	return ok && connect.Code(c) == e.Code
}

// The sentinels are values rather than *Error, so they can't be modified, and go vet catches a
// slip like errors.As(err, &ErrNotFound).
type codeError connect.Code

func (c codeError) Error() string { return "pug: " + connect.Code(c).String() }

// Sentinels for the Connect status codes, so errors.Is(err, ErrNotFound) checks an [*Error]'s
// Code.
var (
	ErrCanceled           error = codeError(connect.CodeCanceled)
	ErrUnknown            error = codeError(connect.CodeUnknown)
	ErrInvalidArgument    error = codeError(connect.CodeInvalidArgument)
	ErrDeadlineExceeded   error = codeError(connect.CodeDeadlineExceeded)
	ErrNotFound           error = codeError(connect.CodeNotFound)
	ErrAlreadyExists      error = codeError(connect.CodeAlreadyExists)
	ErrPermissionDenied   error = codeError(connect.CodePermissionDenied)
	ErrResourceExhausted  error = codeError(connect.CodeResourceExhausted)
	ErrFailedPrecondition error = codeError(connect.CodeFailedPrecondition)
	ErrAborted            error = codeError(connect.CodeAborted)
	ErrOutOfRange         error = codeError(connect.CodeOutOfRange)
	ErrUnimplemented      error = codeError(connect.CodeUnimplemented)
	ErrInternal           error = codeError(connect.CodeInternal)
	ErrUnavailable        error = codeError(connect.CodeUnavailable)
	ErrDataLoss           error = codeError(connect.CodeDataLoss)
	ErrUnauthenticated    error = codeError(connect.CodeUnauthenticated)
)

// sendError is how a dead letter's error reaches OnError: the queue's own sentinels as they
// are, and a failed send, a refusal or a hold as an *Error, like a read's.
func sendError(err error) error {
	if errors.Is(err, ErrClosed) || errors.Is(err, ErrQueueOverflow) {
		return err
	}
	return toError(err)
}

// toError is the *Error for a failure the client reports: an RPC's error with its code, a
// hold on an incompatible server as Unimplemented with the hold's message, and a context that
// ended while the compatibility check was awaited as DeadlineExceeded or Canceled.
func toError(err error) *Error {
	if perr, ok := err.(*Error); ok { //nolint:errorlint // only an unwrapped *Error passes through as is
		return perr
	}
	if h, ok := errors.AsType[*ingest.Hold](err); ok {
		return &Error{Code: connect.CodeUnimplemented, Message: h.Error(), Err: h}
	}
	if cerr, ok := errors.AsType[*connect.Error](err); ok {
		return &Error{Code: cerr.Code(), Message: cerr.Message(), Err: err}
	}
	var code connect.Code
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		code = connect.CodeDeadlineExceeded
	case errors.Is(err, context.Canceled):
		code = connect.CodeCanceled
	}
	return &Error{Code: code, Message: err.Error(), Err: err}
}
