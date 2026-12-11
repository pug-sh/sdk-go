package ingest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
)

const (
	defaultMaxSize      = 100
	defaultMaxWait      = 5 * time.Second
	defaultMaxQueueSize = 10_000

	// BatchCreateRequest.events and BatchIdentifyRequest.identifies are both capped at 1000
	// by their protos.
	maxBatchEvents = 1000
	// The server refuses request bodies over 8 MiB with ResourceExhausted, a transient code,
	// so an oversized batch would be retried forever. Half the cap leaves room for the
	// request envelope.
	maxBatchBytes = 4 << 20

	// MaxIdentifyBytes is the largest identify the server can deliver. One identify can't be
	// split across NATS messages and NATS refuses a message over its default 1 MiB, so a bigger
	// one fails every send, with a transient code on an older server and otherwise a permanent
	// one that dead-letters its whole chunk. Callers drop it before it is enqueued; the margin
	// under 1 MiB leaves room for the server's envelope and trace headers.
	MaxIdentifyBytes = 900 << 10
)

// PartialSendError is a Sink's report that a send delivered the chunk's first Sent items
// before failing with Err. The Batcher then retries or dead-letters only the rest.
type PartialSendError struct {
	Sent int
	Err  error
}

func (e *PartialSendError) Error() string { return e.Err.Error() }

func (e *PartialSendError) Unwrap() error { return e.Err }

// RefusedError is a Sink's report that the server took a send but refused the chunk's items at
// Indexes, which no retry can deliver. The Batcher dead-letters only those, with Err.
type RefusedError struct {
	Indexes []int
	Err     error
}

func (e *RefusedError) Error() string { return e.Err.Error() }

func (e *RefusedError) Unwrap() error { return e.Err }

var (
	// ErrClosed is reported to OnError for events that arrived after Close or were still
	// undelivered when it finished.
	ErrClosed = errors.New("pug: client is closed")
	// ErrQueueOverflow is reported to OnError for the oldest events, dropped to make room
	// when the buffer is full.
	ErrQueueOverflow = errors.New("pug: queue overflow: dropped oldest event")
)

// BatchConfig mirrors pug.BatchConfig. Zero fields take their defaults.
type BatchConfig struct {
	MaxSize      int
	MaxWait      time.Duration
	MaxQueueSize int
}

// Resolve gives zero and negative fields their defaults, warning about the negative ones, and
// clamps MaxSize to the 1000-item request cap. NewBatcher resolves its config itself, so an
// already resolved one logs nothing new.
func (c BatchConfig) Resolve(log Logger) BatchConfig {
	c.MaxSize = batchSetting(log, "MaxSize", c.MaxSize, defaultMaxSize)
	c.MaxWait = batchSetting(log, "MaxWait", c.MaxWait, defaultMaxWait)
	c.MaxQueueSize = batchSetting(log, "MaxQueueSize", c.MaxQueueSize, defaultMaxQueueSize)
	if c.MaxSize > maxBatchEvents {
		log.Warn("Batch.MaxSize exceeds the 1000-event request cap; clamping", "value", c.MaxSize)
		c.MaxSize = maxBatchEvents
	}
	return c
}

// Items names what a Batcher carries, in its log messages.
type Items struct{ One, Many string }

var (
	// EventItems names a Batcher of tracked events.
	EventItems = Items{One: "event", Many: "events"}
	// IdentifyItems names a Batcher of queued identifies.
	IdentifyItems = Items{One: "identify", Many: "identifies"}
)

// Sink delivers one batch of items.
type Sink[T proto.Message] interface {
	Send(ctx context.Context, items []T) error
}

// Batcher buffers items and sends them in batches. Sends run on a single goroutine, so
// batches never overlap and go out in order.
type Batcher[T proto.Message] struct {
	sink     Sink[T]
	onError  func(err error, items []T)
	log      Logger
	names    Items
	timeout  time.Duration
	maxSize  int
	maxWait  time.Duration
	maxQueue int
	// gate decides whether a batch may go now. A nil gate lets every batch go.
	gate *QueueGate

	sendCtx     context.Context //nolint:containedctx // lifetime of the background sender, canceled by an expired Close
	cancelSends context.CancelFunc
	kick        chan struct{}
	flushes     chan chan struct{}
	quit        chan struct{}
	stopped     chan struct{}
	closeDone   chan struct{}

	mu       sync.Mutex
	buf      []T
	closed   bool
	drained  bool
	backoff  bool
	timer    *time.Timer
	timerGen uint64
}

// NewBatcher starts a Batcher's background sender. onError, if set, receives every item that
// cannot be delivered; names words the log messages; gate holds the batches the server can't
// take yet.
func NewBatcher[T proto.Message](s Sink[T], cfg BatchConfig, onError func(err error, items []T), log Logger, timeout time.Duration, names Items, gate *QueueGate) *Batcher[T] {
	cfg = cfg.Resolve(log)
	b := &Batcher[T]{
		sink:      s,
		onError:   onError,
		log:       log,
		names:     names,
		timeout:   timeout,
		maxSize:   cfg.MaxSize,
		maxWait:   cfg.MaxWait,
		maxQueue:  cfg.MaxQueueSize,
		gate:      gate,
		kick:      make(chan struct{}, 1),
		flushes:   make(chan chan struct{}),
		quit:      make(chan struct{}),
		stopped:   make(chan struct{}),
		closeDone: make(chan struct{}),
	}
	b.sendCtx, b.cancelSends = context.WithCancel(context.Background()) //nolint:gosec // G118: Close calls cancelSends; gosec loses it through the generic receiver
	go b.run()
	return b
}

func batchSetting[T int | time.Duration](log Logger, name string, v, def T) T {
	if v < 0 {
		log.Warn("Batch."+name+" must not be negative; using the default", "value", v, "default", def)
	}
	if v <= 0 {
		return def
	}
	return v
}

func (b *Batcher[T]) run() {
	defer close(b.stopped)
	for {
		select {
		case <-b.quit:
			return
		case <-b.kick:
			// A kick during backoff is a stale size trigger; once closed, close's own flush
			// does the final send.
			b.mu.Lock()
			skip := b.backoff || b.closed
			b.mu.Unlock()
			if !skip {
				b.flushOnce()
			}
		case done := <-b.flushes:
			b.flushOnce()
			close(done)
		}
	}
}

func (b *Batcher[T]) Enqueue(item T) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		b.log.Warn("client closed; " + b.names.One + " dropped")
		b.deadLetter(ErrClosed, []T{item})
		return
	}
	var dropped []T
	if len(b.buf) >= b.maxQueue {
		dropped = b.dropOldestLocked(len(b.buf) - b.maxQueue + 1)
	}
	b.buf = append(b.buf, item)
	full := len(b.buf) >= b.maxSize && !b.backoff
	if !full {
		b.armLocked(b.maxWait)
	}
	b.mu.Unlock()
	if dropped != nil {
		b.log.Warn("queue full; dropping oldest " + b.names.One)
		b.deadLetter(ErrQueueOverflow, dropped)
	}
	if full {
		b.signal()
	}
}

func (b *Batcher[T]) Flush(ctx context.Context) error {
	done := make(chan struct{})
	select {
	case b.flushes <- done:
	case <-b.stopped:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *Batcher[T]) Close(ctx context.Context) error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		select {
		case <-b.closeDone:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	b.closed = true
	b.disarmLocked()
	b.mu.Unlock()

	err := b.Flush(ctx)
	// That was the final attempt. A Flush queued behind it must not send again, or close would
	// wait out those sends whatever its ctx says.
	b.mu.Lock()
	b.drained = true
	b.mu.Unlock()
	b.cancelSends()
	close(b.quit)
	<-b.stopped

	b.mu.Lock()
	undelivered := b.buf
	b.buf = nil
	b.mu.Unlock()
	if len(undelivered) > 0 {
		b.log.Error("client closed with undelivered "+b.names.Many+"; dropped", b.names.Many, len(undelivered))
		b.deadLetter(fmt.Errorf("%w with %d undelivered %s", ErrClosed, len(undelivered), b.names.Many), undelivered)
	}
	close(b.closeDone)
	return err
}

// flushOnce sends the buffer once the gate lets it go. A refusal re-queues the whole buffer
// for the gate's retry, or once closed dead-letters it, and a chunk answered Unimplemented goes
// back to the gate before anything is dropped. Sending stops at the first transient failure,
// since the rest would likely fail the same way. Open, the failed and unsent chunks are
// re-queued in order for a retry after MaxWait; closed, the failed chunk is dead-lettered and the
// rest left for close to report.
func (b *Batcher[T]) flushOnce() {
	b.mu.Lock()
	if b.drained {
		b.mu.Unlock()
		return
	}
	b.disarmLocked()
	batch := b.buf
	b.buf = nil
	closed := b.closed
	b.mu.Unlock()
	if len(batch) == 0 {
		return
	}
	if retry, refusal := b.ready(closed); refusal != nil {
		if closed {
			b.log.Error("client closed; "+b.names.Many+" dropped without a send", b.names.Many, len(batch), "err", refusal)
			b.deadLetter(refusal, batch)
		} else {
			b.requeue(batch, retry)
		}
		return
	}

	chunks := b.split(batch)
	for i, chunk := range chunks {
		err := b.sendChunk(chunk)
		if r, ok := errors.AsType[*RefusedError](err); ok {
			refused := refusedItems(r.Indexes, chunk)
			b.log.Error("server refused "+b.names.Many+"; dropped", b.names.Many, len(refused), "err", r.Err)
			b.deadLetter(r.Err, refused)
			continue
		}
		if p, ok := errors.AsType[*PartialSendError](err); ok && p.Sent > 0 && p.Sent < len(chunk) {
			// The delivered prefix is done; only the rest is retried or dead-lettered.
			chunk = chunk[p.Sent:]
			chunks[i] = chunk
		}
		if connect.CodeOf(err) == connect.CodeUnimplemented && b.keepUnimplemented(err, chunks[i:]) {
			return
		}
		switch {
		case err == nil:
			continue
		case isPermanent(err):
			b.log.Error("permanent send failure; "+b.names.Many+" dropped", b.names.Many, len(chunk), "err", err)
			b.deadLetter(err, chunk)
			continue
		}
		b.mu.Lock()
		closed := b.closed
		b.mu.Unlock()
		if closed {
			b.log.Error("client closed; "+b.names.Many+" dropped after a transient send failure", b.names.Many, len(chunk), "err", err)
			b.deadLetter(err, chunk)
			b.requeue(slices.Concat(chunks[i+1:]...), 0)
		} else {
			b.log.Warn("transient send failure; will retry", b.names.Many, len(chunk), "err", err)
			b.requeue(slices.Concat(chunks[i:]...), b.maxWait)
		}
		return
	}
	b.mu.Lock()
	b.backoff = false
	b.mu.Unlock()
}

// ready asks the gate whether a batch may go now: Ready while open, Final once closed, within
// one request timeout. After a refusal, retry is when the gate will ask again.
func (b *Batcher[T]) ready(closed bool) (retry time.Duration, refusal error) {
	if b.gate == nil {
		return 0, nil
	}
	ctx, cancel := context.WithTimeout(b.sendCtx, b.timeout)
	defer cancel()
	if closed {
		return 0, b.gate.Final(ctx)
	}
	return b.gate.Ready(ctx)
}

// keepUnimplemented asks the gate again, before anything is dropped, about a chunk the server
// answered Unimplemented; rest is that chunk and every chunk behind it. A fresh hold, or a re-ask
// that failed, keeps them, and it returns true: open, they go back at the front for the gate's
// retry; closed, the chunk is dead-lettered with the hold, or with its own error, and the rest
// left for close to report. It returns false when the server still serves the package: the
// Unimplemented stands, and the chunk is dropped as before.
func (b *Batcher[T]) keepUnimplemented(err error, rest [][]T) bool {
	if b.gate == nil {
		return false
	}
	ctx, cancel := context.WithTimeout(b.sendCtx, b.timeout)
	retry, refusal := b.gate.Recheck(ctx)
	cancel()
	if refusal == nil {
		return false
	}
	chunk := rest[0]
	b.mu.Lock()
	closed := b.closed
	b.mu.Unlock()
	if !closed {
		b.log.Warn("send answered Unimplemented; will retry", b.names.Many, len(chunk), "err", err)
		b.requeue(slices.Concat(rest...), retry)
		return true
	}
	if _, held := errors.AsType[*Hold](refusal); held {
		err = refusal
	}
	b.log.Error("client closed; "+b.names.Many+" dropped after a send answered Unimplemented", b.names.Many, len(chunk), "err", err)
	b.deadLetter(err, chunk)
	b.requeue(slices.Concat(rest[1:]...), 0)
	return true
}

// The indexes come from the server, so one outside the chunk refuses nothing rather than panic
// the sender.
func refusedItems[T any](indexes []int, chunk []T) []T {
	out := make([]T, 0, len(indexes))
	for _, i := range indexes {
		if i >= 0 && i < len(chunk) {
			out = append(out, chunk[i])
		}
	}
	return out
}

func (b *Batcher[T]) split(batch []T) [][]T {
	var chunks [][]T
	start, size := 0, 0
	for i, item := range batch {
		n := proto.Size(item)
		if i > start && (i-start >= b.maxSize || size+n > maxBatchBytes) {
			chunks = append(chunks, batch[start:i:i])
			start, size = i, 0
		}
		size += n
	}
	return append(chunks, batch[start:])
}

func (b *Batcher[T]) sendChunk(chunk []T) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("sending batch panicked: %v", r)
		}
	}()
	ctx, cancel := context.WithTimeout(b.sendCtx, b.timeout)
	defer cancel()
	return b.sink.Send(ctx, chunk)
}

// requeue puts items back at the front of the buffer. Open, backoff turns on and the timer
// re-arms to retry them after delay; closed, they wait for close to report them.
func (b *Batcher[T]) requeue(items []T, delay time.Duration) {
	b.mu.Lock()
	b.buf = append(items, b.buf...)
	var dropped []T
	if over := len(b.buf) - b.maxQueue; over > 0 {
		dropped = b.dropOldestLocked(over)
	}
	if !b.closed {
		// A timer an enqueue armed during the send would fire early; the wait runs from now.
		b.backoff = true
		b.disarmLocked()
		b.armLocked(delay)
	}
	b.mu.Unlock()
	if dropped != nil {
		b.log.Warn("queue full; dropping oldest "+b.names.Many, b.names.Many, len(dropped))
		b.deadLetter(ErrQueueOverflow, dropped)
	}
}

func (b *Batcher[T]) dropOldestLocked(n int) []T {
	dropped := slices.Clone(b.buf[:n])
	clear(b.buf[:n])
	b.buf = b.buf[n:]
	return dropped
}

func (b *Batcher[T]) armLocked(delay time.Duration) {
	if b.timer != nil || b.closed {
		return
	}
	b.timerGen++
	gen := b.timerGen
	b.timer = time.AfterFunc(delay, func() { b.timerFired(gen) })
}

func (b *Batcher[T]) disarmLocked() {
	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
		b.timerGen++
	}
}

func (b *Batcher[T]) timerFired(gen uint64) {
	b.mu.Lock()
	if gen != b.timerGen {
		b.mu.Unlock()
		return
	}
	b.timer = nil
	b.backoff = false
	b.mu.Unlock()
	b.signal()
}

func (b *Batcher[T]) signal() {
	select {
	case b.kick <- struct{}{}:
	default:
	}
}

// A panicking callback must not take down the sender, which would strand every later item.
func (b *Batcher[T]) deadLetter(err error, items []T) {
	if b.onError == nil {
		return
	}
	defer func() {
		if r := recover(); r != nil {
			b.log.Error("OnError panicked; "+b.names.Many+" may be lost", b.names.Many, len(items), "panic", r)
		}
	}()
	b.onError(err, items)
}

// Retrying cannot fix these client-error codes, nor an error that did not come from the RPC
// layer, which is a bug.
func isPermanent(err error) bool {
	cerr, ok := errors.AsType[*connect.Error](err)
	if !ok {
		return true
	}
	switch cerr.Code() {
	case connect.CodeInvalidArgument, connect.CodeNotFound, connect.CodeAlreadyExists,
		connect.CodePermissionDenied, connect.CodeFailedPrecondition, connect.CodeUnimplemented,
		connect.CodeUnauthenticated:
		return true
	default:
		return false
	}
}
