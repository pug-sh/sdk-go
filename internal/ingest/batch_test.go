package ingest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/pug-sh/sdk-go/gen/common/v1"
	protocolv1 "github.com/pug-sh/sdk-go/gen/public/protocol/v1"
	eventsv1 "github.com/pug-sh/sdk-go/gen/sdk/events/v1"
	sdkprofilesv1 "github.com/pug-sh/sdk-go/gen/sdk/profiles/v1"
)

var errUnavailable = connect.NewError(connect.CodeUnavailable, errors.New("unavailable"))

func ev(id int) *eventsv1.Event {
	return eventsv1.Event_builder{EventId: proto.String(strconv.Itoa(id))}.Build()
}

func ids(events []*eventsv1.Event) string {
	out := make([]string, len(events))
	for i, e := range events {
		out[i] = e.GetEventId()
	}
	return strings.Join(out, ",")
}

// fail, when set, decides each call's outcome before the batch counts as delivered.
type fakeSink struct {
	mu    sync.Mutex
	calls int
	sent  []string
	fail  func(ctx context.Context, call int, events []*eventsv1.Event) error
}

func (s *fakeSink) Send(ctx context.Context, events []*eventsv1.Event) error {
	s.mu.Lock()
	s.calls++
	call, fail := s.calls, s.fail
	s.mu.Unlock()
	if fail != nil {
		if err := fail(ctx, call, events); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, ids(events))
	return nil
}

func (s *fakeSink) batches() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.sent)
}

func (s *fakeSink) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

type deadLetter struct {
	err error
	ids string
}

type deadLetters struct {
	mu  sync.Mutex
	got []deadLetter
}

func (d *deadLetters) record(err error, events []*eventsv1.Event) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.got = append(d.got, deadLetter{err, ids(events)})
}

func (d *deadLetters) all() []deadLetter {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.got)
}

var smallBatch = BatchConfig{MaxSize: 3, MaxWait: 10 * time.Second, MaxQueueSize: 5}

func newTestBatcher(s Sink[*eventsv1.Event], cfg BatchConfig) (*Batcher[*eventsv1.Event], *deadLetters, *logs) {
	l, log := newLogs()
	dl := &deadLetters{}
	return NewBatcher(s, cfg, dl.record, log, 10*time.Second, EventItems, testGate(log)), dl, l
}

func wantBatches(t *testing.T, s *fakeSink, want ...string) {
	t.Helper()
	if got := s.batches(); !slices.Equal(got, want) {
		t.Errorf("sent %q, want %q", got, want)
	}
}

func TestBatchNamesItsItemsInLogs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		perm := connect.NewError(connect.CodeInvalidArgument, errors.New("bad"))
		s := sinkFunc[*sdkprofilesv1.IdentifyRequest](func(context.Context, []*sdkprofilesv1.IdentifyRequest) error { return perm })
		l, log := newLogs()
		b := NewBatcher[*sdkprofilesv1.IdentifyRequest](s, smallBatch, nil, log, 10*time.Second, IdentifyItems, testGate(log))
		b.Enqueue(sdkprofilesv1.IdentifyRequest_builder{ExternalId: proto.String("user_1")}.Build())
		_ = b.Flush(t.Context())
		if got := l.find(t, slog.LevelError, "permanent send failure; identifies dropped").attrs["identifies"]; got != int64(1) {
			t.Errorf("identifies = %v", got)
		}
		_ = b.Close(t.Context())
	})
}

func TestBatchConfigResolveWarnsOnce(t *testing.T) {
	l, log := newLogs()
	cfg := BatchConfig{MaxSize: 5000, MaxWait: -time.Second}.Resolve(log)
	if want := (BatchConfig{MaxSize: 1000, MaxWait: 5 * time.Second, MaxQueueSize: 10_000}); cfg != want {
		t.Fatalf("Resolve = %+v, want %+v", cfg, want)
	}
	n := len(l.warns())
	b := NewBatcher[*eventsv1.Event](&fakeSink{}, cfg, nil, log, time.Second, EventItems, testGate(log))
	defer func() { _ = b.Close(t.Context()) }()
	if len(l.warns()) != n {
		t.Errorf("NewBatcher warned again about a resolved config: %v", l.records)
	}
}

func TestBatchFlushesAtMaxSize(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &fakeSink{}
		b, _, _ := newTestBatcher(s, smallBatch)
		defer b.Close(t.Context())
		b.Enqueue(ev(1))
		b.Enqueue(ev(2))
		synctest.Wait()
		wantBatches(t, s)
		b.Enqueue(ev(3))
		synctest.Wait()
		wantBatches(t, s, "1,2,3")
	})
}

func TestBatchFlushSendsTheBuffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &fakeSink{}
		b, _, _ := newTestBatcher(s, smallBatch)
		defer b.Close(t.Context())
		b.Enqueue(ev(1))
		if err := b.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
		wantBatches(t, s, "1")
	})
}

func TestBatchDeadLettersPermanentErrors(t *testing.T) {
	for _, perm := range []error{errors.New("boom"), connect.NewError(connect.CodeInvalidArgument, errors.New("bad"))} {
		synctest.Test(t, func(t *testing.T) {
			s := &fakeSink{fail: func(context.Context, int, []*eventsv1.Event) error { return perm }}
			b, dl, l := newTestBatcher(s, smallBatch)
			defer b.Close(t.Context())
			b.Enqueue(ev(1))
			_ = b.Flush(t.Context())
			if got := dl.all(); len(got) != 1 || got[0].ids != "1" || !errors.Is(got[0].err, perm) {
				t.Errorf("dead letters = %v", got)
			}
			l.find(t, slog.LevelError, "permanent send failure")
			_ = b.Flush(t.Context())
			if n := s.callCount(); n != 1 {
				t.Errorf("sent %d times, want no retry", n)
			}
		})
	}
}

func TestBatchRetriesTransientErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &fakeSink{fail: func(_ context.Context, call int, _ []*eventsv1.Event) error {
			if call == 1 {
				return errUnavailable
			}
			return nil
		}}
		b, dl, l := newTestBatcher(s, BatchConfig{MaxSize: 99, MaxWait: 10 * time.Second})
		defer b.Close(t.Context())
		b.Enqueue(ev(1))
		_ = b.Flush(t.Context())
		wantBatches(t, s)
		if got := dl.all(); len(got) != 0 {
			t.Errorf("dead letters = %v", got)
		}
		l.find(t, slog.LevelWarn, "transient send failure")
		_ = b.Flush(t.Context())
		wantBatches(t, s, "1")
	})
}

// A send that delivered part of a chunk before failing must not resend that part.
func TestBatchRetriesOnlyTheUnsentRemainder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &fakeSink{fail: func(_ context.Context, call int, _ []*eventsv1.Event) error {
			if call == 1 {
				return &PartialSendError{Sent: 2, Err: errUnavailable}
			}
			return nil
		}}
		b, dl, _ := newTestBatcher(s, BatchConfig{MaxSize: 99, MaxWait: 10 * time.Second})
		defer b.Close(t.Context())
		for i := 1; i <= 3; i++ {
			b.Enqueue(ev(i))
		}
		_ = b.Flush(t.Context())
		_ = b.Flush(t.Context())
		wantBatches(t, s, "3")
		if got := dl.all(); len(got) != 0 {
			t.Errorf("dead letters = %v", got)
		}
	})
}

func TestBatchDeadLettersOnlyTheUndeliveredRemainder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		perm := connect.NewError(connect.CodeInvalidArgument, errors.New("bad"))
		s := &fakeSink{fail: func(context.Context, int, []*eventsv1.Event) error {
			return &PartialSendError{Sent: 1, Err: perm}
		}}
		b, dl, _ := newTestBatcher(s, BatchConfig{MaxSize: 99, MaxWait: 10 * time.Second})
		defer b.Close(t.Context())
		for i := 1; i <= 3; i++ {
			b.Enqueue(ev(i))
		}
		_ = b.Flush(t.Context())
		if got := dl.all(); len(got) != 1 || got[0].ids != "2,3" || !errors.Is(got[0].err, perm) {
			t.Errorf("dead letters = %v, want 2,3 with the permanent error", got)
		}
	})
}

// The server kept the rest of a chunk it refused items of, so nothing is retried, and the next
// chunk still goes out.
func TestBatchDeadLettersOnlyTheRefusedItems(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		perm := connect.NewError(connect.CodeInvalidArgument, errors.New("refused"))
		s := &fakeSink{fail: func(_ context.Context, call int, _ []*eventsv1.Event) error {
			switch call {
			case 1:
				return errUnavailable
			case 2:
				return &RefusedError{Indexes: []int{1, -1, 2}, Err: perm}
			}
			return nil
		}}
		b, dl, l := newTestBatcher(s, BatchConfig{MaxSize: 2, MaxWait: 10 * time.Second})
		defer b.Close(t.Context())
		// The transient failure's backoff holds off size triggers, so one flush sends all four
		// as two chunks.
		b.Enqueue(ev(1))
		_ = b.Flush(t.Context())
		for i := 2; i <= 4; i++ {
			b.Enqueue(ev(i))
		}
		_ = b.Flush(t.Context())
		_ = b.Flush(t.Context())
		if got := dl.all(); len(got) != 1 || got[0].ids != "2" || !errors.Is(got[0].err, perm) {
			t.Errorf("dead letters = %v, want 2 with the refusal's error", got)
		}
		wantBatches(t, s, "3,4")
		if n := s.callCount(); n != 3 {
			t.Errorf("sent %d times, want 3 and no retry of the refused chunk", n)
		}
		if got := l.find(t, slog.LevelError, "server refused events; dropped").attrs["events"]; got != int64(1) {
			t.Errorf("events = %v", got)
		}
	})
}

func TestBatchDropsOldestOnOverflow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &fakeSink{}
		b, dl, l := newTestBatcher(s, BatchConfig{MaxSize: 99, MaxWait: 10 * time.Second, MaxQueueSize: 2})
		defer b.Close(t.Context())
		b.Enqueue(ev(1))
		b.Enqueue(ev(2))
		b.Enqueue(ev(3))
		if got := dl.all(); len(got) != 1 || got[0].ids != "1" || !errors.Is(got[0].err, ErrQueueOverflow) {
			t.Errorf("dead letters = %v", got)
		}
		l.find(t, slog.LevelWarn, "queue full")
		_ = b.Flush(t.Context())
		wantBatches(t, s, "2,3")
	})
}

func TestBatchCloseDrainsAndRejectsLaterEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &fakeSink{}
		b, dl, _ := newTestBatcher(s, smallBatch)
		b.Enqueue(ev(1))
		if err := b.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		wantBatches(t, s, "1")
		b.Enqueue(ev(2))
		if got := dl.all(); len(got) != 1 || got[0].ids != "2" || !errors.Is(got[0].err, ErrClosed) {
			t.Errorf("dead letters = %v", got)
		}
	})
}

func TestBatchFlushesOnMaxWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &fakeSink{}
		b, _, _ := newTestBatcher(s, BatchConfig{MaxSize: 99, MaxWait: 50 * time.Millisecond})
		defer b.Close(t.Context())
		b.Enqueue(ev(1))
		time.Sleep(30 * time.Millisecond)
		b.Enqueue(ev(2))
		synctest.Wait()
		wantBatches(t, s)
		// The wait runs from the first buffered event; later ones don't push it back.
		time.Sleep(20 * time.Millisecond)
		synctest.Wait()
		wantBatches(t, s, "1,2")
	})
}

func TestBatchSplitsIntoMaxSizeChunks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &fakeSink{fail: func(_ context.Context, call int, _ []*eventsv1.Event) error {
			if call == 1 {
				return errUnavailable
			}
			return nil
		}}
		b, _, _ := newTestBatcher(s, BatchConfig{MaxSize: 2, MaxWait: 10 * time.Second})
		defer b.Close(t.Context())
		b.Enqueue(ev(1))
		b.Enqueue(ev(2))
		synctest.Wait()
		b.Enqueue(ev(3))
		_ = b.Flush(t.Context())
		wantBatches(t, s, "1,2", "3")
	})
}

func TestBatchSplitsByBytes(t *testing.T) {
	big := func(id int) *eventsv1.Event {
		value := strings.Repeat("x", maxStringBytes)
		props := make(map[string]*commonv1.PropertyValue, 1500)
		for i := range 1500 {
			props[fmt.Sprintf("p%04d", i)] = stringValue(Logger{}, value)
		}
		e := ev(id)
		e.SetCustomProperties(props)
		return e
	}
	b := &Batcher[*eventsv1.Event]{maxSize: 100}
	chunks := b.split([]*eventsv1.Event{big(1), big(2), big(3), ev(4)})
	var got []string
	for _, c := range chunks {
		got = append(got, ids(c))
		size := 0
		for _, e := range c {
			size += proto.Size(e)
		}
		if size > maxBatchBytes {
			t.Errorf("chunk %s is %d bytes", ids(c), size)
		}
	}
	if want := []string{"1,2", "3,4"}; !slices.Equal(got, want) {
		t.Errorf("chunks = %q, want %q", got, want)
	}
}

func TestBatchInvalidConfigFallsBackWithWarning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &fakeSink{}
		b, _, l := newTestBatcher(s, BatchConfig{MaxSize: -1, MaxWait: -time.Second, MaxQueueSize: -5})
		defer b.Close(t.Context())
		if b.maxSize != defaultMaxSize || b.maxWait != defaultMaxWait || b.maxQueue != defaultMaxQueueSize {
			t.Errorf("settings = %d %v %d", b.maxSize, b.maxWait, b.maxQueue)
		}
		if n := len(l.warns()); n != 3 {
			t.Errorf("got %d warnings, want 3: %v", n, l.records)
		}
		b.Enqueue(ev(1))
		synctest.Wait()
		wantBatches(t, s)
		_ = b.Flush(t.Context())
		wantBatches(t, s, "1")
	})
}

func TestBatchClampsMaxSize(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, _, l := newTestBatcher(&fakeSink{}, BatchConfig{MaxSize: 5000})
		defer b.Close(t.Context())
		if b.maxSize != maxBatchEvents {
			t.Errorf("maxSize = %d", b.maxSize)
		}
		l.find(t, slog.LevelWarn, "clamping")
	})
}

func TestBatchCloseDeadLettersTransientFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &fakeSink{fail: func(context.Context, int, []*eventsv1.Event) error { return errUnavailable }}
		b, dl, l := newTestBatcher(s, BatchConfig{MaxSize: 99, MaxWait: 10 * time.Second})
		b.Enqueue(ev(1))
		if err := b.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		if got := dl.all(); len(got) != 1 || got[0].ids != "1" || !errors.Is(got[0].err, errUnavailable) {
			t.Errorf("dead letters = %v", got)
		}
		l.find(t, slog.LevelError, "client closed")
	})
}

func TestBatchPreservesOrderAcrossFailedChunks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var failing sync.Mutex
		failing.Lock()
		down := true
		failing.Unlock()
		s := &fakeSink{fail: func(context.Context, int, []*eventsv1.Event) error {
			failing.Lock()
			defer failing.Unlock()
			if down {
				return errUnavailable
			}
			return nil
		}}
		b, _, _ := newTestBatcher(s, BatchConfig{MaxSize: 2, MaxWait: 10 * time.Second})
		defer b.Close(t.Context())
		b.Enqueue(ev(1))
		b.Enqueue(ev(2))
		_ = b.Flush(t.Context())
		b.Enqueue(ev(3))
		_ = b.Flush(t.Context())
		failing.Lock()
		down = false
		failing.Unlock()
		_ = b.Flush(t.Context())
		wantBatches(t, s, "1,2", "3")
	})
}

// gatedSink holds every send until release says how it ends.
func gatedSink() (*fakeSink, chan error) {
	release := make(chan error)
	return &fakeSink{fail: func(ctx context.Context, _ int, _ []*eventsv1.Event) error {
		select {
		case err := <-release:
			return err
		case <-ctx.Done():
			return connect.NewError(connect.CodeCanceled, ctx.Err())
		}
	}}, release
}

func TestBatchStopsAtFirstTransientFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, release := gatedSink()
		b, dl, _ := newTestBatcher(s, BatchConfig{MaxSize: 2, MaxWait: 10 * time.Second})
		defer b.Close(t.Context())
		b.Enqueue(ev(1))
		b.Enqueue(ev(2))
		synctest.Wait()
		b.Enqueue(ev(3))
		b.Enqueue(ev(4))
		b.Enqueue(ev(5))
		release <- nil
		synctest.Wait()
		release <- errUnavailable
		synctest.Wait()
		if n := s.callCount(); n != 2 {
			t.Errorf("calls = %d; the chunk after a transient failure must not be tried", n)
		}
		go func() {
			release <- nil
			release <- nil
		}()
		_ = b.Flush(t.Context())
		wantBatches(t, s, "1,2", "3,4", "5")
		if got := dl.all(); len(got) != 0 {
			t.Errorf("dead letters = %v", got)
		}
	})
}

func TestBatchPermanentFailureMovesOnToTheNextChunk(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, release := gatedSink()
		b, dl, _ := newTestBatcher(s, BatchConfig{MaxSize: 2, MaxWait: 10 * time.Second})
		defer b.Close(t.Context())
		b.Enqueue(ev(1))
		b.Enqueue(ev(2))
		synctest.Wait()
		b.Enqueue(ev(3))
		b.Enqueue(ev(4))
		b.Enqueue(ev(5))
		bad := connect.NewError(connect.CodePermissionDenied, errors.New("denied"))
		release <- nil
		synctest.Wait()
		release <- bad
		synctest.Wait()
		release <- nil
		synctest.Wait()
		wantBatches(t, s, "1,2", "5")
		if got := dl.all(); len(got) != 1 || got[0].ids != "3,4" || !errors.Is(got[0].err, bad) {
			t.Errorf("dead letters = %v", got)
		}
	})
}

func TestBatchBacksOffAfterTransientFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &fakeSink{fail: func(_ context.Context, call int, _ []*eventsv1.Event) error {
			if call == 1 {
				return errUnavailable
			}
			return nil
		}}
		b, _, _ := newTestBatcher(s, BatchConfig{MaxSize: 1, MaxWait: 5 * time.Second})
		defer b.Close(t.Context())
		b.Enqueue(ev(1))
		synctest.Wait()
		b.Enqueue(ev(2))
		b.Enqueue(ev(3))
		synctest.Wait()
		if n := s.callCount(); n != 1 {
			t.Fatalf("calls = %d; a size trigger during backoff must not retry at once", n)
		}
		time.Sleep(5 * time.Second)
		synctest.Wait()
		wantBatches(t, s, "1", "2", "3")
	})
}

func TestBatchRequeueRespectsMaxQueueSize(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, release := gatedSink()
		b, dl, _ := newTestBatcher(s, BatchConfig{MaxSize: 2, MaxWait: 10 * time.Second, MaxQueueSize: 3})
		defer b.Close(t.Context())
		b.Enqueue(ev(1))
		b.Enqueue(ev(2))
		synctest.Wait()
		b.Enqueue(ev(3))
		b.Enqueue(ev(4))
		b.Enqueue(ev(5))
		release <- errUnavailable
		synctest.Wait()
		if got := dl.all(); len(got) != 1 || got[0].ids != "1,2" || !errors.Is(got[0].err, ErrQueueOverflow) {
			t.Errorf("dead letters = %v", got)
		}
		go func() {
			release <- nil
			release <- nil
		}()
		_ = b.Flush(t.Context())
		wantBatches(t, s, "3,4", "5")
	})
}

func TestBatchCloseWithExpiredContextReportsTheRest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _ := gatedSink()
		b, dl, _ := newTestBatcher(s, BatchConfig{MaxSize: 2, MaxWait: 10 * time.Second})
		b.Enqueue(ev(1))
		b.Enqueue(ev(2))
		synctest.Wait()
		b.Enqueue(ev(3))
		b.Enqueue(ev(4))
		b.Enqueue(ev(5))
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := b.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("close = %v, want the deadline", err)
		}
		got := dl.all()
		if len(got) != 2 || got[0].ids != "1,2" || connect.CodeOf(got[0].err) != connect.CodeCanceled ||
			got[1].ids != "3,4,5" || !errors.Is(got[1].err, ErrClosed) {
			t.Errorf("dead letters = %v", got)
		}
	})
}

func TestBatchSendIsBoundedByTheTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _ := gatedSink()
		b, dl, _ := newTestBatcher(s, smallBatch)
		defer b.Close(t.Context())
		b.Enqueue(ev(1))
		start := time.Now()
		_ = b.Flush(t.Context())
		if elapsed := time.Since(start); elapsed != 10*time.Second {
			t.Errorf("flush took %v, want the 10s send timeout", elapsed)
		}
		if got := dl.all(); len(got) != 0 {
			t.Errorf("dead letters = %v; a timed-out send is retried", got)
		}
	})
}

func TestBatchFlushHonorsItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, release := gatedSink()
		b, _, _ := newTestBatcher(s, smallBatch)
		defer b.Close(t.Context())
		b.Enqueue(ev(1))
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := b.Flush(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("flush = %v", err)
		}
		release <- nil
		synctest.Wait()
		wantBatches(t, s, "1")
	})
}

func TestBatchFlushAndCloseAfterClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, _, _ := newTestBatcher(&fakeSink{}, smallBatch)
		if err := b.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := b.Flush(t.Context()); err != nil {
			t.Errorf("flush after close = %v", err)
		}
		if err := b.Close(t.Context()); err != nil {
			t.Errorf("second close = %v", err)
		}
	})
}

func TestBatchContainsPanickingOnError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l, log := newLogs()
		b := NewBatcher(&fakeSink{}, BatchConfig{MaxSize: 99, MaxQueueSize: 1}, func(error, []*eventsv1.Event) { panic("callback boom") }, log, time.Second, EventItems, testGate(log))
		defer b.Close(t.Context())
		b.Enqueue(ev(1))
		b.Enqueue(ev(2))
		l.find(t, slog.LevelError, "OnError panicked")
	})
}

func TestBatchRecoversFromAPanickingSink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &fakeSink{fail: func(context.Context, int, []*eventsv1.Event) error { panic("sink boom") }}
		b, dl, _ := newTestBatcher(s, smallBatch)
		defer b.Close(t.Context())
		b.Enqueue(ev(1))
		_ = b.Flush(t.Context())
		if got := dl.all(); len(got) != 1 || !strings.Contains(got[0].err.Error(), "sink boom") {
			t.Errorf("dead letters = %v", got)
		}
	})
}

// Every event must end up delivered or dead-lettered, exactly once, under concurrent
// enqueues, flushes, failures and a close. Run with -race.
func TestBatchAccountsForEveryEvent(t *testing.T) {
	s := &fakeSink{fail: func(context.Context, int, []*eventsv1.Event) error {
		time.Sleep(time.Duration(rand.IntN(200)) * time.Microsecond)
		switch n := rand.IntN(10); {
		case n < 2:
			return errUnavailable
		case n < 3:
			return connect.NewError(connect.CodeInvalidArgument, errors.New("bad"))
		}
		return nil
	}}
	l, log := newLogs()
	dl := &deadLetters{}
	b := NewBatcher(s, BatchConfig{MaxSize: 50, MaxWait: time.Millisecond, MaxQueueSize: 500}, dl.record, log, time.Second, EventItems, testGate(log))

	const producers, perProducer = 8, 500
	var wg sync.WaitGroup
	for p := range producers {
		wg.Go(func() {
			for i := range perProducer {
				b.Enqueue(ev(p*perProducer + i))
			}
		})
	}
	stop := make(chan struct{})
	flushed := make(chan struct{})
	go func() {
		defer close(flushed)
		for {
			select {
			case <-stop:
				return
			default:
				_ = b.Flush(context.Background())
			}
		}
	}()
	wg.Wait()
	close(stop)
	<-flushed
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}

	seen := map[string]int{}
	for _, batch := range s.batches() {
		for id := range strings.SplitSeq(batch, ",") {
			seen[id]++
		}
	}
	for _, d := range dl.all() {
		for id := range strings.SplitSeq(d.ids, ",") {
			seen[id]++
		}
	}
	for i := range producers * perProducer {
		if n := seen[strconv.Itoa(i)]; n != 1 {
			t.Fatalf("event %d accounted for %d times", i, n)
		}
	}
	if len(s.batches()) == 0 || len(dl.all()) == 0 || len(l.warns()) == 0 {
		t.Errorf("want deliveries, dead letters and retries; got %d, %d, %d", len(s.batches()), len(dl.all()), len(l.warns()))
	}
}

// Close's flush is the final attempt: a Flush queued behind it must not send again, or Close
// would wait out those sends past its ctx. Queued requests are served in order, so Close's is
// queued first; the repeats cover the sender racing Close to the Flush.
func TestBatchCloseDoesNotSendAfterItsFlush(t *testing.T) {
	for range 20 {
		synctest.Test(t, func(t *testing.T) {
			release := make(chan error)
			s := &fakeSink{fail: func(ctx context.Context, call int, _ []*eventsv1.Event) error {
				switch call {
				case 1:
					return <-release
				case 2:
					return errUnavailable
				}
				<-ctx.Done()
				return connect.NewError(connect.CodeCanceled, ctx.Err())
			}}
			b, dl, _ := newTestBatcher(s, BatchConfig{MaxSize: 1, MaxWait: 10 * time.Second})
			b.Enqueue(ev(1))
			synctest.Wait()
			b.Enqueue(ev(2))
			b.Enqueue(ev(3))
			b.Enqueue(ev(4))
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			closed := make(chan error, 1)
			go func() { closed <- b.Close(ctx) }()
			synctest.Wait()
			go func() { _ = b.Flush(context.Background()) }()
			synctest.Wait()
			start := time.Now()
			release <- nil
			<-closed
			if elapsed := time.Since(start); elapsed > time.Second {
				t.Fatalf("close took %v, past its 1s ctx", elapsed)
			}
			seen := map[string]int{}
			for _, batch := range s.batches() {
				seen[batch]++
			}
			for _, d := range dl.all() {
				for id := range strings.SplitSeq(d.ids, ",") {
					seen[id]++
				}
			}
			for id := range 4 {
				if n := seen[strconv.Itoa(id+1)]; n != 1 {
					t.Fatalf("event %d accounted for %d times", id+1, n)
				}
			}
		})
	}
}

func TestBatchLogsEveryDropWithoutOnError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &fakeSink{fail: func(context.Context, int, []*eventsv1.Event) error { return errUnavailable }}
		l, log := newLogs()
		b := NewBatcher[*eventsv1.Event](s, BatchConfig{MaxSize: 1, MaxWait: 10 * time.Second}, nil, log, time.Second, EventItems, testGate(log))
		b.Enqueue(ev(1))
		synctest.Wait()
		b.Enqueue(ev(2))
		b.Enqueue(ev(3))
		if err := b.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		if got := l.find(t, slog.LevelError, "events dropped after a transient send failure").attrs["events"]; got != int64(1) {
			t.Errorf("failed chunk logged with events=%v, want 1", got)
		}
		if got := l.find(t, slog.LevelError, "client closed with undelivered events").attrs["events"]; got != int64(2) {
			t.Errorf("leftovers logged with events=%v, want 2", got)
		}
		b.Enqueue(ev(4))
		l.find(t, slog.LevelWarn, "client closed; event dropped")
	})
}

// A timer an enqueue armed during the failing send must not become the retry timer: the wait
// runs MaxWait from the failure.
func TestBatchRetryWaitsMaxWaitFromTheFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan error)
		s := &fakeSink{fail: func(_ context.Context, call int, _ []*eventsv1.Event) error {
			if call == 1 {
				return <-release
			}
			return nil
		}}
		b, _, _ := newTestBatcher(s, BatchConfig{MaxSize: 99, MaxWait: 2 * time.Second})
		defer b.Close(t.Context())
		b.Enqueue(ev(1))
		time.Sleep(2 * time.Second)
		synctest.Wait()
		time.Sleep(50 * time.Millisecond)
		b.Enqueue(ev(2))
		time.Sleep(1850 * time.Millisecond)
		release <- errUnavailable
		synctest.Wait()
		time.Sleep(1900 * time.Millisecond)
		synctest.Wait()
		if n := s.callCount(); n != 1 {
			t.Fatalf("calls = %d, want the retry to wait the full 2s from the failure", n)
		}
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		wantBatches(t, s, "1,2")
	})
}

// newGatedBatcher is newTestBatcher whose gate asks f, and logs with the batcher. The gate is
// closed at cleanup, as the client closes it, so no call it left waiting outlives the test.
func newGatedBatcher(t *testing.T, s Sink[*eventsv1.Event], cfg BatchConfig, f *fakeCheck) (*Batcher[*eventsv1.Event], *deadLetters, *logs) {
	l, log := newLogs()
	dl := &deadLetters{}
	cfg = cfg.Resolve(log)
	g := NewGate(testGateConfig(f, log))
	t.Cleanup(func() { g.Close(context.WithoutCancel(t.Context())) })
	return NewBatcher(s, cfg, dl.record, log, 10*time.Second, EventItems, g.Queue(testEvents, EventItems, cfg.MaxQueueSize)), dl, l
}

var errSendUnimplemented = connect.NewError(connect.CodeUnimplemented, errors.New("404 Not Found"))

const (
	keptLine     = " They are kept (up to 10000) and sent once the server is upgraded. "
	failedCheck  = "pug: CheckCompatibility failed; will retry"
	heldEvents   = "pug: holding events: " + behindCopy + "." + keptLine + sdkLink
	eventsServed = "pug: the server now serves sdk.events.v1 minor 4; sending held events."
)

// gatedBatch's MaxWait outlasts every test, so only the gate's own schedule can retry a batch.
var gatedBatch = BatchConfig{MaxSize: 10, MaxWait: time.Hour}

func TestBatcherHoldsWhileTheServerIsBehind(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeCheck{respond: respondWith(servedAt(testEvents, 3))}
		s := &fakeSink{}
		b, dl, l := newGatedBatcher(t, s, gatedBatch, f)
		defer b.Close(t.Context())
		for i := range 3 {
			b.Enqueue(ev(i + 1))
		}
		if err := b.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
		if errs := l.errors(); len(errs) != 1 || errs[0].msg != heldEvents || s.callCount() != 0 {
			t.Fatalf("a held flush made %d sends and logged %v; want none and the hold once", s.callCount(), errs)
		}
		f.answer(respondWith(servedAt(testEvents, 4)))
		time.Sleep(6 * time.Minute)
		synctest.Wait()
		wantBatches(t, s, "1,2,3")
		if infos := l.infos(); len(infos) != 1 || infos[0].msg != eventsServed {
			t.Errorf("info logs = %v, want %q", infos, eventsServed)
		}
		if errs, dead := l.errors(), dl.all(); len(errs) != 1 || len(dead) != 0 {
			t.Errorf("logged %v and dead-lettered %v; want the hold once and nothing lost", errs, dead)
		}
	})
}

func TestBatcherHoldsWithoutTheCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeCheck{respond: respondErr(errNoCheck)}
		s := &fakeSink{}
		b, dl, l := newGatedBatcher(t, s, gatedBatch, f)
		defer b.Close(t.Context())
		b.Enqueue(ev(1))
		_ = b.Flush(t.Context())
		time.Sleep(30 * time.Minute)
		synctest.Wait()
		if n := s.callCount(); n != 0 {
			t.Fatalf("%d sends to a server without CheckCompatibility", n)
		}
		want := "pug: holding events: " + noCheckCopy + "." + keptLine + sdkLink
		if errs := l.errors(); len(errs) != 1 || errs[0].msg != want {
			t.Errorf("error logs = %v, want %q once", errs, want)
		}
		if n := f.calls(); n < 5 || n > 8 {
			t.Errorf("%d calls in 30 minutes, want 5 to 8", n)
		}
		if got := dl.all(); len(got) != 0 {
			t.Errorf("dead letters = %v", got)
		}
	})
}

func TestBatcherWaitsOutCheckFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		all := servesAll()
		f := &fakeCheck{respond: func(ctx context.Context, call int) (*protocolv1.CheckCompatibilityResponse, error) {
			if call <= 3 {
				return nil, errUnavailable
			}
			return all(ctx, call)
		}}
		s := &fakeSink{}
		b, dl, l := newGatedBatcher(t, s, gatedBatch, f)
		defer b.Close(t.Context())
		b.Enqueue(ev(1))
		_ = b.Flush(t.Context())
		for f.calls() < 4 {
			if n := s.callCount(); n != 0 {
				t.Fatalf("%d sends after %d failed checks", n, f.calls())
			}
			time.Sleep(time.Second)
			synctest.Wait()
		}
		wantBatches(t, s, "1")
		if got := dl.all(); len(got) != 0 {
			t.Errorf("dead letters = %v", got)
		}
		warns := l.warns()
		for _, w := range warns {
			if w.msg != failedCheck {
				t.Errorf("warning %q, want only %q", w.msg, failedCheck)
			}
		}
		if len(warns) != 3 {
			t.Errorf("%d warnings for three failed checks", len(warns))
		}
	})
}

func TestHeldQueueOverflowsAsBefore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeCheck{respond: respondWith(servedAt(testEvents, 3))}
		b, dl, l := newGatedBatcher(t, &fakeSink{}, BatchConfig{MaxSize: 10, MaxWait: time.Hour, MaxQueueSize: 3}, f)
		defer b.Close(t.Context())
		for i := range 3 {
			b.Enqueue(ev(i + 1))
		}
		_ = b.Flush(t.Context())
		b.Enqueue(ev(4))
		b.Enqueue(ev(5))
		got := dl.all()
		if len(got) != 2 || got[0].ids != "1" || got[1].ids != "2" || !errors.Is(got[0].err, ErrQueueOverflow) || !errors.Is(got[1].err, ErrQueueOverflow) {
			t.Errorf("dead letters = %v, want 1 then 2 with ErrQueueOverflow", got)
		}
		if errs := l.errors(); len(errs) != 1 || !strings.Contains(errs[0].msg, "(up to 3)") {
			t.Errorf("hold lines = %v, want one with the cap of 3", errs)
		}
	})
}

func TestCloseWhileHeldReportsHeldItems(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeCheck{respond: respondWith(servedAt(testEvents, 3))}
		s := &fakeSink{}
		b, dl, l := newGatedBatcher(t, s, gatedBatch, f)
		for i := range 3 {
			b.Enqueue(ev(i + 1))
		}
		_ = b.Flush(t.Context())
		if err := b.Close(t.Context()); err != nil {
			t.Fatalf("Close = %v", err)
		}
		if got := l.find(t, slog.LevelError, "client closed; events dropped without a send").attrs["events"]; got != int64(3) {
			t.Errorf("events = %v, want 3", got)
		}
		var reported []string
		for _, d := range dl.all() {
			if _, ok := errors.AsType[*Hold](d.err); !ok {
				t.Errorf("%s reported with %v, want the hold", d.ids, d.err)
			}
			reported = append(reported, d.ids)
		}
		if got := strings.Join(reported, ","); got != "1,2,3" || s.callCount() != 0 {
			t.Errorf("reported %q after %d sends, want 1,2,3 and no send", got, s.callCount())
		}
	})
}

func TestCloseAsksOnceWithNoAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeCheck{respond: respondBlocked}
		s := &fakeSink{}
		b, dl, _ := newGatedBatcher(t, s, gatedBatch, f)
		b.Enqueue(ev(1))
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		if err := b.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Close = %v, want its ctx's error", err)
		}
		if d := time.Since(start); d > time.Second {
			t.Errorf("Close took %v, past its 1s deadline", d)
		}
		if n := f.calls(); n != 1 {
			t.Errorf("%d calls, want 1", n)
		}
		if got := dl.all(); len(got) != 1 || got[0].ids != "1" || s.callCount() != 0 {
			t.Errorf("dead letters = %v after %d sends, want the event reported unsent", got, s.callCount())
		}
	})
}

func TestCloseDuringFailureBackoffAsksOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		all := servesAll()
		f := &fakeCheck{respond: func(ctx context.Context, call int) (*protocolv1.CheckCompatibilityResponse, error) {
			if call == 1 {
				return nil, errUnavailable
			}
			return all(ctx, call)
		}}
		s := &fakeSink{}
		b, dl, _ := newGatedBatcher(t, s, gatedBatch, f)
		b.Enqueue(ev(1))
		_ = b.Flush(t.Context())
		start := time.Now()
		if err := b.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		if d := time.Since(start); d != 0 || f.calls() != 2 {
			t.Errorf("Close took %v and made %d calls in all; want one more call and no wait", d, f.calls())
		}
		wantBatches(t, s, "1")
		if got := dl.all(); len(got) != 0 {
			t.Errorf("dead letters = %v", got)
		}
	})
}

// unimplementedOnce answers the first send Unimplemented, after moving the check's answer to
// then, and delivers every later one.
func unimplementedOnce(f *fakeCheck, then response, err error) *fakeSink {
	return &fakeSink{fail: func(_ context.Context, call int, _ []*eventsv1.Event) error {
		if call == 1 {
			f.answer(then)
			return err
		}
		return nil
	}}
}

func TestUnimplementedSendRechecks(t *testing.T) {
	t.Run("a hold keeps the batch", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := &fakeCheck{respond: servesAll()}
			s := unimplementedOnce(f, respondWith(servedAt(testEvents, 3)), errSendUnimplemented)
			b, dl, l := newGatedBatcher(t, s, gatedBatch, f)
			defer b.Close(t.Context())
			b.Enqueue(ev(1))
			_ = b.Flush(t.Context())
			if got := dl.all(); len(got) != 0 || f.calls() != 2 || len(l.errors()) != 1 {
				t.Fatalf("dead letters %v after %d calls, error logs %v; want the batch kept on a fresh hold", got, f.calls(), l.errors())
			}
			f.answer(servesAll())
			time.Sleep(6 * time.Minute)
			synctest.Wait()
			wantBatches(t, s, "1")
		})
	})
	t.Run("a hold keeps the chunks behind it, in order", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := &fakeCheck{respond: respondWith(servedAt(testEvents, 3))}
			s := unimplementedOnce(f, respondWith(servedAt(testEvents, 3)), errSendUnimplemented)
			b, dl, _ := newGatedBatcher(t, s, BatchConfig{MaxSize: 2, MaxWait: time.Hour}, f)
			defer b.Close(t.Context())
			b.Enqueue(ev(1))
			// Held, so the next two queue behind it without a size trigger: one batch of two
			// chunks, 1,2 and 3.
			_ = b.Flush(t.Context())
			b.Enqueue(ev(2))
			b.Enqueue(ev(3))
			f.answer(respondWith(servedAt(testEvents, 4)))
			time.Sleep(6 * time.Minute)
			synctest.Wait()
			if n, got := s.callCount(), dl.all(); n != 1 || len(got) != 0 {
				t.Fatalf("%d sends and dead letters %v; want 1,2 answered Unimplemented and everything kept", n, got)
			}
			f.answer(respondWith(servedAt(testEvents, 4)))
			time.Sleep(6 * time.Minute)
			synctest.Wait()
			wantBatches(t, s, "1,2", "3")
		})
	})
	t.Run("close with a fresh hold reports the chunk with the hold", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := &fakeCheck{respond: servesAll()}
			s := unimplementedOnce(f, respondWith(servedAt(testEvents, 3)), errSendUnimplemented)
			b, dl, _ := newGatedBatcher(t, s, gatedBatch, f)
			b.Enqueue(ev(1))
			if err := b.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			got := dl.all()
			if len(got) != 1 || got[0].ids != "1" {
				t.Fatalf("dead letters = %v, want the event", got)
			}
			if _, ok := errors.AsType[*Hold](got[0].err); !ok {
				t.Errorf("reported with %v, want the hold", got[0].err)
			}
		})
	})
	t.Run("close reports the chunks behind a held one", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := &fakeCheck{respond: respondErr(errUnavailable)}
			s := unimplementedOnce(f, respondWith(servedAt(testEvents, 3)), errSendUnimplemented)
			b, dl, _ := newGatedBatcher(t, s, BatchConfig{MaxSize: 1, MaxWait: time.Hour}, f)
			// A failed check turns backoff on, so the next two queue without a size trigger.
			b.Enqueue(ev(1))
			_ = b.Flush(t.Context())
			b.Enqueue(ev(2))
			b.Enqueue(ev(3))
			f.answer(servesAll())
			if err := b.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			got := dl.all()
			if len(got) != 2 || got[0].ids != "1" || got[1].ids != "2,3" || !errors.Is(got[1].err, ErrClosed) || s.callCount() != 1 {
				t.Fatalf("dead letters = %v after %d sends; want 1 with the hold, then 2,3 closed", got, s.callCount())
			}
			if _, ok := errors.AsType[*Hold](got[0].err); !ok {
				t.Errorf("1 reported with %v, want the hold", got[0].err)
			}
		})
	})
	t.Run("served drops it as today", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := &fakeCheck{respond: servesAll()}
			s := unimplementedOnce(f, servesAll(), errSendUnimplemented)
			b, dl, l := newGatedBatcher(t, s, gatedBatch, f)
			defer b.Close(t.Context())
			b.Enqueue(ev(1))
			_ = b.Flush(t.Context())
			if got := dl.all(); len(got) != 1 || got[0].ids != "1" || !errors.Is(got[0].err, errSendUnimplemented) || f.calls() != 2 {
				t.Fatalf("dead letters = %v after %d calls; want the batch dropped with its error after one re-ask", got, f.calls())
			}
			l.find(t, slog.LevelError, "permanent send failure")
		})
	})
	t.Run("a batch answered unimplemented whose re-ask fails is kept", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := &fakeCheck{respond: servesAll()}
			s := unimplementedOnce(f, respondErr(errUnavailable), errSendUnimplemented)
			b, dl, _ := newGatedBatcher(t, s, gatedBatch, f)
			defer b.Close(t.Context())
			b.Enqueue(ev(1))
			_ = b.Flush(t.Context())
			time.Sleep(4*time.Second - time.Millisecond)
			synctest.Wait()
			if n, got := s.callCount(), dl.all(); n != 1 || len(got) != 0 {
				t.Fatalf("%d sends and dead letters %v inside the backoff; want the batch kept and waiting", n, got)
			}
			time.Sleep(2*time.Second + time.Millisecond)
			synctest.Wait()
			wantBatches(t, s, "1")
			if n, got := s.callCount(), dl.all(); n != 2 || len(got) != 0 {
				t.Errorf("%d sends and dead letters %v; want one retry that delivers", n, got)
			}
		})
	})
	t.Run("close during the re-ask reports the batch", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := &fakeCheck{respond: servesAll()}
			s := unimplementedOnce(f, respondBlocked, errSendUnimplemented)
			b, dl, _ := newGatedBatcher(t, s, gatedBatch, f)
			b.Enqueue(ev(1))
			go func() { _ = b.Flush(t.Context()) }()
			synctest.Wait()
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			_ = b.Close(ctx)
			if got := dl.all(); len(got) != 1 || got[0].ids != "1" || !errors.Is(got[0].err, errSendUnimplemented) {
				t.Errorf("dead letters = %v, want the batch with its Unimplemented error", got)
			}
		})
	})
}

func TestPartialIdentifyUnimplementedRechecks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeCheck{respond: servesAll()}
		var (
			mu         sync.Mutex
			calls      int
			sent, dead []string
		)
		s := sinkFunc[*sdkprofilesv1.IdentifyRequest](func(_ context.Context, items []*sdkprofilesv1.IdentifyRequest) error {
			mu.Lock()
			defer mu.Unlock()
			if calls++; calls == 1 {
				f.answer(respondWith(servedAt(testProfiles, 1)))
				return &PartialSendError{Sent: 2, Err: errSendUnimplemented}
			}
			for _, it := range items {
				sent = append(sent, it.GetExternalId())
			}
			return nil
		})
		onError := func(_ error, items []*sdkprofilesv1.IdentifyRequest) {
			mu.Lock()
			defer mu.Unlock()
			for _, it := range items {
				dead = append(dead, it.GetExternalId())
			}
		}
		_, log := newLogs()
		g := NewGate(testGateConfig(f, log))
		defer g.Close(context.WithoutCancel(t.Context()))
		b := NewBatcher[*sdkprofilesv1.IdentifyRequest](s, gatedBatch.Resolve(log), onError, log, 10*time.Second, IdentifyItems, g.Queue(testProfiles, IdentifyItems, defaultMaxQueueSize))
		defer b.Close(t.Context())
		for i := range 4 {
			b.Enqueue(sdkprofilesv1.IdentifyRequest_builder{ExternalId: proto.String("user_" + strconv.Itoa(i+1))}.Build())
		}
		_ = b.Flush(t.Context())
		f.answer(servesAll())
		time.Sleep(6 * time.Minute)
		synctest.Wait()
		mu.Lock()
		defer mu.Unlock()
		if want := []string{"user_3", "user_4"}; calls != 2 || !slices.Equal(sent, want) || len(dead) != 0 {
			t.Errorf("after %d sends, sent %q and dropped %q; want only %q sent again", calls, sent, dead, want)
		}
	})
}

// A refusal whose retry is already due tries again at once, rather than waiting for the next
// enqueue to arm the timer.
func TestRequeueWithNoDelayRetriesAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &fakeSink{}
		b, _, _ := newTestBatcher(s, gatedBatch)
		defer b.Close(t.Context())
		b.requeue([]*eventsv1.Event{ev(1)}, 0)
		synctest.Wait()
		wantBatches(t, s, "1")
	})
}
