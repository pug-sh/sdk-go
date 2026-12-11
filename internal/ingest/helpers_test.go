package ingest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	protocolv1 "github.com/pug-sh/sdk-go/gen/public/protocol/v1"
)

const (
	testSession = "0190a5a6-0000-7000-8000-000000000001"
	testVersion = "0.0.0-test"
)

type record struct {
	level slog.Level
	msg   string
	attrs map[string]any
}

func (r record) String() string { return fmt.Sprintf("%s %q %v", r.level, r.msg, r.attrs) }

// logs captures what the SDK logs, standing in for sdk-node's console spies.
type logs struct {
	mu      sync.Mutex
	records []record
}

func (l *logs) Enabled(context.Context, slog.Level) bool { return true }
func (l *logs) WithAttrs([]slog.Attr) slog.Handler       { return l }
func (l *logs) WithGroup(string) slog.Handler            { return l }

func (l *logs) Handle(_ context.Context, r slog.Record) error {
	rec := record{level: r.Level, msg: r.Message, attrs: map[string]any{}}
	r.Attrs(func(a slog.Attr) bool {
		rec.attrs[a.Key] = a.Value.Any()
		return true
	})
	l.mu.Lock()
	defer l.mu.Unlock()
	l.records = append(l.records, rec)
	return nil
}

func (l *logs) at(level slog.Level) []record {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []record
	for _, r := range l.records {
		if r.level == level {
			out = append(out, r)
		}
	}
	return out
}

func (l *logs) warns() []record { return l.at(slog.LevelWarn) }

func (l *logs) find(t *testing.T, level slog.Level, substr string) record {
	t.Helper()
	for _, r := range l.at(level) {
		if strings.Contains(r.msg, substr) {
			return r
		}
	}
	t.Fatalf("no %s log containing %q; got %v", level, substr, l.records)
	return record{}
}

func newLogs() (*logs, Logger) {
	l := &logs{}
	return l, Logger{slog.New(l)}
}

// sinkFunc adapts a function to a Sink of any item type.
type sinkFunc[T proto.Message] func(ctx context.Context, items []T) error

func (f sinkFunc[T]) Send(ctx context.Context, items []T) error { return f(ctx, items) }

// The packages a test gate asks about, at the minors sdk-go 0.2.0 needs in the protocol copy's
// examples.
const (
	testEvents   = "sdk.events.v1"
	testProfiles = "sdk.profiles.v1"
)

var testMinors = map[string]int32{testEvents: 4, testProfiles: 2}

// response answers one CheckCompatibility call. call counts from 1.
type response func(ctx context.Context, call int) (*protocolv1.CheckCompatibilityResponse, error)

// fakeCheck stands in for the server's CheckCompatibility, recording each request, when it
// came and its context.
type fakeCheck struct {
	mu      sync.Mutex
	respond response
	reqs    []*protocolv1.CheckCompatibilityRequest
	at      []time.Time
	ctxs    []context.Context
}

func (f *fakeCheck) Check(ctx context.Context, req *protocolv1.CheckCompatibilityRequest) (*protocolv1.CheckCompatibilityResponse, error) {
	f.mu.Lock()
	f.reqs = append(f.reqs, req)
	f.at = append(f.at, time.Now())
	f.ctxs = append(f.ctxs, ctx)
	call, respond := len(f.reqs), f.respond
	f.mu.Unlock()
	return respond(ctx, call)
}

// answer changes how later calls are answered.
func (f *fakeCheck) answer(respond response) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.respond = respond
}

func (f *fakeCheck) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.reqs)
}

func (f *fakeCheck) times() []time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.at)
}

func (f *fakeCheck) contexts() []context.Context {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.ctxs)
}

func (f *fakeCheck) requests() []*protocolv1.CheckCompatibilityRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.reqs)
}

func pkgAt(name string, minor int32, status protocolv1.PackageStatus) *protocolv1.Package {
	return protocolv1.Package_builder{Name: proto.String(name), Minor: proto.Int32(minor), Status: status.Enum()}.Build()
}

func servedAt(name string, minor int32) *protocolv1.Package {
	return pkgAt(name, minor, protocolv1.PackageStatus_PACKAGE_STATUS_SERVED)
}

func respondWith(pkgs ...*protocolv1.Package) response {
	res := protocolv1.CheckCompatibilityResponse_builder{Packages: pkgs}.Build()
	return func(context.Context, int) (*protocolv1.CheckCompatibilityResponse, error) { return res, nil }
}

// servesAll serves every test package at the minor it needs.
func servesAll() response {
	return respondWith(servedAt(testEvents, 4), servedAt(testProfiles, 2))
}

func respondErr(err error) response {
	return func(context.Context, int) (*protocolv1.CheckCompatibilityResponse, error) { return nil, err }
}

// respondBlocked answers only once its call is canceled, as a hung server would.
func respondBlocked(ctx context.Context, _ int) (*protocolv1.CheckCompatibilityResponse, error) {
	<-ctx.Done()
	return nil, connect.NewError(connect.CodeCanceled, ctx.Err())
}

var errNoCheck = connect.NewError(connect.CodeUnimplemented, errors.New("404 Not Found"))

func testGateConfig(f *fakeCheck, log Logger) GateConfig {
	return GateConfig{
		Check:          f.Check,
		SDK:            "sdk-go",
		Version:        "0.2.0",
		RequiredMinors: testMinors,
		Timeout:        10 * time.Second,
		Log:            log,
	}
}

func newTestGate(f *fakeCheck) (*Gate, *logs) {
	l, log := newLogs()
	return NewGate(testGateConfig(f, log)), l
}

// testGate is an events queue's gate on a server that serves every package, for batcher tests
// about something else.
func testGate(log Logger) *QueueGate {
	return NewGate(testGateConfig(&fakeCheck{respond: servesAll()}, log)).Queue(testEvents, EventItems, defaultMaxQueueSize)
}

func (l *logs) infos() []record { return l.at(slog.LevelInfo) }

func (l *logs) errors() []record { return l.at(slog.LevelError) }
