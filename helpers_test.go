package pug

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	protocolv1 "github.com/pug-sh/sdk-go/gen/public/protocol/v1"
	"github.com/pug-sh/sdk-go/gen/public/protocol/v1/protocolv1connect"
	eventsv1 "github.com/pug-sh/sdk-go/gen/sdk/events/v1"
	"github.com/pug-sh/sdk-go/gen/sdk/events/v1/eventsv1connect"
	sdkprofilesv1 "github.com/pug-sh/sdk-go/gen/sdk/profiles/v1"
	"github.com/pug-sh/sdk-go/gen/sdk/profiles/v1/sdkprofilesv1connect"
	"github.com/pug-sh/sdk-go/gen/shared/activity/v1/activityv1connect"
	"github.com/pug-sh/sdk-go/gen/shared/insights/v1/insightsv1connect"
	"github.com/pug-sh/sdk-go/gen/shared/profiles/v1/profilesv1connect"
	"github.com/pug-sh/sdk-go/internal/ingest"
)

const testSession = "0190a5a6-0000-7000-8000-000000000001"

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

func newLogs() (*logs, ingest.Logger) {
	l := &logs{}
	return l, ingest.NewLogger(slog.New(l))
}

func ids(events []*Event) string {
	out := make([]string, len(events))
	for i, e := range events {
		out[i] = e.GetEventId()
	}
	return strings.Join(out, ",")
}

func externalIDs(reqs []*Identify) string {
	out := make([]string, len(reqs))
	for i, r := range reqs {
		out[i] = r.GetExternalId()
	}
	return strings.Join(out, ",")
}

type deadLetter struct {
	err        error
	ids        string
	identifies string
}

// deadLetters records what OnError receives.
type deadLetters struct {
	mu  sync.Mutex
	got []deadLetter
}

func (d *deadLetters) record(err error, lost Undelivered) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.got = append(d.got, deadLetter{err: err, ids: ids(lost.Events), identifies: externalIDs(lost.Identifies)})
}

func (d *deadLetters) all() []deadLetter {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.got)
}

// panicky is a property value whose JSON encoding panics.
type panicky struct{}

func (panicky) MarshalJSON() ([]byte, error) { panic("boom") }

type fakeEvents struct {
	eventsv1connect.EventsServiceClient

	mu      sync.Mutex
	batches [][]*eventsv1.Event
	res     *eventsv1.BatchCreateResponse
	err     error
	// panicWith, when set, makes BatchCreate panic with it.
	panicWith string
}

func (f *fakeEvents) BatchCreate(_ context.Context, req *connect.Request[eventsv1.BatchCreateRequest]) (*connect.Response[eventsv1.BatchCreateResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.panicWith != "" {
		panic(f.panicWith)
	}
	if f.err != nil {
		return nil, f.err
	}
	f.batches = append(f.batches, req.Msg.GetEvents())
	res := f.res
	if res == nil {
		res = &eventsv1.BatchCreateResponse{}
	}
	return connect.NewResponse(res), nil
}

func (f *fakeEvents) sent() []*eventsv1.Event {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*eventsv1.Event
	for _, b := range f.batches {
		out = append(out, b...)
	}
	return out
}

type fakeProfilesSDK struct {
	sdkprofilesv1connect.ProfilesSDKServiceClient

	mu            sync.Mutex
	reqs          []*sdkprofilesv1.IdentifyRequest
	err           error
	batches       [][]*sdkprofilesv1.IdentifyRequest
	batchRes      *sdkprofilesv1.BatchIdentifyResponse
	batchErr      error
	batchAttempts int
	// identifyDelay makes each Identify call take this long, or fail as the Connect client does
	// when its context ends first.
	identifyDelay time.Duration
}

func (f *fakeProfilesSDK) BatchIdentify(_ context.Context, req *connect.Request[sdkprofilesv1.BatchIdentifyRequest]) (*connect.Response[sdkprofilesv1.BatchIdentifyResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.batchAttempts++
	if f.batchErr != nil {
		return nil, f.batchErr
	}
	f.batches = append(f.batches, req.Msg.GetIdentifies())
	res := f.batchRes
	if res == nil {
		res = &sdkprofilesv1.BatchIdentifyResponse{}
	}
	return connect.NewResponse(res), nil
}

func (f *fakeProfilesSDK) batchCalls() [][]*sdkprofilesv1.IdentifyRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.batches)
}

// sentIdentifies flattens the BatchIdentify calls the fake received.
func (f *fakeProfilesSDK) sentIdentifies() []*sdkprofilesv1.IdentifyRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Concat(f.batches...)
}

func (f *fakeProfilesSDK) attempts() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.batchAttempts
}

// Identify records the calls that succeed.
func (f *fakeProfilesSDK) Identify(ctx context.Context, req *connect.Request[sdkprofilesv1.IdentifyRequest]) (*connect.Response[sdkprofilesv1.IdentifyResponse], error) {
	f.mu.Lock()
	delay, err := f.identifyDelay, f.err
	f.mu.Unlock()
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, connect.NewError(connect.CodeDeadlineExceeded, ctx.Err())
		}
	}
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reqs = append(f.reqs, req.Msg)
	return connect.NewResponse(&sdkprofilesv1.IdentifyResponse{}), nil
}

func (f *fakeProfilesSDK) calls() []*sdkprofilesv1.IdentifyRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reqs
}

// serving answers CheckCompatibility as a server that serves each package in minors at the
// minor given.
func serving(minors map[string]int32) *protocolv1.CheckCompatibilityResponse {
	var pkgs []*protocolv1.Package
	for _, name := range slices.Sorted(maps.Keys(minors)) {
		pkgs = append(pkgs, protocolv1.Package_builder{
			Name:   proto.String(name),
			Minor:  proto.Int32(minors[name]),
			Status: protocolv1.PackageStatus_PACKAGE_STATUS_SERVED.Enum(),
		}.Build())
	}
	return protocolv1.CheckCompatibilityResponse_builder{Packages: pkgs, ServerVersion: proto.String("0.0.0-test")}.Build()
}

// servingBelow serves every package the client calls at the minor it needs, except pkg, one
// minor short.
func servingBelow(pkg string) *protocolv1.CheckCompatibilityResponse {
	minors := maps.Clone(requiredMinors)
	minors[pkg]--
	return serving(minors)
}

type checkResponse = func(context.Context) (*protocolv1.CheckCompatibilityResponse, error)

func answering(res *protocolv1.CheckCompatibilityResponse) checkResponse {
	return func(context.Context) (*protocolv1.CheckCompatibilityResponse, error) { return res, nil }
}

// fakeProtocol answers CheckCompatibility with respond, or by default as a server that serves
// every package the client calls at the minor it needs.
type fakeProtocol struct {
	protocolv1connect.ProtocolServiceClient

	mu      sync.Mutex
	reqs    []*protocolv1.CheckCompatibilityRequest
	respond checkResponse
}

func (f *fakeProtocol) CheckCompatibility(ctx context.Context, req *connect.Request[protocolv1.CheckCompatibilityRequest]) (*connect.Response[protocolv1.CheckCompatibilityResponse], error) {
	f.mu.Lock()
	f.reqs = append(f.reqs, req.Msg)
	respond := f.respond
	f.mu.Unlock()
	if respond == nil {
		respond = answering(serving(requiredMinors))
	}
	res, err := respond(ctx)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(res), nil
}

func (f *fakeProtocol) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.reqs)
}

func newTestClient(t *testing.T, rpc rpcClients, opts Options) (*Client, *logs) {
	t.Helper()
	l := &logs{}
	opts.Logger = slog.New(l)
	if rpc.events == nil {
		rpc.events = &fakeEvents{}
	}
	if rpc.profilesSDK == nil {
		rpc.profilesSDK = &fakeProfilesSDK{}
	}
	if rpc.protocol == nil {
		rpc.protocol = &fakeProtocol{}
	}
	c := newClient(rpc, opts, testSession)
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c, l
}

// readCall is one read method, with the procedure it calls.
type readCall struct {
	procedure string
	call      func(context.Context, *Client) error
}

// everyRead lists every read method.
var everyRead = []readCall{
	{profilesv1connect.ProfilesServiceGetProcedure, func(ctx context.Context, c *Client) error { _, err := c.Profiles.Get(ctx, "p1"); return err }},
	{profilesv1connect.ProfilesServiceGetByExternalIdProcedure, func(ctx context.Context, c *Client) error {
		_, err := c.Profiles.GetByExternalID(ctx, "u1")
		return err
	}},
	{profilesv1connect.ProfilesServiceDeleteProcedure, func(ctx context.Context, c *Client) error { _, err := c.Profiles.Delete(ctx, "p1"); return err }},
	{profilesv1connect.ProfilesServiceListProcedure, func(ctx context.Context, c *Client) error {
		for _, err := range c.Profiles.List(ctx, nil) {
			return err
		}
		return nil
	}},
	{activityv1connect.ActivityServiceGetActivityFeedProcedure, func(ctx context.Context, c *Client) error { _, err := c.Activity.Feed(ctx, nil); return err }},
	{activityv1connect.ActivityServiceGetEventExplorerProcedure, func(ctx context.Context, c *Client) error { _, err := c.Activity.EventExplorer(ctx, nil); return err }},
	{activityv1connect.ActivityServiceGetActivityHeatmapProcedure, func(ctx context.Context, c *Client) error { _, err := c.Activity.Heatmap(ctx, nil); return err }},
	{activityv1connect.ActivityServiceGetProfileSessionsProcedure, func(ctx context.Context, c *Client) error { _, err := c.Activity.ProfileSessions(ctx, nil); return err }},
	{activityv1connect.ActivityServiceGetProfileStatsProcedure, func(ctx context.Context, c *Client) error { _, err := c.Activity.ProfileStats(ctx, nil); return err }},
	{activityv1connect.ActivityServiceGetFilterSchemaProcedure, func(ctx context.Context, c *Client) error { _, err := c.Activity.FilterSchema(ctx, nil); return err }},
	{activityv1connect.ActivityServiceGetPropertyValuesProcedure, func(ctx context.Context, c *Client) error { _, err := c.Activity.PropertyValues(ctx, nil); return err }},
	{insightsv1connect.InsightsServiceQueryProcedure, func(ctx context.Context, c *Client) error { _, err := c.Insights.Query(ctx, nil); return err }},
	{insightsv1connect.InsightsServiceSegmentUsersProcedure, func(ctx context.Context, c *Client) error { _, err := c.Insights.SegmentUsers(ctx, nil); return err }},
	{insightsv1connect.InsightsServiceGetFilterSchemaProcedure, func(ctx context.Context, c *Client) error { _, err := c.Insights.FilterSchema(ctx, nil); return err }},
	{insightsv1connect.InsightsServiceGetPropertyValuesProcedure, func(ctx context.Context, c *Client) error { _, err := c.Insights.PropertyValues(ctx, nil); return err }},
}

// packageOf is a procedure's protocol package, such as shared.profiles.v1 for
// /shared.profiles.v1.ProfilesService/Get.
func packageOf(procedure string) string {
	service, _, _ := strings.Cut(strings.TrimPrefix(procedure, "/"), "/")
	return service[:strings.LastIndex(service, ".")]
}
