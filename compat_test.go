package pug

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	commoneventsv1 "github.com/pug-sh/sdk-go/gen/common/events/v1"
	protocolv1 "github.com/pug-sh/sdk-go/gen/public/protocol/v1"
	insightsv1 "github.com/pug-sh/sdk-go/gen/shared/insights/v1"
	"github.com/pug-sh/sdk-go/gen/shared/insights/v1/insightsv1connect"
	"github.com/pug-sh/sdk-go/internal/ingest"
)

type fakeInsights struct {
	insightsv1connect.InsightsServiceClient

	queries int
}

func (f *fakeInsights) Query(context.Context, *connect.Request[insightsv1.QueryRequest]) (*connect.Response[insightsv1.QueryResponse], error) {
	f.queries++
	return connect.NewResponse(&insightsv1.QueryResponse{}), nil
}

func blocked(ctx context.Context) (*protocolv1.CheckCompatibilityResponse, error) {
	<-ctx.Done()
	return nil, connect.NewError(connect.CodeCanceled, ctx.Err())
}

// The first call waits for the first item accepted for sending: not New, and not a call that
// drops its input.
func TestFirstCheckStartsAtFirstTrack(t *testing.T) {
	featureUsed := commoneventsv1.FeatureUsedProperties_builder{FeatureId: proto.String("x")}.Build()
	for _, tc := range []struct {
		name            string
		rejected, valid func(*Client)
	}{
		{"Track", func(c *Client) { c.Track("", "my.custom") }, func(c *Client) { c.Track("user_42", "my.custom") }},
		{"TrackWellKnown", func(c *Client) { c.TrackWellKnown("", featureUsed) }, func(c *Client) { c.TrackWellKnown("user_42", featureUsed) }},
		{"Identify", func(c *Client) { c.Identify("") }, func(c *Client) { c.Identify("user_42") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				check, events, sdk := &fakeProtocol{}, &fakeEvents{}, &fakeProfilesSDK{}
				c, _ := newTestClient(t, rpcClients{events: events, profilesSDK: sdk, protocol: check}, Options{})
				tc.rejected(c)
				synctest.Wait()
				if n := check.calls(); n != 0 {
					t.Fatalf("%d calls after New and a dropped call, want none", n)
				}
				tc.valid(c)
				synctest.Wait()
				if n, sent := check.calls(), len(events.sent())+len(sdk.sentIdentifies()); n != 1 || sent != 0 {
					t.Errorf("%d calls and %d items sent once %s returned; want one call, ahead of the batch timer", n, sent, tc.name)
				}
			})
		})
	}
}

func TestEachReadChecksItsPackage(t *testing.T) {
	for _, r := range everyRead {
		pkg := packageOf(r.procedure)
		t.Run(r.procedure, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				check := &fakeProtocol{respond: answering(servingBelow(pkg))}
				c, _ := newTestClient(t, rpcClients{protocol: check, profiles: &fakeProfiles{}, activity: &fakeActivity{}, insights: &fakeInsights{}}, Options{})
				// A read that gets past the gate reaches a fake that lacks most methods.
				err := func() (err error) {
					defer func() {
						if v := recover(); v != nil {
							err = fmt.Errorf("the read got past the gate: %v", v)
						}
					}()
					return r.call(t.Context(), c)
				}()
				if h, ok := errors.AsType[*ingest.Hold](err); !ok || h.Package != pkg {
					t.Errorf("err = %v, want a hold on %s", err, pkg)
				}
			})
		})
	}
}

// Close returns by its deadline while the first call hangs, cancels that call, and reports
// what it held.
func TestCloseWhileTheFirstCheckHangs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var (
			mu   sync.Mutex
			asks []context.Context
		)
		check := &fakeProtocol{respond: func(ctx context.Context) (*protocolv1.CheckCompatibilityResponse, error) {
			mu.Lock()
			asks = append(asks, ctx)
			mu.Unlock()
			return blocked(ctx)
		}}
		dl := &deadLetters{}
		c, _ := newTestClient(t, rpcClients{protocol: check}, Options{OnError: dl.record})
		c.Track("user_42", "my.custom")
		c.Identify("user_42")
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		if err := c.Close(ctx); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > time.Second {
			t.Errorf("Close = %v after %v, want its ctx's error within 1s", err, time.Since(start))
		}
		mu.Lock()
		if len(asks) != 1 || asks[0].Err() == nil {
			t.Errorf("%d calls; want one, canceled once Close returned", len(asks))
		}
		mu.Unlock()
		var events, identifies []string
		for _, d := range dl.all() {
			if d.ids != "" {
				events = append(events, d.ids)
			}
			if d.identifies != "" {
				identifies = append(identifies, d.identifies)
			}
		}
		if len(events) != 1 || !slices.Equal(identifies, []string{"user_42"}) {
			t.Errorf("dead letters = %v, want the event and the identify", dl.all())
		}
	})
}

func TestReadsFailAtOnceWhileTheirPackageHolds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		insights, profiles := &fakeInsights{}, &fakeProfiles{}
		check := &fakeProtocol{respond: answering(servingBelow(pkgInsights))}
		c, _ := newTestClient(t, rpcClients{protocol: check, insights: insights, profiles: profiles}, Options{})
		_, err := c.Insights.Query(t.Context(), nil)
		var perr *Error
		if !errors.As(err, &perr) || !errors.Is(err, ErrIncompatible) || !errors.Is(err, ErrUnimplemented) {
			t.Fatalf("Query = %v, want an *Error matching ErrIncompatible and ErrUnimplemented", err)
		}
		need := requiredMinors[pkgInsights]
		want := fmt.Sprintf("this server serves shared.insights.v1 minor %d, and sdk-go %s needs minor %d or later. https://compat.pugs.dev/#sdk-go", need-1, Version, need)
		if perr.Message != want {
			t.Errorf("message = %q, want %q", perr.Message, want)
		}
		if insights.queries != 0 {
			t.Errorf("%d queries reached the server", insights.queries)
		}
		if p, err := c.Profiles.Get(t.Context(), "p1"); err != nil || p.GetId() != "p1" {
			t.Errorf("Get = %v, %v; want profiles to still run", p, err)
		}
	})
}

func TestReadAsksFirstWithinItsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		profiles := &fakeProfiles{}
		c, _ := newTestClient(t, rpcClients{protocol: &fakeProtocol{respond: blocked}, profiles: profiles}, Options{})
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		start := time.Now()
		_, err := c.Profiles.Get(ctx, "p1")
		if !errors.Is(err, ErrDeadlineExceeded) || time.Since(start) > 100*time.Millisecond {
			t.Errorf("Get = %v after %v, want ErrDeadlineExceeded within 100ms", err, time.Since(start))
		}
		if profiles.got != nil {
			t.Errorf("the server got %v", profiles.got)
		}
	})
}

func TestReadFailsWithTheCallsOwnError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		down := connect.NewError(connect.CodeUnavailable, errors.New("down"))
		check := &fakeProtocol{respond: func(context.Context) (*protocolv1.CheckCompatibilityResponse, error) { return nil, down }}
		c, _ := newTestClient(t, rpcClients{protocol: check, profiles: &fakeProfiles{}}, Options{})
		for i := range 2 {
			if _, err := c.Profiles.Get(t.Context(), "p1"); !errors.Is(err, ErrUnavailable) || errors.Is(err, ErrIncompatible) {
				t.Errorf("read %d = %v, want ErrUnavailable and not ErrIncompatible", i+1, err)
			}
		}
		if n := check.calls(); n != 2 {
			t.Errorf("%d calls, want the second read to ask again during the backoff", n)
		}
	})
}

func TestListChecksTheGateFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		profiles := &fakeProfiles{}
		check := &fakeProtocol{respond: answering(servingBelow(pkgProfiles))}
		c, _ := newTestClient(t, rpcClients{protocol: check, profiles: profiles}, Options{})
		var errs []error
		for p, err := range c.Profiles.List(t.Context(), nil) {
			if p != nil {
				t.Errorf("List yielded %v", p)
			}
			errs = append(errs, err)
		}
		if len(errs) != 1 || !errors.Is(errs[0], ErrIncompatible) {
			t.Errorf("List yielded %v, want one error matching ErrIncompatible", errs)
		}
		if profiles.listed {
			t.Error("List opened a stream")
		}
	})
}

func TestOnErrorReceivesHeldItemsAtClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		events, dl := &fakeEvents{}, &deadLetters{}
		check := &fakeProtocol{respond: answering(servingBelow(pkgEvents))}
		c, l := newTestClient(t, rpcClients{protocol: check, events: events}, Options{OnError: dl.record, Batch: BatchConfig{MaxQueueSize: 50}})
		c.Track("user_42", "my.custom")
		c.Track("user_42", "my.custom")
		_ = c.Flush(t.Context())
		need := requiredMinors[pkgEvents]
		line := fmt.Sprintf("pug: holding events: this server serves sdk.events.v1 minor %d, and sdk-go %s needs minor %d or later. They are kept (up to 50) and sent once the server is upgraded. https://compat.pugs.dev/#sdk-go", need-1, Version, need)
		if errs := l.at(slog.LevelError); len(errs) != 1 || errs[0].msg != line {
			t.Errorf("error logs = %v, want %q once", errs, line)
		}
		if err := c.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		got := dl.all()
		if len(got) != 1 || strings.Count(got[0].ids, ",") != 1 || len(events.sent()) != 0 {
			t.Fatalf("dead letters = %v after %d sent; want both events in one report", got, len(events.sent()))
		}
		var perr *Error
		if !errors.As(got[0].err, &perr) || !errors.Is(got[0].err, ErrIncompatible) {
			t.Errorf("err = %v, want an *Error matching ErrIncompatible", got[0].err)
		}
	})
}

func TestReadsWorkAfterClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := newTestClient(t, rpcClients{profiles: &fakeProfiles{}}, Options{})
		if err := c.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		if p, err := c.Profiles.Get(t.Context(), "p1"); err != nil || p.GetId() != "p1" {
			t.Errorf("Get after Close = %v, %v", p, err)
		}
	})
}

func TestEachQueueChecksItsPackage(t *testing.T) {
	for _, held := range []string{pkgEvents, pkgIdentify} {
		t.Run(held, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				events, sdk := &fakeEvents{}, &fakeProfilesSDK{}
				check := &fakeProtocol{respond: answering(servingBelow(held))}
				c, _ := newTestClient(t, rpcClients{protocol: check, events: events, profilesSDK: sdk}, Options{})
				c.Track("user_42", "my.custom")
				c.Identify("user_42")
				_ = c.Flush(t.Context())
				sentEvents, sentIdentifies := len(events.sent()) == 1, len(sdk.sentIdentifies()) == 1
				if sentEvents == (held == pkgEvents) || sentIdentifies == (held == pkgIdentify) {
					t.Errorf("with %s held, events sent: %v, identifies sent: %v; want only the other queue to send", held, sentEvents, sentIdentifies)
				}
			})
		})
	}
}

func TestCheckCallUsesTheClientTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		deadline := make(chan time.Duration, 1)
		check := &fakeProtocol{respond: func(ctx context.Context) (*protocolv1.CheckCompatibilityResponse, error) {
			d, _ := ctx.Deadline()
			deadline <- time.Until(d)
			return serving(requiredMinors), nil
		}}
		c, _ := newTestClient(t, rpcClients{protocol: check}, Options{Timeout: 3 * time.Second})
		c.Track("user_42", "my.custom")
		if got := <-deadline; got != 3*time.Second {
			t.Errorf("the call's deadline is %v away, want the client's 3s Timeout", got)
		}
	})
}
