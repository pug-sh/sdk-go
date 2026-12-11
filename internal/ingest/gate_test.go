package ingest

import (
	"context"
	"errors"
	"maps"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"

	protocolv1 "github.com/pug-sh/sdk-go/gen/public/protocol/v1"
)

const (
	served     = protocolv1.PackageStatus_PACKAGE_STATUS_SERVED
	deprecated = protocolv1.PackageStatus_PACKAGE_STATUS_DEPRECATED
	disabled   = protocolv1.PackageStatus_PACKAGE_STATUS_DISABLED
	removed    = protocolv1.PackageStatus_PACKAGE_STATUS_REMOVED
)

const (
	behindCopy  = "this server serves sdk.events.v1 minor 3, and sdk-go 0.2.0 needs minor 4 or later"
	missingCopy = "this server doesn't serve sdk.events.v1 yet, and sdk-go 0.2.0 needs minor 4 or later"
	noCheckCopy = "this server doesn't answer CheckCompatibility, so it is older than sdk-go 0.2.0 supports"
	removedCopy = "this server no longer serves sdk.events.v1; upgrade sdk-go past 0.2.0"
	offCopy     = "this server has sdk.events.v1 turned off"
	unknownCopy = "this server marks sdk.events.v1 with a status sdk-go 0.2.0 doesn't know; upgrade sdk-go"
	sdkLink     = "https://compat.pugs.dev/#sdk-go"
	eventsLink  = "https://compat.pugs.dev/#sdk.events.v1"
)

func within(t *testing.T, what string, got, lo, hi time.Duration) {
	t.Helper()
	if got < lo || got > hi {
		t.Errorf("%s = %v, want within [%v, %v]", what, got, lo, hi)
	}
}

func TestGateDecides(t *testing.T) {
	tests := []struct {
		name    string
		respond response
		reason  HoldReason // zero: the package runs
		served  int32
		text    string
	}{
		{name: "served at the needed minor", respond: respondWith(servedAt(testEvents, 4))},
		{name: "served above it", respond: respondWith(servedAt(testEvents, 9))},
		{name: "deprecated", respond: respondWith(pkgAt(testEvents, 4, deprecated))},
		{name: "served below", respond: respondWith(servedAt(testEvents, 3)), reason: HoldBehind, served: 3, text: behindCopy + ". " + sdkLink},
		{name: "deprecated below", respond: respondWith(pkgAt(testEvents, 3, deprecated)), reason: HoldBehind, served: 3, text: behindCopy + ". " + sdkLink},
		{name: "unlisted", respond: respondWith(servedAt(testProfiles, 2)), reason: HoldMissing, text: missingCopy + ". " + sdkLink},
		{name: "disabled", respond: respondWith(pkgAt(testEvents, 4, disabled)), reason: HoldDisabled, text: offCopy + ". " + eventsLink},
		{name: "removed", respond: respondWith(pkgAt(testEvents, 4, removed)), reason: HoldRemoved, text: removedCopy + ". " + eventsLink},
		{name: "unspecified", respond: respondWith(pkgAt(testEvents, 99, protocolv1.PackageStatus_PACKAGE_STATUS_UNSPECIFIED)), reason: HoldUnknown, text: unknownCopy + ". " + eventsLink},
		{name: "a status this release doesn't know", respond: respondWith(pkgAt(testEvents, 99, protocolv1.PackageStatus(9))), reason: HoldUnknown, text: unknownCopy + ". " + eventsLink},
		{name: "no CheckCompatibility", respond: respondErr(errNoCheck), reason: HoldNoCheck, text: noCheckCopy + ". " + sdkLink},
		{name: "the first of two entries counts", respond: respondWith(servedAt(testEvents, 3), servedAt(testEvents, 4)), reason: HoldBehind, served: 3, text: behindCopy + ". " + sdkLink},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g, _ := newTestGate(&fakeCheck{respond: tt.respond})
				err := g.Allow(t.Context(), testEvents)
				if tt.reason == 0 {
					if err != nil {
						t.Fatalf("Allow = %v, want nil", err)
					}
					return
				}
				h, ok := errors.AsType[*Hold](err)
				if !ok {
					t.Fatalf("Allow = %v, want a *Hold", err)
				}
				if h.Reason != tt.reason || h.Served != tt.served {
					t.Errorf("hold = %+v, want reason %d, served %d", h, tt.reason, tt.served)
				}
				if !errors.Is(err, ErrIncompatible) {
					t.Error("the hold doesn't match ErrIncompatible")
				}
				if err.Error() != tt.text {
					t.Errorf("Error() = %q\nwant       %q", err, tt.text)
				}
			})
		})
	}
}

func TestHoldingCopy(t *testing.T) {
	const kept = " They are kept (up to 10000) and sent once the server is upgraded."
	events := func(r HoldReason, served int32) *Hold {
		return &Hold{Package: testEvents, Reason: r, Served: served, Needed: 4, SDK: "sdk-go", Version: "0.2.0"}
	}
	tests := []struct {
		hold  *Hold
		items Items
		want  string
	}{
		{events(HoldBehind, 3), EventItems, "holding events: " + behindCopy + "." + kept + " " + sdkLink},
		{events(HoldMissing, 0), EventItems, "holding events: " + missingCopy + "." + kept + " " + sdkLink},
		{events(HoldNoCheck, 0), EventItems, "holding events: " + noCheckCopy + "." + kept + " " + sdkLink},
		{events(HoldRemoved, 0), EventItems, "holding events: " + removedCopy + ". " + eventsLink},
		{events(HoldDisabled, 0), EventItems, "holding events: " + offCopy + ". " + eventsLink},
		{events(HoldUnknown, 0), EventItems, "holding events: " + unknownCopy + ". " + eventsLink},
		{
			&Hold{Package: testProfiles, Reason: HoldBehind, Served: 1, Needed: 2, SDK: "sdk-go", Version: "0.2.0"},
			IdentifyItems,
			"holding identifies: this server serves sdk.profiles.v1 minor 1, and sdk-go 0.2.0 needs minor 2 or later." + kept + " " + sdkLink,
		},
	}
	for _, tt := range tests {
		if got := tt.hold.Holding(tt.items, 10000); got != tt.want {
			t.Errorf("Holding:\n got %q\nwant %q", got, tt.want)
		}
	}
}

func TestGateSharesOneCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		behind := respondWith(servedAt(testEvents, 3))
		f := &fakeCheck{respond: func(ctx context.Context, call int) (*protocolv1.CheckCompatibilityResponse, error) {
			<-release
			return behind(ctx, call)
		}}
		g, _ := newTestGate(f)
		errs := make([]error, 50)
		var wg sync.WaitGroup
		for i := range errs {
			wg.Go(func() { errs[i] = g.Allow(t.Context(), testEvents) })
		}
		synctest.Wait()
		close(release)
		wg.Wait()
		if n := f.calls(); n != 1 {
			t.Fatalf("%d calls, want 1", n)
		}
		for i, err := range errs {
			if err == nil || err.Error() != behindCopy+". "+sdkLink {
				t.Fatalf("caller %d got %v", i, err)
			}
		}
	})
}

func TestGateCallOutlivesACallersDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		all := servesAll()
		f := &fakeCheck{respond: func(ctx context.Context, call int) (*protocolv1.CheckCompatibilityResponse, error) {
			select {
			case <-release:
				return all(ctx, call)
			case <-ctx.Done():
				return nil, connect.NewError(connect.CodeCanceled, ctx.Err())
			}
		}}
		g, _ := newTestGate(f)
		short, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := g.Allow(short, testEvents); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Allow = %v, want its own deadline", err)
		}
		if err := f.contexts()[0].Err(); err != nil {
			t.Fatalf("the call ended with its caller's deadline: %v", err)
		}
		done := make(chan error)
		go func() { done <- g.Allow(t.Context(), testEvents) }()
		synctest.Wait()
		close(release)
		if err := <-done; err != nil || f.calls() != 1 {
			t.Fatalf("Allow = %v after %d calls, want the shared call's answer", err, f.calls())
		}
	})
}

func TestGatePrefetchesOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeCheck{respond: servesAll()}
		g, _ := newTestGate(f)
		g.Prefetch()
		g.Prefetch()
		synctest.Wait()
		if n := f.calls(); n != 1 {
			t.Fatalf("%d calls after two Prefetches, want 1", n)
		}
		if err := g.Allow(t.Context(), testEvents); err != nil || f.calls() != 1 {
			t.Fatalf("Allow = %v after %d calls; want the prefetched answer", err, f.calls())
		}
	})
}

// A failed first call isn't repeated by later Tracks: the queues ask on their own once the
// backoff ends.
func TestGatePrefetchIsNotRepeatedAfterAFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeCheck{respond: respondErr(errUnavailable)}
		g, _ := newTestGate(f)
		g.Prefetch()
		synctest.Wait()
		time.Sleep(maxBackoff)
		g.Prefetch()
		synctest.Wait()
		if n := f.calls(); n != 1 {
			t.Errorf("%d calls; a Prefetch after the first one's backoff made another", n)
		}
	})
}

// The first Prefetch makes no call where a send wouldn't: after Close, during the backoff of a
// read's failed call, or once a read has an answer.
func TestGatePrefetchCallsOnlyWhenNeeded(t *testing.T) {
	for _, tc := range []struct {
		name    string
		respond response
		before  func(context.Context, *Gate)
	}{
		{"after Close", servesAll(), func(ctx context.Context, g *Gate) { g.Close(ctx) }},
		{"during a read's failure backoff", respondErr(errUnavailable), func(ctx context.Context, g *Gate) { _ = g.Allow(ctx, testEvents) }},
		{"once a read has an answer", servesAll(), func(ctx context.Context, g *Gate) { _ = g.Allow(ctx, testEvents) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := &fakeCheck{respond: tc.respond}
				g, _ := newTestGate(f)
				tc.before(t.Context(), g)
				want := f.calls()
				g.Prefetch()
				synctest.Wait()
				if n := f.calls(); n != want {
					t.Errorf("%d calls after Prefetch, want %d", n, want)
				}
			})
		})
	}
}

// Once it has run, Prefetch takes no lock, so a Track holds only its own queue's.
func TestGatePrefetchTakesNoLockOnceItHasRun(t *testing.T) {
	// Real time, not a synctest bubble: a goroutine waiting for a mutex isn't durably blocked,
	// so the bubble's clock would never reach the deadline.
	g, _ := newTestGate(&fakeCheck{respond: servesAll()})
	g.Prefetch()
	g.mu.Lock()
	done := make(chan struct{})
	go func() {
		g.Prefetch()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Error("a second Prefetch waited for the gate's lock")
	}
	g.mu.Unlock()
	<-done
}

func TestGateFailureBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeCheck{respond: respondErr(errUnavailable)}
		g, _ := newTestGate(f)
		q := g.Queue(testEvents, EventItems, 10_000)
		bounds := [][2]time.Duration{
			{4 * time.Second, 6 * time.Second},
			{8 * time.Second, 12 * time.Second},
			{16 * time.Second, 24 * time.Second},
			{32 * time.Second, 48 * time.Second},
			{64 * time.Second, 96 * time.Second},
			{128 * time.Second, 192 * time.Second},
			{240 * time.Second, 360 * time.Second},
			{240 * time.Second, 360 * time.Second},
		}
		for i, b := range bounds {
			retry, err := q.Ready(t.Context())
			if connect.CodeOf(err) != connect.CodeUnavailable {
				t.Fatalf("failure %d: Ready = %v, want the call's Unavailable", i+1, err)
			}
			within(t, "retry", retry, b[0], b[1])
			// No call while the backoff runs.
			time.Sleep(retry / 2)
			if _, err := q.Ready(t.Context()); connect.CodeOf(err) != connect.CodeUnavailable || f.calls() != i+1 {
				t.Fatalf("Ready during the backoff = %v after %d calls, want no new call", err, f.calls())
			}
			time.Sleep(retry - retry/2)
		}

		// A read asks during a backoff.
		if _, err := q.Ready(t.Context()); err == nil {
			t.Fatal("Ready succeeded against a failing server")
		}
		n := f.calls()
		if err := g.Allow(t.Context(), testEvents); connect.CodeOf(err) != connect.CodeUnavailable || f.calls() != n+1 {
			t.Fatalf("Allow during the backoff = %v after %d calls, want one new call", err, f.calls()-n)
		}

		// A success resets the backoff: the next failure waits 5 s again.
		f.answer(servesAll())
		if err := g.Allow(t.Context(), testEvents); err != nil {
			t.Fatal(err)
		}
		f.answer(respondErr(errUnavailable))
		retry, err := q.Recheck(t.Context())
		if connect.CodeOf(err) != connect.CodeUnavailable {
			t.Fatalf("Recheck = %v", err)
		}
		within(t, "retry after a success", retry, 4*time.Second, 6*time.Second)
	})

	for _, err := range []error{
		connect.NewError(connect.CodeResourceExhausted, errors.New("429 Too Many Requests")),
		errors.New("dial tcp 127.0.0.1:443: connect: connection refused"),
	} {
		t.Run(err.Error(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g, _ := newTestGate(&fakeCheck{respond: respondErr(err)})
				got := g.Allow(t.Context(), testEvents)
				if errors.Is(got, ErrIncompatible) || !errors.Is(got, err) {
					t.Fatalf("Allow = %v, want the call's own error", got)
				}
			})
		})
	}
}

func TestGateRecoversAPanickingCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		all := servesAll()
		f := &fakeCheck{respond: func(ctx context.Context, call int) (*protocolv1.CheckCompatibilityResponse, error) {
			if call == 1 {
				panic("a broken RoundTripper")
			}
			return all(ctx, call)
		}}
		g, _ := newTestGate(f)
		if err := g.Allow(t.Context(), testEvents); connect.CodeOf(err) != connect.CodeInternal {
			t.Fatalf("Allow = %v, want an Internal failure", err)
		}
		q := g.Queue(testEvents, EventItems, 10_000)
		retry, err := q.Ready(t.Context())
		if err == nil || f.calls() != 1 {
			t.Fatalf("Ready = %v after %d calls; want the failure's backoff", err, f.calls())
		}
		time.Sleep(retry)
		if _, err := q.Ready(t.Context()); err != nil || f.calls() != 2 {
			t.Fatalf("Ready after the backoff = %v after %d calls; want a new call that runs", err, f.calls())
		}
	})
}

func TestGateCountsAnAnswerWithoutPackagesAsAFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, _ := newTestGate(&fakeCheck{respond: respondWith()})
		retry, err := g.Queue(testEvents, EventItems, 10_000).Ready(t.Context())
		if err == nil || errors.Is(err, ErrIncompatible) {
			t.Fatalf("Ready = %v, want a failure", err)
		}
		within(t, "retry", retry, 4*time.Second, 6*time.Second)
	})
}

func TestGateHoldRecheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeCheck{respond: respondWith(servedAt(testEvents, 3))}
		g, l := newTestGate(f)
		q := g.Queue(testEvents, EventItems, 10_000)
		retry, err := q.Ready(t.Context())
		if !errors.Is(err, ErrIncompatible) {
			t.Fatalf("Ready = %v, want a hold", err)
		}
		within(t, "retry", retry, 4*time.Minute, 6*time.Minute)

		time.Sleep(retry - time.Second)
		if _, err := q.Ready(t.Context()); err == nil || f.calls() != 1 {
			t.Fatalf("Ready = %v after %d calls; want the hold, with no call before the re-check", err, f.calls())
		}

		f.answer(respondWith(servedAt(testEvents, 4)))
		time.Sleep(time.Second)
		if _, err := q.Ready(t.Context()); err != nil || f.calls() != 2 {
			t.Fatalf("Ready at the re-check = %v after %d calls; want a new call that runs", err, f.calls())
		}
		if _, err := q.Ready(t.Context()); err != nil {
			t.Fatal(err)
		}
		const ended = "pug: the server now serves sdk.events.v1 minor 4; sending held events."
		if infos := l.infos(); len(infos) != 1 || infos[0].msg != ended {
			t.Errorf("info logs = %v, want one %q", infos, ended)
		}
	})
}

func TestGateRefreshesHourly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		all := servesAll()
		f := &fakeCheck{respond: func(ctx context.Context, call int) (*protocolv1.CheckCompatibilityResponse, error) {
			if call == 2 {
				<-release
			}
			return all(ctx, call)
		}}
		g, _ := newTestGate(f)
		q := g.Queue(testEvents, EventItems, 10_000)
		if _, err := q.Ready(t.Context()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(59 * time.Minute)
		if _, err := q.Ready(t.Context()); err != nil || f.calls() != 1 {
			t.Fatalf("Ready at 59 minutes = %v after %d calls, want no refresh yet", err, f.calls())
		}
		time.Sleep(2 * time.Minute)
		// The refresh blocks until released, so a Ready that waited for it would never return.
		if _, err := q.Ready(t.Context()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if n := f.calls(); n != 2 {
			t.Fatalf("%d calls after an hour, want a background refresh", n)
		}
		close(release)
	})
}

func TestGateFailedRefreshKeepsTheAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		all := servesAll()
		f := &fakeCheck{respond: func(ctx context.Context, call int) (*protocolv1.CheckCompatibilityResponse, error) {
			if call == 1 {
				return all(ctx, call)
			}
			return nil, errUnavailable
		}}
		g, _ := newTestGate(f)
		q := g.Queue(testEvents, EventItems, 10_000)
		if _, err := q.Ready(t.Context()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(61 * time.Minute)
		if _, err := q.Ready(t.Context()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if _, err := q.Ready(t.Context()); err != nil {
			t.Fatalf("Ready after a failed refresh = %v, want the last answer", err)
		}
		if err := g.Allow(t.Context(), testEvents); err != nil {
			t.Fatalf("Allow after a failed refresh = %v, want the last answer", err)
		}
		for f.calls() < 3 {
			time.Sleep(time.Second)
			if _, err := q.Ready(t.Context()); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
		}
		at := f.times()
		// Polled each second from the failed refresh: the backoff, rounded up to a whole second.
		within(t, "the next refresh", at[2].Sub(at[1]), 4*time.Second, 6*time.Second)
	})
}

func TestGateFailedHoldRecheckKeepsTheHold(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeCheck{respond: respondWith(servedAt(testEvents, 3))}
		g, l := newTestGate(f)
		q := g.Queue(testEvents, EventItems, 10_000)
		retry, err := q.Ready(t.Context())
		if !errors.Is(err, ErrIncompatible) {
			t.Fatalf("Ready = %v, want a hold", err)
		}
		f.answer(respondErr(errUnavailable))
		time.Sleep(retry)
		retry, err = q.Ready(t.Context())
		if h, ok := errors.AsType[*Hold](err); !ok || h.Reason != HoldBehind || f.calls() != 2 {
			t.Fatalf("Ready after a failed re-check = %v after %d calls, want the hold it had", err, f.calls())
		}
		within(t, "retry", retry, 4*time.Second, 6*time.Second)
		if err := g.Allow(t.Context(), testEvents); !errors.Is(err, ErrIncompatible) || f.calls() != 2 {
			t.Fatalf("Allow after a failed re-check = %v after %d calls, want the hold and no call", err, f.calls())
		}
		if errs, warns := l.errors(), l.warns(); len(errs) != 1 || len(warns) != 0 {
			t.Errorf("logged %v and %v, want the hold line once and no warning", errs, warns)
		}
	})
}

func TestGateFailedRecheckDecidesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeCheck{respond: servesAll()}
		g, _ := newTestGate(f)
		q := g.Queue(testEvents, EventItems, 10_000)
		if _, err := q.Ready(t.Context()); err != nil {
			t.Fatal(err)
		}
		f.answer(respondErr(errUnavailable))
		retry, err := q.Recheck(t.Context())
		if connect.CodeOf(err) != connect.CodeUnavailable {
			t.Fatalf("Recheck = %v, want the call's error", err)
		}
		within(t, "retry", retry, 4*time.Second, 6*time.Second)
		if _, err := q.Ready(t.Context()); err != nil {
			t.Fatalf("Ready after a failed recheck = %v, want the served answer", err)
		}
		if err := g.Allow(t.Context(), testEvents); err != nil {
			t.Fatalf("Allow after a failed recheck = %v, want the served answer", err)
		}
		if retry, _ = q.Recheck(t.Context()); retry < 8*time.Second || retry > 12*time.Second {
			t.Errorf("second failed recheck's retry = %v, want within [8s, 12s]", retry)
		}
	})
}

func TestGateRecheckAsksDuringABackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeCheck{respond: respondErr(errUnavailable)}
		g, _ := newTestGate(f)
		q := g.Queue(testEvents, EventItems, 10_000)
		if _, err := q.Ready(t.Context()); err == nil {
			t.Fatal("Ready succeeded against a failing server")
		}
		f.answer(respondWith(pkgAt(testEvents, 4, removed)))
		retry, err := q.Recheck(t.Context())
		if h, ok := errors.AsType[*Hold](err); !ok || h.Reason != HoldRemoved || f.calls() != 2 {
			t.Fatalf("Recheck = %v after %d calls, want a fresh removed hold", err, f.calls())
		}
		within(t, "retry", retry, 4*time.Minute, 6*time.Minute)
	})
}

func TestGateFinalAsksOnlyWithoutAnAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeCheck{respond: respondErr(errUnavailable)}
		g, _ := newTestGate(f)
		q := g.Queue(testEvents, EventItems, 10_000)
		if _, err := q.Ready(t.Context()); err == nil {
			t.Fatal("Ready succeeded against a failing server")
		}
		// No answer, and a backoff running: Final asks anyway.
		f.answer(respondWith(servedAt(testEvents, 3)))
		if err := q.Final(t.Context()); !errors.Is(err, ErrIncompatible) || f.calls() != 2 {
			t.Fatalf("Final = %v after %d calls, want one new call and its hold", err, f.calls())
		}
		// A hold whose re-check is due: Final decides on it without asking.
		time.Sleep(10 * time.Minute)
		f.answer(servesAll())
		if err := q.Final(t.Context()); !errors.Is(err, ErrIncompatible) || f.calls() != 2 {
			t.Fatalf("Final = %v after %d calls, want the known hold and no call", err, f.calls())
		}
	})
}

func TestGateLogsAHoldOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeCheck{respond: respondWith(servedAt(testEvents, 3))}
		g, l := newTestGate(f)
		q := g.Queue(testEvents, EventItems, 10_000)
		for range 20 {
			if _, err := q.Ready(t.Context()); err == nil {
				t.Fatal("Ready ran a held queue")
			}
		}
		kept := " They are kept (up to 10000) and sent once the server is upgraded. "
		if errs := l.errors(); len(errs) != 1 || errs[0].msg != "pug: holding events: "+behindCopy+"."+kept+sdkLink {
			t.Fatalf("error logs = %v, want the hold once", errs)
		}

		f.answer(respondWith(pkgAt(testEvents, 4, removed)))
		time.Sleep(6 * time.Minute)
		if _, err := q.Ready(t.Context()); err == nil {
			t.Fatal("Ready ran a removed package")
		}
		if errs := l.errors(); len(errs) != 2 || errs[1].msg != "pug: holding events: "+removedCopy+". "+eventsLink {
			t.Fatalf("error logs = %v, want the changed hold logged again", errs)
		}
	})
}

func TestGateWarnsDeprecatedOnce(t *testing.T) {
	tests := []struct {
		sunset string
		want   string
	}{
		{"2027-06-01", "pug: pug releases from 2027-06-01 may stop serving sdk.events.v1; upgrade sdk-go. " + eventsLink},
		{"", "pug: this server has deprecated sdk.events.v1; upgrade sdk-go. " + eventsLink},
	}
	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				warned.Clear()
				t.Cleanup(warned.Clear)
				dep := pkgAt(testEvents, 4, deprecated)
				if tt.sunset != "" {
					dep.SetSunsetDate(tt.sunset)
				}
				respond := respondWith(dep, servedAt(testProfiles, 2))
				g, l := newTestGate(&fakeCheck{respond: respond})
				for _, q := range []*QueueGate{g.Queue(testEvents, EventItems, 10_000), g.Queue(testEvents, EventItems, 10_000)} {
					if _, err := q.Ready(t.Context()); err != nil {
						t.Fatal(err)
					}
				}
				if err := g.Allow(t.Context(), testEvents); err != nil {
					t.Fatal(err)
				}
				// Once per process: another client logs nothing new.
				other, otherLogs := newTestGate(&fakeCheck{respond: respond})
				if err := other.Allow(t.Context(), testEvents); err != nil {
					t.Fatal(err)
				}
				if warns := l.warns(); len(warns) != 1 || warns[0].msg != tt.want || len(otherLogs.warns()) != 0 {
					t.Fatalf("warnings = %v and %v, want one %q", warns, otherLogs.warns(), tt.want)
				}
			})
		})
	}
}

func TestGateLogsAFailureOncePerAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g, l := newTestGate(&fakeCheck{respond: respondErr(errUnavailable)})
		q := g.Queue(testEvents, EventItems, 10_000)
		retry, _ := q.Ready(t.Context())
		_, _ = q.Ready(t.Context())
		if warns := l.warns(); len(warns) != 1 || !strings.HasPrefix(warns[0].msg, "pug: CheckCompatibility failed") || warns[0].attrs["err"] == nil {
			t.Fatalf("warnings = %v, want one naming CheckCompatibility, with its error", warns)
		}
		time.Sleep(retry)
		_, _ = q.Ready(t.Context())
		if n := len(l.warns()); n != 2 {
			t.Fatalf("%d warnings after a second failed attempt, want 2", n)
		}
	})
}

func TestGateCloseCancelsTheCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeCheck{respond: respondBlocked}
		g, _ := newTestGate(f)
		start := time.Now()
		g.Prefetch()
		synctest.Wait()
		g.Close(t.Context())
		if time.Since(start) != 0 {
			t.Errorf("Close took %v; want the call canceled, not timed out", time.Since(start))
		}
		g.Prefetch()
		synctest.Wait()
		if n := f.calls(); n != 1 {
			t.Errorf("%d calls; Prefetch after Close made one", n)
		}
	})
}

func TestGateCloseWaitsOnlyUntilItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		g, _ := newTestGate(&fakeCheck{respond: func(context.Context, int) (*protocolv1.CheckCompatibilityResponse, error) {
			<-release // ignores its cancellation, as a broken RoundTripper might
			return nil, errUnavailable
		}})
		g.Prefetch()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		g.Close(ctx)
		if d := time.Since(start); d != time.Second {
			t.Errorf("Close returned after %v, want its 1s deadline", d)
		}
		close(release)
	})
}

func TestGateRequestNamesTheSDK(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeCheck{respond: servesAll()}
		g, _ := newTestGate(f)
		if err := g.Allow(t.Context(), testEvents); err != nil {
			t.Fatal(err)
		}
		req := f.requests()[0]
		if req.GetSdk() != "sdk-go" || req.GetSdkVersion() != "0.2.0" || !maps.Equal(req.GetRequiredMinors(), testMinors) {
			t.Errorf("request = %v", req)
		}
	})
}
