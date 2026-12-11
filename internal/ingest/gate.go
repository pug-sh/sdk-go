package ingest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	protocolv1 "github.com/pug-sh/sdk-go/gen/public/protocol/v1"
)

// When the gate asks CheckCompatibility. Each delay but the refresh is spread by jitter.
const (
	firstBackoff = 5 * time.Second // after a failure; it doubles with each failure in a row
	maxBackoff   = 5 * time.Minute
	recheckAfter = 5 * time.Minute // a hold is asked about again this long after its answer
	refreshAfter = time.Hour       // and an answer that runs, this long after
)

// compatURL is the compatibility page, with an anchor per SDK and per package.
const compatURL = "https://compat.pugs.dev/#"

// ErrIncompatible is matched by every *Hold: the server can't serve a package as this release
// calls it.
var ErrIncompatible = errors.New("pug: incompatible server")

// warned holds each deprecation warning logged so far: each is logged once per process.
var warned sync.Map

// CheckFunc calls CheckCompatibility.
type CheckFunc func(context.Context, *protocolv1.CheckCompatibilityRequest) (*protocolv1.CheckCompatibilityResponse, error)

// GateConfig configures a Gate.
type GateConfig struct {
	Check          CheckFunc
	SDK, Version   string
	RequiredMinors map[string]int32 // the minor of each package the client calls
	Timeout        time.Duration    // bounds each call; must be positive
	Log            Logger
}

// HoldReason says why a package holds.
type HoldReason int

const (
	HoldBehind   HoldReason = iota + 1 // served, below the minor this release needs
	HoldMissing                        // not served yet
	HoldNoCheck                        // no CheckCompatibility: the server predates this release
	HoldRemoved                        // no longer served
	HoldDisabled                       // turned off on this server
	HoldUnknown                        // marked with a status this release doesn't know
)

// Hold is the decision that a package's operations must not run against this server. It
// matches ErrIncompatible.
type Hold struct {
	Package        string
	Reason         HoldReason
	Served, Needed int32 // Served is set for HoldBehind
	SDK, Version   string
}

// Error is the facts, then the compatibility page.
func (h *Hold) Error() string { return h.facts() + ". " + h.link() }

// Unwrap makes every Hold match ErrIncompatible.
func (h *Hold) Unwrap() error { return ErrIncompatible }

// Holding is the line a queue logs while the hold keeps its items, limit being the queue's
// cap.
func (h *Hold) Holding(items Items, limit int) string {
	line := "holding " + items.Many + ": " + h.facts() + "."
	if h.endsWithServerUpgrade() {
		line += fmt.Sprintf(" They are kept (up to %d) and sent once the server is upgraded.", limit)
	}
	return line + " " + h.link()
}

// endsWithServerUpgrade reports whether upgrading the server ends the hold. The others need a
// newer SDK, or the server's own configuration.
func (h *Hold) endsWithServerUpgrade() bool {
	switch h.Reason {
	case HoldBehind, HoldMissing, HoldNoCheck:
		return true
	default:
		return false
	}
}

func (h *Hold) facts() string {
	switch h.Reason {
	case HoldBehind:
		return fmt.Sprintf("this server serves %s minor %d, and %s %s needs minor %d or later", h.Package, h.Served, h.SDK, h.Version, h.Needed)
	case HoldMissing:
		return fmt.Sprintf("this server doesn't serve %s yet, and %s %s needs minor %d or later", h.Package, h.SDK, h.Version, h.Needed)
	case HoldNoCheck:
		return fmt.Sprintf("this server doesn't answer CheckCompatibility, so it is older than %s %s supports", h.SDK, h.Version)
	case HoldRemoved:
		return fmt.Sprintf("this server no longer serves %s; upgrade %s past %s", h.Package, h.SDK, h.Version)
	case HoldDisabled:
		return "this server has " + h.Package + " turned off"
	default: // HoldUnknown
		return fmt.Sprintf("this server marks %s with a status %s %s doesn't know; upgrade %s", h.Package, h.SDK, h.Version, h.SDK)
	}
}

// link is the SDK's anchor when a server upgrade ends the hold, else the package's.
func (h *Hold) link() string {
	if h.endsWithServerUpgrade() {
		return compatURL + h.SDK
	}
	return compatURL + h.Package
}

// Gate decides, from the server's latest CheckCompatibility answer, whether a package's
// operations run. Concurrent callers share one call, which runs on its own goroutine and
// context, so one caller's deadline never cancels it for the others. The gate runs no timers:
// a held queue's retry timer is what asks again, and an answer due for a refresh is refreshed
// in the background by the next operation.
type Gate struct {
	check   CheckFunc
	req     *protocolv1.CheckCompatibilityRequest
	sdk     string
	version string
	minors  map[string]int32
	timeout time.Duration
	log     Logger
	jitter  func(time.Duration) time.Duration

	// prefetched is set by the first Prefetch. Later ones read it before taking mu, so a Track
	// holds only its own queue's lock.
	prefetched atomic.Bool

	mu           sync.Mutex
	ans          *answer       // the latest answer, nil until the first
	answerAt     time.Time     // when it came
	recheckDelay time.Duration // its hold re-check delay, jittered once per answer
	lastErr      error         // the latest failure
	failures     uint64        // failures so far, numbering each
	warnedFail   uint64        // the last failure a queue warned about
	retryAt      time.Time     // when the failure backoff ends; zero after an answer
	backoff      time.Duration // the next failure's backoff, before jitter
	flight       *flight       // the call in progress
	closed       bool
}

// answer is one CheckCompatibility answer.
type answer struct {
	noCheck bool                           // CheckCompatibility answered Unimplemented
	pkgs    map[string]*protocolv1.Package // each package's first entry
}

// flight is one call. err and failure are set before done closes.
type flight struct {
	done    chan struct{}
	cancel  context.CancelFunc
	err     error  // the call's failure; nil when it landed an answer
	failure uint64 // the failure's number
}

// asker is who wants a decision, which decides when the gate asks first.
type asker int

const (
	askRead    asker = iota // Allow
	askSend                 // QueueGate.Ready
	askRecheck              // QueueGate.Recheck
	askFinal                // QueueGate.Final
)

// verdict is the gate's decision on one package, for one caller.
type verdict struct {
	err      error         // nil when the package runs, a *Hold, or the call's error
	retry    time.Duration // until the gate asks again; zero when the package runs
	served   int32         // the package's minor, when it runs
	warn     string        // a deprecation to warn about once per process
	warnFail bool          // err is a failure no queue has warned about yet
}

// NewGate builds a gate. It makes no call until an operation needs an answer.
func NewGate(cfg GateConfig) *Gate {
	return &Gate{
		check: cfg.Check,
		req: protocolv1.CheckCompatibilityRequest_builder{
			Sdk:            proto.String(cfg.SDK),
			SdkVersion:     proto.String(cfg.Version),
			RequiredMinors: maps.Clone(cfg.RequiredMinors),
		}.Build(),
		sdk:     cfg.SDK,
		version: cfg.Version,
		minors:  maps.Clone(cfg.RequiredMinors),
		timeout: cfg.Timeout,
		log:     cfg.Log,
		jitter:  jitter,
		backoff: firstBackoff,
	}
}

// jitter spreads d over plus or minus 20%.
func jitter(d time.Duration) time.Duration {
	return time.Duration(float64(d) * (0.8 + 0.4*rand.Float64())) //nolint:gosec // G404: jitter, not security
}

// Prefetch makes the first call in the background, once, so the first send finds an answer.
// Once it has run, it takes no lock.
func (g *Gate) Prefetch() {
	if g.prefetched.Load() {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed || g.prefetched.Swap(true) {
		return
	}
	if g.ans == nil && !time.Now().Before(g.retryAt) {
		g.startLocked()
	}
}

// Allow decides whether a read of pkg runs: nil, a *Hold, or the call's error while no answer
// is known. With no answer it asks and waits within ctx, failure backoff or not.
func (g *Gate) Allow(ctx context.Context, pkg string) error {
	v := g.decide(ctx, pkg, askRead)
	g.note(v)
	return v.err
}

// Queue returns pkg's gate for one batcher, whose items and cap its log lines name.
func (g *Gate) Queue(pkg string, items Items, limit int) *QueueGate {
	return &QueueGate{g: g, pkg: pkg, items: items, limit: limit}
}

// Close cancels the call in progress and waits for it until ctx ends. Prefetch and background
// refreshes stop; a read that needs an answer still asks.
func (g *Gate) Close(ctx context.Context) {
	g.mu.Lock()
	g.closed = true
	fl := g.flight
	g.mu.Unlock()
	if fl == nil {
		return
	}
	fl.cancel()
	select {
	case <-fl.done:
	case <-ctx.Done():
	}
}

// decide makes the decision on pkg, asking first when the caller must.
func (g *Gate) decide(ctx context.Context, pkg string, who asker) verdict {
	g.mu.Lock()
	fl := g.mustAskLocked(pkg, who)
	if fl == nil {
		defer g.mu.Unlock()
		return g.verdictLocked(pkg, who, nil)
	}
	g.mu.Unlock()
	select {
	case <-fl.done:
	case <-ctx.Done():
		return verdict{err: ctx.Err(), retry: g.jitter(firstBackoff)}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.verdictLocked(pkg, who, fl)
}

// mustAskLocked returns the call who waits for, or nil when it decides on what is known. A
// running answer that is due starts a refresh in the background instead.
func (g *Gate) mustAskLocked(pkg string, who asker) *flight {
	now := time.Now()
	switch {
	case who == askRecheck:
		// A send was answered Unimplemented, contradicting the answer it ran on.
		return g.startLocked()
	case g.ans == nil:
		// Only a queue's send waits out a failure backoff.
		if who == askSend && now.Before(g.retryAt) {
			return nil
		}
		return g.startLocked()
	case who == askFinal:
		return nil
	}
	hold, _, _, next := g.judgeLocked(pkg)
	switch {
	case now.Before(next):
		return nil
	case hold != nil:
		return g.startLocked()
	case !g.closed:
		g.startLocked()
	}
	return nil
}

// verdictLocked decides pkg for who, once the call it waited for, if any, has landed.
func (g *Gate) verdictLocked(pkg string, who asker, fl *flight) verdict {
	now := time.Now()
	switch {
	case fl != nil && fl.err != nil && (who == askRecheck || g.ans == nil):
		// A failed re-ask decides nothing, and with no answer a failure stops everything.
		return g.failedLocked(now, fl.err, fl.failure, who)
	case g.ans == nil:
		return g.failedLocked(now, g.lastErr, g.failures, who)
	}
	hold, served, warn, next := g.judgeLocked(pkg)
	if hold != nil {
		return verdict{err: hold, retry: max(next.Sub(now), 0)}
	}
	return verdict{served: served, warn: warn}
}

// failedLocked reports failure number n. A queue warns about each failure once.
func (g *Gate) failedLocked(now time.Time, err error, n uint64, who asker) verdict {
	v := verdict{err: err, retry: max(g.retryAt.Sub(now), 0)}
	if (who == askSend || who == askRecheck) && n > g.warnedFail {
		g.warnedFail = n
		v.warnFail = true
	}
	return v
}

// judgeLocked decides pkg on the latest answer, and says when that answer is asked about
// next: the hold's re-check or the refresh, or the failure backoff when a re-ask or refresh
// failed.
func (g *Gate) judgeLocked(pkg string) (hold *Hold, served int32, warn string, next time.Time) {
	hold, served, warn = g.judge(g.ans, pkg)
	next = g.answerAt.Add(refreshAfter)
	if hold != nil {
		next = g.answerAt.Add(g.recheckDelay)
	}
	if g.retryAt.After(next) {
		next = g.retryAt
	}
	return hold, served, warn, next
}

// judge decides pkg on answer a: a hold, or the minor it runs at and any deprecation warning.
// A package listed twice is judged on its first entry.
func (g *Gate) judge(a *answer, pkg string) (*Hold, int32, string) {
	h := &Hold{Package: pkg, Needed: g.minors[pkg], SDK: g.sdk, Version: g.version}
	if a.noCheck {
		h.Reason = HoldNoCheck
		return h, 0, ""
	}
	p, listed := a.pkgs[pkg]
	if !listed {
		h.Reason = HoldMissing
		return h, 0, ""
	}
	switch status := p.GetStatus(); status {
	case protocolv1.PackageStatus_PACKAGE_STATUS_SERVED, protocolv1.PackageStatus_PACKAGE_STATUS_DEPRECATED:
		if p.GetMinor() >= h.Needed {
			if status == protocolv1.PackageStatus_PACKAGE_STATUS_DEPRECATED {
				return nil, p.GetMinor(), g.deprecation(pkg, p.GetSunsetDate())
			}
			return nil, p.GetMinor(), ""
		}
		h.Reason, h.Served = HoldBehind, p.GetMinor()
	case protocolv1.PackageStatus_PACKAGE_STATUS_DISABLED:
		h.Reason = HoldDisabled
	case protocolv1.PackageStatus_PACKAGE_STATUS_REMOVED:
		h.Reason = HoldRemoved
	default: // PACKAGE_STATUS_UNSPECIFIED, or a status this release doesn't know
		h.Reason = HoldUnknown
	}
	return h, 0, ""
}

// deprecation is the warning for a deprecated package that still runs. A sunset date is the
// first day a pug release may stop serving it.
func (g *Gate) deprecation(pkg, sunset string) string {
	if sunset == "" {
		return "this server has deprecated " + pkg + "; upgrade " + g.sdk + ". " + compatURL + pkg
	}
	return "pug releases from " + sunset + " may stop serving " + pkg + "; upgrade " + g.sdk + ". " + compatURL + pkg
}

// note logs a verdict's warnings: a deprecation once per process, a failure once.
func (g *Gate) note(v verdict) {
	if v.warn != "" {
		if _, seen := warned.LoadOrStore(v.warn, struct{}{}); !seen {
			g.log.Warn(v.warn)
		}
	}
	if v.warnFail {
		g.log.Warn("CheckCompatibility failed; will retry", "err", v.err)
	}
}

// startLocked returns the call in progress, starting one when there is none.
func (g *Gate) startLocked() *flight {
	if g.flight != nil {
		return g.flight
	}
	ctx, cancel := context.WithTimeout(context.Background(), g.timeout)
	fl := &flight{done: make(chan struct{}), cancel: cancel}
	g.flight = fl
	go g.run(ctx, fl)
	return fl
}

// run makes the call and lands its result. A panic, such as one from a custom HTTP client's
// transport, lands as a failure: it must not take the process down, and its waiters must wake.
func (g *Gate) run(ctx context.Context, fl *flight) {
	var res *protocolv1.CheckCompatibilityResponse
	var err error
	defer func() {
		if r := recover(); r != nil {
			res, err = nil, connect.NewError(connect.CodeInternal, fmt.Errorf("CheckCompatibility panicked: %v", r))
		}
		fl.cancel()
		g.land(fl, res, err)
	}()
	res, err = g.check(ctx, g.req)
}

// land records a call's result, then wakes its waiters.
func (g *Gate) land(fl *flight, res *protocolv1.CheckCompatibilityResponse, err error) {
	defer close(fl.done)
	ans, failure := classify(res, err)
	now := time.Now()
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.flight == fl {
		g.flight = nil
	}
	if failure != nil {
		g.failures++
		fl.err, fl.failure = failure, g.failures
		g.lastErr = failure
		g.retryAt = now.Add(g.jitter(g.backoff))
		g.backoff = min(2*g.backoff, maxBackoff)
		return
	}
	g.ans, g.answerAt, g.recheckDelay = ans, now, g.jitter(recheckAfter)
	g.lastErr, g.retryAt, g.backoff = nil, time.Time{}, firstBackoff
}

// classify turns a call's result into an answer or a failure. Unimplemented, which is how a
// 404 arrives, is an answer: the server predates CheckCompatibility. A response with no
// packages is a failure.
func classify(res *protocolv1.CheckCompatibilityResponse, err error) (*answer, error) {
	if err != nil {
		if connect.CodeOf(err) == connect.CodeUnimplemented {
			return &answer{noCheck: true}, nil
		}
		return nil, err
	}
	pkgs := res.GetPackages()
	if len(pkgs) == 0 {
		return nil, connect.NewError(connect.CodeInternal, errors.New("CheckCompatibility answered with no packages"))
	}
	a := &answer{pkgs: make(map[string]*protocolv1.Package, len(pkgs))}
	for _, p := range pkgs {
		if _, seen := a.pkgs[p.GetName()]; !seen {
			a.pkgs[p.GetName()] = p
		}
	}
	return a, nil
}

// QueueGate is one batcher's view of the gate. It belongs to the batcher's sender goroutine.
// It logs a hold once, again when the facts change, and the hold's end.
type QueueGate struct {
	g       *Gate
	pkg     string
	items   Items
	limit   int
	holding string // the hold line logged last, until the hold ends
}

// Ready decides whether the queue sends now. While a hold or a failure stops it, retry is when
// the gate asks again: the hold's re-check, or the end of the failure backoff.
func (q *QueueGate) Ready(ctx context.Context) (retry time.Duration, hold error) {
	return q.report(q.g.decide(ctx, q.pkg, askSend))
}

// Recheck asks again at once, after a send was answered Unimplemented. A fresh hold keeps the
// items until retry; nil means the package runs, so the Unimplemented stands; the call's error
// keeps the items until retry, without touching the answer every other caller runs on.
func (q *QueueGate) Recheck(ctx context.Context) (retry time.Duration, hold error) {
	return q.report(q.g.decide(ctx, q.pkg, askRecheck))
}

// Final decides a closed queue's last flush on the answer it has. With no answer it asks once,
// joining a call in progress, failure backoff or not.
func (q *QueueGate) Final(ctx context.Context) error {
	v := q.g.decide(ctx, q.pkg, askFinal)
	q.g.note(v)
	return v.err
}

func (q *QueueGate) report(v verdict) (time.Duration, error) {
	q.g.note(v)
	if h, ok := errors.AsType[*Hold](v.err); ok {
		if line := h.Holding(q.items, q.limit); line != q.holding {
			q.g.log.Error(line)
			q.holding = line
		}
	} else if v.err == nil && q.holding != "" {
		q.g.log.Info(fmt.Sprintf("the server now serves %s minor %d; sending held %s.", q.pkg, v.served, q.items.Many))
		q.holding = ""
	}
	return v.retry, v.err
}
