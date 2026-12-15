package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
	"github.com/lightwebinc/bheader/chain"
	"github.com/lightwebinc/bheader/source"
	"github.com/lightwebinc/bheader/tracker"
	"github.com/lightwebinc/overlay-bridge/headers"
	"github.com/lightwebinc/teranode-bridge/lanes"
)

// headerStats is what the metrics and the stats line read of the header
// chain, whichever kind it is.
type headerStats interface {
	Stats() headers.Stats
	WarmStats() headers.WarmStats
}

// headerChain is the header chain as the rest of the bridge uses it: a tail
// from an anchor (-header-anchor), or the whole chain (-header-source).
type headerChain struct {
	// handle takes a header off the lane.
	handle lanes.Handler
	// tracker is what the bridge's own verification asks.
	tracker chaintracker.ChainTracker
	stats   headerStats
	// store answers the read API when routes is nil.
	store  *headers.Store
	routes http.Handler
	// failed is closed when the chain's storage fails; nil for a tail.
	failed <-chan struct{}
	close  func()
	// wait returns when the chain has caught up with its sources or the
	// wait for that is over; nil for a tail, which has nothing to wait for.
	// The lane's headers are taken from the moment the chain is built.
	wait func(context.Context) error
}

// buildHeaders opens the chain and waits for it, as a caller with no lane
// to start in between does.
func buildHeaders(ctx context.Context, c config, log *slog.Logger) (*headerChain, error) {
	hc, err := openHeaders(ctx, c, log)
	if err != nil || hc.wait == nil {
		return hc, err
	}
	if err := hc.wait(ctx); err != nil {
		hc.close()
		return nil, err
	}
	return hc, nil
}

// openHeaders opens the chain and returns at once: its handle takes the
// lane's headers from then on, and wait says when it may be asked.
func openHeaders(ctx context.Context, c config, log *slog.Logger) (*headerChain, error) {
	if c.headerSource != "" {
		return buildFull(ctx, c, log)
	}
	store, err := buildStore(ctx, c, log)
	if err != nil {
		return nil, err
	}
	tracker := headers.NewTracker(store)
	warmStore(ctx, c, store, log)
	return &headerChain{
		handle: headerHandler(store, tracker), tracker: tracker, stats: store, store: store, close: func() {},
	}, nil
}

// headerProfile is the network of the whole chain. It is always said: a
// network is never guessed from another flag, because a chain held to a
// regression-test chain's rules takes any header at all.
func headerProfile(c config) (*chain.Params, error) {
	switch c.headerNetwork {
	case "main":
		return chain.Mainnet(), nil
	case "test":
		return chain.Testnet(), nil
	case "regtest":
		return headers.Regtest(), nil
	case "":
		return nil, errors.New("-header-source needs -header-network: main, test, regtest, or the path of a private chain's profile")
	}
	data, err := os.ReadFile(c.headerNetwork) //nolint:gosec // the operator's file
	if err != nil {
		return nil, fmt.Errorf("-header-network is main, test, regtest, or a profile's path: %w", err)
	}
	return chain.Custom(data)
}

// unreadHeaderFlags names what the whole chain does not read, for each such
// flag an operator set to something other than its default.
func unreadHeaderFlags(c config) []string {
	var out []string
	if c.headerAnchor != "" {
		out = append(out, "-header-anchor is asked for nothing: the sources bring every header")
	}
	if c.headerMinBits != defaultHeaderMinBits {
		out = append(out, "-header-min-bits is not read: the network's own rules decide a header's target")
	}
	if c.headerWindow != 0 {
		out = append(out, "-header-window is not read: the whole chain is kept")
	}
	if c.headerWarm != headers.DefaultWarmDepth {
		out = append(out, "-header-warm is not read: there is no anchor to warm from")
	}
	if c.headerWarmWorkers != defaultHeaderWarmWorkers {
		out = append(out, "-header-warm-workers is not read: there is no anchor to warm from")
	}
	return out
}

// headerSources reads -header-source: a comma list of kind=URL.
func headerSources(list string) ([]source.Source, error) {
	var out []source.Source
	seen := map[string]int{}
	for _, s := range splitList(list) {
		kind, url, ok := strings.Cut(s, "=")
		if !ok || (!strings.HasPrefix(url, "http://") && !strings.HasPrefix(url, "https://")) {
			return nil, fmt.Errorf("-header-source %q: want kind=URL with an http or https URL", s)
		}
		seen[kind]++
		label := kind
		if seen[kind] > 1 {
			label = fmt.Sprintf("%s-%d", kind, seen[kind])
		}
		switch kind {
		case "bulk":
			out = append(out, &source.Bulk{Label: label, Base: url})
		case "chaintracks":
			out = append(out, &source.Chaintracks{Label: label, Base: url})
		default:
			return nil, fmt.Errorf("-header-source %q: the kinds are bulk and chaintracks", s)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("-header-source names no source")
	}
	// Bulk files are read once. A header the lane then misses is one nothing
	// would ever bring, and the chain would stop at it without a word.
	if seen["chaintracks"] == 0 {
		return nil, errors.New("-header-source needs at least one chaintracks source: bulk files are read once and cannot bring a header the lane missed")
	}
	return out, nil
}

// The gate's times. They are variables so a test need not wait them out.
var (
	// claimStale is how long a followed source's claim may stand above a
	// tip that does not move before the claim is set aside: a source that
	// has the header it claims gives it within a poll, so a claim nothing
	// backs for this long is a broken or lying source, not a chain to wait
	// for.
	claimStale = 10 * time.Minute
	// gateWarnEvery is how often a chain still held says so.
	gateWarnEvery = time.Minute
	// sourceBackoffMax bounds the wait before a stopped source is started
	// again.
	sourceBackoffMax = time.Minute
)

// gate decides what the followed sources claim, setting aside a claim that
// nothing backs.
type gate struct {
	followed []string          // the sources that are followed, sorted
	aside    map[string]uint32 // source -> the claim set aside
	// doubted is when a source's claim was first set aside, failedAt when
	// a source began to fail: such a claim is remembered for claimStale
	// and no longer. A doubt ends when the chain reaches the claim.
	doubted, failedAt map[string]time.Time
	tip               uint32
	moved             time.Time // when the tip last moved, or the gate began
}

func newGate(now time.Time, followed []string) *gate {
	f := append([]string(nil), followed...)
	sort.Strings(f)
	return &gate{followed: f, aside: map[string]uint32{}, doubted: map[string]time.Time{}, failedAt: map[string]time.Time{}, moved: now}
}

// gateView is one reading of the followed sources.
type gateView struct {
	// claimed is the greatest height a source claims that counts: it last
	// worked and is not set aside. by is that source.
	claimed uint32
	by      string
	// known is the greatest height a followed source last claimed. The
	// claim of a source that failed or was set aside counts for claimStale
	// after that and then no longer: a source that died claiming a block
	// it never gave does not leave "cannot say" standing for good.
	known uint32
	// pending are the sources that have not reported yet: their first
	// pass is still running.
	pending []string
	// noClaim are the sources that reported and claim no height.
	noClaim []string
	// failedAhead is set when a source that last failed had claimed more
	// than the chain holds.
	failedAhead bool
	// dropped are the sources set aside in this reading, aside all that
	// are set aside, failed the errors of those that last failed.
	dropped, aside, failed []string
}

// caughtUp reports whether a chain at tip has reached what its sources
// claim. A source that failed after claiming more may only have missed a
// poll: until the wait for the lanes is over, its claim keeps the chain
// shut.
func (v gateView) caughtUp(tip uint32, waited bool) bool {
	return len(v.pending) == 0 && v.by != "" && tip >= v.claimed && (waited || !v.failedAhead)
}

// read is what the sources that are followed say.
//
// A source is set aside when the tip has stood still for claimStale under a
// claim above it, or under a source that says nothing. It counts again as
// soon as the tip moves: being set aside is a fresh full stall every time,
// so a chain that is moving toward a claim is never opened short of it.
func (g *gate) read(st tracker.Stats, now time.Time) gateView {
	if st.Tip.Height != g.tip {
		g.tip, g.moved = st.Tip.Height, now
		clear(g.aside)
	}
	stalled := now.Sub(g.moved) >= claimStale
	var v gateView
	for _, name := range g.followed {
		s, seen := st.Sources[name]
		if seen && s.Err != "" {
			delete(g.aside, name)
			if _, was := g.failedAt[name]; !was {
				g.failedAt[name] = now
			}
			if now.Sub(g.failedAt[name]) < claimStale && s.Claimed > v.known {
				v.known = s.Claimed
			}
			if s.Claimed > st.Tip.Height {
				v.failedAhead = true
			}
			failed := name + ": " + s.Err
			v.failed = append(v.failed, failed)
			continue
		}
		delete(g.failedAt, name)
		if seen && s.Claimed <= st.Tip.Height {
			delete(g.doubted, name)
		}
		if at, doubt := g.doubted[name]; seen && s.Claimed > v.known && (!doubt || now.Sub(at) < claimStale) {
			v.known = s.Claimed
		}
		// A source that has reported nothing is in its first pass.
		silent := !seen
		if seen && s.Claimed == 0 {
			// It reported and names no height: it has no claim to wait
			// for, and none that backs the chain either.
			delete(g.aside, name)
			v.noClaim = append(v.noClaim, name)
			continue
		}
		if !silent && s.Claimed <= st.Tip.Height {
			delete(g.aside, name)
			if s.Claimed >= v.claimed {
				v.claimed, v.by = s.Claimed, name
			}
			continue
		}
		what := fmt.Sprintf("%s (claims %d)", name, s.Claimed)
		if silent {
			what = name + " (has not said how far the chain goes)"
		}
		if _, out := g.aside[name]; out {
			g.aside[name] = s.Claimed
			v.aside = append(v.aside, what)
			continue
		}
		if stalled {
			g.aside[name] = s.Claimed
			if _, was := g.doubted[name]; !was {
				g.doubted[name] = now
			}
			v.dropped = append(v.dropped, what)
			v.aside = append(v.aside, what)
			continue
		}
		if silent {
			v.pending = append(v.pending, name)
			continue
		}
		if s.Claimed >= v.claimed {
			v.claimed, v.by = s.Claimed, name
		}
	}
	return v
}

// buildFull opens the whole chain and starts its sources. The chain answers
// nothing above its tip (503 on the read API but for a height it holds, an
// error to the bridge's own verification)
// until it has reached the height a source it follows claims: a chain that
// is behind would answer "no such header" for a block that exists. It waits
// for that up to -header-warm-timeout before the lanes open; past it the
// bridge starts, still answering nothing, and opens when the chain gets
// there, however long that takes. Only when every followed source failed or
// was set aside does it go on from what it holds, and says so; a height
// above the tip is then still "cannot say" while a source last claimed more.
func buildFull(ctx context.Context, c config, log *slog.Logger) (*headerChain, error) {
	params, err := headerProfile(c)
	if err != nil {
		return nil, err
	}
	srcs, err := headerSources(c.headerSource)
	if err != nil {
		return nil, err
	}
	full, err := headers.NewFull(headers.FullOptions{Params: params, Dir: c.headerDir, Log: log})
	if err != nil {
		return nil, fmt.Errorf("open the header chain: %w", err)
	}
	full.Hold(true)
	t := full.Tracker()
	log.Info("header chain opened", "network", params.Name, "height", t.Tip().Height, "dir", c.headerDir, "sources", len(srcs))
	for _, w := range unreadHeaderFlags(c) {
		log.Warn("with -header-source: " + w)
	}
	// The sources stop before the chain is closed, so none offers a header
	// to a chain that has let its file go.
	sctx, stop := context.WithCancel(ctx)
	var running sync.WaitGroup
	for _, s := range srcs {
		running.Add(1)
		go func() {
			defer running.Done()
			runSource(sctx, s, t, log)
		}()
	}
	shut := func() {
		stop()
		running.Wait()
		_ = full.Close()
	}

	// The gate runs for the life of the bridge: it opens the chain once,
	// and goes on saying how far the sources claim the chain goes.
	start := time.Now()
	var followed []string
	for _, s := range srcs {
		if _, once := s.(*source.Bulk); !once {
			followed = append(followed, s.Name())
		}
	}
	g := newGate(start, followed)
	opened := make(chan struct{})
	gave := make(chan struct{}) // closed when the wait for the lanes is over
	running.Add(1)
	go func() {
		defer running.Done()
		tick := time.NewTicker(50 * time.Millisecond)
		defer tick.Stop()
		held, warned, warnedAhead := true, time.Time{}, time.Time{}
		for {
			now := time.Now()
			st := t.Stats()
			v := g.read(st, now)
			full.SetClaimed(v.claimed)
			full.SetKnown(v.known)
			for _, d := range v.dropped {
				log.Warn("a header source is set aside until the chain moves: the chain has not moved toward what it claims", "source", d, "height", st.Tip.Height, "for", claimStale)
			}
			waited := false
			select {
			case <-gave:
				waited = true
			default:
			}
			failed := strings.Join(v.failed, "; ")
			switch {
			case !held:
			case st.Ready && v.caughtUp(st.Tip.Height, waited):
				full.Hold(false)
				held = false
				attrs := []any{"height", st.Tip.Height, "claimed", v.claimed, "took", now.Sub(start).Round(time.Millisecond)}
				if failed != "" {
					attrs = append(attrs, "sources_failed", failed)
				}
				if len(v.aside) > 0 {
					attrs = append(attrs, "sources_set_aside", strings.Join(v.aside, "; "))
				}
				log.Info("header chain caught up with its sources", attrs...)
				close(opened)
			case st.Ready && waited && v.by == "" && len(v.pending) == 0:
				// Every followed source failed or was set aside: nobody
				// says how far the chain goes, or nobody who said so
				// backed it. What is held was checked; it is answered,
				// and may be behind.
				full.Hold(false)
				held = false
				msg := "NO HEADER SOURCE ANSWERED"
				switch {
				case len(v.aside) > 0:
					msg = "NO HEADER SOURCE BACKS WHAT IT CLAIMS"
				case len(v.noClaim) > 0:
					msg = "NO HEADER SOURCE SAYS HOW FAR THE CHAIN GOES"
				}
				log.Warn(msg+": the bridge answers from the chain it holds, which may be behind; a height above its tip is not answered while a source last claimed more; the lane and the sources go on",
					"height", st.Tip.Height, "last_claimed", v.known, "sources_failed", failed, "sources_set_aside", strings.Join(v.aside, "; "), "sources_no_claim", strings.Join(v.noClaim, "; "), "waited", now.Sub(start).Round(time.Millisecond))
				close(opened)
			case waited && now.Sub(warned) >= gateWarnEvery:
				warned = now
				log.Warn("header chain still behind its sources: the read API answers 503 above the tip and nothing is verified until it has caught up",
					"height", st.Tip.Height, "claimed", v.claimed, "claimed_by", v.by, "sources_pending", strings.Join(v.pending, "; "),
					"past_last_checkpoint", st.Ready, "sources_failed", failed, "sources_set_aside", strings.Join(v.aside, "; "))
			}
			if full.LaneAhead() && now.Sub(warnedAhead) >= gateWarnEvery {
				warnedAhead = now
				log.Warn("THE HEADER LANE IS AHEAD OF THE CHAIN: it brings headers with valid work that do not connect, so a block may have been missed; the tip stays until a header source gives it back; /healthz answers 503 and a height above the tip is not answered",
					"height", st.Tip.Height, "sources_failed", failed)
			}
			select {
			case <-sctx.Done():
				return
			case <-tick.C:
			}
			if !held {
				tick.Reset(time.Second)
			}
		}
	}()
	// The wait for the lanes is counted from when it begins, as before the
	// chain was opened ahead of the engines' topic wait.
	wait := func(ctx context.Context) error {
		deadline := time.NewTimer(c.headerWarmTimeout)
		defer deadline.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-opened:
		case <-deadline.C:
			close(gave)
			// One more look: the gate says why it is shut, or opens on a
			// chain no source spoke for.
			select {
			case <-opened:
			case <-time.After(200 * time.Millisecond):
			}
		}
		return nil
	}
	return &headerChain{
		wait: wait,
		handle: func(ctx context.Context, hdr []byte) error {
			err := full.Handle(ctx, hdr)
			if errors.Is(err, headers.ErrProofOfWork) || errors.Is(err, headers.ErrHeaderSize) {
				return fmt.Errorf("%w: %v", lanes.ErrReject, err)
			}
			return err
		},
		tracker: full, stats: full, routes: full.Handler(Version), failed: t.Failed(),
		close: shut,
	}, nil
}

// runSource runs one source for the life of the bridge. A source that is
// followed and stops is started again, after a wait that doubles up to
// sourceBackoffMax; what stopped it is in /v1/sources until it works again.
// Bulk files are read once, and are not read again.
func runSource(ctx context.Context, s source.Source, t *tracker.Tracker, log *slog.Logger) {
	_, once := s.(*source.Bulk)
	wait := time.Second
	for {
		began := time.Now()
		err := s.Run(ctx, t)
		if ctx.Err() != nil {
			return
		}
		if once {
			if err != nil {
				log.Warn("a header source stopped", "source", s.Name(), "err", err)
			}
			return
		}
		if err == nil {
			err = errors.New("the source stopped")
		}
		if time.Since(began) > sourceBackoffMax {
			wait = time.Second
		}
		t.Report(s.Name(), 0, fmt.Errorf("stopped, starting again in %s: %w", wait, err))
		log.Warn("a header source stopped: starting it again", "source", s.Name(), "err", err, "in", wait)
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		if wait *= 2; wait > sourceBackoffMax {
			wait = sourceBackoffMax
		}
	}
}

// watchStore ends the bridge when the chain's storage fails: a chain that
// cannot say what it holds takes no header and answers nothing, and
// whatever runs the bridge starts it again on a chain it reads and checks
// afresh.
func watchStore(ctx context.Context, failed <-chan struct{}) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-failed:
		return errors.New("header chain: storage failed")
	}
}
