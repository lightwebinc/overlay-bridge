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
}

func buildHeaders(ctx context.Context, c config, log *slog.Logger) (*headerChain, error) {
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

// followed reads what the sources that are followed say: the greatest
// height one of them last claimed without an error, and the errors of the
// rest.
func followed(st tracker.Stats) (claimed uint32, failed []string) {
	for name, s := range st.Sources {
		if !strings.HasPrefix(name, "chaintracks") {
			continue
		}
		if s.Err != "" {
			failed = append(failed, name+": "+s.Err)
			continue
		}
		if s.Claimed > claimed {
			claimed = s.Claimed
		}
	}
	sort.Strings(failed)
	return claimed, failed
}

// buildFull opens the whole chain and starts its sources. The chain answers
// nothing (503 on the read API, an error to the bridge's own verification)
// until it has reached the height a source it follows claims: a chain that
// is behind would answer "no such header" for a block that exists. It waits
// for that up to -header-warm-timeout before the lanes open; past it the
// bridge starts, still answering nothing, and opens when the chain gets
// there. Only when no source answered at all does it go on from what it
// holds, and says so.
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
			if err := s.Run(sctx, t); err != nil && sctx.Err() == nil {
				log.Warn("a header source stopped", "source", s.Name(), "err", err)
			}
		}()
	}
	shut := func() {
		stop()
		running.Wait()
		_ = full.Close()
	}

	start := time.Now()
	// reached reports whether the chain holds what a followed source claims.
	reached := func() (tracker.Stats, uint32, []string, bool) {
		st := t.Stats()
		claimed, failed := followed(st)
		return st, claimed, failed, st.Ready && claimed > 0 && st.Tip.Height >= claimed
	}
	open := func(st tracker.Stats, claimed uint32, failed []string) {
		full.Hold(false)
		attrs := []any{"height", st.Tip.Height, "claimed", claimed, "took", time.Since(start).Round(time.Millisecond)}
		if len(failed) > 0 {
			attrs = append(attrs, "sources_failed", strings.Join(failed, "; "))
		}
		log.Info("header chain caught up with its sources", attrs...)
	}
	deadline := time.NewTimer(c.headerWarmTimeout)
	defer deadline.Stop()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
wait:
	for {
		st, claimed, failed, ok := reached()
		if ok {
			open(st, claimed, failed)
			break
		}
		select {
		case <-ctx.Done():
			shut()
			return nil, ctx.Err()
		case <-deadline.C:
			if claimed == 0 && st.Ready {
				// Nobody said how far the chain goes. What is held was
				// checked; it is answered, and may be behind.
				full.Hold(false)
				log.Warn("NO HEADER SOURCE ANSWERED: the bridge answers from the chain it holds, which may be behind; the lane and the sources go on",
					"height", st.Tip.Height, "sources_failed", strings.Join(failed, "; "), "waited", c.headerWarmTimeout)
				break wait
			}
			log.Warn("header chain still behind its sources: the read API answers 503 and nothing is verified until it has caught up",
				"height", st.Tip.Height, "claimed", claimed, "past_last_checkpoint", st.Ready, "sources_failed", strings.Join(failed, "; "))
			running.Add(1)
			go func() {
				defer running.Done()
				tick := time.NewTicker(250 * time.Millisecond)
				defer tick.Stop()
				for {
					select {
					case <-sctx.Done():
						return
					case <-tick.C:
					}
					if st, claimed, failed, ok := reached(); ok {
						open(st, claimed, failed)
						return
					}
				}
			}()
			break wait
		case <-tick.C:
		}
	}
	return &headerChain{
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
