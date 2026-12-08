package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
	"github.com/lightwebinc/bheader/chain"
	"github.com/lightwebinc/bheader/source"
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

// headerProfile is the network of the whole chain. A regression-test chain
// needs no flag of its own: the floor an operator already set says so.
func headerProfile(c config) (*chain.Params, error) {
	switch c.headerNetwork {
	case "main":
		return chain.Mainnet(), nil
	case "test":
		return chain.Testnet(), nil
	case "":
		if c.headerMinBits == 0x207fffff {
			return headers.Regtest(), nil
		}
		return nil, errors.New("-header-source needs -header-network (main, test, or a profile's path) unless -header-min-bits is 0x207fffff, a regression-test chain")
	}
	data, err := os.ReadFile(c.headerNetwork) //nolint:gosec // the operator's file
	if err != nil {
		return nil, fmt.Errorf("-header-network is main, test, or a profile's path: %w", err)
	}
	return chain.Custom(data)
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
	return out, nil
}

// buildFull opens the whole chain, starts its sources, and waits (no longer
// than -header-warm-timeout) until it has what a source says there is, so
// the lanes open on a chain that can place the headers they deliver.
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
	t := full.Tracker()
	log.Info("header chain opened", "network", params.Name, "height", t.Tip().Height, "dir", c.headerDir, "sources", len(srcs))
	if c.headerAnchor != "" {
		log.Info("-header-anchor is not asked for anything: the whole chain is kept (-header-source)")
	}
	// The sources stop before the chain is closed, so none offers a header
	// to a chain that has let its file go.
	sctx, stop := context.WithCancel(ctx)
	var running sync.WaitGroup
	var left atomic.Int64
	left.Store(int64(len(srcs)))
	for _, s := range srcs {
		running.Add(1)
		go func() {
			defer running.Done()
			defer left.Add(-1)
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
	deadline := time.NewTimer(c.headerWarmTimeout)
	defer deadline.Stop()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
wait:
	for {
		st := t.Stats()
		var claimed uint32
		for name, s := range st.Sources {
			if name != headers.LaneSource && s.Claimed > claimed {
				claimed = s.Claimed
			}
		}
		// Caught up to what a followed source says there is; or every
		// source has given what it had (bulk files alone).
		if (st.Ready && claimed > 0 && st.Tip.Height >= claimed) || left.Load() == 0 {
			log.Info("header chain caught up", "height", st.Tip.Height, "ready", st.Ready, "took", time.Since(start).Round(time.Millisecond))
			break
		}
		select {
		case <-ctx.Done():
			shut()
			return nil, ctx.Err()
		case <-deadline.C:
			log.Warn("header chain not caught up; the bridge starts with what it has, and the sources go on", "height", st.Tip.Height, "claimed", claimed, "ready", st.Ready)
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
