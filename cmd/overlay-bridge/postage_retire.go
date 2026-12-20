package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/lightwebinc/bcommon/funding"
	"github.com/lightwebinc/bcommon/producer"
)

// A withdrawal retires the home's sheets first, so that it leaves no coin
// behind in stamps. Every sheet is closed: no further stamp of it is used,
// the one in use and the ones minted ahead included, and a bridge started
// on the home afterwards mints a new sheet. A closed sheet is reclaimed
// like one used up: at once when no stamp of it was ever used, and once
// the period of its last used stamp and reclaimMargin are past otherwise,
// since an edge may still hold a topic by that stamp. The reclaims are
// waited for, and the withdrawal then takes their coin with the pool's.
// What cannot come back yet is said, with the time to run again.

// retireWait is how long a withdrawal waits for its reclaims to mine, and
// retireEvery how often it asks.
var (
	retireWait  = 10 * time.Minute
	retireEvery = 5 * time.Second
)

// retireHome closes every sheet of the home and takes back what coin of
// their stamps can come back now. It never fails the withdrawal: what it
// could not do is said on out, and the pool is paid out all the same.
func (b *buyer) retireHome(ctx context.Context, out io.Writer) {
	keys := b.state.keys()
	for _, key := range keys {
		held, err := b.heldSheets(ctx, key, out)
		if err != nil {
			_, _ = fmt.Fprintf(out, "stamps: %v; their coin stays on the chain under this home's key\n", err)
			continue
		}
		n, err := b.state.closeAll(key, held)
		if err != nil {
			_, _ = fmt.Fprintf(out, "stamps: cannot record the sheets as closed: %v\n", err)
			continue
		}
		if n > 0 {
			_, _ = fmt.Fprintf(out, "closed %d sheet(s) of stamps: a bridge started on this home mints a new one\n", n)
		}
	}
	b.mu.Lock()
	before := b.reclaimed
	b.mu.Unlock()
	deadline := time.Now().Add(retireWait)
	for {
		busy := false
		for _, key := range keys {
			now := b.now()
			b.reclaimKey(ctx, key, now)
			if b.state.reclaiming(key) != nil ||
				(len(b.state.reclaimable(key, now.Add(-reclaimMargin))) > 0 && !now.Before(b.reclaimHeld[key])) {
				busy = true
			}
		}
		if !busy || ctx.Err() != nil || time.Now().After(deadline) {
			break
		}
		select {
		case <-ctx.Done():
		case <-time.After(retireEvery):
		}
	}
	b.mu.Lock()
	back := b.reclaimed - before
	b.mu.Unlock()
	if back > 0 {
		_, _ = fmt.Fprintf(out, "the stamps of %d sheet(s) are back in the pool\n", back)
	}
	for _, key := range keys {
		if r := b.state.reclaiming(key); r != nil {
			_, _ = fmt.Fprintf(out, "a reclaim of %d sat in stamps has not mined yet: its coin is taken into the pool by the next run on this home\n", r.Sats)
		}
		_, sats, err := parseSheetKey(key)
		if err != nil {
			continue
		}
		now := b.now()
		if n, value, at := b.state.waiting(key, sats, now.Add(-reclaimMargin)); n > 0 {
			_, _ = fmt.Fprintf(out, "%d sheet(s) holding %d sat in stamps cannot come back yet: a stamp of each may still hold a topic at an edge; run the withdrawal again after %s\n",
				n, value, at.Add(reclaimMargin).UTC().Format(time.RFC3339))
		}
		if b.state.reclaiming(key) == nil && len(b.state.reclaimable(key, now.Add(-reclaimMargin))) > 0 {
			_, _ = fmt.Fprintf(out, "stamps that could not be reclaimed in this run stay on the chain under this home's key: run the withdrawal again\n")
		}
	}
}

// heldSheets settles a door's sheets signed and not yet used, and returns
// the mined ones, which only the pending records name.
func (b *buyer) heldSheets(ctx context.Context, key string, out io.Writer) ([]funding.Tree, error) {
	pend := b.state.pending(key)
	if len(pend) == 0 {
		return nil, nil
	}
	doorKey, sats, err := parseSheetKey(key)
	if err != nil {
		return nil, err
	}
	tr, _, _, err := b.treesFor(doorKey, sats)
	if err != nil {
		return nil, err
	}
	var held []funding.Tree
	for _, p := range pend {
		// A sheet the node holds and has not mined is waited for, but not
		// for the hour a running bridge gives it.
		_, _ = fmt.Fprintf(out, "asking after sheet %s, signed and not yet used\n", p.Tree.Txid)
		rctx, cancel := context.WithTimeout(ctx, retireWait)
		r, err := tr.Recover(rctx, p.Tree, p.Coin)
		cancel()
		if errors.Is(err, producer.ErrPublish) {
			err = nil
		}
		if err != nil {
			_, _ = fmt.Fprintf(out, "sheet %s is not mined yet, or the chain view could not answer (%v): run the withdrawal again for its coin\n", p.Tree.Txid, err)
			continue
		}
		switch r.Outcome {
		case producer.TreeHeld:
			held = append(held, r.Tree)
		case producer.TreeAdopted:
			// Now the current sheet: closed with the rest.
		case producer.CoinSpent:
			_ = b.state.dropPending(key, p.Tree.Txid)
		case producer.CoinReturned:
			// It never reached the chain and its coin is in the pool; a
			// record asked about again by the next run does no harm.
			_ = b.state.returned(key, p.Tree.Txid)
		}
	}
	return held, nil
}

// closeAll records that no further stamp of a door's sheets is used: the
// sheets it knows and held, the mined sheets its pending records name,
// which become sheets of its own. It returns how many it closed. A closed
// sheet keeps the end of its last used stamp's period; one never used is
// free at once.
func (s *postageState) closeAll(d string, held []funding.Tree) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.door(d)
	n := 0
	for i := range held {
		t := held[i]
		r.Trees = producer.Index(r.Trees, &t)
		r.Pending = slices.DeleteFunc(r.Pending, func(p pendingTree) bool { return p.Tree.Txid == t.Txid })
	}
	if r.Current != nil {
		r.Trees = producer.Index(r.Trees, r.Current)
	}
	for i := range r.Trees {
		t := &r.Trees[i]
		if t.Count == 0 || t.Next >= t.Count || slices.Contains(r.Reclaimed, t.Txid) {
			continue
		}
		t.Next = t.Count
		r.close(t.Txid)
		n++
	}
	if r.Current != nil {
		r.Current.Next = r.Current.Count
	}
	// Saved even when nothing was closed: a state from before reclaims
	// keeps the free times its load gave it, so they are not a day ahead
	// again at every run.
	return n, s.save()
}

// close gives a sheet closed before its stamps ran out a FreeAt of its
// own: the end of its last used stamp's period when it has one, and none
// to wait for otherwise. Without one, a later start would take it for a
// sheet recorded before reclaims and hold it for reclaimLegacyPeriod.
func (r *doorRecord) close(txid string) {
	if r.FreeAt == nil {
		r.FreeAt = map[string]int64{}
	}
	if _, ok := r.FreeAt[txid]; !ok {
		r.FreeAt[txid] = 0
	}
}

// waiting are a door's closed sheets whose last period has not ended
// before by: how many, the value of their stamps, and when the last of
// them is free.
func (s *postageState) waiting(d string, sats uint64, by time.Time) (int, uint64, time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.door(d)
	n, value, last := 0, uint64(0), int64(0)
	for _, t := range r.Trees {
		at := r.FreeAt[t.Txid]
		if t.Count == 0 || t.Next < t.Count || slices.Contains(r.Reclaimed, t.Txid) || at <= by.Unix() {
			continue
		}
		if r.Reclaim != nil && slices.Contains(r.Reclaim.Sheets, t.Txid) {
			continue
		}
		n++
		value += uint64(t.Count) * sats
		last = max(last, at)
	}
	return n, value, time.Unix(last, 0)
}
