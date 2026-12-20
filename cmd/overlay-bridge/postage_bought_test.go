package main

import (
	"encoding/hex"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/shard-common/interest"
)

// A purchase is kept in the home's state, so a bridge started again on the
// home renews a topic at 9/10 of its period, as the run that bought it
// would have, and not only once the edge asks at the stamp's end (R173).
// Only a purchase still in its period is restored: one whose period ended
// may sit in a free slot of the quota by now, and renewing it on the clock
// would buy a stamp the edge does not ask for (R179). A record with no end,
// from an earlier version, is dropped.
func TestPostageRestartRenewsOnItsOwnClock(t *testing.T) {
	home := filepath.Join(t.TempDir(), "home")
	open := func() *buyer {
		tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 300}
		b, err := newBuyer(config{
			postageHome: home, postageSettle: "arc:https://arc.invalid", postageChain: "woc:test", postageSheet: 4,
		}, tr, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	var fresh, ended, legacy interest.TopicID
	fresh[0], ended[0], legacy[0] = 1, 2, 3
	bought := time.Now().Add(-100 * time.Second)
	b := open()
	if err := b.state.recordBought(ended, time.Now().Add(-5*time.Minute), time.Now().Add(-200*time.Second), "sheet-b"); err != nil {
		t.Fatal(err)
	}
	if err := b.state.recordBought(fresh, bought, bought.Add(2*time.Minute), "sheet-a"); err != nil {
		t.Fatal(err)
	}
	// Recording drops a purchase whose period has ended.
	b.state.mu.Lock()
	_, kept := b.state.Bought[hex.EncodeToString(ended[:])]
	b.state.Bought[hex.EncodeToString(legacy[:])] = boughtRecord{At: bought.Unix(), Sheet: "sheet-c"}
	err := b.state.save()
	b.state.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if kept {
		t.Fatal("recording a purchase kept one whose period had ended")
	}
	b.unlock()

	b = open()
	t.Cleanup(b.unlock)
	p := b.bought[fresh]
	if p == nil || p.at.Unix() != bought.Unix() || p.sheet != "sheet-a" || p.inFlight {
		t.Fatalf("restored purchase %+v, want bought at %v from sheet-a", p, bought)
	}
	if b.bought[ended] != nil || b.bought[legacy] != nil {
		t.Fatal("a purchase whose period ended, or with no end, was restored")
	}
	sts := map[interest.TopicID]interest.Status{fresh: interest.StatusOK}
	renew := 108 * time.Second // 9/10 of a 2 min period
	if got := b.wanted(sts, bought.Add(renew-time.Second), renew, true); len(got) != 0 {
		t.Fatalf("renewed %v before 9/10 of the period", got)
	}
	if got := b.wanted(sts, bought.Add(renew), renew, true); len(got) != 1 || got[0] != fresh {
		t.Fatalf("wanted %v at 9/10 of the period, want the restored topic", got)
	}
}
