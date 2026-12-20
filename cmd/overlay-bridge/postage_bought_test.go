package main

import (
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
// A purchase older than boughtKeep is forgotten.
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
	var fresh, old interest.TopicID
	fresh[0], old[0] = 1, 2
	bought := time.Now().Add(-100 * time.Second)
	b := open()
	if err := b.state.recordBought(fresh, bought, "sheet-a"); err != nil {
		t.Fatal(err)
	}
	if err := b.state.recordBought(old, time.Now().Add(-boughtKeep-time.Hour), "sheet-b"); err != nil {
		t.Fatal(err)
	}
	b.unlock()

	b = open()
	t.Cleanup(b.unlock)
	p := b.bought[fresh]
	if p == nil || p.at.Unix() != bought.Unix() || p.sheet != "sheet-a" || p.inFlight {
		t.Fatalf("restored purchase %+v, want bought at %v from sheet-a", p, bought)
	}
	if b.bought[old] != nil {
		t.Fatal("a purchase older than boughtKeep was restored")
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
