package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
	"github.com/bsv-blockchain/go-sdk/wallet"

	"github.com/lightwebinc/bcommon/door"
	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/bcommon/interestsig"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/shard-common/interest"
	"github.com/lightwebinc/shard-common/objfmt"
)

// lockedTracker is a goldentest.Tracker the sheets' roots are added to while
// the door reads it.
type lockedTracker struct {
	mu sync.Mutex
	t  goldentest.Tracker
}

func (l *lockedTracker) add(height uint32, root string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.t.Roots[height] = root
}

func (l *lockedTracker) CurrentHeight(ctx context.Context) (uint32, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.t.CurrentHeight(ctx)
}

func (l *lockedTracker) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, height uint32) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.t.IsValidRootForHeight(ctx, root, height)
}

type memSeen map[postage.Outpoint][32]byte

func (s memSeen) Lookup(o postage.Outpoint) ([32]byte, bool) { c, ok := s[o]; return c, ok }
func (s memSeen) Add(o postage.Outpoint, c [32]byte, _ uint32) error {
	s[o] = c
	return nil
}
func (memSeen) Sync() error   { return nil }
func (memSeen) Floor() uint32 { return 0 }

func newSeen() postage.Seen { return memSeen{} }

// usedSeen holds every stamp used by another carrier already.
type usedSeen struct{ memSeen }

func (usedSeen) Lookup(postage.Outpoint) ([32]byte, bool) { return [32]byte{1}, true }

// edgeDoor is an edge's authorizer reduced to a door: a signed sender buys
// topics past its quota with stamps, as the edge's terminus does.
type edgeDoor struct {
	d       *door.Door
	objects atomic.Int64  // sheets handed over
	floor   atomic.Uint64 // when set, the floor the terms offer in place of the door's

	mu      sync.Mutex
	answers []interest.Status // answers to the next sheets, in place of the door's
}

func (e *edgeDoor) Verify(_ string, _ netip.AddrPort, signed, sig []byte) ([]byte, bool) {
	if sig == nil {
		return nil, false
	}
	key, err := interestsig.Verify(signed, sig)
	return key, err == nil
}

func (e *edgeDoor) Admit(principal string, key []byte, topic interest.TopicID, proof []byte) interest.Status {
	if len(key) == 0 {
		return interest.StatusUnsupported
	}
	return interest.Status(e.d.Admit(principal, key, topic, proof))
}

func (e *edgeDoor) Object(principal string, key []byte, kind byte, object []byte) interest.Status {
	e.objects.Add(1)
	e.mu.Lock()
	if len(e.answers) > 0 {
		st := e.answers[0]
		e.answers = e.answers[1:]
		e.mu.Unlock()
		return st
	}
	e.mu.Unlock()
	return interest.Status(e.d.Object(principal, key, kind, object))
}

// answer makes the door answer the next sheets handed over so, without
// looking at them.
func (e *edgeDoor) answer(sts ...interest.Status) {
	e.mu.Lock()
	e.answers = append(e.answers, sts...)
	e.mu.Unlock()
}

func (e *edgeDoor) Terms(principal string) []byte {
	raw := e.d.Terms(principal)
	if f := e.floor.Load(); f != 0 {
		t, err := door.ParseTerms(raw)
		if err != nil {
			panic(err)
		}
		t.Floor = f
		return t.Bytes()
	}
	return raw
}

// postageEdge is a running edge with a door, its clock, and the chain its
// sheets are mined on.
type postageEdge struct {
	rcv     *interest.Receiver
	addr    string
	cfg     interest.ReceiverConfig
	stop    func()
	newDoor func() *door.Door
	auth    *edgeDoor
	tracker *lockedTracker
	offset  atomic.Int64 // added to the door's clock

	mu        sync.Mutex
	sheetSats []uint64 // each sheet's stamp value, in the order minted
}

func startPostageEdge(t *testing.T, quota int, seen func() postage.Seen) *postageEdge {
	t.Helper()
	doorKey, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{9}, 32))
	dw, err := wallet.NewCompletedProtoWallet(doorKey)
	if err != nil {
		t.Fatal(err)
	}
	e := &postageEdge{tracker: &lockedTracker{t: goldentest.Tracker{Roots: map[uint32]string{}, Tip: 300}}}
	e.newDoor = func() *door.Door {
		v := &postage.Verifier{Headers: e.tracker, Policy: postage.Policy{MinValue: 100,
			To: postage.WalletBinder(dw, "edge.test"), Seen: seen()}}
		d, err := door.New(door.Config{Verifier: v, Door: doorKey.PubKey(), Period: time.Hour, Renew: 10 * time.Minute,
			Now: func() time.Time { return time.Now().Add(time.Duration(e.offset.Load())) }})
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	e.auth = &edgeDoor{d: e.newDoor()}
	// A lifetime of three seconds: a refresh every second, so the door is
	// asked again soon after its clock moves.
	e.cfg = interest.ReceiverConfig{
		Policy: &edgePolicy{quota: quota}, Authorizer: e.auth,
		Lifetimes: interest.Lifetimes{Min: 3, Default: 3, Max: 3},
	}
	e.rcv, e.addr, e.stop = startReceiver(t, e.cfg)
	return e
}

// restart starts the edge's receiver again on its address, with its door
// as it was: the bridge meets a new session, and asks for the terms again.
func (e *postageEdge) restart(t *testing.T) {
	t.Helper()
	e.stop()
	ua, err := net.ResolveUDPAddr("udp", e.addr)
	if err != nil {
		t.Fatal(err)
	}
	e.rcv, _, e.stop = startReceiverAt(t, e.cfg, ua)
}

// forget restarts the edge with a door of its own key that holds nothing:
// no grant and no sheet, as a door that restarted, or let its sheets go.
func (e *postageEdge) forget(t *testing.T) {
	t.Helper()
	e.stop()
	e.auth.d = e.newDoor()
	ua, err := net.ResolveUDPAddr("udp", e.addr)
	if err != nil {
		t.Fatal(err)
	}
	e.rcv, _, e.stop = startReceiverAt(t, e.cfg, ua)
}

// startPostageBridge runs an announcer with a postage home whose sheets are
// mined on the edge's chain at once.
func startPostageBridge(t *testing.T, e *postageEdge, names []string, logs *syncBuffer, tune ...func(*buyer)) (a *announcer, funded, offset *atomic.Int64) {
	t.Helper()
	a, err := newAnnouncer(config{
		interestUpstream: e.addr, interestBind: "[::1]:0", interestLabel: "postage-test",
		postageHome: filepath.Join(t.TempDir(), "home"), postageSettle: "arc:https://arc.invalid",
		postageChain: "woc:test", postageSheet: 4,
	}, names, e.tracker, slog.New(slog.NewTextHandler(logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.postage.unlock)
	funded = &atomic.Int64{}
	height := uint32(290)
	a.postage.fund = func(_ context.Context, lock *script.Script, sats uint64, count int) (*transaction.Transaction, *transaction.MerklePath, uint32, error) {
		funded.Add(1)
		// A sheet minted ahead is funded on a goroutine of its own.
		e.mu.Lock()
		e.sheetSats = append(e.sheetSats, sats)
		height++
		height := height
		e.mu.Unlock()
		nowhere := chainhash.Hash(bytes.Repeat([]byte{byte(height)}, 32))
		sheet := transaction.NewTransaction()
		sheet.AddInput(&transaction.TransactionInput{SourceTXID: &nowhere, UnlockingScript: &script.Script{},
			SequenceNumber: transaction.MaxTxInSequenceNum})
		for range count {
			sheet.AddOutput(&transaction.TransactionOutput{Satoshis: sats, LockingScript: lock})
		}
		goldentest.Proven(sheet, height)
		e.tracker.add(height, sheet.TxID().String())
		return sheet, sheet.MerklePath, height, nil
	}
	a.watchEvery = 20 * time.Millisecond
	a.postage.every = 20 * time.Millisecond
	// No least gap: what keeps one stamp to a topic here is the carrier in
	// flight until the edge answers.
	a.postage.gap = 0
	offset = &atomic.Int64{}
	a.postage.now = func() time.Time { return time.Now().Add(time.Duration(offset.Load())) }
	a.postage.retryMin, a.postage.retryMax = 100*time.Millisecond, 400*time.Millisecond
	for _, f := range tune {
		f(a.postage)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("serve: %v", err)
		}
	})
	return a, funded, offset
}

func eventually(t *testing.T, what string, logs *syncBuffer, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("%s did not happen:\n%s", what, logs.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func tid(n string) interest.TopicID { return interest.TopicID(objfmt.TopicID(n)) }

// The quota covers one topic; the bridge buys the other two with one stamp
// each, from one sheet handed over once. Refreshes buy nothing more. When
// the stamps' period nears its end, each topic is renewed once.
func TestPostageBuysPastTheQuota(t *testing.T) {
	e := startPostageEdge(t, 1, newSeen)
	var logs syncBuffer
	names := []string{"tm_a", "tm_b", "tm_c"}
	a, funded, _ := startPostageBridge(t, e, names, &logs)

	eventually(t, "every topic live", &logs, func() bool { return len(e.rcv.Live("consumer")) == 3 })
	m := gather(t, a)
	if m["overlay_bridge_interest_postage_total/stamp"] != 2 || m["overlay_bridge_interest_postage_total/sheet"] != 1 {
		t.Fatalf("postage: %v", m)
	}
	// Several refreshes: nothing more is bought.
	time.Sleep(2500 * time.Millisecond)
	m = gather(t, a)
	if m["overlay_bridge_interest_postage_total/stamp"] != 2 || m["overlay_bridge_interest_postage_total/sheet"] != 1 {
		t.Fatalf("bought more on refresh: %v\n%s", m, logs.String())
	}
	if n := funded.Load(); n != 1 {
		t.Errorf("%d sheets minted, want 1", n)
	}
	if n := e.auth.objects.Load(); n != 1 {
		t.Errorf("the edge took %d sheets, want 1", n)
	}
	for _, ps := range e.rcv.PrincipalStats() {
		if ps.Principal == "consumer" && ps.Bought != 2 {
			t.Errorf("bought %d at the edge, want 2", ps.Bought)
		}
	}
	if m["overlay_bridge_interest_topics/ok"] != 3 {
		t.Errorf("topics ok = %v, want 3", m["overlay_bridge_interest_topics/ok"])
	}
	if got := perTopic(&logs, names); len(got) != 2 || got["tm_a"]+got["tm_b"]+got["tm_c"] != 2 {
		t.Fatalf("stamps by topic %v, want one each for two topics", got)
	}
	st := a.postage.state
	st.mu.Lock()
	kept := len(st.Bought)
	st.mu.Unlock()
	if kept != 2 {
		t.Errorf("%d purchases kept for a restart, want 2", kept)
	}
}

// perTopic counts the stamps bought for each topic, from the log.
func perTopic(logs *syncBuffer, names []string) map[string]int {
	out := map[string]int{}
	for _, l := range strings.Split(logs.String(), "\n") {
		if strings.Contains(l, "topic bought with a stamp") {
			for _, n := range names {
				if strings.Contains(l, "topic="+n+" ") {
					out[n]++
				}
			}
		}
	}
	return out
}

// A topic is renewed once when the edge says its stamp's period ends soon,
// and once when the period has nearly run on this bridge's clock, whether
// the edge says so or not.
func TestPostageRenews(t *testing.T) {
	e := startPostageEdge(t, 0, newSeen)
	var logs syncBuffer
	names := []string{"tm_a", "tm_b"}
	a, funded, offset := startPostageBridge(t, e, names, &logs)
	stamps := func() float64 { return gather(t, a)["overlay_bridge_interest_postage_total/stamp"] }
	eventually(t, "every topic live", &logs, func() bool { return len(e.rcv.Live("consumer")) == 2 })
	if n := stamps(); n != 2 {
		t.Fatalf("%v stamps, want 2", n)
	}

	// Fifty-five minutes on at the door: the period ends within its renewal
	// window. The edge says so when it next hears the records, here on the
	// replay after it forgot this bridge.
	e.offset.Store(int64(55 * time.Minute))
	e.rcv.DropPrincipal("consumer")
	eventually(t, "renewal on the edge's word", &logs, func() bool { return stamps() == 4 })
	eventually(t, "renewed topics served", &logs, func() bool {
		m := gather(t, a)
		return m["overlay_bridge_interest_topics/ok"] == 2 && len(e.rcv.Live("consumer")) == 2
	})
	time.Sleep(2500 * time.Millisecond)
	if n := stamps(); n != 4 {
		t.Fatalf("%v stamps after the renewal settled, want 4:\n%s", n, logs.String())
	}
	if !strings.Contains(logs.String(), "ends soon; buying the next") {
		t.Errorf("the renewal was not said:\n%s", logs.String())
	}

	// An hour on at the bridge: nine tenths of the period since the last
	// stamps, so each topic is renewed though the edge has said nothing.
	offset.Store(int64(time.Hour))
	eventually(t, "renewal on the bridge's clock", &logs, func() bool { return stamps() == 6 })
	time.Sleep(2500 * time.Millisecond)
	m := gather(t, a)
	if m["overlay_bridge_interest_postage_total/stamp"] != 6 || m["overlay_bridge_interest_postage_total/sheet"] != 2 {
		t.Fatalf("after the renewals: %v\n%s", m, logs.String())
	}
	if n := funded.Load(); n != 2 {
		t.Errorf("%d sheets minted for 6 stamps of 4 a sheet, want 2", n)
	}
	for _, n := range names {
		if c := perTopic(&logs, names)[n]; c != 3 {
			t.Errorf("%s: %d stamps, want 3", n, c)
		}
	}
	if !e.rcv.IsLive("consumer", tid("tm_a")) || !e.rcv.IsLive("consumer", tid("tm_b")) {
		t.Errorf("live after the renewals: %v", e.rcv.Live("consumer"))
	}
}

// A stamp the door refuses is said once and not bought again.
func TestPostageRefusedDoesNotLoop(t *testing.T) {
	// The door holds every stamp used by another carrier already.
	e := startPostageEdge(t, 0, func() postage.Seen { return usedSeen{memSeen{}} })
	var logs syncBuffer
	a, _, _ := startPostageBridge(t, e, []string{"tm_refused"}, &logs)
	eventually(t, "a refusal", &logs, func() bool { return a.client.Status(tid("tm_refused")) == interest.StatusProofRefused })
	time.Sleep(3 * time.Second)
	m := gather(t, a)
	if m["overlay_bridge_interest_postage_total/stamp"] != 1 {
		t.Fatalf("stamps %v after a refusal, want 1:\n%s", m["overlay_bridge_interest_postage_total/stamp"], logs.String())
	}
	if n := strings.Count(logs.String(), "refused the stamp"); n != 1 {
		t.Errorf("the refusal was said %d times, want once:\n%s", n, logs.String())
	}
	if e.rcv.IsLive("consumer", tid("tm_refused")) {
		t.Error("a refused topic is live")
	}
}

func TestPostageFlags(t *testing.T) {
	base := func(f func(*config)) config {
		c := config{interestUpstream: "[::1]:8729", interestBind: "[::]:0", interestLabel: "t",
			postageHome: t.TempDir(), postageSettle: "arc:https://arc.invalid", postageChain: "woc:test", postageSheet: defaultSheet}
		f(&c)
		return c
	}
	cases := map[string]config{
		"-postage-settle, -postage-chain needs -postage-home": {interestBind: "[::]:0", postageSettle: "arc:https://x.invalid", postageChain: "woc:test"},
		"-postage-sheet needs -postage-home":                  {interestUpstream: "[::1]:8729", interestBind: "[::]:0", postageSheet: 5},
		"-postage-host-id needs -postage-home":                {interestUpstream: "[::1]:8729", interestBind: "[::]:0", postageHostID: "c1"},
		"-postage-ahead needs -postage-home":                  {interestUpstream: "[::1]:8729", interestBind: "[::]:0", postageAhead: 3},
		"-postage-ahead -2":                                   base(func(c *config) { c.postageAhead = -2 }),
		"-postage-ahead 1024":                                 base(func(c *config) { c.postageAhead = 1024 }),
		"mutually exclusive":                                  base(func(c *config) { c.interestKeyFile = "/nonexistent" }),
		"needs -interest-upstream":                            base(func(c *config) { c.interestUpstream = "" }),
		"exactly one -interest-upstream":                      base(func(c *config) { c.interestUpstream = "[::1]:8729,[::1]:8730" }),
		"needs -postage-settle":                               base(func(c *config) { c.postageSettle = "" }),
		"needs -postage-chain":                                base(func(c *config) { c.postageChain = "" }),
		"-postage-sheet 0":                                    base(func(c *config) { c.postageSheet = 0 }),
		"-postage-sheet 1024":                                 base(func(c *config) { c.postageSheet = 1024 }),
		`-postage-settle "nonsense"`:                          base(func(c *config) { c.postageSettle = "nonsense" }),
		`-postage-chain "nonsense"`:                           base(func(c *config) { c.postageChain = "nonsense" }),
		"needs -postage-headers":                              base(func(*config) {}), // no chain of the bridge's own
	}
	tr := &goldentest.Tracker{Roots: map[uint32]string{}}
	for want, c := range cases {
		var tracker chaintracker.ChainTracker = tr
		if want == "needs -postage-headers" {
			tracker = nil
		}
		if _, err := newAnnouncer(c, []string{"tm_a"}, tracker, slog.Default()); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: error %v", want, err)
		}
	}
	// Without -postage-home and its flags nothing changes.
	if a, err := newAnnouncer(config{interestUpstream: "[::1]:8729", interestBind: "[::]:0", interestLabel: "t", postageSheet: defaultSheet},
		[]string{"tm_a"}, nil, slog.Default()); err != nil || a.postage != nil {
		t.Fatalf("postage off: %v %v", a, err)
	}
	// A home is created on first use and opened after; its identity signs.
	home := filepath.Join(t.TempDir(), "home")
	c := base(func(c *config) { c.postageHome = home })
	a, err := newAnnouncer(c, []string{"tm_a"}, tr, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	id := a.postage.sg.IdentityHex()
	a.postage.unlock()
	b, err := newAnnouncer(c, []string{"tm_a"}, tr, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	if b.postage.sg.IdentityHex() != id {
		t.Fatalf("the home's identity changed: %s, then %s", id, b.postage.sg.IdentityHex())
	}
	// A second process (here, a second open) is refused while one holds it.
	if _, err := newAnnouncer(c, []string{"tm_a"}, tr, slog.Default()); err == nil || !strings.Contains(err.Error(), "in use") {
		t.Fatalf("a home in use opened twice: %v", err)
	}
	b.postage.unlock()
	// An identity others can read is refused, as an interest key file is.
	if err := os.Chmod(filepath.Join(home, "identity.json"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := newAnnouncer(c, []string{"tm_a"}, tr, slog.Default()); err == nil || !strings.Contains(err.Error(), "readable by others") {
		t.Fatalf("an identity readable by others: %v", err)
	}
	// The lease names the host by -postage-host-id when it is set.
	other := filepath.Join(t.TempDir(), "home")
	if _, _, unlock, _, err := openPostageHome(other, "container-1"); err != nil {
		t.Fatal(err)
	} else {
		unlock()
	}
	if _, _, _, _, err := openPostageHome(other, "container-2"); err == nil {
		t.Fatal("a home leased to another host id opened")
	}
}

// The door's floor rises between two purchases: the next stamp comes from a
// new sheet at the new floor, not from the sheet whose stamps it would refuse.
func TestPostageFloorRise(t *testing.T) {
	e := startPostageEdge(t, 0, newSeen)
	var logs syncBuffer
	a, funded, _ := startPostageBridge(t, e, []string{"tm_a"}, &logs)
	eventually(t, "the first topic live", &logs, func() bool { return e.rcv.IsLive("consumer", tid("tm_a")) })

	// The edge offers 200 sat from now; the bridge reads the terms again
	// when it meets a new session, here after the edge restarts.
	e.auth.floor.Store(200)
	e.restart(t)
	eventually(t, "the new terms", &logs, func() bool {
		ups := a.client.Upstreams()
		tm, err := door.ParseTerms(ups[0].Terms)
		return err == nil && tm.Floor == 200
	})
	a.update([]string{"tm_a", "tm_b"})
	eventually(t, "the second topic live", &logs, func() bool { return e.rcv.IsLive("consumer", tid("tm_b")) })
	if n := funded.Load(); n != 2 {
		t.Fatalf("%d sheets minted, want 2", n)
	}
	e.mu.Lock()
	sats := slices.Clone(e.sheetSats)
	e.mu.Unlock()
	if !slices.Equal(sats, []uint64{100, 200}) {
		t.Fatalf("sheets of %v sat stamps, want [100 200]", sats)
	}
	var line string
	for _, l := range strings.Split(logs.String(), "\n") {
		if strings.Contains(l, "topic bought with a stamp") && strings.Contains(l, "topic=tm_b ") {
			line = l
		}
	}
	if !strings.Contains(line, "stamp=0 ") || !strings.Contains(line, "sats=200") {
		t.Fatalf("tm_b was not bought with the first stamp of a 200 sat sheet: %q", line)
	}
	if got := gather(t, a)["overlay_bridge_interest_postage_total/sheet"]; got != 2 {
		t.Errorf("sheets handed over %v, want 2\n%s", got, logs.String())
	}
}

// handed counts the hand-overs of a sheet, from the log.
func handed(logs *syncBuffer, sheet string) int {
	return strings.Count(logs.String(), "sheet of stamps handed to the edge\" sheet="+sheet)
}

// sheetOf is the sheet the last stamp bought for a topic is on, from the
// log.
func sheetOf(logs *syncBuffer, topic string) string {
	sheet := ""
	for _, l := range strings.Split(logs.String(), "\n") {
		if strings.Contains(l, "topic bought with a stamp") && strings.Contains(l, "topic="+topic+" ") {
			_, rest, _ := strings.Cut(l, "sheet=")
			sheet, _, _ = strings.Cut(rest, " ")
		}
	}
	return sheet
}

// A sheet the edge refuses is retired: the topic is bought from a new one.
func TestPostageSheetRefused(t *testing.T) {
	e := startPostageEdge(t, 0, newSeen)
	e.auth.answer(interest.StatusProofRefused)
	var logs syncBuffer
	_, funded, _ := startPostageBridge(t, e, []string{"tm_a"}, &logs)
	eventually(t, "the topic live", &logs, func() bool { return e.rcv.IsLive("consumer", tid("tm_a")) })
	if n := funded.Load(); n != 2 {
		t.Errorf("%d sheets minted, want 2 (the refused one, then a new one)", n)
	}
	if !strings.Contains(logs.String(), "refused this bridge's sheet of stamps; a new sheet is bought") {
		t.Errorf("the refusal was not said:\n%s", logs.String())
	}
}

// A sheet the edge cannot take yet is handed over again, and the topic is
// bought from it: no new sheet.
func TestPostageSheetUnknownRetried(t *testing.T) {
	e := startPostageEdge(t, 0, newSeen)
	e.auth.answer(interest.StatusProofUnknown)
	var logs syncBuffer
	_, funded, _ := startPostageBridge(t, e, []string{"tm_a"}, &logs)
	eventually(t, "the topic live", &logs, func() bool { return e.rcv.IsLive("consumer", tid("tm_a")) })
	if n := funded.Load(); n != 1 {
		t.Errorf("%d sheets minted, want 1", n)
	}
	if n := handed(&logs, sheetOf(&logs, "tm_a")); n != 2 {
		t.Errorf("the sheet was handed over %d times, want 2:\n%s", n, logs.String())
	}
}

// The edge restarts holding nothing. The client hands over only the last
// sheet again, so the topic on the earlier sheet is answered ProofUnknown:
// its sheet is handed over again and the same carrier holds the topic once
// more. No stamp is bought for it.
func TestPostageDoorForgetsSheets(t *testing.T) {
	e := startPostageEdge(t, 0, newSeen)
	var logs syncBuffer
	a, funded, _ := startPostageBridge(t, e, []string{"tm_a"}, &logs, func(b *buyer) {
		b.count = 1          // a sheet a topic
		b.settle = time.Hour // no renewal for the new session here
	})
	eventually(t, "tm_a live", &logs, func() bool { return e.rcv.IsLive("consumer", tid("tm_a")) })
	a.update([]string{"tm_a", "tm_b"})
	eventually(t, "tm_b live", &logs, func() bool { return e.rcv.IsLive("consumer", tid("tm_b")) })
	first := sheetOf(&logs, "tm_a")
	if n := funded.Load(); n != 2 || first == sheetOf(&logs, "tm_b") {
		t.Fatalf("%d sheets, tm_a on %s, tm_b on %s; want one each", n, first, sheetOf(&logs, "tm_b"))
	}

	e.forget(t)
	eventually(t, "both live again", &logs, func() bool {
		return e.rcv.IsLive("consumer", tid("tm_a")) && e.rcv.IsLive("consumer", tid("tm_b"))
	})
	if got := gather(t, a)["overlay_bridge_interest_postage_total/stamp"]; got != 2 {
		t.Errorf("%v stamps, want 2: no stamp is bought for a sheet the edge forgot", got)
	}
	if n := handed(&logs, first); n != 2 {
		t.Errorf("tm_a's sheet was handed over %d times, want 2:\n%s", n, logs.String())
	}
}

// An edge that restarts loses its grants and keeps its record of stamps
// used: it refuses the carrier it took before, and the bridge buys once.
func TestPostageRenewsAfterRestart(t *testing.T) {
	log := newSeen()
	e := startPostageEdge(t, 0, func() postage.Seen { return log })
	var logs syncBuffer
	a, _, _ := startPostageBridge(t, e, []string{"tm_a"}, &logs, func(b *buyer) { b.settle = 100 * time.Millisecond })
	stamps := func() float64 { return gather(t, a)["overlay_bridge_interest_postage_total/stamp"] }
	eventually(t, "tm_a live", &logs, func() bool { return e.rcv.IsLive("consumer", tid("tm_a")) })
	e.forget(t)
	eventually(t, "the renewal", &logs, func() bool { return stamps() == 2 })
	eventually(t, "tm_a live again", &logs, func() bool { return e.rcv.IsLive("consumer", tid("tm_a")) })
	time.Sleep(time.Second)
	if n := stamps(); n != 2 {
		t.Errorf("%v stamps, want 2", n)
	}
}

// A new session that serves a bought topic without a stamp (here on a grant
// the door kept) costs no stamp, and the topic is marked free.
func TestPostageNoStampWhenServedAfterRestart(t *testing.T) {
	e := startPostageEdge(t, 0, newSeen)
	var logs syncBuffer
	a, _, _ := startPostageBridge(t, e, []string{"tm_a"}, &logs, func(b *buyer) { b.settle = 100 * time.Millisecond })
	stamps := func() float64 { return gather(t, a)["overlay_bridge_interest_postage_total/stamp"] }
	eventually(t, "tm_a live", &logs, func() bool { return e.rcv.IsLive("consumer", tid("tm_a")) })
	e.restart(t)
	eventually(t, "tm_a live again", &logs, func() bool { return e.rcv.IsLive("consumer", tid("tm_a")) })
	time.Sleep(1500 * time.Millisecond)
	if n := stamps(); n != 1 {
		t.Errorf("%v stamps, want 1", n)
	}
	a.postage.mu.Lock()
	p := a.postage.bought[tid("tm_a")]
	free := p != nil && p.free
	a.postage.mu.Unlock()
	if !free {
		t.Error("a topic served without a stamp is not marked free")
	}
}

// After a restart, wanted buys for a topic the edge asks a stamp for and
// marks free one the edge serves in a free slot, which no timed renewal
// then buys for.
func TestPostageWantedAfterRestart(t *testing.T) {
	now := time.Now()
	free, asked, ending := tid("tm_free"), tid("tm_asked"), tid("tm_ending")
	b := &buyer{gap: time.Minute, bought: map[interest.TopicID]*purchase{}, sheetInfo: map[string]*sheetInfo{}}
	for _, id := range []interest.TopicID{free, asked, ending} {
		b.bought[id] = &purchase{at: now.Add(-2 * time.Minute), renewNow: true}
	}
	sts := map[interest.TopicID]interest.Status{
		free: interest.StatusOK, asked: interest.StatusProofRequired, ending: interest.StatusProofEnding,
	}
	got := b.wanted(sts, now, 0, true)
	if len(got) != 2 || !slices.Contains(got, asked) || !slices.Contains(got, ending) {
		t.Fatalf("wanted %v, want the asked and the ending", got)
	}
	if p := b.bought[free]; p == nil || !p.free {
		t.Fatal("the topic in a free slot is not marked free")
	}
	// Later, with a renewal period: the free topic is not renewed.
	if got := b.wanted(map[interest.TopicID]interest.Status{free: interest.StatusOK}, now.Add(time.Hour), time.Minute, true); len(got) != 0 {
		t.Fatalf("wanted %v for a topic in a free slot", got)
	}
	// A free topic whose period the edge says ends soon is bought.
	if got := b.wanted(map[interest.TopicID]interest.Status{free: interest.StatusProofEnding}, now.Add(time.Hour), time.Minute, true); len(got) != 1 {
		t.Fatalf("wanted %v for a free topic whose period ends", got)
	}
	// An answer from the old session made it look free; the new session
	// refuses the carrier: a stamp is bought.
	if got := b.wanted(map[interest.TopicID]interest.Status{free: interest.StatusProofRefused}, now.Add(time.Hour), time.Minute, true); len(got) != 1 {
		t.Fatalf("wanted %v after a refusal of a free topic", got)
	}
}

// The timed renewal renews only a topic the edge holds on its stamp.
func TestPostageTimedRenewalOnlyWhenHeld(t *testing.T) {
	e := startPostageEdge(t, 0, newSeen)
	var logs syncBuffer
	a, _, offset := startPostageBridge(t, e, []string{"tm_a"}, &logs)
	stamps := func() float64 { return gather(t, a)["overlay_bridge_interest_postage_total/stamp"] }
	eventually(t, "tm_a served", &logs, func() bool { return gather(t, a)["overlay_bridge_interest_topics/ok"] == 1 })
	for _, st := range []interest.Status{interest.StatusProofRefused, interest.StatusOutsideBound, interest.StatusNotServed} {
		a.onStatus(tid("tm_a"), st)
		offset.Add(int64(time.Hour))
		time.Sleep(300 * time.Millisecond)
		if n := stamps(); n != 1 {
			t.Fatalf("answer %v: %v stamps, want 1\n%s", st, n, logs.String())
		}
	}
}

// A sheet the chain will not take is not signed again on every step: each
// failure doubles the wait before the next purchase, and the bridge goes on
// trying.
func TestPostageFailedSheetBacksOff(t *testing.T) {
	e := startPostageEdge(t, 0, newSeen)
	var logs syncBuffer
	var tries atomic.Int64
	startPostageBridge(t, e, []string{"tm_a"}, &logs, func(b *buyer) {
		b.fund = func(context.Context, *script.Script, uint64, int) (*transaction.Transaction, *transaction.MerklePath, uint32, error) {
			tries.Add(1)
			return nil, nil, 0, errors.New("the chain refused the sheet")
		}
	})
	eventually(t, "a first try", &logs, func() bool { return tries.Load() > 0 })
	time.Sleep(1500 * time.Millisecond)
	// Steps every 20 ms; waits of 100, 200, 400, 400 ms between tries.
	if n := tries.Load(); n < 2 || n > 8 {
		t.Fatalf("%d sheets tried in 1.5 s, want 2 to 8:\n%s", n, logs.String())
	}
}
