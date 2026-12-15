package headers

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/lightwebinc/bheader/chain"
	"github.com/lightwebinc/bheader/tracker"
)

// regtestChain mines n headers on top of prev, ten minutes apart from at.
// seed varies the roots, so two calls from one parent make two branches.
func regtestChain(tb testing.TB, prev chain.Header, n int, seed byte) [][]byte {
	tb.Helper()
	limit, err := chain.Target(0x207fffff)
	if err != nil {
		tb.Fatal(err)
	}
	out := make([][]byte, 0, n)
	parent, at := prev.Hash(), prev.Time()
	for i := range n {
		var h chain.Header
		binary.LittleEndian.PutUint32(h[0:4], 0x20000000)
		copy(h[4:36], parent[:])
		h[36], h[37] = seed, 1
		binary.LittleEndian.PutUint32(h[38:42], uint32(i))
		at += 600
		binary.LittleEndian.PutUint32(h[68:72], at)
		binary.LittleEndian.PutUint32(h[72:76], 0x207fffff)
		for nonce := uint32(0); ; nonce++ {
			binary.LittleEndian.PutUint32(h[76:80], nonce)
			if chain.Meets(h.Hash(), limit) {
				break
			}
		}
		parent = h.Hash()
		out = append(out, append([]byte(nil), h[:]...))
	}
	return out
}

func newFull(tb testing.TB, dir string) *Full {
	tb.Helper()
	f, err := NewFull(FullOptions{Params: Regtest(), Dir: dir})
	if err != nil {
		tb.Fatal(err)
	}
	return f
}

func hashOf(hdr []byte) chain.Hash {
	h := chain.Header(hdr)
	return h.Hash()
}

func rootOf(hdr []byte) *chainhash.Hash {
	var r chainhash.Hash
	copy(r[:], hdr[36:68])
	return &r
}

func getJSON(t *testing.T, url string, want int) map[string]any {
	t.Helper()
	resp, err := http.Get(url) //nolint:noctx // a test server
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != want {
		t.Fatalf("%s: status %d, want %d", url, resp.StatusCode, want)
	}
	var v map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&v)
	return v
}

// The lane proposes, the chain holds what passed, and the routes a Store
// serves answer from it.
func TestFullTakesTheLaneAndAnswers(t *testing.T) {
	ctx := context.Background()
	f := newFull(t, "")
	defer func() { _ = f.Close() }()
	hs := regtestChain(t, Regtest().Genesis, 5, 1)
	for i, h := range hs {
		if err := f.Handle(ctx, h); err != nil {
			t.Fatalf("header %d: %v", i+1, err)
		}
	}
	if err := f.Handle(ctx, hs[2]); err != nil {
		t.Fatalf("a header delivered again: %v", err)
	}
	if h, _ := f.CurrentHeight(ctx); h != 5 {
		t.Fatalf("height %d", h)
	}
	if ok, err := f.IsValidRootForHeight(ctx, rootOf(hs[2]), 3); err != nil || !ok {
		t.Fatalf("the root at 3: %v, %v", ok, err)
	}
	if ok, err := f.IsValidRootForHeight(ctx, rootOf(hs[3]), 3); err != nil || ok {
		t.Fatalf("another height's root, below the tip: %v, %v", ok, err)
	}
	// At the tip and the block below it a root that does not match may be
	// a branch about to win; above the tip the header has not come. Neither
	// is a refusal.
	for _, h := range []uint32{4, 5, 6, 99} {
		ok, err := f.IsValidRootForHeight(ctx, rootOf(hs[2]), h)
		var ny interface{ NotYet() bool }
		if ok || !errors.Is(err, ErrNotYet) || !errors.As(err, &ny) || !ny.NotYet() {
			t.Fatalf("a root that does not match at %d: %v, %v", h, ok, err)
		}
	}
	if ok, err := f.IsValidRootForHeight(ctx, rootOf(hs[4]), 5); err != nil || !ok {
		t.Fatalf("the tip's own root: %v, %v", ok, err)
	}

	srv := httptest.NewServer((&API{Routes: f.Handler("test")}).Handler())
	defer srv.Close()
	tip := hashOf(hs[4]).String()
	if v := getJSON(t, srv.URL+"/v1/tip", 200); v["hash"] != tip || v["height"] != float64(5) || v["known"] != true {
		t.Fatalf("tip %v", v)
	}
	if v := getJSON(t, srv.URL+"/v1/root/3", 200); v["merkleRoot"] != rootOf(hs[2]).String() || v["height"] != float64(3) || v["known"] != true {
		t.Fatalf("root %v", v)
	}
	getJSON(t, srv.URL+"/v1/root/99", 404)
	if v := getJSON(t, srv.URL+"/v1/header/"+tip, 200); v["height"] != float64(5) || v["merkleRoot"] != rootOf(hs[4]).String() {
		t.Fatalf("header by hash %v", v)
	}
	getJSON(t, srv.URL+"/v1/header/"+chainhash.Hash{9}.String(), 404)
	if v := getJSON(t, srv.URL+"/chaintracks/v2/height", 200); v["height"] != float64(5) {
		t.Fatalf("chaintracks height %v", v)
	}
	if v := getJSON(t, srv.URL+"/chaintracks/v2/header/height/2", 200); v["merkleRoot"] != rootOf(hs[1]).String() || v["hash"] != hashOf(hs[1]).String() {
		t.Fatalf("chaintracks header %v", v)
	}
	getJSON(t, srv.URL+"/chaintracks/v2/header/height/99", 404)
	// A probe that matches "ok" goes on matching.
	resp, err := http.Get(srv.URL + "/healthz") //nolint:noctx // a test server
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != 200 || string(body) != "ok" {
		t.Fatalf("healthz %d %q", resp.StatusCode, body)
	}
	// Held behind its sources, the chain cannot say.
	f.Hold(true)
	getJSON(t, srv.URL+"/healthz", 503)
	getJSON(t, srv.URL+"/v1/tip", 503)
	getJSON(t, srv.URL+"/v1/root/99", 503)
	if ok, err := f.IsValidRootForHeight(context.Background(), rootOf(hs[1]), 2); ok || !errors.Is(err, ErrBehind) {
		t.Fatalf("held: %v, %v", ok, err)
	}
	f.Hold(false)

	st := f.Stats()
	if st.Observed != 6 || st.Rejected != 0 || st.TipHeight != 5 || st.FromChain != 6 || st.Misses != 9 || st.FromLane != 0 || st.FromFallback != 0 {
		t.Fatalf("stats %+v", st)
	}
}

// A lane that lies is counted and never stored.
func TestFullCountsALyingLaneAndStoresNothing(t *testing.T) {
	ctx := context.Background()
	f := newFull(t, "")
	defer func() { _ = f.Close() }()
	good := regtestChain(t, Regtest().Genesis, 2, 1)
	if err := f.Handle(ctx, good[0]); err != nil {
		t.Fatal(err)
	}

	// The work is not done: the same header with a nonce that misses.
	limit, _ := chain.Target(0x207fffff)
	bad := chain.Header(good[1])
	for nonce := uint32(0); ; nonce++ {
		binary.LittleEndian.PutUint32(bad[76:80], nonce)
		if !chain.Meets(bad.Hash(), limit) {
			break
		}
	}
	if err := f.Handle(ctx, bad[:]); !errors.Is(err, ErrProofOfWork) {
		t.Fatalf("a header without the work: %v", err)
	}
	// A target easier than the network allows, declared and met.
	easy := chain.Header(good[1])
	binary.LittleEndian.PutUint32(easy[72:76], 0x2100ffff)
	if err := f.Handle(ctx, easy[:]); !errors.Is(err, ErrProofOfWork) {
		t.Fatalf("a header with a target past the limit: %v", err)
	}
	if err := f.Handle(ctx, good[1][:79]); !errors.Is(err, ErrHeaderSize) {
		t.Fatalf("79 bytes: %v", err)
	}
	// A header whose parent is not held waits; it is no lie.
	far := regtestChain(t, chain.Header(good[1]), 1, 1)
	if err := f.Handle(ctx, far[0]); err != nil {
		t.Fatalf("an orphan: %v", err)
	}

	st := f.Stats()
	if st.Rejected != 3 || st.Orphaned != 1 || st.Observed != 1 || st.TipHeight != 1 {
		t.Fatalf("stats %+v", st)
	}
	for _, h := range []chain.Header{bad, easy, chain.Header(far[0])} {
		if _, held := f.Tracker().ByHash(h.Hash()); held {
			t.Fatal("a refused header is held")
		}
	}
	lane := f.Tracker().Stats().Sources[LaneSource]
	if lane.Refused[tracker.Reason(tracker.ErrWork)] == 0 || lane.Refused[tracker.Reason(tracker.ErrOrphan)] != 1 {
		t.Fatalf("the lane's own count: %+v", lane)
	}
	// The honest header still chains.
	if err := f.Handle(ctx, good[1]); err != nil {
		t.Fatal(err)
	}
	if h, _ := f.CurrentHeight(ctx); h != 2 {
		t.Fatalf("height %d", h)
	}
}

// A competing header does not displace the root the chain holds; a branch
// with more work does, and the root follows.
func TestFullFollowsTheMostWork(t *testing.T) {
	ctx := context.Background()
	f := newFull(t, "")
	defer func() { _ = f.Close() }()
	a := regtestChain(t, Regtest().Genesis, 2, 1)
	b := regtestChain(t, Regtest().Genesis, 3, 2)
	for _, h := range a {
		if err := f.Handle(ctx, h); err != nil {
			t.Fatal(err)
		}
	}
	for _, h := range b[:2] {
		if err := f.Handle(ctx, h); err != nil {
			t.Fatal(err)
		}
	}
	if ok, _ := f.IsValidRootForHeight(ctx, rootOf(a[0]), 1); !ok {
		t.Fatal("a competing header displaced the root")
	}
	if ok, _ := f.IsValidRootForHeight(ctx, rootOf(b[0]), 1); ok {
		t.Fatal("a branch's root answered as the chain's")
	}
	if err := f.Handle(ctx, b[2]); err != nil {
		t.Fatal(err)
	}
	if ok, _ := f.IsValidRootForHeight(ctx, rootOf(b[0]), 1); !ok {
		t.Fatal("the chain with more work is not the chain")
	}
	if ok, _ := f.IsValidRootForHeight(ctx, rootOf(a[0]), 1); ok {
		t.Fatal("the root of the chain left behind still answers")
	}
	if h, _ := f.CurrentHeight(ctx); h != 3 {
		t.Fatalf("height %d", h)
	}
	if st := f.Stats(); st.Replaced == 0 {
		t.Fatalf("a branch and a change of chain are counted: %+v", st)
	}
}

// A proof for the block a competing branch holds at the tip is not refused:
// the chain says "not yet", and answers yes once that branch has won.
func TestFullDoesNotRefuseTheOtherBranchAtTheTip(t *testing.T) {
	ctx := context.Background()
	f := newFull(t, "")
	defer func() { _ = f.Close() }()
	a := regtestChain(t, Regtest().Genesis, 4, 1)
	b := regtestChain(t, chain.Header(a[1]), 3, 2) // forks after height 2: heights 3, 4, 5
	for _, h := range a {
		if err := f.Handle(ctx, h); err != nil {
			t.Fatal(err)
		}
	}
	if ok, err := f.IsValidRootForHeight(ctx, rootOf(b[1]), 4); ok || !errors.Is(err, ErrNotYet) {
		t.Fatalf("the winner's root at the tip, before it won: %v, %v", ok, err)
	}
	if ok, err := f.IsValidRootForHeight(ctx, rootOf(b[2]), 5); ok || !errors.Is(err, ErrNotYet) {
		t.Fatalf("a root above the tip: %v, %v", ok, err)
	}
	for _, h := range b {
		if err := f.Handle(ctx, h); err != nil {
			t.Fatal(err)
		}
	}
	if ok, err := f.IsValidRootForHeight(ctx, rootOf(b[1]), 4); err != nil || !ok {
		t.Fatalf("the winner's root once it won: %v, %v", ok, err)
	}
	// Three blocks down, the branch left behind is refused for good.
	if ok, err := f.IsValidRootForHeight(ctx, rootOf(a[2]), 3); err != nil || ok {
		t.Fatalf("the root left behind, below the tip: %v, %v", ok, err)
	}
	if held, lag := f.Gate(); held || lag != 0 {
		t.Fatalf("gate %v %d", held, lag)
	}
	f.SetClaimed(9)
	if _, lag := f.Gate(); lag != 4 {
		t.Fatalf("lag %d", lag)
	}
}

// With a directory the chain is there after a restart, with nothing offered.
func TestFullSurvivesARestart(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	f := newFull(t, dir)
	hs := regtestChain(t, Regtest().Genesis, 7, 1)
	for _, h := range hs {
		if err := f.Handle(ctx, h); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := NewFull(FullOptions{Params: Regtest(), Dir: dir}); err == nil {
		t.Fatal("a second chain opened the directory")
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	again := newFull(t, dir)
	defer func() { _ = again.Close() }()
	if h, _ := again.CurrentHeight(ctx); h != 7 {
		t.Fatalf("height after a restart %d, want 7", h)
	}
	if ok, err := again.IsValidRootForHeight(ctx, rootOf(hs[3]), 4); err != nil || !ok {
		t.Fatalf("the root at 4 after a restart: %v, %v", ok, err)
	}
	next := regtestChain(t, chain.Header(hs[6]), 1, 1)
	if err := again.Handle(ctx, next[0]); err != nil {
		t.Fatal(err)
	}
	if h, _ := again.CurrentHeight(ctx); h != 8 {
		t.Fatalf("the lane goes on from where the chain was: %d", h)
	}

	// Without a directory nothing is kept.
	mem := newFull(t, "")
	_ = mem.Handle(ctx, hs[0])
	_ = mem.Close()
	if h, _ := newFull(t, "").CurrentHeight(ctx); h != 0 {
		t.Fatalf("memory kept %d", h)
	}
}

func TestRegtestIsNamedForAWallet(t *testing.T) {
	p := Regtest()
	if p.Name != "regtest" || p.Genesis.Hash().String() != "0f9188f13cb7b2c71f2a335e3a4fc328bf5beb436012afca590b1a11466e2206" {
		t.Fatalf("%s %s", p.Name, p.Genesis.Hash())
	}
}

// A header with no parent counts toward LaneAhead only at a target near the
// tip's: on main, a header at the network's limit is cheap next to a block,
// and says nothing of a missed one.
func TestAnAheadHeaderIsNoEasierThanTheTipAllows(t *testing.T) {
	main := chain.Mainnet()
	const tip = 0x1b0404cb // a tip far harder than the limit
	tipTarget, _ := chain.Target(tip)
	at := func(mul int64) uint32 { return chain.Compact(new(big.Int).Mul(tipTarget, big.NewInt(mul))) }
	for _, c := range []struct {
		name string
		bits uint32
		want bool
	}{
		{"the network's limit", main.PowLimit, false},
		{"the tip's own", tip, true},
		{"harder than the tip", 0x1a0404cb, true},
		{"AheadEasiest times the tip's", at(AheadEasiest), true},
		{"twice AheadEasiest times the tip's", at(2 * AheadEasiest), false},
		{"bits that are no target", 0, false},
	} {
		if got := targetAllowed(main, tip, c.bits); got != c.want {
			t.Errorf("%s (%08x): %v, want %v", c.name, c.bits, got, c.want)
		}
	}
	// On a regression-test chain the tip is at the limit: any header the
	// network allows counts.
	rt := Regtest()
	if !targetAllowed(rt, rt.PowLimit, rt.PowLimit) {
		t.Error("regtest: a header at the limit under a tip at the limit")
	}
}

// Held behind its sources, the chain still answers a height it holds: only a
// height above its tip is "cannot say". What is not asked by height waits.
func TestFullHeldAnswersTheHeightsItHolds(t *testing.T) {
	ctx := context.Background()
	f := newFull(t, "")
	defer func() { _ = f.Close() }()
	hs := regtestChain(t, Regtest().Genesis, 5, 1)
	for i, h := range hs {
		if err := f.Handle(ctx, h); err != nil {
			t.Fatalf("header %d: %v", i+1, err)
		}
	}
	srv := httptest.NewServer((&API{Routes: f.Handler("test")}).Handler())
	defer srv.Close()

	f.SetClaimed(9)
	f.SetKnown(9)
	f.Hold(true)
	if held, lag := f.Gate(); !held || lag != 4 {
		t.Fatalf("gate: held %v, lag %d", held, lag)
	}
	before := f.Stats()
	if v := getJSON(t, srv.URL+"/v1/root/3", 200); v["merkleRoot"] != rootOf(hs[2]).String() {
		t.Fatalf("held, a root below the tip: %v", v)
	}
	if v := getJSON(t, srv.URL+"/v1/root/5", 200); v["merkleRoot"] != rootOf(hs[4]).String() {
		t.Fatalf("held, the root at the tip: %v", v)
	}
	if v := getJSON(t, srv.URL+"/v1/header/height/0", 200); v["height"] != float64(0) {
		t.Fatalf("held, the first header: %v", v)
	}
	if v := getJSON(t, srv.URL+"/chaintracks/v2/header/height/2", 200); v["hash"] != hashOf(hs[1]).String() {
		t.Fatalf("held, a chaintracks header below the tip: %v", v)
	}
	// Above the tip the block may exist: not 404, and asked again.
	for _, p := range []string{"/v1/root/6", "/v1/root/99", "/v1/header/height/6", "/chaintracks/v2/header/height/6"} {
		resp, err := http.Get(srv.URL + p) //nolint:noctx // a test server
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != 503 || resp.Header.Get("Retry-After") == "" {
			t.Fatalf("held, %s: %d, Retry-After %q", p, resp.StatusCode, resp.Header.Get("Retry-After"))
		}
	}
	// The tip is known to be behind, and a hash not held may yet come.
	getJSON(t, srv.URL+"/v1/tip", 503)
	getJSON(t, srv.URL+"/v1/header/"+hashOf(hs[4]).String(), 503)
	getJSON(t, srv.URL+"/healthz", 503)
	if st := f.Stats(); st.FromChain != before.FromChain+4 || st.Misses != before.Misses+5 {
		t.Fatalf("held: answered %d, misses %d, from %d and %d", st.FromChain, st.Misses, before.FromChain, before.Misses)
	}

	// Open, with a claim still above the tip: the same answers by height.
	f.Hold(false)
	getJSON(t, srv.URL+"/v1/root/3", 200)
	getJSON(t, srv.URL+"/v1/root/6", 503)
	// No claim above the tip: "no such header" again.
	f.SetKnown(5)
	getJSON(t, srv.URL+"/v1/root/6", 404)
}
