package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/lightwebinc/bheader/chain"
	"github.com/lightwebinc/bheader/tracker"
	"github.com/lightwebinc/overlay-bridge/headers"
	"github.com/lightwebinc/teranode-bridge/lanes"
)

// regtest mines n headers on prev for a regression-test chain.
func regtest(t *testing.T, prev chain.Header, n int) [][]byte {
	t.Helper()
	limit, _ := chain.Target(easyBits)
	var out [][]byte
	parent, at := prev.Hash(), prev.Time()
	for i := range n {
		var h chain.Header
		binary.LittleEndian.PutUint32(h[0:4], 0x20000000)
		copy(h[4:36], parent[:])
		binary.LittleEndian.PutUint32(h[36:40], uint32(i)+1)
		at += 600
		binary.LittleEndian.PutUint32(h[68:72], at)
		binary.LittleEndian.PutUint32(h[72:76], easyBits)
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

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// The whole chain: history from a source, the tip from the lane, and all of
// it there again after a restart with the source gone.
func TestBuildFullCatchesUpTakesTheLaneAndSurvivesARestart(t *testing.T) {
	// The source: another chain serving the chaintracks routes.
	up, err := headers.NewFull(headers.FullOptions{Params: headers.Regtest()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = up.Close() }()
	hs := regtest(t, headers.Regtest().Genesis, 12)
	for _, h := range hs[:10] {
		if err := up.Handle(context.Background(), h); err != nil {
			t.Fatal(err)
		}
	}
	srv := httptest.NewServer(up.Handler("test"))

	dir := t.TempDir()
	c := config{headerSource: "chaintracks=" + srv.URL + "/chaintracks/v2", headerDir: dir, headerNetwork: "regtest", headerMinBits: defaultHeaderMinBits, headerWarmWorkers: defaultHeaderWarmWorkers, headerWarm: headers.DefaultWarmDepth, headerWarmTimeout: 10 * time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	hc, err := buildHeaders(ctx, c, quiet())
	if err != nil {
		t.Fatal(err)
	}
	if h, _ := hc.tracker.CurrentHeight(ctx); h != 10 {
		t.Fatalf("caught up to %d, want 10", h)
	}
	if hc.routes == nil || hc.store != nil || hc.failed == nil {
		t.Fatal("the whole chain serves its own routes and can fail")
	}

	// The lane brings the next header; a lie is a lane rejection.
	if err := hc.handle(ctx, hs[10]); err != nil {
		t.Fatal(err)
	}
	if err := hc.handle(ctx, hs[11][:40]); !errors.Is(err, lanes.ErrReject) {
		t.Fatalf("a short header: %v", err)
	}
	var root chainhash.Hash
	copy(root[:], hs[10][36:68])
	if ok, err := hc.tracker.IsValidRootForHeight(ctx, &root, 11); err != nil || !ok {
		t.Fatalf("the lane's header at 11: %v, %v", ok, err)
	}
	if st := hc.stats.Stats(); st.TipHeight != 11 || st.Rejected != 1 || st.FromChain != 1 {
		t.Fatalf("stats %+v", st)
	}
	cancel()
	hc.close()
	srv.Close()

	// The source is gone. The chain is not.
	ctx = context.Background()
	c.headerWarmTimeout = 200 * time.Millisecond
	again, err := buildHeaders(ctx, c, quiet())
	if err != nil {
		t.Fatal(err)
	}
	defer again.close()
	if h, _ := again.tracker.CurrentHeight(ctx); h != 11 {
		t.Fatalf("after a restart %d, want 11", h)
	}
	if ok, err := again.tracker.IsValidRootForHeight(ctx, &root, 11); err != nil || !ok {
		t.Fatalf("the root at 11 after a restart: %v, %v", ok, err)
	}
	if err := again.handle(ctx, hs[11]); err != nil {
		t.Fatal(err)
	}
	if h, _ := again.tracker.CurrentHeight(ctx); h != 12 {
		t.Fatalf("the lane goes on: %d", h)
	}
}

func TestHeaderChainFlags(t *testing.T) {
	for _, c := range []config{
		{mode: "sink", headerDir: "/var/lib/x"},
		{mode: "sink", headerNetwork: "main"},
	} {
		if err := c.validate(); err == nil || !strings.Contains(err.Error(), "-header-source") {
			t.Errorf("%+v: %v", c, err)
		}
	}
	// With a postage home and no source, the network names the home's chain.
	if err := (config{mode: "sink", headerNetwork: "regtest", postageHome: "h"}).validate(); err != nil && strings.Contains(err.Error(), "-header-network") {
		t.Errorf("a postage home on regtest: %v", err)
	}
	if err := (config{mode: "sink", headerNetwork: "/nonexistent/profile.json", postageHome: "h"}).validate(); err == nil || !strings.Contains(err.Error(), "-header-network") {
		t.Errorf("a postage home on a network that is not one: %v", err)
	}
	// The network is always said: the regression-test floor names none.
	if _, err := headerProfile(config{headerMinBits: easyBits}); err == nil || !strings.Contains(err.Error(), "-header-network") {
		t.Errorf("no network: %v", err)
	}
	if err := (config{mode: "sink", headerSource: "chaintracks=http://192.0.2.1/v2", headerMinBits: easyBits}).validate(); err == nil || !strings.Contains(err.Error(), "-header-network") {
		t.Errorf("a source without a network: %v", err)
	}
	if p, err := headerProfile(config{headerNetwork: "regtest"}); err != nil || p.Name != "regtest" {
		t.Errorf("regtest: %v", err)
	}
	if p, err := headerProfile(config{headerMinBits: easyBits, headerNetwork: "main"}); err != nil || p.Name != "main" {
		t.Errorf("main: %v", err)
	}
	if p, err := headerProfile(config{headerNetwork: "test"}); err != nil || p.Name != "test" {
		t.Errorf("test: %v", err)
	}
	if _, err := headerProfile(config{headerNetwork: "/nonexistent/profile.json"}); err == nil {
		t.Error("a profile that is not there")
	}

	srcs, err := headerSources("chaintracks=http://192.0.2.1:8090/chaintracks/v2, bulk=https://bulk.example.net/h,chaintracks=http://192.0.2.2/v2")
	if err != nil || len(srcs) != 3 || srcs[0].Name() != "chaintracks" || srcs[1].Name() != "bulk" || srcs[2].Name() != "chaintracks-2" {
		t.Fatalf("sources: %v %v", srcs, err)
	}
	// Bulk files alone cannot bring a header the lane missed.
	if _, err := headerSources("bulk=https://bulk.example.net/h"); err == nil || !strings.Contains(err.Error(), "chaintracks") {
		t.Errorf("bulk only: %v", err)
	}
	def := config{headerMinBits: defaultHeaderMinBits, headerWarm: headers.DefaultWarmDepth, headerWarmWorkers: defaultHeaderWarmWorkers}
	if w := unreadHeaderFlags(def); len(w) != 0 {
		t.Errorf("defaults warn: %v", w)
	}
	set := config{headerAnchor: "http://192.0.2.1", headerMinBits: 0x1d00ffff, headerWindow: 5, headerWarm: 1, headerWarmWorkers: 2}
	if w := unreadHeaderFlags(set); len(w) != 5 {
		t.Errorf("five flags are not read: %v", w)
	}
	for _, bad := range []string{"chaintracks", "p2p=http://192.0.2.1", "bulk=ftp://192.0.2.1", ","} {
		if _, err := headerSources(bad); err == nil {
			t.Errorf("%q made a source", bad)
		}
	}
}

// A source that says the chain goes further than it has given: the bridge
// answers nothing above its tip until the chain gets there, on a private chain's profile.
func TestBuildFullAnswersNothingWhileBehind(t *testing.T) {
	dir := t.TempDir()
	profile := filepath.Join(dir, "lab.json")
	g := headers.Regtest().Genesis
	if err := os.WriteFile(profile, []byte(`{"name":"lab","genesis":"`+hexOf(g[:])+`"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	lab, err := headerProfile(config{headerNetwork: profile})
	if err != nil || lab.Name != "lab" {
		t.Fatalf("profile: %v", err)
	}
	up, err := headers.NewFull(headers.FullOptions{Params: lab})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = up.Close() }()
	hs := regtest(t, g, 12)
	for _, h := range hs[:10] {
		if err := up.Handle(context.Background(), h); err != nil {
			t.Fatal(err)
		}
	}
	// The source claims 12 and holds 10.
	inner := up.Handler("test")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/chaintracks/v2/height" {
			_, _ = w.Write([]byte(`{"height":12}`))
			return
		}
		inner.ServeHTTP(w, r)
	}))
	defer srv.Close()

	c := config{headerSource: "chaintracks=" + srv.URL + "/chaintracks/v2", headerDir: dir, headerNetwork: profile, headerWarmTimeout: 400 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hc, err := buildHeaders(ctx, c, quiet())
	if err != nil {
		t.Fatal(err)
	}
	defer hc.close()
	status := func(path string) int {
		rec := httptest.NewRecorder()
		hc.routes.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec.Code
	}
	var root chainhash.Hash
	copy(root[:], hs[4][36:68])
	// Height 5 is held and is answered from the chain. Height 11 is not:
	// the chain cannot tell "not held yet" from "no such header" there, nor
	// say where the tip is.
	if got := status("/v1/root/5"); got != http.StatusOK {
		t.Errorf("a held root while behind: %d, want 200", got)
	}
	for _, path := range []string{"/v1/root/11", "/v1/tip", "/chaintracks/v2/height", "/healthz"} {
		if got := status(path); got != http.StatusServiceUnavailable {
			t.Errorf("%s while behind: %d, want 503", path, got)
		}
	}
	if ok, err := hc.tracker.IsValidRootForHeight(ctx, &root, 5); ok || !errors.Is(err, headers.ErrBehind) {
		t.Fatalf("a root while behind: %v, %v", ok, err)
	}
	if got := status("/v1/sources"); got != http.StatusOK {
		t.Errorf("the sources say why: %d", got)
	}

	// The lane brings the rest; the chain has what was claimed and answers.
	for _, h := range hs[10:] {
		if err := hc.handle(ctx, h); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for status("/healthz") != http.StatusOK {
		if time.Now().After(deadline) {
			t.Fatal("the chain reached what was claimed and stayed shut")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := status("/v1/root/5"); got != http.StatusOK {
		t.Errorf("a held root: %d", got)
	}
	if got := status("/v1/root/13"); got != http.StatusNotFound {
		t.Errorf("above the tip: %d", got)
	}
	if ok, err := hc.tracker.IsValidRootForHeight(ctx, &root, 5); err != nil || !ok {
		t.Fatalf("a root once caught up: %v, %v", ok, err)
	}
}

func hexOf(b []byte) string {
	const digits = "0123456789abcdef"
	out := make([]byte, 0, 2*len(b))
	for _, c := range b {
		out = append(out, digits[c>>4], digits[c&15])
	}
	return string(out)
}

// Storage that fails ends the bridge, and nothing is answered from what was
// held before.
func TestStorageFailureEndsTheBridgeAndAnswersNothing(t *testing.T) {
	dir := t.TempDir()
	// More headers than the chain keeps in memory, so an old one is read
	// from the file.
	hs := regtest(t, headers.Regtest().Genesis, 9000)
	seed, err := headers.NewFull(headers.FullOptions{Params: headers.Regtest(), Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range hs {
		if err := seed.Handle(context.Background(), h); err != nil {
			t.Fatal(err)
		}
	}
	_ = seed.Close()

	c := config{headerSource: "chaintracks=http://127.0.0.1:1/v2", headerDir: dir, headerNetwork: "regtest", headerWarmTimeout: 100 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hc, err := buildHeaders(ctx, c, quiet())
	if err != nil {
		t.Fatal(err)
	}
	defer hc.close()
	done := make(chan error, 1)
	go func() { done <- watchStore(ctx, hc.failed) }()
	var root chainhash.Hash
	copy(root[:], hs[4][36:68])
	if ok, err := hc.tracker.IsValidRootForHeight(ctx, &root, 5); err != nil || !ok {
		t.Fatalf("an old root from the file: %v, %v", ok, err)
	}

	// The file loses what it held.
	if err := os.Truncate(filepath.Join(dir, "regtest.headers"), 80); err != nil {
		t.Fatal(err)
	}
	if ok, err := hc.tracker.IsValidRootForHeight(ctx, &root, 5); ok || err == nil {
		t.Fatalf("a root the file no longer holds: %v, %v", ok, err)
	}
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "storage failed") {
			t.Fatalf("the bridge ends on: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("storage failed and the bridge went on")
	}
	// Nothing is answered, not even a recent header still in memory.
	copy(root[:], hs[8999][36:68])
	if ok, err := hc.tracker.IsValidRootForHeight(ctx, &root, 9000); ok || err == nil {
		t.Fatalf("a recent root after the failure: %v, %v", ok, err)
	}
	for _, path := range []string{"/v1/root/9000", "/v1/root/5", "/v1/tip", "/healthz"} {
		rec := httptest.NewRecorder()
		hc.routes.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusServiceUnavailable {
			t.Errorf("%s after the failure: %d, want 503", path, rec.Code)
		}
	}
	if err := hc.handle(ctx, hs[0]); err == nil || errors.Is(err, lanes.ErrReject) {
		t.Fatalf("a header after the failure: %v", err)
	}
}

// The lane writes while the API and the bridge's own verification read.
func TestLaneAndReadsTogether(t *testing.T) {
	up, err := headers.NewFull(headers.FullOptions{Params: headers.Regtest()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = up.Close() }()
	hs := regtest(t, headers.Regtest().Genesis, 400)
	if err := up.Handle(context.Background(), hs[0]); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(up.Handler("test"))
	defer srv.Close()
	c := config{headerSource: "chaintracks=" + srv.URL + "/chaintracks/v2", headerDir: t.TempDir(), headerNetwork: "regtest", headerWarmTimeout: 10 * time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hc, err := buildHeaders(ctx, c, quiet())
	if err != nil {
		t.Fatal(err)
	}
	defer hc.close()

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var root chainhash.Hash
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				n := i%len(hs) + 1
				copy(root[:], hs[n-1][36:68])
				// Held or not yet held: never a wrong root, never an error.
				// "Not yet" (ErrNotYet) is an answer, not a failure: a read may run
				// ahead of the lane.
				if _, err := hc.tracker.IsValidRootForHeight(ctx, &root, uint32(n)); err != nil && !errors.Is(err, headers.ErrNotYet) {
					t.Errorf("a read beside the lane: %v", err)
					return
				}
				rec := httptest.NewRecorder()
				hc.routes.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/tip", nil))
				if rec.Code != http.StatusOK {
					t.Errorf("the tip beside the lane: %d", rec.Code)
					return
				}
				_ = hc.stats.Stats()
			}
		}()
	}
	for _, h := range hs[1:] {
		if err := hc.handle(ctx, h); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()
	if h, _ := hc.tracker.CurrentHeight(ctx); h != uint32(len(hs)) {
		t.Fatalf("height %d, want %d", h, len(hs))
	}
}

// gateStats is a reading of the chain for a gate test: the tip, what each
// source claims, and the sources that last failed.
func gateStats(tip uint32, claims map[string]uint32, failed ...string) tracker.Stats {
	s := tracker.Stats{Ready: true, Sources: map[string]tracker.SourceStats{}}
	s.Tip.Height = tip
	for n, c := range claims {
		s.Sources[n] = tracker.SourceStats{Claimed: c}
	}
	for _, n := range failed {
		st := s.Sources[n]
		st.Err = "down"
		s.Sources[n] = st
	}
	s.Sources["bulk"] = tracker.SourceStats{Claimed: 1 << 30}
	return s
}

// A claim nothing backs is set aside once the tip has stood still under it
// for claimStale, and counts again as soon as the tip moves.
func TestGateSetsAsideAClaimNothingBacks(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	g := newGate(now, []string{"chaintracks-3", "chaintracks", "chaintracks-2"})
	st := func(tip uint32, claims map[string]uint32) tracker.Stats {
		claims["chaintracks-3"] = 99
		return gateStats(tip, claims, "chaintracks-3")
	}
	v := g.read(st(10, map[string]uint32{"chaintracks": 10, "chaintracks-2": 1_000_000_000}), now)
	if v.claimed != 1_000_000_000 || v.by != "chaintracks-2" || len(v.dropped) != 0 || len(v.failed) != 1 || v.known != 1_000_000_000 {
		t.Fatalf("at first: %+v", v)
	}
	// The tip moves: the clock starts again.
	now = now.Add(claimStale - time.Second)
	g.read(st(11, map[string]uint32{"chaintracks": 11, "chaintracks-2": 1_000_000_000}), now)
	now = now.Add(claimStale - time.Second)
	if v = g.read(st(11, map[string]uint32{"chaintracks": 11, "chaintracks-2": 1_000_000_000}), now); v.claimed != 1_000_000_000 || len(v.dropped) != 0 {
		t.Fatalf("before the time is up: %+v", v)
	}
	now = now.Add(2 * time.Second)
	v = g.read(st(11, map[string]uint32{"chaintracks": 11, "chaintracks-2": 1_000_000_001}), now)
	if v.claimed != 11 || v.by != "chaintracks" || len(v.dropped) != 1 || !strings.Contains(v.dropped[0], "chaintracks-2") || v.known != 1_000_000_001 {
		t.Fatalf("set aside: %+v", v)
	}
	// It stays aside while the tip stands, whatever it claims, and is said
	// once.
	if v = g.read(st(11, map[string]uint32{"chaintracks": 11, "chaintracks-2": 1_000_000_002}), now.Add(time.Second)); v.claimed != 11 || len(v.dropped) != 0 || len(v.aside) != 1 {
		t.Fatalf("still aside: %+v", v)
	}
	// The tip moves: the claim counts again, and needs a whole new stall to
	// be set aside.
	now = now.Add(2 * time.Second)
	if v = g.read(st(12, map[string]uint32{"chaintracks": 12, "chaintracks-2": 1_000_000_002}), now); v.claimed != 1_000_000_002 || len(v.aside) != 0 || len(g.aside) != 0 {
		t.Fatalf("back when the tip moved: %+v", v)
	}
	if v = g.read(st(12, map[string]uint32{"chaintracks": 12, "chaintracks-2": 1_000_000_002}), now.Add(claimStale-time.Second)); v.claimed != 1_000_000_002 || len(v.aside) != 0 {
		t.Fatalf("set aside before a new stall was over: %+v", v)
	}
	if v = g.read(st(12, map[string]uint32{"chaintracks": 12, "chaintracks-2": 1_000_000_002}), now.Add(claimStale)); v.claimed != 12 || len(v.dropped) != 1 {
		t.Fatalf("a new stall: %+v", v)
	}
}

// A chain that stalled once and moves again is not opened short of a claim:
// the claim counts for as long as the tip moves toward it.
func TestGateStaysShutWhileTheChainMovesTowardAClaim(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	g := newGate(now, []string{"chaintracks"})
	claims := func() map[string]uint32 { return map[string]uint32{"chaintracks": 900_000} }
	if v := g.read(gateStats(800_000, claims()), now); v.claimed != 900_000 {
		t.Fatalf("at first: %+v", v)
	}
	now = now.Add(claimStale)
	if v := g.read(gateStats(800_000, claims()), now); v.by != "" || len(v.aside) != 1 || len(v.pending) != 0 {
		t.Fatalf("after a stall: %+v", v)
	}
	// Sync goes on, 100,000 blocks behind: nothing is aside, at this tick or
	// any later one while the tip moves.
	for i := uint32(1); i <= 5; i++ {
		now = now.Add(claimStale - time.Second)
		v := g.read(gateStats(800_000+i, claims()), now)
		if v.claimed != 900_000 || v.by != "chaintracks" || len(v.aside) != 0 || len(v.dropped) != 0 {
			t.Fatalf("moving again, tick %d: %+v", i, v)
		}
	}
}

// A source in its first pass has not reported yet: it is waited for. One
// that reported and names no height has no claim: it is neither waited for
// nor counted as backing the chain. A source that stays absent under a tip
// that does not move is set aside.
func TestGateWaitsForASourceInItsFirstPass(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	g := newGate(now, []string{"chaintracks", "chaintracks-2"})
	// One source is not there at all, the other reported with no height.
	st := gateStats(5, nil)
	st.Sources["chaintracks-2"] = tracker.SourceStats{Offered: 5}
	v := g.read(st, now)
	if len(v.pending) != 1 || v.pending[0] != "chaintracks" || len(v.noClaim) != 1 || v.by != "" || len(v.failed) != 0 {
		t.Fatalf("first pass: %+v", v)
	}
	// The tip moves: still pending past the stall time.
	st.Tip.Height = 6
	now = now.Add(claimStale)
	if v = g.read(st, now); len(v.pending) != 1 || len(v.aside) != 0 {
		t.Fatalf("first pass, chain moving: %+v", v)
	}
	// Absent for a whole stall: set aside. The one with no claim is not.
	now = now.Add(claimStale)
	if v = g.read(st, now); len(v.pending) != 0 || len(v.dropped) != 1 || !strings.Contains(v.dropped[0], "chaintracks (") || len(v.noClaim) != 1 {
		t.Fatalf("absent for a stall: %+v", v)
	}
	// Every source failed: nothing pending, nothing claimed, the last claim
	// is still known, and it was above the tip.
	all := gateStats(6, map[string]uint32{"chaintracks": 40, "chaintracks-2": 30}, "chaintracks", "chaintracks-2")
	v = g.read(all, now)
	if v.by != "" || len(v.pending) != 0 || len(v.failed) != 2 || len(v.aside) != 0 || v.known != 40 || !v.failedAhead {
		t.Fatalf("all failed: %+v", v)
	}
}

// What a source claimed before it failed or was set aside is remembered for
// claimStale and then no longer; a source that works again is believed
// again, and a claim set aside is believed again only once the chain has
// reached it.
func TestGateForgetsAClaimOfASourceLongGone(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	g := newGate(now, []string{"chaintracks", "chaintracks-2"})
	dead := gateStats(6, map[string]uint32{"chaintracks": 7, "chaintracks-2": 6}, "chaintracks")
	if v := g.read(dead, now); v.known != 7 || !v.failedAhead {
		t.Fatalf("just failed: %+v", v)
	}
	if v := g.read(dead, now.Add(claimStale-time.Second)); v.known != 7 {
		t.Fatalf("failed for less than a stall: %+v", v)
	}
	if v := g.read(dead, now.Add(claimStale)); v.known != 6 {
		t.Fatalf("failed for a stall: known %d, want 6", v.known)
	}
	// It works again: its claim counts from the first reading.
	now = now.Add(2 * claimStale)
	alive := gateStats(6, map[string]uint32{"chaintracks": 7, "chaintracks-2": 6})
	if v := g.read(alive, now); v.known != 7 {
		t.Fatalf("working again: %+v", v)
	}
	// A claim nothing backs: set aside after a stall, known for one more,
	// and not believed again when the tip moves short of it.
	g = newGate(now, []string{"chaintracks", "chaintracks-2"})
	lie := func(tip uint32) tracker.Stats {
		return gateStats(tip, map[string]uint32{"chaintracks": tip, "chaintracks-2": 1_000_000_000})
	}
	g.read(lie(6), now)
	if v := g.read(lie(6), now.Add(claimStale)); len(v.dropped) != 1 || v.known != 1_000_000_000 {
		t.Fatalf("set aside: %+v", v)
	}
	if v := g.read(lie(7), now.Add(2*claimStale-time.Second)); v.known != 1_000_000_000 {
		t.Fatalf("doubted for less than a stall: %+v", v)
	}
	if v := g.read(lie(8), now.Add(2*claimStale)); v.known != 8 || v.claimed != 1_000_000_000 {
		t.Fatalf("doubted for a stall: %+v", v)
	}
}

// Two sources, and the one ahead fails a poll: the chain does not open on
// the other's word before the wait for the lanes is over.
func TestGateStaysShutBehindASourceThatJustFailed(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	g := newGate(now, []string{"chaintracks", "chaintracks-2"})
	v := g.read(gateStats(6, map[string]uint32{"chaintracks": 12, "chaintracks-2": 6}, "chaintracks"), now)
	if v.by != "chaintracks-2" || v.claimed != 6 || !v.failedAhead {
		t.Fatalf("reading: %+v", v)
	}
	if v.caughtUp(6, false) {
		t.Fatal("opened before the wait was over, behind a source that failed claiming more")
	}
	if !v.caughtUp(6, true) {
		t.Fatal("did not open once the wait was over")
	}
	// A failed source that claimed no more than is held does not hold it.
	v = g.read(gateStats(6, map[string]uint32{"chaintracks": 6, "chaintracks-2": 6}, "chaintracks"), now)
	if v.failedAhead || !v.caughtUp(6, false) {
		t.Fatalf("a failed source at the tip: %+v", v)
	}
}

// A source that gives its headers and names no height has no claim: the
// bridge opens when the wait for the lanes is over, and says what is true.
func TestBuildFullOpensWhenNoSourceNamesAHeight(t *testing.T) {
	g := headers.Regtest().Genesis
	up, err := headers.NewFull(headers.FullOptions{Params: headers.Regtest()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = up.Close() }()
	for _, h := range regtest(t, g, 6) {
		if err := up.Handle(context.Background(), h); err != nil {
			t.Fatal(err)
		}
	}
	inner := up.Handler("test")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/chaintracks/v2/height" {
			http.NotFound(w, r)
			return
		}
		inner.ServeHTTP(w, r)
	}))
	defer srv.Close()
	var out logBuffer
	c := config{headerSource: "chaintracks=" + srv.URL + "/chaintracks/v2", headerNetwork: "regtest", headerWarmTimeout: 200 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hc, err := buildHeaders(ctx, c, slog.New(slog.NewTextHandler(&out, nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer hc.close()
	status := func(path string) int {
		rec := httptest.NewRecorder()
		hc.routes.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec.Code
	}
	deadline := time.Now().Add(10 * time.Second)
	for status("/healthz") != http.StatusOK {
		if time.Now().After(deadline) {
			t.Fatalf("a source with no claim kept the chain shut:\n%s", out.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := status("/v1/root/6"); got != http.StatusOK {
		t.Errorf("a held root: %d", got)
	}
	if got := status("/v1/root/7"); got != http.StatusNotFound {
		t.Errorf("above the tip with nothing claimed: %d, want 404", got)
	}
	log := out.String()
	if !strings.Contains(log, "NO HEADER SOURCE SAYS HOW FAR THE CHAIN GOES") || strings.Contains(log, "BACKS WHAT IT CLAIMS") || strings.Contains(log, "NO HEADER SOURCE ANSWERED") {
		t.Fatalf("log:\n%s", log)
	}
}

// logBuffer is a log a test reads while the bridge writes it.
type logBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// A source still in its first pass when the wait for the lanes is over
// keeps the chain shut: the bridge starts, answers nothing, and opens when
// the source has said where the chain is and the chain is there.
func TestBuildFullStaysShutWhileASourceIsInItsFirstPass(t *testing.T) {
	g := headers.Regtest().Genesis
	up, err := headers.NewFull(headers.FullOptions{Params: headers.Regtest()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = up.Close() }()
	for _, h := range regtest(t, g, 6) {
		if err := up.Handle(context.Background(), h); err != nil {
			t.Fatal(err)
		}
	}
	inner := up.Handler("test")
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		inner.ServeHTTP(w, r)
	}))
	defer srv.Close()
	var out logBuffer
	c := config{headerSource: "chaintracks=" + srv.URL + "/chaintracks/v2", headerNetwork: "regtest", headerWarmTimeout: 100 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hc, err := buildHeaders(ctx, c, slog.New(slog.NewTextHandler(&out, nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer hc.close()
	status := func(path string) int {
		rec := httptest.NewRecorder()
		hc.routes.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec.Code
	}
	// Well past the wait for the lanes, and the source has said nothing.
	time.Sleep(500 * time.Millisecond)
	if got := status("/healthz"); got != http.StatusServiceUnavailable {
		t.Fatalf("a source in its first pass: /healthz %d, want 503", got)
	}
	if got := status("/v1/root/1"); got != http.StatusServiceUnavailable {
		t.Fatalf("a source in its first pass: a root %d, want 503", got)
	}
	if log := out.String(); strings.Contains(log, "NO HEADER SOURCE") {
		t.Fatalf("a working source was called silent:\n%s", log)
	}
	close(release)
	deadline := time.Now().Add(10 * time.Second)
	for status("/healthz") != http.StatusOK {
		if time.Now().After(deadline) {
			t.Fatal("the source finished its pass and the chain stayed shut")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := status("/v1/root/6"); got != http.StatusOK {
		t.Errorf("a held root: %d", got)
	}
	if got := status("/v1/root/7"); got != http.StatusNotFound {
		t.Errorf("above the tip of a chain that caught up: %d, want 404", got)
	}
	if log := out.String(); !strings.Contains(log, "caught up") || strings.Contains(log, "NO HEADER SOURCE") {
		t.Fatalf("log:\n%s", log)
	}
}

// With every followed source failing, the bridge opens on what it holds
// when the wait for the lanes is over, and says no source answered.
func TestBuildFullOpensWhenEverySourceFailed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "down", http.StatusInternalServerError)
	}))
	defer srv.Close()
	var out logBuffer
	c := config{headerSource: "chaintracks=" + srv.URL + "/chaintracks/v2", headerNetwork: "regtest", headerWarmTimeout: 100 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hc, err := buildHeaders(ctx, c, slog.New(slog.NewTextHandler(&out, nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer hc.close()
	deadline := time.Now().Add(10 * time.Second)
	for {
		rec := httptest.NewRecorder()
		hc.routes.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		if rec.Code == http.StatusOK {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("every source failed and the chain stayed shut:\n%s", out.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if log := out.String(); !strings.Contains(log, "NO HEADER SOURCE ANSWERED") || strings.Contains(log, "BACKS WHAT IT CLAIMS") {
		t.Fatalf("log:\n%s", log)
	}
}

// A source claiming a height no header backs does not keep the bridge shut
// for good: its claim is set aside and the chain answers from what it holds.
func TestBuildFullOpensPastAClaimNothingBacks(t *testing.T) {
	old, oldWarn := claimStale, gateWarnEvery
	// The window has to outlast buildHeaders and the first /healthz under a
	// loaded -race runner: at 300ms CI saw the claim already set aside (200).
	claimStale, gateWarnEvery = 2*time.Second, 50*time.Millisecond
	defer func() { claimStale, gateWarnEvery = old, oldWarn }()
	g := headers.Regtest().Genesis
	up, err := headers.NewFull(headers.FullOptions{Params: headers.Regtest()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = up.Close() }()
	for _, h := range regtest(t, g, 6) {
		if err := up.Handle(context.Background(), h); err != nil {
			t.Fatal(err)
		}
	}
	inner := up.Handler("test")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/chaintracks/v2/height" {
			_, _ = w.Write([]byte(`{"height":1000000000}`))
			return
		}
		inner.ServeHTTP(w, r)
	}))
	defer srv.Close()
	c := config{headerSource: "chaintracks=" + srv.URL + "/chaintracks/v2", headerNetwork: "regtest", headerWarmTimeout: 100 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var out logBuffer
	hc, err := buildHeaders(ctx, c, slog.New(slog.NewTextHandler(&out, nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer hc.close()
	status := func(path string) int {
		rec := httptest.NewRecorder()
		hc.routes.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec.Code
	}
	if got := status("/healthz"); got != http.StatusServiceUnavailable {
		t.Fatalf("while the claim stands: %d", got)
	}
	gs := hc.stats.(interface{ Gate() (bool, uint32) })
	if held, lag := gs.Gate(); !held || lag == 0 {
		t.Fatalf("gate while held: %v %d", held, lag)
	}
	deadline := time.Now().Add(10 * time.Second)
	for status("/healthz") != http.StatusOK {
		if time.Now().After(deadline) {
			t.Fatal("a claim nothing backs kept the bridge shut")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := status("/v1/root/6"); got != http.StatusOK {
		t.Errorf("a held root: %d", got)
	}
	// Above the tip the chain cannot say: a source claimed more.
	for _, path := range []string{"/v1/root/7", "/v1/root/900"} {
		rec := httptest.NewRecorder()
		hc.routes.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "does not hold that yet") || strings.Contains(rec.Body.String(), "no such") {
			t.Errorf("%s above the tip of a chain opened behind: %d %q, want 503", path, rec.Code, rec.Body.String())
		}
	}
	// A hash is never "not held yet".
	for _, path := range []string{"/v1/header/" + strings.Repeat("ab", 32), "/chaintracks/v2/header/hash/" + strings.Repeat("ab", 32)} {
		if got := status(path); got != http.StatusNotFound {
			t.Errorf("%s: %d, want 404", path, got)
		}
	}
	if log := out.String(); !strings.Contains(log, "NO HEADER SOURCE BACKS WHAT IT CLAIMS") || strings.Contains(log, "NO HEADER SOURCE ANSWERED") {
		t.Fatalf("log:\n%s", log)
	}
	if held, lag := gs.Gate(); held || lag != 0 {
		t.Errorf("gate once open: %v %d", held, lag)
	}
}

// A mistyped network or source is refused with the flags, before anything
// is started.
func TestHeaderFlagsAreCheckedWithTheRest(t *testing.T) {
	for _, c := range []config{
		{mode: "sink", headerSource: "chaintracks=http://192.0.2.1/v2", headerNetwork: "mian"},
		{mode: "sink", headerSource: "chaintracks=http://192.0.2.1/v2", headerNetwork: "/nonexistent/profile.json"},
		{mode: "sink", headerSource: "bulk=https://bulk.example.net/h", headerNetwork: "main"},
		{mode: "sink", headerSource: "p2p=http://192.0.2.1", headerNetwork: "main"},
		{mode: "sink", headerSource: "chaintracks=192.0.2.1", headerNetwork: "main"},
	} {
		if err := c.validate(); err == nil || !strings.Contains(err.Error(), "-header-") {
			t.Errorf("%s / %s: %v", c.headerSource, c.headerNetwork, err)
		}
	}
	if err := (config{mode: "sink", headerSource: "chaintracks=http://192.0.2.1/v2", headerNetwork: "regtest"}).validate(); err != nil {
		t.Errorf("a good pair: %v", err)
	}
}

type stopper struct {
	runs chan struct{}
}

func (s *stopper) Name() string { return "chaintracks" }
func (s *stopper) Run(context.Context, *tracker.Tracker) error {
	s.runs <- struct{}{}
	return errors.New("gave up")
}

// A followed source that stops is started again, and says why meanwhile.
func TestAStoppedSourceIsStartedAgain(t *testing.T) {
	full, err := headers.NewFull(headers.FullOptions{Params: headers.Regtest()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = full.Close() }()
	ctx, cancel := context.WithCancel(context.Background())
	s := &stopper{runs: make(chan struct{}, 4)}
	done := make(chan struct{})
	go func() { runSource(ctx, s, full.Tracker(), quiet()); close(done) }()
	for range 2 {
		select {
		case <-s.runs:
		case <-time.After(10 * time.Second):
			t.Fatal("the source was not started again")
		}
	}
	if e := full.Tracker().Stats().Sources["chaintracks"].Err; !strings.Contains(e, "gave up") {
		t.Errorf("the source's error: %q", e)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the source outlived the bridge")
	}
}

// The lane's headers are taken from the moment the chain is opened, while
// the bridge still waits for its sources: a block mined in that wait is a
// header the lane brings once.
func TestLaneHeadersAreTakenWhileTheBridgeWaits(t *testing.T) {
	dead := httptest.NewServer(http.NotFoundHandler())
	dead.Close() // nothing answers there
	hs := regtest(t, headers.Regtest().Genesis, 2)
	var out logBuffer
	c := config{headerSource: "chaintracks=" + dead.URL + "/chaintracks/v2", headerNetwork: "regtest", headerWarmTimeout: 300 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hc, err := openHeaders(ctx, c, slog.New(slog.NewTextHandler(&out, nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer hc.close()
	if err := hc.handle(ctx, hs[0]); err != nil { // in the wait
		t.Fatal(err)
	}
	// Time spent before the wait (the engines' topic wait) is not taken
	// from it: the wait is counted from when it begins.
	time.Sleep(2 * c.headerWarmTimeout)
	began := time.Now()
	if err := hc.wait(ctx); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(began); took < c.headerWarmTimeout {
		t.Fatalf("the wait took %v, less than -header-warm-timeout %v", took, c.headerWarmTimeout)
	}
	if err := hc.handle(ctx, hs[1]); err != nil {
		t.Fatal(err)
	}
	if h, err := hc.tracker.CurrentHeight(ctx); err != nil || h != 2 {
		t.Fatalf("tip %d, %v: the header of the wait was not taken\n%s", h, err, out.String())
	}
}

// A chain that missed a block cannot connect what the lane brings after it:
// that is said, at /healthz and for a height above the tip, until the tip
// moves.
func TestALaneAheadOfTheChainIsSaid(t *testing.T) {
	dead := httptest.NewServer(http.NotFoundHandler())
	dead.Close()
	hs := regtest(t, headers.Regtest().Genesis, 4)
	var out logBuffer
	c := config{headerSource: "chaintracks=" + dead.URL + "/chaintracks/v2", headerNetwork: "regtest", headerWarmTimeout: 100 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hc, err := buildHeaders(ctx, c, slog.New(slog.NewTextHandler(&out, nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer hc.close()
	status := func(path string) int {
		rec := httptest.NewRecorder()
		hc.routes.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec.Code
	}
	deadline := time.Now().Add(10 * time.Second)
	for status("/healthz") != http.StatusOK {
		if time.Now().After(deadline) {
			t.Fatalf("never opened:\n%s", out.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := hc.handle(ctx, hs[0]); err != nil {
		t.Fatal(err)
	}
	ahead := hc.stats.(interface{ LaneAhead() bool })
	still := func(what string) {
		t.Helper()
		if ahead.LaneAhead() || status("/healthz") != http.StatusOK || status("/v1/root/3") != http.StatusNotFound {
			t.Fatalf("%s: ahead %v, /healthz %d, /v1/root/3 %d", what, ahead.LaneAhead(), status("/healthz"), status("/v1/root/3"))
		}
	}
	// Junk with no parent carries no work of its own: it says nothing.
	junk := [][]byte{make([]byte, headers.Size), bytes.Repeat([]byte{0xff}, headers.Size)}
	r := rand.New(rand.NewPCG(1, 2))
	for range 4 {
		j := make([]byte, headers.Size)
		for i := range j {
			j[i] = byte(r.Uint32())
		}
		binary.LittleEndian.PutUint32(j[72:76], 0x1d00ffff) // a target no random hash meets
		junk = append(junk, j)
	}
	for _, j := range junk {
		if err := hc.handle(ctx, j); err != nil {
			t.Fatal(err)
		}
	}
	still("junk with no parent")
	// Headers with work but older than the tip: a branch whose fork point
	// was let go, not a missed block.
	var past chain.Header
	binary.LittleEndian.PutUint32(past[68:72], headers.Regtest().Genesis.Time()-100000)
	past[4] = 1 // a parent nobody holds
	for _, h := range regtest(t, past, 3) {
		if err := hc.handle(ctx, h); err != nil {
			t.Fatal(err)
		}
	}
	still("old headers with no parent")
	// Block 2 is missed. One header with no parent may have come early,
	// and the same header delivered again is still one.
	for range 3 {
		if err := hc.handle(ctx, hs[2]); err != nil {
			t.Fatal(err)
		}
	}
	still("one header with no parent, delivered three times")
	if err := hc.handle(ctx, hs[3]); err != nil {
		t.Fatal(err)
	}
	if !ahead.LaneAhead() || status("/healthz") != http.StatusServiceUnavailable {
		t.Fatalf("two headers with no parent under a flat tip: ahead %v, /healthz %d", ahead.LaneAhead(), status("/healthz"))
	}
	if got := status("/v1/root/3"); got != http.StatusServiceUnavailable {
		t.Errorf("a height above the tip while the lane is ahead: %d, want 503", got)
	}
	if got := status("/v1/root/1"); got != http.StatusOK {
		t.Errorf("a held root: %d", got)
	}
	// The missed block comes: the tip moves, and that is over.
	if err := hc.handle(ctx, hs[1]); err != nil {
		t.Fatal(err)
	}
	if ahead.LaneAhead() || status("/healthz") != http.StatusOK {
		t.Fatalf("after the tip moved: ahead %v, /healthz %d", ahead.LaneAhead(), status("/healthz"))
	}
}
