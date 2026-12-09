package main

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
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
// answers nothing until the chain gets there, on a private chain's profile.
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
	// Height 5 is held and 11 is not: neither is answered, because the
	// chain cannot tell "not held yet" from "no such header".
	for _, path := range []string{"/v1/root/5", "/v1/root/11", "/v1/tip", "/chaintracks/v2/height", "/healthz"} {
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
				if _, err := hc.tracker.IsValidRootForHeight(ctx, &root, uint32(n)); err != nil {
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
