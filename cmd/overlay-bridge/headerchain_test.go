package main

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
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
	c := config{headerSource: "chaintracks=" + srv.URL + "/chaintracks/v2", headerDir: dir, headerMinBits: easyBits, headerWarmTimeout: 10 * time.Second}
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
	if p, err := headerProfile(config{headerMinBits: easyBits}); err != nil || p.Name != "regtest" {
		t.Errorf("the regression-test floor: %v", err)
	}
	if _, err := headerProfile(config{headerMinBits: 0x1d00ffff}); err == nil {
		t.Error("a public network's floor names no network")
	}
	if p, err := headerProfile(config{headerMinBits: 0x1d00ffff, headerNetwork: "main"}); err != nil || p.Name != "main" {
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
	for _, bad := range []string{"chaintracks", "p2p=http://192.0.2.1", "bulk=ftp://192.0.2.1", ","} {
		if _, err := headerSources(bad); err == nil {
			t.Errorf("%q made a source", bad)
		}
	}
}
