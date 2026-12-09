package headers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/lightwebinc/bheader/chain"
)

// The lane-to-answer path of each kind of chain: a header off the lane into
// the chain, a root asked in process, a root asked over the read API.

const benchHeaders = 4096

func benchChain(b *testing.B) [][]byte {
	b.Helper()
	return regtestChain(b, Regtest().Genesis, benchHeaders, 1)
}

func BenchmarkLaneStore(b *testing.B) {
	hs := benchChain(b)
	ctx := context.Background()
	g := Regtest().Genesis.Hash()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i += len(hs) {
		b.StopTimer()
		s, _ := New(Options{Anchor: Anchor{Hash: chainhash.Hash(g)}, MinBits: 0x207fffff})
		b.StartTimer()
		for j := 0; j < len(hs) && i+j < b.N; j++ {
			if _, err := s.Observe(ctx, hs[j]); err != nil {
				b.Fatal(err)
			}
		}
	}
}

func BenchmarkLaneFull(b *testing.B) {
	hs := benchChain(b)
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i += len(hs) {
		b.StopTimer()
		f := newFull(b, "")
		b.StartTimer()
		for j := 0; j < len(hs) && i+j < b.N; j++ {
			if err := f.Handle(ctx, hs[j]); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		_ = f.Close()
		b.StartTimer()
	}
}

func BenchmarkLaneFullOnDisk(b *testing.B) {
	hs := benchChain(b)
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i += len(hs) {
		b.StopTimer()
		f := newFull(b, b.TempDir())
		b.StartTimer()
		for j := 0; j < len(hs) && i+j < b.N; j++ {
			if err := f.Handle(ctx, hs[j]); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		_ = f.Close()
		b.StartTimer()
	}
}

func BenchmarkRootStore(b *testing.B) {
	hs := benchChain(b)
	ctx := context.Background()
	g := Regtest().Genesis.Hash()
	s, _ := New(Options{Anchor: Anchor{Hash: chainhash.Hash(g)}, MinBits: 0x207fffff})
	for _, h := range hs {
		_, _ = s.Observe(ctx, h)
	}
	tr := NewTracker(s)
	root := rootOf(hs[1000])
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if ok, err := tr.IsValidRootForHeight(ctx, root, 1001); !ok || err != nil {
			b.Fatal(ok, err)
		}
	}
}

func BenchmarkRootFull(b *testing.B) {
	hs := benchChain(b)
	ctx := context.Background()
	f := newFull(b, "")
	defer func() { _ = f.Close() }()
	for _, h := range hs {
		_ = f.Handle(ctx, h)
	}
	root := rootOf(hs[1000])
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if ok, err := f.IsValidRootForHeight(ctx, root, 1001); !ok || err != nil {
			b.Fatal(ok, err)
		}
	}
}

func benchRoute(b *testing.B, h http.Handler) {
	b.Helper()
	req := httptest.NewRequest(http.MethodGet, "/v1/root/"+strconv.Itoa(1001), nil)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			b.Fatal(w.Code)
		}
	}
}

func BenchmarkRootRouteStore(b *testing.B) {
	hs := benchChain(b)
	g := Regtest().Genesis.Hash()
	s, _ := New(Options{Anchor: Anchor{Hash: chainhash.Hash(g)}, MinBits: 0x207fffff})
	for _, h := range hs {
		_, _ = s.Observe(context.Background(), h)
	}
	benchRoute(b, (&API{Store: s}).Handler())
}

func BenchmarkRootRouteFull(b *testing.B) {
	hs := benchChain(b)
	f := newFull(b, "")
	defer func() { _ = f.Close() }()
	for _, h := range hs {
		_ = f.Handle(context.Background(), h)
	}
	benchRoute(b, (&API{Routes: f.Handler("bench")}).Handler())
}

var _ = chain.Size
