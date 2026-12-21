package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/shard-common/interest"
	"github.com/lightwebinc/shard-common/objfmt"
)

// openAuth takes any signed message and records the objects handed over.
type openAuth struct {
	mu   sync.Mutex
	objs [][]byte
}

func (*openAuth) Verify(_ string, _ netip.AddrPort, _, sig []byte) ([]byte, bool) {
	if sig == nil {
		return nil, false
	}
	return []byte("bridge"), true
}
func (*openAuth) Admit(string, []byte, interest.TopicID, []byte) interest.Status {
	return interest.StatusUnsupported
}
func (a *openAuth) Object(_ string, _ []byte, _ byte, o []byte) interest.Status {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.objs = append(a.objs, bytes.Clone(o))
	return interest.StatusOK
}
func (*openAuth) Terms(string) []byte { return nil }

// evidenceEngine serves GET /hostEvidence.
type evidenceEngine struct {
	mu sync.Mutex
	he hostEvidence
}

func (e *evidenceEngine) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != evidencePath {
		http.NotFound(w, r)
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	_ = json.NewEncoder(w).Encode(e.he)
}

// TestEvidenceRidesTheRecord: what an engine offers at /hostEvidence goes
// up with its topic, and its sheet is handed over; a changed carrier is
// announced again, and a topic the engine stops offering for goes up bare.
func TestEvidenceRidesTheRecord(t *testing.T) {
	auth := &openAuth{}
	var mu sync.Mutex
	got := map[interest.TopicID]string{}
	rcv, edge, _ := startReceiver(t, interest.ReceiverConfig{
		Policy: &edgePolicy{listed: map[interest.TopicID]bool{interest.TopicID(objfmt.TopicID("tm_a")): true}}, Authorizer: auth,
		OnEvidence: func(_ string, _ []byte, id interest.TopicID, es []interest.Evidence) {
			mu.Lock()
			defer mu.Unlock()
			if es == nil {
				delete(got, id)
				return
			}
			got[id] = string(es[0].Value)
		}})
	_ = rcv
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	kf := filepath.Join(t.TempDir(), "k")
	if err := os.WriteFile(kf, []byte(hex.EncodeToString(key)), 0o600); err != nil {
		t.Fatal(err)
	}
	a, err := newAnnouncer(config{interestUpstream: edge, interestBind: "[::1]:0", interestLabel: "ev-test", interestKeyFile: kf},
		[]string{"tm_a"}, nil, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.Serve(ctx) }()
	defer func() { cancel(); <-done }()

	eng := &evidenceEngine{he: hostEvidence{Sheets: []string{hex.EncodeToString([]byte("sheet"))},
		Topics: map[string]string{"tm_a": hex.EncodeToString([]byte("carrier 1"))}}}
	srv := httptest.NewServer(eng)
	defer srv.Close()
	fo, err := newFollower(config{engine: srv.URL, topics: "tm_a", topicsEvery: 50 * time.Millisecond}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	fo.evidence = a.setEvidence
	id := interest.TopicID(objfmt.TopicID("tm_a"))
	wait := func(what string, cond func() bool) {
		t.Helper()
		for end := time.Now().Add(5 * time.Second); !cond(); {
			if time.Now().After(end) {
				t.Fatalf("timed out: %s", what)
			}
			fo.offerEvidence(ctx)
			time.Sleep(20 * time.Millisecond)
		}
	}
	seen := func() string { mu.Lock(); defer mu.Unlock(); return got[id] }
	wait("carrier 1 at the edge", func() bool { return seen() == "carrier 1" })
	wait("the sheet handed over", func() bool {
		auth.mu.Lock()
		defer auth.mu.Unlock()
		return len(auth.objs) == 1 && string(auth.objs[0]) == "sheet"
	})
	eng.mu.Lock()
	eng.he.Topics["tm_a"] = hex.EncodeToString([]byte("carrier 2"))
	eng.mu.Unlock()
	wait("carrier 2 at the edge", func() bool { return seen() == "carrier 2" })
	eng.mu.Lock()
	eng.he.Topics = map[string]string{}
	eng.mu.Unlock()
	wait("evidence gone", func() bool { return seen() == "" })
}
