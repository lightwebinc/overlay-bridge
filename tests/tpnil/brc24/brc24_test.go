//go:build tpnil

// Package brc24 replays the TPNIL BRC-24 lookup boundary vectors through
// go-overlay-services' real HTTP routes, in front of an engine that records
// the question it is asked and answers what each vector states, and points
// go-sdk's lookup facilitator at the running server. Each result must equal
// the go-overlay-services observation the vector file records.
//
//	TPNIL_BRC24_VECTORS=<vectors.json> go -C tests/tpnil/brc24 test -tags tpnil -count=1 -v ./...
package brc24

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"os"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-overlay-services/pkg/core/engine"
	"github.com/bsv-blockchain/go-overlay-services/pkg/core/gasp"
	server "github.com/bsv-blockchain/go-overlay-services/pkg/server"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/overlay"
	"github.com/bsv-blockchain/go-sdk/overlay/lookup"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/gofiber/fiber/v2"
)

// standIn is an engine whose Lookup records the question and returns the
// answer, or the refusal, the current vector states.
type standIn struct {
	mu     sync.Mutex
	asked  *lookup.LookupQuestion
	calls  int
	answer *lookup.LookupAnswer
	refuse error
}

func (s *standIn) Lookup(_ context.Context, q *lookup.LookupQuestion) (*lookup.LookupAnswer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.asked = &lookup.LookupQuestion{Service: q.Service, Query: append(json.RawMessage(nil), q.Query...)}
	s.calls++
	return s.answer, s.refuse
}

func (s *standIn) set(answer *lookup.LookupAnswer, refuse error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.asked, s.calls, s.answer, s.refuse = nil, 0, answer, refuse
}

func (s *standIn) seen() (*lookup.LookupQuestion, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.asked, s.calls
}

var errUnused = errors.New("not used by the boundary harness")

func (*standIn) Submit(context.Context, overlay.TaggedBEEF, engine.SumbitMode, engine.OnSteakReady) (overlay.Steak, error) {
	return nil, errUnused
}
func (*standIn) GetUTXOHistory(context.Context, *engine.Output, func(*transaction.Beef, uint32, uint32) bool, uint32) (*engine.Output, error) {
	return nil, errUnused
}
func (*standIn) SyncAdvertisements(context.Context) error { return errUnused }
func (*standIn) StartGASPSync(context.Context) error      { return errUnused }
func (*standIn) ProvideForeignSyncResponse(context.Context, *gasp.InitialRequest, string) (*gasp.InitialResponse, error) {
	return nil, errUnused
}
func (*standIn) ProvideForeignGASPNode(context.Context, *transaction.Outpoint, *transaction.Outpoint, string) (*gasp.Node, error) {
	return nil, errUnused
}
func (*standIn) ListTopicManagers() map[string]*overlay.MetaData          { return nil }
func (*standIn) ListLookupServiceProviders() map[string]*overlay.MetaData { return nil }
func (*standIn) GetDocumentationForLookupServiceProvider(string) (string, error) {
	return "", errUnused
}
func (*standIn) GetDocumentationForTopicManager(string) (string, error) { return "", errUnused }
func (*standIn) HandleNewMerkleProof(context.Context, *chainhash.Hash, *transaction.MerklePath) error {
	return errUnused
}

// The vector file, as far as this harness reads it.
type question struct {
	Service string          `json:"service"`
	Query   json.RawMessage `json:"query"`
}

type engineAnswer struct {
	Type    string `json:"type"`
	Outputs []struct {
		Beef        []int  `json:"beef"`
		BeefHex     string `json:"beefHex"`
		OutputIndex uint32 `json:"outputIndex"`
		Context     []int  `json:"context"`
	} `json:"outputs"`
	Result json.RawMessage `json:"result"`
}

type vectorFile struct {
	Vectors []struct {
		ID    string `json:"id"`
		Input struct {
			Body         *string           `json:"body"`
			Headers      map[string]string `json:"headers"`
			EngineAnswer *engineAnswer     `json:"engineAnswer"`
			EngineError  string            `json:"engineError"`
			Server       string            `json:"server"`
			Question     *question         `json:"question"`
		} `json:"input"`
		Observations []struct {
			Implementation string          `json:"implementation"`
			Evidence       string          `json:"evidence"`
			Result         json.RawMessage `json:"result"`
		} `json:"observations"`
	} `json:"vectors"`
}

// recorded is one go-overlay-services observation.
type recorded struct {
	Rejected       bool            `json:"rejected"`
	HTTPStatus     json.RawMessage `json:"httpStatus"`
	EngineAsked    *question       `json:"engineAsked"`
	ContentType    string          `json:"contentType"`
	Body           json.RawMessage `json:"body"`
	NotExpressible string          `json:"notExpressible"`
}

// status reads httpStatus, which is one number or one per registration.
func (r recorded) status(t *testing.T, id, variant string) int {
	var one int
	if json.Unmarshal(r.HTTPStatus, &one) == nil {
		return one
	}
	var each map[string]int
	if err := json.Unmarshal(r.HTTPStatus, &each); err != nil {
		t.Fatalf("%s: recorded httpStatus: %v", id, err)
	}
	s, ok := each[variant]
	if !ok {
		t.Fatalf("%s: no recorded httpStatus for %s", id, variant)
	}
	return s
}

// toAnswer builds the engine's answer from a vector. An answer with context
// cannot be built: the answer type has no such member, which is what the
// vector that carries one records for this server.
func toAnswer(t *testing.T, id string, a *engineAnswer) *lookup.LookupAnswer {
	out := &lookup.LookupAnswer{Type: lookup.AnswerType(a.Type)}
	for _, o := range a.Outputs {
		item := &lookup.OutputListItem{OutputIndex: o.OutputIndex}
		if o.BeefHex != "" {
			b, err := hex.DecodeString(o.BeefHex)
			if err != nil {
				t.Fatalf("%s: beefHex: %v", id, err)
			}
			item.Beef = b
		} else {
			item.Beef = make([]byte, len(o.Beef))
			for i, v := range o.Beef {
				item.Beef[i] = byte(v)
			}
		}
		out.Outputs = append(out.Outputs, item)
	}
	if len(a.Result) > 0 {
		var v any
		if err := json.Unmarshal(a.Result, &v); err != nil {
			t.Fatalf("%s: engineAnswer.result: %v", id, err)
		}
		out.Result = v
	}
	return out
}

func TestTPNIL_BRC24LookupBoundaryRuntime(t *testing.T) {
	path := os.Getenv("TPNIL_BRC24_VECTORS")
	if path == "" {
		t.Fatal("TPNIL_BRC24_VECTORS is required")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var vf vectorFile
	if err := json.Unmarshal(raw, &vf); err != nil {
		t.Fatal(err)
	}

	type variant struct {
		name string
		base string
		eng  *standIn
	}
	var variants []variant
	for _, name := range []string{"RegisterRoutes", "RegisterRoutesWithErrorHandler"} {
		eng := &standIn{}
		cfg := server.DefaultRegisterRoutesConfig
		cfg.Engine = eng
		app := fiber.New(fiber.Config{DisableStartupMessage: true})
		if name == "RegisterRoutes" {
			server.RegisterRoutes(app, &cfg)
		} else {
			// RegisterRoutesWithErrorHandler builds and returns a new app with the
			// package's error handler; the caller serves the returned app.
			app = server.RegisterRoutesWithErrorHandler(app, &cfg)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		go func(a *fiber.App) { _ = a.Listener(ln) }(app)
		defer func(a *fiber.App) { _ = a.Shutdown() }(app)
		base := "http://" + ln.Addr().String()
		waitUp(t, base)
		variants = append(variants, variant{name, base, eng})
	}

	// The answer a vector gets when it states none: that of
	// brc24.response.output-list.
	fixed := &lookup.LookupAnswer{Type: lookup.AnswerTypeOutputList, Outputs: []*lookup.OutputListItem{{Beef: []byte{1, 2, 3}, OutputIndex: 0}}}

	// The set is named, not counted: a duplicated vector must not stand in for
	// one that is missing.
	want := []string{
		"brc24.request.service-and-query", "brc24.request.empty-query-object", "brc24.request.missing-service",
		"brc24.request.legacy-provider-field", "brc24.request.missing-query", "brc24.request.query-null",
		"brc24.request.query-string", "brc24.request.query-array", "brc24.request.not-json",
		"brc24.request.unsupported-service", "brc24.response.output-list", "brc24.response.context",
		"brc24.response.empty-output-list", "brc24.response.octet-stream", "brc24.response.freeform",
		"brc24.response.client-decoding",
	}
	done := map[string]bool{}
	mark := func(id string) {
		if done[id] {
			t.Fatalf("%s: vector appears twice in the file", id)
		}
		done[id] = true
	}

	for _, v := range vf.Vectors {
		if v.ID == "brc24.response.client-decoding" {
			var wantAnswer json.RawMessage
			for _, o := range v.Observations {
				if o.Implementation == "go-sdk-facilitator" && o.Evidence == "runtime" {
					wantAnswer = o.Result
				}
			}
			if wantAnswer == nil || v.Input.Question == nil || v.Input.EngineAnswer == nil {
				t.Fatalf("%s: needs a question, an engine answer and a runtime go-sdk-facilitator observation", v.ID)
			}
			for _, x := range variants {
				x.eng.set(toAnswer(t, v.ID, v.Input.EngineAnswer), nil)
				got, err := (&lookup.HTTPSOverlayLookupFacilitator{Client: http.DefaultClient}).Lookup(
					context.Background(), x.base, &lookup.LookupQuestion{Service: v.Input.Question.Service, Query: v.Input.Question.Query})
				if err != nil {
					t.Fatalf("%s under %s: the go-sdk facilitator: %v", v.ID, x.name, err)
				}
				// The client's answer in the vector's form: bytes as number lists.
				type item struct {
					Beef        []int  `json:"beef"`
					OutputIndex uint32 `json:"outputIndex"`
				}
				decoded := struct {
					Type    string `json:"type"`
					Outputs []item `json:"outputs"`
				}{Type: string(got.Type)}
				for _, o := range got.Outputs {
					it := item{OutputIndex: o.OutputIndex, Beef: make([]int, len(o.Beef))}
					for i, b := range o.Beef {
						it.Beef[i] = int(b)
					}
					decoded.Outputs = append(decoded.Outputs, it)
				}
				gotJSON, _ := json.Marshal(decoded)
				if !sameJSON(gotJSON, wantAnswer) {
					t.Fatalf("%s under %s: the go-sdk facilitator decoded %s, recorded %s", v.ID, x.name, gotJSON, wantAnswer)
				}
			}
			t.Logf("BRC24 %s runtime: go-sdk's facilitator decodes the server's answer under both registrations; matches the recorded observation", v.ID)
			mark(v.ID)
			continue
		}

		var rec *recorded
		source := false
		for _, o := range v.Observations {
			if o.Implementation == "go-overlay-services" {
				rec = &recorded{}
				if err := json.Unmarshal(o.Result, rec); err != nil {
					t.Fatalf("%s recorded result: %v", v.ID, err)
				}
				source = o.Evidence == "source"
			}
		}
		if rec == nil {
			t.Fatalf("%s: no go-overlay-services observation recorded", v.ID)
		}
		if source {
			// A source observation states why no run can show the case. The one
			// such case is an answer with context: require that the vector asks
			// for context and that the answer type still cannot carry it.
			wantsContext := false
			if v.Input.EngineAnswer != nil {
				for _, o := range v.Input.EngineAnswer.Outputs {
					wantsContext = wantsContext || len(o.Context) > 0
				}
			}
			if rec.NotExpressible == "" || !wantsContext {
				t.Fatalf("%s: a source observation this harness does not know", v.ID)
			}
			if _, has := reflect.TypeOf(lookup.OutputListItem{}).FieldByName("Context"); has {
				t.Fatalf("%s: go-sdk's lookup.OutputListItem has a Context member now; the recorded observation is stale", v.ID)
			}
			t.Logf("BRC24 %s source: go-sdk's lookup.OutputListItem has no context member, so the engine cannot return one; matches the recorded observation", v.ID)
			mark(v.ID)
			continue
		}
		if v.Input.Body == nil {
			t.Fatalf("%s: no request body", v.ID)
		}

		var seen []string
		for _, x := range variants {
			answer := fixed
			if v.Input.EngineAnswer != nil {
				for _, o := range v.Input.EngineAnswer.Outputs {
					if len(o.Context) > 0 {
						// Only the octet-stream vector reaches here with context: this
						// server answers it in JSON, and the recorded observation
						// compares status and content type alone.
						if len(rec.Body) > 0 {
							t.Fatalf("%s: a recorded body for an answer whose context this engine cannot return", v.ID)
						}
					}
				}
				answer = toAnswer(t, v.ID, v.Input.EngineAnswer)
			}
			var refuse error
			if v.Input.EngineError != "" {
				answer, refuse = nil, errors.New(v.Input.EngineError)
			}
			x.eng.set(answer, refuse)

			status, contentType, body := post(t, x.base, *v.Input.Body, v.Input.Headers)
			asked, calls := x.eng.seen()
			if calls > 1 {
				t.Fatalf("%s under %s: one request reached the engine %d times", v.ID, x.name, calls)
			}
			if want := rec.status(t, v.ID, x.name); status != want {
				t.Fatalf("%s under %s: HTTP %d, recorded %d (%s)", v.ID, x.name, status, want, body)
			}
			if rec.Rejected == (status >= 200 && status < 300) {
				t.Fatalf("%s under %s: recorded rejected=%v with HTTP %d", v.ID, x.name, rec.Rejected, status)
			}
			switch {
			case rec.EngineAsked == nil && asked != nil && (rec.Rejected || len(rec.Body) == 0 && rec.ContentType == ""):
				t.Fatalf("%s under %s: the engine was asked %s %s; recorded as not asked", v.ID, x.name, asked.Service, asked.Query)
			case rec.EngineAsked != nil:
				if asked == nil {
					t.Fatalf("%s under %s: the engine was not asked; recorded %s %s", v.ID, x.name, rec.EngineAsked.Service, rec.EngineAsked.Query)
				}
				if asked.Service != rec.EngineAsked.Service || !sameJSON(asked.Query, rec.EngineAsked.Query) {
					t.Fatalf("%s under %s: the engine was asked %q %s, recorded %q %s", v.ID, x.name, asked.Service, asked.Query, rec.EngineAsked.Service, rec.EngineAsked.Query)
				}
			}
			if rec.ContentType != "" {
				base, _, _ := mime.ParseMediaType(contentType)
				if base != rec.ContentType {
					t.Fatalf("%s under %s: content type %q, recorded %q", v.ID, x.name, contentType, rec.ContentType)
				}
			}
			if len(rec.Body) > 0 && !sameJSON(body, rec.Body) {
				t.Fatalf("%s under %s: body %s, recorded %s", v.ID, x.name, body, rec.Body)
			}
			what := fmt.Sprintf("%s HTTP %d", x.name, status)
			if asked != nil {
				what += fmt.Sprintf(", engine asked %q %s", asked.Service, asked.Query)
			} else {
				what += ", engine not asked"
			}
			if len(rec.Body) > 0 {
				what += fmt.Sprintf(", body %s", bytes.TrimSpace(body))
			} else if rec.ContentType != "" {
				what += ", " + contentType
			}
			seen = append(seen, what)
		}
		t.Logf("BRC24 %s runtime: %s; matches the recorded go-overlay-services observation", v.ID, strings.Join(seen, "; "))
		mark(v.ID)
	}

	sort.Strings(want)
	for _, id := range want {
		if !done[id] {
			t.Fatalf("%s: not in the vector file", id)
		}
	}
	if len(done) != len(want) {
		t.Fatalf("the file has %d vectors this harness replays, the harness names %d", len(done), len(want))
	}
	t.Logf("BRC24 runtime: %d vectors replayed against go-overlay-services: every one through its HTTP routes but brc24.response.context, which is a source observation", len(done))
}

func sameJSON(a, b []byte) bool {
	var x, y any
	return json.Unmarshal(a, &x) == nil && json.Unmarshal(b, &y) == nil && reflect.DeepEqual(x, y)
}

func post(t *testing.T, base, body string, headers map[string]string) (int, string, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, base+"/lookup", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, resp.Header.Get("Content-Type"), b
}

func waitUp(t *testing.T, base string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		c, err := net.DialTimeout("tcp", strings.TrimPrefix(base, "http://"), 200*time.Millisecond)
		if err == nil {
			_ = c.Close()
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("server at %s did not come up", base)
}
