package headers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
	"github.com/lightwebinc/bheader/api"
	"github.com/lightwebinc/bheader/chain"
	"github.com/lightwebinc/bheader/tracker"
)

// LaneSource is the name the header lane has among a Full's sources.
const LaneSource = "lane"

// regtestGenesis is the header at height 0 of a regression-test chain.
const regtestGenesis = "0100000000000000000000000000000000000000000000000000000000000000000000003ba3edfd7a7b12b27ac72c3e67768f617fc81bc3888a51323a9fb8aa4b1e5e4adae5494dffff7f2002000000"

// Regtest is the profile of a regression-test chain: the standard genesis,
// no difficulty rule, and no target easier than the network's limit. It is
// named regtest because a wallet's chain tracker client checks that name.
func Regtest() *chain.Params {
	p, err := chain.Custom([]byte(`{"name": "regtest", "genesis": "` + regtestGenesis + `", "pow_limit": "207fffff", "min_bits": "207fffff"}`))
	if err != nil {
		panic(err)
	}
	return p
}

// FullOptions configures a Full.
type FullOptions struct {
	// Params is the network. Required.
	Params *chain.Params
	// Dir is where the headers are kept. Empty keeps them in memory, and
	// they are fetched again at the next start.
	Dir string
	Log *slog.Logger
}

// Full is the whole header chain, from the network's first header, held to
// every rule the network holds a header to: its work, the difficulty rule,
// the checkpoints, its time. Where a Store is a tail that begins at an
// anchor and asks the anchor for everything the lane did not carry, a Full
// asks nobody: every root it answers is from a header it checked itself.
//
// The header lane is one of its sources and, like the others, only
// proposes. A header the lane delivers is offered to the chain and stored
// only when it passes; one that does not is counted and never stored. The
// other sources (a chaintracks service, bulk files) bring the history the
// lane never carried and the headers it missed while the bridge was down.
//
// With Dir set the chain is on disk, checked again at every start, so a
// restart does not turn the host's own record into someone else's.
type Full struct {
	t *tracker.Tracker

	// hold is set while the chain is known to be behind its sources.
	hold atomic.Bool
	// claimed is the height the followed sources say the chain goes to.
	claimed atomic.Uint32
	// known is the greatest height a followed source last claimed, whatever
	// became of the source since.
	known atomic.Uint32

	observed, rejected, orphaned atomic.Uint64
	answered, misses             atomic.Uint64

	// The distinct lane headers with no parent held that carry their own
	// work and are newer than the tip, under the tip aheadTip: the chain
	// may have missed a block.
	aheadMu  sync.Mutex
	aheadTip chain.Hash
	ahead    map[chain.Hash]struct{}
}

// LaneAheadAfter is how many distinct headers the lane brings with no
// parent held, each with its own work and newer than the tip, under a tip
// that does not change, before the lane is said to be ahead: one may be a
// header that came before its parent.
const LaneAheadAfter = 2

// LaneAhead reports whether the lane is bringing headers with valid work
// that the chain cannot connect: most likely it missed a block, which the
// lane brings once and only a source gives back. It ends when the tip
// changes, by height or by hash.
func (f *Full) LaneAhead() bool {
	f.aheadMu.Lock()
	defer f.aheadMu.Unlock()
	return len(f.ahead) >= LaneAheadAfter && f.aheadTip == f.t.Tip().Hash
}

// laneOrphan weighs one header of the lane's with no parent held. Only a
// header that could be a block above the tip counts: its hash meets the
// target its own bits name, those bits are no easier than the network
// allows, and its time is later than the tip's. A header that is junk, or
// an old one whose fork point was let go, says nothing of a missed block.
// The same header delivered twice counts once.
func (f *Full) laneOrphan(h *chain.Header) {
	tip := f.t.Tip()
	if !ownWork(f.t.Params(), tip.Header.Bits(), h) || h.Time() <= tip.Header.Time() {
		return
	}
	f.aheadMu.Lock()
	defer f.aheadMu.Unlock()
	if f.ahead == nil || f.aheadTip != tip.Hash {
		f.aheadTip, f.ahead = tip.Hash, map[chain.Hash]struct{}{}
	}
	if len(f.ahead) < LaneAheadAfter {
		f.ahead[h.Hash()] = struct{}{}
	}
}

// AheadEasiest is how much easier than the tip's target a header with no
// parent may be and still count toward LaneAhead: difficulty does not fall
// by that much in the few blocks a gap in the lane spans, and a header at
// the network's limit, cheap to make on a network whose blocks are far
// harder, does not count.
const AheadEasiest = 4

// ownWork reports whether a header carries the work its bits claim, at bits
// the network allows and within AheadEasiest of the tip's target: what can
// be checked of a header with no parent.
func ownWork(p *chain.Params, tipBits uint32, h *chain.Header) bool {
	return targetAllowed(p, tipBits, h.Bits()) && func() bool {
		target, _ := chain.Target(h.Bits())
		return chain.Meets(h.Hash(), target)
	}()
}

// targetAllowed reports whether bits name a target no easier than the
// network's limit, its floor, and AheadEasiest times the tip's target. On a
// regression-test chain the tip is at the limit, so it allows anything the
// network does.
func targetAllowed(p *chain.Params, tipBits, bits uint32) bool {
	target, err := chain.Target(bits)
	if err != nil {
		return false
	}
	for _, floor := range []uint32{p.PowLimit, p.MinBits} {
		if floor == 0 {
			continue
		}
		easiest, err := chain.Target(floor)
		if err != nil || target.Cmp(easiest) > 0 {
			return false
		}
	}
	tipTarget, err := chain.Target(tipBits)
	if err != nil {
		return false
	}
	return target.Cmp(new(big.Int).Mul(tipTarget, big.NewInt(AheadEasiest))) <= 0
}

var _ chaintracker.ChainTracker = (*Full)(nil)

// NewFull opens the chain, loading and checking what Dir holds.
func NewFull(o FullOptions) (*Full, error) {
	if o.Params == nil {
		return nil, errors.New("headers: a network profile is required")
	}
	t, err := tracker.New(tracker.Options{Params: o.Params, Dir: o.Dir, Log: o.Log})
	if err != nil {
		return nil, err
	}
	return &Full{t: t}, nil
}

// ErrBehind is the answer to a root asked while the chain is held: it is
// known to be behind its sources, and cannot say what a height commits to.
var ErrBehind = errors.New("headers: the chain has not caught up with its sources yet")

// Hold stops (true) or starts (false) the chain answering. A chain that is
// behind holds no header at a height that exists, and "no such header"
// would be a wrong answer there: while held, the read API answers 503 but
// for a height the chain holds, and IsValidRootForHeight an error. Headers
// are taken as ever.
func (f *Full) Hold(on bool) { f.hold.Store(on) }

// NearTip is how close to the tip a root that does not match is "not yet"
// and not "no": at the tip and the block below it the chain may hold a
// header a competing branch is about to replace, so a root asked there and
// not found is left to be asked again.
const NearTip = 2

// ErrNotYet is the answer to a root the chain cannot refuse yet: its height
// is above the tip, or within NearTip of it and the root is not the one
// held. It is an error, never false, so a block the chain is about to take
// is not read as a forged proof. errors.As finds its NotYet method.
var ErrNotYet error = notYet{}

type notYet struct{}

func (notYet) Error() string {
	return "headers: the chain does not hold that height for certain yet"
}

// NotYet marks the error for a verifier that keeps "not yet" apart from a
// tracker that failed.
func (notYet) NotYet() bool { return true }

// SetClaimed records the height the followed sources claim, for Gate.
func (f *Full) SetClaimed(h uint32) { f.claimed.Store(h) }

// SetKnown records the greatest height a followed source last claimed,
// whether or not that source still counts toward opening; the caller lets
// the claim of a source long failed or set aside lapse. Once the chain answers, a height
// above its tip and at or below this one is "cannot say" (503), not "no
// such header": a source said the chain goes there.
func (f *Full) SetKnown(h uint32) { f.known.Store(h) }

// Gate reports whether the chain is held behind its sources, and how many
// blocks the followed sources claim above the tip.
func (f *Full) Gate() (held bool, lag uint32) {
	if c, tip := f.claimed.Load(), f.t.Tip().Height; c > tip {
		lag = c - tip
	}
	return f.hold.Load(), lag
}

// Tracker is the chain itself, for the sources that feed it.
func (f *Full) Tracker() *tracker.Tracker { return f.t }

// Close releases the directory.
func (f *Full) Close() error { return f.t.Close() }

// Handle consumes one header off the lane. It satisfies lanes.Handler for
// objfmt.ClassBlockHeader.
//
// A header that breaks a rule is refused with ErrProofOfWork, as a Store
// refuses one, so the lane counts it as rejected. A header whose parent is
// not held yet is not an error: the lane is a live tail, and the header
// comes again from a source that has its parent. A storage failure is
// returned as it is; the bridge stops and is started again.
func (f *Full) Handle(_ context.Context, hdr []byte) error {
	if len(hdr) != Size {
		f.rejected.Add(1)
		return ErrHeaderSize
	}
	h := chain.Header(hdr)
	_, err := f.t.Offer(h, LaneSource)
	switch {
	case err == nil:
		f.observed.Add(1)
		return nil
	case errors.Is(err, tracker.ErrStorage):
		return err
	case errors.Is(err, tracker.ErrOrphan), errors.Is(err, tracker.ErrDeep), errors.Is(err, tracker.ErrFull):
		f.orphaned.Add(1)
		if errors.Is(err, tracker.ErrOrphan) {
			f.laneOrphan(&h)
		}
		return nil
	}
	f.rejected.Add(1)
	return fmt.Errorf("%w: %s", ErrProofOfWork, tracker.Reason(err))
}

// IsValidRootForHeight reports whether root is the merkle root the chain
// holds at height. While the chain cannot say (it has not passed its last
// checkpoint, or storage failed) the answer is an error, never false: an
// outage is not a forged proof. A root that does not match above the tip, or
// within NearTip of it, is ErrNotYet: the tip is read before the root, so a
// header that arrives in between cannot turn "not yet" into "no".
func (f *Full) IsValidRootForHeight(_ context.Context, root *chainhash.Hash, height uint32) (bool, error) {
	if root == nil {
		return false, nil
	}
	if f.hold.Load() {
		f.misses.Add(1)
		return false, ErrBehind
	}
	tip := f.t.Tip().Height
	ok, err := f.t.Verify(chain.Hash(*root), height)
	if err != nil {
		f.misses.Add(1)
		return false, err
	}
	if !ok && uint64(height)+NearTip > uint64(tip) {
		f.misses.Add(1)
		return false, ErrNotYet
	}
	if _, held := f.t.ByHeight(height); held {
		f.answered.Add(1)
	} else {
		f.misses.Add(1)
	}
	return ok, nil
}

// CurrentHeight is the tip's height.
func (f *Full) CurrentHeight(context.Context) (uint32, error) { return f.t.Tip().Height, nil }

// Stats is the chain's counters in a Store's terms. Replaced counts the
// headers kept on branches and the changes of the best chain. Every root
// answered is the chain's own (FromChain); FromLane, FromHistory and
// FromFallback stay zero, because nothing is asked of an anchor.
func (f *Full) Stats() Stats {
	st := f.t.Stats()
	lane := st.Sources[LaneSource]
	return Stats{
		Observed:  f.observed.Load(),
		Rejected:  f.rejected.Load(),
		Orphaned:  f.orphaned.Load(),
		Replaced:  lane.Branched + st.Reorgs,
		TipHeight: st.Tip.Height,
		Heights:   int(st.Tip.Height) + 1,
		FromChain: f.answered.Load(),
		Misses:    f.misses.Load(),
	}
}

// WarmStats is a finished warm-up of nothing: a Full has no anchor to warm
// from.
func (f *Full) WarmStats() WarmStats { return WarmStats{Done: true} }

// Handler is the read API over the chain: the native /v1 routes a Store
// serves, the chaintracks v2 routes with their event streams, and the
// routes a wallet's chain tracker setting calls. It keeps "this chain has
// no such header" (404) apart from "this chain cannot say" (503): the
// second is the answer to every route while the chain has not passed its
// last checkpoint or lost its storage. Held behind its sources, a lookup by
// height at or below the tip is answered from the chain; a height above the
// tip and every other route are "cannot say".
//
// /healthz answers "ok" as a Store's does, and 503 with the reason when the
// chain cannot say. /metrics and /v1/sources always answer: they are how an
// operator sees why.
func (f *Full) Handler(version string) http.Handler {
	next := (&api.Server{Tracker: f.t, Version: version}).Handler()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metrics", "/v1/sources":
			next.ServeHTTP(w, r)
			return
		case "/healthz":
			st := f.t.Stats()
			switch {
			case st.Failed:
				http.Error(w, "storage failed", http.StatusServiceUnavailable)
			case !st.Ready:
				http.Error(w, "the chain has not passed its last checkpoint", http.StatusServiceUnavailable)
			case f.hold.Load():
				http.Error(w, "the chain has not caught up with its sources", http.StatusServiceUnavailable)
			case f.LaneAhead():
				http.Error(w, "the header lane brings headers with valid work that do not connect to the chain: a block may have been missed, and a header source gives it back", http.StatusServiceUnavailable)
			default:
				_, _ = w.Write([]byte("ok"))
			}
			return
		}
		lookup := strings.Contains(r.URL.Path, "/root/") || strings.Contains(r.URL.Path, "/header/")
		// Only a height can be "not held yet": a hash the chain does not
		// hold stays "no such header".
		byHeight := strings.Contains(r.URL.Path, "/root/") || strings.Contains(r.URL.Path, "/header/height/")
		held := f.hold.Load()
		// Held, the chain still answers a height it holds: being behind
		// makes what is above the tip unknown, not what is below it.
		if held && !byHeight {
			if lookup {
				f.misses.Add(1)
			}
			w.Header().Set("Retry-After", "5")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"the chain has not caught up with its sources yet"}` + "\n"))
			return
		}
		if !lookup {
			next.ServeHTTP(w, r)
			return
		}
		rec := &statusWriter{ResponseWriter: w, behind: byHeight && (held || f.known.Load() > f.t.Tip().Height || f.LaneAhead())}
		next.ServeHTTP(rec, r)
		if rec.code == 0 || rec.code == http.StatusOK {
			f.answered.Add(1)
		} else {
			f.misses.Add(1)
		}
	})
}

// statusWriter records the status of an answer. With behind set it turns
// "no such header" (404) into "cannot say" (503): a source claimed a height
// above the tip, so what the chain does not hold may yet exist. A height the
// chain holds is answered as it is.
type statusWriter struct {
	http.ResponseWriter
	code   int
	behind bool
	hushed bool // the route's own body is dropped: ours was written
}

func (s *statusWriter) WriteHeader(code int) {
	s.code = code
	if s.behind && code == http.StatusNotFound {
		s.code, s.hushed = http.StatusServiceUnavailable, true
		h := s.Header()
		h.Del("Content-Length")
		h.Set("Retry-After", "5")
		h.Set("Content-Type", "application/json")
		s.ResponseWriter.WriteHeader(http.StatusServiceUnavailable)
		_, _ = s.ResponseWriter.Write([]byte(`{"error":"the chain does not hold that yet: a source claims more than it has given"}` + "\n"))
		return
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusWriter) Write(b []byte) (int, error) {
	if s.hushed {
		return len(b), nil
	}
	return s.ResponseWriter.Write(b)
}

// Unwrap lets a route reach the connection's deadlines through this writer.
func (s *statusWriter) Unwrap() http.ResponseWriter { return s.ResponseWriter }
