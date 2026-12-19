package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/carrier"
	"github.com/lightwebinc/bcommon/door"
	"github.com/lightwebinc/bcommon/funding"
	bheaders "github.com/lightwebinc/bcommon/headers"
	"github.com/lightwebinc/bcommon/homelock"
	"github.com/lightwebinc/bcommon/mint"
	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bcommon/producer"
	"github.com/lightwebinc/bcommon/publish"
	"github.com/lightwebinc/bcommon/unicast"
	"github.com/lightwebinc/shard-common/interest"
)

// Internet Postage for topic interest: a topic past the consumer's interest
// quota is bought at the edge's door with a stamp, one stamp a topic for the
// door's period.
//
// The bridge keeps a postage home, a wallet directory of its own. Its
// identity key signs every interest message, so the key a carrier names is
// the key the edge sees sign. The home's coin pool pays for sheets of stamps
// (funding trees made out to the door), each sheet is handed to the edge
// once, and each topic the edge asks a stamp for gets a carrier on the next
// unused stamp, sent with the topic's record.

// postageProfile is the postage home's wallet profile. It is frozen: coin
// paid to the fund key it derives is found only under it.
var postageProfile = bwallet.Profile{
	FundProtocol:   wallet.Protocol{SecurityLevel: wallet.SecurityLevelEveryApp, Protocol: "overlay bridge postage"},
	FundKeyID:      "fund",
	FundBasket:     "overlay bridge postage",
	Version:        "overlay-bridge-postage-1",
	LegacyPoolFile: "overlay-bridge-postage-pool.json",
}

const (
	postageOriginator = "overlay-bridge"
	// postageStateFile is the home's record of its funding trees.
	postageStateFile = "postage-state.json"
	// defaultSheet is how many stamps a sheet holds by default.
	defaultSheet = 32
	// buyGap is the least time between two purchases for one topic.
	buyGap = time.Minute
	// buyStale is how long a carrier sent without an answer from the edge
	// holds off another purchase for its topic.
	buyStale = 5 * time.Minute
	// proofWait bounds the wait for a new sheet to mine. A sheet that has
	// not mined by then is settled from its record by the next attempt.
	proofWait = time.Hour
)

// postageFlags reports whether any postage flag other than -postage-sheet's
// default is set.
func (c config) postageFlags() []string {
	var set []string
	for _, f := range []struct{ name, v string }{
		{"-postage-settle", c.postageSettle}, {"-postage-chain", c.postageChain}, {"-postage-headers", c.postageHeaders},
	} {
		if strings.TrimSpace(f.v) != "" {
			set = append(set, f.name)
		}
	}
	if c.postageSheet != 0 && c.postageSheet != defaultSheet {
		set = append(set, "-postage-sheet")
	}
	return set
}

// checkPostage refuses a postage configuration that cannot work. ups is
// the number of interest upstreams.
func checkPostage(c config, ups int) error {
	if c.postageHome == "" {
		if set := c.postageFlags(); len(set) > 0 {
			return fmt.Errorf("%s needs -postage-home: the home holds the coin the stamps are bought with", strings.Join(set, ", "))
		}
		return nil
	}
	switch {
	case c.interestKeyFile != "":
		return errors.New("-postage-home and -interest-key-file are mutually exclusive: the postage home's identity key signs the interest, so the stamps name the key the edge sees sign")
	case strings.TrimSpace(c.interestUpstream) == "":
		return errors.New("-postage-home needs -interest-upstream: stamps are bought at the edge the bridge announces to")
	case ups != 1:
		return fmt.Errorf("-postage-home needs exactly one -interest-upstream, not %d: a stamp is made out to one edge's door", ups)
	case strings.TrimSpace(c.postageSettle) == "":
		return errors.New("-postage-home needs -postage-settle (rpc:URL, arcade:URL or arc:URL): the leg a new sheet of stamps is mined through")
	case strings.TrimSpace(c.postageChain) == "":
		return errors.New("-postage-home needs -postage-chain (for example asset:http://node:8090 or woc:main): the chain view a sheet's fate is asked of")
	case c.postageSheet < 1 || c.postageSheet > mint.MaxFundingOutputs:
		return fmt.Errorf("-postage-sheet %d: from 1 to %d stamps a sheet", c.postageSheet, mint.MaxFundingOutputs)
	}
	return nil
}

// buyer buys topics with stamps for an announcer.
type buyer struct {
	log      *slog.Logger
	e        *bwallet.Embedded
	sg       *bwallet.Signer
	priv     *ec.PrivateKey
	identity [33]byte
	count    int
	payer    *producer.Payer
	state    *postageState
	unlock   func()

	// fund, when set, pays for a sheet in place of the pool: tests hand
	// over a mined sheet locked with lock.
	fund func(ctx context.Context, lock *script.Script, sats uint64, count int) (*transaction.Transaction, *transaction.MerklePath, uint32, error)
	// every is how often the edge's answers are looked at; gap is the
	// least time between two purchases for one topic.
	every time.Duration
	gap   time.Duration
	// now is the clock purchases are timed by.
	now func() time.Time

	mu     sync.Mutex
	bought map[interest.TopicID]*purchase
	stamps uint64 // stamps spent on topics
	sheets uint64 // sheets handed to the edge

	// The rest belongs to the goroutine that runs step.
	trees        map[string]*producer.Trees // by sheetKey
	recovered    map[string]time.Time       // last recovery of each door's records
	sheet        string                     // the sheet last handed over
	refusedSheet string                     // a sheet the edge refused, said once
	noSale       string                     // why the edge sells nothing, said once
	failMsg      string                     // the last failure logged
	failAt       time.Time
}

type purchase struct {
	at       time.Time
	inFlight bool // sent, and the edge has not answered since
}

// newBuyer opens, or on first use creates, the postage home. tracker is the
// bridge's own chain, the header source when -postage-headers is empty.
func newBuyer(c config, tracker chaintracker.ChainTracker, log *slog.Logger) (*buyer, error) {
	if c.postageHeaders != "" {
		hc, err := bheaders.NewSource(c.postageHeaders)
		if err != nil {
			return nil, fmt.Errorf("-postage-headers %q: %w", c.postageHeaders, err)
		}
		tracker = hc
	}
	if tracker == nil {
		return nil, errors.New("-postage-home needs -postage-headers: this bridge keeps no header chain to check proofs against")
	}
	chain, err := nodeapi.ParseChain(c.postageChain, nodeapi.ChainOptions{Headers: tracker})
	if err != nil {
		return nil, fmt.Errorf("-postage-chain %q: %w", c.postageChain, err)
	}
	note := func(format string, args ...any) {
		// A sheet is never published on the plane: that it was not is no
		// news.
		if !strings.HasPrefix(format, "funding tree published") {
			log.Info("postage: " + fmt.Sprintf(format, args...))
		}
	}
	settler, _, err := publish.ParseSettler(c.postageSettle, publish.SettleOptions{RPCID: postageOriginator, Spends: chain, Note: note})
	if err != nil {
		return nil, fmt.Errorf("-postage-settle %q: %w", c.postageSettle, err)
	}
	e, priv, unlock, created, err := openPostageHome(c.postageHome)
	if err != nil {
		return nil, err
	}
	st, err := loadPostageState(filepath.Join(c.postageHome, postageStateFile))
	if err != nil {
		unlock()
		return nil, err
	}
	e.Originator = postageOriginator
	e.Mainnet = postageMainnet(c)
	sg := e.Signer()
	b := &buyer{
		log: log, e: e, sg: sg, priv: priv, count: c.postageSheet, state: st, unlock: unlock,
		every: time.Second, gap: buyGap, now: time.Now,
		bought: map[interest.TopicID]*purchase{}, trees: map[string]*producer.Trees{}, recovered: map[string]time.Time{},
	}
	copy(b.identity[:], priv.PubKey().Compressed())
	kept := &producer.Kept{Load: func(txid string) (*transaction.Transaction, error) {
		if t := st.tree(txid); t != nil {
			return funding.Rebuild(t.RawHex, t.BumpHex, t.BeefHex)
		}
		return nil, fmt.Errorf("transaction %s is not a sheet this home keeps", txid)
	}}
	b.payer = &producer.Payer{
		Pool: e.Pool, Keys: map[string]*bwallet.Signer{sg.IdentityHex(): sg}, Kept: kept,
		Settler: settler, Chain: chain, Fees: mint.DefaultFees, Timeout: proofWait, Note: note,
		// The tip only judges coinbase maturity, which only a regtest chain
		// you run has.
		TipFunc: func() uint32 {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			h, _ := tracker.CurrentHeight(ctx)
			return h
		},
	}
	addr, _ := e.FundAddress(e.Mainnet)
	if created {
		log.Info("postage: created the postage home", "home", c.postageHome)
	}
	log.Info("postage is ON: topics past the interest quota are bought with stamps",
		"home", c.postageHome, "identity", sg.IdentityHex(), "fund_address", addr,
		"pool_sats", e.Pool.Balance(), "pool_coins", e.Pool.Count(), "stamps_a_sheet", c.postageSheet)
	return b, nil
}

// openPostageHome locks the home, then opens its wallet, creating it when
// the home holds none. It returns the identity's private key too: the
// interest signer takes the key itself.
func openPostageHome(dir string) (e *bwallet.Embedded, priv *ec.PrivateKey, unlock func(), created bool, err error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, nil, nil, false, fmt.Errorf("-postage-home: %w", err)
	}
	unlock, err = homelock.Lock(context.Background(), dir, homelock.Options{})
	if err != nil {
		return nil, nil, nil, false, fmt.Errorf("-postage-home: %w", err)
	}
	defer func() {
		if err != nil {
			unlock()
		}
	}()
	idPath := filepath.Join(dir, "identity.json")
	if _, serr := os.Stat(idPath); errors.Is(serr, os.ErrNotExist) {
		if e, err = bwallet.Create(dir, postageProfile); err != nil {
			return nil, nil, nil, false, fmt.Errorf("-postage-home: create: %w", err)
		}
		created = true
	} else if e, err = bwallet.Open(dir, postageProfile); err != nil {
		return nil, nil, nil, false, fmt.Errorf("-postage-home: %w", err)
	}
	raw, err := os.ReadFile(idPath) //nolint:gosec // the operator's home
	if err != nil {
		return nil, nil, nil, false, fmt.Errorf("-postage-home: %w", err)
	}
	var id struct {
		WIF string `json:"wif"`
	}
	if err = json.Unmarshal(raw, &id); err != nil {
		return nil, nil, nil, false, fmt.Errorf("-postage-home: identity.json: %w", err)
	}
	if priv, err = ec.PrivateKeyFromWif(id.WIF); err != nil {
		return nil, nil, nil, false, fmt.Errorf("-postage-home: identity.json: %w", err)
	}
	if !priv.PubKey().IsEqual(e.IdentityKey()) {
		err = errors.New("-postage-home: identity.json changed while it was opened")
		return nil, nil, nil, false, err
	}
	return e, priv, unlock, created, nil
}

// postageMainnet reports whether the fund address is a mainnet one: unless
// -header-network names another chain.
func postageMainnet(c config) bool { return c.headerNetwork == "" || c.headerNetwork == "main" }

// sheetKeyID is what a sheet's stamp keys derive from, for one door: the
// first 16 bytes of SHA-256("topic interest sheet" || identity || door).
func sheetKeyID(identity, doorKey [33]byte) [16]byte {
	h := sha256.New()
	h.Write([]byte("topic interest sheet"))
	h.Write(identity[:])
	h.Write(doorKey[:])
	var k [16]byte
	copy(k[:], h.Sum(nil))
	return k
}

// answered notes that the edge answered for a topic, so a carrier sent
// for it is no longer in flight.
func (b *buyer) answered(id interest.TopicID) {
	b.mu.Lock()
	if p := b.bought[id]; p != nil {
		p.inFlight = false
	}
	b.mu.Unlock()
}

// run buys until ctx is done.
func (b *buyer) run(ctx context.Context, a *announcer) {
	t := time.NewTicker(b.every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		b.step(ctx, a)
	}
}

// wanted returns the topics to buy a stamp for now: each the edge asks a
// stamp for, or says its stamp's period ends soon, with no carrier in flight
// and none bought within the gap; and each bought more than renew ago, so a
// topic is renewed in time whether or not the edge says its period ends.
// renew is zero when the edge's terms are not known.
func (b *buyer) wanted(a *announcer, now time.Time, renew time.Duration) []interest.TopicID {
	asked := map[interest.TopicID]bool{}
	a.mu.Lock()
	for id, st := range a.status {
		asked[id] = st == interest.StatusProofRequired || st == interest.StatusProofEnding
	}
	a.mu.Unlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []interest.TopicID
	for id, ask := range asked {
		p := b.bought[id]
		switch {
		case p == nil:
			if !ask {
				continue
			}
		case now.Sub(p.at) < b.gap:
			continue
		case renew > 0 && now.Sub(p.at) >= renew:
		case !ask || (p.inFlight && now.Sub(p.at) < buyStale):
			continue
		}
		out = append(out, id)
	}
	slices.SortFunc(out, func(x, y interest.TopicID) int { return bytes.Compare(x[:], y[:]) })
	return out
}

// step looks at the edge's answers once and buys what they ask for.
func (b *buyer) step(ctx context.Context, a *announcer) {
	ups := a.client.Upstreams()
	if len(ups) != 1 || !ups[0].Reachable {
		return
	}
	terms, why := parseTerms(ups[0].Terms)
	var renew time.Duration
	if why == "" {
		renew = time.Duration(terms.Period) * time.Second * 9 / 10
	}
	want := b.wanted(a, b.now(), renew)
	if len(want) == 0 {
		return
	}
	if why != "" {
		if why != b.noSale {
			b.noSale = why
			b.log.Warn("POSTAGE: the edge asks for stamps and sells none to this bridge", "reason", why,
				"consequence", "topics past the interest quota are not delivered",
				"fix", "the account's tunnel must take signed interest, at an edge with a door")
		}
		return
	}
	b.noSale = ""
	trees, params, kid, err := b.treesFor(terms)
	if err != nil {
		b.fail("the edge's door key", err)
		return
	}
	if !b.recover(ctx, sheetKey(terms), trees) {
		return
	}
	for _, id := range want {
		if ctx.Err() != nil || !b.buy(ctx, a, ups[0], trees, terms, params, kid, id) {
			return
		}
	}
}

// parseTerms reads the edge's terms, or says why it sells nothing.
func parseTerms(raw []byte) (door.Terms, string) {
	t, err := door.ParseTerms(raw)
	switch {
	case len(raw) == 0:
		return t, "the edge offers no terms"
	case err != nil:
		return t, "the edge's terms do not parse: " + err.Error()
	case t.Accepts&door.ModePostage == 0:
		return t, "the edge's terms accept no postage"
	}
	return t, ""
}

// sheetKey names the sheets for a door's terms: the door's key in hex and
// the stamps' value, the door's floor. Every stamp of a sheet is made out to
// one door and has one value, so a door whose floor rises is sold stamps
// from a new sheet at the new floor, never ones it would refuse. Should the
// floor come back down, the sheets at the earlier floor are used again.
func sheetKey(t door.Terms) string {
	return fmt.Sprintf("%x@%d", t.Door[:], stampSats(t))
}

// stampSats is the value of each stamp for a door's terms.
func stampSats(t door.Terms) uint64 { return max(t.Floor, 1) }

// treesFor is the funding tree lifecycle for the door the terms name, at
// its floor (sheetKey).
func (b *buyer) treesFor(t door.Terms) (*producer.Trees, carrier.Params, [16]byte, error) {
	doorPub, err := ec.PublicKeyFromBytes(t.Door[:])
	if err != nil {
		return nil, carrier.Params{}, [16]byte{}, err
	}
	kid := sheetKeyID(b.identity, t.Door)
	params := postage.InterestParams(kid, doorPub)
	sats := stampSats(t)
	key := sheetKey(t)
	if tr := b.trees[key]; tr != nil {
		return tr, params, kid, nil
	}
	tr := &producer.Trees{
		Payer: b.payer, State: doorState{b.state, key}, Identity: b.sg.IdentityHex(),
		Count: b.count, Sats: sats, Funder: "pool",
		Lock: func(ctx context.Context) (*script.Script, error) {
			return carrier.FundingLock(ctx, b.sg, b.sg.Originator, params)
		},
		Change: b.sg.FundScript,
		// A sheet goes to the door, never onto the overlay plane.
		Facade: unicast.Kept(), Topic: "tm_overlay_bridge_postage",
		Prepare: func(tree funding.Tree, coin bwallet.Output) error {
			return b.state.prepare(key, tree, coin)
		},
		Displaced: func(tree funding.Tree, by string) {
			b.log.Warn("POSTAGE: a sheet never mines and is replaced", "sheet", tree.Txid, "spent_by", by)
			_ = b.state.displaced(key, tree.Txid)
		},
	}
	if b.fund != nil {
		tr.Fund = func(ctx context.Context, count int) (*transaction.Transaction, *transaction.MerklePath, uint32, error) {
			lock, err := tr.Lock(ctx)
			if err != nil {
				return nil, nil, 0, err
			}
			return b.fund(ctx, lock, tr.Sats, count)
		}
	}
	b.trees[key] = tr
	return tr, params, kid, nil
}

// recover settles the sheets an earlier attempt signed and did not record
// as mined, at most once a minute. It reports whether buying may go on: a
// sheet whose fate the chain view cannot tell yet holds off a new one, which
// would spend coin on a second sheet while the first may still mine.
func (b *buyer) recover(ctx context.Context, key string, tr *producer.Trees) bool {
	pend := b.state.pending(key)
	if len(pend) == 0 {
		return true
	}
	if at, ok := b.recovered[key]; ok && time.Since(at) < time.Minute {
		return false
	}
	b.recovered[key] = time.Now()
	settled := true
	for _, p := range pend {
		r, err := tr.Recover(ctx, p.Tree, p.Coin)
		if errors.Is(err, producer.ErrPublish) {
			err = nil
		}
		if err != nil {
			b.log.Info("postage: a sheet signed earlier is not mined yet, or the chain view could not answer; asked again in a minute",
				"sheet", p.Tree.Txid, "err", err)
			settled = false
			continue
		}
		switch r.Outcome {
		case producer.TreeAdopted, producer.TreeHeld:
			b.log.Info("postage: a sheet signed earlier is mined", "sheet", p.Tree.Txid, "stamps", r.Tree.Count)
		case producer.CoinSpent:
			_ = b.state.dropPending(key, p.Tree.Txid)
			b.log.Info("postage: a sheet signed earlier never mined; its coin was spent by another transaction", "sheet", p.Tree.Txid, "by", r.By)
		case producer.CoinReturned:
			// A sheet handed over an instant before a stop can still land,
			// so the record is asked about once more.
			_ = b.state.returned(key, p.Tree.Txid)
			b.log.Info("postage: a sheet signed earlier did not reach the chain; its coin is back in the pool", "sheet", p.Tree.Txid)
		}
	}
	return settled
}

// buy buys one topic. It reports whether the next may be tried now.
func (b *buyer) buy(ctx context.Context, a *announcer, up interest.UpstreamInfo, tr *producer.Trees,
	t door.Terms, params carrier.Params, kid [16]byte, id interest.TopicID) bool {
	tx, vout, err := tr.Spend(ctx, 1)
	if err != nil {
		var nc *producer.NoCoinError
		if errors.As(err, &nc) {
			addr, _ := b.e.FundAddress(b.e.Mainnet)
			b.fail("no coin to buy a sheet of stamps with: pay the fund address "+addr, err)
			return false
		}
		b.fail("a sheet of stamps", err)
		return false
	}
	if tx.MerklePath == nil {
		b.fail("the sheet "+tx.TxID().String()+" is not mined yet", errors.New("no proof"))
		return false
	}
	txid := tx.TxID().String()
	beef, err := tx.AtomicBEEF(false)
	if err != nil {
		b.fail("the sheet "+txid, err)
		return false
	}
	if o := up.Object; o != nil && o.Hash == sha256.Sum256(beef) && o.Done && o.Status != interest.StatusOK {
		if b.refusedSheet != txid {
			b.refusedSheet = txid
			b.log.Warn("POSTAGE: the edge refused this bridge's sheet of stamps", "sheet", txid, "answer", o.Status.String(),
				"consequence", "no topic is bought from it")
		}
		return false
	}
	// The stamp is claimed before anything leaves: a stamp used twice is
	// refused at the door, and a stamp skipped costs only its face value.
	if err := b.state.advance(sheetKey(t), txid, vout+1); err != nil {
		b.fail("the postage state", err)
		return false
	}
	if txid != b.sheet {
		if err := a.client.HandOver(interest.ObjectSheet, beef); err != nil {
			b.fail("handing the sheet over", err)
			return false
		}
		b.sheet = txid
		b.mu.Lock()
		b.sheets++
		b.mu.Unlock()
		b.log.Info("postage: sheet of stamps handed to the edge", "sheet", txid, "bytes", len(beef))
	}
	in := postage.Interest{Topic: id, Identity: b.identity, Door: t.Door, SheetKeyID: kid}
	c, err := carrier.Mint(ctx, b.sg, b.sg.Originator, params, in.Bytes(), tx, vout)
	if err != nil {
		b.fail("a stamp's carrier", err)
		return false
	}
	ext := interest.AppendProof(bytes.Clone(a.ext), door.ProofCarrier, c.Bytes())
	b.mu.Lock()
	b.bought[id] = &purchase{at: b.now(), inFlight: true}
	b.stamps++
	b.mu.Unlock()
	a.mu.Lock()
	name, ok := a.names[id]
	a.mu.Unlock()
	if !ok {
		return true // withdrawn meanwhile; the stamp is spent all the same
	}
	a.client.Set(id, ext)
	b.log.Info("postage: topic bought with a stamp", "topic", name, "sheet", txid, "stamp", vout, "sats", stampSats(t))
	return true
}

// fail logs a failure to buy: a new one at once, the same one at most once
// a minute.
func (b *buyer) fail(what string, err error) {
	msg := what + ": " + err.Error()
	if msg == b.failMsg && time.Since(b.failAt) < time.Minute {
		return
	}
	b.failMsg, b.failAt = msg, time.Now()
	b.log.Warn("POSTAGE: cannot buy a topic", "what", what, "err", err,
		"consequence", "topics past the interest quota are not delivered until it is; tried again")
}

var descInterestPostage = prometheus.NewDesc("overlay_bridge_interest_postage_total",
	"Internet Postage spent on topic interest: stamp (a topic bought, or its period renewed, with one stamp), sheet (a sheet of stamps handed to the edge).",
	[]string{"event"}, nil)

func (b *buyer) collect(ch chan<- prometheus.Metric) {
	b.mu.Lock()
	stamps, sheets := b.stamps, b.sheets
	b.mu.Unlock()
	counter(ch, descInterestPostage, stamps, "stamp")
	counter(ch, descInterestPostage, sheets, "sheet")
}

// postageState is the home's record of its sheets, by door: the current
// sheet stamps are taken from, every sheet minted, and the sheets signed
// and not yet recorded as mined.
type postageState struct {
	path string
	mu   sync.Mutex
	// Doors is keyed by sheetKey: the door's key in hex and the stamps'
	// value.
	Doors map[string]*doorRecord `json:"doors"`
}

type doorRecord struct {
	Current *funding.Tree  `json:"current,omitempty"`
	Trees   []funding.Tree `json:"trees,omitempty"`
	Pending []pendingTree  `json:"pending,omitempty"`
}

// pendingTree is a sheet producer.Trees signed for the coin, recorded
// before it reached the settlement leg.
type pendingTree struct {
	Tree  funding.Tree   `json:"tree"`
	Coin  bwallet.Output `json:"coin"`
	Asked int            `json:"asked,omitempty"`
}

func loadPostageState(path string) (*postageState, error) {
	s := &postageState{path: path, Doors: map[string]*doorRecord{}}
	raw, err := os.ReadFile(path) //nolint:gosec // the operator's home
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, fmt.Errorf("-postage-home: %w", err)
	}
	if err := json.Unmarshal(raw, s); err != nil {
		return nil, fmt.Errorf("-postage-home: %s: %w", path, err)
	}
	if s.Doors == nil {
		s.Doors = map[string]*doorRecord{}
	}
	return s, nil
}

// save writes the state whole and replaces the file. Called locked.
func (s *postageState) save() error {
	raw, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600) //nolint:gosec // the operator's home
	if err != nil {
		return err
	}
	if _, err := f.Write(raw); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}

func (s *postageState) door(d string) *doorRecord {
	r := s.Doors[d]
	if r == nil {
		r = &doorRecord{}
		s.Doors[d] = r
	}
	return r
}

// tree is a recorded sheet, for any door.
func (s *postageState) tree(txid string) *funding.Tree {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.Doors {
		if r.Current != nil && r.Current.Txid == txid {
			t := *r.Current
			return &t
		}
		for i := range r.Trees {
			if r.Trees[i].Txid == txid {
				t := r.Trees[i]
				return &t
			}
		}
	}
	return nil
}

func (s *postageState) pending(d string) []pendingTree {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.door(d).Pending)
}

func (s *postageState) prepare(d string, tree funding.Tree, coin bwallet.Output) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.door(d)
	r.Pending = append(r.Pending, pendingTree{Tree: tree, Coin: coin})
	if err := s.save(); err != nil {
		r.Pending = r.Pending[:len(r.Pending)-1]
		return err
	}
	return nil
}

func (s *postageState) dropPending(d, txid string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.door(d)
	r.Pending = slices.DeleteFunc(r.Pending, func(p pendingTree) bool { return p.Tree.Txid == txid })
	return s.save()
}

// returned counts a recovery that found a sheet's coin back in the pool,
// and forgets the record at the second.
func (s *postageState) returned(d, txid string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.door(d)
	for i := range r.Pending {
		if r.Pending[i].Tree.Txid == txid {
			if r.Pending[i].Asked++; r.Pending[i].Asked >= 2 {
				r.Pending = slices.Delete(r.Pending, i, i+1)
			}
			break
		}
	}
	return s.save()
}

func (s *postageState) displaced(d, txid string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.door(d)
	r.Trees = slices.DeleteFunc(r.Trees, func(t funding.Tree) bool { return t.Txid == txid })
	if r.Current != nil && r.Current.Txid == txid {
		r.Current = nil
	}
	return s.save()
}

// advance records that the stamps of the current sheet below next are used.
func (s *postageState) advance(d, txid string, next uint32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.door(d)
	if r.Current == nil || r.Current.Txid != txid {
		return fmt.Errorf("sheet %s is not the current one", txid)
	}
	if next > r.Current.Next {
		r.Current.Next = next
	}
	r.Trees = producer.Index(r.Trees, r.Current)
	return s.save()
}

// doorState is producer.TreeState over one door's record.
type doorState struct {
	s    *postageState
	door string
}

func (d doorState) Current() *funding.Tree {
	d.s.mu.Lock()
	defer d.s.mu.Unlock()
	if c := d.s.door(d.door).Current; c != nil {
		t := *c
		return &t
	}
	return nil
}

func (d doorState) Adopt(t funding.Tree) error {
	d.s.mu.Lock()
	defer d.s.mu.Unlock()
	r := d.s.door(d.door)
	r.Current = &t
	r.Trees = producer.Index(r.Trees, &t)
	r.Pending = slices.DeleteFunc(r.Pending, func(p pendingTree) bool { return p.Tree.Txid == t.Txid })
	return d.s.save()
}
