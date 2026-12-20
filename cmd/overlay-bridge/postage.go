package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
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
	// sheetRetryMin and sheetRetryMax bound the wait before a sheet the
	// edge could not take, or no longer holds, is handed over again.
	sheetRetryMin = 30 * time.Second
	sheetRetryMax = 10 * time.Minute
	// proofWait bounds the wait for a new sheet to mine. A sheet that has
	// not mined by then is settled from its record by the next attempt.
	proofWait = time.Hour
	// aheadHalf is -postage-ahead's default: the next sheet is minted ahead
	// once half a sheet is left.
	aheadHalf = -1
	// mintingWait is how long a step waits to learn whether a sheet minted
	// ahead is still on its way to a block.
	mintingWait = 20 * time.Millisecond
	// reclaimEvery is how often the coin of used stamps is looked after;
	// reclaimMargin is how long after the last stamp's period a sheet's
	// coin is taken back; reclaimResend is how long a reclaim that has not
	// mined waits before it is sent again, reclaimTries how often it is
	// sent before it is given up, and reclaimHold how long after that the
	// sheets are tried again.
	reclaimEvery = time.Minute
	// The door starts a stamp's period when it takes the carrier, which a
	// sheet handed over again (up to sheetRetryMax apart) can put after the
	// purchase: the margin covers that.
	reclaimMargin = 3 * sheetRetryMax
	reclaimResend = 10 * time.Minute
	reclaimTries  = 6
	reclaimHold   = time.Hour
	// reclaimLegacyPeriod is the period taken for the sheets of a state
	// written before reclaims, which did not record when they were used.
	reclaimLegacyPeriod = 24 * time.Hour
	// reclaimInputs is the most stamps one reclaim spends.
	reclaimInputs = 1000
)

// postageFlags reports whether any postage flag other than -postage-sheet's
// default is set.
func (c config) postageFlags() []string {
	var set []string
	for _, f := range []struct{ name, v string }{
		{"-postage-settle", c.postageSettle}, {"-postage-chain", c.postageChain}, {"-postage-headers", c.postageHeaders}, {"-postage-host-id", c.postageHostID},
	} {
		if strings.TrimSpace(f.v) != "" {
			set = append(set, f.name)
		}
	}
	if c.postageSheet != 0 && c.postageSheet != defaultSheet {
		set = append(set, "-postage-sheet")
	}
	if c.postageAhead > 0 {
		set = append(set, "-postage-ahead")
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
	case c.postageAhead < aheadHalf || c.postageAhead > mint.MaxFundingOutputs:
		return fmt.Errorf("-postage-ahead %d: from 0 to %d stamps, or -1 for half a sheet", c.postageAhead, mint.MaxFundingOutputs)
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
	// ahead is producer.Trees.Ahead: the stamps left when the next sheet
	// is minted ahead.
	ahead  uint32
	payer  *producer.Payer
	state  *postageState
	unlock func()

	// fund, when set, pays for a sheet in place of the pool: tests hand
	// over a mined sheet locked with lock.
	fund func(ctx context.Context, lock *script.Script, sats uint64, count int) (*transaction.Transaction, *transaction.MerklePath, uint32, error)
	// every is how often the edge's answers are looked at; gap is the
	// least time between two purchases for one topic.
	every time.Duration
	gap   time.Duration
	// now is the clock purchases are timed by.
	now func() time.Time
	// retryMin and retryMax bound the wait before a sheet is handed over
	// again.
	retryMin, retryMax time.Duration
	// submit and proof are the settlement leg and the chain view a reclaim
	// is sent to and asked about: the Payer's, unless a test sets them.
	submit func(ctx context.Context, tx *transaction.Transaction) error
	proof  func(ctx context.Context, txid string) (*transaction.MerklePath, uint32, error)
	// await waits for a withdrawal's block: the Payer's, unless a test sets
	// it.
	await func(ctx context.Context, what string, tx *transaction.Transaction) (*transaction.MerklePath, uint32, error)

	mu        sync.Mutex
	bought    map[interest.TopicID]*purchase
	sheetInfo map[string]*sheetInfo // the sheets stamps were used from, by txid
	queue     []*sheetInfo          // sheets waiting to be handed over
	handing   *sheetInfo            // the sheet handed over, until the edge answers
	stamps    uint64                // stamps spent on topics
	sheets    uint64                // sheets handed to the edge
	reclaimed uint64                // sheets whose coin is back in the pool

	// The rest belongs to the goroutine that runs step.
	trees      map[string]*producer.Trees // by sheetKey
	recovered  map[string]time.Time       // last recovery of each key's records
	recoverOK  map[string]bool            // whether it settled them
	heldSaid   map[string]bool            // sheets held for a switch whose being mined was logged
	tokens     uint64                     // the client's sessions with the edge
	tokensSeen bool
	sessionAt  time.Time // when the last new session was noticed
	// settle is how long renewals wait after a new session, for the edge's
	// terms, which the client asks again, to arrive: a renewal before them
	// would be bought at the old floor.
	settle  time.Duration
	noSale  string // why the edge sells nothing, said once
	failMsg string // the last failure logged
	failAt  time.Time
	// buyAfter holds purchases off after one failed: each failure doubles
	// the wait, from retryMin to retryMax, and a purchase made resets it.
	// Without it a sheet the chain would not take was signed again from
	// another coin on every step.
	buyAfter   time.Time
	buyBackoff time.Duration
	// reclaimAt is when the coin of used stamps is next looked after, and
	// reclaimHeld when each key's sheets are tried again after a reclaim
	// was given up.
	reclaimAt   time.Time
	reclaimHeld map[string]time.Time
}

type purchase struct {
	at       time.Time
	inFlight bool   // sent, and the edge has not answered since
	sheet    string // the sheet the stamp is on
	renewNow bool   // the edge restarted since: renew while it is held
	// free: the edge's new session served the topic without asking a stamp
	// (a free slot of its quota, or a grant it kept), so no timed renewal
	// is made for it; a stamp is bought when the edge asks for one or
	// refuses the carrier.
	free bool
}

// sheetInfo is a sheet of stamps as the edge knows it.
type sheetInfo struct {
	txid, key string
	// forms are the sheet's encodings, Atomic BEEF V1 and V2; hash is the
	// hash of the one last handed over, tries how many times it was.
	forms   [][]byte
	hash    [32]byte
	tries   int
	held    bool // the edge took it, at heldAt, in this session
	heldAt  time.Time
	retired bool // the edge refused it
	queued  bool
	retryAt time.Time // handed over no earlier than this
	backoff time.Duration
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
	e, priv, unlock, created, err := openPostageHome(c.postageHome, c.postageHostID)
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
	ahead := c.postageAhead
	if ahead < 0 {
		ahead = max(c.postageSheet/2, 1)
	}
	b := &buyer{
		log: log, e: e, sg: sg, priv: priv, count: c.postageSheet, ahead: uint32(ahead), state: st, unlock: unlock, //nolint:gosec // checked: at most 1023
		every: time.Second, gap: buyGap, now: time.Now, retryMin: sheetRetryMin, retryMax: sheetRetryMax, settle: 5 * time.Second,
		bought: map[interest.TopicID]*purchase{}, sheetInfo: map[string]*sheetInfo{},
		trees: map[string]*producer.Trees{}, recovered: map[string]time.Time{}, recoverOK: map[string]bool{}, heldSaid: map[string]bool{},
		reclaimHeld: map[string]time.Time{},
	}
	copy(b.identity[:], priv.PubKey().Compressed())
	// Purchases of an earlier run still in their period: renewed on their
	// own clock, as if this run had made them, since the edge holds their
	// grants (an edge that keeps its grants across its own restart, too).
	// One the edge forgot is bought again when the edge asks, as before.
	for id, r := range st.boughtLive(time.Now()) {
		b.bought[id] = &purchase{at: time.Unix(r.At, 0), sheet: r.Sheet}
	}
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
	b.submit = func(ctx context.Context, tx *transaction.Transaction) error { return settler.Submit(ctx, tx) }
	b.proof = chain.Proof
	b.await = b.payer.Await
	addr, _ := e.FundAddress(e.Mainnet)
	if created {
		log.Info("postage: created the postage home", "home", c.postageHome)
	}
	log.Info("postage is ON: topics past the interest quota are bought with stamps",
		"home", c.postageHome, "identity", sg.IdentityHex(), "fund_address", addr,
		"pool_sats", e.Pool.Balance(), "pool_coins", e.Pool.Count(), "stamps_a_sheet", c.postageSheet, "mint_ahead_at", ahead)
	return b, nil
}

// openPostageHome locks the home, then opens its wallet, creating it when
// the home holds none. It returns the identity's private key too: the
// interest signer takes the key itself. hostID is the host's identity for
// the home's lease (-postage-host-id), or empty for the system's.
func openPostageHome(dir, hostID string) (e *bwallet.Embedded, priv *ec.PrivateKey, unlock func(), created bool, err error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, nil, nil, false, fmt.Errorf("-postage-home: %w", err)
	}
	release, err := homelock.Lock(context.Background(), dir, homelock.Options{HostID: hostID})
	if err != nil {
		return nil, nil, nil, false, fmt.Errorf("-postage-home: %w", err)
	}
	// The returns below name no unlock on an error, so the lock is
	// released through its own name.
	defer func() {
		if err != nil {
			release()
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
	// The key signs and spends: readable by its owner only, like
	// -interest-key-file.
	fi, err := os.Stat(idPath)
	if err != nil {
		return nil, nil, nil, false, fmt.Errorf("-postage-home: %w", err)
	}
	if fi.Mode().Perm()&0o077 != 0 {
		err = fmt.Errorf("-postage-home: %s is readable by others (mode %v); chmod 600 it", idPath, fi.Mode().Perm())
		return nil, nil, nil, false, err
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
	return e, priv, release, created, nil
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
		b.reclaimAll(ctx)
	}
}

// statuses is the edge's last answer for each announced topic.
func (a *announcer) statuses() map[interest.TopicID]interest.Status {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make(map[interest.TopicID]interest.Status, len(a.status))
	for id, st := range a.status {
		out[id] = st
	}
	return out
}

// wanted returns the topics to buy a stamp for now:
//   - one the edge asks a stamp for, or says its stamp's period ends soon,
//     with no carrier in flight and none bought within the gap;
//   - one whose carrier is on a sheet the edge refused, which no answer
//     will ever change;
//   - one bought and held (its answer ok, or its period ending) that is due
//     for renewal: bought more than renew ago, so a topic is renewed in
//     time whether or not the edge says its period ends, or bought before
//     the edge restarted, which took its grants with it, once the new
//     session has settled and the edge refuses its carrier or asks a stamp
//     for it. A topic the new session serves without a stamp (a free slot
//     of the quota, or a grant the edge kept) gets no timed renewal: a
//     stamp is bought for it when the edge asks for one or refuses it.
//
// A topic whose stamp the edge cannot judge yet (ProofUnknown) is never
// bought again: its sheet is handed over again instead (see unknown). renew
// is zero when the edge's terms are not known.
func (b *buyer) wanted(sts map[interest.TopicID]interest.Status, now time.Time, renew time.Duration, settled bool) []interest.TopicID {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []interest.TopicID
	for id, st := range sts {
		ask := st == interest.StatusProofRequired || st == interest.StatusProofEnding
		held := st == interest.StatusOK || st == interest.StatusAddressNotHonored || st == interest.StatusProofEnding
		p := b.bought[id]
		if p != nil && st == interest.StatusProofUnknown {
			if s := b.sheetInfo[p.sheet]; s != nil && s.retired {
				ask = true
			}
		}
		switch {
		case p == nil:
			if !ask {
				continue
			}
		case now.Sub(p.at) < b.gap:
			continue
		case p.renewNow && settled && held && st != interest.StatusProofEnding:
			// The edge serves the topic in its new session without asking
			// a stamp: in a free slot of its quota, or on a grant it kept.
			p.renewNow, p.free = false, true
			continue
		case p.free && (st == interest.StatusProofRefused || st == interest.StatusProofRequired):
			// An answer from the old session may have looked like that;
			// the new one wants a stamp after all.
		case held && !p.free && renew > 0 && now.Sub(p.at) >= renew:
		case p.renewNow && settled && (st == interest.StatusProofEnding || st == interest.StatusProofRefused || st == interest.StatusProofRequired):
			// After a restart the edge refuses a carrier it took before: its
			// stamp is spent, and the grant went with the restart.
		case !ask || (p.inFlight && now.Sub(p.at) < buyStale):
			continue
		}
		out = append(out, id)
	}
	slices.SortFunc(out, func(x, y interest.TopicID) int { return bytes.Compare(x[:], y[:]) })
	return out
}

// step looks at the edge's answers once: it moves the sheets being handed
// over along, and buys what the answers ask for.
func (b *buyer) step(ctx context.Context, a *announcer) {
	ups := a.client.Upstreams()
	if len(ups) != 1 || !ups[0].Reachable {
		return
	}
	up := ups[0]
	now := time.Now()
	b.session(up)
	sts := a.statuses()
	b.unknown(sts, now)
	b.handOver(a, now)
	b.recoverAll(ctx)

	terms, why := parseTerms(up.Terms)
	var renew time.Duration
	if why == "" {
		renew = time.Duration(terms.Period) * time.Second * 9 / 10
	}
	want := b.wanted(sts, b.now(), renew, now.Sub(b.sessionAt) >= b.settle)
	if len(want) == 0 {
		b.buyBackoff, b.buyAfter = 0, time.Time{}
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
	key := sheetKey(terms)
	trees, params, kid, err := b.treesFor(terms.Door, stampSats(terms))
	if err != nil {
		b.failBuy("the edge's door key", err)
		return
	}
	if !b.recover(ctx, key, trees) {
		return
	}
	if now.Before(b.buyAfter) {
		return
	}
	for _, id := range want {
		if ctx.Err() != nil || !b.buy(ctx, a, up, trees, terms, params, kid, id) {
			return
		}
	}
}

// session notices a new session with the edge: the client met a new token,
// so the edge restarted (or this bridge's address changed). The edge holds
// its grants and sheets in memory, so every topic bought is renewed at once
// and every sheet is taken as one the edge no longer holds.
func (b *buyer) session(up interest.UpstreamInfo) {
	n := up.Stats.Tokens
	restarted := b.tokensSeen && n > b.tokens
	b.tokens, b.tokensSeen = n, true
	if !restarted {
		return
	}
	b.sessionAt = time.Now()
	b.mu.Lock()
	for _, p := range b.bought {
		p.renewNow = true
	}
	for _, s := range b.sheetInfo {
		s.held = false
	}
	b.mu.Unlock()
	b.log.Info("postage: the edge started a new session; the topics bought are renewed")
}

// unknown hands over again the sheet of each topic whose stamp the edge
// cannot judge (ProofUnknown): the edge does not hold that sheet any more,
// as after it restarted or let the sheet go. The same carrier is asked
// again once the sheet is held, and no new stamp is bought for it.
func (b *buyer) unknown(sts map[interest.TopicID]interest.Status, now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for id, st := range sts {
		p := b.bought[id]
		if p == nil || p.sheet == "" {
			continue
		}
		s := b.sheetInfo[p.sheet]
		if s == nil || s.retired {
			continue
		}
		switch st {
		case interest.StatusOK, interest.StatusAddressNotHonored, interest.StatusProofEnding:
			// Its sheet is held: a later trouble starts from the shortest
			// wait again.
			s.backoff = 0
		case interest.StatusProofUnknown:
			if s.queued || b.handing == s {
				continue
			}
			// A sheet the edge just took is given the time to answer the
			// carrier, which the poke after it asks again.
			if s.held && now.Sub(s.heldAt) < b.retryMin {
				continue
			}
			s.held = false
			b.queueSheet(s, now)
		}
	}
}

// queueSheet puts a sheet in line to be handed over, after a wait that
// doubles each time, from retryMin to retryMax. Called with b.mu held.
func (b *buyer) queueSheet(s *sheetInfo, now time.Time) {
	s.retryAt = now.Add(s.backoff)
	s.backoff = min(max(2*s.backoff, b.retryMin), b.retryMax)
	s.queued = true
	b.queue = append(b.queue, s)
}

// handOver moves the sheets being handed over along. The client holds one
// proof object at a time, so the sheets go one after another. A sheet the
// edge keeps lets the carriers waiting on it be asked again at once. A sheet
// the edge cannot judge yet is handed over again after a wait. A sheet it
// refuses is retired: its stamps are not used, and the next topic is bought
// from a new sheet.
func (b *buyer) handOver(a *announcer, now time.Time) {
	ups := a.client.Upstreams() // as of now: a sheet may have just been handed over
	if len(ups) != 1 {
		return
	}
	up := ups[0]
	b.mu.Lock()
	defer b.mu.Unlock()
	if h := b.handing; h != nil {
		o := up.Object
		if o == nil || o.Hash != h.hash {
			// The client no longer holds it, which it never does by itself:
			// hand it over again.
			b.handing = nil
			b.queueSheet(h, now)
		} else if o.Done {
			b.handing = nil
			switch o.Status {
			case interest.StatusOK:
				h.held, h.heldAt = true, now
				// The carriers on it that the edge could not judge are asked
				// again now rather than at the next refresh.
				a.client.Poke(up.Addr, now)
			case interest.StatusProofUnknown:
				b.queueSheet(h, now)
				b.log.Info("postage: the edge cannot take the sheet of stamps yet; it is handed over again",
					"sheet", h.txid, "in", h.retryAt.Sub(now).Round(time.Second))
			default:
				b.retire(h, o.Status)
			}
		}
	}
	if b.handing != nil {
		return
	}
	for i, s := range b.queue {
		if now.Before(s.retryAt) {
			continue
		}
		b.queue = slices.Delete(b.queue, i, i+1)
		s.queued = false
		if s.retired {
			return
		}
		// The edge answers an object handed over again just after itself
		// from its record of the last one, without asking its door, so a
		// sheet it could not take yet would get the same answer however
		// often it is retried. Each hand-over takes the other encoding of
		// the same sheet: other bytes, the same transaction and proof.
		form := s.forms[s.tries%len(s.forms)]
		s.tries++
		if err := a.client.HandOver(interest.ObjectSheet, form); err != nil {
			b.log.Warn("POSTAGE: cannot hand the sheet of stamps over", "sheet", s.txid, "err", err)
			return
		}
		s.hash = sha256.Sum256(form)
		b.handing = s
		b.sheets++
		b.log.Info("postage: sheet of stamps handed to the edge", "sheet", s.txid, "bytes", len(form))
		return
	}
}

// retire stops using a sheet the edge refused. The record says it has no
// stamp left, so the next stamp comes from a new sheet, and its coin is
// reclaimed with the used stamps'. Called with b.mu held.
func (b *buyer) retire(s *sheetInfo, st interest.Status) {
	s.retired = true
	if err := b.state.retire(s.key, s.txid); err != nil {
		b.log.Warn("POSTAGE: cannot record a refused sheet", "sheet", s.txid, "err", err)
	}
	b.log.Warn("POSTAGE: the edge refused this bridge's sheet of stamps; a new sheet is bought", "sheet", s.txid, "answer", st.String(),
		"consequence", "the topics bought from it are bought again from the new sheet")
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
func sheetKey(t door.Terms) string { return makeSheetKey(t.Door, stampSats(t)) }

func makeSheetKey(doorKey [33]byte, sats uint64) string {
	return fmt.Sprintf("%x@%d", doorKey[:], sats)
}

// parseSheetKey reads a sheetKey back.
func parseSheetKey(key string) (doorKey [33]byte, sats uint64, err error) {
	d, n, ok := strings.Cut(key, "@")
	raw, herr := hex.DecodeString(d)
	if !ok || herr != nil || len(raw) != 33 {
		return doorKey, 0, fmt.Errorf("postage state: %q is not a door and a value", key)
	}
	if sats, err = strconv.ParseUint(n, 10, 64); err != nil {
		return doorKey, 0, fmt.Errorf("postage state: %q is not a door and a value", key)
	}
	copy(doorKey[:], raw)
	return doorKey, sats, nil
}

// stampSats is the value of each stamp for a door's terms.
func stampSats(t door.Terms) uint64 { return max(t.Floor, 1) }

// treesFor is the funding tree lifecycle for a door's sheets of stamps of
// one value (sheetKey).
func (b *buyer) treesFor(doorKey [33]byte, sats uint64) (*producer.Trees, carrier.Params, [16]byte, error) {
	doorPub, err := ec.PublicKeyFromBytes(doorKey[:])
	if err != nil {
		return nil, carrier.Params{}, [16]byte{}, err
	}
	kid := sheetKeyID(b.identity, doorKey)
	params := postage.InterestParams(kid, doorPub)
	key := makeSheetKey(doorKey, sats)
	if tr := b.trees[key]; tr != nil {
		return tr, params, kid, nil
	}
	tr := &producer.Trees{
		Payer: b.payer, State: doorState{b.state, key}, Identity: b.sg.IdentityHex(),
		Count: b.count, Sats: sats, Funder: "pool", Ahead: b.ahead,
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

// recoverAll settles the records of every door and stamp value, not only
// those the edge's terms name now.
func (b *buyer) recoverAll(ctx context.Context) {
	for _, key := range b.state.pendingKeys() {
		doorKey, sats, err := parseSheetKey(key)
		if err != nil {
			b.fail("the postage state", err)
			continue
		}
		tr, _, _, err := b.treesFor(doorKey, sats)
		if err != nil {
			b.fail("the postage state", err)
			continue
		}
		b.recover(ctx, key, tr)
	}
}

// recover settles the sheets an earlier attempt signed and did not record
// as mined, at most once a minute. It reports whether buying may go on: a
// sheet whose fate the chain view could not tell at the last attempt holds
// off a new one, which would spend coin on a second sheet while the first
// may still mine. A sheet found mined and held for a switch holds off
// nothing.
//
// A sheet minted ahead is recorded as pending from the moment it is signed
// until it is used. While it is on its way to a block it is the Trees'
// own: asked about, it would hold the Trees for as long as the block takes
// and every purchase with it, though the current sheet still has stamps.
// So nothing is recovered while a sheet is minted ahead; once it is held,
// its record is answered at once.
func (b *buyer) recover(ctx context.Context, key string, tr *producer.Trees) bool {
	pend := b.state.pending(key)
	if len(pend) == 0 {
		return true
	}
	if minting(ctx, tr) {
		return true
	}
	if at, ok := b.recovered[key]; ok && time.Since(at) < time.Minute {
		return b.recoverOK[key]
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
			// A sheet held for a switch stays pending, and is asked about
			// every minute until it is used: that it is mined is news once.
			if !b.heldSaid[p.Tree.Txid] {
				b.log.Info("postage: a sheet signed earlier is mined", "sheet", p.Tree.Txid, "stamps", r.Tree.Count)
			}
			if r.Outcome == producer.TreeHeld {
				b.heldSaid[p.Tree.Txid] = true
			} else {
				delete(b.heldSaid, p.Tree.Txid) // adopted: never asked about again
			}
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
	b.recoverOK[key] = settled
	return settled
}

// minting reports whether tr is minting a sheet ahead: whether its mints
// in flight are still in flight after a short wait, which also takes in
// those that are done (their change into the pool, their sheet held).
func minting(ctx context.Context, tr *producer.Trees) bool {
	wctx, cancel := context.WithTimeout(ctx, mintingWait)
	defer cancel()
	// Wait returns its context's own error, as it is, only when that ends
	// the wait with mints still in flight; a mint that failed is another
	// error, whatever it wraps.
	return tr.Wait(wctx) == context.DeadlineExceeded //nolint:errorlint // the value itself, see above
}

// sheetForms are a mined sheet's encodings as Atomic BEEF: the one go-sdk
// writes (BEEF V2, BRC-96), and BEEF V1 (BRC-62) when it can be written.
func sheetForms(tx *transaction.Transaction) ([][]byte, error) {
	first, err := tx.AtomicBEEF(false)
	if err != nil {
		return nil, err
	}
	forms := [][]byte{first}
	for _, v := range []uint32{transaction.BEEF_V1, transaction.BEEF_V2} {
		bf, err := transaction.NewBeefFromTransaction(tx)
		if err != nil {
			continue
		}
		bf.Version = v
		if other, err := bf.AtomicBytes(tx.TxID()); err == nil && !bytes.Equal(other, first) {
			return append(forms, other), nil
		}
	}
	return forms, nil
}

// stillWanted reports whether a topic is announced and still to be bought.
func (b *buyer) stillWanted(a *announcer, id interest.TopicID) (string, bool) {
	a.mu.Lock()
	name, ok := a.names[id]
	a.mu.Unlock()
	return name, ok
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
		b.failBuy("a sheet of stamps", err)
		return false
	}
	if tx.MerklePath == nil {
		b.fail("the sheet "+tx.TxID().String()+" is not mined yet", errors.New("no proof"))
		return false
	}
	txid := tx.TxID().String()
	b.mu.Lock()
	s := b.sheetInfo[txid]
	b.mu.Unlock()
	if s == nil {
		forms, err := sheetForms(tx)
		if err != nil {
			b.failBuy("the sheet "+txid, err)
			return false
		}
		s = &sheetInfo{txid: txid, key: sheetKey(t), forms: forms}
		b.mu.Lock()
		b.sheetInfo[txid] = s
		b.mu.Unlock()
	}
	if s.retired {
		return false // Spend answers it no more once the state is saved
	}
	// A topic withdrawn while the sheet was bought costs no stamp.
	name, ok := b.stillWanted(a, id)
	if !ok {
		return true
	}
	// The stamp is claimed before anything leaves: a stamp used twice is
	// refused at the door, and a stamp skipped costs only its face value.
	if err := b.state.advance(s.key, txid, vout+1, b.now().Add(time.Duration(t.Period)*time.Second)); err != nil {
		b.fail("the postage state", err)
		return false
	}
	b.mu.Lock()
	if !s.held && !s.queued && b.handing != s {
		b.queueSheet(s, time.Now())
		s.retryAt = time.Time{}
	}
	b.mu.Unlock()
	b.handOver(a, time.Now())
	in := postage.Interest{Topic: id, Identity: b.identity, Door: t.Door, SheetKeyID: kid}
	c, err := carrier.Mint(ctx, b.sg, b.sg.Originator, params, in.Bytes(), tx, vout)
	if err != nil {
		b.failBuy("a stamp's carrier", err)
		return false
	}
	ext := interest.AppendProof(bytes.Clone(a.ext), door.ProofCarrier, c.Bytes())
	b.mu.Lock()
	now := b.now()
	b.bought[id] = &purchase{at: now, inFlight: true, sheet: txid}
	b.stamps++
	b.mu.Unlock()
	if err := b.state.recordBought(id, now, now.Add(time.Duration(t.Period)*time.Second), txid); err != nil {
		// The purchase stands; only a restart would renew it late.
		b.log.Warn("POSTAGE: cannot record a purchase", "topic", name, "err", err)
	}
	a.client.Set(id, ext)
	b.buyBackoff, b.buyAfter = 0, time.Time{}
	b.log.Info("postage: topic bought with a stamp", "topic", name, "sheet", txid, "stamp", vout, "sats", stampSats(t))
	return true
}

// fail logs a failure to buy: a new one at once, the same one at most once
// a minute.
// failBuy is fail for a purchase that went wrong part way (a sheet the chain
// would not take, a carrier not made): the next purchase waits, longer each
// time. Waiting for a sheet to mine, or for coin, is not such a failure.
func (b *buyer) failBuy(what string, err error) {
	b.buyBackoff = min(max(2*b.buyBackoff, b.retryMin), b.retryMax)
	b.buyAfter = time.Now().Add(b.buyBackoff)
	b.fail(what, err)
}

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
	"Internet Postage spent on topic interest: stamp (a topic bought, or its period renewed, with one stamp), sheet (a sheet of stamps handed to the edge), reclaimed (a sheet whose used stamps' coin is back in the pool).",
	[]string{"event"}, nil)

func (b *buyer) collect(ch chan<- prometheus.Metric) {
	b.mu.Lock()
	stamps, sheets, reclaimed := b.stamps, b.sheets, b.reclaimed
	b.mu.Unlock()
	counter(ch, descInterestPostage, stamps, "stamp")
	counter(ch, descInterestPostage, sheets, "sheet")
	counter(ch, descInterestPostage, reclaimed, "reclaimed")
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
	// Bought is, for each topic bought (TopicID in hex), when its last
	// stamp was bought, when that stamp's period ends, and from which
	// sheet, so that a restarted bridge renews it on time instead of when
	// the edge next asks.
	Bought map[string]boughtRecord `json:"bought,omitempty"`
}

// boughtRecord is a topic's last purchase.
type boughtRecord struct {
	At    int64  `json:"at"`  // Unix seconds
	End   int64  `json:"end"` // Unix seconds: the stamp's period ends
	Sheet string `json:"sheet"`
}

// recordBought keeps a topic's last purchase, whose stamp's period ends at
// end, and forgets the purchases whose period has ended.
func (s *postageState) recordBought(id interest.TopicID, at, end time.Time, sheet string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Bought == nil {
		s.Bought = map[string]boughtRecord{}
	}
	s.Bought[hex.EncodeToString(id[:])] = boughtRecord{At: at.Unix(), End: end.Unix(), Sheet: sheet}
	for k, r := range s.Bought {
		if r.End <= at.Unix() {
			delete(s.Bought, k)
		}
	}
	return s.save()
}

// boughtLive are the purchases whose stamp's period has not ended at now,
// by topic: the ones the edge holds a grant for, if it kept its grants.
// The rest, and records with no end, are dropped from the state. A
// purchase whose period ended is not restored: the edge may serve the
// topic in a free slot of the quota by now, and a timed renewal would buy
// a stamp it does not need; if it asks for one, it is bought then. The end
// is on this bridge's clock: skew with the edge, or an edge that restarted
// without its grants file, is caught by the edge's own answers
// (ProofEnding, ProofRequired), at the cost of at most one stamp.
func (s *postageState) boughtLive(now time.Time) map[interest.TopicID]boughtRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[interest.TopicID]boughtRecord{}
	for k, r := range s.Bought {
		raw, err := hex.DecodeString(k)
		if err != nil || len(raw) != len(interest.TopicID{}) || r.End <= now.Unix() {
			delete(s.Bought, k)
			continue
		}
		var id interest.TopicID
		copy(id[:], raw)
		out[id] = r
	}
	return out
}

type doorRecord struct {
	Current *funding.Tree  `json:"current,omitempty"`
	Trees   []funding.Tree `json:"trees,omitempty"`
	Pending []pendingTree  `json:"pending,omitempty"`
	// FreeAt is, for each sheet, when the period of the last stamp used
	// from it ends (Unix seconds). A sheet whose stamps are all used has
	// its coin taken back once that time and reclaimMargin are past.
	FreeAt map[string]int64 `json:"free_at,omitempty"`
	// Reclaim is the transaction taking the coin of used stamps back,
	// sent and not yet seen mined; Reclaimed are the sheets whose coin is
	// back in the pool.
	Reclaim   *reclaimRecord `json:"reclaim,omitempty"`
	Reclaimed []string       `json:"reclaimed,omitempty"`
}

// reclaimRecord is a reclaim, recorded before it is first sent.
type reclaimRecord struct {
	Raw    string   `json:"raw"`
	Sheets []string `json:"sheets"`
	Sats   uint64   `json:"sats"`
	Sent   int64    `json:"sent,omitempty"` // when it was last sent, Unix seconds
	Tries  int      `json:"tries,omitempty"`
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
	// A state written before reclaims has no FreeAt: a sheet with stamps
	// used is taken as used until now and a period of reclaimLegacyPeriod.
	for _, r := range s.Doors {
		for _, t := range r.Trees {
			if _, ok := r.FreeAt[t.Txid]; !ok && t.Next > 0 && !slices.Contains(r.Reclaimed, t.Txid) {
				if r.FreeAt == nil {
					r.FreeAt = map[string]int64{}
				}
				r.FreeAt[t.Txid] = time.Now().Add(reclaimLegacyPeriod).Unix()
			}
		}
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

// pendingKeys are the keys with sheets signed and not recorded as mined.
func (s *postageState) pendingKeys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var keys []string
	for k, r := range s.Doors {
		if len(r.Pending) > 0 {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	return keys
}

// retire records that no stamp of a sheet is to be used.
func (s *postageState) retire(d, txid string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.door(d)
	if r.Current != nil && r.Current.Txid == txid {
		r.Current.Next = r.Current.Count
		r.Trees = producer.Index(r.Trees, r.Current)
	}
	for i := range r.Trees {
		if r.Trees[i].Txid == txid {
			r.Trees[i].Next = r.Trees[i].Count
			r.close(txid)
		}
	}
	return s.save()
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

// advance records that the stamps of the current sheet below next are used,
// the last until freeAt, the end of its period.
func (s *postageState) advance(d, txid string, next uint32, freeAt time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.door(d)
	if r.Current == nil || r.Current.Txid != txid {
		return fmt.Errorf("sheet %s is not the current one", txid)
	}
	if next > r.Current.Next {
		r.Current.Next = next
	}
	if r.FreeAt == nil {
		r.FreeAt = map[string]int64{}
	}
	r.FreeAt[txid] = max(r.FreeAt[txid], freeAt.Unix())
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
