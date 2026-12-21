package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/netip"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
	"github.com/lightwebinc/bcommon/door"
	"github.com/lightwebinc/bcommon/interestsig"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/lightwebinc/shard-common/interest"
	"github.com/lightwebinc/shard-common/objfmt"
	"github.com/lightwebinc/teranode-bridge/lanes"
)

// lanesBound waits until every lane listens, or ctx is done.
func lanesBound(ctx context.Context, ls ...*lanes.Lane) bool {
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()
	for {
		all := true
		for _, l := range ls {
			all = all && l.Bound()
		}
		if all {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-t.C:
		}
	}
}

// announcer tells the delivery edge which topics this bridge needs: topic
// interest (shard-common/interest).
//
// -topics is the only topic name map the bridge has, and the consumer's
// election lives in an account the bridge does not own. The two can drift,
// and a topic the edge is not delivering is discarded in silence here. With
// an announcer the bridge says what it needs and the edge answers for each
// topic: served, or the reason it is not. A topic the election does not
// cover is then a line in this log at the moment it happens, and where the
// account has an interest quota it is simply delivered.
type announcer struct {
	client   *interest.Client
	bind     netip.AddrPort
	withdraw bool
	log      *slog.Logger

	// deliverTo is the lane named with every topic (-interest-deliver-to),
	// or not valid when none is; ext is the record extension that names it,
	// nil when none is.
	deliverTo netip.AddrPort
	ext       []byte

	// How often the edges' state is checked for logging.
	watchEvery time.Duration

	mu         sync.Mutex
	names      map[interest.TopicID]string
	status     map[interest.TopicID]interest.Status
	sendErrs   int       // failed sends not yet logged
	sendErrAt  time.Time // when one was last logged
	notHonored bool      // the hop above not honoring deliverTo has been logged

	// postage buys the topics past the interest quota (-postage-home), or
	// is nil.
	postage *buyer

	// signs: the client speaks wire version 1, which carries host evidence.
	// proof is the stamp a topic was bought with (ExtProof value); evidence
	// is the host evidence carrier an engine offers for a topic; kept the
	// engines' sheets handed upward. Each record is a.ext, then the proof,
	// then the evidence.
	signs bool
	// setMu orders record writes: a record is built and sent under it, so
	// the buyer and the follower never send an older record after a newer
	// one. Not a.mu: the client may call onStatus from inside Set.
	setMu    sync.Mutex
	proof    map[interest.TopicID][]byte
	evidence map[interest.TopicID][]byte
	kept     map[[32]byte]bool
}

// maxLifetime is the longest lifetime the wire can ask for; the next value
// up asks for the edge's default.
const maxLifetime = time.Duration(interest.LifetimeDefault-1) * time.Second

// newAnnouncer returns nil when -interest-upstream is not set. tracker is the
// bridge's own header chain, which postage checks proofs against when
// -postage-headers names no other source.
func newAnnouncer(c config, names []string, tracker chaintracker.ChainTracker, log *slog.Logger) (*announcer, error) {
	if strings.TrimSpace(c.interestUpstream) == "" {
		if strings.TrimSpace(c.interestDeliver) != "" {
			return nil, fmt.Errorf("-interest-deliver-to needs -interest-upstream: the address is named to the hop the bridge announces to")
		}
		if c.interestKeyFile != "" {
			return nil, fmt.Errorf("-interest-key-file needs -interest-upstream: the key signs what the bridge announces there")
		}
		return nil, checkPostage(c, 0)
	}
	deliverTo, ext, err := deliveryExt(c.interestDeliver)
	if err != nil {
		return nil, err
	}
	bind, err := netip.ParseAddrPort(c.interestBind)
	if err != nil {
		return nil, fmt.Errorf("-interest-bind %q: %w", c.interestBind, err)
	}
	// Resolve each upstream in the family the bind address sends from. A
	// name with both kinds of address would otherwise resolve to IPv4,
	// which a socket bound to an IPv6 address cannot reach.
	network, family := "udp", ""
	switch ba := bind.Addr().Unmap(); {
	case ba.Is4():
		network, family = "udp4", "IPv4"
	case !ba.IsUnspecified():
		network, family = "udp6", "IPv6"
	}
	var ups []netip.AddrPort
	for _, f := range splitList(c.interestUpstream) {
		ua, err := net.ResolveUDPAddr(network, f)
		if err != nil {
			if family != "" {
				return nil, fmt.Errorf("-interest-upstream %q: %w; -interest-bind sends %s only", f, err, family)
			}
			return nil, fmt.Errorf("-interest-upstream %q: %w", f, err)
		}
		ap := ua.AddrPort()
		if ap.Port() == 0 || ap.Addr().IsUnspecified() {
			return nil, fmt.Errorf("-interest-upstream %q: need an address and a port", f)
		}
		ups = append(ups, ap)
	}
	if c.interestLifetime < 0 || c.interestLifetime%time.Second != 0 {
		return nil, fmt.Errorf("-interest-lifetime %s: whole seconds, or 0 for the edge's default", c.interestLifetime)
	}
	if c.interestLifetime > maxLifetime {
		return nil, fmt.Errorf("-interest-lifetime %s: at most %s", c.interestLifetime, maxLifetime)
	}
	if err := checkPostage(c, len(ups)); err != nil {
		return nil, err
	}
	// A lane on another port than the one named receives nothing that is
	// sent to the name, unless something forwards it. That may be meant (a
	// port mapped in front of the bridge), so it is said, not refused.
	// SplitHostPort, not ParseAddrPort: -beef-lane may be written ":9171".
	if _, port, err := net.SplitHostPort(c.beefLane); err == nil && deliverTo.IsValid() && port != strconv.Itoa(int(deliverTo.Port())) {
		log.Warn("topic interest: -interest-deliver-to names a port -beef-lane does not listen on",
			"deliver_to", deliverTo.String(), "beef_lane", c.beefLane,
			"consequence", "records sent to the address named arrive here only if something forwards that port to the lane")
	}
	a := &announcer{
		bind: bind, withdraw: c.interestWithdraw, log: log, watchEvery: time.Second,
		deliverTo: deliverTo, ext: ext,
		names:  make(map[interest.TopicID]string, len(names)),
		status: make(map[interest.TopicID]interest.Status, len(names)),
		proof:  map[interest.TopicID][]byte{}, evidence: map[interest.TopicID][]byte{}, kept: map[[32]byte]bool{},
	}
	var sign func([]byte) ([]byte, error)
	keyPub := ""
	if c.interestKeyFile != "" {
		var err error
		if sign, keyPub, err = loadInterestKey(c.interestKeyFile); err != nil {
			return nil, err
		}
	}
	if c.postageHome != "" {
		var err error
		if a.postage, err = newBuyer(c, tracker, log); err != nil {
			return nil, err
		}
		// The home's identity signs: the key a stamp's carrier names must
		// be the key the edge sees sign.
		sign, keyPub = interestsig.Signer(a.postage.priv), a.postage.sg.IdentityHex()
	}
	a.signs = sign != nil
	a.client = interest.NewClient(interest.ClientConfig{
		SenderID:  interest.NewSenderID(c.interestLabel),
		Upstreams: ups,
		Lifetime:  uint32(c.interestLifetime / time.Second),
		OnStatus:  a.onStatus,
		Sign:      sign,
	})
	for _, n := range names {
		id := interest.TopicID(objfmt.TopicID(n))
		a.names[id] = n
		a.status[id] = interest.StatusPending
		a.client.Set(id, ext)
	}
	attrs := []any{"upstreams", ups, "announce_from", bind.String(), "topics", len(names)}
	if keyPub != "" {
		attrs = append(attrs, "interest_key", keyPub)
	}
	if deliverTo.IsValid() {
		attrs = append(attrs, "deliver_to", deliverTo.String())
	}
	log.Info("topic interest is ON", attrs...)
	return a, nil
}

// deliveryExt returns the record extension that names addr as where a
// topic's delivery records should arrive, a unicast stream of records, or
// nothing when addr is empty.
//
// A host behind a distributing relay has no lane of its own at the edge: the
// consumer's lane ends at the relay, which sends each topic's records on to
// the hosts that asked for it, at the address each names. Without a name the
// relay holds the topic for the bridge and sends it nothing.
func deliveryExt(addr string) (netip.AddrPort, []byte, error) {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return netip.AddrPort{}, nil, nil
	}
	ap, err := netip.ParseAddrPort(addr)
	if err != nil || ap.Port() == 0 {
		return netip.AddrPort{}, nil, fmt.Errorf("-interest-deliver-to %q: need an address and a port", addr)
	}
	if ap.Addr().Zone() != "" {
		// The wire carries no zone, so the hop above could not tell which
		// link the address is on.
		return netip.AddrPort{}, nil, fmt.Errorf("-interest-deliver-to %q: an address with a zone cannot be named; name one the hop above routes to", addr)
	}
	d := interest.Delivery{Kind: interest.DeliverUnicast, Encoding: interest.EncodeRecords, Addr: ap.Addr(), Port: ap.Port()}
	v, err := d.AppendValue(nil)
	if err != nil {
		return netip.AddrPort{}, nil, fmt.Errorf("-interest-deliver-to %q: %w", addr, err)
	}
	return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port()), interest.AppendTLV(nil, interest.ExtDelivery, v), nil
}

// update makes the announced topics names, for a bridge whose topics change
// while it runs: a topic new to the set is announced at once and a topic that
// left it is withdrawn, so the edge stops delivering it. The others are left
// as they are.
func (a *announcer) update(names []string) {
	a.setMu.Lock()
	defer a.setMu.Unlock()
	want := make(map[interest.TopicID]string, len(names))
	for _, n := range names {
		want[interest.TopicID(objfmt.TopicID(n))] = n
	}
	var add, drop []interest.TopicID
	a.mu.Lock()
	for id, n := range want {
		if _, ok := a.names[id]; !ok {
			add = append(add, id)
			a.names[id] = n
			a.status[id] = interest.StatusPending
		}
	}
	for id := range a.names {
		if _, ok := want[id]; !ok {
			drop = append(drop, id)
			delete(a.names, id)
			delete(a.status, id)
		}
	}
	a.mu.Unlock()
	// Outside the lock: the client may report a status from inside a call.
	a.mu.Lock()
	for _, id := range drop {
		delete(a.proof, id)
		delete(a.evidence, id)
	}
	exts := make([][]byte, len(add))
	for i, id := range add {
		exts[i] = a.extLocked(id)
	}
	a.mu.Unlock()
	for _, id := range drop {
		a.client.Remove(id)
	}
	for i, id := range add {
		a.client.Set(id, exts[i])
	}
}

// extLocked is a topic's record extension: the delivery address, the
// stamp it was bought with, and the host evidence an engine offers for it.
// The caller holds a.mu.
func (a *announcer) extLocked(id interest.TopicID) []byte {
	ext := bytes.Clone(a.ext)
	if p := a.proof[id]; p != nil {
		ext = interest.AppendProof(ext, door.ProofCarrier, p)
	}
	if e := a.evidence[id]; e != nil {
		if v, err := interest.AppendEvidence(nil, []interest.Evidence{{Kind: interest.EvidenceHost, Value: e}}); err == nil {
			ext = append(ext, v...)
		}
	}
	return ext
}

// setProof announces a topic with the stamp it was bought with.
func (a *announcer) setProof(id interest.TopicID, carrier []byte) {
	a.setMu.Lock()
	defer a.setMu.Unlock()
	a.mu.Lock()
	if _, ok := a.names[id]; !ok {
		// Dropped while it was being bought: not announced again.
		a.mu.Unlock()
		return
	}
	a.proof[id] = bytes.Clone(carrier)
	ext := a.extLocked(id)
	a.mu.Unlock()
	a.client.Set(id, ext)
}

// setEvidence takes the engines' host evidence: each carried topic is
// announced again when its carrier changed, and the engines' sheets are
// handed upward and kept (interest.Client.Keep), so a hop above can check
// the carriers. The bridge checks nothing itself; each hop decides. Only a
// signing bridge carries evidence: wire version 0 has none.
func (a *announcer) setEvidence(byTopic map[string][]byte, sheets [][]byte) {
	if !a.signs {
		return
	}
	a.setMu.Lock()
	defer a.setMu.Unlock()
	type upd struct {
		id  interest.TopicID
		ext []byte
	}
	var us []upd
	a.mu.Lock()
	for id, n := range a.names {
		c := byTopic[n]
		if bytes.Equal(c, a.evidence[id]) {
			continue
		}
		if c == nil {
			delete(a.evidence, id)
		} else {
			a.evidence[id] = bytes.Clone(c)
		}
		us = append(us, upd{id, a.extLocked(id)})
	}
	want := map[[32]byte][]byte{}
	for _, s := range sheets {
		want[sha256.Sum256(s)] = s
	}
	var keep [][]byte
	var drop [][32]byte
	for h, s := range want {
		if !a.kept[h] {
			a.kept[h] = true
			keep = append(keep, s)
		}
	}
	for h := range a.kept {
		if _, ok := want[h]; !ok {
			delete(a.kept, h)
			drop = append(drop, h)
		}
	}
	a.mu.Unlock()
	for _, s := range keep {
		if err := a.client.Keep(interest.ObjectSheet, s); err != nil {
			a.log.Warn("host evidence: a sheet cannot be handed upward", "err", err)
		}
	}
	for _, h := range drop {
		a.client.Drop(h)
	}
	for _, u := range us {
		a.client.Set(u.id, u.ext)
	}
}

// onStatus reports the edge's answer for a topic, loudly when it means
// objects are not arriving.
func (a *announcer) onStatus(id interest.TopicID, st interest.Status) {
	a.mu.Lock()
	name, ok := a.names[id]
	if !ok {
		// Withdrawn since (update): an answer about it no longer counts.
		a.mu.Unlock()
		return
	}
	prev := a.status[id]
	a.status[id] = st
	a.mu.Unlock()
	if a.postage != nil {
		a.postage.answered(id)
	}
	switch {
	case st.Served():
		if !prev.Served() {
			a.log.Info("topic served by the edge", "topic", name)
		}
		if st == interest.StatusAddressNotHonored && a.deliverTo.IsValid() {
			a.logNotHonored(name)
		}
		if st == interest.StatusProofEnding && a.postage != nil {
			a.log.Info("topic interest: the stamp holding a topic ends soon; buying the next", "topic", name)
		}
	case st == interest.StatusPending:
	case st == interest.StatusProofRequired && a.postage != nil:
		a.log.Info("topic interest: the topic is past the interest quota and the edge asks for a stamp; buying one", "topic", name)
	case st == interest.StatusProofRequired:
		a.log.Warn("TOPIC NOT DELIVERED: it is past the interest quota and the edge sells it for postage, which this bridge does not buy",
			"topic", name,
			"consequence", "the edge delivers nothing for this topic",
			"fix", "set -postage-home to buy topics past the quota, or have the quota raised")
	case st == interest.StatusProofUnknown:
		a.log.Info("topic interest: the edge cannot judge the stamp yet, as before it holds the sheet; asked again", "topic", name)
	case st == interest.StatusProofRefused:
		a.log.Warn("TOPIC NOT DELIVERED: the edge refused the stamp this bridge bought the topic with",
			"topic", name,
			"consequence", "no stamp is bought for it again until the edge's answer changes",
			"fix", "check the edge's terms (its floor and door) against the sheet's stamps")
	case st == interest.StatusBadAddress && a.deliverTo.IsValid():
		a.log.Warn("TOPIC NOT DELIVERED: the hop above refused the address -interest-deliver-to names",
			"topic", name, "deliver_to", a.deliverTo.String(),
			"consequence", "the topic is not held there, so nothing is delivered for it",
			"fix", "name the address this bridge announces from, or one inside the prefix the relay allows it to announce from")
	case st == interest.StatusOutsideBound:
		a.log.Warn("TOPIC NOT DELIVERED: it is not in the consumer's election and the account has no interest quota",
			"topic", name,
			"consequence", "the edge delivers nothing for this topic; objects published to it never reach this bridge",
			"fix", "add the topic to the consumer's election, or have an interest quota granted")
	case st == interest.StatusOverCap:
		a.log.Warn("TOPIC NOT DELIVERED: the consumer's interest quota is used up",
			"topic", name,
			"consequence", "asked again at every refresh; delivered as soon as quota is free",
			"fix", "add the topic to the consumer's election, or have the quota raised")
	case st == interest.StatusNotServed || st == interest.StatusUnserved:
		a.log.Warn("TOPIC NOT DELIVERED: no path this bridge announces to delivers the topic's group",
			"topic", name,
			"consequence", "no stream exists for this topic on this tunnel")
	default:
		a.log.Warn("TOPIC NOT DELIVERED", "topic", name, "reason", st.String())
	}
}

// logNotHonored says once that the hop above holds the topics but ignores the
// address they name. An edge answers so, and so does a relay that does not
// distribute: both deliver as provisioned, which reaches this bridge only if
// its lane is the one provisioned. Once, because every topic gets the same
// answer.
func (a *announcer) logNotHonored(topic string) {
	a.mu.Lock()
	first := !a.notHonored
	a.notHonored = true
	a.mu.Unlock()
	if first {
		a.log.Warn("TOPIC INTEREST: the hop above does not honor -interest-deliver-to and delivers as provisioned",
			"deliver_to", a.deliverTo.String(), "topic", topic,
			"consequence", "records arrive here only if this bridge's lane is the one provisioned for the consumer",
			"fix", "announce to a distributing relay, which sends records to the address named, or leave -interest-deliver-to empty when announcing to the edge")
	}
}

// Serve announces until ctx is done. The announcer is not on the data path:
// a socket that cannot be opened, or that fails, is logged and opened again,
// and never stops the bridge.
func (a *announcer) Serve(ctx context.Context) error {
	go a.watch(ctx)
	if a.postage != nil {
		go a.postage.run(ctx, a)
	}
	wait := time.Second
	for {
		start := time.Now()
		err := a.serveOnce(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if time.Since(start) > time.Minute {
			wait = time.Second
		}
		a.log.Error("TOPIC INTEREST STOPPED: the announcer's socket failed",
			"err", err, "retry_in", wait,
			"consequence", "the edge keeps what was announced until its lifetime runs out; nothing new is announced meanwhile",
			"fix", "-interest-bind must be an address of this host; it is tried again")
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
		if wait *= 2; wait > 30*time.Second {
			wait = 30 * time.Second
		}
	}
}

func (a *announcer) serveOnce(ctx context.Context) error {
	conn, err := net.ListenUDP("udp", net.UDPAddrFromAddrPort(a.bind))
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	return interest.RunClient(ctx, conn, a.client, interest.RunOptions{
		// Off by default: a bridge that restarts wants what it needs to keep
		// arriving meanwhile, and what it announced lapses by itself if it
		// does not come back.
		WithdrawOnExit: a.withdraw,
		OnError:        a.sendError,
	})
}

// sendError logs a failed send: the first at once, then at most one line a
// minute with the number that failed, so a bridge that cannot reach its edge
// says so without flooding the log.
func (a *announcer) sendError(err error) {
	a.mu.Lock()
	a.sendErrs++
	now := time.Now()
	if now.Sub(a.sendErrAt) < time.Minute {
		a.mu.Unlock()
		return
	}
	n := a.sendErrs
	a.sendErrs, a.sendErrAt = 0, now
	a.mu.Unlock()
	a.log.Warn("TOPIC INTEREST: cannot send to the edge", "err", err, "failed", n,
		"consequence", "the edge is not told what this bridge needs",
		"fix", "check the route from -interest-bind to -interest-upstream")
}

// watch logs what the edges' silence means.
//
// Every edge silent is a warning: nothing the bridge announces is applied,
// what the edges hold for it lapses when its lifetime runs out, and each
// topic keeps its last answer meanwhile, so without this line a bridge whose
// edge has gone would say nothing.
//
// One edge silent while another answers is not. A standby edge holds no
// record of a consumer it is not delivering to, so it stays silent until
// delivery moves to it, and the edge that delivered goes silent once delivery
// has moved away. A warning there would fire on every bridge that names both
// of its edges, as it should, and teach its operator to ignore the one that
// matters. So each such edge gets one line at Info.
//
// An idle bridge sends only at each refresh, so a silence is noticed then.
func (a *announcer) watch(ctx context.Context) {
	t := time.NewTicker(a.watchEvery)
	defer t.Stop()
	w := newEdgeWatch(a.log)
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		w.step(a.client.Upstreams())
	}
}

// edgeWatch turns successive looks at the edges into log lines, as watch
// describes. It keeps no clock, so a test can drive it a step at a time.
type edgeWatch struct {
	log      *slog.Logger
	answered map[netip.AddrPort]bool   // has answered at least once
	noted    map[netip.AddrPort]bool   // its silence has been logged
	warned   bool                      // the last look found no edge answering
	refused  map[netip.AddrPort]uint64 // signature refusals already logged
	signErrs map[netip.AddrPort]uint64 // signing failures already logged
}

func newEdgeWatch(log *slog.Logger) *edgeWatch {
	return &edgeWatch{log: log, answered: map[netip.AddrPort]bool{}, noted: map[netip.AddrPort]bool{},
		refused: map[netip.AddrPort]uint64{}, signErrs: map[netip.AddrPort]uint64{}}
}

func (w *edgeWatch) step(ups []interest.UpstreamInfo) {
	reachable, silent := 0, 0
	for _, u := range ups {
		switch {
		case u.Reachable:
			reachable++
		case isSilent(u):
			silent++
		}
	}
	// No edge answers once one has shown it is silent and none answers: then
	// nothing this bridge announces is applied, whether or not every edge
	// has reached the silent mark yet.
	noneAnswers := reachable == 0 && silent > 0
	for _, u := range ups {
		addr := u.Addr.String()
		if n := u.Stats.Signature; n > w.refused[u.Addr] {
			// Said once per new refusal seen, not at every look.
			w.refused[u.Addr] = n
			w.log.Warn("TOPIC INTEREST: the edge refused this bridge's signature", "upstream", addr,
				"consequence", "nothing this bridge announces is applied there",
				"fix", "register the key -interest-key-file holds for the tunnel, or set -interest-key-file if the tunnel takes signed interest only")
		}
		if n := u.Stats.SignErrors; n > w.signErrs[u.Addr] {
			w.signErrs[u.Addr] = n
			w.log.Warn("TOPIC INTEREST: this bridge could not sign an interest message", "upstream", addr,
				"consequence", "the message was not sent",
				"fix", "replace the key in -interest-key-file")
		}
		switch {
		case u.Reachable:
			// Said for an edge whose silence was logged, and for the first edge
			// to answer after the warning, so the warning never stands alone.
			if w.noted[u.Addr] || w.warned {
				w.log.Info("topic interest: the edge answers", "upstream", addr)
			}
			w.noted[u.Addr], w.answered[u.Addr] = false, true
		case isSilent(u) && !w.noted[u.Addr] && !noneAnswers:
			w.noted[u.Addr] = true
			if w.answered[u.Addr] {
				w.log.Info("topic interest: an edge stopped answering while another answers",
					"upstream", addr, "consequence", "the edge that answers holds this bridge's interest")
			} else {
				w.log.Info("topic interest: an edge does not answer while another does, as a standby edge does until delivery moves to it",
					"upstream", addr)
			}
		}
	}
	if noneAnswers && !w.warned {
		names := make([]string, 0, len(ups))
		for _, u := range ups {
			names = append(names, u.Addr.String())
			if isSilent(u) {
				w.noted[u.Addr] = true
			}
		}
		w.log.Warn("TOPIC INTEREST: no edge answers", "upstreams", strings.Join(names, ","),
			"consequence", "nothing this bridge announces is applied, and what the edges hold for it lapses when its lifetime runs out",
			"fix", "check that the edges listen for interest and that the tunnel passes it")
	}
	w.warned = noneAnswers
}

// isSilent reports an upstream that has stopped answering, or never has.
// The client marks an edge that has answered unreachable after three
// timeouts in a row. Before its first answer an edge is sent one probe at a
// time, so three timeouts are three unanswered probes in a row there too.
func isSilent(u interest.UpstreamInfo) bool { return !u.Reachable && u.Stats.Timeouts >= 3 }

var (
	descInterestTopics = prometheus.NewDesc("overlay_bridge_interest_topics",
		"Topics this bridge announces to its edge, by the edge's answer: ok (served), pending (no answer yet), outside_bound (not in the election and no quota), over_cap (quota used up), not_served (no announced path delivers the topic's group), bad_address (the hop above refused the address -interest-deliver-to names), or another refusal. Anything but ok and pending is a topic whose objects are not arriving.",
		[]string{"status"}, nil)
	descInterestUp = prometheus.NewDesc("overlay_bridge_interest_upstream",
		"State of each edge this bridge announces to: reachable (it has answered since the last three consecutive losses), synced (it holds exactly what this bridge announced), held (topics it holds for this bridge).",
		[]string{"upstream", "state"}, nil)
	descInterestEvents = prometheus.NewDesc("overlay_bridge_interest_events_total",
		"Exchanges with each edge that went other than plainly: timeout (unanswered), sync (a full replay), token (first contact, or the edge restarted or changed), mismatch (the edge's set differed from the one expected).",
		[]string{"upstream", "event"}, nil)
)

// interestStatuses are exported at zero so a rule over them is defined
// before anything is refused.
var interestStatuses = []interest.Status{
	interest.StatusOK, interest.StatusPending, interest.StatusOutsideBound,
	interest.StatusOverCap, interest.StatusNotServed,
}

func (a *announcer) describe(ch chan<- *prometheus.Desc) {
	ch <- descInterestTopics
	ch <- descInterestUp
	ch <- descInterestEvents
	if a.postage != nil {
		ch <- descInterestPostage
	}
}

func (a *announcer) collect(ch chan<- prometheus.Metric) {
	counts := map[string]int{}
	for _, st := range interestStatuses {
		counts[st.String()] = 0
	}
	if a.deliverTo.IsValid() {
		// Only a bridge that names an address can have it refused.
		counts[interest.StatusBadAddress.String()] = 0
	}
	a.mu.Lock()
	for _, st := range a.status {
		if st == interest.StatusAddressNotHonored || st == interest.StatusProofEnding {
			st = interest.StatusOK
		}
		counts[st.String()]++
	}
	a.mu.Unlock()
	keys := make([]string, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		gauge(ch, descInterestTopics, float64(counts[k]), k)
	}
	flag := func(b bool) float64 {
		if b {
			return 1
		}
		return 0
	}
	for _, u := range a.client.Upstreams() {
		addr := u.Addr.String()
		gauge(ch, descInterestUp, flag(u.Reachable), addr, "reachable")
		gauge(ch, descInterestUp, flag(u.Synced), addr, "synced")
		gauge(ch, descInterestUp, float64(u.Held), addr, "held")
		counter(ch, descInterestEvents, u.Stats.Timeouts, addr, "timeout")
		counter(ch, descInterestEvents, u.Stats.Syncs, addr, "sync")
		counter(ch, descInterestEvents, u.Stats.Tokens, addr, "token")
		counter(ch, descInterestEvents, u.Stats.Mismatches, addr, "mismatch")
		counter(ch, descInterestEvents, u.Stats.Signature, addr, "signature_refused")
		counter(ch, descInterestEvents, u.Stats.SignErrors, addr, "sign_error")
	}
	if a.postage != nil {
		a.postage.collect(ch)
	}
}

// loadInterestKey reads an interest key file: the private key as 64 hex
// characters, readable by its owner only. It returns the signer and the
// public key in hex, which the customer registers for its tunnel.
func loadInterestKey(path string) (func([]byte) ([]byte, error), string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, "", fmt.Errorf("-interest-key-file: %w", err)
	}
	defer func() { _ = f.Close() }()
	// The mode is checked on the file opened, before the secret is read.
	fi, err := f.Stat()
	if err != nil {
		return nil, "", fmt.Errorf("-interest-key-file: %w", err)
	}
	if fi.Mode().Perm()&0o077 != 0 {
		return nil, "", fmt.Errorf("-interest-key-file %s is readable by others (mode %v); chmod 600 it", path, fi.Mode().Perm())
	}
	b, err := io.ReadAll(io.LimitReader(f, 4096))
	if err != nil {
		return nil, "", fmt.Errorf("-interest-key-file: %w", err)
	}
	raw, err := hex.DecodeString(strings.TrimSpace(string(b)))
	// A private key is a scalar in [1, N-1]: zero, or N and above, would load
	// and sign, under a public key no one can usefully register.
	if k := new(big.Int).SetBytes(raw); err == nil && (k.Sign() == 0 || k.Cmp(ec.S256().N) >= 0) {
		err = errors.New("not a valid secp256k1 private key")
	}
	if err != nil || len(raw) != 32 {
		return nil, "", fmt.Errorf("-interest-key-file %s: want a 32-byte private key in hex", path)
	}
	priv, pub := ec.PrivateKeyFromBytes(raw)
	return interestsig.Signer(priv), hex.EncodeToString(pub.Compressed()), nil
}
