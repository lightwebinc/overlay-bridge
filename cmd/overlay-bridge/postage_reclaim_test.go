package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/script/interpreter"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/funding"
	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/bcommon/nodeapi"
)

// reclaimLeg is a settlement leg and chain view for reclaims: it records
// what is sent, and mines it when mine is set.
type reclaimLeg struct {
	mu   sync.Mutex
	sent []*transaction.Transaction
	mine atomic.Bool
}

func (l *reclaimLeg) submit(_ context.Context, tx *transaction.Transaction) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sent = append(l.sent, tx)
	return nil
}

func (l *reclaimLeg) proof(_ context.Context, txid string) (*transaction.MerklePath, uint32, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, tx := range l.sent {
		if tx.TxID().String() == txid && l.mine.Load() {
			c := tx.ShallowClone()
			goldentest.Proven(c, 400)
			return c.MerklePath, 400, nil
		}
	}
	return nil, 0, nodeapi.ErrNotMined
}

func (l *reclaimLeg) all() []*transaction.Transaction {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.sent)
}

// A sheet whose stamps are all used has its coin taken back to the pool
// once the period of its last stamp has ended, and not before; a reclaim
// that has not mined is sent again, and once it mines its coin is in the
// pool and the sheet is not reclaimed again.
func TestPostageReclaimsUsedStamps(t *testing.T) {
	e := startPostageEdge(t, 0, newSeen)
	e.auth.floor.Store(5000)
	var logs syncBuffer
	leg := &reclaimLeg{}
	var b *buyer
	a, _, offset := startPostageBridge(t, e, []string{"tm_a"}, &logs, func(x *buyer) {
		b = x
		b.count = 1 // a sheet a stamp: one purchase uses a sheet up
		b.submit, b.proof = leg.submit, leg.proof
	})
	eventually(t, "tm_a live", &logs, func() bool { return e.rcv.IsLive("consumer", tid("tm_a")) })
	first := sheetOf(&logs, "tm_a")
	pool := b.e.Pool.Balance()

	// Within its period the stamp's coin stays where it is.
	time.Sleep(300 * time.Millisecond)
	if n := len(leg.all()); n != 0 {
		t.Fatalf("%d reclaims sent within the stamp's period", n)
	}

	// Past the period and the margin, the sheet is reclaimed; the topic is
	// renewed from a new sheet, whose period has just begun.
	offset.Add(int64(time.Hour + reclaimMargin + time.Minute))
	eventually(t, "a reclaim sent", &logs, func() bool { return len(leg.all()) == 1 })
	tx := leg.all()[0]
	if len(tx.Inputs) != 1 || tx.Inputs[0].SourceTXID.String() != first || tx.Inputs[0].SourceTxOutIndex != 0 {
		t.Fatalf("the reclaim spends %v, want stamp 0 of %s", tx.Inputs, first)
	}
	fund, err := b.sg.FundScript()
	if err != nil {
		t.Fatal(err)
	}
	if len(tx.Outputs) != 1 || !tx.Outputs[0].LockingScript.Equals(fund) {
		t.Fatalf("the reclaim pays %v, want the fund script", tx.Outputs)
	}
	prev := tx.Inputs[0].SourceTxOutput()
	if err := interpreter.NewEngine().Execute(interpreter.WithTx(tx, 0, prev), interpreter.WithForkID(),
		interpreter.WithAfterGenesis(), interpreter.WithAfterChronicle()); err != nil {
		t.Fatalf("the reclaim does not unlock the stamp: %v", err)
	}
	back := tx.Outputs[0].Satoshis
	if fee := prev.Satoshis - back; prev.Satoshis != 5000 || fee == 0 || fee > 1000 {
		t.Fatalf("stamp %d sat, back %d", prev.Satoshis, back)
	}
	// The record is kept until it mines.
	st := readState(t, b)
	for _, r := range st.Doors {
		if r.Reclaim == nil || len(r.Reclaim.Sheets) != 1 || r.Reclaim.Sheets[0] != first {
			t.Fatalf("the reclaim is not recorded: %+v", r)
		}
	}

	// Not mined: sent again after reclaimResend, the same transaction.
	offset.Add(int64(reclaimResend + time.Minute))
	eventually(t, "the reclaim sent again", &logs, func() bool { return len(leg.all()) == 2 })
	if again := leg.all()[1]; again.TxID().String() != tx.TxID().String() || again.Inputs[0].SourceTransaction == nil {
		t.Fatalf("sent again as %s, want %s with its sheet", again.TxID(), tx.TxID())
	}

	// Mined: its coin is in the pool, and the sheet is done.
	leg.mine.Store(true)
	offset.Add(int64(reclaimEvery + time.Second))
	eventually(t, "the coin back in the pool", &logs, func() bool { return gather(t, a)["overlay_bridge_interest_postage_total/reclaimed"] == 1 })
	if got := b.e.Pool.Balance(); got < pool+back {
		t.Fatalf("pool %d sat, want at least %d + %d", got, pool, back)
	}
	found := false
	for _, o := range b.e.Pool.Outputs() {
		if o.TxID == tx.TxID().String() && o.Satoshis == back && !o.Unproven {
			found = true
		}
	}
	if !found {
		t.Fatalf("the reclaim's output is not a proven coin in the pool: %v", b.e.Pool.Outputs())
	}
	for _, r := range readState(t, b).Doors {
		if r.Reclaim != nil || !slices.Contains(r.Reclaimed, first) {
			t.Fatalf("the reclaim is not recorded as done: %+v", r)
		}
	}
	offset.Add(int64(reclaimEvery + time.Second))
	time.Sleep(300 * time.Millisecond)
	for _, s := range leg.all()[2:] {
		for _, in := range s.Inputs {
			if in.SourceTXID.String() == first {
				t.Fatalf("sheet %s reclaimed twice", first)
			}
		}
	}
}

func readState(t *testing.T, b *buyer) *postageState {
	t.Helper()
	b.state.mu.Lock()
	raw, err := os.ReadFile(b.state.path)
	b.state.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	var st postageState
	if err := json.Unmarshal(raw, &st); err != nil {
		t.Fatal(err)
	}
	return &st
}

// A sheet whose stamps are not all used, whose last period has not ended,
// or which is reclaimed already, is not reclaimable.
func TestPostageReclaimable(t *testing.T) {
	s := &postageState{path: filepath.Join(t.TempDir(), "state.json"), Doors: map[string]*doorRecord{}}
	now := time.Now()
	r := s.door("d")
	r.Trees = []funding.Tree{
		{Txid: "used", Count: 2, Next: 2},
		{Txid: "half", Count: 2, Next: 1},
		{Txid: "late", Count: 1, Next: 1},
		{Txid: "done", Count: 1, Next: 1},
		{Txid: "never", Count: 3, Next: 3}, // retired before any stamp was used
	}
	r.FreeAt = map[string]int64{"used": now.Add(-time.Minute).Unix(), "half": 0, "late": now.Add(time.Minute).Unix(), "done": 0}
	r.Reclaimed = []string{"done"}
	var got []string
	for _, tr := range s.reclaimable("d", now) {
		got = append(got, tr.Txid)
	}
	if !slices.Equal(got, []string{"used", "never"}) {
		t.Fatalf("reclaimable %v, want [used never]", got)
	}
}

// While a sheet minted ahead waits for its block, its pending record is not
// asked about, so purchases from the current sheet go on; once it is held,
// the records are recovered as before.
func TestPostageRecoverWaitsOutASheetMintedAhead(t *testing.T) {
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 300}
	b, err := newBuyer(config{
		interestUpstream: "[::1]:8729", postageHome: filepath.Join(t.TempDir(), "home"),
		postageSettle: "arc:https://arc.invalid", postageChain: "woc:test", postageSheet: 4, postageAhead: 3,
	}, tr, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.unlock)
	// No chain view: a record asked about is answered with an error, and
	// holds purchases off.
	b.payer.Chain, b.payer.Asset = nil, nil
	release := make(chan struct{})
	var calls atomic.Int32
	b.fund = func(_ context.Context, lock *script.Script, sats uint64, count int) (*transaction.Transaction, *transaction.MerklePath, uint32, error) {
		n := calls.Add(1)
		if n > 1 {
			<-release // the sheet minted ahead waits for its block
		}
		nowhere := chainhash.Hash(bytes.Repeat([]byte{byte(n)}, 32))
		sheet := transaction.NewTransaction()
		sheet.AddInput(&transaction.TransactionInput{SourceTXID: &nowhere, UnlockingScript: &script.Script{},
			SequenceNumber: transaction.MaxTxInSequenceNum})
		for range count {
			sheet.AddOutput(&transaction.TransactionOutput{Satoshis: sats, LockingScript: lock})
		}
		goldentest.Proven(sheet, 290+uint32(n))
		return sheet, sheet.MerklePath, 290 + uint32(n), nil
	}
	var doorKey [33]byte
	doorKey[0] = 2
	doorKey[32] = 1
	trees, _, _, err := b.treesFor(doorKey, 100)
	if err != nil {
		t.Fatal(err)
	}
	if trees.Ahead != 3 {
		t.Fatalf("Ahead %d, want 3", trees.Ahead)
	}
	ctx := context.Background()
	if _, _, err := trees.Spend(ctx, 1); err != nil {
		t.Fatal(err)
	}
	eventually(t, "a sheet minted ahead", &syncBuffer{}, func() bool { return calls.Load() == 2 })
	key := makeSheetKey(doorKey, 100)
	if err := b.state.prepare(key, funding.Tree{Txid: "aa", Count: 4}, bwallet.Output{TxID: "bb"}); err != nil {
		t.Fatal(err)
	}
	if !b.recover(ctx, key, trees) {
		t.Fatal("a record held purchases off while a sheet was minted ahead")
	}
	close(release)
	if err := trees.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if len(trees.Held()) != 1 {
		t.Fatalf("%d sheets held, want the one minted ahead", len(trees.Held()))
	}
	delete(b.recovered, key)
	if b.recover(ctx, key, trees) {
		t.Fatal("once nothing is minted ahead, a record the chain cannot answer for still holds purchases off")
	}
}

// With -postage-ahead the next sheet is minted before the current one runs
// out, and the purchase after the last stamp uses it.
func TestPostageMintsAhead(t *testing.T) {
	e := startPostageEdge(t, 0, newSeen)
	var logs syncBuffer
	a, funded, _ := startPostageBridge(t, e, []string{"tm_a"}, &logs, func(b *buyer) {
		b.count, b.ahead = 2, 1
	})
	eventually(t, "tm_a live", &logs, func() bool { return e.rcv.IsLive("consumer", tid("tm_a")) })
	// One stamp of two used leaves one: the next sheet is minted ahead.
	eventually(t, "a sheet minted ahead", &logs, func() bool { return funded.Load() == 2 })
	a.update([]string{"tm_a", "tm_b", "tm_c"})
	eventually(t, "tm_b and tm_c live", &logs, func() bool {
		return e.rcv.IsLive("consumer", tid("tm_b")) && e.rcv.IsLive("consumer", tid("tm_c"))
	})
	if sheetOf(&logs, "tm_c") == sheetOf(&logs, "tm_a") {
		t.Fatalf("tm_c bought from tm_a's sheet, which had one stamp left for tm_b")
	}
	// tm_c took the sheet minted ahead and left it with one: one more is
	// minted ahead, and no sheet was minted on demand after the first.
	eventually(t, "the next sheet minted ahead", &logs, func() bool { return funded.Load() == 3 })
	time.Sleep(300 * time.Millisecond)
	if n := funded.Load(); n != 3 {
		t.Fatalf("%d sheets minted, want 3", n)
	}
}

// Stamps that hold too little to pay for their reclaim are left on the
// chain and recorded as done, not tried again.
func TestPostageReclaimTooLittle(t *testing.T) {
	e := startPostageEdge(t, 0, newSeen)
	e.auth.floor.Store(100) // a stamp of 100 sat cannot pay a fee of 100 and keep 100
	var logs syncBuffer
	leg := &reclaimLeg{}
	var b *buyer
	_, _, offset := startPostageBridge(t, e, []string{"tm_a"}, &logs, func(x *buyer) {
		b = x
		b.count = 1
		b.submit, b.proof = leg.submit, leg.proof
	})
	eventually(t, "tm_a live", &logs, func() bool { return e.rcv.IsLive("consumer", tid("tm_a")) })
	first := sheetOf(&logs, "tm_a")
	offset.Add(int64(time.Hour + reclaimMargin + time.Minute))
	eventually(t, "recorded as done", &logs, func() bool {
		for _, r := range readState(t, b).Doors {
			if slices.Contains(r.Reclaimed, first) {
				return true
			}
		}
		return false
	})
	if n := len(leg.all()); n != 0 {
		t.Fatalf("%d reclaims sent for stamps that cannot pay for one", n)
	}
}

// A reclaim that does not mine is never dropped: after reclaimTries it is
// sent again every reclaimHold, the same transaction, and its record stays.
func TestPostageReclaimNeverDropped(t *testing.T) {
	e := startPostageEdge(t, 0, newSeen)
	e.auth.floor.Store(5000)
	var logs syncBuffer
	leg := &reclaimLeg{}
	var b *buyer
	_, _, offset := startPostageBridge(t, e, []string{"tm_a"}, &logs, func(x *buyer) {
		b = x
		b.count = 1
		b.submit, b.proof = leg.submit, leg.proof
	})
	eventually(t, "tm_a live", &logs, func() bool { return e.rcv.IsLive("consumer", tid("tm_a")) })
	offset.Add(int64(time.Hour + reclaimMargin + time.Minute))
	eventually(t, "a reclaim sent", &logs, func() bool { return len(leg.all()) == 1 })
	txid := leg.all()[0].TxID().String()
	for n := 2; n <= reclaimTries+2; n++ {
		step := reclaimResend
		if n > reclaimTries {
			step = reclaimHold
		}
		offset.Add(int64(step + time.Minute))
		eventually(t, "sent again", &logs, func() bool { return len(leg.all()) >= n })
	}
	for _, tx := range leg.all() {
		if tx.TxID().String() != txid {
			t.Fatalf("a second reclaim %s over the same stamps; want only %s", tx.TxID(), txid)
		}
	}
	for _, r := range readState(t, b).Doors {
		if r.Reclaim == nil || r.Reclaim.Tries < reclaimTries+2 {
			t.Fatalf("the reclaim record is not kept: %+v", r.Reclaim)
		}
	}
}

// A state written before reclaims has no FreeAt: its used sheets are held
// for a day from the load, not reclaimed at once.
func TestPostageStateBeforeReclaims(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	raw := `{"doors":{"d":{"trees":[{"txid":"used","count":1,"next":1},{"txid":"fresh","count":2,"next":0}]}}}`
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := loadPostageState(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := s.reclaimable("d", time.Now().Add(reclaimLegacyPeriod-time.Minute)); len(got) != 0 {
		t.Fatalf("reclaimable at once: %v", got)
	}
	if got := s.reclaimable("d", time.Now().Add(reclaimLegacyPeriod+time.Minute)); len(got) != 1 || got[0].Txid != "used" {
		t.Fatalf("reclaimable after a day: %v", got)
	}
}

// A sheet minted ahead stays pending until it is used and is asked about
// every minute: that it is mined is logged once, not every minute.
func TestPostageHeldSheetLoggedOnce(t *testing.T) {
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 300}
	b, err := newBuyer(config{
		interestUpstream: "[::1]:8729", postageHome: filepath.Join(t.TempDir(), "home"),
		postageSettle: "arc:https://arc.invalid", postageChain: "woc:test", postageSheet: 4, postageAhead: 3,
	}, tr, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.unlock)
	var calls atomic.Int32
	b.fund = func(_ context.Context, lock *script.Script, sats uint64, count int) (*transaction.Transaction, *transaction.MerklePath, uint32, error) {
		n := calls.Add(1)
		nowhere := chainhash.Hash(bytes.Repeat([]byte{byte(n)}, 32))
		sheet := transaction.NewTransaction()
		sheet.AddInput(&transaction.TransactionInput{SourceTXID: &nowhere, UnlockingScript: &script.Script{},
			SequenceNumber: transaction.MaxTxInSequenceNum})
		for range count {
			sheet.AddOutput(&transaction.TransactionOutput{Satoshis: sats, LockingScript: lock})
		}
		goldentest.Proven(sheet, 290+uint32(n))
		return sheet, sheet.MerklePath, 290 + uint32(n), nil
	}
	var doorKey [33]byte
	doorKey[0] = 2
	doorKey[32] = 1
	trees, _, _, err := b.treesFor(doorKey, 100)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, _, err := trees.Spend(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if err := trees.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if len(trees.Held()) != 1 {
		t.Fatalf("%d sheets held, want the one minted ahead", len(trees.Held()))
	}
	// A sheet the pool mints is recorded by Prepare; this test's funder
	// skips it, so the record is written here.
	key := makeSheetKey(doorKey, 100)
	if err := b.state.prepare(key, trees.Held()[0], bwallet.Output{TxID: "bb"}); err != nil {
		t.Fatal(err)
	}
	var logs syncBuffer
	b.log = slog.New(slog.NewTextHandler(&logs, nil))
	for range 3 {
		delete(b.recovered, key)
		if !b.recover(ctx, key, trees) {
			t.Fatal("a held sheet held purchases off")
		}
	}
	if n := strings.Count(logs.String(), "a sheet signed earlier is mined"); n != 1 {
		t.Fatalf("a held sheet's being mined logged %d times over three recoveries, want 1:\n%s", n, logs.String())
	}
}
