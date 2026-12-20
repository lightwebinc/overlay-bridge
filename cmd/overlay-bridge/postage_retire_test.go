package main

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/script/interpreter"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/goldentest"
)

// retireBuyer is a postage home with 50,000 sat in its pool and two sheets
// of four stamps of 5,000 sat at one door: the current one, a stamp of it
// used until freeAt, and one minted ahead, held and recorded as pending.
func retireBuyer(t *testing.T, freeAt time.Time) (b *buyer, key, current, held string, leg *reclaimLeg) {
	t.Helper()
	b = withdrawBuyer(t, 50000)
	b.ahead = 3
	var calls atomic.Int32
	b.fund = func(_ context.Context, lock *script.Script, sats uint64, count int) (*transaction.Transaction, *transaction.MerklePath, uint32, error) {
		n := calls.Add(1)
		nowhere := chainhash.Hash(bytes.Repeat([]byte{0xa0 + byte(n)}, 32))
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
	trees, _, _, err := b.treesFor(doorKey, 5000)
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
	key = makeSheetKey(doorKey, 5000)
	cur := doorState{b.state, key}.Current()
	if cur == nil {
		t.Fatal("no current sheet")
	}
	if err := b.state.advance(key, cur.Txid, 1, freeAt); err != nil {
		t.Fatal(err)
	}
	// A sheet the pool mints is recorded by Prepare; this funder skips it.
	h := trees.Held()[0]
	if err := b.state.prepare(key, h, bwallet.Output{TxID: "bb"}); err != nil {
		t.Fatal(err)
	}
	leg = &reclaimLeg{}
	b.submit, b.proof = leg.submit, leg.proof
	b.await = func(context.Context, string, *transaction.Transaction) (*transaction.MerklePath, uint32, error) {
		return nil, 401, nil
	}
	return b, key, cur.Txid, h.Txid, leg
}

func fastRetire(t *testing.T, wait time.Duration) {
	t.Helper()
	w, e := retireWait, retireEvery
	retireWait, retireEvery = wait, 5*time.Millisecond
	t.Cleanup(func() { retireWait, retireEvery = w, e })
}

func spends(tx *transaction.Transaction) map[string]int {
	m := map[string]int{}
	for _, in := range tx.Inputs {
		m[in.SourceTXID.String()]++
	}
	return m
}

// A withdrawal closes every sheet, takes back the stamps of all of them,
// the unused ones of the current sheet and of the sheet minted ahead
// included, and pays their coin out with the pool's.
func TestPostageWithdrawRetiresSheets(t *testing.T) {
	fastRetire(t, 10*time.Second)
	b, key, current, held, leg := retireBuyer(t, time.Now().Add(-2*time.Hour))
	leg.mine.Store(true)
	addr, lock := testAddress(t)
	var out bytes.Buffer
	if err := b.withdraw(context.Background(), addr, &out); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	sent := leg.all()
	if len(sent) != 2 {
		t.Fatalf("%d transactions sent, want a reclaim and a payment:\n%s", len(sent), out.String())
	}
	reclaim, pay := sent[0], sent[1]
	if got := spends(reclaim); len(reclaim.Inputs) != 8 || got[current] != 4 || got[held] != 4 {
		t.Fatalf("the reclaim spends %v, want the four stamps of %s and of %s", got, current, held)
	}
	for i := range reclaim.Inputs {
		if err := interpreter.NewEngine().Execute(interpreter.WithTx(reclaim, i, reclaim.Inputs[i].SourceTxOutput()), interpreter.WithForkID(),
			interpreter.WithAfterGenesis(), interpreter.WithAfterChronicle()); err != nil {
			t.Fatalf("reclaim input %d: %v", i, err)
		}
	}
	back := reclaim.Outputs[0].Satoshis
	if back <= 39000 || back >= 40000 {
		t.Fatalf("the reclaim returns %d sat of 40000", back)
	}
	if got := spends(pay); len(pay.Inputs) != 2 || got[reclaim.TxID().String()] != 1 || !pay.Outputs[0].LockingScript.Equals(lock) {
		t.Fatalf("the payment spends %v, want the pool's coin and the reclaim's", got)
	}
	if paid := pay.Outputs[0].Satoshis; paid <= 50000+back-1000 || paid >= 50000+back {
		t.Fatalf("paid %d of %d", paid, 50000+back)
	}
	if b.e.Pool.Count() != 0 {
		t.Fatalf("the pool keeps %d coin(s)", b.e.Pool.Count())
	}
	r := readState(t, b).Doors[key]
	if !slices.Contains(r.Reclaimed, current) || !slices.Contains(r.Reclaimed, held) || len(r.Pending) != 0 || r.Reclaim != nil {
		t.Fatalf("state after: %+v", r)
	}
	if r.Current == nil || r.Current.Next != r.Current.Count {
		t.Fatalf("the current sheet is not closed: %+v", r.Current)
	}
	for _, want := range []string{"closed 2 sheet(s)", "the stamps of 2 sheet(s) are back in the pool"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("said %q, want %q", out.String(), want)
		}
	}
}

// A sheet with a stamp still inside its period is closed and left: an edge
// may hold a topic by that stamp. The run says when to come back; the
// sheet never used comes back at once.
func TestPostageWithdrawLeavesAStampInItsPeriod(t *testing.T) {
	fastRetire(t, 10*time.Second)
	freeAt := time.Now().Add(time.Hour)
	b, key, current, held, leg := retireBuyer(t, freeAt)
	leg.mine.Store(true)
	addr, _ := testAddress(t)
	var out bytes.Buffer
	if err := b.withdraw(context.Background(), addr, &out); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	sent := leg.all()
	if len(sent) != 2 {
		t.Fatalf("%d transactions sent:\n%s", len(sent), out.String())
	}
	if got := spends(sent[0]); len(sent[0].Inputs) != 4 || got[held] != 4 {
		t.Fatalf("the reclaim spends %v, want only the four stamps of %s", got, held)
	}
	for _, tx := range sent {
		if spends(tx)[current] != 0 {
			t.Fatalf("a stamp of the sheet inside its period was spent")
		}
	}
	r := readState(t, b).Doors[key]
	if slices.Contains(r.Reclaimed, current) || r.Current.Next != r.Current.Count || r.FreeAt[current] != freeAt.Unix() {
		t.Fatalf("state after: current %+v, free_at %v, reclaimed %v", r.Current, r.FreeAt, r.Reclaimed)
	}
	after := freeAt.Add(reclaimMargin).UTC().Format(time.RFC3339)
	if !strings.Contains(out.String(), "1 sheet(s) holding 20000 sat in stamps cannot come back yet") || !strings.Contains(out.String(), after) {
		t.Fatalf("said %q, want the sheet left and %s", out.String(), after)
	}
	// A later run, past the period and the margin, takes it.
	b.now = func() time.Time { return freeAt.Add(reclaimMargin + time.Minute) }
	out.Reset()
	if err := b.withdraw(context.Background(), addr, &out); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	if r := readState(t, b).Doors[key]; !slices.Contains(r.Reclaimed, current) {
		t.Fatalf("the later run left the sheet: %+v\n%s", r, out.String())
	}
}

// A reclaim that has not mined when the wait is over is kept, never
// dropped, and the pool is paid out without it. A sheet closed before any
// stamp of it was used is recorded as free, not held as a sheet from
// before reclaims.
func TestPostageWithdrawReclaimNotMined(t *testing.T) {
	fastRetire(t, 50*time.Millisecond)
	b, key, _, held, leg := retireBuyer(t, time.Now().Add(-2*time.Hour))
	addr, _ := testAddress(t)
	var out bytes.Buffer
	if err := b.withdraw(context.Background(), addr, &out); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	sent := leg.all()
	if len(sent) != 2 || len(sent[1].Inputs) != 1 {
		t.Fatalf("%d transactions sent, want the reclaim once and a payment of the pool's one coin:\n%s", len(sent), out.String())
	}
	r := readState(t, b).Doors[key]
	if r.Reclaim == nil || len(r.Reclaim.Sheets) != 2 || r.Reclaim.Raw != sent[0].Hex() {
		t.Fatalf("the reclaim is not kept: %+v", r)
	}
	if at, ok := r.FreeAt[held]; !ok || at != 0 {
		t.Fatalf("the sheet never used has free_at %d (recorded %v), want 0 recorded", at, ok)
	}
	if !strings.Contains(out.String(), "has not mined yet") {
		t.Fatalf("said %q", out.String())
	}
}

// An interrupt while the reclaims are waited for ends the run before any
// coin is taken from the pool: nothing was paid, so nothing is kept out.
func TestPostageWithdrawInterruptedWhileRetiring(t *testing.T) {
	fastRetire(t, 10*time.Second)
	b, key, _, _, leg := retireBuyer(t, time.Now().Add(-2*time.Hour))
	ctx, cancel := context.WithCancel(context.Background())
	b.submit = func(c context.Context, tx *transaction.Transaction) error {
		if c.Err() != nil {
			return c.Err()
		}
		cancel() // the reclaim is sent, then the operator interrupts
		return leg.submit(c, tx)
	}
	addr, _ := testAddress(t)
	var out bytes.Buffer
	err := b.withdraw(ctx, addr, &out)
	if err == nil || !strings.Contains(err.Error(), "the pool is untouched") {
		t.Fatalf("err %v, want the interrupt reported\n%s", err, out.String())
	}
	if n := len(leg.all()); n != 1 {
		t.Fatalf("%d transactions sent, want the reclaim only", n)
	}
	if got := b.e.Pool.Balance(); got != 50000 || b.e.Pool.Count() != 1 {
		t.Fatalf("pool %d sat in %d coin(s), want its 50000 untouched", got, b.e.Pool.Count())
	}
	if r := readState(t, b).Doors[key]; r.Reclaim == nil {
		t.Fatalf("the reclaim sent before the interrupt is not kept: %+v", r)
	}
}
