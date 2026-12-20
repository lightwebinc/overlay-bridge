package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/script/interpreter"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/template/p2pkh"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/funding"
	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/bcommon/producer"
)

// withdrawBuyer is a postage home whose pool holds proven coins of sats.
func withdrawBuyer(t *testing.T, sats ...uint64) *buyer {
	t.Helper()
	tr := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 300}
	b, err := newBuyer(config{
		postageHome: filepath.Join(t.TempDir(), "home"), postageSettle: "arc:https://arc.invalid",
		postageChain: "woc:test", postageHeaders: "", postageSheet: 4,
	}, tr, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.unlock)
	fund, err := b.sg.FundScript()
	if err != nil {
		t.Fatal(err)
	}
	for i, s := range sats {
		nowhere := chainhash.Hash(bytes.Repeat([]byte{byte(i + 1)}, 32))
		parent := transaction.NewTransaction()
		parent.AddInput(&transaction.TransactionInput{SourceTXID: &nowhere, UnlockingScript: &script.Script{},
			SequenceNumber: transaction.MaxTxInSequenceNum})
		parent.AddOutput(&transaction.TransactionOutput{Satoshis: s, LockingScript: fund})
		goldentest.Proven(parent, 200+uint32(i))
		if _, err := b.e.Pool.Add(bwallet.Output{TxID: parent.TxID().String(), Vout: 0, Satoshis: s,
			LockingScript: fund.String(), Height: 200 + uint32(i), Raw: parent.Hex(), Bump: funding.BumpHex(parent.MerklePath)}); err != nil {
			t.Fatal(err)
		}
	}
	return b
}

func testAddress(t *testing.T) (string, *script.Script) {
	t.Helper()
	k, _ := ec.PrivateKeyFromBytes(bytes.Repeat([]byte{7}, 32))
	a, err := script.NewAddressFromPublicKey(k.PubKey(), true)
	if err != nil {
		t.Fatal(err)
	}
	lock, err := p2pkh.Lock(a)
	if err != nil {
		t.Fatal(err)
	}
	return a.AddressString, lock
}

// Every proven coin is paid to the address in one transaction, less the
// fee, each input unlocked; once it mines the pool is empty.
func TestPostageWithdraw(t *testing.T) {
	b := withdrawBuyer(t, 1000, 2000, 50000)
	var sent []*transaction.Transaction
	b.submit = func(_ context.Context, tx *transaction.Transaction) error { sent = append(sent, tx); return nil }
	b.await = func(context.Context, string, *transaction.Transaction) (*transaction.MerklePath, uint32, error) {
		return nil, 401, nil
	}
	addr, lock := testAddress(t)
	var out bytes.Buffer
	if err := b.withdraw(context.Background(), addr, &out); err != nil {
		t.Fatal(err)
	}
	if len(sent) != 1 {
		t.Fatalf("%d payments sent", len(sent))
	}
	tx := sent[0]
	if len(tx.Inputs) != 3 || len(tx.Outputs) != 1 || !tx.Outputs[0].LockingScript.Equals(lock) {
		t.Fatalf("payment %d inputs, outputs %v", len(tx.Inputs), tx.Outputs)
	}
	for i := range tx.Inputs {
		if err := interpreter.NewEngine().Execute(interpreter.WithTx(tx, i, tx.Inputs[i].SourceTxOutput()), interpreter.WithForkID(),
			interpreter.WithAfterGenesis(), interpreter.WithAfterChronicle()); err != nil {
			t.Fatalf("input %d: %v", i, err)
		}
	}
	if paid, fee := tx.Outputs[0].Satoshis, 53000-tx.Outputs[0].Satoshis; fee == 0 || fee > 1000 {
		t.Fatalf("paid %d, fee %d", paid, fee)
	}
	if b.e.Pool.Count() != 0 {
		t.Fatalf("the pool keeps %d coin(s)", b.e.Pool.Count())
	}
	if !strings.Contains(out.String(), "mined at height 401") {
		t.Fatalf("said %q", out.String())
	}
}

// A payment the leg refuses puts its coins back; one that reached the
// network and has not mined keeps them out.
func TestPostageWithdrawFailures(t *testing.T) {
	addr, _ := testAddress(t)

	b := withdrawBuyer(t, 3000, 4000)
	b.submit = func(context.Context, *transaction.Transaction) error { return errors.New("leg down") }
	if err := b.withdraw(context.Background(), addr, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "refused (its coins are back in the pool)") {
		t.Fatalf("refused: %v", err)
	}
	if b.e.Pool.Count() != 2 || b.e.Pool.Balance() != 7000 {
		t.Fatalf("after a refusal the pool holds %d coin(s), %d sat", b.e.Pool.Count(), b.e.Pool.Balance())
	}

	b2 := withdrawBuyer(t, 3000, 4000)
	b2.submit = func(context.Context, *transaction.Transaction) error { return nil }
	b2.await = func(context.Context, string, *transaction.Transaction) (*transaction.MerklePath, uint32, error) {
		return nil, 0, errors.New("no block yet")
	}
	if err := b2.withdraw(context.Background(), addr, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "may still mine") {
		t.Fatalf("unmined: %v", err)
	}
	if b2.e.Pool.Count() != 0 {
		t.Fatalf("a payment on the network gave %d coin(s) back to the pool", b2.e.Pool.Count())
	}

	// No answer from the leg (the request timed out): the payment may be
	// on the network, so its coins stay out, and the txid and the parents
	// to import again are said.
	b4 := withdrawBuyer(t, 3000, 4000)
	var posted *transaction.Transaction
	b4.submit = func(_ context.Context, tx *transaction.Transaction) error {
		posted = tx
		return fmt.Errorf("publish: arcade: %w", context.DeadlineExceeded)
	}
	err := b4.withdraw(context.Background(), addr, &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), posted.TxID().String()) || !strings.Contains(err.Error(), "-postage-import") ||
		!strings.Contains(err.Error(), posted.Inputs[0].SourceTXID.String()) {
		t.Fatalf("unanswered: %v", err)
	}
	if b4.e.Pool.Count() != 0 {
		t.Fatalf("an unanswered payment gave %d coin(s) back to the pool", b4.e.Pool.Count())
	}

	// Refused by the network while its block was waited for: it never
	// mines, so its coins come back.
	b5 := withdrawBuyer(t, 3000, 4000)
	b5.submit = func(context.Context, *transaction.Transaction) error { return nil }
	b5.await = func(context.Context, string, *transaction.Transaction) (*transaction.MerklePath, uint32, error) {
		return nil, 0, fmt.Errorf("withdrawal: %w", producer.ErrRefused)
	}
	if err := b5.withdraw(context.Background(), addr, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "refused by the network") {
		t.Fatalf("refused while waited for: %v", err)
	}
	if b5.e.Pool.Count() != 2 {
		t.Fatalf("a refused payment left %d coin(s) in the pool, want 2", b5.e.Pool.Count())
	}

	b3 := withdrawBuyer(t)
	if err := b3.withdraw(context.Background(), addr, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "no proven coin") {
		t.Fatalf("empty pool: %v", err)
	}
}

func TestPostageWithdrawFlags(t *testing.T) {
	addr, _ := testAddress(t)
	home := filepath.Join(t.TempDir(), "home")
	if _, _, unlock, _, err := openPostageHome(home, ""); err != nil {
		t.Fatal(err)
	} else {
		unlock()
	}
	ok := config{postageHome: home, postageSettle: "arc:x", postageChain: "woc:test", postageWithdraw: addr}
	if err := checkPostageWithdraw(ok); err != nil {
		t.Fatal(err)
	}
	// A home that does not exist is refused, not made.
	missing := filepath.Join(t.TempDir(), "typo")
	if err := checkPostageWithdraw(config{postageHome: missing, postageSettle: "arc:x", postageChain: "woc:test", postageWithdraw: addr}); err == nil ||
		!strings.Contains(err.Error(), "not a postage home") {
		t.Fatalf("missing home: %v", err)
	}
	if _, err := os.Stat(missing); err == nil {
		t.Fatal("the check made the home")
	}
	for want, c := range map[string]config{
		"needs -postage-home":   {postageSettle: "arc:x", postageChain: "woc:test", postageWithdraw: addr},
		"needs -postage-settle": {postageHome: home, postageChain: "woc:test", postageWithdraw: addr},
		"needs -postage-chain":  {postageHome: home, postageSettle: "arc:x", postageWithdraw: addr},
		"exclusive":             {postageHome: home, postageSettle: "arc:x", postageChain: "woc:test", postageWithdraw: addr, postageImport: "coinbase"},
		"want an address":       {postageHome: home, postageSettle: "arc:x", postageChain: "woc:test", postageWithdraw: "nonsense"},
	} {
		if err := checkPostageWithdraw(c); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v", want, err)
		}
	}
}
