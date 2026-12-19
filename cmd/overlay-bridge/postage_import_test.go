package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/goldentest"
)

func TestPostageImportFlags(t *testing.T) {
	txid := strings.Repeat("ab", 32)
	cases := map[string]config{
		"need -postage-home":       {postageImport: txid, postageChain: "woc:test", postageHeaders: "woc:test"},
		"exclusive":                {postageHome: "h", postageImport: txid, postageImportBEEF: "f", postageChain: "woc:test", postageHeaders: "woc:test"},
		"want a txid":              {postageHome: "h", postageImport: "abcd", postageChain: "woc:test", postageHeaders: "woc:test"},
		"needs -postage-chain":     {postageHome: "h", postageImport: txid, postageHeaders: "woc:test"},
		"need -postage-headers":    {postageHome: "h", postageImportBEEF: "f"},
		"-header-network regtest":  {postageHome: "h", postageImport: "coinbase", postageSettle: "rpc:http://n", postageChain: "asset:http://n"},
		"needs a node":             {postageHome: "h", postageImport: "coinbase", headerNetwork: "regtest", postageSettle: "arc:http://n", postageChain: "asset:http://n"},
		"needs a node (the chain)": {postageHome: "h", postageImport: "coinbase", headerNetwork: "regtest", postageSettle: "rpc:http://n", postageChain: "woc:test"},
	}
	for want, c := range cases {
		w, _, _ := strings.Cut(want, " (")
		if err := checkPostageImport(c); err == nil || !strings.Contains(err.Error(), w) {
			t.Errorf("%s: error %v", want, err)
		}
	}
	for _, c := range []config{
		{postageHome: "h", postageImport: txid, postageChain: "woc:test", postageHeaders: "woc:test"},
		{postageHome: "h", postageImportBEEF: "f", postageHeaders: "woc:test"},
		{postageHome: "h", postageImport: "coinbase", headerNetwork: "regtest", postageSettle: "rpc:http://n", postageChain: "asset:http://n"},
	} {
		if err := checkPostageImport(c); err != nil {
			t.Errorf("%+v: %v", c, err)
		}
	}
}

// fakeChain serves one mined transaction.
type fakeChain struct{ tx *transaction.Transaction }

func (f fakeChain) TxRaw(context.Context, string) ([]byte, error) { return f.tx.Bytes(), nil }
func (f fakeChain) Proof(context.Context, string) (*transaction.MerklePath, uint32, error) {
	return f.tx.MerklePath, f.tx.MerklePath.BlockHeight, nil
}

// A payment to the fund address is credited to the pool, from its BEEF or
// by its txid, and the run says how much the pool holds after.
func TestPostageImport(t *testing.T) {
	ctx := context.Background()
	home := filepath.Join(t.TempDir(), "home")
	e, _, unlock, _, err := openPostageHome(home, "")
	if err != nil {
		t.Fatal(err)
	}
	fund, err := e.Signer().FundScript()
	unlock()
	if err != nil {
		t.Fatal(err)
	}
	tracker := &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 500}
	pay := func(sats uint64, height uint32) *transaction.Transaction {
		nowhere := chainhash.Hash(bytes.Repeat([]byte{byte(height)}, 32))
		tx := transaction.NewTransaction()
		tx.AddInput(&transaction.TransactionInput{SourceTXID: &nowhere, UnlockingScript: &script.Script{},
			SequenceNumber: transaction.MaxTxInSequenceNum})
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: sats, LockingScript: fund})
		goldentest.Proven(tx, height)
		tracker.Roots[height] = tx.TxID().String()
		return tx
	}

	first := pay(5000, 400)
	beef, err := first.AtomicBEEF(false)
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "payment.beef")
	if err := os.WriteFile(file, []byte(hex.EncodeToString(beef)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	c := config{postageHome: home, postageImportBEEF: file, postageHeaders: "unused"}
	if err := postageImport(ctx, c, tracker, nil, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "imported 1 output(s), 5000 sat, mined at height 400; pool 1 output(s), 5000 sat") {
		t.Fatalf("output: %q", out.String())
	}

	second := pay(3000, 401)
	out.Reset()
	c = config{postageHome: home, postageImport: second.TxID().String(), postageChain: "unused", postageHeaders: "unused"}
	if err := postageImport(ctx, c, tracker, fakeChain{second}, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "pool 2 output(s), 8000 sat") {
		t.Fatalf("output: %q", out.String())
	}

	// A payment to someone else adds nothing.
	other := transaction.NewTransaction()
	other.AddInput(&transaction.TransactionInput{SourceTXID: &chainhash.Hash{7}, UnlockingScript: &script.Script{},
		SequenceNumber: transaction.MaxTxInSequenceNum})
	other.AddOutput(&transaction.TransactionOutput{Satoshis: 10, LockingScript: &script.Script{0x51}})
	goldentest.Proven(other, 402)
	tracker.Roots[402] = other.TxID().String()
	c = config{postageHome: home, postageImport: other.TxID().String(), postageChain: "unused", postageHeaders: "unused"}
	if err := postageImport(ctx, c, tracker, fakeChain{other}, &out); err == nil || !strings.Contains(err.Error(), "pays nothing to the fund address") {
		t.Fatalf("a payment to another script: %v", err)
	}

	// The pool on disk holds both.
	w, err := bwallet.Open(home, postageProfile)
	if err != nil {
		t.Fatal(err)
	}
	if w.Pool.Balance() != 8000 || w.Pool.Count() != 2 {
		t.Fatalf("pool %d output(s), %d sat", w.Pool.Count(), w.Pool.Balance())
	}
}
