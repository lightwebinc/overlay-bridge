package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"strings"

	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/template/p2pkh"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/mint"
)

// The postage home's coin pool is emptied by a run of its own: the bridge
// opens the home, pays every proven coin in the pool to one address, less
// the miner fee, waits for the block, says what it paid, and exits. Stamps
// already minted are not coin: they come back to the pool by the bridge's
// reclaim once their periods have ended, and a later withdrawal takes them.
//
// A payment that reached the network is never given back to the pool, even
// when its block does not come within the wait: it may still mine, and a
// coin handed out again would be spent twice. Its txid is printed.

// withdrawMax is the most coins one withdrawal spends.
const withdrawMax = 1000

// withdrawing reports whether the run only empties the postage home's pool.
func (c config) withdrawing() bool { return c.postageWithdraw != "" }

// checkPostageWithdraw refuses a withdrawal that cannot work.
func checkPostageWithdraw(c config) error {
	switch {
	case c.postageHome == "":
		return errors.New("-postage-withdraw needs -postage-home: the home whose pool is paid out")
	case c.importing():
		return errors.New("-postage-withdraw and -postage-import are exclusive: one thing a run")
	case strings.TrimSpace(c.postageSettle) == "":
		return errors.New("-postage-withdraw needs -postage-settle: the leg the payment is mined through")
	case strings.TrimSpace(c.postageChain) == "":
		return errors.New("-postage-withdraw needs -postage-chain: the chain view the payment's block is asked of")
	}
	if _, err := script.NewAddressFromString(strings.TrimSpace(c.postageWithdraw)); err != nil {
		return fmt.Errorf("-postage-withdraw %q: want an address: %w", c.postageWithdraw, err)
	}
	return nil
}

// runPostageWithdraw is the run that empties the pool, from the flags.
func runPostageWithdraw(ctx context.Context, c config, out io.Writer, log *slog.Logger) error {
	if err := checkPostageWithdraw(c); err != nil {
		return err
	}
	b, err := newBuyer(c, nil, log)
	if err != nil {
		return err
	}
	defer b.unlock()
	return b.withdraw(ctx, strings.TrimSpace(c.postageWithdraw), out)
}

// withdraw pays every proven coin in the pool to addr.
func (b *buyer) withdraw(ctx context.Context, addr string, out io.Writer) error {
	a, err := script.NewAddressFromString(addr)
	if err != nil {
		return err
	}
	to, err := p2pkh.Lock(a)
	if err != nil {
		return err
	}
	ins, err := b.payer.TakeSmall(ctx, math.MaxUint64, withdrawMax)
	if errors.Is(err, bwallet.ErrNoSpendable) {
		return fmt.Errorf("the pool holds no proven coin to withdraw (%d sat in %d coin(s) in all)", b.e.Pool.Balance(), b.e.Pool.Count())
	}
	if err != nil {
		return err
	}
	tx, paid, err := withdrawTx(ins, to, b.payer.Fees)
	if err != nil {
		b.payer.GiveBack()
		return err
	}
	txid := tx.TxID().String()
	if err := b.submit(ctx, tx); err != nil {
		b.payer.GiveBack()
		return fmt.Errorf("the payment was not taken (its coins are back in the pool): %w", err)
	}
	_, _ = fmt.Fprintf(out, "paid %d coin(s), %d sat to %s, less the fee: txid %s; waiting for its block\n", len(ins), paid, addr, txid)
	_, height, err := b.await(ctx, "withdrawal", tx)
	if err != nil {
		return fmt.Errorf("withdrawal %s: %w (it reached the network and its coins are out of the pool: it may still mine)", txid, err)
	}
	_, _ = fmt.Fprintf(out, "mined at height %d; pool %d output(s), %d sat\n", height, b.e.Pool.Count(), b.e.Pool.Balance())
	return nil
}

// withdrawTx spends ins whole to one output, the fee taken from it. It
// returns the value paid.
func withdrawTx(ins []mint.Input, to *script.Script, fees mint.Fees) (*transaction.Transaction, uint64, error) {
	dust := fees.Dust
	if dust == 0 {
		dust = fees.Floor
	}
	build := func(fee uint64) (*transaction.Transaction, uint64, error) {
		tx := transaction.NewTransaction()
		var in uint64
		for _, i := range ins {
			tx.AddInputFromTx(i.Tx, i.Vout, i.Unlocker)
			in += i.Tx.Outputs[i.Vout].Satoshis
		}
		if in < fee+dust {
			return nil, 0, fmt.Errorf("the pool's %d sat cannot pay a fee of %d", in, fee)
		}
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: in - fee, LockingScript: to})
		return tx, in - fee, tx.Sign()
	}
	fee := fees.Floor
	for range 6 {
		tx, paid, err := build(fee)
		if err != nil {
			return nil, 0, err
		}
		need, err := fees.For(tx.Size())
		if err != nil {
			return nil, 0, err
		}
		if need <= fee {
			return tx, paid, nil
		}
		fee = need
	}
	return nil, 0, errors.New("the fee did not settle")
}
