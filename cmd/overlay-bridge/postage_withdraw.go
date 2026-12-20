package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/template/p2pkh"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/mint"
	"github.com/lightwebinc/bcommon/producer"
)

// The postage home's coin pool is emptied by a run of its own: the bridge
// opens the home, pays every proven coin in the pool to one address, less
// the miner fee, waits for the block, says what it paid, and exits. The
// home's sheets of stamps are retired first (retireHome), so the coin of
// their stamps is paid out too: all of it at once, but for sheets with a
// stamp still inside its period, which a later withdrawal takes.
//
// A payment that may have reached the network is never given back to the
// pool: it may still mine, and a coin handed out again would be spent
// twice. That is every payment the leg did not answer with an error: one
// it took, and one whose answer never came (the run interrupted, the
// request timed out). Its txid is printed, with the coins' parents, which
// -postage-import credits again should it never mine. A payment the leg
// answered with an error, or the network refused while it was waited for,
// gives its coins back.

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
	if _, err := os.Stat(filepath.Join(c.postageHome, "identity.json")); err != nil {
		return fmt.Errorf("-postage-withdraw: %s is not a postage home (%w)", c.postageHome, err)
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
	b.retireHome(ctx, out)
	// An interrupt while the reclaims were waited for ends the run here:
	// coins taken from the pool after it could not be paid out, and would
	// be kept out as a payment that may have reached the network.
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("interrupted before the payment was built; the pool is untouched: %w", err)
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
		if unanswered(ctx, err) {
			return fmt.Errorf("withdrawal %s: no answer from the leg (%w): it may have reached the network and may still mine, so its coins stay out of the pool; should it never mine, credit them again with -postage-import of each of %s", txid, err, parents(ins))
		}
		b.payer.GiveBack()
		return fmt.Errorf("withdrawal %s was refused (its coins are back in the pool): %w", txid, err)
	}
	_, _ = fmt.Fprintf(out, "paid %d coin(s), %d sat to %s, less the fee: txid %s; waiting for its block\n", len(ins), paid, addr, txid)
	_, height, err := b.await(ctx, "withdrawal", tx)
	if errors.Is(err, producer.ErrRefused) {
		// It never mines: a coin another transaction spent is out of the
		// pool already (Await), the rest come back.
		b.payer.GiveBack()
		return fmt.Errorf("withdrawal %s was refused by the network (its unspent coins are back in the pool): %w", txid, err)
	}
	if err != nil {
		return fmt.Errorf("withdrawal %s: %w (it reached the network and its coins are out of the pool: it may still mine; should it never mine, credit them again with -postage-import of each of %s)", txid, err, parents(ins))
	}
	_, _ = fmt.Fprintf(out, "mined at height %d; pool %d output(s), %d sat\n", height, b.e.Pool.Count(), b.e.Pool.Balance())
	if n := b.e.Pool.Count(); n > 0 {
		_, _ = fmt.Fprintf(out, "%d coin(s) remain in the pool (unproven, or past the %d a payment spends): run the withdrawal again once they can be spent\n", n, withdrawMax)
	}
	return nil
}

// unanswered reports whether a submit failed without an answer from the
// leg: the run was interrupted, or the request timed out.
func unanswered(ctx context.Context, err error) bool {
	if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// parents are the txids of the transactions ins spend from.
func parents(ins []mint.Input) string {
	var ids []string
	for _, i := range ins {
		if id := i.Tx.TxID().String(); !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	return strings.Join(ids, ", ")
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
