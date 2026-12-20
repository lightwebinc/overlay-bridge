package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bcommon/carrier"
	"github.com/lightwebinc/bcommon/funding"
)

// The coin of used stamps comes back to the pool. A stamp is coin the host
// keeps: a carrier that uses one is never mined, so the stamp's output stays
// on the chain under the home's key. Once every stamp of a sheet is used and
// the period of the last has ended, with reclaimMargin to spare, one
// transaction spends the used stamps of the door's sheets to the fund
// address, and once it has mined its output is in the pool. The edge is not
// asked: no carrier on those stamps is current any more.
//
// The reclaim is recorded before it is first sent, and asked about once a
// minute until it has mined, so a stop at any point loses nothing: the next
// start finds the record and goes on. A reclaim that has not mined is sent
// again every reclaimResend, and after reclaimTries every reclaimHold, with
// a warning. It is never given up: a reclaim dropped and then mined late
// would leave its coin out of the pool, and a new one over the same stamps
// could never mine. A sheet whose stamps hold too little to pay for their
// reclaim is recorded as done.

// errTooLittle is a reclaim whose stamps cannot pay its fee.
var errTooLittle = errors.New("too little to pay for the reclaim")

// reclaimAll looks after the coin of used stamps for every door, at most
// once every reclaimEvery.
func (b *buyer) reclaimAll(ctx context.Context) {
	now := b.now()
	if now.Before(b.reclaimAt) {
		return
	}
	b.reclaimAt = now.Add(reclaimEvery)
	for _, key := range b.state.keys() {
		if ctx.Err() != nil {
			return
		}
		b.reclaimKey(ctx, key, now)
	}
}

// reclaimKey moves one door's reclaim along, or starts one.
func (b *buyer) reclaimKey(ctx context.Context, key string, now time.Time) {
	if r := b.state.reclaiming(key); r != nil {
		b.settleReclaim(ctx, key, *r, now)
		return
	}
	if now.Before(b.reclaimHeld[key]) {
		return
	}
	sheets := b.state.reclaimable(key, now.Add(-reclaimMargin))
	if len(sheets) == 0 {
		return
	}
	doorKey, sats, err := parseSheetKey(key)
	if err != nil {
		b.reclaimFailed(key, now, "the postage state", err)
		return
	}
	_, params, _, err := b.treesFor(doorKey, sats)
	if err != nil {
		b.reclaimFailed(key, now, "the door key", err)
		return
	}
	tx, ids, swept, err := b.reclaimTx(ctx, params, sheets)
	if errors.Is(err, errTooLittle) {
		if err := b.state.markReclaimed(key, ids); err != nil {
			b.reclaimFailed(key, now, "the postage state", err)
			return
		}
		b.log.Info("postage: used stamps left on the chain: they hold too little to pay for their reclaim", "sheets", len(ids), "err", err)
		return
	}
	if err != nil {
		b.reclaimFailed(key, now, "the reclaim of used stamps", err)
		return
	}
	r := reclaimRecord{Raw: tx.Hex(), Sheets: ids, Sats: swept}
	if err := b.state.startReclaim(key, r); err != nil {
		b.reclaimFailed(key, now, "the postage state", err)
		return
	}
	b.sendReclaim(ctx, key, tx, r, now)
}

// reclaimTx spends every stamp of sheets, as many sheets as fit in
// reclaimInputs, to the home's fund script, the fee taken from them. It
// returns the sheets it spends and the value that comes back.
func (b *buyer) reclaimTx(ctx context.Context, params carrier.Params, sheets []funding.Tree) (*transaction.Transaction, []string, uint64, error) {
	to, err := b.sg.FundScript()
	if err != nil {
		return nil, nil, 0, err
	}
	var srcs []*transaction.Transaction
	var ids []string
	inputs := 0
	for _, s := range sheets {
		if inputs+int(s.Count) > reclaimInputs && len(srcs) > 0 {
			break
		}
		tx, err := funding.Rebuild(s.RawHex, s.BumpHex, s.BeefHex)
		if err != nil {
			return nil, nil, 0, fmt.Errorf("sheet %s: %w", s.Txid, err)
		}
		if tx.TxID().String() != s.Txid || int(s.Count) > len(tx.Outputs) {
			return nil, nil, 0, fmt.Errorf("sheet %s: the record does not match its transaction", s.Txid)
		}
		srcs = append(srcs, tx)
		ids = append(ids, s.Txid)
		inputs += int(s.Count)
	}
	unlock := params.FundingDerivation().Unlocker(ctx, b.sg, b.sg.Originator)
	dust := b.payer.Fees.Dust
	if dust == 0 {
		dust = b.payer.Fees.Floor
	}
	build := func(fee uint64) (*transaction.Transaction, uint64, error) {
		tx := transaction.NewTransaction()
		var in uint64
		for i, src := range srcs {
			for v := range sheets[i].Count {
				tx.AddInputFromTx(src, v, unlock)
				in += src.Outputs[v].Satoshis
			}
		}
		if in < fee+dust {
			return nil, 0, fmt.Errorf("the stamps hold %d sat, a fee of %d: %w", in, fee, errTooLittle)
		}
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: in - fee, LockingScript: to})
		return tx, in - fee, tx.Sign()
	}
	fee := b.payer.Fees.Floor
	for range 6 {
		tx, back, err := build(fee)
		if err != nil {
			return nil, ids, 0, err
		}
		need, err := b.payer.Fees.For(tx.Size())
		if err != nil {
			return nil, nil, 0, err
		}
		if need <= fee {
			return tx, ids, back, nil
		}
		fee = need
	}
	return nil, nil, 0, errors.New("the fee did not settle")
}

// sendReclaim sends a recorded reclaim to the settlement leg.
func (b *buyer) sendReclaim(ctx context.Context, key string, tx *transaction.Transaction, r reclaimRecord, now time.Time) {
	r.Sent, r.Tries = now.Unix(), r.Tries+1
	if err := b.state.updateReclaim(key, r); err != nil {
		b.reclaimFailed(key, now, "the postage state", err)
		return
	}
	if err := b.submit(ctx, tx); err != nil {
		b.log.Warn("POSTAGE: the reclaim of used stamps was not taken; sent again later",
			"txid", tx.TxID().String(), "sheets", len(r.Sheets), "try", r.Tries, "err", err)
		return
	}
	b.log.Info("postage: used stamps reclaimed; their coin is back in the pool once it mines",
		"txid", tx.TxID().String(), "sheets", len(r.Sheets), "sats", r.Sats)
}

// settleReclaim asks whether a reclaim has mined, takes its coin into the
// pool when it has, and sends it again when it is due.
func (b *buyer) settleReclaim(ctx context.Context, key string, r reclaimRecord, now time.Time) {
	tx, err := transaction.NewTransactionFromHex(r.Raw)
	if err != nil {
		b.reclaimStuck(key, r, now, "a recorded reclaim", err)
		return
	}
	txid := tx.TxID().String()
	mp, height, err := b.proof(ctx, txid)
	if err == nil && mp != nil {
		tx.MerklePath = mp
		b.payer.Change(tx, height, mp)
		if err := b.state.endReclaim(key, true); err != nil {
			b.log.Warn("POSTAGE: cannot record a reclaim", "txid", txid, "err", err)
		}
		b.mu.Lock()
		b.reclaimed += uint64(len(r.Sheets))
		b.mu.Unlock()
		b.log.Info("postage: the coin of used stamps is back in the pool", "txid", txid, "sheets", len(r.Sheets), "sats", r.Sats, "height", height)
		return
	}
	wait := reclaimResend
	if r.Tries >= reclaimTries {
		wait = reclaimHold
	}
	if now.Sub(time.Unix(r.Sent, 0)) < wait {
		return
	}
	if r.Tries >= reclaimTries {
		b.log.Warn("POSTAGE: the reclaim of used stamps has not mined; sent again every hour",
			"txid", txid, "tries", r.Tries, "last_answer", err,
			"consequence", "the coin stays on the chain under this home's key until it mines")
	}
	// Sent again with its sheets as the ancestry the leg asks for.
	for _, in := range tx.Inputs {
		s := b.state.tree(in.SourceTXID.String())
		if s == nil {
			b.reclaimStuck(key, r, now, "a recorded reclaim", fmt.Errorf("sheet %s is not recorded", in.SourceTXID))
			return
		}
		src, err := funding.Rebuild(s.RawHex, s.BumpHex, s.BeefHex)
		if err != nil {
			b.reclaimStuck(key, r, now, "a recorded reclaim", err)
			return
		}
		in.SourceTransaction = src
	}
	b.sendReclaim(ctx, key, tx, r, now)
}

// reclaimStuck logs a recorded reclaim that cannot be sent again, and
// keeps its record, asked about again after reclaimHold.
func (b *buyer) reclaimStuck(key string, r reclaimRecord, now time.Time, what string, err error) {
	r.Sent, r.Tries = now.Add(reclaimHold-reclaimResend).Unix(), max(r.Tries, reclaimTries)
	_ = b.state.updateReclaim(key, r)
	b.log.Warn("POSTAGE: cannot send the reclaim of used stamps again", "what", what, "err", err,
		"consequence", "the reclaim is kept and asked about again in an hour")
}

// reclaimFailed logs a reclaim that cannot go on, and holds the door's
// sheets off for reclaimHold.
func (b *buyer) reclaimFailed(key string, now time.Time, what string, err error) {
	b.reclaimHeld[key] = now.Add(reclaimHold)
	b.log.Warn("POSTAGE: cannot reclaim the coin of used stamps", "what", what, "err", err,
		"consequence", "the coin stays on the chain under this home's key; tried again in an hour")
}

// keys are the doors the state records, in order.
func (s *postageState) keys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := make([]string, 0, len(s.Doors))
	for k := range s.Doors {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// reclaimable are a door's sheets whose stamps are all used, whose last
// period ended before by, and whose coin is not yet taken back.
func (s *postageState) reclaimable(d string, by time.Time) []funding.Tree {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.door(d)
	var out []funding.Tree
	for _, t := range r.Trees {
		if t.Count == 0 || t.Next < t.Count || slices.Contains(r.Reclaimed, t.Txid) || r.FreeAt[t.Txid] > by.Unix() {
			continue
		}
		out = append(out, t)
	}
	return out
}

func (s *postageState) reclaiming(d string) *reclaimRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r := s.door(d).Reclaim; r != nil {
		c := *r
		return &c
	}
	return nil
}

func (s *postageState) startReclaim(d string, rec reclaimRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.door(d)
	r.Reclaim = &rec
	if err := s.save(); err != nil {
		r.Reclaim = nil
		return err
	}
	return nil
}

func (s *postageState) updateReclaim(d string, rec reclaimRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.door(d)
	if r.Reclaim == nil {
		return errors.New("no reclaim recorded")
	}
	*r.Reclaim = rec
	return s.save()
}

// markReclaimed records sheets as done without a reclaim.
func (s *postageState) markReclaimed(d string, ids []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.door(d)
	r.Reclaimed = append(r.Reclaimed, ids...)
	for _, id := range ids {
		delete(r.FreeAt, id)
	}
	return s.save()
}

// endReclaim drops a door's reclaim, its sheets recorded as reclaimed when
// it mined.
func (s *postageState) endReclaim(d string, mined bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.door(d)
	if r.Reclaim == nil {
		return nil
	}
	if mined {
		r.Reclaimed = append(r.Reclaimed, r.Reclaim.Sheets...)
		for _, id := range r.Reclaim.Sheets {
			delete(r.FreeAt, id)
		}
	}
	r.Reclaim = nil
	return s.save()
}
