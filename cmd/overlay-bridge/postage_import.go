package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"

	"github.com/lightwebinc/bcommon/bwallet"
	bheaders "github.com/lightwebinc/bcommon/headers"
	"github.com/lightwebinc/bcommon/nodeapi"
)

// The postage home's coin pool is credited by a run of its own: the bridge
// opens the home, imports one payment to the fund address, says what it
// added, and exits. The operator pays the fund address the bridge logs at
// start from a wallet of their own, then imports that payment by its txid
// or its BEEF. On a regtest chain you run, coinbase mined to the fund
// address does instead.

// importsCoinbase is -postage-import's word for coinbase funding.
const importsCoinbase = "coinbase"

// coinbaseBlocks is how many blocks coinbase funding mines: the first block's
// coinbase matures after 100 more.
const coinbaseBlocks = 101

// importing reports whether the run only credits the postage home's pool.
func (c config) importing() bool { return c.postageImport != "" || c.postageImportBEEF != "" }

// checkPostageImport refuses an import that cannot work.
func checkPostageImport(c config) error {
	txid := strings.TrimSpace(c.postageImport)
	switch {
	case c.postageHome == "":
		return errors.New("-postage-import and -postage-import-beef need -postage-home: the home whose pool is credited")
	case txid != "" && c.postageImportBEEF != "":
		return errors.New("-postage-import and -postage-import-beef are exclusive: one payment a run")
	case txid == importsCoinbase:
		if c.headerNetwork != "regtest" {
			return errors.New("-postage-import coinbase mines coinbase, which only a regtest chain you run has (-header-network regtest); elsewhere import a payment by its txid or BEEF")
		}
		if !strings.HasPrefix(c.postageSettle, "rpc:") || !strings.HasPrefix(c.postageChain, "asset:") {
			return errors.New("-postage-import coinbase needs a node: -postage-settle rpc:URL and -postage-chain asset:URL")
		}
		return nil
	case txid != "":
		if b, err := hex.DecodeString(txid); err != nil || len(b) != 32 {
			return fmt.Errorf("-postage-import %q: want a txid (64 hex characters) or %q", txid, importsCoinbase)
		}
		if strings.TrimSpace(c.postageChain) == "" {
			return errors.New("-postage-import needs -postage-chain: the chain view the payment is fetched from")
		}
	}
	if strings.TrimSpace(c.postageHeaders) == "" {
		return errors.New("-postage-import and -postage-import-beef need -postage-headers: the header source the payment's proof is checked against")
	}
	return nil
}

// importSource is the chain view a payment is fetched from by txid.
type importSource interface {
	nodeapi.TxSource
	nodeapi.ProofSource
}

// runPostageImport is the run that credits the pool, from the flags.
func runPostageImport(ctx context.Context, c config, out io.Writer) error {
	if err := checkPostageImport(c); err != nil {
		return err
	}
	var tracker chaintracker.ChainTracker
	if c.postageHeaders != "" {
		hc, err := bheaders.NewSource(c.postageHeaders)
		if err != nil {
			return fmt.Errorf("-postage-headers %q: %w", c.postageHeaders, err)
		}
		tracker = hc
	}
	var src importSource
	if c.postageImport != "" && c.postageImport != importsCoinbase {
		chain, err := nodeapi.ParseChain(c.postageChain, nodeapi.ChainOptions{Headers: tracker})
		if err != nil {
			return fmt.Errorf("-postage-chain %q: %w", c.postageChain, err)
		}
		src = chain
	}
	return postageImport(ctx, c, tracker, src, out)
}

// postageImport credits the home's pool with one payment, or with coinbase.
func postageImport(ctx context.Context, c config, tracker chaintracker.ChainTracker, src importSource, out io.Writer) error {
	e, _, unlock, created, err := openPostageHome(c.postageHome, c.postageHostID)
	if err != nil {
		return err
	}
	defer unlock()
	e.Originator = postageOriginator
	e.Mainnet = postageMainnet(c)
	sg := e.Signer()
	addr, _ := e.FundAddress(e.Mainnet)
	if created {
		_, _ = fmt.Fprintf(out, "created the postage home %s\nidentity     %s\nfund address %s\n", c.postageHome, sg.IdentityHex(), addr)
	}
	if c.postageImport == importsCoinbase {
		rpc := &nodeapi.RPC{URL: strings.TrimPrefix(c.postageSettle, "rpc:"), ID: postageOriginator}
		asset := &nodeapi.Asset{Base: strings.TrimRight(strings.TrimPrefix(strings.Split(c.postageChain, ",")[0], "asset:"), "/")}
		added, _, err := bwallet.FundFromCoinbase(ctx, sg, e.Pool, rpc, asset, coinbaseBlocks, 0)
		if err != nil {
			return fmt.Errorf("coinbase: %w", err)
		}
		_, _ = fmt.Fprintf(out, "mined coinbase: %d output(s) added; pool %d output(s), %d sat\n", added, e.Pool.Count(), e.Pool.Balance())
		return nil
	}
	fund, err := sg.FundScript()
	if err != nil {
		return err
	}
	var im *bwallet.Import
	if c.postageImport != "" {
		im, err = bwallet.ImportTxid(ctx, strings.TrimSpace(c.postageImport), fund, src, tracker)
	} else {
		var raw []byte
		if raw, err = readBEEF(c.postageImportBEEF); err != nil {
			return err
		}
		im, err = bwallet.ImportBEEF(ctx, raw, fund, tracker, bwallet.ImportOptions{RefuseUnmined: true})
	}
	switch {
	case errors.Is(err, bwallet.ErrPaysNothing):
		return fmt.Errorf("the payment pays nothing to the fund address %s", addr)
	case errors.Is(err, bwallet.ErrUnmined):
		return errors.New("the payment has not mined yet: import it once it has a block")
	case errors.Is(err, bwallet.ErrSpent):
		return errors.New("the payment's outputs to the fund address are spent already")
	case err != nil:
		return fmt.Errorf("import: %w", err)
	}
	added, err := e.Pool.Add(im.Outputs...)
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "imported %d output(s), %d sat, mined at height %d; pool %d output(s), %d sat\n",
		added, im.Sats, im.Height, e.Pool.Count(), e.Pool.Balance())
	return nil
}

// readBEEF reads a payment's BEEF, binary or hex, from a file.
func readBEEF(path string) ([]byte, error) {
	f, err := os.Open(path) //nolint:gosec // the operator's file
	if err != nil {
		return nil, fmt.Errorf("-postage-import-beef: %w", err)
	}
	defer func() { _ = f.Close() }()
	const bound = 4 << 20
	b, err := io.ReadAll(io.LimitReader(f, bound+1))
	if err != nil {
		return nil, fmt.Errorf("-postage-import-beef: %w", err)
	}
	if len(b) > bound {
		return nil, fmt.Errorf("-postage-import-beef: more than %d bytes; a payment is far smaller", bound)
	}
	if t := bytes.TrimSpace(b); len(t) > 0 && len(t)%2 == 0 {
		if raw, err := hex.DecodeString(string(t)); err == nil {
			b = raw
		}
	}
	return b, nil
}
