# overlay-bridge

[![CI](https://github.com/lightwebinc/overlay-bridge/actions/workflows/ci.yml/badge.svg)](https://github.com/lightwebinc/overlay-bridge/actions/workflows/ci.yml)
[![CodeQL](https://github.com/lightwebinc/overlay-bridge/actions/workflows/codeql.yml/badge.svg)](https://github.com/lightwebinc/overlay-bridge/actions/workflows/codeql.yml)
[![Release](https://img.shields.io/github/v/release/lightwebinc/overlay-bridge)](https://github.com/lightwebinc/overlay-bridge/releases)
[![Go Reference](https://pkg.go.dev/badge/github.com/lightwebinc/overlay-bridge.svg)](https://pkg.go.dev/github.com/lightwebinc/overlay-bridge)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

> Part of the [**BSV Layered Multicast**](https://github.com/lightwebinc/bsv-multicast) open-source project. See the main repository for the full architecture, design docs, and BRC specifications.

A landing-tier bridge that runs an **unmodified overlay services engine with a
multicast delivery fabric as its transport.** Objects delivered by the BEEF
object plane enter the engine through the submit interface it already serves,
publication goes out once and the network fans it out to every subscribed
host, and the block-header lane feeds the chain tracker the engine verifies
against. The design is Paper 008, _The overlay bridge_ (link under Papers).

![overlay-bridge sits between a delivery fabric and an unmodified overlay engine: it feeds delivered objects and headers to the engine, and publishes each client submission once.](docs/figures/overlay-bridge.svg)

```text
   delivery (down)
   fabric ══push══▶ overlay-bridge
       object lane ─▶ feed ─▶ POST /submit (x-topics: matched) ─▶ engine
       header lane ─▶ header store ◀── chain tracker reads ──── engine

   publication (up)
   client ─▶ facade (POST /submit) ─┬─▶ engine  (local admittance, real STEAK)
                                    └─▶ up-tunnel ══▶ fabric ══▶ every subscribed host

   engine: propagation switched off in configuration, so it admits and
           indexes but never re-submits to another host
```

It is the application-tier sibling of
[arcade-bridge](https://github.com/lightwebinc/arcade-bridge) and
[teranode-bridge](https://github.com/lightwebinc/teranode-bridge). Where those
bridges front the broadcaster tier and a mining Teranode cluster, this one
fronts an overlay host: a delivery consumer of the application tier, never a
miner, and nothing here carries miner entitlements. The shared landing-tier
machinery it uses (lane termination, and the bounded seen-set under the loop
guard) is imported from teranode-bridge's public packages (`lanes`,
`registry`), never forked.

## Documentation

- [Architecture](docs/architecture.md): the feed, the header store, the facade and the loop guard, and what each holds
- [Configuration](docs/configuration.md): every flag, defaults, the modes, and the startup checks that refuse a half-configured host
- [The header feeder](docs/header-feeder.md): the header lane as a chain tracker, the two read shapes, anchoring and re-anchoring, and where each root came from (lane, history, fallback)
- [SPV verification](docs/spv.md): verify delivered objects in Go (`-verify off|shadow|enforce`), the loopback trust marker that lets the engine skip its script checks, and the ECDSA verifier behind go-sdk's hooks (`-sig-verifier`)
- [The shadow engine](docs/shadow.md): feed a second engine every object the primary is fed (`-shadow-engine`), compare the two answers per topic, and never let the shadow slow the primary; per-topic routes (`-engine-route`) for a cutover one application at a time, and `-shadow-facade` so the publishing host counts parity too
- [Deliver once](docs/deliver-once.md): one delivery slot per landing site, and how a site that runs several bridges fans out locally
- [Also targets](docs/also.md): hand a route's topics to a second local service beside the engine (`also=` on `-engine-route`), from the same subscription, without slowing the primary
- [Metrics reference](docs/references/prometheusMetrics.md): every `overlay_bridge_*` series, its labels and meaning
- [Contracts and open items](docs/contracts.md): what has been proven against the released engines, the header read API, the subscription source a bridge can check `-topics` against, and what is not yet settled
- [BRC-148](https://github.com/bsv-blockchain/BRCs/blob/master/transactions/0148.md) and [BRC-149](https://github.com/bsv-blockchain/BRCs/blob/master/transactions/0149.md): the BEEF object plane and the delivery record the object lane carries
- [BRC-135](https://github.com/bsv-blockchain/BRCs/blob/master/transactions/0135.md): the block-header frame the header lane carries
- [BRC-22](https://github.com/bsv-blockchain/BRCs/blob/master/overlays/0022.md) and [BRC-24](https://github.com/bsv-blockchain/BRCs/blob/master/overlays/0024.md): the engine's submit and lookup interfaces

## Requirements

- Go 1.26.2 or later
- A released overlay services engine reachable as a bare origin
  ([ts-stack](https://github.com/bsv-blockchain/ts-stack) or
  [go-overlay-services](https://github.com/bsv-blockchain/go-overlay-services)),
  with its propagation switched off in configuration (no advertiser, or an
  empty SLAP tracker list) and its chain tracker pointed at the bridge
- A provisioned delivery slot carrying the object lane and the header lane
  (`-mode sink` needs only the slot)
- A header anchor serving `/v1/tip`, `/v1/root/{height}` and
  `/v1/header/{hash}`; another `overlay-bridge` serves all three, so a second
  host can anchor on the first

## Build

```bash
go build ./cmd/overlay-bridge
make verify        # what CI runs: formatting, vet, tests under -race, license freshness
```

## Quick start

```bash
# Sink: terminate the lanes, count, discard. Burn in a delivery slot before
# an engine exists.
./overlay-bridge -mode sink

# Feed with SPV in the bridge, shadowing the engine's own verification.
./overlay-bridge -mode feed -engine http://127.0.0.1:8080 -topics tm_example \
  -header-anchor http://192.0.2.10:9178 -verify shadow
```

Feed and full (facade plus publish) examples, every flag and the default ports
are in [docs/configuration.md](docs/configuration.md).

## Layout

```
.
├── cmd/overlay-bridge/  # entrypoint: flags, modes, wiring, the startup checks
├── feed/                # object lane -> delivery records -> engine submits
├── headers/             # header lane -> proof-of-work-checked chain -> chain-tracker API
├── facade/              # the engine's submit interface, forwarded then published
├── uptunnel/            # one publication per submission to the fabric ingress, with failover
├── guard/               # the bounded loop guard on object identity
├── topics/              # elected topic names and their identifiers
├── pkg/spv/             # SPV verifier and trust marker, reusable by a Go overlay engine
├── pkg/secpverify/      # the secp256k1 ECDSA verifier behind go-sdk's hooks (-sig-verifier)
├── internal/testpiece/  # test and benchmark fixture: a storage piece carrier BEEF
├── tests/tpnil/         # TPNIL qualification tests (build tag tpnil): the overlay delivery contract, the BRC-22 submit boundary
├── docs/                # architecture, configuration, spv, shadow, also, header-feeder, deliver-once, contracts, references/
├── Dockerfile
├── Makefile
└── .github/workflows/{ci,codeql,image-publish,release,scorecard,vuln,workflow-lint}.yml
```

## Observability

Prometheus series are `overlay_bridge_*` on `-metrics-addr` (default `[::]:9179`);
see the [metrics reference](docs/references/prometheusMetrics.md).

## Status

Released (see the [releases](https://github.com/lightwebinc/overlay-bridge/releases))
and in deployment: the bridge lands objects into a released engine, serves
headers from its own BRC-135 lane, and both reference hosts admit
object-for-object. What has been proven against the released engines, and what
remains open, is in [docs/contracts.md](docs/contracts.md).

Releases and notes live on [GitHub Releases](https://github.com/lightwebinc/overlay-bridge/releases); there is no CHANGELOG.

## Papers

- _The overlay bridge: an unmodified engine on the object plane_ (Lightweb Inc., Paper 008): <https://1bsv.net/papers/overlay-bridge.pdf>
- _The overlay object plane: publish BEEF once, and every overlay hears_ (Lightweb Inc., Paper 006): <https://1bsv.net/papers/overlay-object-plane.pdf>
- _Arcade v2 on a multicast delivery fabric_ (Lightweb Inc., Paper 007), for the sibling bridge: <https://1bsv.net/papers/arcade-on-the-fabric.pdf>

## License

Apache-2.0 (see `LICENSE`). Third-party dependencies and the attribution their
licenses require are in `NOTICE`. There is no license check in this software,
no call home, and no metering of any kind inside it.
