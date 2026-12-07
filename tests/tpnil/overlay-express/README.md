# Overlay boundary vectors: overlay-express at runtime

Two harnesses send TPNIL boundary vectors through the HTTP routes of a
released `@bsv/overlay-express` and require every observation the vectors
record for overlay-express.

| Harness | Vectors | Route | Counterpart for go-overlay-services |
| --- | --- | --- | --- |
| `brc22.mjs` | BRC-22 submit boundary | `POST /submit` | [`../brc22`](../brc22) |
| `brc24.mjs` | BRC-24 lookup boundary | `POST /lookup` | [`../brc24`](../brc24) |

[`server.mjs`](server.mjs) starts the package for both.

| Directory | Package | Why |
| --- | --- | --- |
| `2.8.0/` | `@bsv/overlay-express` 2.8.0 | The version of the ts-stack commit the vectors pin |
| `2.9.1/` | `@bsv/overlay-express` 2.9.1 | The current release |

Each directory's `package-lock.json` pins the package and its whole
dependency tree by integrity. The 2.8.0 tree is the one npm resolved on the
day 2.8.0 was published (`npm install --before 2026-10-28T02:00:00Z`), so it
runs with the dependencies of its day (`@bsv/overlay` 2.7.0, `@bsv/sdk`
4.0.1), not today's. Run one:

```sh
cd tests/tpnil/overlay-express/2.9.1
npm ci --ignore-scripts
TPNIL_BRC22_VECTORS=/path/to/brc22/vectors.json node ../brc22.mjs
TPNIL_BRC24_VECTORS=/path/to/brc24/vectors.json node ../brc24.mjs
```

## What is real and what stands in

| Part | In this harness |
| --- | --- |
| The server | The package's own `OverlayExpress` class, started with `start()`, listening on a loopback port |
| The routes | The package's own `POST /submit` and `POST /lookup`, reached over HTTP |
| The engine | A stand-in that records what it is handed (topics, or a lookup question) and answers what the vector states |
| SQL | A stand-in that accepts any call; `start()` runs migrations on it |
| Chain, wallet, MongoDB | Not involved. A submit body is one opaque byte; one lookup vector carries a real transaction, for the octet-stream answer |

The output names the engine methods the server called while it started. A
request that makes the server call any engine method but the one its route
is for (`submit`, `lookup`) fails the run.

Not configured, so not observed: the ban service and its wrappers, the live
lookup, root coordination, proposal and private overlay companions (which
mount routers ahead of the body parsers when configured), ARC or Arcade
ingest, and `x-includes-off-chain-values`. The harness does not clear the
process environment; overlay-express reads resource limits from it.

## What it shows

BRC-22, for each header vector: the HTTP status and the topics the engine was
handed. For the response vector: that the route puts the engine's answer on the wire
as the response body with no wrapper, whether the engine returns it or hands
it to the route's callback. It does not show how a real engine builds that
answer.

BRC-24, for each vector: the HTTP status and content type, the question the
engine was asked (or that it was not asked), and the answer on the wire. Where
a vector states an expected result, the run works out whether the response
meets it and requires the verdict the vector records. The octet-stream answer
is read field by field and compared with the engine's answer; what follows
the outputs is parsed as one BEEF with the server's own SDK and must hold the
fixture transaction; and the whole body must equal the recorded bytes. The Go
harness in [`../brc24`](../brc24) hands those recorded bytes to go-sdk's
client.

A result other than the recorded one fails the run.
It needs Node.js 22 or later and network access for `npm ci`.

Copyright 2026 Lightweb Inc. (https://lightweb.net). Licensed under the Apache
License, Version 2.0.
