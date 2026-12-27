# Contracts

What this bridge relies on in the two released engines, each point checked
against a running engine rather than read out of its source; the two HTTP
contracts it has with other services (the header read API it serves and the
subscription source it can read); and the two questions still open.

## The submit request

One form is accepted by both engines, and the bridge sends only that form:

| Element | Value | Why |
| --- | --- | --- |
| Method and path | `POST {base}/submit` | The base is a bare origin. The TypeScript host mounts on the app root and cannot be given a prefix; the Go server mounts under `/api/v1` and answers 404 at the root |
| `Content-Type` | `application/octet-stream` | The TypeScript host's raw body parser is bound to exactly this type; anything else yields an empty body and a 400. The Go engine's size limiter engages only on it |
| `x-topics` | one name, no spaces, sent once | The Go server at 1.3.5 read a JSON array as one topic name and answered 500 (1.3.8 and 1.3.9 parse one; `tests/tpnil/brc22` replays that boundary). It trims a leading space and combines repeated headers; the TypeScript host refuses a repeated header. One plain name in one header is the form neither can misread |
| Body | the object verbatim | |

The bridge refuses a topic containing a space or a comma before it sends
anything. Neither engine strictly needs that, but a name that could be split
or trimmed differently by two engines is a name to refuse.

## The submit response

The Go engine answers `{"STEAK": {...}}`; the TypeScript engine answers the
bare map. Both are decoded, and both are pinned by fixtures captured from the
real engines (`feed/testdata/`). A client that understood only the wrapper
would read every TypeScript admittance as an absent entry and book an error on
a success.

The two engines also disagree on empty collections: Go emits
`coinsToRetain: null` where TypeScript emits `[]`. A decoder that assumes either
is wrong about one of them.

**The facade relays the reply in the engine's wire form**, camelCase and byte
for byte. Go's decoder reads camelCase into the SDK's untagged type happily,
but encoding that type back out produces Go field names, and a client reading
`outputsToAdmit` would find nothing and conclude no output was admitted, with a
200 and no error anywhere. Verified byte-identical against `@bsv/overlay`
v2.3.1.

**A publish the queue cannot take is a 503.** When the publish queue has no room
within `-publish-wait`, the object is not on the plane, so the facade answers
503 with `Retry-After` and the client requeues. The local admittance is real,
but it is not what the client asked for, and answering 200 to a publish that
was refused is the one thing a publish interface must never do. This is safe
because a failed publish is retryable: the loop guard is marked only after a
publish succeeds, and the fabric ingress drops a second identical submission in
flight.

Acceptance into the queue is not publication. A queued record is sent after
the client has its 200; if the ingress cannot be reached, or the record is
lost after its resends, it is counted
`overlay_bridge_publish_total{result="failed"}` and logged, the client is not
told, and the loop guard stays unmarked, so a later submission of the same
object is published. An unreachable plane therefore shows as `failed`, and as
503 only once the queue has filled behind it.

## Proven against the released engines

| Claim | Engine | How |
| --- | --- | --- |
| A delivered record becomes an ordinary submit, and is admitted | `@bsv/overlay` 2.3.1 | a BRC-149 record on the object lane reached the engine as `POST /submit` and admitted output 0 |
| The chain tracker contract: `currentHeight`, `findHeaderForHeight`, `isValidRootForHeight`, and `undefined` for an unknown height | `@bsv/overlay-express` 2.6.1 `ChaintracksProvider` | the real client against this bridge's header API; the root comparison is what proves the display-hex rendering |
| The wrapped answer and the `/api/v1` mount | `go-overlay-services` 1.3.5 | probed directly, fixture captured |
| A stock `overlay-express` host with an advertiser supplied and `slapTrackers: []` does not propagate, and still admits | `overlay-express` | its propagation step throws inside `LookupResolver.query` on every admitting submit, is caught, and the submit succeeds. Do not alert on that log line |
| `configureEngine(false)` removes the need for MongoDB to accept traffic, but not to report ready | `overlay-express` | `/health/ready` answers 503 for ever on a Mongo-less host; point a probe at `/health/live` or run a MongoDB beside it |

Two limits on the above. The stock-host run used an advertiser stub that
advertises nothing, so its propagation half is proven and its advertisement
half is not. And the probe objects collapsed to one identity inside both
engines, so propagation behavior is proven once rather than repeatedly.

## The header read API

A consumer that verifies proofs against this bridge implements a chain
tracker over these routes, without importing this module: an HTTP contract and
a vendored fixture couple more cheaply than a Go dependency, and are the only
option for a consumer not written in Go. The bodies are generated here and
pinned by `TestHeaderAPIFixtures` in `headers/testdata/`; regenerate with
`go test ./headers -run TestHeaderAPIFixtures -regen`.

### Native shape

`GET /v1/tip`

```json
{"hash": "<64 hex>", "height": 101, "known": true}
```

`GET /v1/root/{height}`, held:

```json
{"height": 101, "known": true, "merkleRoot": "<64 hex>"}
```

`GET /v1/root/{height}`, not held, **404**:

```json
{"height": 999999}
```

The 404 is load-bearing. A height this bridge cannot answer for means "not
yet", not "broken". A consumer turns 404 into "this root is not valid" and any
other non-ok status into an error, because collapsing the two makes a broken
header service look like a failed proof.

`GET /v1/header/{hash}`, held:

```json
{"hash": "<64 hex>", "height": 101, "known": true, "merkleRoot": "<64 hex>"}
```

`GET /v1/header/{hash}`, not held, **404**:

```json
{"hash": "<64 hex>"}
```

This is the route an anchor must serve, and the bridge serves it so that one
bridge can anchor another. A bridge calls it on its own anchor when a header
arrives whose parent it never saw, which happens on every restart. An anchor
without it does not fail loudly: headers arrive, every one is counted
`orphaned`, and the tip never moves.

`known` distinguishes a first-hand answer (this host received the header on
its lane) from a relayed one (it holds it only because it re-anchored). A
malformed hash is **400**, which is not the same as "I do not hold it".

### Chaintracks-compatible shape

`GET /chaintracks/v2/height` and `GET /chaintracks/v2/header/height/{height}`,
for a stock host that can only be pointed at a header service by
configuration. The bridge binary serves this prefix and has no flag to change
it; a program embedding the package overrides it with
`headers.API.ChaintracksPrefix`.

```json
{"height": 101}
{"hash": "<64 hex>", "height": 101, "merkleRoot": "<64 hex>"}
```

An unknown height answers a bare 404 with no body. A chaintracks client keys
headers by hash, so a fabricated header is the worst failure available on this
route, and the route never fills one in.

### The rendering that fails silently

`merkleRoot` is the SDK's **display hex**. A byte-reversed or `0x`-prefixed
rendering fails every comparison in every consumer while the service goes on
answering 200.

## The subscription source

An optional read at startup, repeated when the carried topics change
(`-topics-from engine`). With `-subscription-url` and
`-subscription-consumer` set, the bridge asks a subscription source which
topics its consumer is subscribed to and logs any difference from `-topics`
([configuration](configuration.md#lanes-and-topics)). Any service that holds
consumer subscriptions can implement it by answering one request.

### Request

One request before the lanes open, and one more at each change of the
carried topics; a read that fails is not retried.

| Element | Value |
| --- | --- |
| Method and path | `GET {base}/v1/state`. `{base}` is `-subscription-url` with any trailing `/` removed; a path in it is kept, so `https://source.example/api` is read as `https://source.example/api/v1/state` |
| `Accept` | `application/json` |
| `Authorization` | `Bearer {token}` when a token is set: `-subscription-token`, or `OVERLAY_BRIDGE_SUBSCRIPTION_TOKEN` when the flag is empty. No header otherwise |
| Body | none |
| Timeout | 10 s |

The token is a bearer credential, so serve the source over HTTPS when one is
set. The bridge sends it only in that header and never logs it.

### Response

Status 200 and a JSON body, of which at most 32 MiB is read. The bridge reads
only these fields and ignores any others, so a source may serve a wider
document, and may list only the consumer it is asked about:

```json
{
  "consumers": [
    {
      "id": "consumer-a",
      "subscription": {
        "beefTopics": ["tm_example", "tm_other"],
        "allBeefTopics": false
      }
    }
  ]
}
```

| Field | Meaning |
| --- | --- |
| `consumers[].id` | the consumer's id, compared exactly with `-subscription-consumer`; the first match is used |
| `subscription.beefTopics` | the topic NAMES the consumer is subscribed to on the BEEF object plane. Each is compared by its identifier (SHA-256 of the name, as a delivery record carries it), so a name must be spelled exactly as the topic's name |
| `subscription.allBeefTopics` | `true` when the consumer receives every topic on the plane. No finite `-topics` list can match that, so it is always reported as a mismatch |

An entry with no `subscription` reads as subscribed to nothing.

### Outcomes

Each outcome is one log line, and none of them stops the bridge:

| Outcome | Log line |
| --- | --- |
| `-subscription-url` or `-subscription-consumer` is not set | `topic reconciliation is OFF` (info) |
| no answer, a status other than 200, a body that is not this JSON, or no entry for the consumer | `topic reconciliation could not read the subscription source` (warning); the bridge starts with `-topics` as given |
| every subscribed topic is in `-topics` | `topics reconciled with the consumer's election` (info); topics in `-topics` the consumer is not subscribed to are listed there as harmless |
| a subscribed topic is not in `-topics`, or `allBeefTopics` is `true` | `TOPIC MISMATCH: this bridge is discarding objects the plane is delivering` (warning); its `detail` names the missing topics by identifier, or the all-topics posture |

## Outcome vocabulary

`admitted`, `empty`, `error`. `empty` is the engine's duplicate answer and the
expected steady state: the delivery pool replays its last object on every
reconnect, so duplicates are routine. Neither engine exposes a metrics
registry, so this is the only duplicate signal available.

The feed's counters count what came off the plane, never what the host holds.
An engine can acquire objects through its own catch-up that never traverse
this feed; the oracle for what a host holds is its own lookup service.

## Bound before parse

`headers.GuardBUMPs` walks an object's BUMP section allocating nothing and
rejects any declared length the remaining bytes could not encode. A reader that
sizes a merkle path straight from the wire can be made to demand an arbitrary
allocation by a very small object, and that failure ends the process rather
than returning an error. This lane is reachable by anyone who can put an object
on the plane. The rule is general: bound first, then parse, and keep a recover
as the third layer rather than the first.

## Open

- **A multi-topic submission is forwarded to the engine once per topic** with
  the same object, so an N-topic submit costs N verifications and a failure on
  the last topic becomes a 502 after the earlier ones were admitted and
  published. Both engines accept a multi-topic submit, so one call with the
  reply split per topic would be cheaper; the two engines' multi-topic reply
  shapes have been read but not run.
- **A run with real, distinct BEEF objects** through a stock host is still
  owed; see the limits above.
