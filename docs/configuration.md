# Configuration

Every setting is a flag, so a unit file or a Helm `args` list is the whole
configuration. The one exception is the subscription source token, which may
come from `OVERLAY_BRIDGE_SUBSCRIPTION_TOKEN` so that it need not sit on a
command line. `-version` prints the version and exits.

## Modes

| `-mode` | What runs | Use |
| --- | --- | --- |
| `sink` | lanes only: terminate, count, discard | burn-in a slot before an engine exists |
| `feed` | lanes plus engine submits | delivery only, no publishing |
| `all` | everything, including the facade and the up-tunnel | normal; the default |

`sink` needs no engine, anchor or topics. The other modes need all three, and
the bridge refuses to start without them rather than discovering at the first
delivered object that it has nowhere to put it. A sink given `-topics` counts
a delivery on one of them `sunk`; without `-topics` every delivery is counted
`unknown_topic` and logged, and the lane's own object and byte counters count
it either way.

## Lanes and topics

| Flag | Default | Notes |
| --- | --- | --- |
| `-beef-lane` | `[::]:9171` | the edge dials this, so the bridge listens |
| `-header-lane` | `[::]:9172` | as above |
| `-topics` | none | the elected topic names; the bridge holds the only name map. With `-topics-from engine`, only the names that stand in for an engine's list until it answers |
| `-topics-from` | empty | `engine`: carry the topics the engines carry, see below. Empty: the `-topics` list |
| `-topics-every` | `5s` | with `-topics-from engine`, how often each engine is asked (1 s at least) |
| `-topics-wait` | `30s` | with `-topics-from engine`, how long the bridge waits at start for its engines to answer before it opens its lanes |
| `-max-object` | codec default (64 MiB) | keep at or below the engine's own body limit |
| `-subscription-url`, `-subscription-consumer` | none | the base URL of a [subscription source](contracts.md#the-subscription-source) and the consumer's id there. When both are set, `-topics` is checked against that consumer's subscription at startup, and again at every change of topics, and a mismatch is logged as `TOPIC MISMATCH`. A source that cannot be read is a warning, not a refusal |
| `-subscription-token` | none | bearer token for that read; prefer the environment variable above |

A delivered record for a topic not in `-topics` is counted `unknown_topic`
with the identifier in the log line. That counter is the only signal that a
subscription and this configuration have drifted apart, so alert on it.

### Topics from the engine

With `-topics-from engine` the bridge carries what its engines carry, and a
topic added to or dropped from an engine needs no restart of the bridge and
no second list to keep in step. Every `-topics-every` it asks each engine it
submits to, `-engine` and the primary of every `-engine-route`, for its topic
managers: `GET /listTopicManagers`, the route overlay-express and the Go
engine both serve. A topic is carried when the engine its route sends it to
lists it; a topic one engine lists but routes elsewhere is not taken from
that engine.

A change is applied in order: the feed names deliveries of a new topic and
the facade takes its submissions before the edge is asked for it (topic
interest, below), and the edge is told of a topic gone, so it stops
delivering it. Nothing else restarts: the lanes and the edge's other topics
are not touched.

| Case | What the bridge does |
| --- | --- |
| an engine has not answered yet | at start, waits up to `-topics-wait`, then opens its lanes with the `-topics` names routed to that engine and logs `TOPICS NOT YET FROM THE ENGINE`; the engine's list replaces them when it answers |
| an engine stops answering | keeps the list it last gave, logs `TOPICS NOT FOLLOWED` once and exports `overlay_bridge_topics_engine_up` 0. A topic is dropped only when an engine that answers no longer lists it, never because an engine is down |
| a primary answers 404, 405 or 501 | it does not list its topics (a storage provider): its topics are the `-topics` names routed to it and every topic a listing engine lists that is routed to it, so a host whose engine carries a storage topic routed to its provider names it once. With neither, `TOPICS NOT FOLLOWED` says nothing is delivered for it |
| an answer that is not a JSON object of topic names to metadata objects, or names none | a failure, as above; never an empty list. A 404 from an engine that has listed before is a failure too, never a provider |

The bridge keeps nothing on disk for this: what each engine listed is asked
again every `-topics-every`, with the ETag the engine gave, so an unchanged
list costs a `304`. `overlay_bridge_topics` is the number of topics carried
now and `overlay_bridge_topics_changes_total` counts the changes.

## Topic interest

Optional. With `-interest-upstream` the bridge tells its delivery edge which
topics `-topics` needs, and logs the edge's answer for each topic by name.
The protocol is
[BRC-223](https://github.com/bsv-blockchain/BRCs/blob/master/transactions/0223.md).
A bridge that does not sign speaks wire version 0; one that signs
(`-interest-key-file` or `-postage-home`) speaks version 1. Neither version
is frozen.

| Flag | Default | Meaning |
|---|---|---|
| `-interest-upstream` | none | where to announce: the delivery edges the consumer's tunnel reaches, or a relay, as a comma list of `[host]:port`. Every one is told every topic. Empty turns the announcer off |
| `-interest-bind` | `[::]:0` | the local address to announce from. The edge identifies the consumer by it, so on a host with several addresses name the consumer's own tunnel address. A named upstream resolves in this address's family, and one of the other family is refused at startup |
| `-interest-label` | `overlay-bridge` | distinguishes this bridge from any other announcer on the same host. Two bridges on one host need different labels |
| `-interest-lifetime` | `0` | the lifetime to ask for, in whole seconds. `0` asks for the edge's default |
| `-interest-withdraw-on-exit` | `false` | withdraw on exit, so the edge stops delivering announced topics at once. Leave it off for a bridge that restarts: what it announced stays for its lifetime |
| `-interest-deliver-to` | none | an `address:port` named with every topic as where its delivery records should arrive: this bridge's `-beef-lane`, as the hop above reaches it. For a bridge behind a distributing relay (below). Needs `-interest-upstream`; a port `-beef-lane` does not listen on is reported at startup |
| `-interest-key-file` | none | a file holding this bridge's interest key, owner-readable only (`chmod 600`): the private key as 64 hex characters. With it the bridge signs every interest message, for a tunnel that takes signed interest only. The bridge logs the public key at start; the customer registers that key for the tunnel in the portal. Empty sends unsigned interest, which a tunnel with no keys registered takes |

What the edge answers, and what the bridge does with it:

| Answer | Meaning | In the log |
|---|---|---|
| served | the topic is in the consumer's election, or the account's interest quota covers it | `topic served by the edge` |
| outside the bound | not in the election, and the account has no interest quota | `TOPIC NOT DELIVERED`, with the fix |
| over the cap | the interest quota is used up | `TOPIC NOT DELIVERED`; asked again at every refresh |
| not served | the consumer's tunnel does not deliver the topic's group; a relay that knows no path it announces to delivers it says `unserved` | `TOPIC NOT DELIVERED` |
| address not honored | the topic is held, but the hop above ignores `-interest-deliver-to` and delivers as provisioned. An edge answers so, and so does a relay that does not distribute | `topic served by the edge`, and once `TOPIC INTEREST: the hop above does not honor -interest-deliver-to` |
| bad address | a distributing relay refused the address `-interest-deliver-to` names: it is neither the address the bridge announces from nor inside the prefix the relay allows it to announce from. The topic is not held | `TOPIC NOT DELIVERED`, with the fix |
| signature refused | the tunnel takes signed interest only, and this bridge sent none or signed with a key not registered for it. Nothing is held | `TOPIC INTEREST: the edge refused this bridge's signature`, with the fix |
| proof required | the topic is past the interest quota and the edge sells it for postage | with `-postage-home`, a line at Info and a stamp is bought; without, `TOPIC NOT DELIVERED`, with the fix |
| proof ending | held; the stamp's period ends soon | `topic served by the edge`; with `-postage-home` the next stamp is bought |
| proof unknown | the edge cannot judge the stamp yet, as before it holds the sheet | a line at Info; asked again |
| proof refused | the edge refused the stamp | `TOPIC NOT DELIVERED`; no stamp is bought for the topic again until the answer changes |

### Buying topics past the quota

Optional. With `-postage-home` the bridge buys each topic past the
account's interest quota at the edge's door with Internet Postage: one
stamp a topic for the door's period. The edge must sell to the tunnel
(signed interest, an edge with a door); its terms name the door, the
stamp's least value and the period.

| Flag | Default | Meaning |
|---|---|---|
| `-postage-home` | none | the bridge's postage wallet directory, created on first use (mode 0700) and locked while the bridge runs. Its identity key signs the interest, so it replaces `-interest-key-file`; register it for the tunnel as you would an interest key. The bridge logs it at start with the fund address the coin pool is paid at. Needs exactly one `-interest-upstream`. Empty turns postage off |
| `-postage-settle` | none | where a new sheet of stamps is mined: `rpc:URL`, `arcade:URL` or `arc:URL`. Required with `-postage-home` |
| `-postage-chain` | none | the chain view a sheet's fate is asked of, for example `asset:http://node:8090` or `woc:main`. Required with `-postage-home` |
| `-postage-headers` | the bridge's own header chain | the header source proofs are checked against |
| `-postage-sheet` | `32` | stamps a sheet holds, from 1 to 1023 |
| `-postage-ahead` | `-1` | once this many stamps or fewer are left, sheets are minted ahead until more than this many are ready, so the next has mined before the last stamp is taken. `-1` is half a sheet (1 for a sheet of 1, which keeps two ahead); `0` mints a sheet only when one runs out, and topics held on stamps then wait for its block |
| `-postage-host-id` | the system's | this host's name for the home's lease: one that stays the same across restarts, for a container |

A sheet is a funding transaction paid from the home's coin pool, its
stamps made out to the door. The bridge waits for it to mine, hands it to
the edge once, and buys each topic with a carrier on the next unused
stamp. A topic held on a stamp is renewed when the edge says its period
ends soon, once nine tenths of the period have passed, and at once after
the edge restarts, which loses what it held. A topic the edge refuses for
any other reason is not renewed. At most one stamp a minute is spent on a
topic.

The next sheet is minted ahead, from `-postage-ahead` stamps left, and
the bridge moves to it with no wait when the current sheet runs out. While
it waits for its block, purchases go on from the current sheet.

A stamp is coin the home keeps: the carrier that uses it is never mined.
Once every stamp of a sheet is used and the period of the last has ended,
with 30 minutes to spare, one transaction takes the coin of the door's used
stamps back to the fund address, less its fee, and once it has mined the
coin is in the pool again. The home records the reclaim before it is sent:
one not mined is sent again every 10 minutes, and after six tries every
hour, with `POSTAGE: the reclaim of used stamps has not mined`; it is never
dropped. Stamps that hold too little to pay for their reclaim are left on
the chain.

A sheet the edge refuses is retired, and the next topic is bought from a
new sheet; its unused stamps are reclaimed like used ones. A sheet the edge cannot
take yet, and one it no longer holds (it answers that it cannot judge a
stamp on it), is handed over again after a wait of 30 seconds, doubling to
10 minutes, and the carriers on it are sent again: no stamp is bought
while the edge cannot judge one. The home records every sheet before it is
sent to be mined, so a bridge stopped while a sheet waits for its block
settles it at the next start rather than paying for another.

Each sheet's stamps are worth the door's floor when it was minted. When
the floor the edge offers rises, the next topic is bought from a new sheet
at the new floor; should it come back down, the earlier sheet is used
again. The bridge reads the edge's terms when it starts a session with the
edge (at start, and after the edge restarts).

A timed renewal costs one stamp a period even for a topic that, since it
was bought, fits the quota: the edge does not tell the bridge which of its
topics the quota now covers.

A home is used from one host at a time. The bridge locks it while it runs,
and the home's `lease` file names the host that uses it (by
`-postage-host-id` when it is set). `identity.json` must be readable by
its owner only. Moving a home to
another host means moving it, `lease` file and all, and removing that file
once nothing on the old host uses the home.

To credit the pool, pay the fund address the bridge logs at start from a
wallet of your own, then run the bridge once with the home and one of:

| Flag | Meaning |
|---|---|
| `-postage-import TXID` | import the mined payment with this txid, fetched from `-postage-chain` and checked against `-postage-headers` (both required) |
| `-postage-import-beef FILE` | import the payment in this BEEF file (binary or hex), checked against `-postage-headers` (required). The payment must have mined |
| `-postage-import coinbase` | mine 101 blocks to the fund address. Only on a regtest chain you run: needs `-header-network regtest`, `-postage-settle rpc:URL` and `-postage-chain asset:URL` |
| `-postage-withdraw ADDRESS` | pay every proven coin in the pool to this address in one transaction, less the miner fee, through `-postage-settle`, and wait for its block (`-postage-chain`, `-postage-headers`). Run it with the bridge stopped: the home is locked while the bridge runs. It retires the home's sheets of stamps first: every sheet is closed (a bridge started on the home afterwards mints a new one), and the stamps' coin is taken back into the pool and paid out with it, the unused stamps of the sheet in use and of a sheet minted ahead included. A sheet with a used stamp still inside its period, plus 30 minutes, is left, since an edge may hold a topic by that stamp: the run names the time after which a second withdrawal takes it. The reclaims are waited for up to 10 minutes; one not mined by then is kept and its coin is taken into the pool by the next run on the home. The home must exist. A payment the leg answers with an error, or the network refuses, gives the coins back to the pool. One that may be on the network (the leg took it, or its answer never came) keeps them out, since it may still mine: the error names its txid and the parent txids to credit again with `-postage-import` should it never mine. A pool of more than 1000 coins takes more than one run |

The run prints what it added and the pool's balance, and exits without
starting the bridge:

```sh
overlay-bridge -postage-home /var/lib/overlay-bridge/postage \
  -postage-chain woc:main -postage-headers woc:main \
  -postage-import 0000000000000000000000000000000000000000000000000000000000000000
```

### Host evidence from the engine

With `-topics-from engine` and a signing bridge (`-interest-key-file` or
`-postage-home`), the bridge also asks each engine for its host evidence,
`GET /hostEvidence`, at the same pace. An engine that holds a host sheet
answers with its sheets and a carrier for each topic it wants. The bridge
hands each sheet up once and adds the carrier to that topic's record, so
the edge can see which host asked and that it put something on chain. The
bridge checks nothing and sets nothing new: an engine that answers 404
offers none and is asked again after five minutes, and a topic with no
carrier goes up as before.

### Behind a distributing relay

A host deep inside a consumer's network has no lane of its own at the edge.
The consumer's lane can end at a relay that distributes: it writes each
topic's records on to the hosts that asked for it, at the address each
names. The bridge asks for its records with
`-interest-deliver-to` set to its own lane, and announces to that relay:

```sh
overlay-bridge -topics tm_example \
  -beef-lane '[::]:9171' \
  -interest-upstream '[2001:db8:c:1::1]:8729' \
  -interest-bind '[2001:db8:c:1::10]:0' \
  -interest-deliver-to '[2001:db8:c:1::10]:9171'
```

The relay honors the address only if it is the address the bridge
announces from or lies inside the `-allow` prefix the bridge announces
from, so name an address of this host. Delivery from the relay is at most
once, as on the lane: a bridge that falls behind or restarts loses what the
relay shed meanwhile.

The announcer is not on the data path. When it is in trouble the bridge
keeps delivering, and says so:

| Trouble | In the log |
|---|---|
| its socket cannot be opened, for example because `-interest-bind` is not yet an address of the host, or the socket fails | `TOPIC INTEREST STOPPED`, then tried again |
| sends fail | `TOPIC INTEREST: cannot send to the edge`, at most once a minute with the number that failed |
| no edge answers | `TOPIC INTEREST: no edge answers`, noticed at the next exchange and at the latest at the next refresh; `topic interest: the edge answers` when one does again. Meanwhile each topic keeps the last answer it had |
| one edge is silent while another answers | one line at Info, not a warning. A standby edge stays silent until delivery moves to it, and the edge that delivered goes silent once delivery has moved away, so this is expected whenever `-interest-upstream` names both edges |

This is the same fact the startup reconciliation reports, from the edge
itself and for as long as the bridge runs: a topic the election stops
covering is named in the log when it happens, not at the next restart. The
two checks are independent and either can be used alone.

Metrics: `overlay_bridge_interest_topics{status}`,
`overlay_bridge_interest_upstream{upstream,state}` and
`overlay_bridge_interest_events_total{upstream,event}`. A non-zero
`overlay_bridge_interest_topics` for any status but `ok` and `pending` is a
topic whose objects are not arriving. An address not honored counts as
`ok`, and `bad_address` is exported only by a bridge that names an address.
A rising `signature_refused` event is a key the edge does not take, and
`sign_error` a key file that cannot sign: either way nothing is announced.
With `-postage-home`, `overlay_bridge_interest_postage_total{event}` counts
the stamps spent (`stamp`, a purchase or a renewal), the sheets handed to
the edge (`sheet`), and the sheets whose coin is back in the pool
(`reclaimed`); a topic held on a stamp counts as `ok`.

## Engine

| Flag | Default | Notes |
| --- | --- | --- |
| `-engine` | none | a bare origin, no `/api/v1` prefix; the bridge refuses a prefixed value |
| `-engine-timeout` | `30s` | per-submit ceiling |
| `-engine-workers` | `4` | concurrent engine submits. The lane never waits on the engine, so an engine stall cannot hold the delivery socket past the edge's write deadline |
| `-engine-queue` | `256` | deliveries queued behind the workers. A full queue sheds: the delivery is counted, logged and refused, and the host misses that object until its own catch-up finds it |
| `-engine-queue-bytes` | `0` | also bound the queue by the bytes of the objects in it (0: by `-engine-queue` alone). Memory is what a queue costs, so a deep `-engine-queue` with a byte bound rides out a burst of small objects and stays bounded for large ones |
| `-stop-drain` | `30s` | at stop (SIGTERM), how long the workers keep submitting the objects already queued before the bridge exits. The lane delivered them, so nothing upstream sends them again; a restart without the drain dropped every one of them. The service's stop timeout must exceed it |
| `-engine-retries` | `4` | retries for a failed submit before the object is dropped; `-1` disables, `0` takes the default |

Every engine client (the primary, routes, shadows, the facade) shares one
connection pool that keeps up to 256 idle connections per engine, so the
workers reuse their connections however many there are (Go's default of 2
closed every connection above the second after each answer).

Non-zero `shed` means the engine cannot keep up. An engine that answers 4xx
refused the object on its merits; that is counted as `engine_refused` and is
not retried.

## Shadow engine

| Flag | Default | Notes |
| --- | --- | --- |
| `-shadow-engine` | (none) | a second submit base, a bare origin like `-engine` and not the same one, handed every object the primary is handed and compared per topic. See [the shadow engine](shadow.md) |
| `-shadow-workers` | `2` | concurrent shadow submits |
| `-shadow-queue` | `1024` | objects queued for the shadow. A full queue drops the offer (`shadow_dropped`); it never blocks the primary |
| `-shadow-facade` | off | also offer the facade's accepted submissions to the topic's shadow, with the local engine's answer to compare against, so a host that publishes through its own facade counts parity on what it publishes. A submission the engine failed is not offered |

The shadow uses `-engine-timeout` for its submits and makes no retries.

## Engine routes

| Flag | Default | Notes |
| --- | --- | --- |
| `-engine-route` | (none) | `GLOB=PRIMARY[,shadow=SHADOW][,also=TARGET]...`: the topics the glob names submit to `PRIMARY`, with `SHADOW` as their shadow, instead of `-engine` and `-shadow-engine`, and each object is also handed to every `TARGET`. Repeatable; the first matching route wins. All are bare origins like `-engine`; the shadow may not be the primary, and an also target may be neither. See [routes](shadow.md#routes) and [also targets](also.md) |
| `-also-workers` | `2` | concurrent submits to each also target |
| `-also-queue` | `1024` | objects queued for each also target. A full queue sheds the object (`shed`); it never blocks the primary |
| `-also-queue-bytes` | `268435456` | bytes queued for, or in the hands of, each also target's workers. Past it the next object is shed |

A route moves one application's topics to another engine while every other
topic stays where it is: the shape of a per-application cutover, with the
engine being replaced shadowing its replacement on those topics. A route
with no `shadow=` has no shadow for its topics (the default shadow is not
offered them). Each route's shadow has its own queue and workers, sized by
`-shadow-workers` and `-shadow-queue`, and its own `route` label on the
shadow metrics. The feed and the facade route alike.

## SPV verification

| Flag | Default | Notes |
| --- | --- | --- |
| `-verify` | `off` | `off`, `shadow` (verify and compare, submit as before) or `enforce` (do not submit a refused object; mark a passing one). See [SPV verification](spv.md) |
| `-verify-network` | `main` | activation heights scripts are judged under: `main`, `test`, or `all` (every rule from block 0, for a regtest-style chain) |
| `-verify-finality` | `ignore` | finality policy for unmined transactions: `ignore` (the overlay plane; committed-record carriers are non-final by design) or `require` (bitcoin-sv's rule). See [SPV verification](spv.md) |
| `-verify-marker-key` | (none) | file holding the trust-marker key, mode 0600, at least 32 bytes; **required** for `enforce`, and startup fails without it |
| `-verify-timeout` | `5s` | ceiling on one verification; past it the object goes to the engine unmarked |
| `-sig-verifier` | `decred` | the secp256k1 ECDSA verifier behind go-sdk's hooks: `decred` (`pkg/secpverify`, decred's secp256k1, the same verdicts, about a quarter less per signature) or `sdk` (go-sdk's built-in path). See [SPV verification](spv.md), "The ECDSA verifier" |

## Headers

| Flag | Default | Notes |
| --- | --- | --- |
| `-header-anchor` | none | the header service for the initial anchor, for roots below it, and to re-anchor across a gap |
| `-header-anchor-timeout` | `5s` | this call sits on the lane's hot path |
| `-header-min-bits` | `0x207fffff` | the compact-target floor. A header declaring an easier target is rejected before its hash is compared |
| `-header-window` | `0` (unbounded) | retained height window |
| `-header-warm` | `2016` | heights ending at the anchor whose roots are loaded from the anchor at startup, before the lanes open; `0` = off |
| `-header-warm-workers` | `8` | concurrent anchor reads during the warm-up |
| `-header-warm-timeout` | `1m` | ceiling on the warm-up; the bridge then starts with what it loaded. With `-header-source`: how long the lanes wait for the chain to catch up with its sources; past it the bridge starts and answers nothing from the chain until it has |
| `-header-source` | none | keep the **whole chain**, every header checked by this process: a comma list of `kind=URL`, kinds `chaintracks` (a chaintracks v2 base: a `bheaderd`, another bridge run this way, a broadcaster; it is followed, and at least one is required) and `bulk` (a folder of header files, read once). Needs `-header-network`. See [The whole chain](#the-whole-chain) |
| `-header-dir` | none | with `-header-source`: the directory the chain is kept in, so it survives a restart. Empty keeps it in memory |
| `-header-network` | none | required with `-header-source`: `main`, `test`, `regtest`, or the path of a private chain's profile. The network is never guessed from another flag. With `-postage-home` and no `-header-source` it names the chain of the postage home's fund address and of `-postage-import coinbase` |

`-header-min-bits` is the security-relevant one. A header carries the target it
claims to meet, so checking it only against itself is a check the sender writes
the answer to. The default is the trivial floor, right for a lab and wrong for
anything else; `0x1d00ffff` on mainnet.

`-header-anchor` is the one component that reaches outside the bridge, and it
has no default because a default would send a host's verification questions to
a third party. **The anchor must serve all three native routes**: `/v1/tip`,
`/v1/root/{height}` and `/v1/header/{hash}`. Without the third, a header whose
parent this host never saw is counted `orphaned` and dropped, which is the
state of every host that has just restarted; the lane looks healthy while
`overlay_bridge_header_tip_height` never moves. Another `overlay-bridge` serves
all three.

**Warm-up.** The lane is a live tail, so every height at or below the anchor
is answered by the anchor. Without warm-up the first verification naming such
a height paid that round trip on the verify path (live: verify p99 21 ms
against a p50 of 0.66 ms). `-header-warm` loads the most recent heights first,
in parallel, before the lanes and the read API open; readiness follows the
lanes, so `/readyz` turns ready only after it. It never fails startup: a height
not loaded in time, or not answered, is fetched on first use. Warmed roots are
the anchor's answers for heights the lane could not have carried, and are
booked as `history` when read. 2016 heights is two weeks of mainnet blocks; a
proof older than the warmed range costs one round trip on first use, then is
cached.

Re-anchoring resolves one parent per gap, not one per header. A root that came
from the anchor is reported `known: false` and booked as `history` at or below
the startup anchor, `fallback` above it, so it does not flatter
`overlay_bridge_tracker_roots_total{source="lane"}`, the metric that says
whether the lane rather than a third party is feeding verification. Only
`fallback` means the lane missed a height it should have carried; see
[provenance](header-feeder.md#provenance-is-counted).

### The whole chain

Without `-header-source` the bridge keeps a tail: it starts at the anchor's
tip, takes what the lane delivers from there, and asks the anchor for every
root below. That is everything above this heading. With `-header-source` it
keeps the whole chain instead, on the tracker of
[bheader](https://github.com/lightwebinc/bheader):

| | A tail (`-header-anchor`) | The whole chain (`-header-source`) |
| --- | --- | --- |
| What is checked | a header's work against `-header-min-bits` and its own target | every rule the network holds a header to: the work, the difficulty rule, the checkpoints, the time |
| A root the lane did not carry | the anchor's answer, taken as given | from a header this process fetched and checked itself |
| The lane | the chain | one source among those given; like them it only proposes |
| A gap in the lane | re-anchored: the anchor names the missing parent | filled by a source, header by header, each checked |
| Competing headers | the greater height wins | the most cumulative work wins |
| A restart | starts again at the anchor's tip, in memory | with `-header-dir`, the chain is read from disk and checked again; the sources bring what was missed |
| The read API | `/v1/tip`, `/v1/root/{height}`, `/v1/header/{hash}`, two chaintracks routes | the same, and the rest of chaintracks v2 with its event streams and the routes a BRC-100 wallet's chain tracker calls |
| "Cannot say" | not told apart from "not found" | `503` while the chain has not passed its last checkpoint, has not caught up with its sources (but for a height it holds), or lost its storage; `404` for a header the chain does not hold |
| `overlay_bridge_tracker_roots_total` | `lane`, `history`, `fallback`, `miss` | `chain`, `miss` |

The network is always said, with `-header-network`: `main`, `test`,
`regtest`, or the path of a private chain's
[profile file](https://github.com/lightwebinc/bheader/blob/main/docs/operations.md#a-private-chain).
The bridge does not start on `-header-source` without it, and never works
the network out from another flag: a chain held to a regression-test chain's
rules takes any header at all, so that choice has to be made in words.
`regtest` is the standard regression-test genesis with no difficulty rule.

```sh
overlay-bridge ... \
  -header-source  'chaintracks=http://192.0.2.10:8090/chaintracks/v2' \
  -header-dir     /var/lib/overlay-bridge/headers \
  -header-network main
```

**Flags that are not read.** `-header-anchor`, `-header-min-bits`,
`-header-window`, `-header-warm` and `-header-warm-workers` do nothing with
`-header-source`: the anchor is asked for nothing, and the network's own
rules decide a header's target. Each one set to something other than its
default is named in a warning at start.

**Sources.** At least one source must be `chaintracks`. Bulk files are read
once, so with them alone a header the lane missed would never arrive, every
later header would be an orphan, and the tip would stop without a word. A
followed source brings the missing header on its next round. The sign that
this is not happening is `overlay_bridge_headers_total{outcome="orphaned"}`
rising while `overlay_bridge_header_tip_height` stays flat: check the
sources at `/v1/sources` on the read API, where the lane's own offers are
counted beside the others', by what became of them.

**A lane ahead of the chain.** The header lane brings each header once, and a
header whose parent is not held is not kept. So a chain that missed a block
(the bridge was down when it was mined, and no source has given it since)
connects nothing the lane brings after it. Two distinct headers with valid
work that do not connect, under a tip that does not change, are taken as
that: `/healthz` answers `503` with the reason,
`overlay_bridge_header_lane_ahead` is `1`, a height above the tip answers
`503` on the read API, a root above the tip stays "not yet", and a warning
repeats every minute. A header counts only if its hash meets the target its
own bits name, those bits are no easier than four times the tip's target
(difficulty does not fall that far in the few blocks a gap spans) nor than
the network allows, and its time is later than the tip's; the same header
delivered twice counts once.
So junk, replays and old headers whose fork point was let go do not count.
It ends when the tip changes, by height or by hash, which takes a source
that answers. Alert on the gauge. On a regression-test chain any header has
valid work and the tip is at the network's limit, so there anyone who can
write to the lane can raise it; that is a property of the lab chain.

**Catching up.** A chain that is behind does not hold a header that exists,
and "no such header" would be a wrong answer. So until the chain has reached
the height a followed source claims, the read API answers `503` on every
route but `/v1/sources` and `/metrics`, and the bridge verifies no proof
against it. A lookup by height is the exception: being behind makes what is
above the tip unknown, not what is below it, so a root or a header asked by
a height at or below the tip is answered from the chain, and only a height
above the tip answers `503`. The header lane is taken from the moment the bridge starts,
before it waits for its engines or its sources, so a block mined in a wait
is not missed; the object lanes and the read API wait for the chain up to
`-header-warm-timeout`, counted from when that wait begins, after the
engines' topic wait. Past it
the bridge starts, still answering `503` above its tip, and opens by itself when the chain
gets there, however long that takes; the log line says the height reached,
the height claimed and the sources that failed or were set aside. A followed
source still in its first pass, which has not reported yet, is waited for
like a claim. A source that failed after claiming more than the chain holds
keeps the chain shut until `-header-warm-timeout` is over: it may only have
missed a poll. Only when no followed source has a claim that counts (each
failed, was set aside, or reported and names no height) does the bridge go
on from the chain it holds, once `-header-warm-timeout` is over, with a
warning that it may be behind: `NO HEADER SOURCE ANSWERED` when every one
failed (a restart with the sources away), `NO HEADER SOURCE BACKS WHAT IT
CLAIMS` when one was set aside, `NO HEADER SOURCE SAYS HOW FAR THE CHAIN
GOES` when the sources answer and name no height.

While the chain is held past `-header-warm-timeout` the bridge says so every
minute, with the height held, the height claimed, the source that claims it
and the sources still in their first pass. `overlay_bridge_header_gate_held`
is `1` for as long, and `overlay_bridge_header_claim_lag` is the blocks
claimed above the tip.

A claim is only a source's word. A source that has the header it claims
gives it within a poll, so a source is set aside, with a warning that names
it, when the tip has stood still for 10 minutes under a height it claims, or
while it has not reported: a broken or lying source cannot keep the bridge
shut for good. It counts again as soon as the tip moves, and is set aside again
only after another 10 minutes with no new header, so a chain that is moving
toward a claim never opens short of it. With one such source beside a good
one on a live chain, opening can therefore wait for a gap of 10 minutes
between blocks. No header is taken on a source's word either way: every one
is checked.

A bridge that went on without a claim does not forget at once what was
claimed. While a followed source's last claim is above the tip, a lookup by
height that would answer `404` answers `503`: the chain may not hold that
header yet. The claim of a source that failed or was set aside is kept for
10 minutes from then, after which `404` is `404` again; a source that works
and is not set aside keeps its claim. A lookup by hash is never changed: a
hash the chain does not hold is `404`.

A followed source that stops is started again, after a wait that doubles
from one second to one minute; `/v1/sources` shows what stopped it until it
works again.

**Roots near the tip.** The bridge's own verification does not refuse a
proof whose root does not match at the tip or the block below it, or whose
height is above the tip: the chain may hold a header there that a competing
branch is about to replace, or not hold the block yet. Such a proof is
"not yet" (result `error` in `overlay_bridge_verify_duration_seconds`, reason `not_yet` in the log): under
`-verify enforce` the object goes to the engine with no trust marker and
the engine verifies it in full, once, with no retry here. Two blocks below
the tip and deeper, a root that does not match is refused.

**Flags are checked first.** `-header-network` (a name or a profile that
reads and parses) and every `-header-source` entry are checked with the
other flags, before the bridge waits for topics or starts anything.

**What 404 means.** Once the chain answers, `404` for a height means the
chain does not hold a header there. For a height above the tip that is "not
held yet": the block may exist and not have reached this host, exactly as
with a tail. A caller that needs a root above the tip asks again; it must
not read `404` as "this block will never exist".

**Health.** `/healthz` on the read API answers `200` and `ok` as it does for
a tail, and `503` with the reason while the chain cannot say: not past its
last checkpoint, behind its sources, or storage failed. A storage failure
also stops the bridge with an error, so that whatever runs it starts it
again on a chain it reads and checks afresh.

## Publishing

| Flag | Default | Notes |
| --- | --- | --- |
| `-edge-ingress` | none | slot inners in failover order, side A then side B, never hot-hot |
| `-edge-beef-port` | `8725` | appended when an entry carries no port |
| `-publish-source` | none | the slot inner the facade sources from |
| `-publish-lane` | none | `SOURCE=HOSTS`, repeatable: one more lane, for a consumer with several tunnels. `SOURCE` is that tunnel's slot inner and `HOSTS` its ingress hosts in failover order. Needs `-edge-ingress` and `-publish-source`, which are the first lane |
| `-publish-queue` | `1024` | records queued for the up-tunnel. A full queue holds the submission for `-publish-wait`, then sheds it and answers 503 |
| `-publish-queue-bytes` | `268435456` | also bound the queue by the bytes of the records in it (0: by `-publish-queue` alone). Memory is what a queue costs: by count alone, a thousand 4 MiB pieces sit in it. A record is admitted when it fits under the bound or when the queue is empty, so one larger than the bound is carried alone rather than refused for its size |
| `-publish-wait` | `2s` | how long a submission waits for room in a full queue before it is shed and answered 503; `0` sheds at once. A drain that falls behind for a moment then shows as `POST /submit` latency rather than as refusals a client treats as failed puts. Keep it under the client's own request timeout |
| `-publish-prefer-after` | `5m` | fail back to the first address after this long away; `0` is sticky |

`-publish-source` is checked at startup against the machine's own addresses.
Publishing from an address this host does not carry defeats the fabric's
own-traffic exclusion, so our own objects come back to us: delivery bandwidth and
a full verification per object before the engine's duplicate check discards
it. That failure is silent, hence a startup check.

`overlay_bridge_publish_queue_bytes` against its `_capacity`, and
`overlay_bridge_publish_total{result="waited"}`, show a queue at its bound
before anything is shed.

### Several lanes

One lane is one connection, and the fabric numbers the records of one source
address in one group as one flow: one sequence space, carried and read as one
stream at every hop. A consumer with several tunnels has several inner
addresses, and with a `-publish-lane` per tunnel the facade publishes over all
of them:

```
  -edge-ingress   '2001:db8:59::a,2001:db8:59::b' -publish-source '2001:db8:59::10' \
  -publish-lane   '2001:db8:5a::10=2001:db8:5a::a,2001:db8:5a::b'
```

- **Each lane is its own flow.** Every lane has a source address of its own
  (two lanes on one address are refused at startup: two connections from one
  address interleave one flow's sequence numbers, which reads downstream as
  loss).
- **A record goes whole to one lane**, the one with the fewest bytes queued,
  the lanes taking turns when they are level. A lane that drains slower is
  offered less, and a lane with no room for the record hands it to another
  that has: a publisher waits, and a record is shed, only when no lane in
  service has room.
- **A lane that fails is passed over.** After a lane fails a record (its
  ingress unreachable, a record lost after its resends) it gets no more for two
  seconds while another lane is healthy, so a dead tunnel sheds its share onto
  the others.
- **Each lane has the queue bounds above**, so the queue series are the lanes
  summed. `overlay_bridge_publish_lane_sent_total{lane}` and
  `overlay_bridge_publish_lane_queue_bytes{lane}` show each lane, named by its
  source address.

Records published to one topic are independent objects and the plane promises
no order between them, with one lane or several. Lanes add flows, not
capacity on a link they share: where two lanes' flows meet on one port again
downstream, that port is still one port.

## Listeners

| Flag | Default | Notes |
| --- | --- | --- |
| `-facade-listen` | `[::]:9175` | the client-facing submit listener; empty disables it |
| `-facade-trusted` | (none) | `GLOB=CIDR[,CIDR]`: a submission on a topic the glob names, from a source in one of the CIDRs, is published without the local route (no engine, no shadow, no also target, no check) and answered as an admitted object. For a storage node's own gateway, whose provider already holds every piece in process. Repeatable; needs `-mode all` and `-facade-listen`, and the bridge refuses to start otherwise. List only this host's own addresses |
| `-headers-listen` | `[::]:9178` | the chain-tracker read API, on one address or a comma list of them; empty disables it |
| `-metrics-addr` | `[::]:9179` | `/metrics`, `/healthz`, `/readyz`; empty disables it |
| `-stats-every` | `1m` | interval of the stats log line; `0` is off |
| `-pprof-listen` | (none) | a loopback `host:port` (`127.0.0.1`, `::1` or `localhost`) serving `net/http/pprof` under `/debug/pprof/`; empty is off |

`-facade-listen` without `-edge-ingress` is refused: a facade with nowhere to
publish would admit submissions locally and silently never put them on the
plane. `/readyz` reports ready once every lane's listener is bound.

`-pprof-listen` is refused on any non-loopback address: profiles carry code
paths and memory contents and the endpoint has no authentication, so whatever
collects them (a continuous profiler's agent, or `go tool pprof` over ssh)
runs on the same machine. While it is set, block profiling records every
blocking event of 10 us or more and a shorter one in proportion to its
length, and mutex profiling records one contention event in 10: the
low-overhead rates continuous profilers use. Unset, the runtime records
neither. A listener that cannot open is logged and the bridge carries on.

## Loop guard

| Flag | Default |
| --- | --- |
| `-guard-ttl` | `30m` |
| `-guard-entries` | `1048576` |

Both are bounds. Non-positive values take the defaults rather than disabling
the guard, because a guard that admits everything turns every re-submission
into a second publication.

## Examples

```bash
# Sink: terminate the lanes, count, discard. Burn in a delivery slot before
# an engine exists.
./overlay-bridge -mode sink

# Feed: deliver into a released engine, with headers served from the lane.
./overlay-bridge -mode feed \
  -engine          'http://127.0.0.1:8080' \
  -topics          'tm_example' \
  -header-anchor   'http://192.0.2.10:9178' \
  -header-min-bits 0x1d00ffff

# All: also serve the submit facade and publish once onto the plane.
./overlay-bridge -mode all \
  -engine          'http://127.0.0.1:8080' \
  -topics          'tm_example,tm_other' \
  -header-anchor   'http://192.0.2.10:9178' \
  -header-min-bits 0x1d00ffff \
  -edge-ingress    '2001:db8:59::a,2001:db8:59::b' \
  -publish-source  '2001:db8:59::10'
```

`-header-min-bits` is the compact-target floor of the network the host is on
(`0x1d00ffff` on mainnet); the default is the trivial floor, right for a lab
and wrong for anything else. `-edge-ingress` lists the slot's inner addresses
in failover order, and `-publish-source` is checked at startup against the
machine's own addresses. The sections above give the reasons behind each check.


## Default ports

| Port | Direction | Carries |
| --- | --- | --- |
| `9171` | in | object lane (BRC-149 delivery records); the edge dials the bridge |
| `9172` | in | header lane (bare BRC-135 headers) |
| `9175` | in | submit facade (`POST /submit`, the engine's own interface) |
| `9178` | in | chain-tracker read API (`/v1/tip`, `/v1/root/{height}`, `/v1/header/{hash}`) |
| `9179` | in | `/metrics`, `/healthz`, `/readyz` |
| `8725` | out | one publication per accepted submission, to the fabric's BEEF ingress |

Lane ports follow the fabric-wide
[lane numbering](https://github.com/lightwebinc/bsv-multicast/blob/main/docs/lane-numbering.md);
one delivery slot serves every bridge at a site
([deliver once](deliver-once.md)).
