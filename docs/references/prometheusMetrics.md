# overlay-bridge Prometheus Metrics Reference

Every series is `overlay_bridge_*`, served on `-metrics-addr` (default `[::]:9179`)
at `/metrics` from a dedicated registry, so no Go runtime or process collectors
are exported. Counters and gauges are read from component counters at scrape
time; histograms are observed as the events happen.

## Metric types

| Type | Description |
|------|-------------|
| Counter | Monotonic; only increases or resets to zero on restart. Always suffixed `_total`. |
| Gauge | A value that can go up and down: a level, a height, or a state. |
| Histogram | Observations in buckets, with `_bucket`, `_sum` and `_count` series. |

## Endpoints

| Path | Purpose |
|------|---------|
| `/metrics` | Prometheus text exposition |
| `/healthz` | Liveness |
| `/readyz` | Ready once every lane's listener is bound |

With `-pprof-listen` set, `net/http/pprof` is served on that loopback address
(not on `-metrics-addr`): `/debug/pprof/profile?seconds=N` (CPU), `allocs`,
`heap`, `goroutine`, `block`, `mutex`, `threadcreate`, `trace`. See
[configuration](../configuration.md#listeners).

## Metrics

| Name | Type | Labels | Meaning |
|------|------|--------|---------|
| `overlay_bridge_build_info` | Gauge | `version`, `shard_common`, `go_sdk`, `go_version` | Always 1. Labels carry what the running binary links, read from embedded build info. |
| `overlay_bridge_feed_total` | Counter | `outcome` = `submitted`, `engine_error`, `parse_error`, `unknown_topic`, `rejected`, `sunk`, `shed`, `retried`, `engine_refused` (engine 4xx, not retried), `spv_refused` (enforce mode: not submitted) | Delivery records handled by the feed. |
| `overlay_bridge_verify_duration_seconds` | Histogram | `result` = `ok`, `refused`, `error` | One SPV verification by the bridge (go-sdk). Buckets 0.0001 to 0.1 s, as the engine's `overlay_host_verify_duration_seconds`. Observed only with `-verify` on. See [SPV](../spv.md) |
| `overlay_bridge_verify_scripts_total` | Counter | | Input scripts the verifier ran. Present only with `-verify` on |
| `overlay_bridge_verify_object_txs`, `_inputs`, `_scripts`, `_proofs`, `_ancestor_depth` | Histogram | none | Per-object work, observed once per verified object: transactions, inputs across all of them, input scripts run, transactions carrying a merkle path, and the longest chain of in-object parents (1 = child of a proven parent). `_sum / _count` is the mean per object; divide a CPU rate by `rate(..._count)` for CPU per object, or by `rate(..._scripts_sum)` for CPU per script |
| `overlay_bridge_verify_mismatch_total` | Counter | `kind` = `bridge_ok_engine_refused`, `bridge_refused_engine_ok` | Shadow-mode disagreements with the engine. `bridge_ok_engine_refused` must be zero before enforce. Present only with `-verify` on |
| `overlay_bridge_engine_submit_duration_seconds` | Histogram | `outcome` = `admitted`, `empty`, `error`, `refused`, `engine_error` | Lane arrival to the engine's answer, per topic submit |
| `overlay_bridge_shadow_total` | Counter | `route` (`default` = `-shadow-engine`, else the `-engine-route` glob); `kind` = `match`, `primary_only`, `shadow_only`, `differ`, `shadow_error`, `shadow_dropped` | Topic submits offered to a shadow engine, by comparison with the primary's answer. Preset at zero. Present only with a shadow configured. See [the shadow engine](../shadow.md) |
| `overlay_bridge_shadow_submit_duration_seconds` | Histogram | `route`; `result` = `ok`, `error` | One submit to a shadow engine |
| `overlay_bridge_shadow_queue_depth` | Gauge | `route` | Topic submits queued for a shadow engine right now. At `overlay_bridge_shadow_queue_capacity` the next offer is dropped (`shadow_dropped`) |
| `overlay_bridge_shadow_queue_capacity` | Gauge | `route` | Size of a shadow's queue (`-shadow-queue`) |
| `overlay_bridge_also_total` | Counter | `route` (the `-engine-route` glob), `target` (the also target's origin); `result` = `ok`, `refused`, `error`, `shed` | Objects handed to a route's also target. Preset at zero. Present only with an also target configured. See [also targets](../also.md) |
| `overlay_bridge_also_queue_bytes` | Gauge | `route`, `target` | Bytes queued for, or in the hands of, an also target's workers right now. Past `overlay_bridge_also_queue_bytes_capacity` the next object is shed |
| `overlay_bridge_also_queue_bytes_capacity` | Gauge | `route`, `target` | An also target's byte bound (`-also-queue-bytes`) |
| `overlay_bridge_engine_queue_depth` | Gauge | none | Deliveries queued behind the engine workers right now. At `overlay_bridge_engine_queue_capacity` the next delivery is shed |
| `overlay_bridge_engine_queue_capacity` | Gauge | none | Size of the engine queue (`-engine-queue`) |
| `overlay_bridge_engine_queue_bytes` | Gauge | none | Bytes of the deliveries queued behind the engine workers right now |
| `overlay_bridge_engine_queue_bytes_capacity` | Gauge | none | The queue's byte bound (`-engine-queue-bytes`); 0 is none. Past it the next delivery is shed |
| `overlay_bridge_engine_queue_wait_seconds` | Histogram | none | Lane arrival to a worker taking the object off the queue: how long a delivery waited for a free worker. Buckets 10 us to 30 s |
| `overlay_bridge_engine_workers` | Gauge | none | Engine workers configured (`-engine-workers`) |
| `overlay_bridge_engine_workers_busy` | Gauge | `route` (`default` = `-engine`, else the `-engine-route` glob); `stage` = `verify`, `submit` | Workers busy right now: running the bridge's SPV (`verify`, under the route of the topic the object was delivered under) or waiting on that route's engine (`submit`, retries and backoff included). `overlay_bridge_engine_workers` minus the sum is idle. Preset at zero for every route and stage |
| `overlay_bridge_feed_shed_total` | Counter | `route` | Deliveries shed because the engine queue was full, by the route of the topic the plane delivered them under. Sums to `overlay_bridge_feed_total{outcome="shed"}`. Preset at zero |
| `overlay_bridge_engine_submits_total` | Counter | `topic`, `outcome` = `admitted`, `empty`, `error` | Engine submits by topic and admittance outcome. Preset at zero for every elected topic. |
| `overlay_bridge_headers_total` | Counter | `outcome` = `observed`, `rejected`, `orphaned`, `reanchored`, `replaced`, `pruned` | Headers seen on the header lane. With `-header-source`: `rejected` is a header that broke any rule of the network, `orphaned` one whose parent the chain does not hold yet, `replaced` a header kept on a branch or a change of the best chain; `reanchored` and `pruned` stay zero. `orphaned` rising while `overlay_bridge_header_tip_height` stays flat means a header was missed and no source has brought it. |
| `overlay_bridge_header_tip_height` | Gauge | none | Best chained block height. Flat with a live lane is the outage signature. |
| `overlay_bridge_header_gate_held` | Gauge | none | With `-header-source`: `1` while the chain is held behind its sources (the read API answers `503` but for a height the chain holds, and nothing is verified), `0` once it answers. Alert on `1` for longer than a start takes. |
| `overlay_bridge_header_lane_ahead` | Gauge | none | With `-header-source`: `1` while the lane brings two distinct headers with valid work (no easier than four times the tip's target), newer than the tip, that do not connect to it under a tip that does not change (a block may have been missed; a header source gives it back), else `0`. `/healthz` answers `503` for as long. Alert on `1`. |
| `overlay_bridge_header_claim_lag` | Gauge | none | With `-header-source`: blocks the followed sources claim above the tip. A claim set aside is not counted. |
| `overlay_bridge_tracker_roots_total` | Counter | `source` = `lane`, `history`, `fallback`, `chain`, `miss` | Chain-tracker roots answered, by source: `lane` = a header received on this host's lane; `history` = the anchor's answer for a height the lane could not have carried to this process (at or below the startup anchor, or pruned out of `-header-window`); `fallback` = the anchor's answer for a height above the startup anchor that the lane did not deliver; `chain` = with `-header-source`, a header of the whole chain this host keeps and checked itself, whichever source proposed it (`lane`, `history` and `fallback` are then zero); `miss` = no answer (with `-header-source` that includes every answer refused while the chain is behind its sources). Every source is present from startup. See [provenance](../header-feeder.md#provenance-is-counted) |
| `overlay_bridge_header_warm_heights` | Gauge | `state` = `target`, `loaded`, `failed` | Startup warm-up (`-header-warm`): heights it set out to load from the anchor, loaded, and not answered (those load on first use). `loaded / target` is its progress. |
| `overlay_bridge_header_warm_duration_seconds` | Gauge | none | Wall time of the warm-up; 0 when it is off. |
| `overlay_bridge_config_info` | Gauge | `verify`, `verify_network`, `verify_finality`, `engine_workers`, `gomaxprocs`, `gogc`, `gomemlimit`, `sig_verifier` | Always 1. The run settings a measurement is stamped with; `sig_verifier` is `-sig-verifier`, `gogc` the `GOGC` environment variable (`100` when unset) and `gomemlimit` the Go runtime's memory limit in bytes (`off` when none). |
| `overlay_bridge_facade_total` | Counter | `result` = `ok`, `malformed`, `unknown_topic`, `loop_dropped`, `engine_error`, `publish_failed`, `trusted` (published unrouted for a `-facade-trusted` source) | Submit-facade submissions. |
| `overlay_bridge_publish_total` | Counter | `result` = `enqueued`, `waited`, `sent`, `resent`, `shed`, `failed` | Up-tunnel publications. `waited` counts publishes that found the queue full and waited for room (`-publish-wait`), whether they were then enqueued or shed. `sent` is confirmed by the ingress (acknowledged, and the connection stayed up through the grace window), never just written locally. `resent` counts records written again after the connection they were on died. `failed` counts records not written to either address and records lost after their resends. A shed record is not on the plane. |
| `overlay_bridge_publish_queue_depth` | Gauge | none | Instantaneous publish backlog. At `overlay_bridge_publish_queue_capacity` a submission waits `-publish-wait` for room, then is shed |
| `overlay_bridge_publish_queue_capacity` | Gauge | none | Size of the publish queue (`-publish-queue`, summed over the lanes) |
| `overlay_bridge_publish_queue_bytes` | Gauge | none | Bytes of the records in the publish backlog right now |
| `overlay_bridge_publish_queue_bytes_capacity` | Gauge | none | The publish queue's byte bound (`-publish-queue-bytes`, summed over the lanes); 0 is none. At it a submission waits `-publish-wait` for room, then is shed |
| `overlay_bridge_publish_unconfirmed` | Gauge | none | Records written to the up-tunnel and not yet confirmed. |
| `overlay_bridge_publish_lane_sent_total` | Counter | `lane` (the lane's source address; `default` = the first lane without `-publish-source`) | Up-tunnel publications confirmed by the ingress, by lane. Sums to `overlay_bridge_publish_total{result="sent"}`. See [several lanes](../configuration.md#several-lanes) |
| `overlay_bridge_publish_lane_queue_bytes` | Gauge | `lane` | Bytes of the records queued for each up-tunnel lane. A record goes to the lane with the least queued, so a lane that holds more is draining slower |
| `overlay_bridge_uptunnel_peer_closed_total` | Counter | none | Up-tunnel connections the ingress closed or that failed (EOF, reset, keepalive or user timeout). |
| `overlay_bridge_guard_entries` | Gauge | none | Loop-guard entries retained. |
| `overlay_bridge_lane_objects_total` | Counter | `lane` = `beef`, `header`; `outcome` = `objects`, `errors`, `rejected`, `bytes` | Objects (and bytes) read off a lane. |
| `overlay_bridge_lane_connections_active` | Gauge | `lane` | Connections open on a lane. |
| `overlay_bridge_lane_bound` | Gauge | `lane` | 1 when the lane's listener is open. |
| `overlay_bridge_topics` | Gauge | none | Topics the bridge carries now: the names it maps delivered records to, may publish, and announces. Present only with `-topics-from engine` |
| `overlay_bridge_topics_engine_up` | Gauge | `engine` | 1 when the last ask of an engine for its topics was answered (or the engine does not list them and `-topics` stands in), 0 when it failed and the bridge keeps what the engine last listed |
| `overlay_bridge_topics_changes_total` | Counter | none | Times the carried topics changed because an engine's list did |
| `overlay_bridge_interest_topics` | Gauge | `status` = `ok`, `pending`, `outside_bound`, `over_cap`, `not_served`, `bad_address` (only with `-interest-deliver-to`), or another refusal the edge names | Topics announced to the edge, by its answer. Anything but `ok` and `pending` is a topic whose objects are not arriving. Present only with `-interest-upstream`. See [topic interest](../configuration.md#topic-interest) |
| `overlay_bridge_interest_upstream` | Gauge | `upstream`; `state` = `reachable`, `synced`, `held` | Each edge the bridge announces to: `reachable` 1 when it has answered since its last three losses in a row, `synced` 1 when it holds exactly what the bridge announced, `held` the topics it holds for this bridge |
| `overlay_bridge_interest_events_total` | Counter | `upstream`; `event` = `timeout`, `sync`, `token`, `mismatch`, `signature_refused`, `sign_error` | Exchanges with an edge that went other than plainly: unanswered, a full replay, a new token (first contact, or the edge restarted), a set that differed, a signature the edge refused, a message the bridge could not sign |
| `overlay_bridge_interest_postage_total` | Counter | `event` = `stamp`, `sheet`, `reclaimed` | Internet Postage spent on topic interest: a topic bought or renewed with one stamp, a sheet handed to the edge, a sheet whose used stamps' coin is back in the pool. Present only with `-postage-home` |

Facade and publish series appear only in `-mode all`, and the engine queue,
engine worker and `overlay_bridge_feed_shed_total` series only with an engine
(`feed` and `all`). The topics series appear only with `-topics-from engine`,
the interest series only with `-interest-upstream`. `-mode sink` still emits `overlay_bridge_feed_total` (a
delivery on a topic in `-topics` counts as `outcome="sunk"`, any other as
`unknown_topic`) and the header, tracker, guard, lane, build and config
series. The verify, engine submit and queue-wait histograms are registered in
every mode and stay empty where nothing observes them: the verify histogram
without `-verify`, the engine submit and queue-wait histograms without an
engine (`-mode sink`).

## Alerting notes

- `overlay_bridge_feed_total{outcome="unknown_topic"}` rising: a subscription and
  this bridge's `-topics` have drifted apart.
- `overlay_bridge_feed_total{outcome="shed"}` rising: the engine cannot keep up.
  `overlay_bridge_feed_shed_total{route}` says which engine, and
  `overlay_bridge_engine_workers_busy{stage="submit"}` at the worker count with
  `overlay_bridge_engine_queue_depth` at its capacity is the signature: every
  worker waiting on an engine and nothing left to queue into.
- `overlay_bridge_tracker_roots_total{source="lane"}` versus `{source="fallback"}`
  shows whether verification is sovereign or anchored on a third party.
  `{source="history"}` is expected on every healthy host (proofs naming blocks
  mined before the bridge started) and is not part of that question; a
  sustained `fallback` rate is.
