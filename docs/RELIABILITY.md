# HIP-3 feed reliability validation

This runbook covers the external, read-only smoke test for `hip3-feed`. It validates
public market-data discovery, live WebSocket operation, reconnect behavior, and
optional journal/ClickHouse sinks. It never submits an order and must never be run
with OMS credentials or private keys.

## What the harness does

[`scripts/hip3-feed-reliability-smoke.sh`](../scripts/hip3-feed-reliability-smoke.sh)
performs these checks:

- requires an explicit `RELIABILITY_AUTHORIZED=YES` opt-in and verifies that the
  metadata endpoint is reachable with the public `perpDexs` query;
- starts `cargo run -p hip3-feed --bin hip3-feed`, or a configured executable,
  with `HL_FEED_LIVE=true` and a loopback TCP listener;
- waits for a non-empty metadata discovery, a non-empty complete desired
  subscription set, and the TCP listener;

- polls the read-only HTTP observability endpoints and records the historical
  `stats.tsv` symbol, event, decode, fanout, and persistence counters without
  creating a feed subscription;
- counts subscription reject/failure, filtered-event, true unknown-symbol,
  duplicate-subscription, stale-metadata, reconnect, journal, and ClickHouse
  failure indicators in the captured stderr log;
- verifies that the first Global and Market initial batches add up to the
  complete desired subscription count. If a reconnect occurs, it verifies that
  each post-reconnect batch is at least as large as the original desired set;
- stops the process group with SIGINT first and requires the feed to complete its
  bounded journal/ClickHouse drain before `TimeoutStopSec=45s`; it retains all
  shutdown and reconciliation evidence under the run directory.

Startup readiness accepts both the legacy human-readable stderr markers and the
feed's structured JSON records: `discovered N active/known symbols` or an
`event` of `metadata_ready` with a positive `symbols` count, and `TCP server
listening on ...` or an `event` of `tcp_listening`. The non-empty complete
subscription-set marker remains required in either log format, as does TCP
readiness; these alternatives do not make any readiness condition optional. The
harness also requires both the Global and Market initial subscription batch
markers and a successful `/readyz` response before polling.

The feed's public TCP port is an event stream, not a control/query API: clients
must not send MessagePack requests there. The harness polls the loopback HTTP
observability listener (`HL_HEALTH_HOST`/`HL_HEALTH_PORT`) with `/metrics` and
`/readyz`. Prometheus counters are mapped into the historical nine-column
`stats.tsv` shape: normalized events, fanout drops, malformed payloads, journal
writes, and journal queue drops remain directly observable. The current
`/metrics` surface also exposes `hip3_feed_filtered_events_total` for expected
out-of-universe filtering and `hip3_feed_unknown_symbols_total` for true
identity failures; preserve both values in the run evidence even though the
legacy `stats.tsv` shape has no dedicated columns.

The poller's `subscriptions=0` is intentional because it does not create a
client subscription; `persistence_failed=0` is a compatibility placeholder
because `/metrics` does not expose sink failure counters. Neither value is
evidence that every client or persistence sink had zero failures. Use stderr
shutdown statistics, `ClickHouseStats`, and the raw/typed/checkpoint/dead-letter
queries below for that evidence. The poller honors
`RELIABILITY_STATS_INTERVAL_SECS` between requests.

## Evidence classes and proof boundaries
Expected out-of-universe symbols are normal for global channels and are
accounted by `hip3_feed_filtered_events_total`. They MUST be reported separately
and MUST NOT fail a run. `hip3_feed_unknown_symbols_total` is reserved for
genuine unknown-symbol/identity failures; any non-zero value remains a failure
signal. Malformed payloads remain failures. A high filtered count alone is not
evidence of a bad registry or data loss.


Keep these results separate in the acceptance record:

1. **Deterministic mock acceptance** is the local
   `hip3-clickhouse` writer integration suite. It proves request formation,
   projection/event-ID joins, retry and dead-letter accounting, checkpoint
   ordering, queue-overflow accounting, and graceful draining against the
   loopback mock. It does not prove Hyperliquid reachability, TLS/DNS,
   ClickHouse server/engine behavior, disk capacity, configured TTLs, or
   production-duration stability.
2. **Live external smoke** proves only the selected public network and the
   exact enabled process configuration for the recorded run. It requires
   metadata, subscription, reconnect (when requested), readiness, and sink
   evidence described below. A run with a disabled journal or ClickHouse sink
   is not persistence proof.
3. **Staging proof** is required for deployment-specific claims: real
   ClickHouse queries and effective TTL definitions, journal filesystem
   retention/cleanup, disk alerts, queue/dead-letter pressure handling, and
   a controlled network interruption. A deterministic pass or short startup
   smoke MUST NOT be relabeled as staging or production soak evidence.

The repository has a recorded local production-style deployment and persistence
run in [`docs/STATUS.md`](STATUS.md). The post-fix reconnect acknowledgement
retry is deployed and current readiness is healthy. A longer uninterrupted
post-fix soak remains an operational follow-up; every future run must record
the binary/configuration identity, UTC start/end, network, enabled sinks,
evidence paths, and intentional fault injections.

## Prerequisites and authorization

Run from the repository root on a host authorized to contact the selected public
network. The operator needs `bash`, `cargo` (unless using `HIP3_FEED_BINARY`),
`curl`, `python3`, `setsid`, `grep`, and `awk`. The feed's normal Rust build and
runtime prerequisites also apply.

The harness intentionally refuses non-loopback `HL_FEED_HOST` and
`HL_HEALTH_HOST`. Set the public network and endpoints explicitly when overriding
defaults, and do not place a password or token in the command line:

```sh
export RELIABILITY_AUTHORIZED=YES
export HL_NETWORK=mainnet                 # or testnet
export HL_INFO_URL=https://api.hyperliquid.xyz/info
export HL_FEED_WS_URL=wss://api.hyperliquid.xyz/ws
export HL_FEED_PORT=6002
export HL_HEALTH_HOST=127.0.0.1
export HL_HEALTH_PORT=6003
export HL_META_REFRESH_SECS=60
export HL_JOURNAL_DIR=/var/lib/hip3-feed/journal   # recommended
# Optional, only when a real ClickHouse sink is explicitly in scope:
# export CLICKHOUSE_HOST=https://clickhouse.example.internal
# export CLICKHOUSE_DATABASE=hyperliquid
```

Before starting, verify that the selected account/network is authorized for this
external traffic. The script itself performs one public metadata POST and saves
its response as `metadata-probe.json`. It rejects common OMS/private-key
variables (`OMS_URL`, `HL_OMS_URL`, `PRIVATE_KEY`, and related names). Do not
bypass that guard. A populated ClickHouse password may be supplied through the
normal root-owned deployment environment, but is not needed for a feed-only run.

There is no order endpoint in this harness. Keep `hl-oms` stopped and separate
from the feed while validating.

## Running it

The default duration is four hours (`14400` seconds), which is long enough to
observe several metadata refresh intervals and ordinary upstream reconnects:

```sh
RELIABILITY_AUTHORIZED=YES \
  ./scripts/hip3-feed-reliability-smoke.sh
```

Use a shorter run for CI or a manual startup check. A short run should use a
refresh interval that fits inside the run:

```sh
RELIABILITY_AUTHORIZED=YES \
RELIABILITY_DURATION_SECS=120 \
HL_META_REFRESH_SECS=10 \
RELIABILITY_STATS_INTERVAL_SECS=10 \
./scripts/hip3-feed-reliability-smoke.sh
```

To run an already-built binary instead of Cargo (the arguments are intentionally
operator-controlled words):

```sh
RELIABILITY_AUTHORIZED=YES \
HIP3_FEED_BINARY=$PWD/target/release/hip3-feed \
HIP3_FEED_BIN_ARGS='' \
./scripts/hip3-feed-reliability-smoke.sh
```

Each run prints `RELIABILITY_LOG` and `RELIABILITY_STATS`. The default evidence
root is `${TMPDIR:-/tmp}/hip3-feed-reliability/<UTC-run-id>`. Preserve the log,
`stats.tsv`, `metadata-probe.json`, and the exact environment (excluding secrets)
with the acceptance record.

`RELIABILITY_REQUIRE_RECONNECT=1` makes a reconnect mandatory. Leave it at `0`
for a baseline run where no network interruption is induced; if a reconnect is
observed anyway, replay is still checked. `RELIABILITY_MAX_REJECTS` defaults to
zero and should remain zero for normal production smoke.

## Safe socket interruption and replay

A normal run is not required to disconnect by itself. To exercise real socket
interruption, first wait for the script's initial-batch readiness and then use an
isolated, narrowly scoped egress firewall rule on a staging host. Do not flush
existing firewall rules and do not block all traffic. Resolve the current
Hyperliquid address and create a temporary table containing only TCP/443 traffic
to those addresses:

```sh
getent ahostsv4 api.hyperliquid.xyz | awk '{print $1}' | sort -u
# Substitute the observed addresses; review the rule before applying it.
sudo nft add table inet hip3_feed_smoke
sudo nft 'add set inet hip3_feed_smoke hl_ip { type ipv4_addr; elements = { 1.2.3.4, 5.6.7.8 } }'
sudo nft 'add chain inet hip3_feed_smoke output { type filter hook output priority -50; policy accept; }'
sudo nft 'add rule inet hip3_feed_smoke output ip daddr @hl_ip tcp dport 443 counter drop'
# Keep the interruption brief (for example, 10 seconds), then remove it:
sleep 10
sudo nft delete table inet hip3_feed_smoke
```

Use a unique table name if several operators share the host, and arrange an
operator trap to delete it on interruption. Confirm that the table is gone before
leaving the host. This rule affects only the selected destination IPs and port;
it does not alter the feed's loopback TCP API. It can interrupt both feed slots,
which is useful for validating independent reconnects, but it must be run only on
a host where this temporary egress change is approved.

Run the harness with `RELIABILITY_REQUIRE_RECONNECT=1` for this exercise. Pass
requires log evidence of a close/disconnect or failed connect, a bounded retry
(backoff) message, and a subsequent Global and Market initial subscription batch.
The replay batch counts must cover the complete desired set; a socket reconnect
must not require manually re-adding subscriptions. Do not use `kill -9` as the
interruption test: it bypasses graceful draining and tests process supervision,
not WebSocket desired-set replay.

## Metadata refresh validation

Metadata discovery occurs before the TCP listener is advertised, so a non-empty
`discovered N active/known symbols` line proves the initial complete snapshot was
accepted. Refreshes run at `HL_META_REFRESH_SECS`; set that value to 10–30 seconds
for a short validation and run at least three intervals. Inspect the captured log
for the absence of `metadata refresh stale:`. A stale refresh is a failure even
when the previous registry remains usable. The `metadata-probe.json` file records
the public metadata response used for authorization/connectivity preflight.

For a stronger controlled test, place a read-only metadata proxy in front of
`HL_INFO_URL` on a staging network and return a valid snapshot with one known
market changed between refreshes. Verify the process remains live, does not
install a partial registry, and emits updated subscription traffic only for the
set difference. Then restore the valid response and confirm the desired set
converges. Never inject malformed metadata into a production endpoint.

## Isolated single-market rejection behavior

A rejected market subscription must not tear down healthy markets. Exercise this
only on testnet or a staging WebSocket proxy that changes exactly one
`subscriptionResponse` to `success:false` for one known market while passing all
other responses through. Do not send an order and do not alter the public
production endpoint. Expected evidence is:

1. one `subscriptionResponse rejected` line naming the isolated key and reason;
2. other markets continue producing events and the `stats.tsv` events column advances;
3. the feed retries that key with bounded attempts;
4. after recovery, the key is acknowledged, or the configured retry budget is
   explicitly exhausted and the run is marked failed for investigation; and
5. no duplicate-subscription, true unknown-symbol, journal-drop, or
   ClickHouse-failure indicator appears.

Set `RELIABILITY_MAX_REJECTS=1` only for this deliberate test and record the
proxy transcript. Normal production smoke must use the default zero.

## Subscription leak and duplicate checks

The HTTP poller never creates a client subscription, so its `stats.tsv` samples
normally report `subscriptions=0`. Repeated samples must retain stable
symbol/active-symbol values, advancing events, and zero `dropped_events` and
`decode_errors`. Treat `already subscribed`, duplicate subscription, or
equivalent rejection text as a failure.

For a reconnect run, compare the first `Global`/`Market` initial batch counts with
every subsequent batch in `feed.log`. Each replay must cover its original desired
set, and no replay should be accompanied by duplicate-subscription diagnostics.
A growing client `subscriptions` value in a separately instrumented client,
without a corresponding unsubscribe, is a leak and fails acceptance.

## Journal and ClickHouse indicators

When `HL_JOURNAL_DIR` is set, startup must report local journaling enabled and
the run must have no journal enqueue failure, queue overflow, or drop diagnostic.
On graceful shutdown, verify that the journal writer flushes before the process
exits. A non-zero journal drop is a failure; do not dismiss it as expected
backpressure.

When `CLICKHOUSE_HOST` is set, startup and replay must succeed. The writer sends
bounded grouped JSONEachRow requests by destination table. The final
`ClickHouse persistence stopped (written=... failed=... dropped=...)` line must
show zero failed and dropped rows for a clean deployment. The writer has a
bounded 10-second shutdown drain; if it expires, queued rows are explicitly
added to `dropped` and warned, never silently counted as written. `stats.tsv`
can prove observed writes and queue drops, but its `persistence_failed` field is
always a compatibility placeholder (`0`) because `/metrics` does not expose
sink failures; it MUST NOT be used to clear a ClickHouse failure alert.

The service must emit `process_exit` and exit cleanly before the systemd
`TimeoutStopSec=45s` deadline. A timeout, SIGKILL, missing final statistics, or
non-zero unexplained reconciliation gap fails acceptance. Use the raw/typed
`event_id` and checkpoint/dead-letter queries in [FEED_RUNTIME.md](FEED_RUNTIME.md)
for database-level reconciliation. Any event absent from its expected raw/typed
row and absent from durable checkpoint/dead-letter accounting fails persistence
acceptance.

### Retention and pressure evidence

The checked-in schema's effective event TTL expectations are `feed_events` 180
days; `mids`, `asset_contexts`, and `trades` 365 days; `book_snapshots` 90
days; and `subscription_events`/`feed_status` 180 days. `instruments`,
`journal_checkpoints`, and `journal_dead_letters` have no application TTL, and
the local UTC-day journal has no automatic deletion. A staging acceptance MUST
capture `SHOW CREATE TABLE` (or equivalent `system.tables` evidence) for every
table, the journal oldest-day/bytes, dead-letter count and oldest failure, and
the cleanup/replay-horizon decision. Existing tables are not retrofitted by
`CREATE TABLE IF NOT EXISTS`.

Alert evidence MUST use the signals the process actually emits: any non-zero
journal or ClickHouse drop/failure, or any new untriaged dead-letter row, is a
page-level persistence incident. If a sidecar exports queue depth, warn at
70% of capacity for 5 minutes and page at 85% for 2 minutes; the current
`/metrics` endpoint does not export queue depth, so a zero `/metrics` series
cannot clear a queue-pressure alert. Monitor journal and ClickHouse disks with
70% warning, 85% page, and immediate page for write errors or under 10% free.

If either sink is intentionally disabled, record that fact; disabled sinks are
not evidence of persistence durability.

## Pass/fail criteria

A baseline run passes only when all of the following hold:

- authorization and public metadata preflight succeed;
- the feed reaches non-empty discovery, complete desired subscriptions, TCP, and
  HTTP readiness;
- both initial subscription slots cover the reported complete desired set;
- successful `stats.tsv` samples show active symbols and advancing events;
- `dropped_events`, `decode_errors`, persistence drops, true unknown-symbol
  diagnostics, stale refreshes, duplicate indicators, and rejects are zero
  (unless an isolated rejection test explicitly sets a documented allowance);
  `hip3_feed_filtered_events_total` is recorded separately and does not fail
  the run;
- sink failures must be zero in captured stderr shutdown/replay evidence, not
  inferred from the `stats.tsv` `persistence_failed` placeholder;
- the process survives the requested duration, receives SIGINT, emits final
  journal/ClickHouse accounting and `process_exit`, and exits before
  `TimeoutStopSec=45s`;
- enabled journal/ClickHouse sinks show no failure, timeout drop, or unexplained
  reconciliation gap.

A reconnect run additionally requires close/disconnect and retry/backoff evidence,
then complete desired-set replay on every affected slot. A missing reconnect when
`RELIABILITY_REQUIRE_RECONNECT=1`, an incomplete replay, or a reconnect loop that
never converges fails. Any failed preflight, early process exit, non-zero failure
counter, stale metadata refresh, unaccounted persistence event, or unsafe
credential/order configuration is a fail requiring investigation.
