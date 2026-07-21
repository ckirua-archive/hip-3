# Feed observability

The `hip3-feed` process exposes a small, dependency-free HTTP listener for
Prometheus and health probes. It does not change the public TCP feed protocol.

## Binding and endpoints

The listener is controlled by:

- `HL_HEALTH_HOST` (alias `HIP3_HEALTH_HOST`), default `127.0.0.1`
- `HL_HEALTH_PORT` (alias `HIP3_HEALTH_PORT`), default `6003`

The default loopback bind is intentional: metrics and operational state are not
publicly exposed unless an operator explicitly chooses a non-loopback address
with `HL_ALLOW_NON_LOOPBACK=true`. Do not put credentials or access tokens in
these variables. The listener serves:

- `GET /metrics` — Prometheus text exposition (`200`)
- `GET /healthz` — liveness (`200` while the HTTP server is running)
- `GET /readyz` — readiness (`200` only after startup, metadata, and
  subscription gates converge; otherwise `503`)

Unknown paths return `404`. Responses contain no websocket URLs, credentials, or
private order data. A reverse proxy or Kubernetes `Service` can provide network
access control when a non-loopback bind is required.

## Metrics

All metrics use the `hip3_feed_` prefix and have no market or credential labels:

| Metric | Type | Meaning |
| --- | --- | --- |
| `decoded_events_total` | counter | Websocket frames decoded |
| `normalized_events_total` | counter | Events normalized and accepted by the runtime |
| `filtered_events_total` | counter | Expected out-of-universe items deliberately filtered by normalization; not a failure |
| `unknown_symbols_total` | counter | Genuine unknown-symbol/identity failures; expected filtered items do not increment this counter |
| `malformed_payloads_total` | counter | Decode/normalization failures |
| `subscription_acks_total` | counter | Subscription acknowledgements |
| `subscription_rejects_total` | counter | Rejected subscription responses |
| `subscription_pending` | gauge | Subscriptions currently awaiting acknowledgement |
| `reconnects_total` | counter | Independent websocket reconnects |
| `event_age_ms` / `max_event_age_ms` | gauge | Current and lifetime maximum observed event age |
| `journal_queue_drops_total` | counter | Persistence queue drops |
| `journal_writes_total` | counter | Journal writes (when reported by a sink) |
| `fanout_drops_total` | counter | TCP fanout drops |
| `feed_connections_active` | gauge | Active feed TCP clients |
| `feed_connections_rejected_total` | counter | Feed TCP connections rejected at admission |
| `health_connections_active` | gauge | Active health HTTP clients |
| `health_connections_rejected_total` | counter | Health HTTP connections rejected at admission |
| `fanout_lag_ms` / `max_fanout_lag_ms` | gauge | Current and lifetime maximum fanout lag |
| `liveness` | gauge | Always `1` while the probe server is accepting requests |
| `ready` | gauge | `1` when `/readyz` is successful |
| `metadata_ready` | gauge | Initial/last metadata discovery succeeded |
| `subscriptions_ready` | gauge | All desired subscriptions have acknowledgements |
| `health_snapshot` | gauge | Synchronous feed health evaluator result (`1` healthy) |

### Filtering versus failure

Normalization can emit `Normalized::Ignored` for a decoded item whose market is
outside the current metadata registry. This is expected filtering: it is
observable through `hip3_feed_filtered_events_total` and must not be treated as
an unknown-symbol incident. A genuine identity/registry failure increments
`hip3_feed_unknown_symbols_total`; malformed wire data increments
`hip3_feed_malformed_payloads_total`. Acceptance records MUST report filtered
volume separately from failure counters and MUST investigate any non-zero
unknown-symbol or malformed count.

The filtered counter can be high when global channels contain symbols outside
the configured universe. Its value is evidence of filtering, not evidence of
data loss or a deployment failure.

### Metric coverage and false-zero rules

`/metrics` is intentionally a small feed-process surface. It does **not**
export per-client fanout counters (`queued`, `accepted`, `lagged`, `closed`),
ClickHouse writer counters (`failed`, `retried`, `dead_lettered`, or queue
depth), journal queue depth, or the number of rows in ClickHouse dead-letter
tables. The `journal_writes_total` and `journal_queue_drops_total` values are
runtime aggregate sink observations; they are not a complete per-sink
accounting ledger. A missing series is not the same as a zero value, and a
zero aggregate does not prove that every configured sink or client is healthy.
Use structured shutdown/replay logs, `ClickHouseStats`, and the database
queries in [FEED_RUNTIME.md](FEED_RUNTIME.md) for sink and dead-letter
reconciliation. Use separately instrumented client/fanout telemetry for
per-client delivery proof.

`health_snapshot` is only the boolean result of the evaluator's latest
observation. It does not expose the failing reason, queue length, or dead-letter
count. `/readyz` is a startup/metadata/subscription gate, not a persistence
durability guarantee. In particular, do not turn an absent or synthesized
`persistence_failed=0` value in a downstream report into a claim that
ClickHouse had no failures.

### Alert and pressure policy

The following are production defaults unless a deployment records a stricter
service-level objective:

- `hip3_feed_ready == 0` for 2 minutes: page and inspect `/readyz` reasons.
- `hip3_feed_event_age_ms > 30000` for 2 minutes: page for stale feed data.
- Any increase in `journal_queue_drops_total`, `fanout_drops_total`, or
  `rate(hip3_feed_malformed_payloads_total[5m]) > 0`: page or immediately
  investigate; these are loss or protocol signals, not normal load shedding.
- Any increase in `hip3_feed_unknown_symbols_total`: investigate as a genuine
  identity/registry failure. `hip3_feed_filtered_events_total` is expected
  filtering and is not an alert by itself; monitor it for universe changes but
  do not page solely on volume.
- Any new ClickHouse failure, queue drop, or dead-letter row: page for an
  enabled persistence sink. A dead letter may be intentionally created by a
  controlled replay test, but it must be tagged to that run and reconciled
  before clearing the alert.
- For an independently exported queue-depth signal, warn at `>=70%` of the
  configured queue capacity for 5 minutes and page at `>=85%` for 2 minutes.
  The current `/metrics` endpoint does not export queue depth, so these
  thresholds cannot currently be implemented from this endpoint alone; use
  loss counters/logs and the ClickHouse queries until a sidecar or exporter
  supplies the depth.

The health evaluator defaults to a 30-second event-age limit, zero pending
subscriptions, zero subscription rejections, and zero persistence/fanout
drops. Its journal queue-depth check is disabled by the default zero threshold,
and the process does not publish queue depth on `/metrics`; do not interpret a
healthy `health_snapshot` as proof of queue headroom.

### Retention and disk policy

The checked-in ClickHouse schema currently declares asynchronous MergeTree TTLs:

| Tables | TTL from event time |
| --- | ---: |
| `feed_events` | 180 days |
| `mids`, `asset_contexts`, `trades` | 365 days |
| `book_snapshots` | 90 days |
| `subscription_events`, `feed_status` | 180 days |

`instruments`, `journal_checkpoints`, and `journal_dead_letters` have no
application TTL. Checkpoints are small replacement rows (one current row per
stream), but dead letters are append-only and can grow without bound. The
on-disk journal also creates UTC-day directories and has no automatic
retention or deletion. Before production, the operator MUST record a journal
replay horizon and dead-letter retention owner, retain journal files at least
through that replay horizon, and delete/archive only after checkpoint and
dead-letter reconciliation. If a longer legal or incident-retention period is
required, it applies to both journal files and the corresponding ClickHouse
raw/typed data.

TTL deletion is asynchronous and `CREATE TABLE IF NOT EXISTS` does not retrofit
the TTL onto an already-existing table. During deployment, inspect each table's
effective `SHOW CREATE TABLE`/`system.tables` definition and record the result;
do not infer retention from this document alone. Monitor both the journal
filesystem and ClickHouse data volume: warn at 70% full, page at 85% full, and
page immediately for write failures or less than 10% free space. Disk alerts
must include the oldest journal day, dead-letter count/age, and the last
successful cleanup/reconciliation evidence.

Do not use TTL deletion as evidence that persistence is working. A live or
staging proof still needs raw/typed `event_id` joins plus checkpoint/dead-letter
accounting.


## Structured logs

Lifecycle and failure records are emitted as one JSON object per line to stderr.
Each record contains `level` and `event`; failure events include a bounded error
string and retry delay. Common events include `startup`, `metadata_ready`,
`tcp_listening`, `websocket_connect_failed`, `initial_subscription_failed`,
`websocket_closed`, `websocket_disconnected`, `metadata_refresh_failed`,
`shutdown_signal`, and `process_exit`. Existing human-readable TCP diagnostics
remain for compatibility. Log collection should parse the JSON records and avoid
recording environment values that may contain credentials.

## Shutdown and persistence evidence

On SIGINT the service closes intake, drains the bounded journal and ClickHouse
queues, and emits final sink statistics before `process_exit`. ClickHouse
events are sent in grouped JSONEachRow batches by destination table; a batch
failure is retried and then represented by failure/dead-letter accounting.
Accepted rows MUST be either durably written or explicitly accounted as failed,
dead-lettered, or dropped. A clean shutdown with unexplained raw/typed
reconciliation gaps is a failure even when `/readyz` was healthy.

The systemd stop deadline is `TimeoutStopSec=45s`. Acceptance evidence MUST
show the SIGINT timestamp, final `ClickHouseStats`/journal statistics, the
`process_exit` record, and a clean service exit before that deadline. A
SIGKILL, timeout, or missing final accounting is a failed deployment result.
`/readyz` proves startup and subscription convergence only; it is not shutdown
or persistence proof.

## systemd and Kubernetes

The supplied systemd unit binds the health listener to loopback and can be
scraped by a local Prometheus agent. Keep `HL_HEALTH_HOST=127.0.0.1` unless a
firewalled monitoring network is explicitly required. For Kubernetes, use
`/healthz` as the liveness probe and `/readyz` as the readiness probe; expose
port `6003` only through a restricted internal Service. A typical probe is:

```yaml
livenessProbe:
  httpGet: {path: /healthz, port: 6003}
readinessProbe:
  httpGet: {path: /readyz, port: 6003}
```

The feed TCP listener remains separately configured by `HL_FEED_HOST` and
`HL_FEED_PORT` (default `127.0.0.1:6002`). Never bind either listener to a
public interface without network policy and authentication at the perimeter.
