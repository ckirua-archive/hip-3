# Feed observability

The `hip3-feed` process exposes a small, dependency-free HTTP listener for
Prometheus and health probes. It does not change the public TCP feed protocol.

## Binding and endpoints

The listener is controlled by:

- `HL_HEALTH_HOST` (alias `HIP3_HEALTH_HOST`), default `127.0.0.1`
- `HL_HEALTH_PORT` (alias `HIP3_HEALTH_PORT`), default `6003`

The default loopback bind is intentional: metrics and operational state are not
publicly exposed unless an operator explicitly chooses a non-loopback address.
Do not put credentials or access tokens in these variables. The listener serves:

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
| `unknown_symbols_total` | counter | Frames ignored because their symbol is unknown |
| `malformed_payloads_total` | counter | Decode/normalization failures |
| `subscription_acks_total` | counter | Subscription acknowledgements |
| `subscription_rejects_total` | counter | Rejected subscription responses |
| `subscription_pending` | gauge | Subscriptions currently awaiting acknowledgement |
| `reconnects_total` | counter | Independent websocket reconnects |
| `event_age_ms` / `max_event_age_ms` | gauge | Current and lifetime maximum observed event age |
| `journal_queue_drops_total` | counter | Persistence queue drops |
| `journal_writes_total` | counter | Journal writes (when reported by a sink) |
| `fanout_drops_total` | counter | TCP fanout drops |
| `fanout_lag_ms` / `max_fanout_lag_ms` | gauge | Current and lifetime maximum fanout lag |
| `liveness` | gauge | Always `1` while the probe server is accepting requests |
| `ready` | gauge | `1` when `/readyz` is successful |
| `metadata_ready` | gauge | Initial/last metadata discovery succeeded |
| `subscriptions_ready` | gauge | All desired subscriptions have acknowledgements |
| `health_snapshot` | gauge | Synchronous feed health evaluator result (`1` healthy) |

Recommended alerts (adjust for the market and deployment profile):

- `hip3_feed_ready == 0` for 2 minutes: page; inspect `/readyz` reasons.
- `rate(hip3_feed_reconnects_total[5m]) > 0.1`: warning; sustained reconnects
  indicate transport instability.
- `hip3_feed_event_age_ms > 30000` for 2 minutes: page for stale feed data.
- `rate(hip3_feed_malformed_payloads_total[5m]) > 0`: warning and investigate
  protocol changes.
- Any increase in `journal_queue_drops_total` or `fanout_drops_total`: page for
  data loss/backpressure.

The health evaluator defaults to a 30-second event-age limit, zero pending
subscriptions, zero subscription rejections, and zero persistence/fanout drops.
Those defaults match the readiness alert thresholds above.

## Structured logs

Lifecycle and failure records are emitted as one JSON object per line to stderr.
Each record contains `level` and `event`; failure events include a bounded error
string and retry delay. Common events include `startup`, `metadata_ready`,
`tcp_listening`, `websocket_connect_failed`, `initial_subscription_failed`,
`websocket_closed`, `websocket_disconnected`, `metadata_refresh_failed`,
`shutdown_signal`, and `process_exit`. Existing human-readable TCP diagnostics
remain for compatibility. Log collection should parse the JSON records and avoid
recording environment values that may contain credentials.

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
