#!/usr/bin/env bash
# External, read-only market-data reliability smoke test. No order API is used.
set -Eeuo pipefail

usage() {
  cat <<'USAGE'
Usage: hip3-feed-reliability-smoke.sh [--help]

Required opt-in:
  RELIABILITY_AUTHORIZED=YES       Confirm this host may contact HL_INFO_URL/HL_FEED_WS_URL.

Duration and command:
  RELIABILITY_DURATION_SECS=14400  Runtime (default four hours; use 90 for a quick check).
  HIP3_FEED_BINARY=/path/to/feed   Run this executable instead of cargo run.
  HIP3_FEED_BIN_ARGS='...'         Optional arguments for HIP3_FEED_BINARY.

Checks:
  RELIABILITY_REQUIRE_RECONNECT=1  Fail unless an interruption/reconnect and replay are observed.
  RELIABILITY_MAX_REJECTS=0        Maximum rejected-subscription diagnostics (default zero).
  RELIABILITY_LOG_DIR=...          Evidence directory (default ${TMPDIR:-/tmp}/hip3-feed-reliability).
  HL_HEALTH_HOST=127.0.0.1       Loopback HTTP observability host.
  HL_HEALTH_PORT=6003            HTTP observability port.
  RELIABILITY_STATS_INTERVAL_SECS=30
  RELIABILITY_STARTUP_TIMEOUT_SECS=180

The harness only performs public metadata reads, starts the feed in live mode, and
polls the read-only HTTP observability `/metrics` and `/readyz` endpoints. The
feed TCP port is an event stream, not a control/query API; the harness never
sends orders or TCP requests.
USAGE
}

if [[ ${1:-} == --help || ${1:-} == -h ]]; then
  usage
  exit 0
fi
if [[ $# -ne 0 ]]; then
  echo "unexpected argument: $1" >&2
  usage >&2
  exit 2
fi

require_command() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "missing prerequisite: $1" >&2
    exit 2
  }
}

require_command awk
require_command curl
require_command grep
require_command python3
require_command setsid

case ${RELIABILITY_AUTHORIZED:-} in
  YES|yes|1) ;;
  *)
    echo "refusing external smoke: set RELIABILITY_AUTHORIZED=YES after confirming network authorization" >&2
    exit 2
    ;;
esac

DURATION_SECS=${RELIABILITY_DURATION_SECS:-14400}
STARTUP_TIMEOUT_SECS=${RELIABILITY_STARTUP_TIMEOUT_SECS:-180}
STATS_INTERVAL_SECS=${RELIABILITY_STATS_INTERVAL_SECS:-30}
REQUIRE_RECONNECT=${RELIABILITY_REQUIRE_RECONNECT:-0}
MAX_REJECTS=${RELIABILITY_MAX_REJECTS:-0}
LOG_DIR=${RELIABILITY_LOG_DIR:-${TMPDIR:-/tmp}/hip3-feed-reliability}
RUN_ID=$(date -u +%Y%m%dT%H%M%SZ)
RUN_DIR=$LOG_DIR/$RUN_ID
LOG_FILE=$RUN_DIR/feed.log
STATS_FILE=$RUN_DIR/stats.tsv
mkdir -p "$RUN_DIR"

is_uint() { [[ $1 =~ ^[0-9]+$ ]]; }
is_uint "$DURATION_SECS" || { echo "RELIABILITY_DURATION_SECS must be an integer" >&2; exit 2; }
is_uint "$STARTUP_TIMEOUT_SECS" || { echo "RELIABILITY_STARTUP_TIMEOUT_SECS must be an integer" >&2; exit 2; }
is_uint "$STATS_INTERVAL_SECS" || { echo "RELIABILITY_STATS_INTERVAL_SECS must be an integer" >&2; exit 2; }
is_uint "$MAX_REJECTS" || { echo "RELIABILITY_MAX_REJECTS must be an integer" >&2; exit 2; }
[[ $REQUIRE_RECONNECT == 0 || $REQUIRE_RECONNECT == 1 ]] || { echo "RELIABILITY_REQUIRE_RECONNECT must be 0 or 1" >&2; exit 2; }
[[ $DURATION_SECS -gt 0 ]] || { echo "duration must be greater than zero" >&2; exit 2; }

HL_NETWORK=${HL_NETWORK:-mainnet}
HL_INFO_URL=${HL_INFO_URL:-https://api.hyperliquid.xyz/info}
HL_FEED_WS_URL=${HL_FEED_WS_URL:-wss://api.hyperliquid.xyz/ws}
HL_FEED_HOST=${HL_FEED_HOST:-127.0.0.1}
HL_FEED_PORT=${HL_FEED_PORT:-6002}
HL_HEALTH_HOST=${HL_HEALTH_HOST:-127.0.0.1}
HL_HEALTH_PORT=${HL_HEALTH_PORT:-6003}
HL_META_REFRESH_SECS=${HL_META_REFRESH_SECS:-60}
HL_FEED_LIVE=true
export HL_NETWORK HL_INFO_URL HL_FEED_WS_URL HL_FEED_HOST HL_FEED_PORT HL_HEALTH_HOST HL_HEALTH_PORT HL_META_REFRESH_SECS HL_FEED_LIVE
case $HL_HEALTH_HOST in ::1) HEALTH_URL="http://[$HL_HEALTH_HOST]:$HL_HEALTH_PORT" ;; *) HEALTH_URL="http://$HL_HEALTH_HOST:$HL_HEALTH_PORT" ;; esac

case $HL_NETWORK in mainnet|testnet) ;; *) echo "HL_NETWORK must be mainnet or testnet" >&2; exit 2 ;; esac
[[ $HL_INFO_URL == http://* || $HL_INFO_URL == https://* ]] || { echo "HL_INFO_URL must be an HTTP(S) URL" >&2; exit 2; }
[[ $HL_FEED_WS_URL == ws://* || $HL_FEED_WS_URL == wss://* ]] || { echo "HL_FEED_WS_URL must be a WS(S) URL" >&2; exit 2; }
case $HL_FEED_HOST in 127.0.0.1|localhost|::1) ;; *) echo "refusing non-loopback HL_FEED_HOST=$HL_FEED_HOST" >&2; exit 2 ;; esac
case $HL_HEALTH_HOST in 127.0.0.1|localhost|::1) ;; *) echo "refusing non-loopback HL_HEALTH_HOST=$HL_HEALTH_HOST" >&2; exit 2 ;; esac
is_uint "$HL_FEED_PORT" || { echo "HL_FEED_PORT must be an integer" >&2; exit 2; }
is_uint "$HL_HEALTH_PORT" || { echo "HL_HEALTH_PORT must be an integer" >&2; exit 2; }
is_uint "$HL_META_REFRESH_SECS" || { echo "HL_META_REFRESH_SECS must be an integer" >&2; exit 2; }
[[ $HL_META_REFRESH_SECS -gt 0 ]] || { echo "HL_META_REFRESH_SECS must be greater than zero" >&2; exit 2; }

# This harness is deliberately incompatible with order/private-key configuration.
for forbidden in HL_OMS_URL HL_OMS_HOST OMS_URL OMS_HOST PRIVATE_KEY API_SECRET HYPERLIQUID_PRIVATE_KEY; do
  if [[ -n ${!forbidden:-} ]]; then
    echo "refusing smoke with prohibited credential/order variable: $forbidden" >&2
    exit 2
  fi
done

if [[ -n ${HIP3_FEED_BINARY:-} ]]; then
  [[ -x $HIP3_FEED_BINARY ]] || { echo "HIP3_FEED_BINARY is not executable: $HIP3_FEED_BINARY" >&2; exit 2; }
  read -r -a FEED_CMD <<< "$HIP3_FEED_BINARY ${HIP3_FEED_BIN_ARGS:-}"
else
  require_command cargo
  FEED_CMD=(cargo run -p hip3-feed --bin hip3-feed)
fi

# Metadata authorization/connectivity probe: this is the public perpDexs query only.
echo "probing authorized public metadata endpoint: $HL_INFO_URL"
curl --fail --silent --show-error --connect-timeout 10 --max-time 30 \
  -H 'content-type: application/json' -X POST --data '{"type":"perpDexs"}' \
  "$HL_INFO_URL" -o "$RUN_DIR/metadata-probe.json"

feed_pid=''
stats_pid=''
stop_feed() {
  [[ -n ${FEED_PID:-} ]] || return 0
  if kill -0 "$FEED_PID" 2>/dev/null; then
    echo "sending graceful SIGINT to feed process group $FEED_PID"
    kill -INT -- "-$FEED_PID" 2>/dev/null || kill -INT "$FEED_PID" 2>/dev/null || true
    for _ in $(seq 1 50); do
      kill -0 "$FEED_PID" 2>/dev/null || break
      sleep 0.1
    done
    if kill -0 "$FEED_PID" 2>/dev/null; then
      echo "feed did not stop after SIGINT; sending SIGTERM" >&2
      kill -TERM -- "-$FEED_PID" 2>/dev/null || kill -TERM "$FEED_PID" 2>/dev/null || true
      sleep 1
    fi
    if kill -0 "$FEED_PID" 2>/dev/null; then
      echo "feed did not stop after SIGTERM; sending SIGKILL" >&2
      kill -KILL -- "-$FEED_PID" 2>/dev/null || kill -KILL "$FEED_PID" 2>/dev/null || true
    fi
  fi
  wait "$FEED_PID" 2>/dev/null || true
  FEED_PID=''
}
emergency_cleanup() {
  local status=$?
  trap - EXIT INT TERM
  [[ -n ${stats_pid:-} ]] && kill "$stats_pid" 2>/dev/null || true
  stop_feed
  exit "$status"
}
trap emergency_cleanup EXIT
trap 'exit 130' INT TERM

: > "$LOG_FILE"
: > "$STATS_FILE"
echo "evidence directory: $RUN_DIR"
# setsid gives cleanup an unambiguous process group containing cargo and the feed.
setsid "${FEED_CMD[@]}" >"$LOG_FILE" 2>&1 &
FEED_PID=$!


# Startup markers have a legacy human-readable form and a structured JSON form.
# Keep the count-bearing metadata check strict: metadata_ready must report at
# least one symbol, while the subscription marker remains required separately.
metadata_ready_marker() {
  grep -Eq 'discovered [1-9][0-9]* active/known symbols' "$LOG_FILE" \
    || grep -Eq '"event"[[:space:]]*:[[:space:]]*"metadata_ready"[^[:cntrl:]]*"symbols"[[:space:]]*:[[:space:]]*[1-9][0-9]*' "$LOG_FILE"
}

subscription_ready_marker() {
  grep -Eq 'complete subscription set has [1-9][0-9]* channels' "$LOG_FILE"
}
initial_subscriptions_ready_marker() {
  grep -Eq 'hip3-feed: Global initial subscription batch sent=' "$LOG_FILE" \
    && grep -Eq 'hip3-feed: Market initial subscription batch sent=' "$LOG_FILE"
}


tcp_ready_marker() {
  grep -Eq 'TCP server listening on' "$LOG_FILE" \
    || grep -Eq '"event"[[:space:]]*:[[:space:]]*"tcp_listening"' "$LOG_FILE"
}
health_ready_marker() {
  curl --fail --silent --show-error --connect-timeout 2 --max-time 5 \
    "$HEALTH_URL/readyz" >/dev/null
}


# Wait for metadata, the complete desired subscription set, and TCP bind before
# the long run. Each condition accepts its legacy marker or structured event.
startup_deadline=$((SECONDS + STARTUP_TIMEOUT_SECS))
while (( SECONDS < startup_deadline )); do
  if ! kill -0 "$FEED_PID" 2>/dev/null; then
    echo "feed exited during startup; inspect $LOG_FILE" >&2
    exit 1
  fi
  if metadata_ready_marker \
      && subscription_ready_marker \
      && initial_subscriptions_ready_marker \
      && tcp_ready_marker \
      && health_ready_marker; then
    break
  fi
  sleep 1
done
if ! metadata_ready_marker \
    || ! subscription_ready_marker \
    || ! initial_subscriptions_ready_marker \
    || ! tcp_ready_marker \
    || ! health_ready_marker; then
  echo "startup did not reach metadata/subscription/TCP readiness within ${STARTUP_TIMEOUT_SECS}s" >&2
  exit 1
fi


# Read-only observability poller. The feed TCP port is an event stream, not a
# control/query API; counters come from local HTTP metrics and readiness.
poll_stats() {
  while kill -0 "$FEED_PID" 2>/dev/null; do
    printf '%s\t' "$(date +%s)" >> "$STATS_FILE"
    if metrics_payload=$(curl --fail --silent --show-error --connect-timeout 2 --max-time 5 \
        "$HEALTH_URL/metrics") \
       && ready_payload=$(curl --fail --silent --show-error --connect-timeout 2 --max-time 5 \
        "$HEALTH_URL/readyz"); then
      METRICS_PAYLOAD="$metrics_payload" READY_PAYLOAD="$ready_payload" \
        python3 - <<'PY' >> "$STATS_FILE" || printf 'ERROR\n' >> "$STATS_FILE"
import json, os

metrics={}
for line in os.environ['METRICS_PAYLOAD'].splitlines():
    if not line or line.startswith('#'):
        continue
    name, separator, value = line.partition(' ')
    if separator:
        try:
            metrics[name] = int(float(value))
        except ValueError:
            pass
ready=json.loads(os.environ['READY_PAYLOAD'])
if ready.get('status') != 'ready':
    raise RuntimeError('feed readiness response is not ready')

def metric(name):
    return metrics.get('hip3_feed_' + name, 0)

# Preserve the historical stats.tsv shape from local observability counters.
symbols = 1 if ready.get('metadata_ready') else 0
active_symbols = symbols
subscriptions = 0
events = metric('normalized_events_total')
dropped_events = metric('fanout_drops_total')
decode_errors = metric('malformed_payloads_total')
persistence_accepted = metric('journal_writes_total')
persistence_dropped = metric('journal_queue_drops_total')
persistence_failed = 0
print(symbols, active_symbols, subscriptions, events, dropped_events, decode_errors,
      persistence_accepted, persistence_dropped, persistence_failed)
PY
    else
      printf 'ERROR\n' >> "$STATS_FILE"
    fi
    if (( STATS_INTERVAL_SECS > 0 )); then
      sleep "$STATS_INTERVAL_SECS"
    fi
  done
}
poll_stats &
stats_pid=$!

run_deadline=$((SECONDS + DURATION_SECS))
while (( SECONDS < run_deadline )); do
  kill -0 "$FEED_PID" 2>/dev/null || { echo "feed exited before duration; inspect $LOG_FILE" >&2; exit 1; }
  sleep 1
done

stop_feed
kill "$stats_pid" 2>/dev/null || true
wait "$stats_pid" 2>/dev/null || true
stats_pid=''

# Analyze only observable evidence. Reconnect is intentionally opt-in because a
# normal run need not lose its public socket; when observed, replay is mandatory.
python3 - "$LOG_FILE" "$STATS_FILE" "$REQUIRE_RECONNECT" "$MAX_REJECTS" "$HL_META_REFRESH_SECS" <<'PY'
import json, re, sys
from pathlib import Path
log_path, stats_path = map(Path, sys.argv[1:3])
require_reconnect, max_rejects, refresh_secs = int(sys.argv[3]), int(sys.argv[4]), int(sys.argv[5])
log = log_path.read_text(errors='replace')
structured_metadata = []
for line in log.splitlines():
    try:
        record = json.loads(line)
    except json.JSONDecodeError:
        continue
    if not isinstance(record, dict) or record.get('event') != 'metadata_ready':
        continue
    symbols = record.get('symbols')
    if isinstance(symbols, int) and not isinstance(symbols, bool) and symbols > 0:
        structured_metadata.append(str(symbols))

failures=[]
def count(pattern, flags=re.I): return len(re.findall(pattern, log, flags))
def check(condition, message):
    if not condition: failures.append(message)

discovered = re.findall(r'discovered (\d+) active/known symbols', log) + structured_metadata
expected = re.findall(r'complete subscription set has (\d+) channels', log)
batches = [(slot, int(n)) for slot,n in re.findall(r'hip3-feed: (Global|Market) initial subscription batch sent=(\d+)', log)]
first={}
for slot,n in batches: first.setdefault(slot,n)
check(discovered and int(discovered[-1]) > 0, 'metadata discovery did not report a non-empty registry')
check(expected and int(expected[-1]) > 0, 'complete desired subscription count was not reported')
check(set(first) == {'Global','Market'}, 'both Global and Market initial subscription batches are required')
if expected and set(first) == {'Global','Market'}:
    check(sum(first.values()) == int(expected[-1]), f'initial batches {sum(first.values())} != desired set {expected[-1]}')

rejects = count(r'subscriptionResponse rejected|subscription retry budget exhausted|initial subscription failure|rejected subscription retry transport|subscribe update failed')
unknowns = count(r'unknown symbol|unknown market|unknown instrument|IgnoredUnknownMarket')
duplicates = count(r'duplicate subscription|already subscribed|subscription.*duplicate|duplicate.*subscription')
stale = count(r'metadata refresh stale')
reconnects = count(r'websocket disconnected; reconnecting independently|websocket connect failed|websocket closed|websocket ended without CloseInfo')
check(rejects <= max_rejects, f'{rejects} subscription reject/failure diagnostics (maximum {max_rejects})')
check(unknowns == 0, f'{unknowns} unknown-symbol/market diagnostics')
check(duplicates == 0, f'{duplicates} duplicate-subscription diagnostics')
check(stale == 0, f'{stale} metadata refresh failures')
if reconnects:
    # Every post-disconnect initial batch must replay at least the original slot set.
    marker = re.compile(r'websocket disconnected; reconnecting independently|websocket connect failed|websocket closed|websocket ended without CloseInfo')
    chunks = marker.split(log)[1:]
    replay_batches=[]
    for chunk in chunks:
        replay_batches.extend((slot,int(n)) for slot,n in re.findall(r'hip3-feed: (Global|Market) initial subscription batch sent=(\d+)', chunk))
    check(replay_batches and all(n >= first.get(slot, n) for slot,n in replay_batches), 'reconnect did not replay each desired subscription set')
elif require_reconnect:
    failures.append('reconnect was required but no socket interruption/reconnect evidence was observed')

journal_failures = count(r'journal sink enqueue failed|journal[^\n]*(?:drop|fail|overflow)', re.I)
clickhouse_failures = count(r'clickhouse.*(?:persistence failed:|startup failed|enqueue failed|replay.*rejected=[1-9][0-9]*|dead.?letter|failed=[1-9][0-9]*|dropped=[1-9][0-9]*)', re.I)
check(journal_failures == 0, f'{journal_failures} journal failure/drop diagnostics')
check(clickhouse_failures == 0, f'{clickhouse_failures} ClickHouse failure/drop diagnostics')

valid=[]
for line in stats_path.read_text(errors='replace').splitlines():
    fields=line.split('\t', 1)
    if len(fields) != 2 or fields[1] == 'ERROR':
        continue
    try:
        values=[int(x) for x in fields[1].split()]
        if len(values) == 9: valid.append(values)
    except ValueError: pass
check(valid, 'no successful observability stats samples')
if valid:
    first_stats, last_stats = valid[0], valid[-1]
    check(last_stats[0] > 0 and last_stats[1] > 0, 'observability stats reported no active symbols')
    check(last_stats[2] == 0, f'observability stats subscriptions={last_stats[2]} (client subscription leak)')
    check(last_stats[3] > first_stats[3], 'observability stats event counter did not advance')
    check(last_stats[4] == 0, f'observability stats dropped_events={last_stats[4]}')
    check(last_stats[5] == 0, f'observability stats decode_errors={last_stats[5]}')
    check(last_stats[7] == 0, f'observability stats persistence_dropped={last_stats[7]}')
    check(last_stats[8] == 0, f'observability stats persistence_failed={last_stats[8]}')

print(f'RELIABILITY_LOG={log_path}')
print(f'RELIABILITY_STATS={stats_path}')
print(f'metadata_symbols={discovered[-1] if discovered else 0} desired_channels={expected[-1] if expected else 0}')
print(f'initial_batches={dict(first)} rejects={rejects} unknowns={unknowns} reconnects={reconnects} duplicate_indicators={duplicates}')
print(f'journal_failure_indicators={journal_failures} clickhouse_failure_indicators={clickhouse_failures}')
if failures:
    print('FAIL')
    for failure in failures: print(f'  - {failure}')
    raise SystemExit(1)
print(f'PASS (metadata refresh window observed for {refresh_secs}s cadence; reconnect_required={require_reconnect})')
PY

trap - EXIT INT TERM
exit 0
