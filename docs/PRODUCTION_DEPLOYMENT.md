# Production deployment

This guide installs the public `hip3-feed` process as a systemd service. The
service only consumes public Hyperliquid market data and serves the feed API;
it has no OMS credentials and must not be used to submit private orders.

The supplied unit and environment example assume these paths:

| Item | Path or value |
| --- | --- |
| Release binary | `/opt/hip3/bin/hip3-feed` |
| Environment file | `/etc/hip3/hip3-feed.env` |
| Journal state | `/var/lib/hip3-feed/journal` |
| Ephemeral systemd runtime directory | `/run/hip3-feed` |
| Feed TCP API | `127.0.0.1:6002` |
| Health/metrics HTTP API | `127.0.0.1:6003` |

The health listener serves `GET /metrics`, `GET /healthz`, and `GET /readyz`.
Keep both listeners on loopback unless an authenticated, trusted network
boundary is provided by the operator.

## Prepare the host

Build the release on the build host, run the repository's required validation
there, and copy only the resulting binary to the production host. Do not copy
`.env` files containing secrets.

On the production host, create the dedicated account and application layout:

```sh
sudo groupadd --system hip3 2>/dev/null || true
sudo useradd --system --gid hip3 --home-dir /var/lib/hip3-feed \
  --create-home --shell /usr/sbin/nologin hip3 2>/dev/null || true
sudo install -d -o root -g root -m 0755 /opt/hip3/bin
sudo install -d -o root -g root -m 0755 /etc/hip3
sudo install -d -o hip3 -g hip3 -m 0750 /var/lib/hip3-feed/journal
sudo install -d -o hip3 -g hip3 -m 0750 /run/hip3-feed
```

`StateDirectory=hip3-feed` and `RuntimeDirectory=hip3-feed` in the unit also
create and own `/var/lib/hip3-feed` and `/run/hip3-feed` before the process
starts. The explicit `install` commands above make the ownership assumption
visible during provisioning and are useful on hosts where the service has not
yet been started. The journal writer creates its UTC-day subdirectories below
`HL_JOURNAL_DIR`; it does not need a privileged pre-start hook.

Install the binary and deployment files:

```sh
sudo install -o root -g root -m 0755 target/release/hip3-feed /opt/hip3/bin/hip3-feed
sudo install -o root -g root -m 0644 deploy/hip3-feed.service \
  /etc/systemd/system/hip3-feed.service
sudo install -o root -g hip3 -m 0640 deploy/hip3-feed.env.example \
  /etc/hip3/hip3-feed.env
sudo install -d -o root -g root -m 0755 /opt/hip3/docs
sudo install -o root -g root -m 0644 docs/PRODUCTION_DEPLOYMENT.md \
  /opt/hip3/docs/PRODUCTION_DEPLOYMENT.md
```

Edit `/etc/hip3/hip3-feed.env` on the host. At minimum, verify
`HL_NETWORK`, `HL_FEED_LIVE=true`, the two loopback listeners,
`HL_JOURNAL_DIR=/var/lib/hip3-feed/journal`, and the ClickHouse settings if
persistence is enabled. The checked-in example has safe defaults and contains
no secret values.

## Secrets and ClickHouse

ClickHouse is disabled when `CLICKHOUSE_HOST` is unset; do not define it as
an empty value because the feed treats a present empty host as invalid. When
enabled, `CLICKHOUSE_HOST` accepts a host, `host:port`, or an HTTP(S) URL;
`CLICKHOUSE_PORT` defaults to `8123`, and `CLICKHOUSE_DATABASE` defaults to
`hyperliquid`. The database name must be created/usable by the configured
ClickHouse account. Use the HTTP endpoint, not an undocumented native-only
port, for this service.

There are two supported ways to inject a password without putting it in git:

1. Put `CLICKHOUSE_PASSWORD=...` in the root-owned file
   `/etc/hip3/hip3-feed.env`, with mode `0640` and group `hip3` as shown above.
   Treat that file as a secret, restrict backups and configuration-management
   logs, and never paste its contents into `systemctl show` output.
2. Prefer a systemd credential for hosts that already manage credentials that
   way. Store an env-format credential outside the repository, for example
   `/etc/hip3/credentials/clickhouse.env` containing only
   `CLICKHOUSE_PASSWORD=...`, then add a drop-in:

   ```sh
   sudo install -d -o root -g root -m 0750 /etc/hip3/credentials
   sudo chmod 0600 /etc/hip3/credentials/clickhouse.env
   sudo systemctl edit hip3-feed
   ```

   Add:

   ```ini
   [Service]
   LoadCredential=clickhouse.env:/etc/hip3/credentials/clickhouse.env
   ```

   The unit's optional `EnvironmentFile=-%d/clickhouse.env` reads that
   credential from systemd's per-service credential directory. Keep the
   credential file in env-assignment format, not a bare password. The
   credential is available only to this service and is not part of the unit,
   binary arguments, or repository.

Do not set a real password in `deploy/hip3-feed.env.example`, a command line,
or a world-readable file. Do not enable ClickHouse merely to test the feed
unless the target database and account are authorized for the deployment.

## Enable and verify

Reload unit files, validate the unit, and start it:

```sh
sudo systemd-analyze verify /etc/systemd/system/hip3-feed.service
sudo systemctl daemon-reload
sudo systemctl enable --now hip3-feed.service
sudo systemctl status --no-pager hip3-feed.service
```

The unit restarts failures with a five-second delay and allows at most five
starts in five minutes. This prevents a bad release or unavailable upstream
from creating a restart storm. A start-limit failure is not a health result;
inspect the first failure before clearing it:

```sh
sudo systemctl show hip3-feed.service \
  -p User -p Group -p ExecStart -p EnvironmentFiles \
  -p StateDirectory -p RuntimeDirectory -p ReadWritePaths \
  -p Restart -p RestartUSec -p StartLimitIntervalUSec -p StartLimitBurst \
  -p TimeoutStopUSec -p LimitNOFILE -p LimitCORE -p TasksMax \
  -p CapabilityBoundingSet -p ProtectProc -p ProcSubset \
  -p RestrictAddressFamilies
sudo journalctl -u hip3-feed.service -b --no-pager -n 200
sudo systemctl reset-failed hip3-feed.service   # only after fixing the cause
sudo systemctl restart hip3-feed.service
```

### Startup and service hardening

The unit is `Type=simple`: systemd considers the service started after the
binary is spawned; it does not wait for metadata discovery, ClickHouse
connection/replay, or the feed listener. The process binds the health listener
first, then performs those startup checks. A successful `systemctl start` is
therefore not a readiness result. Poll `/readyz` until it returns success, and
inspect the service journal if it remains unsuccessful. No explicit finite
`TimeoutStartSec` is set; with `Type=simple`, the manager's default start
timeout covers process handoff rather than metadata or readiness and is not a
readiness deadline. An upstream or persistence operation may legitimately take
longer than a fixed activation deadline. Shutdown is bounded by
`TimeoutStopSec=45s`: systemd sends `SIGINT` first so journal and persistence
writers can flush before the stop deadline.

The unit's hardening is deliberately limited to the feed's documented
filesystem and network behavior:

* `NoNewPrivileges=true`, an empty `CapabilityBoundingSet`, and empty
  `AmbientCapabilities` prevent privilege gain. `LimitNOFILE=65536`,
  `LimitNPROC=512`, `TasksMax=512`, and `LimitCORE=0` bound resources; the
  `0027` umask avoids group/world-writable files.
* `ProtectSystem=strict` makes the host filesystem read-only except for
  `/var/lib/hip3-feed` in `ReadWritePaths`. `StateDirectory=hip3-feed` and
  `RuntimeDirectory=hip3-feed` provide the writable state and runtime paths
  listed above. The binary, working directory, deployment environment, and
  optional credential file are read-only inputs. Standard output and error
  still go to the system journal.
* `PrivateTmp`, `PrivateDevices`, `ProtectHome`, `ProtectProc=invisible`, and
  `ProcSubset=pid` hide unrelated temporary files, devices, home directories,
  and host process/kernel information. Kernel tunables/modules/logs/clock,
  control groups, and hostname are protected; SUID/SGID transitions,
  realtime scheduling, namespace creation, personality changes, and writable
  executable mappings are restricted.
* `SystemCallArchitectures=native` and
  `RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6` retain Unix sockets,
  IPv4/IPv6 DNS and HTTP/WebSocket connections, and the two configured local
  listeners while rejecting unrelated address families.

The unit intentionally does not use `PrivateNetwork` or `IPAddressDeny`:
the process must reach public upstream HTTP/WebSocket endpoints and serve its
local TCP and health listeners. It also omits `SystemCallFilter` because a
prematurely narrow syscall allow-list can break the Rust async runtime,
resolver, or TLS backend across supported hosts. `PrivateUsers` is omitted
because user namespaces can change the ownership/credential behavior of the
systemd-managed state and credential paths; the dedicated `hip3` account and
capability bounding already provide the required privilege boundary. Do not
remove the allowed address families or writable state path without testing
the corresponding runtime behavior.

`ProtectProc`, `ProcSubset`, and `%d` credential-directory expansion require a
systemd version that supports those directives; run `systemd-analyze verify`
on the target host before enabling the unit.

Required writable paths remain `/var/lib/hip3-feed/journal` for UTC-day
journal files and `/var/lib/hip3-feed` for replay checkpoints. The managed
`/run/hip3-feed` directory is available for runtime artifacts even though the
current binary does not require one. Moving either `HL_JOURNAL_DIR` or a
future runtime artifact elsewhere requires a unit drop-in/update to
`ReadWritePaths`, ownership provisioning, and this guide.

Confirm the listeners and the endpoint split:

```sh
sudo ss -ltnp | grep -E ':6002|:6003'
curl --fail --silent --show-error http://127.0.0.1:6003/healthz
curl --fail --silent --show-error http://127.0.0.1:6003/readyz
curl --fail --silent --show-error http://127.0.0.1:6003/metrics
```

`/healthz` indicates that the process is alive. `/readyz` remains unsuccessful
during startup and becomes successful only when the feed's metadata and
subscription state satisfy its readiness checks; use it for local service
validation, not as proof that every downstream consumer is healthy. Metrics
and structured lifecycle/failure logs are described in
`docs/OBSERVABILITY.md`.

Check that the journal is writable by the service account and that the host
filesystem remains protected:

```sh
sudo -u hip3 test -w /var/lib/hip3-feed/journal
sudo systemctl show hip3-feed.service -p ProtectSystem -p ReadWritePaths
sudo journalctl -u hip3-feed.service -f
```

With `ProtectSystem=strict`, the service filesystem is read-only except for
`/var/lib/hip3-feed` (and systemd's managed runtime directory). Do not move
`HL_JOURNAL_DIR` to another path without adding that path to `ReadWritePaths`
and updating the ownership setup and this guide.

## Upgrade

Keep the current binary and journal until the replacement has passed the
post-start checks. A simple same-host upgrade is:

```sh
sudo cp -a /opt/hip3/bin/hip3-feed /opt/hip3/bin/hip3-feed.previous
sudo install -o root -g root -m 0755 target/release/hip3-feed /opt/hip3/bin/hip3-feed
sudo systemctl daemon-reload
sudo systemctl restart hip3-feed.service
sudo systemctl status --no-pager hip3-feed.service
curl --fail --silent --show-error http://127.0.0.1:6003/healthz
curl --fail --silent --show-error http://127.0.0.1:6003/readyz
```

Do not delete or recreate `/var/lib/hip3-feed` during an upgrade. Existing
journal frames and ClickHouse replay checkpoints are deployment state.
`TimeoutStopSec=45s` and `SIGINT` give the process time to flush and shut down
its journal and persistence writers gracefully.

## Rollback

If the replacement fails startup, readiness, or persistence checks, preserve
its logs and restore the last known-good binary. This rollback does not remove
journal state:

```sh
sudo systemctl stop hip3-feed.service
sudo mv /opt/hip3/bin/hip3-feed /opt/hip3/bin/hip3-feed.failed
sudo mv /opt/hip3/bin/hip3-feed.previous /opt/hip3/bin/hip3-feed
sudo chown root:root /opt/hip3/bin/hip3-feed
sudo chmod 0755 /opt/hip3/bin/hip3-feed
sudo systemctl start hip3-feed.service
sudo systemctl status --no-pager hip3-feed.service
sudo journalctl -u hip3-feed.service -b --no-pager -n 200
```

If the service reached the start limit, correct the cause, run
`systemctl reset-failed hip3-feed.service`, and start it once. Never roll back
by deleting the journal or by replacing the environment file with a copy that
contains an untracked password. If a schema/data migration is not backward
compatible, follow the ClickHouse migration owner’s separately documented
procedure; this deployment rollback only restores the feed executable and
keeps durable state intact.
