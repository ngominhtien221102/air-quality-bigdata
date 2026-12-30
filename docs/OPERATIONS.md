# Monitoring and backup

## Set up

1. Copy the lines you need from `.env.ops.example` into `.env`.
2. Start the stack as usual: `docker compose up -d`. Monitoring starts with the `serving` and `all` profiles.
3. Open Kibana (http://localhost:5601), then Dashboards, then **Air Quality - Operations**.
4. Create the backup folder, then run the first backup and check that it can be restored:

```powershell
python backup/backup.py run
python backup/backup.py drill
powershell -ExecutionPolicy Bypass -File backup\register-schedule.ps1 -At 20:00
```

### Settings

`.env.ops.example` holds the defaults. These need an explanation:

| Setting | Meaning |
|---|---|
| `COMPOSE_FILE` | Loads both compose files. Windows separates the names with `;`, Linux and macOS with `:` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Where Python scripts on this computer send their metrics |
| `OTEL_POSTGRES` | `on` also watches PostgreSQL, using the `PG_*` values |
| `MONITOR_SERVICES` | Containers that must always answer. Shorten it if you start only some profiles |
| `TELEGRAM_*` | Create a bot with @BotFather, send it a message, then read your chat ID from `getUpdates` |
| `SMTP_*` | Email with STARTTLS. Gmail needs an app password |
| `BACKUP_REPOSITORY` | An existing folder (`E:/aq-backup`), S3 (`s3:https://<endpoint>/<bucket>` plus the `AWS_` keys) or rclone (`rclone:<remote>:<folder>` plus `backup/rclone/rclone.conf`) |
| `RESTIC_PASSWORD` | Encrypts the backups. Keep a copy elsewhere: without it they cannot be read |

To remove the daily backup from Windows: `Unregister-ScheduledTask -TaskName "AirQuality backup"`.

## Monitoring

```
Kafka, Spark, Elasticsearch, Docker, PostgreSQL, web checks                 ─┐
Speed layer, live fetcher, batch jobs, backup (OTLP)                         ├─> OTel Collector ─> Elasticsearch ─> Kibana
ops-monitor: HDFS, disk space, station data age, container logs (OTLP)       ─┘                          │
                                              Telegram / email <─ ops-monitor (rules) <─────────────────┘
```

| Piece | File |
|---|---|
| Collector settings | `monitoring/collector/collector.yaml` |
| Probes, rules and warnings | `monitoring/monitor.py` |
| Warnings and errors from container logs | `monitoring/container_logs.py`, through the Docker API |
| Dashboard | `monitoring/kibana/build_dashboard.py` writes `dashboard.ndjson` |
| Sending metrics from Python | `spark/jobs/otel_lite.py` (standard library; the Spark image has no OpenTelemetry SDK) |

### Warnings

A rule must fail twice in a row before a warning is sent. It repeats every 12 hours while it lasts, and a "cleared"
message follows. Without Telegram or email settings, warnings go to `docker logs aq-ops-monitor` and the dashboard only.

| Rule | Fires when |
|---|---|
| `stream` | The speed layer keeps failing and restarting (3 times in 10 minutes), stops reporting for 3 minutes, or finishes no batch for 10 minutes. Stopping it by hand can trigger this too |
| `stream_lag` | It is more than 20,000 messages behind Kafka |
| `stations` | A real (not simulated) station has no new reading for 3 hours |
| `batch` | The last run of a tracked job failed, the last good daily batch is over 26 hours old, or no new readings could be added to the history for an hour |
| `forecast` | The last PM2.5 forecast is over 3 hours old. If it was started and keeps failing, `batch` reports it |
| `disk_hdfs`, `disk_host` | Less than 10% free |
| `hdfs_blocks` | HDFS has lost blocks |
| `services` | A container in `MONITOR_SERVICES` does not answer |
| `backup` | The last backup failed, or the last good one is over 26 hours old |
| `elasticsearch`, `collector` | Monitoring itself is not working |

The monitor runs on the same laptop, so it cannot warn you when the laptop or Docker is off.

### Track a batch job

The sandbox launcher (`spark/jobs/batch/run.ps1`), `publish_production.py`, the daily batch (`batch-daily`) and the hourly forecast (`forecast`) report by themselves. Put this in front of any other job:

```powershell
python monitoring/track.py --job baseline -- docker exec aq-spark-master /opt/spark/bin/spark-submit ...
```

### Good to know

- The collector runs as root with access to the Docker socket, which it needs for container metrics and logs. Its port
  listens on `127.0.0.1` only. Do not publish it to a network.
- Monitoring data is deleted after 14 days. This does not touch the project's own indices.
- The collector logs "Error scraping metrics" lines while a service is starting or stopped. They are only a problem if they keep repeating.

## Backup

| Saved | How |
|---|---|
| HDFS `/data` and `/models` | From an HDFS snapshot, so running jobs cannot change files halfway |
| PostgreSQL, schema `public` | `pg_dump`, using the same major version as the server |
| Elasticsearch `aqi_*`, `alerts`, `ops-alerts` | Built-in snapshot |
| Kibana dashboards, maps and data views | Saved objects export |

[restic](https://restic.net) encrypts all of it and stores only what changed. It keeps 7 daily, 4 weekly and 6 monthly backups.

**Not saved:** `.env` (keep a copy in a password manager), Kafka topics, streaming checkpoints, monitoring data,
sandboxes in `/data/batch-tests`, and the local `data/` folder.

- The working copy in the Docker volume `aq_backup_staging` needs as much space as the HDFS data.
- The run stops if HDFS shrank by more than half since the last backup. If that was intended, set
  `BACKUP_ALLOW_SHRINK=1` for one run.
- A repository on the same disk as Docker does not protect you from losing that disk.
- If the schedule fails, read the newest file in `backup/logs`.

### Restore

`python backup/backup.py list` shows the backups. Add `--snapshot <ID>` to use an older one. Restores write to the real
system, so they need `--yes`.

| Part | Command | If the data already exists |
|---|---|---|
| HDFS, side by side | `python backup/backup.py restore hdfs --target /restored --yes` | Nothing is replaced |
| HDFS, in place | `python backup/backup.py restore hdfs --overwrite --yes` | The current folder is renamed to `<name>.before-restore-<time>` |
| PostgreSQL | `python backup/backup.py restore postgres --yes` | Stops and changes nothing. `--overwrite` **drops and replaces** the tables, also for your teammates |
| Elasticsearch | `python backup/backup.py restore elastic --yes` | Stops. Use `--target old-` to restore as `old-alerts` and so on |
| Kibana | `python backup/backup.py restore kibana --yes` | Stops. `--overwrite` replaces the objects |

After losing everything: set up `.env`, delete `data/state` if it is still there, start the stack, stop `speed-layer`,
`live-fetcher` and `batch-daily`, restore the four parts, then start those three again, and `forecast` if you use it.
The speed layer has no checkpoint then, so windows and alerts continue with new
messages only. Live readings that Kafka still holds are saved to HDFS again, and the batch job ignores the repeats.

## Tests

```powershell
python -m unittest tests/ops/test_ops.py
```
