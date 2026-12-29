# tools/

Operational utilities that ship in the millpond Docker image but live outside the `millpond` package. Same env vars as the main app (`DUCKLAKE_RDS_*`, `DUCKDB_S3_*`, `DUCKLAKE_DATA_PATH`); none of these import from `millpond`.

S3 credentials are optional. If `DUCKDB_S3_ACCESS_KEY_ID` and `DUCKDB_S3_SECRET_ACCESS_KEY` are both set, DuckDB uses `PROVIDER config` with the static keys (megaduck/viaduck path: an IAM user's keys synced via ExternalSecret). If both are unset, DuckDB uses `PROVIDER credential_chain` and resolves credentials from the standard AWS chain — IRSA, instance profile, env vars, shared config. This is the per-tenant duckling path, where the pod is associated with a `PodIdentityAssociation` and there's no static-key Secret to sync. Setting exactly one of the two is refused at startup as a misconfiguration.

In the image:

```
/app/tools/ducklake_maintenance.py
/app/tools/ducklake_maintenance.sql
/app/tools/ducklake_metrics.py
/justfile                        (copy of tools/justfile)
```

For local dev, the `DUCKLAKE_MAINTENANCE_SCRIPT`, `DUCKLAKE_MAINTENANCE_SQL`, and `DUCKLAKE_METRICS_SCRIPT` env vars override the in-image paths so `just …` recipes work from a checkout.

---

## ducklake_maintenance.py

Self-contained CLI for DuckLake catalog and storage maintenance. Designed to run as a K8s CronJob reusing the same image and credentials as the main app. Subcommands:

| Group | Subcommand | Purpose |
|---|---|---|
| Snapshot lifecycle | `expire` | Expire snapshots older than N days |
| File lifecycle | `cleanup` | Delete files scheduled for deletion older than N days |
| File lifecycle | `cleanup-all` | Delete all files scheduled for deletion regardless of age |
| File lifecycle | `dedup-deletions` | Drop duplicate rows from `ducklake_files_scheduled_for_deletion` (workaround for DuckLake bug c5) |
| File lifecycle | `find-orphans` | List catalog rows whose S3 key no longer exists (read-only) |
| File lifecycle | `heal-orphans` | Delete those catalog rows; gated by safety checks B1 (data-file table non-empty AND no orphan path is still live) and B3 (no positional-delete vector references an orphan id) |
| File lifecycle | `cleanup-all-safe` | Loop dedup + heal-orphans + cleanup-all under one advisory lock until cleanup-all exits clean |
| File lifecycle | `fsck` | `cleanup-all-safe` + `ducklake_delete_orphaned_files` (S3-side sweep) |
| File lifecycle | `orphans` | Delete S3-side orphaned files (no catalog row references them) |
| File lifecycle | `sweep-landing-orphans` | Report import landing files no catalog row references; `--apply` deletes them. See [below](#sweep-landing-orphans) |
| File lifecycle | `maintain` | `expire` + `cleanup` |
| Catalog hygiene | `purge-orphan-stats` | Delete global-stats rows of dropped tables (they tax every commit) |
| Catalog hygiene | `drop-orphan-inline-tables` | Drop the Postgres inlined-data tables (`ducklake_inlined_data_<table_id>_<schema_version>`) and registry rows of DuckLake tables no retained snapshot can reach. Direct libpq connection, never the DuckLake ATTACH (which a large leak makes OOM). `--batch-size` (default 500, absolute max 2000) is an upper bound: the effective size is derived at run time from the server's `max_locks_per_transaction` / `max_connections` / `max_prepared_transactions` (a quarter of the lock table's documented floor, at the 5 entries per DROP measured on PG 16/17/18 — heap + TOAST heap + TOAST index + 2 `pg_type` object locks). A stock server caps at 320; an RDS-sized `max_connections` puts the raw cap in the thousands, so the 2000 ceiling is what governs production. SQLSTATE `53200` halves the size for the rest of the run (re-growing after 10 clean batches) and is fatal after 5 attempts in one batch, deliberately. `--run-budget-s` bounds the wall clock (the run holds the maintenance advisory lock throughout) and is enforced inside a batch as well as between batches; also `--max-batches`, `--dry-run`. Non-empty orphans and unexpected names are skipped with a WARN. Remediation for the `ducklake_unreachable_inline_tables` metric |
| File lifecycle | `checkpoint` | DuckLake `CHECKPOINT` (integrated merge + expire + cleanup) |
| Compaction | `compact --tier {1,2,3}` | Tiered compaction; bin ranges `[0, 1 MiB)` → `~5 MiB`, `[1 MiB, 10 MiB)` → `~32 MiB`, `[10 MiB, 64 MiB)` → `~128 MiB`. Bounds DuckDB resource use via `--threads` (default 2) and `--memory-limit` (default 4GB); raise on lakes that fit comfortably |
| Compaction | `compact-probe` | Lightweight diagnostic: merge up to N adjacent files in one table, no `target_file_size` change |

All destructive subcommands take `pg_try_advisory_lock(hashtext('millpond-ducklake-maintenance')::bigint)` on the `pg` ATTACH (the direct-libpq ops `drop-partitions` and `drop-orphan-inline-tables` take it on their own connection); concurrent invocations bail rather than racing each other's DELETEs. The lock provides mutual exclusion *between maintenance invocations* — it does not serialize against arbitrary catalog writers (e.g. ingest pods).

Before deleting anything, `cleanup` and `cleanup-all` take out of the deletion queue every path that another data or delete file row still references, live or ended but not yet expired (`protect-live-paths`, paths compared in absolute form). The queue holds paths, not file identities, so a path registered twice with `ducklake_add_data_files`, once in an ended row and once in a live one, would otherwise be deleted when the ended row expires. A hit is logged at ERROR with the count and a sample; `cleanup --dry-run` reports it without changing the queue. `ducklake_cleanup_old_files` in dry-run mode still lists such a path, because it reads the unchanged queue. If a hit remains after removal, or the catalog `data_path` does not resolve to exactly one value, cleanup refuses to run.

Every `cleanup` (skipped on `--dry-run`) and `cleanup-all` (which has no dry-run form — the CLI rejects `--dry-run`; preview with `cleanup-dry-run` for the age-gated subset or `fsck-dry-run` for the full pipeline) logs a single structured throughput line: `cleanup throughput: files_processed=N elapsed_s=T rate_obj_s=R queue_depth_after=A`. `--debug` flips DuckDB's HTTP logging and the postgres extension's `pg_debug_show_queries` back on for short-lived debugging; both are off by default because they add per-call overhead that compounds across tens of thousands of S3 deletes.

If `PUSHGATEWAY_URL` is set, the script pushes `maintenance_start_time{operation}` (on start) and `maintenance_duration_seconds{operation, status}` (on completion) to a Prometheus Pushgateway, enabling Grafana annotation queries for maintenance windows.

### sweep-landing-orphans

Import jobs upload files to a landing prefix and then register them with `ducklake_add_data_files`. A job that dies in between, or uploads again on retry, leaves files the catalog never knew about, so no expiry or cleanup reaches them. This command finds them, and deletes them with `--apply`.

```
sweep-landing-orphans [--min-age-hours 72] [--apply] [--max-delete-objects 10000] [--max-delete-bytes 107374182400]
                      [--manifest-out PATH_OR_S3_URI] [--from-manifest PATH_OR_S3_URI --manifest-sha256 SHA256]
```

Only these two layouts are ever considered. Files named `ducklake-*.parquet` are skipped even there, and anything else under the landing prefixes is counted and left alone:

- `<data_path>_ph_imports/<schema>/<table>/<uuid>/<job>/...`
- `<data_path><schema>/<table>/_imports/<uuid>/<job>/...`

A file is a candidate when both of these hold:

- It was last modified before the cutoff: `--min-age-hours` ago, or 24 hours before the oldest retained snapshot, whichever is earlier.
- No row of `ducklake_data_file`, `ducklake_delete_file` (ended rows included) or `ducklake_files_scheduled_for_deletion` names it. A row names a file when its path ends with the file's landing path, so a different bucket spelling or an unresolved relative path still protects it.

Storage is listed before the catalog is read, so a file registered in between counts as referenced.

The default is a dry run. It writes a JSON manifest (`key`, `size`, `last_modified`, `etag` per file; a file in the temp directory unless `--manifest-out` is given) and prints its path, SHA-256, file count and total size. To delete exactly what was reviewed, pass that manifest and hash back:

```
just sweep-landing-orphans-dry-run 72 s3://audit-bucket/sweep.json
just sweep-landing-orphans-from-manifest s3://audit-bucket/sweep.json <sha256>
```

`--from-manifest` deletes the listed files that still qualify. It never deletes a file the manifest does not list. Without it, `--apply` requires `--manifest-out`, and writes the manifest before the first delete.

Deletes go in batches of up to 1000 keys. Before each batch, every key is checked again: its ETag and `LastModified` must be unchanged, and the catalog must still not name it. Keys that fail are logged and skipped.

The run aborts without deleting anything if:

- the catalog `data_path` is not `DUCKLAKE_DATA_PATH`, or that is not an `s3://` path
- another maintenance run holds the advisory lock (`--apply` only)
- the catalog has no snapshot
- the catalog names landing files but storage holds none of them (the two do not describe the same lake)
- the candidates exceed `--max-delete-objects` or `--max-delete-bytes`
- `--manifest-out` is inside the data path, or `--from-manifest` does not match its hash, this data path or the two layouts

A failed delete, or an error while deleting, stops the run; earlier batches stay deleted.

After the deletes, also when one failed, `--apply` checks that every live landing file (`end_snapshot IS NULL` in `ducklake_data_file`) is still in storage. If one is missing, the run logs each missing key at ERROR, says whether this run selected it for deletion, and exits non-zero. A file that was already missing before the run fails it too.

Dry runs do not take the advisory lock, so they never block other maintenance. If a cleanup runs at the same time, the manifest can list files that cleanup has just deleted; `--from-manifest` skips them.

S3 access uses boto3 with the same `DUCKDB_S3_*` variables and credential rule as the rest of the script. It needs `s3:ListBucket`, `s3:GetObject` and, for `--apply`, `s3:DeleteObject`, plus `s3:PutObject` for an `s3://` manifest.

With `PUSHGATEWAY_URL` set, every run pushes:

| Metric | Meaning |
|---|---|
| `ducklake_landing_objects` | Landing files in storage |
| `ducklake_landing_unreferenced_objects`, `ducklake_landing_unreferenced_bytes` | Candidates left at the end of the run |
| `ducklake_landing_unreferenced_oldest_age_seconds` | Age of the oldest candidate; 0 when there are none |
| `ducklake_landing_sweep_last_success_timestamp` | Last run that completed, dry run or not. Not pushed by an aborted run |
| `ducklake_landing_sweep_aborted{reason}` | 1 for the reason the last run aborted (`data_path`, `lock`, `snapshot`, `self_check`, `manifest`, `cap`, `delete`, `live_missing`, `error`), else 0 |

## ducklake_maintenance.sql

Executed verbatim at every session start by both `ducklake_maintenance.py`'s `connect()` and the `just shell` recipe. No templating — `__ducklake_metadata_lake` and friends are written literally so both load paths stay consistent. Defines runtime macros:

- `count_pending_dups()` — duplicate-row count in the pending-deletion queue
- `find_catalog_orphans(data_path)` — catalog rows whose S3 key no longer exists, scanned via `glob()` against the live S3 listing

The header documents the constraints any new recipe must follow:

- No `LEFT ANTI JOIN` (DuckDB 1.4 doesn't have it; use `LEFT JOIN … WHERE rhs IS NULL` or `NOT EXISTS (…)`)
- No Postgres `ctid` from duckdb-side SQL — the duckdb postgres extension doesn't expose system columns; use `postgres_execute` / `postgres_query` for ctid-based DML
- No literal `glob('s3://…')` inside `CREATE MACRO` bodies — DuckDB 1.4 evaluates them eagerly at macro creation, which would S3-LIST the lake on every connect. Pass the path as a parameter and call `glob()` at macro invocation time.
- Advisory-lock key (`hashtext('millpond-ducklake-maintenance')::bigint`) is the single source of truth — duplicate it nowhere else.

## ducklake_metrics.py

Catalog-side lake-state metrics. Single Python file, two run modes over the same query set:

- daemon (default): long-running Prometheus-exposition server. Single thread for queries (one catalog connection isn't safe for concurrent calls anyway), separate thread for the HTTP server.
- `--once`: run every query once, POST the exposition to `--push-url` / `DUCKLAKE_METRICS_PUSH_URL` (a VictoriaMetrics `/api/v1/import/prometheus` endpoint), exit. The per-tenant metrics CronJob runs this via `just metrics-once`. It pushes a dedicated registry (tenant-labeled metrics only) and exits nonzero only on connect failure, zero successful queries, or push failure.

Catalog mode (`--catalog-mode` / `DUCKLAKE_METRICS_CATALOG_MODE`) decides how queries reach the catalog:

| Mode | Connection | Runs |
|---|---|---|
| `postgres` | Direct psycopg connection (`ducklake_maintenance._pg_direct_connect`, `application_name=millpond-metrics`). DuckDB is never opened; no DuckLake ATTACH, no S3. | each query's `server_sql` |
| `duckdb` | `ducklake_maintenance.connect()`: DuckDB + DuckLake and Postgres ATTACHes | `server_sql` via `postgres_query()` when the `pg` ATTACH exists, else `sql`; Postgres-only queries skipped |
| `auto` (default) | `postgres` when `DUCKLAKE_RDS_HOST` is set and every selected query has a `server_sql`; otherwise `duckdb` (logged) | |

Why `postgres` mode exists: the DuckLake ATTACH scans the whole Postgres system catalog (`pg_class` ⋈ `pg_attribute` ⋈ `pg_type` ⋈ `pg_description`). On a catalog with many inlined-data tables that alone exceeds a small job's memory limit, so the job would stop reporting exactly when the catalog becomes unhealthy. None of the built-ins needs DuckDB or S3.

In `postgres` mode each query runs in its own short transaction: `SET TRANSACTION READ ONLY`, `SET LOCAL statement_timeout` (`--pg-statement-timeout-seconds`, default 30) and `SET LOCAL lock_timeout` (`--pg-lock-timeout-seconds`, default 5), then COMMIT as soon as the rows are fetched. Settings are transaction-local, and psycopg's server-side prepared statements are off, because the catalog is reached through a pooler. A failed query increments `ducklake_metrics_query_errors_total` and the run continues, as in `duckdb` mode. `--duckdb-memory-limit` is ignored (logged once). An explicit `--catalog-mode postgres` refuses to start when `DUCKLAKE_RDS_HOST` is unset or a selected query has no `server_sql`.

Endpoints: `/metrics`, `/-/healthy` (k8s liveness — 200 while the scheduler is making progress, 503 after `--liveness-timeout-seconds` either with a query stuck in flight or with no scheduler tick at all; pre-scheduler-start is unconditionally 200 so initial connect backoff doesn't trip the probe), `/-/ready` (k8s readiness — 200 after the first successful connect; never gated on individual query completion so slow queries can't block rollout).

Queries are described in YAML and parsed through one loader regardless of whether they came from the embedded `BUILTIN_YAML` constant or from a file pointed at by `DUCKLAKE_METRICS_CONFIG`. User YAML extends the built-ins by name (user wins on collision); `DUCKLAKE_METRICS_DISABLE` drops named built-ins.

YAML field reference:

| Field | Type | Required | Notes |
|---|---|---|---|
| `name` | string | yes | Becomes the metric prefix; matches `^[a-zA-Z_][a-zA-Z0-9_]*$` |
| `help` | string | yes | Prometheus HELP line |
| `interval_mins` | positive integer | yes | Whole minutes, ≥1. The unit is in the field name — no `1m`/`30s` suffix parsing |
| `sql` | string | one of `sql` / `server_sql` | DuckDB dialect against the `__ducklake_metadata_lake` attach. Must return columns named in `labels` + `values` |
| `server_sql` | string | one of `sql` / `server_sql` | Postgres dialect against the catalog schema `public`. Same columns and value semantics as `sql`. Required for `postgres` mode; a query with only `server_sql` is Postgres-only and skipped in `duckdb` mode |
| `labels` | list[string] | optional | Column names → Prometheus label dimensions |
| `values` | list[string] | yes | Column names → metric suffixes; metric name is `<name>_<value>` |

Every metric is a gauge — no `type` field. For a query with `labels: [band]` and `values: [count, bytes]`, the registered metrics are `<name>_count{band="…"}` and `<name>_bytes{band="…"}`.

Built-in queries (lake-wide; no `table_name` label by design). Every built-in has both forms except `ducklake_pg_catalog_size`, which is Postgres-only:

| Name | Labels | Values | Source |
|---|---|---|---|
| `ducklake_pending_deletes` | — | `total`, `unique_paths`, `dup_rows` | `ducklake_files_scheduled_for_deletion` |
| `ducklake_data_files` | — | `files`, `bytes`, `rows` | live `ducklake_data_file` rows |
| `ducklake_delete_files` | — | `files`, `bytes` | live `ducklake_delete_file` rows |
| `ducklake_files_per_band` | `band` | `count`, `bytes` | `ducklake_data_file`; bands match `ducklake_maintenance.py`'s `TIERS` (`tier1` < 1 MiB, `tier2` [1, 10) MiB, `tier3` [10, 64) MiB, `large` ≥ 64 MiB) |
| `ducklake_mergeable_files_per_band` | `band` | `count`, `bytes`, `groups` | Compaction-tier files sharing a (table, partition) group with another in-band file and carrying no live delete file |
| `ducklake_snapshots` | — | `count`, `oldest_seconds_ago`, `newest_seconds_ago`, `oldest_id`, `newest_id` | `ducklake_snapshot`; CASTs `snapshot_time` to TIMESTAMPTZ before time arithmetic |
| `ducklake_inlined_data_tables` | — | `total` | `ducklake_inlined_data_tables` |
| `ducklake_unreachable_inline_tables` | — | `total` | Inlined-data tables whose parent no retained snapshot can reach (the `drop-orphan-inline-tables` predicate) |
| `ducklake_tables` | `state` | `count` | `ducklake_table`, `live` / `dropped` |
| `ducklake_files_per_partition_top20` | `partition` | `count` | Composite partition values joined with `/`; live files without partition_value rows surface as `<none>` |
| `ducklake_metadata_live_file_lookup` | — | `files` | Hourly, bounded lookup of one live data-file metadata row; no data-file read or identifiers emitted |
| `ducklake_metadata_partition_value_lookup` | — | `values` | Hourly, bounded lookup of partition metadata for one live data file; no partition values emitted |
| `ducklake_metadata_file_column_stats_lookup` | — | `stats` | Hourly, bounded lookup of column-statistics metadata for one live data file; no statistics emitted |
| `ducklake_catalog` | `suffix` | `format_version` | `ducklake_metadata` row with `key='version'` and `scope IS NULL`. Numeric `major.minor` lands in the gauge value; any trailing tag (`-dev1`, `-rcN`) lands in the `suffix` label. A value with no leading number fails the query (error counter) |
| `ducklake_config` | `key`, `scope`, `scope_id` | `value` | `auto_compact` and `data_inlining_row_limit` at every scope; `'true'`/`'false'` → 1/0, numbers cast, anything else dropped |
| `ducklake_pg_catalog_size` | — | `pg_class_rows`, `pg_attribute_rows`, `pg_attribute_bytes` | Postgres-only. Row estimates (`pg_class.reltuples`) and the on-disk size of the catalog database's own `pg_class` / `pg_attribute`. These grow with every inlined-data table and make the DuckDB ATTACH slow and memory-hungry. Remediation: `drop-orphan-inline-tables`, then `VACUUM FULL` of the catalogs |

Self-metrics (always on):

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `ducklake_metrics_up` | gauge | — | 1 while connected; 0 during reconnect |
| `ducklake_metrics_query_duration_seconds` | gauge | `query` | Wall-clock duration of the most recent run |
| `ducklake_metrics_query_last_success_timestamp` | gauge | `query` | Unix ts of the most recent successful run |
| `ducklake_metrics_query_errors_total` | counter | `query` | Cumulative failed runs |
| `ducklake_metrics_liveness_failures_total` | counter | `reason` | Cumulative 503 responses from `/-/healthy`, labeled `in_flight` (a single query exceeded the liveness timeout) or `stale_tick` (no scheduler loop or reconnect retry in that long). Alert on `rate(...) > 0` to catch a wedged daemon BEFORE kubelet restarts the pod |

Reconnect: connect failures retry with exponential backoff (1s → 60s cap). Once connected, transient query failures only increment the per-query error counter and log; the daemon stays up. After `CONSECUTIVE_FAILURE_THRESHOLD` (default 10) runs in a row across all queries fail, the scheduler raises `_ReconnectNeeded` and the outer loop drops the connection and reconnects via the same backoff. Any successful run resets the streak.

Env vars (in addition to the `DUCKLAKE_*` / `DUCKDB_*` set used by `ducklake_maintenance.py`):

| Variable | Default | Notes |
|---|---|---|
| `DUCKLAKE_METRICS_PORT` | `9100` | HTTP listen port |
| `DUCKLAKE_METRICS_CONFIG` | unset | Path to user-supplied queries YAML |
| `DUCKLAKE_METRICS_DISABLE` | unset | Comma-separated names to skip from built-ins |
| `DUCKLAKE_METRICS_LIVENESS_TIMEOUT` | `300` | Seconds before `/-/healthy` flips 503 on a stuck query or stalled scheduler; size above the slowest legitimate query |
| `DUCKLAKE_METRICS_CATALOG_MODE` | `auto` | `auto`, `postgres` or `duckdb` (see above) |
| `DUCKLAKE_METRICS_PG_STATEMENT_TIMEOUT` | `30` | `postgres` mode: per-query `statement_timeout`, seconds |
| `DUCKLAKE_METRICS_PG_LOCK_TIMEOUT` | `5` | `postgres` mode: per-query `lock_timeout`, seconds |
| `DUCKLAKE_METRICS_PUSH_URL` | unset | `--once` push target (Prometheus import endpoint) |
| `DUCKLAKE_TENANT` | unset (required) | `tenant` label on every metric |
| `DUCKLAKE_METRICS_MEMORY_LIMIT` | unset (DuckDB default) | `duckdb` mode only (ignored in `postgres` mode). DuckDB `memory_limit` applied right after connect (e.g. `1GB`). DuckDB defaults to ~75% of detected RAM, which inside a cgroup-limited pod often resolves to host RAM and the kernel OOM-kills the pod once DuckDB tries to grow into non-existent memory. Set this WELL UNDER `resources.limits.memory` to leave headroom for the Python interpreter, the ducklake extension's in-memory catalog model, and HTTP server buffers (~250-500Mi typical) |

## justfile

Recipe wrapper for both maintenance and metrics. Copied to `/justfile` in the image.

Groups visible in `just --list`:

- `[interactive]` — `shell` opens a DuckDB session with `lake` and `pg` ATTACHed, S3 SECRET configured, `ducklake_maintenance.sql` macros loaded
- `[lifecycle]` — every snapshot/file maintenance subcommand of `ducklake_maintenance.py`, both `*` and `*-dry-run` variants. Recipe names mirror subcommand names with one exception: the `orphans` subcommand is exposed as `delete-orphaned-files{,-dry-run}` — the noun name read as a listing while actually deleting every unreferenced S3 object under DATA_PATH
- `[compaction]` — tiered compaction recipes plus `compact-probe`
- `[bootstrap]` — `bootstrap-index-*` per-index recipes (idempotent `CREATE INDEX CONCURRENTLY IF NOT EXISTS` against the DuckLake catalog schema) and `bootstrap-indexes` umbrella; one-shot use against a freshly instantiated DuckLake
- `[metrics]` — `ducklake-metrics`, `ducklake-metrics-with-config`, `ducklake-metrics-list`, and the chain-safe `metrics-once` (the per-tenant metrics CronJob)

The bootstrap recipes shell out to `psql` directly rather than going through the DuckDB ATTACH path used by everything else: `CREATE INDEX CONCURRENTLY` cannot run inside a transaction block, and the duckdb postgres extension wraps every `postgres_execute` call in one. They reuse the same `DUCKLAKE_RDS_*` env vars; `PGPASSWORD` is exported via env (not args) so the password doesn't show up in `ps`, and every interpolated credential goes through just's `quote()` builtin so values containing `'`, `"`, `$`, or `\` are shell-safe. The umbrella runs the 8 builds sequentially — same-relation `CONCURRENTLY` builds serialize on Postgres's `ShareUpdateExclusiveLock` anyway, and sequential output keeps the operator log linear.

Path overrides for dev use: `DUCKDB` (binary path), `DUCKLAKE_MAINTENANCE_SCRIPT`, `DUCKLAKE_MAINTENANCE_SQL`, `DUCKLAKE_METRICS_SCRIPT`.

The `_setup` constant mirrors what `ducklake_maintenance.connect()` does (S3 secret, ATTACH lake + pg, `temp_directory`) so an interactive `just shell` ends up with the same wired-up session as a maintenance subcommand. The two-layer escaping for the Postgres connection string is documented inline.

## sizing-calculator.html

Single self-contained HTML page (hosted at <https://posthog.github.io/millpond/sizing-calculator.html>) that estimates millpond pod memory and Parquet object size from inputs like message rate, partitions, and flush settings. No backend; opens in any browser. See README's "Object Sizing" section for the underlying model.
