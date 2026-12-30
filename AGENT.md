# Millpond — Dead Simple Kafka to DuckLake

## Public Repository

This repository is public. Everything that lands in it is visible to anyone:
code, comments, docs, commit messages, branch names, PR titles and
descriptions, and review comments.

Never include internal or customer-identifying information, for example:

- customer, organization, team or project IDs and UUIDs
- customer names, or details that let a reader identify a customer
- per-tenant database, bucket or catalog names
- internal hostnames, service endpoints, cluster or shard names, account IDs
- secrets, tokens or credentials, even expired ones
- links to internal dashboards, incident channels or private repositories

When a real incident motivates a change, describe it generically, for
example "a production tenant" or "a large catalog". Keep identifying
diagnostics in internal channels.

## Pre-push Checklist

Always run before pushing:

```bash
just lint              # ruff check (currently scoped to millpond/ only — see note)
just fmt-check         # ruff format --check (currently scoped to millpond/ only — see note)
just test              # unit tests
just test-integration  # in-memory DuckDB integration tests — no docker stack, fast
just test-e2e          # full DuckLake stack (~1m)
```

For changes touching the hoglake destination, also run the docker-gated
hoglake suites (they skip cleanly without docker/the server image, so a
green run without docker verifies nothing — say which you ran):

```bash
just test-hoglake-integration  # real hoglake server, throwaway stack `millpond-hog-it` (high ports)
just test-hoglake-e2e          # Kafka -> main.py -> hoglake end to end
```

Both boot the server image pinned by digest in `tests/hoglake_stack/stack.py`
(bump procedure is in the comment there; `HOGLAKE_SERVER_IMAGE` overrides it
for a run against a locally built server). `stack.compose` resolves that pin
INTO the environment compose interpolates from, and that line is the pin:
without it the compose file's own `:latest` default won the substitution and
`DEFAULT_IMAGE` only reached the `docker pull`, so the digest was downloaded
and the container ran whatever `:latest` happened to be locally. A contract
suite asserting a server nobody chose goes green on the wrong behaviour —
which is how a 1.3.7 typed refusal came back as its pre-1.3.6 wire code
against a two-week-stale local tag. CI sets
`MILLPOND_REQUIRE_DOCKER_STACK=1`, which turns "no docker" and "image
unavailable" from skips into failures — locally it stays unset so a machine
without docker still runs everything else.

Note: `just lint` and `just fmt-check` only run against `millpond/` today; `tests/` remains uncovered by the recipes. Pre-commit hooks run ruff project-wide, so lint failures still surface — but the just recipes themselves are scope-narrow until they're updated.

All must pass. Do not push with any lint, test, integration, or e2e failures — CI runs all of these on every push and PR (`.github/workflows/ci.yaml`), and the integration/e2e jobs are gating. Catch failures locally rather than on the runner.

For changes to Kafka client code or config handling, also verify with SSL Kafka:

```bash
just up-ssl     # start docker-compose with SSL Kafka
# verify pods connect and flush
just down-ssl
```

Prefer fixup commits over amending and force-pushing.

## Maintenance Tooling

`tools/ducklake_maintenance.py` runs DuckLake maintenance operations (snapshot expiry, file cleanup, orphan deletion, checkpoint, tiered compaction, deletion-queue dedup, catalog-side orphan recovery, fsck). It shares Postgres credential handling with the main app and connects using the same env vars (`DUCKLAKE_RDS_*`, `DUCKDB_S3_*`, `DUCKLAKE_DATA_PATH`). It runs as a K8s CronJob using the same Docker image.

`connect()` does two ATTACHes against the same upstream Postgres: the DuckLake catalog as `lake` (the `ATTACH_NAME` constant) and a direct Postgres ATTACH as `pg` (the `PG_ATTACH_NAME` constant) used by `postgres_execute` / `postgres_query` for ctid-based DML and advisory-lock acquisition. S3 access is configured via a `CREATE OR REPLACE SECRET s3` (the `S3_SECRET_NAME` constant). On DuckLake 1.5.x (millpond's pinned version) the SECRET manager covers both the catalog driver and ad-hoc httpfs ops like `glob('s3://...')` and `read_parquet('s3://...')`; the legacy `SET s3_*` block is kept alongside the SECRET only for httpfs-pre-secret compatibility, not because the catalog driver needs it. Spills are pointed at `/tmp/duckdb_spill` so they land on the writable cron-pod emptyDir, not the read-only rootfs.

The catalog database is not trusted: DuckLake evaluates some of its values as SQL (sort expressions, inlined-data table names) and uses others as object keys. There are two layers against that. (1) `connect()` ends with `_lockdown_statements()`: no extension installs, autoloads or community extensions, file access limited to `DUCKLAKE_DATA_PATH` and the spill directory, configuration locked. EVERY `SET`, `LOAD` AND `ATTACH` AFTER `connect()` FAILS, so session settings go in through `connect(settings=...)` (`_compaction_settings()` for compaction, `memory_limit` for the metrics exporter). (2) `main()` runs `preflight_catalog()` on a direct Postgres connection before every command that opens DuckDB. It checks that inlined-data table names match their `table_id`, that live sort expressions are plain column names, and that table, data-file and delete-file paths stay under `DUCKLAKE_DATA_PATH` (no `..` segment and no `?`, which `allowed_directories` does not stop on S3). A violation raises `CatalogViolationError`: the run exits non-zero before it attaches anything, and it stays that way until someone fixes the catalog. That includes values DuckLake itself accepts, namely a sort key that is an expression (`date_trunc('hour', ts)`) and a file registered from another bucket. Deletion-queue rows that point outside the data path are removed instead, with an ERROR log, and the run continues; dry runs and `find-orphans` only report them. Failed table merges are not violations: they still exit 0 behind `maintenance_compact_tables_failed`.

The `compact` subcommand implements tiered compaction: each tier wraps `ducklake_merge_adjacent_files()` with a save/restore of the catalog's `target_file_size` option (which `ducklake_set_option` writes durably and cannot be unset). Tier specs and the steady-state default live in `TIERS` and `DEFAULT_TARGET_FILE_SIZE` at the top of the file. Bin semantics on DuckLake 1.4.x are `min_file_size` inclusive, `max_file_size` exclusive — so the tier ranges `[0, 1 MiB)`, `[1 MiB, 10 MiB)`, `[10 MiB, 64 MiB)` partition the file-size space without overlap. The `compact-probe` subcommand runs `ducklake_merge_adjacent_files()` against one table with a small `max_compacted_files` cap and no `target_file_size` change — used as a lightweight diagnostic from a periodic CronJob. `compact` exposes `--threads` (default 2) and `--memory-limit` (default 4GB) because `ducklake_merge_adjacent_files` over-uses memory relative to input volume in 1.4 and the conservative defaults keep the cron pod alive on real lakes; raise them when the lake fits.

DuckLake stores its catalog tables (`ducklake_data_file`, `ducklake_table`, `ducklake_files_scheduled_for_deletion`, etc.) in a Postgres schema named `__ducklake_metadata_<attach_name>`, where `<attach_name>` is the alias from the `ATTACH … AS <name>` statement. `ducklake_maintenance.py` exposes the alias as the `ATTACH_NAME` constant and the derived `METADATA_SCHEMA = f"__ducklake_metadata_{ATTACH_NAME}"`; any new code that reads the catalog directly (rather than through the `ducklake_*` SQL functions) must reference `METADATA_SCHEMA` so the attach name and schema name never drift.

`tools/ducklake_maintenance.sql` is executed verbatim at every session start, both by `ducklake_maintenance.py`'s `connect()` and by the `just shell` recipe (via the duckdb CLI's `.read` meta-command). The file contains no templating — `__ducklake_metadata_lake` and the rest are written literally so both load paths stay consistent. It defines runtime macros (`count_pending_dups()`, `find_catalog_orphans(data_path)`) and documents the constraints any new recipe must follow: no `LEFT ANTI JOIN` (DuckDB 1.4 limitation; use `LEFT JOIN ... WHERE rhs IS NULL`), no Postgres `ctid` from duckdb-side SQL (use `postgres_execute` / `postgres_query` instead), no literal `glob('s3://...')` inside `CREATE MACRO` bodies (DuckDB 1.4 evaluates them eagerly at macro creation, which would S3-LIST the lake on every connect — pass the path as a parameter), and the advisory-lock key.

The catalog-side orphan-recovery subcommands (`dedup-deletions`, `find-orphans`, `heal-orphans`, `cleanup-all-safe`, `fsck`) form a self-contained recovery toolkit for the failure mode where an interrupted `cleanup-all` leaves the catalog with rows pointing at S3 keys that no longer exist (because the upstream txn rolled back but the S3 deletes are permanent). `heal-orphans` runs two safety gates before deleting: B1 proves `ducklake_data_file` is non-empty AND no orphan path is still live (no vacuous pass on an empty catalog, no false positive that would delete a live file), and B3 aborts if any positional-delete vector references an "orphan" id (such a file is still live for vector lookups). `cleanup-all-safe` is the orchestrator that loops dedup + heal + cleanup-all under one advisory lock until cleanup-all exits clean; `fsck` adds the `ducklake_delete_orphaned_files` S3-side sweep on top. All destructive subcommands take `pg_try_advisory_lock(hashtext('millpond-ducklake-maintenance')::bigint)` on the `pg` ATTACH; the lock is held by the `pg` connection (not the `lake` connection that DuckLake uses internally), so it provides mutual exclusion between maintenance invocations but not catalog-write atomicity against arbitrary writers — document this caveat anywhere the lock is mentioned.

`main()` logs `millpond <version> (maintenance)` on startup using `importlib.metadata.version("millpond")`, mirroring `millpond/main.py`. If `MILLPOND_IMAGE` is set in the env, the image identifier is appended (`image=<value>`). The chart-side wiring is optional — without it, the package version is sufficient to identify which build is running.

`drop-partitions` and `list-droppable-partitions` implement server-side partition retention (megaduck `events_nrt` 14-day campaign and the daily cron). They forge an engine whole-file-drop commit directly in the catalog (snapshot row with `next_file_id = baseline + 1` — the F1 stats-ObjectCache bust, per-row re-verified `end_snapshot` UPDATE, RELATIVE stats decrement from `UPDATE ... RETURNING` sums, `deleted_from_table:<id>` conflict token) because the engine's DELETE cannot complete against the nrt commit rate (insert-vs-delete OCC conflict is a hard abort). These two ops (and `drop-orphan-inline-tables`, below) are the ONLY ones that bypass the duckdb-attach `postgres_execute` path — they use a direct psycopg (libpq) connection (READ COMMITTED, real RETURNING, no wedged-duckdb teardown core dump), so `main()` skips `connect()` for them (`_DIRECT_PG_COMMANDS`). Dry-run is the default; `--execute` writes. Safety posture: leaf = one fully-resolved partition tuple = one short transaction = one snapshot; per-leaf advisory-lock re-acquisition (`pg_advisory_unlock_all` + `pg_try_advisory_lock`, refcount-safe); fresh viaduck cursor guard per leaf read from the durable `viaduck.viaduck_state` store (fail-closed on missing/empty, run-abort on consumer lag past cutoff+48h, `--no-viaduck-guard` prints what it overrides); structural floor at selection (cutoff+48h); partition-spec pinning by live `partition_id` with fail-loud aborts on old-spec/unageable/rot files (remedy: `repair-partition-values`). The stats assertion refuses to take `record_count` to 0, so a table's FINAL leaf is undroppable by design (the engine has a distinct empty-table path we deliberately don't emulate). Full design and hazard list: `DROP_PARTITIONS_PLAN.md` and `partition-drop-findings.md`.

`drop-orphan-inline-tables` drops the Postgres tables behind DuckLake data inlining (`public.ducklake_inlined_data_<table_id>_<schema_version>`, registered in `ducklake_inlined_data_tables`) whose DuckLake table no retained snapshot can reach, and deletes their registry rows. DuckLake's GC (`DropEmptySupersededInlinedTables`) only handles superseded-and-empty tables, so DROP+CREATE churn can leak one Postgres table per dropped DuckLake table; every leaked table adds rows to `pg_class` / `pg_attribute` / `pg_type`, and DuckDB's DuckLake ATTACH scans those system catalogs in full — at ~230k leaked tables the ATTACH itself OOMs. So this op is in `_DIRECT_PG_COMMANDS` and must never need the ATTACH. The orphan predicate (`_inline_orphan_predicate`) is the range-overlap predicate of the `ducklake_unreachable_inline_tables` metric; keep them in lockstep (an integration test runs the metric's SQL against the same catalog and asserts equal counts). Per batch (`--batch-size`, default 500, absolute ceiling 2000, but the EFFECTIVE size is derived from the server at run time: a quarter of `max_locks_per_transaction * (max_connections + max_prepared_transactions)` — the lock table's documented FLOOR, not its total — divided by the 5 shared lock-table entries one DROP of an inlined table holds until commit, measured off `pg_locks` on PG 16/17/18 as heap + TOAST heap + TOAST index + 2 `pg_type` object locks from `AcquireDeletionLock`. A stock/CNPG-default server (64 × 100) caps at 320, below the default; RDS's default `max_connections` (~1,800 on db.r7g.large, 5,000 on 2xlarge) puts the raw cap in the thousands, so on the production targets the 2000 ceiling governs and the derivation changes nothing. SQLSTATE `53200` (generic `out_of_memory`, not lock-table-specific) is retryable and halves the size for the rest of the run, re-growing after 10 clean batches; the 10-row floor is reachable only across batches because `_DROP_INLINE_MAX_ATTEMPTS` = 5 caps one batch's chain at 500/250/125/62/31 and then exits FATALLY on purpose — a lock table still full after that is a catalog problem a cron must not paper over) ONE transaction selects the next keyset page of orphans (`FOR UPDATE OF idt SKIP LOCKED`), then per present table takes `LOCK TABLE ... IN ACCESS EXCLUSIVE MODE`, checks emptiness with `SELECT 1 ... LIMIT 1` (never `reltuples`, which is a stale estimate), skips and WARNs on non-empty tables and on names that do not fullmatch `ducklake_inlined_data_<n>_<n>`, `DROP TABLE IF EXISTS`, and deletes the matching registry rows. The predicate is re-evaluated per batch. Execute mode takes the maintenance advisory lock once (`_lock_refresh`). It never runs `VACUUM FULL` (ACCESS EXCLUSIVE on system catalogs); it logs a hint instead. `--run-budget-s` bounds the wall clock, because the run holds the maintenance advisory lock throughout and `expire` / `cleanup` / `compaction` queue behind it — the bound that matters is the cron cadence, not the chain's `activeDeadlineSeconds` (18000 by default): three prod-us tenants run the whole chain every 15 minutes under `concurrencyPolicy: Forbid`, so a step that outlives a tick skips the next tick for every other step. The chain-safe `drop-orphan-inline-tables-default` wrapper reads the budget from `MILLPOND_INLINE_RUN_BUDGET_S` (default 300s) so a tenant can be raised from its CronJob spec without touching the chain args (a parameterized recipe in a `just` chain eats the next word). It is enforced between batches AND inside one (a deadline passed into `_drop_inline_batch`: `statement_timeout` is per statement, a batch issues ~1 + 3×batch + 1 of them, and PG 16 has no `transaction_timeout`; on the deadline the batch takes no new row, finishes the one in flight, commits its registry deletes and returns `truncated`), and the retry backoff checks it instead of sleeping budget away. A budgeted stop logs `budget_exhausted=true` and exits 0, and converges on the next tick because keyset paging restarts from the predicate, not from a saved cursor — but only for DROPPABLE rows: rows skipped as non-empty or as unexpected names are never deleted, so every run re-selects them from the head of the registry and spends batch capacity on them (the done line logs `skipped_share`). Gauges `maintenance_inline_orphans_{dropped_total,skipped_nonempty_total,remaining,budget_exhausted}` are unlabeled and therefore registered only for an execute run of this command, so other crons' pushes cannot zero them. Tests: `tests/integration/test_drop_orphan_inline_tables.py` runs against a throwaway real Postgres (`MILLPOND_TEST_PG_DSN`, else local `initdb`/`pg_ctl`, else docker) — the shared `pg_server` / `catalog_db` / `pg` fixtures in `tests/integration/conftest.py` (helpers in `tests/integration/postgres_server.py`), also used by the metrics postgres-mode tests.

`cleanup` and `cleanup-all` log a single structured throughput line on completion: `cleanup throughput: files_processed=N elapsed_s=T rate_obj_s=R queue_depth_after=A`. `files_processed` comes directly from `len(result)` — the count of rows `ducklake_cleanup_old_files` returned — rather than a queue-depth delta. A delta would be misleading whenever any other writer enqueues deletions during the call (the maintenance advisory lock by design only mutexes maintenance invocations, not arbitrary writers); `len(result)` is accurate regardless. `queue_depth_after` is queried with a single post-call snapshot and shows remaining work but is not used in the rate calculation. The line is intentionally suppressed on `cleanup --dry-run` because dry-run returns preview rows and a rate computed from those would falsely claim work was done. `cleanup-all` has no dry-run form at all — the CLI rejects `--dry-run` rather than silently no-opping (preview via `cleanup-dry-run` / `fsck-dry-run`).

If `PUSHGATEWAY_URL` is set, the script pushes `maintenance_start_time{operation}` (immediately on start) and `maintenance_duration_seconds{operation, status}` (on completion), plus the pre-flight results `maintenance_preflight_violations{operation, check}` (nonzero means the run was refused) and `maintenance_preflight_unsafe_queue_rows{operation}`. This enables Grafana annotation queries for maintenance windows.

DuckDB's HTTP logging and the postgres extension's `pg_debug_show_queries` are off by default — both add per-call overhead that compounds across tens of thousands of S3 deletes. Pass `--debug` at the ducklake_maintenance.py command level to opt back into both for short-lived debugging.

`tools/justfile` wraps the script for interactive use and is copied to `/justfile` in the Docker image. The `shell` recipe pre-ATTACHes both `lake` and `pg`, configures the S3 SECRET, and `.read`s `tools/ducklake_maintenance.sql` so every session starts with the macros loaded; the lifecycle recipes wrap `ducklake_maintenance.py` subcommands. The `DUCKDB` env var can override the duckdb binary path; `DUCKLAKE_MAINTENANCE_SCRIPT`, `DUCKLAKE_MAINTENANCE_SQL`, and `DUCKLAKE_METRICS_SCRIPT` env vars override the in-image paths for dev use.

## State Metrics Daemon

`tools/ducklake_metrics.py` runs catalog-side queries against the DuckLake and publishes the results as Prometheus gauges: either as a long-running daemon (per-query schedule, `/metrics` over HTTP) or with `--once` (run every query once, POST the exposition to `DUCKLAKE_METRICS_PUSH_URL`, exit — the per-tenant metrics CronJob, `just metrics-once`). Same image, same env vars (`DUCKLAKE_RDS_*`, `DUCKDB_S3_*`, `DUCKLAKE_DATA_PATH`).

Catalog mode (`--catalog-mode` / `DUCKLAKE_METRICS_CATALOG_MODE`, default `auto`) decides how queries reach the catalog. `postgres`: a direct psycopg connection (`ducklake_maintenance._pg_direct_connect(application_name="millpond-metrics")`); DuckDB is never opened and there is no DuckLake ATTACH, which scans the whole Postgres system catalog (pg_class ⋈ pg_attribute ⋈ pg_type ⋈ pg_description) and on a catalog with many inlined-data tables OOMs the job — so without this mode a tenant stops reporting exactly when its catalog gets unhealthy. Each query runs its `server_sql` (Postgres dialect against `public.*`) in its own transaction: `SET TRANSACTION READ ONLY` plus `SET LOCAL statement_timeout` (`--pg-statement-timeout-seconds`, default 30) and `SET LOCAL lock_timeout` (`--pg-lock-timeout-seconds`, default 5), committed as soon as the rows are fetched so no idle-in-transaction snapshot lingers. The settings are transaction-local because the catalog is reached through a pooler; for the same reason the connection disables psycopg's server-side prepared statements (`prepare_threshold = None`). `--duckdb-memory-limit` is ignored (logged once at INFO). `duckdb`: `ducklake_maintenance.connect()`, so the lake + Postgres ATTACHes, S3 secret, `temp_directory`, and the `enable_http_logging` / `pg_debug_show_queries` quiets all match the maintenance side without duplication. `auto`: `postgres` when `DUCKLAKE_RDS_HOST` is set and every selected query has a `server_sql` form, else `duckdb` (a user query without a Postgres form forces `duckdb`, with a WARNING naming it). An explicit `postgres` refuses to start instead of falling back. Per-query failure semantics are the same in both modes (error counter, continue; `--once` exits nonzero only on connect failure, zero successes, or push failure). The daemon uses the same mode and reconnect loop.

Single-file design by intent: queries are described as YAML and `BUILTIN_YAML` is a string constant in the same module, parsed through the same loader as user-supplied YAML so the two paths can't diverge. User YAML supplied via `DUCKLAKE_METRICS_CONFIG` extends the built-ins by name (user wins on collision); `DUCKLAKE_METRICS_DISABLE` drops named built-ins. The YAML schema is `name`, `help`, `interval_mins` (positive integer; the unit is in the field name so there's no `1m`/`30s` suffix parsing), `labels` (column names → Prometheus label dimensions), `values` (column names → metric suffixes; metric name is `<query_name>_<value>`), `sql` (DuckDB dialect) and `server_sql` (Postgres dialect against the real catalog schema `public` — `PG_CATALOG_SCHEMA`; `__ducklake_metadata_lake` only exists DuckDB-side). At least one of `sql` / `server_sql` is required; a query with only `server_sql` is Postgres-only and is skipped (INFO) in duckdb mode. In duckdb mode `server_sql` is shipped to the catalog via `postgres_query()` on the `pg` ATTACH when it exists, falling back to `sql` (dev/file lakes, test stubs). Every metric is a gauge — no `type` field. Built-ins' `sql` reference the metadata schema literally as `__ducklake_metadata_lake` because `connect()` always ATTACHes the lake under that alias; user-supplied SQL is passed through verbatim. Every built-in MUST have a `server_sql` with the same column names and value semantics as its `sql` (a unit test fails otherwise); `tests/integration/test_ducklake_metrics_postgres.py` builds a real DuckLake catalog on Postgres and asserts the two forms return identical samples. Dialect traps already handled: `regexp_extract` → `substring(x FROM re)` (returns the first CAPTURE GROUP, so groups must be `(?:...)`, and NULL instead of `''` on no match), `regexp_matches(a, b)` → `a ~ b`, `DOUBLE` → `double precision`, `VARCHAR` → `text`, `GROUP BY <output alias>` → `GROUP BY <position>` (Postgres resolves a bare name to an input column first), `values` is a reserved word.

`ducklake_pg_catalog_size` (Postgres-only) reports `pg_class_rows`, `pg_attribute_rows` (planner estimates from `pg_class.reltuples` — an exact count is a full scan of exactly the bloated heap it measures) and `pg_attribute_bytes` (`pg_total_relation_size`) for the catalog database. It is the leading signal for the ATTACH blow-up above; remediation is `drop-orphan-inline-tables` plus a `VACUUM FULL` of the catalogs.

The scheduler is a single-thread min-heap of `(next_monotonic_ts, seq, idx)`; `seq` is a strict tiebreaker so the heap never compares Query objects. Initial schedule fires every query at startup so `/metrics` populates as fast as the catalog will respond. `_run_query` clears each labeled gauge before re-populating so label combinations that drop out between runs (e.g. a partition leaving the top-20) don't linger as stale series; unlabeled gauges skip the clear because `set()` is itself the full state update. Each run reports back to the outer loop as success/failure; per-query failures increment `ducklake_metrics_query_errors_total` and don't kill the daemon.

Reconnect is gated on a global consecutive-failure counter: when `CONSECUTIVE_FAILURE_THRESHOLD` (default 10) runs in a row across all queries fail, the scheduler raises `_ReconnectNeeded` and the outer loop in `main()` drops the connection and re-establishes it via `_connect_with_backoff` (1s → 60s exponential cap). The threshold is set well above the number of built-in queries so a single misbehaving query can't trip the reset on its own. Any successful run resets the streak. `ducklake_metrics_up` reports 1 while connected and 0 during reconnect; `/-/ready` flips true after the first successful connect and stays true thereafter (k8s shouldn't yank traffic for transient catalog flap, and there's no real "traffic" anyway).

HTTP exposition: `/metrics` (Prometheus), `/-/healthy` (k8s liveness — see below), `/-/ready` (k8s readiness — 200 once the scheduler's running). The handler reads from a registry stored on the server object (`srv.registry`) rather than the default Prometheus registry, so integration tests can use an isolated `CollectorRegistry`. `_start_http(port, host="")` defaults to all-interfaces; tests pass `host="127.0.0.1"` because `HTTPServer.server_bind` calls `socket.getfqdn(host)` which on some macOS DNS configs takes 5 seconds for `""`.

`/-/healthy` reflects actual scheduler progress, not just "process is up." A `_Liveness` holder is updated by `_run_query` (sets `current_query_start` at entry, clears it and sets `last_tick` at exit in a `finally` so failures still tick) and read by `_HealthHandler.do_GET`. The handler returns 503 when either (a) a single query has been in flight longer than the liveness timeout, or (b) no scheduler tick has happened in that long. Pre-scheduler-start the endpoint is unconditionally 200 so the startup probe doesn't kill the pod during initial connect backoff. The timeout (default 300s) is configurable via `--liveness-timeout-seconds` / `DUCKLAKE_METRICS_LIVENESS_TIMEOUT` and is sized to allow the slowest legitimate catalog query a comfortable margin. The pure decision lives in `_liveness_status(state, now)` so every restart-or-not case is unit-testable without an HTTP round-trip.

In duckdb catalog mode, DuckDB `memory_limit` MUST be set explicitly via `--duckdb-memory-limit` / `DUCKLAKE_METRICS_MEMORY_LIMIT` (e.g. `1GB`). DuckDB's default is ~75% of detected RAM, which in a cgroup-limited pod resolves to host RAM and the kernel OOM-kills the pod the moment DuckDB tries to grow. The value is validated ONCE at startup by `ducklake_maintenance._sanitize_setting_value` (alphanumeric + safe-punctuation charset only) before entering the connect-retry loop — putting the validation inside the loop would let the broad `except Exception:` swallow a bad value and retry forever in a 1-second sleep loop. Size the limit well under `resources.limits.memory` to leave headroom for the Python interpreter, the ducklake extension's in-memory catalog model (loads `ducklake_inlined_data_tables` entries at ATTACH time), and HTTP server buffers — ~250-500Mi typical.

Built-ins are deliberately table-unaware (D8 in `state-metrics-plan.md`): no `table_name` label anywhere. A user who needs per-table metrics adds them via the user YAML rather than threading table awareness into the built-in set.

## What This Is

A standalone Python app that replaces Kafka Connect for writing Kafka topic data to a lake table. Single thread, single loop, no framework. One deployment writes to exactly one DuckLake table.

Replaces: [PostHog/ducklake-kafka-connect](https://github.com/PostHog/ducklake-kafka-connect) (~1100 lines of lock management, scheduled executors, two-lock protocols imposed by the Kafka Connect framework).

## Why Not Kafka Connect

Kafka is already a queue with buffering, backpressure, and offset management built in. The entire Kafka Connect connector exists to re-implement worse versions of these things because the framework won't let you use them directly.

Connect owns the consumer. The connector is a plugin that implements `SinkTask.put()`. Connect calls `put()` with records; if it returns, Connect considers them handled. This creates:

- **No backpressure**: Can't say "not ready." Blocking in `put()` triggers consumer eviction + rebalance.
- **No explicit offset control**: Connect commits after `put()` returns, not after successful write. Data loss window.
- **No consumer configuration**: Can't set `ConsumerRebalanceListener`, can't control poll timing, can't use `pause()`/`resume()`.
- **Rebalance hell**: `close(revoked)` / `open(assigned)` while scheduler thread may still be flushing from old assignment.

- **Metrics hell**: Connect defines and only supports its own `KafkaMetric` for individual connectors. Exposed via JMX, not Prometheus. Getting useful latency percentiles requires a JMX Exporter sidecar, custom relabeling rules, and significant mangling to produce anything actionable.

The result: the connector reimplements a blocking queue with ~1100 lines of ceremony.

## Architecture

```
K8s StatefulSet (N replicas)
  └─ Pod (ordinal 0..N-1)
       └─ Single loop: consume() → JSON→Arrow → accumulate → flush → commit
```

```python
while not shutdown:
    records = consumer.consume(num_messages=N, timeout=remaining_until_flush)
    if records:
        batch = convert_to_arrow(records)
        batch = apply_filter(batch, cfg)                 # optional allowlist (no-op if unconfigured)
        pending.append(batch)

    if should_flush(pending):
        consolidated = pa.concat_tables(pending)
        consolidated = apply_sort(consolidated, cfg)     # optional ascending sort (no-op if unconfigured)
        sink.write(consolidated)                         # destination-agnostic
        consumer.commit(offsets, asynchronous=False)
        pending.clear()
```

- **No consumer groups.** Each pod computes its partitions from its StatefulSet ordinal and total partition count, uses `consumer.assign()`.
- **No threads, no queues.** Kafka is the queue. Backpressure is implicit: while flushing to the lake, the consumer simply doesn't call `consume()`. Kafka holds the data.
- **Offset commit** is explicit: only after a successful lake write.
- **If a pod dies**, its partitions stop being consumed until K8s restarts it. No rebalance.


## Key Design Decisions

### Credential Isolation

Millpond has two independent credential paths that must not interfere (the lake-data one takes a different shape per destination):

- **Kafka (MSK)**: SASL/OAUTHBEARER via IRSA. The `aws-msk-iam-sasl-signer-python` library uses the standard AWS credential chain (IRSA projected token → STS → temporary creds).
- **S3 (lake data)**: Static IAM credentials via `DUCKDB_S3_ACCESS_KEY_ID` / `_SECRET_ACCESS_KEY`. DuckDB's S3 secret does accept `PROVIDER credential_chain` for IRSA — the maintenance tools (`tools/ducklake_maintenance.py`) use that fallback when no static keys are set, for the per-tenant duckling path. The millpond writer itself still uses `PROVIDER config` with static keys because megaduck/viaduck have an IAM-user Secret synced via ExternalSecret and the writer's startup hasn't been migrated. Switching the writer to credential_chain is a separate change.
- **S3 (hoglake data)**: `HOGLAKE_S3_ACCESS_KEY` / `HOGLAKE_S3_SECRET_KEY`, and they are optional as a PAIR. pyhoglake's `S3Config` passes each key to pyarrow's `S3FileSystem` only when it is not None, so with neither set pyarrow uses the AWS SDK default credential chain — which in Kubernetes is the ServiceAccount's web-identity token (IRSA), the model the hoglake server itself uses. Static keys stay for MinIO (local dev, CI). `config.load()` refuses one without the other and names both variables. pyarrow refuses half a pair too (`S3FileSystem(access_key=...)` with no secret raises `ValueError`), but only when pyhoglake first builds the filesystem and without naming either variable — the config check is about where and how the failure lands, not about a silent fallback that does not exist. `HOGLAKE_S3_ENDPOINT` and `HOGLAKE_S3_REGION` are independent of the key pair — the region is still needed under IRSA, and since the pyhoglake 1.3.7 pin it matters MORE, not less. The `fast-upload` extra puts every object at or under 8 MiB up through boto3 instead of pyarrow, so there are now TWO clients on the write path, and `S3Config.put_client` gives the boto3 one the same explicit fields as `S3Config.filesystem` gives pyarrow: each key only when it is not None (so keys-absent still means "resolve from the default chain", which under IRSA is the ServiceAccount's web-identity token), the same endpoint override with the same path-style addressing, and the region when one is set. It also sets botocore's `ignore_configured_endpoint_urls`, because botocore honours `AWS_ENDPOINT_URL` / `AWS_ENDPOINT_URL_S3` and `S3FileSystem` reads none of them — without that one flush could put its small objects in one store and its large ones in another and register both under the same uris. What is NOT identical is the chain underneath: botocore's versus the AWS C++ SDK's inside Arrow, and with `region=None` Arrow resolves the bucket's region while botocore falls back to its own default and leans on S3's region redirect. So: set `HOGLAKE_S3_REGION`. The same split is why the startup probe's old claim — that it issues the write path's own call — is now only true for an object too large for the fast path; it still proves the grant and the credential source, which is what it is for. The names are deliberately non-standard for the same reason the DuckLake ones are (see the paragraph below): under `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` they would take precedence in the chain and shadow IRSA for MSK IAM auth. With neither key set, the hoglake write path and MSK auth resolve the SAME IRSA identity, which is the intent.
- **hoglake catalog**: `HOGLAKE_AUTH_TOKEN_URL` / `_CLIENT_ID` / `_CLIENT_SECRET` (client credentials, all three or none), or `HOGLAKE_AUTH_TOKEN`, or `HOGLAKE_AUTH_TOKEN_FILE` — exactly one source or none, validated in `config._hoglake_auth`, turned into millpond's `ClientCredentialsAuth` (pyhoglake's `ClientCredentials` contract plus waiting out the issuer's 429 `slow_down` / 503 for its `Retry-After`, bounded by `_MINT_ATTEMPTS` / `_MINT_BUDGET_S`), pyhoglake's `BearerToken` or millpond's `TokenFile` by `hoglake.make_catalog_auth`, and passed as `auth=` to BOTH `HoglakeClient`s from one object. None sends no header (fine under `HOGLAKE_AUTH_MODE=off|warn`, 401 under `enforce`). An append-only table token (`append` + `tab`) may use only the catalog GET, the table GET and its reads, and the two commit routes, so the resolve and the peek build the namespace handle with `_namespace_handle` (no request) instead of `Catalog.namespace()` (a listing, 403 for it), and every evolution ALTER answered 403 raises `SchemaChangeRefusedError`, a `sink.FlushHeld`: main.py's `_FlushHold` keeps the batch and its offsets, pauses the assigned partitions, keeps polling, retries every `_HOLD_RECHECK_S` after `reset_caches()`, and on success resumes and re-seeks each paused partition explicitly. Never degrade a 403 on an ALTER into dropping the column. Separate from the S3 keys above, which never reach the catalog.

The S3 credentials do not use the standard `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` — those take precedence in the credential chain and would shadow IRSA for MSK IAM auth. Do not change the S3 credential env var names to the standard AWS names.

`aws-msk-iam-sasl-signer-python` is an optional dependency (`pip install millpond[msk-iam]`) but the Dockerfile always installs it (`--extra msk-iam`). All production deployments use IAM auth. The optional dep is for local dev where boto3/botocore (~15MB) may not be wanted.

### Adaptive Backpressure

`backpressure.py` implements proportional batch sizing based on buffer fullness. The consume batch size scales linearly from `CONSUME_BATCH_SIZE` (max, when buffer is empty) down to 10 (min, when buffer is at flush threshold). No state machine, no mode switching — one formula:

```
fullness = pending_bytes / flush_size
batch_size = max(10, int(max_batch * (1.0 - fullness)))
```

This smooths throughput during catchup without manual tuning. During catchup, the buffer fills quickly, batch size drops, flushes happen frequently with small batches. At steady state, the buffer is mostly empty and batch size stays at max. OOM prevention comes from `queued.max.messages.kbytes` (set in consumer.py), which bounds librdkafka's internal fetch buffer per partition.

Metrics: `millpond_buffer_fullness` (0.0 = empty, can exceed 1.0 if buffer overshoots flush threshold) and `millpond_consume_batch_size_current` for monitoring.

### Language: Python

The hot path is all C/C++ (librdkafka, orjson, PyArrow, DuckDB). Python is glue — it touches each record once to pass a parsed dict into a list. Performance bottleneck is S3 write latency, not Python.

If Python ever shows up in profiles, the entire app ports to C with the same structure and similar line count — all libraries have C APIs.

#### Kafka Consumer Tuning

Two critical tuning knobs for confluent-kafka-python:

1. **Use `consume(num_messages=N)` batch API, not `poll()`**. The librdkafka C extension's per-call overhead is fixed, so one `consume(num_messages=N)` is cheaper than N `poll()` calls — the FFI-amortization argument is conceptual (it is not stated as such in the [docstring](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html#confluent_kafka.Consumer.consume), which only describes the API contract). The recommendation matches community consensus (see [confluent-kafka-python #580](https://github.com/confluentinc/confluent-kafka-python/issues/580) for the API-shape discussion). [#597](https://github.com/confluentinc/confluent-kafka-python/issues/597) reports a 4× throughput gap, but as ProcessPoolExecutor vs ThreadPoolExecutor under the GIL with both legs using `consume()` — not as `consume()` vs `poll()` — so don't cite it for the latter.

2. **Set `fetch.min.bytes` to 1MB+** (default is 1 byte). This is the single biggest throughput lever — reduces fetch request count dramatically by letting the broker accumulate data before responding. Trade latency for throughput. Pair with `fetch.max.wait.ms=500`. See [Kafka consumer config docs](https://kafka.apache.org/documentation/#consumerconfigs_fetch.min.bytes) and [Confluent throughput optimization guide](https://docs.confluent.io/cloud/current/client-apps/optimizing/throughput.html).

### Static Partition Assignment

Pod ordinal from StatefulSet hostname (e.g. `millpond-events-3` → ordinal `3`).

```python
my_partitions = [p for p in range(partition_count) if p % replica_count == ordinal]
```

**Partition count**: discovered at startup via `admin.list_topics(topic=cfg.topic, timeout=30)` (an `AdminClient`, not the consumer instance). No env var — eliminates desync risk if partitions are added server-side.

**Replica count**: set via `REPLICA_COUNT` env var (matches `spec.replicas` in the StatefulSet). This is operator-controlled and can't be discovered reliably from inside the pod.

Alternative considered: both as env vars (`KAFKA_PARTITION_COUNT`, `REPLICA_COUNT`). Simpler but creates a desync risk for partition count, which can change server-side without the env var being updated. Replica count doesn't have this problem — it's always set by the operator via kubectl.

Scaling requires updating both `spec.replicas` and the `REPLICA_COUNT` env var.

**`auto.offset.reset=earliest`**: required. With `assign()`, if a partition has no committed offset (new partition, or `GROUP_ID` changed), the default `latest` silently drops all existing data. `earliest` replays from the beginning — safe for at-least-once.

**`group.id`**: defaults to `millpond-{topic}-{ducklake_table}` (see `load()` in `config.py`). Used only for offset storage in `__consumer_offsets` (no consumer group semantics). Changing `group.id` loses all committed offsets and triggers a full replay from `earliest`.

**Monitoring caveat**: because we use `assign()` instead of `subscribe()`, standard consumer group monitoring tools (`kafka-consumer-groups.sh`, Burrow, etc.) show empty output or stale data. Use Millpond's own `millpond_consumer_lag` metric for lag monitoring, and `millpond_last_committed_offset` for offset tracking.

### Flush Triggers

Both time-based and size-based:
- **Size**: accumulated Arrow bytes in pending buffer ≥ `FLUSH_SIZE` (bytes, not records)
- **Time**: elapsed time since last flush ≥ `FLUSH_INTERVAL_MS`

`consume(timeout=remaining_until_flush)` handles both: it returns early with data (check size), or times out (check time). Single thread, no coordination needed. Synchronous commit (`asynchronous=False`) after each successful write — required for at-least-once correctness.

### Arrow Conversion

Ported from ducklake-kafka-connect's `SinkRecordToArrowConverter`:

1. Decompress LZ4-framed values: a value that starts with the LZ4 frame magic (`04 22 4d 18`) is decompressed with pyarrow's streaming LZ4 reader (`_decode_value`); any other value passes through untouched. WarpStream pipelines that repartition `clickhouse_events_json` (`team_split_ws`, `team_event_partitioned_ws`) write LZ4-framed values, because WarpStream bills writes and storage on uncompressed bytes. A corrupt frame, or one that decompresses past 32 MiB (`MAX_DECODED_VALUE_BYTES`; capture caps an event at 10 MiB), is skipped and counted with unparseable values (`records_skipped_total{reason="json_parse"}`). Decoding costs ~3 µs for a 10 KB event, against ~8 µs for its JSON parse.
2. Parse JSON via `orjson` (Rust, ~1GB/s)
3. `pa.Table.from_pylist()` builds the columnar batch — PyArrow infers the superset schema across all dicts
4. v1 types: integers → INT64, floats → FLOAT64, all strings → VARCHAR, nested objects → JSON. No timestamp detection (see Deferred Complexity)

**Important**: `orjson` parses JSON integers as Python `int`, so `pa.Table.from_pylist()` infers INT64 for integer-only columns. A column that's INT64 in batch N and FLOAT64 in batch N+1 (because one value was `1.5`) causes type wobble. `_normalize_numeric_types()` casts all integers to INT64 and all floats to FLOAT64 after `from_pylist()` to prevent this.

**Caveat**: `pa.Table.from_pylist()` infers the schema from the first record's keys only. `arrow_converter.py` works around this by pre-scanning all records to build the full key union and passing an explicit schema to `from_pylist()`. The pre-scan is effectively free (pointer iteration over dict keys).

**`pa.null()` columns are filtered.** `_drop_null_typed_columns()` runs after type normalization and drops any column whose Arrow type is `pa.null()`. In normal use `_build_schema` falls back to `pa.string()` for keys that are None in every record, so this filter is defensive: a column with no schema information is a column with no data, and dropping it at the converter costs nothing — the column gets reintroduced with a real type on the next batch that has a non-null value.

### The Sink

`main.py` constructs one sink via `sink.make_sink(cfg)` (`millpond/sink.py` — the seam recovered from the `final-iceberg` tag) and calls exactly three methods on it: `write(batch) -> int`, `reset_caches()`, `close()`. Two implementations: `DuckLakeSink` (`millpond/ducklake.py`) and `HoglakeSink` (`millpond/hoglake.py`, pyhoglake footer-shipping appends, text-only — VARIANT config is rejected at startup for this destination). Backend imports are lazy inside `make_sink` so each destination's pods skip the other's import cost; the dispatch and the protocol conformance are pinned in `tests/unit/test_sink.py`. `check_reserved_collision` and `SAFE_IDENTIFIER` live on the seam (schema.py re-exports the latter for its historical importers).

`HoglakeSink.write` takes one extra keyword the protocol does not require: `kafka_offsets`, supplied per call by `main._sink_write_kwargs` through the `write_kwargs` seam (the mechanism the icebox sink used at tag `final-iceberg`). It is the flush's identity — the sorted `(topic, partition, first offset, last offset)` quadruples covering everything in the pending buffer — and the sink hashes it, together with the destination table incarnation it resolved, into the commit's idempotency key. That is what makes a retry after a lost commit response a replay rather than a second publication. `_flush_key` argues the two halves of that name: the incarnation, because receipts outlive a table drop, and BOTH ends of each partition's range, because "everything up to N" is not a row set once a partition rewinds. How far the identity carries is in the module docstring — exact within a process, opportunistic across a restart, where the boundary is not reproducible in general — and `_commit_prepared` covers why transport failures are classified uncertain. `DuckLakeSink.write` takes the batch alone.

`HoglakeSink.write` takes a second extra keyword, `trigger`. It is not part of the identity. It is why main.py flushed now (`size` / `time` / `final`), supplied through the same `write_kwargs` seam, and it reaches only the snapshot's commit message. Keeping it out of the key is deliberate — the same rows flushed for a different reason are the same rows, and a restart that reaches the size trigger where the dead process reached the time trigger must still be recognized as a replay.

Every hoglake commit records a `message` beside the `author`, built by `format_commit_message` and set on the payload in `_prepare` (beside `author`, so it is frozen with the payload and a replay re-sends the same text). The format is two parts:

```
records=26402 files=31 partitions=31 arrow_bytes=268435456 codec=zstd-3 stats=deferred trigger=size millpond=v0.0.42 table=6f1b6d2e-4c5a-4f3e-9b7a-2d8c1e0a4f77
offsets clickhouse_events_json p3:4128819-4155470 p19:4130021-4156802 ... (32)
```

Line 1 is a fixed sequence of `key=value` pairs in a fixed order, with no space inside any value (only the version can carry one, so `_message_token` replaces whitespace there). Line 2 lists every partition range sorted by partition number, names the topic once, and ends with the range count; a flush spanning two topics writes one such line per topic. THE OFFSET RANGES ARE THE REASON THE MESSAGE EXISTS: a snapshot's author names the pipeline and its files name object keys, and nothing else ties a published snapshot to a position in the topic — so without them nobody can answer "is offset X in the lake", audit a replay after a crash, or reconcile a gap without reading parquet. Rules for anything that touches it: the text must stay DETERMINISTIC for a given flush (the in-process retry re-sends the frozen payload, and a rebuild in a new process must produce the same text, so nothing wall-clock, random or per-attempt may enter it); it is FORMATTED BEFORE THE UPLOAD in `_prepare` and only attached to the payload afterwards, because everything that can raise after `prepare_append_tables` must account for the objects it abandons (`_count_orphans`) and a formatting failure has no such arm — `test_a_formatter_failure_happens_before_any_upload` and a source-order assertion both pin that ordering; the offsets line is bounded at 16 KiB (`_MESSAGE_OFFSETS_LIMIT`), which holds about 780 ranges so that ONE pod owning a whole 512-partition topic (about 10.5 KiB) is never truncated, and over the bound it degrades to `... (+<k> more)` rather than growing, while the summary line is never truncated; `partitions` counts the partition tuples the fanout produced, which is 0 on an unpartitioned table and equals `files` under the one-file-per-tuple fanout (a `(None,)` tuple, which Iceberg gives a null source value, IS a partition and is counted); `files` is `len(groups)` and must not be read back off the payload, which would re-introduce a post-upload dependency; and `table=` is the destination incarnation (`self._table_uuid`), there for the same reason it is in the idempotency key — without it a range published into a dropped-and-recreated table produces a message byte-identical to its predecessor's. `codec=` (the parquet codec token) and `stats=` (`deferred` / `shipped`) are fixed per process, so they keep the message deterministic; both sit between `arrow_bytes=` and `trigger=`. The trigger vocabulary in the message is `size` / `interval` / `final` / `unknown` while `metrics.batches_flushed_total` labels the interval trigger `time` — `_MESSAGE_TRIGGERS` maps the two, in one place, because a rename of the live metric label breaks the existing series and gives no benefit. `millpond=` comes from `cfg.service_version`, read ONCE at construction, so the message and the OTLP `service.version` resource attribute can never disagree about which build wrote a snapshot. `arrow_bytes=` is `batch.nbytes` as `write()` received it (before the unwritable columns are dropped and `_inserted_at` is stamped), which is APPROXIMATELY the flush gate's `pending_bytes` and not equal to it: the gate measures per accumulated table and the sink gets the consolidated one, so the concat, its type promotion and the sort move it — about +0.75% for a sorted flush, about +10% with schema drift. Do not document it as the gate value. The shutdown flush passes `final` explicitly (main.py's finally block), which also makes `batches_flushed_total{trigger="final"}` a series that did not exist before — it used to count as an ordinary interval flush.

Every hoglake DDL carries attribution too (pyhoglake 1.4.0's `author` / `message` keywords): `create_catalog`, `create_namespace`, `create_table`, and every `Table.alter` — the spec declaration in `_declare_specs` and the `add_column` / `promote_column` alters of schema evolution. The author is `self._author`, the same `millpond/<table>/<ordinal>` the commits carry, so one snapshot listing answers both "who wrote this file" and "who created this table". The message is built by `_ddl_message(why, what, *settings)`: `<why>: <what>` followed by `; NAME=value` for each named setting, by its environment variable and in its own grammar, `unset` when it is (an unpartitioned table created because `HOGLAKE_PARTITION_BY` was missing is the case worth seeing). `why` is `startup for <topic>` (catalog), `first flush of <topic>` (namespace, table, spec declaration on a new table), `recovery for <topic> (table exists without its partition spec)` / `sort order` (the `_reconcile_specs` re-declaration), or `schema evolution from <topic>`. The spec message is named from the ops actually SENT, not the knobs, because a sort field missing from the schema drops the sort op. Same determinism rule as the commit message: nothing wall-clock or per-attempt. Hoglake REQUIRES both fields on drop, truncate, replacement of an existing table and retention reduction; millpond issues none of those, so nothing here is mandatory — but any future destructive caller must pass both or take a 422.

`HoglakeSink.__init__` makes two network calls before the pod can claim readiness: it resolves the catalog, then probes object storage once (`_probe_object_store`) with a zero-byte upload of a fixed marker key, `<data_path>/_millpond/probe`, through the `S3FileSystem` pyhoglake builds. Zero-byte upload, not a single PutObject: pyarrow's `open_output_stream` opens a multipart upload eagerly, so closing an empty stream sends CreateMultipartUpload → UploadPart(1, 0 bytes) → CompleteMultipartUpload — one empty part, accepted by S3 and MinIO, all three calls authorised by `s3:PutObject` (`s3:AbortMultipartUpload` is not exercised on the success path; it covers an upload that dies half-way). An upload, not a LIST, for three independent reasons: it issues a real write request under the sink's own credentials and so proves the grant the flush path needs (`s3:PutObject` under the data path, and nothing else); the sink's role carries write access under the data path and NOT `ListBucket`, so a LIST tests the wrong grant; and pyarrow's `get_file_info(FileSelector(..., allow_not_found=True))` maps a `NoSuchBucket` 404 onto an empty listing, so a bucket typo in `HOGLAKE_DATA_PATH` passed the probe and failed on the first flush — after the catalog row had frozen the bad path, which hoglake has no route to undo (`allow_not_found=False` does not distinguish the two either: an empty prefix raises the same `FileNotFoundError`). The marker key is fixed, so each boot overwrites it; hoglake ignores objects it never registered (`cleanup` drains only server-queued paths, `verify` is metadata-only), so it is inert, not orphan debt. Failure is a permanent `HoglakeSinkError` naming the marker URI, the catalog, the credential source ("static HOGLAKE_S3_* keys" vs "the AWS default credential chain (IRSA in Kubernetes)"), the SDK's error text and the setting to check (the bucket on `NoSuchBucket` — the data path is frozen in the catalog row, so `HOGLAKE_DATA_PATH` only matters while the catalog is being created; `HOGLAKE_S3_REGION` / `AWS_REGION` on `AuthorizationHeaderMalformed` or `PermanentRedirect`; the static keys on `InvalidAccessKeyId` / `SignatureDoesNotMatch`); never retried, never a liveness check. The probe's success line is the single startup log of the credential source — never the key — and there is no metric. A pyhoglake that stops exposing the private filesystem accessor is a hard startup failure, not a skipped probe: a guard that stops guarding on an attribute rename still reads as verified. ONE CLAIM THIS PARAGRAPH USED TO MAKE AND NO LONGER CAN: that the probe issues the SAME `open_output_stream` call the flush path uploads parquet with. Since the 1.3.7 pin the flush puts every object at or under 8 MiB up through boto3's `put_object` (`pyhoglake/upload.py`, `perform_upload`) and only a larger one through the stream, so the probe exercises the fallback transport and Arrow's credential chain rather than botocore's. The grant is identical and the explicit S3 configuration is identical — see the credential-isolation section for exactly how far that parity goes and where it stops (region resolution).

A STEADY-STATE HOGLAKE FLUSH MAKES ONE CATALOG REQUEST: the commit. Three things were removed to get there and they only work together. (1) `_prepare` calls `table.prepare_append_tables([(part, partition_values), ...])`, which encodes each already-partitioned Arrow table straight to a parquet buffer and uploads the buffers — no temp directory, no fsync, no re-read for the footer and no second re-read for the upload — with the uploads fanned out 64-wide (`PYHOGLAKE_UPLOAD_CONCURRENCY`, now validated at `config.load()` because pyhoglake refuses a bad value permanently on the first flush) and every object at or under 8 MiB sent as a single boto3 `PutObject`. Peak memory is about THREE Arrow-sized copies plus the parquet, not one plus the parquet: main.py's `consolidated` (held across the whole retry loop), `aligned` from `select().cast()` (a real copy for every column whose type changed), `groups` from `data.filter(mask)` per tuple, and every encoded buffer at once (pyhoglake validates every group before the first upload, which is what keeps a refusal from orphaning objects). What makes it a non-issue is the last term: the prod-us events writer's ~105K rows over ~271 partitions encode to a few MiB. The Arrow side is bounded by `MILLPOND_FLUSH_SIZE` — 100 MiB at the code default and ~1 GiB in the prod-us values file, which is the figure the 16 GiB pod sizing was done against, so do not read ~1 GiB as a property of the code. Do NOT "optimise" it back onto disk on the strength of the old comment's 100MB-doubling argument. (2) The commit KEEPS its `read_snapshot` — `payload.pop("read_snapshot", None)` is gone. `prepare_append_*` binds it to the snapshot the `TableInfo` was resolved at, and the server's conflict scan over that window answers precisely the question the sink used to re-read the table to answer. (3) Because the server answers it, the sink caches the destination's shape (`self._live_info`, read through `_table_info`, with `_adopt_info` as the one place columns and specs are taken from the same read) instead of reading it at the top of every `_prepare`, and `_check_destination_still_ours` — a second `table.info()` immediately before every commit, which is where the incarnation and partition-spec guards lived — is deleted outright. Every remaining read passes `totals=False`; the writer needs the uuid, the columns and the specs, and the totals are a count plus two sums over every live file row (~15M on prod-us), which was the whole cost of the call. THE CACHE HAS A TTL AND IT IS NOT HYGIENE — `_live_info_ttl_s` is a quarter of the catalog's snapshot retention, read from `Catalog._retention_seconds()` so it is the same cached value pyhoglake's own threshold uses, and the factor matters: pyhoglake refreshes `Table._cache` at retention/2, the commit's `read_snapshot` moves forward with that refresh, and a sink staler than pyhoglake would compute partition values under a spec the conflict window can no longer see. A quarter makes "this cache is never staler than `Table._cache`" hold by construction, because every refresh here goes through `table.info()`, which re-seeds that cache in the same call. `inf` (retention disabled) means never, and is correct: pyhoglake's cache never ages out either, so the basis stays pinned at the sink's own read and any later alter is inside the window. The clock is `self._monotonic`, injected so a test can cross the TTL without sleeping. The TTL refresh also runs `_reconcile_specs` on the info it just read (no second request), which is the only thing that makes the "config disagrees with the live layout => stop" tripwire fire on a long-lived pod rather than only at startup.

The guards did not go away, they moved onto the server's typed refusals (`_DESTINATION_MOVED`, handled in `_commit_prepared` by `_destination_moved`). The server side of the partition-spec guard: `AlterService.alterTable` mints exactly one `table_altered` change row per alter whatever the op list, and `CommitService.checkConflicts` counts `table_dropped`/`table_altered` on every touched table since `read_snapshot` — binding the row-content kinds only to a guarded request's DELETE targets, so for millpond's append-only commit every row the scan can match is DDL and the refusal is always `ddl_since_read_snapshot` rather than a bare conflict. DO NOT READ THAT AS "the basis covers spec drift on its own" — an earlier version of this paragraph did, and it was wrong. The window only covers drift inside it, and only the sink's TTL keeps every spec change inside it (see (3) above and `_live_info_ttl_s`); the two mechanisms are one guard, and removing either reopens silently mis-partitioned files that no later read can detect. What the server does do strictly better than the client-side check it replaced is the TIMING: the check runs inside the commit transaction under the catalog lock, so there is no residual window between checking and committing — which the client-side read admitted to having and could not close. Column drift is the one thing the basis is not needed for at all: pyhoglake compares the encoded footer against the destination schema built from its own read, so an unseen column is a `ValidationError` the alignment self-heal answers. A drop+recreate is covered by neither the window nor the TTL (the scan keys on the resolved, new table id) and is closed solely by `expected_table_uuid`. A drop+recreate is the one drift the basis does not cover (the scan keys on the resolved, new table id) and stays closed by `expected_table_uuid` -> 409 `table_recreated`, which `_prepare` pins to the resolved-and-reconciled incarnation. A basis below the expiry floor is a 410 `ReadSnapshotExpiredError`. All three are `re_prepare`, not retryable: the payload's basis is frozen, the floor only moves forward and an alter does not un-happen, so `_destination_moved` discards the payload (its uploads are orphans, counted), drops `self._live_info`, passes the `Table` to `commit_prepared` so pyhoglake drops ITS writer cache too, and raises ONE retryable `HoglakeSinkError` with the server's exception as `__cause__`. The conversion is load-bearing in both directions: `DdlSinceReadSnapshotError` subclasses `CommitConflictError`, which `is_retryable` calls retryable, so leaving it alone livelocks on a payload that can never be accepted; `ReadSnapshotExpiredError` subclasses `ExpiredError`, which `is_retryable` calls permanent, so leaving THAT alone crashes the pod on a flush a rebuild publishes cleanly. An ordinary `CommitConflictError` keeps the behaviour it always had here (the server judged it, so the payload is dropped and the flush rebuilds under fresh object names), which is why the isinstance arms are ordered subclass-first.

`millpond_hoglake_orphaned_files_total` now carries a `reason` label with one fixed value per abandonment site — `prepare_failed`, `commit_refused`, `ddl_since_read_snapshot`, `table_recreated`, `read_snapshot_expired`, `already_published`, `superseded`, `shutdown`. `_count_orphans` takes `reason` keyword-only beside the operator-facing `why` sentence, because the two answer to different readers (a dashboard groups by a small fixed vocabulary; the log line has to name this table and this fanout width). Summing over `reason` reproduces the old unlabeled series.

The sink's cached shape is dropped on EVERY `HoglakeError` out of `commit_prepared` — not only the typed refusals — because pyhoglake's own invalidation predicate is wider than the typed set: it drops `Table._cache` on a `re_prepare` refusal, on a 410, and on any non-retryable refusal whose `read_snapshot` matched that cache (`_basis_was_cached`), which takes in the reused-key 422 that `_accept_already_published` turns into SUCCESS and a 5xx, since `HoglakeError.retryable` is False on the base class. Any of those leaves pyhoglake re-reading on its next prepare and the sink not, so pyhoglake's basis moves forward first and the spec-drift hole reopens INSIDE the TTL. The rule is deliberately "any event that can drop pyhoglake's cache drops ours" (`_drop_cached_shape`) rather than a second copy of `_basis_was_cached`; it over-drops on a plain `commit_conflict`, which costs one read on a rebuild that refusal already forces. Transport failures are excluded: nothing was judged, pyhoglake's cache is untouched, and the payload is replayed verbatim with its basis frozen. A `table_recreated` refusal is the one that calls the full `reset_caches()` instead, because a recreation invalidates the IDENTITY: `_table_uuid` is what `_prepare` pins `expected_table_uuid` to and what `_flush_key` hashes, so dropping only the shape leaves a retry re-preparing against the corpse under the same key, refused identically for the whole budget.

A FRESH SHAPE IS NOT A RECONCILED SHAPE. `_adopt_info` is reached from schema evolution (`_add_column`, `_promote_column`, their alter receipts) and from `write()`'s alignment self-heal, all of which adopt whatever layout is live and re-stamp the TTL clock with no config check — so `_table_info`'s fresh-path early return used to skip `_reconcile_specs` for exactly the shapes that arrived without one, and a pod drifting columns often enough could postpone the TTL's reconciliation indefinitely while writing under an externally re-specced layout. The fresh path now compares `_spec_identity(info)` (partition + sort tuples, deliberately NOT columns — an `add_column` is not a layout change config has an opinion about) against `_reconciled_specs`, the verdict `_reconcile_specs` records, and re-runs the check when they differ. No table read, and once per actual spec change rather than once per flush.

Two costs, both deliberate and both measured by the local-stack suites rather than argued. A concurrent `add_column` by another pod now REFUSES the in-flight flush instead of being invisible to it, so a producer rollout spends one rebuild (and one flush's parquet) per racing DDL — `test_concurrent_writers_evolving_and_appending` drives `_write_with_retry` for exactly that reason, and a test that calls `sink.write` directly through a DDL race will see the refusal. And pyhoglake skips its own incarnation pre-flight while its writer cache is warm, so a drop+recreate is caught by the server at the commit rather than before the upload: that flush's objects are orphaned (`test_a_warm_cache_pays_one_flush_of_uploads_for_a_recreation` measures it against the bucket). The server's `HOGLAKE_REFUSE_BLIND_PARTITIONED_APPENDS` flag is the reason the basis is not optional for much longer: it refuses a partitioned append that carries no `read_snapshot`, and millpond was the fleet's reason for keeping it off.

The sink also publishes three optional hooks the retry loop duck-types off it, none of which `DuckLakeSink` implements: `is_retryable(exc)` (a veto — a permanent 422 re-raises immediately instead of burning the budget), `write_retry_budget()` and `retry_after_hint()`.

Per-Sink instance state: the table-ensured cache and the SchemaManager both live on the Sink instance, not at module level. Two Sink instances in the same process correctly do not share cache — each owns its own connection handle too. `reset_caches()` is called only by the write-retry loop in `main.py` after a failed write; the sink does not self-reset on internal recovery, it surfaces the failure and lets the retry path drive cache invalidation. One deliberate exception to what `reset_caches()` clears: `HoglakeSink`'s prepared-but-unpublished commit request survives it, because it is the record of an upload that already happened and replaying it verbatim is the entire point.

Empty-batch contract: callers must not invoke `write()` with a zero-row batch. `main.py` gates on `pending_records > 0` before flushing. Defensively, DuckLake creates the table eagerly on any call (including empty); the divergence from the gate isn't exercised in steady state, but the contract is documented on the `DuckLakeSink` docstring so any future caller knows it.

Reserved-column contract: source-schema columns must not collide with sink-managed metadata column names. `ducklake.py`'s `check_reserved_collision(batch_schema, reserved)` runs at the top of the module-level `write()` — raises `ValueError("Source schema column(s) [...] collide with DuckLake-reserved metadata column names...")` before any sink-specific work. `RESERVED_COLUMNS` is `{"_inserted_at", "year", "month", "day", "hour"}` — DuckLake produces only `_inserted_at` itself; the four partition cols stay reserved for historical reasons and because they're the conventional output names of the `DUCKLAKE_PARTITION_BY` expression. `SAFE_IDENTIFIER` (the regex for column names safe to embed in generated SQL) lives in `schema.py`.

### Optional record handling (filter + sort)

Two optional pre-sink stages, both implemented in `main.py` so the sink stays a pure write surface.

**Filter** (`_apply_filter` in `main.py`) runs immediately after `_convert_batch` and before records enter the pending buffer. Drops records whose value in `cfg.filter_keep_field` is not in `cfg.filter_values`. Tracks two skip reasons distinctly on `records_skipped_total`:

- `filter_field_missing` — column absent from batch schema, null for that row, or column type is not in the allowlist (integer / string / large_string only)
- `filter_excluded` — column present, value not in the allowlist

The column-type allowlist exists because PyArrow's `safe=True` cast happily coerces ints to bool/float/timestamp/date and silently produces semantically-wrong matches. Rejecting non-integer/non-string columns up front turns "silent surprising match" into "explicit `filter_field_missing` signal."

Cast direction is values → column (the small array to the big one's type), not column → fixed type. Three properties fall out of that:

1. Schema drift across batches is handled by construction (the cast is re-evaluated against the live column type each call, not against a type chosen at config load).
2. The hot path makes one pass over the column (the final `table.filter`) — `pc.is_in` returns null for null inputs natively, and `column.null_count` is O(num_chunks).
3. The cast site is wrapped in `try/except (ArrowInvalid, ArrowNotImplementedError, ArrowTypeError)` so an unexpected column shape lands a batch in `filter_field_missing` rather than killing the consume loop.

`MILLPOND_FILTER_DROP_FIELD_NAME` is reserved at the config layer (mutex with keep, both empty or exactly one set) and explicitly rejected at startup. The denylist implementation lives in a future commit; the namespace is locked today so that change doesn't require operator env-var churn.

**Include-values source** (`include_values.py`) supplies the allowlist `_apply_filter` reads — the values are now an explicit third argument, fetched per batch via `include_source.current()`, not read off cfg. `build(cfg)` returns exactly ONE object (`StaticIncludeValues` | `ShadowIncludeValues` | `HttpIncludeValues`, distinguished by `.mode`); main starts/stops it around the consume loop and `metrics.include_values_mode{mode}` reports which one actually runs (fleet queries must not pass vacuously on replicas that never got the URL).

Design spine is the consequence asymmetry: erroneous addition = surplus rows downstream ignores; erroneous removal = silent unrecoverable drop. The invariants, all tested in `tests/unit/test_include_values.py`:

- Additions apply on first sight; removals need `removal_confirm_polls` consecutive successful ACCEPTED polls absent. Failed polls and refused polls advance nothing — refusal must never pre-charge the countdown (N refused-empty polls + one junk value would otherwise mass-remove instantly).
- Pinned floor: the static config values are passed as `pinned` and are a PERMANENT part of the served set in authoritative mode (served set = polled ∪ static). Pins never enter the removal countdown (`current - remote - pinned` is the countdown domain) — exempt regardless of endpoint state, a pin the endpoint once served and later dropped stays. The `bulk_removal` guard is measured against the endpoint-MANAGED slice `current - (pinned - remote)`: endpoint-invisible pins are excluded (a large pin set must not mask a managed wipe) but endpoint-SERVED pins count (dropping 2 of its 12 must not read as 2-of-2 and refuse forever). A `bulk_removal` refusal still applies that poll's ADDITIONS (safe direction; starving a new team = silent drop with offsets committed) without committing countdown state — a genuine world-replacement stays refused because its removals remain a managed-slice majority, while genuine growth clears a disputed refusal. Empty-remote is ACCEPTED when the held set is pins-only (all-legacy deployment must sync, not crash-loop on startup timeout); refused as before when managed values are held. `__init__` rejects pins ⊄ bootstrap (a first-sight poll would bypass the type-flip guard and string-coerce the pins). Removing a pin is a config deploy, not an endpoint change. The shadow prober carries the same pins so its gauges predict the post-flip set; `include_values_pinned` / `include_values_pinned_only` survive the flip and are the authoritative-mode divergence signal (pins logged at startup for membership checks).
- Refusal guards (whole poll rejected, `include_values_refused_total{reason}`): `empty` (an empty array is never removal evidence and never an acceptable first state), `bulk_removal` (> half of a multi-value set confirmed at once — world-replacement goes through static config, not an unattended poll), `type_flip` (int↔str: one junk element flips `_normalize` to strings and the filter's values→column cast then fails, dropping ENTIRE batches as `filter_field_missing` with offsets still committed — the worst silent-loss path in the module).
- Authoritative `start()` BLOCKS until the first successful poll and raises on timeout — no proceed-on-bootstrap. The damping state is in-memory; a restart that silently ran on a stale static bootstrap would perform de-facto removals with zero polls of evidence. Halting is recoverable from Kafka; a silent drop is not.
- Shadow mode: `current()` serves the static set; the prober is a private attribute precisely so reading the polled set as authority requires reaching into `_private`, not a one-line mistake.
- Thread-safety: `current()` reads an immutable tuple swapped by attribute assignment (single writer = the poll thread); everything else is poll-thread-only. No locks.
- `_fetch` refuses redirects (urllib re-sends the auth header cross-host otherwise), caps the response at 4 MB, and jitters the poll ±10% so replica fleets don't herd.

Config validation (`_load_include_values_config` in `config.py`) refuses at startup: URL without keep-filter, MODE/auth without URL (an intended dynamic source silently degrading to static is a removal-by-omission), lone auth halves, non-numeric knobs. The URL⇒keep-field⇒non-empty-static-values chain is what makes the no-bootstrap path unreachable through config — `test_keep_filter_chain_guarantees_bootstrap` pins it.

**Sort** (`_apply_sort` in `main.py`) runs inside `_flush()` after `pa.concat_tables` but before `sink.write()`. The sink sees pre-sorted data; sink-side partition columns (year/month/day/hour, computed by the ducklake extension) are not in scope by design — operators specify sort keys against the source schema.

Missing-field handling: if any `cfg.sort_by` field is absent from the batch, the whole sort is skipped (rather than partially sorting on available keys, which would silently differ from intent). Records still flow through unsorted. The metric is `sort_skipped_total{reason="field_missing"}`, deliberately distinct from `records_skipped_total` because no data is being dropped — only the layout improvement is.

Log dedup: `_sort_missing_fields_warned` (module-level set) prevents per-flush log floods under sustained misconfiguration. One warning per distinct missing-fields pattern per pod lifetime; the metric is the always-on signal.

Cost: ~50–200 ms per flush at production batch sizes (mostly `pa.Table.take()`'s full-column rewrite); peak memory ~2× the flush buffer during the take. Sort coverage lives in `TestApplySort` in `tests/unit/test_main.py` — both stages run upstream of the sink boundary, so the sink stays a pure write surface.

### DuckLake Initialization

At startup, `ducklake.py` creates a temporary DuckDB secret of `TYPE postgres` and references it when attaching the catalog.

```python
import duckdb

from millpond._postgres import POSTGRES_SECRET_NAME, create_postgres_secret, redact_duckdb_postgres_errors

conn = duckdb.connect(config.ducklake_connection, config={"allow_unsigned_extensions": "true"})
conn.execute("LOAD httpfs")
conn.execute("LOAD ducklake")
conn.execute("LOAD postgres")
data_path_sql = config.ducklake_data_path.replace("'", "''")

with redact_duckdb_postgres_errors(config.rds_password):
    create_postgres_secret(
        conn,
        host=config.rds_host,
        port=config.rds_port,
        database=config.rds_database,
        username=config.rds_username,
        password=config.rds_password,
    )
    conn.execute(f"""
        ATTACH 'ducklake:postgres:' AS lake (
            DATA_PATH '{data_path_sql}', META_SECRET '{POSTGRES_SECRET_NAME}'
        )
    """)
```

Extensions are pre-installed in the Docker image at build time (no runtime network dependency). `httpfs` must be loaded before `ducklake` to avoid a race condition where ducklake tries to access S3 before httpfs is available.

### DuckLake Write

```python
conn.register('arrow_batch', table)
conn.execute("INSERT INTO lake.main.{table} SELECT *, NOW() AS _inserted_at FROM arrow_batch")
conn.unregister('arrow_batch')
```

Zero-copy Arrow scan. Table auto-created and evolved (ADD COLUMN, ALTER COLUMN SET DATA TYPE) to match Arrow schema. `_inserted_at` is added by the SQL `NOW()` at INSERT time, so rows in a single flush can have microsecond drift in their timestamps.

### Hive-Style Partitioning

If `DUCKLAKE_PARTITION_BY` is set, `_ensure_table()` runs `ALTER TABLE SET PARTITIONED BY (...)` after table creation. DuckLake writes files into Hive-style directories (`year=2026/month=3/day=23/hour=21/*.parquet`).

- Partitioning is applied on first write per pod lifetime (idempotent — `SET PARTITIONED BY` with the same expression is a no-op, safe for multiple pods and restarts)
- Typical expression: `year(_inserted_at),month(_inserted_at),day(_inserted_at),hour(_inserted_at)`
- `_inserted_at` is always a TIMESTAMP (set at write time via `NOW()`), so temporal functions work reliably
- Source `timestamp` fields are VARCHAR (not TIMESTAMP), so partition on `_inserted_at` not `timestamp`
- DuckLake handles partition routing automatically on INSERT — no changes to write path

### Table Schema Evolution

The ducklake-kafka-connect connector has two custom layers for schema evolution:

1. **`ArrowSchemaMerge`** — Unifies Arrow schemas within a single batch (records in the same flush with different shapes). Field union, numeric/timestamp type promotion, recursive struct/list/map merging.
2. **`DucklakeTableManager`** — Compares the unified Arrow schema against the DuckLake table and issues DDL (`ADD COLUMN`, `ALTER COLUMN SET DATA TYPE`). Caches known columns to avoid repeated `PRAGMA table_info` round-trips.

**DuckLake handles all the DDL natively.** The extension supports `ADD COLUMN`, `DROP COLUMN`, `ALTER COLUMN SET DATA TYPE` with widening-only enforcement (TINYINT→SMALLINT→INTEGER→BIGINT, FLOAT→DOUBLE, TIMESTAMP→TIMESTAMPTZ). Invalid promotions are rejected by the extension itself.

**Millpond simplifies this.** The connector's `ArrowSchemaMerge` exists because Kafka Connect can deliver heterogeneous records in the same `put()` call. In Millpond, `pa.Table.from_pylist()` handles intra-batch schema unification implicitly — PyArrow infers the superset schema across all dicts in the list.

**Batch consolidation is also free.** The connector has a 170-line `BatchConsolidator.java` that groups contiguous batches by schema compatibility and does vector-by-vector in-place append — because Java Arrow has no `concat_tables()` equivalent. In Python, `pa.concat_tables(pending)` does schema unification, type promotion, and concatenation in one call. Hundreds of lines of manual memory management and vector arithmetic replaced by a single function call.

The SchemaManager (`millpond/schema.py`):

1. `pa.Table.from_pylist()` infers superset schema across all records in the batch
2. Before write, compare `table.schema` against cached DuckLake table schema
3. New field → `ALTER TABLE ADD COLUMN IF NOT EXISTS`
4. Wider type → `ALTER TABLE ALTER COLUMN SET DATA TYPE` (DuckLake enforces widening-only)
5. Incompatible change → DuckLake rejects it, log + metric + skip (per-column; does not abort the flush)
6. `_inserted_at TIMESTAMP` added automatically, set to `NOW()` on write

Concurrency: DuckLake's idempotent DDL (`ADD COLUMN IF NOT EXISTS`) handles multi-pod races silently.

**Why schema evolution swallows per-column failures.** This is deliberate, not a bug: DuckLake runs one ALTER per column (`ADD COLUMN` or `ALTER COLUMN SET DATA TYPE`). Each statement is its own transaction. If column N's ALTER fails (e.g. an invalid narrowing the extension rejects), columns 1..N-1 have already committed; the rest can still proceed. Aborting the whole flush would discard the legitimate successes. So `SchemaManager.evolve()` logs the failure, bumps `errors_total{type="schema"}`, and continues with the remaining columns; the failed column simply stays at its old type and the batch's values for it land NULL (or get cast if DuckDB can coerce them).

**Column type coercion (`MILLPOND_TYPED_COLUMNS`).** JSON carries no type schema, so inference can diverge from the destination column, and DuckLake's widening-only evolution then rejects the narrowing `ALTER` every flush (logged + `errors_total{type="schema"}`, swallowed per the per-column failure path above) while the write stalls under DuckLake at INSERT. Two cases on the duckling backfill's `posthog.events`: date-times infer `VARCHAR` vs a `TIMESTAMPTZ` column, and `project_id` (the one numeric column the producer serializes as explicit JSON `null` — no serde skip) infers `VARCHAR` in an all-null batch vs `BIGINT`. `arrow_converter.coerce_typed_columns()` (called from `main.py` right after `convert()`, gated on the env var) pins named columns to a target type (`timestamptz`/`bigint`/`double`/`boolean`/`varchar`/`uuid`, via the `_COERCERS` registry) *before* `evolve()`, so the inferred type already matches the table and no ALTER is issued; it also makes millpond-created tables use the right type from the start. `timestamptz` parses the ClickHouse-events wire string (space-separated, UTC implied, 0/3/6 fractional digits) via cast-to-naive + `assume_timezone` (PyArrow's `strptime`/`%f` doesn't parse it; a direct tz-aware cast demands a zone offset); other targets are plain casts. `uuid` is the one target whose Arrow type is an EXTENSION type: it emits `pa.uuid()` (pyarrow's canonical UUID extension over `fixed_size_binary(16)`) from an ENUMERATED set of input shapes — canonical 8-4-4-4-12, 32 bare hex, either wrapped in `{}` or prefixed with the case-sensitive `urn:uuid:` — which is deliberately NARROWER than `uuid.UUID`'s grammar (see `uuid_bytes` below). That wire form is deliberate and is the reason the target needs no destination rule — DuckDB reads `pa.uuid()` as a native `UUID` column and pyhoglake maps it to hoglake's `uuid`, while plain `pa.binary(16)` would land as a DuckDB BLOB from byte-identical data. (It would also carry no parquet `LogicalTypeAnnotation.uuidType()` of its own, but that no longer decides the hoglake path: `_prepare` casts to a schema naming `pa.uuid()` and the cast upgrades the bare form. DuckLake is the reason the coercer emits one type rather than one per destination.) `schema._ARROW_EXTENSION_TO_DUCKDB` is what keeps the DuckLake DDL side from narrowing it back to VARCHAR every flush. On the hoglake path the annotation reaches the file since the pyhoglake 1.3.0 pin: `_prepare` casts to `columns_to_arrow_schema(info.columns)`, which now names `pa.uuid()` for a uuid column, so the extension column passes through unchanged. 1.3.0 accepts both spellings on append, so a pod predating the pin still writes to the same table. Before it, that schema named `pa.binary(16)` and writing the annotated form anyway had the file refused (`parquet.schema_arrow.equals(columns_to_arrow_schema(...))` is an exact compare) — the two sides had to move together, hence a version floor rather than a millpond-side fix. 1.3.0 requires pyarrow >= 21, which is why millpond's pyarrow floor moved with it. Because the target is an extension type, `_coerce_or_null`'s per-value fallback rebuilds through the STORAGE type — an extension scalar's `as_py()` is the logical object (`uuid.UUID`), which `pa.array` cannot lay back out. The same extension-ness is why every stage BETWEEN the coercer and the sink reaches past the column to its `fixed_size_binary(16)` storage, because no pyarrow compute kernel accepts an extension type: `_apply_sort` sorts the storage via `_sortable_key_projection` (bytewise order == canonical text order) and gained an `unsortable_type` skip arm as the backstop; `_apply_filter`/`_apply_drop_filter` run `is_in` over the storage with the configured values parsed by `arrow_converter.uuid_bytes`, and `config._require_uuid_filter_values` refuses a non-UUID static filter value at load (an unevaluable allowlist drops every batch, an unevaluable denylist denies nothing — both silent). `uuid_bytes` enumerates its accepted shapes instead of delegating to `uuid.UUID`, whose grammar strips `urn:`/`uuid:` from anywhere and every hyphen from anywhere and so silently remaps non-UUIDs; variant/version bits are deliberately unvalidated (ClickHouse `UUID` is opaque 128 bits). Finally, `hoglake._rewrite_column` handles BOTH directions of the uuid/string mismatch (`_UUID_REWRITES`), because the pin has to be as safe to roll back as it is to apply. Live `string` + batch `uuid` is an operator ADDING the pin to a table created from unpinned batches; live `uuid` + batch `string` is an operator REMOVING it, or one pod on a mixed fleet that has not taken the new config. Neither casts — `cast(pa.uuid() -> string)` reinterprets the bytes as UTF-8 and raises `Invalid UTF8 payload`, `cast(string -> fixed_size_binary(16))` raises `widths must match` — and both are deterministic on the batch, so `is_retryable` correctly calls them permanent and the flush crashes on attempt 1 with offsets uncommitted. Hoglake has no `string <-> uuid` promotion either way, so the LIVE column wins: the batch column is rewritten to its shape, `errors_total{type="schema"}` fires every flush, the warning is once per column per direction, and text that is not a UUID is nulled with an additional `errors_total{type="column_coercion"}`. Note a rewrite NORMALIZES: of the five accepted input shapes only an already-canonical lowercase hyphenated string survives a round trip unchanged. `ducklake._align_uuid_columns` is the DuckLake half and covers the rollback direction only — live UUID + VARCHAR batch is parsed through `coerce_typed_columns` (the same code the pin runs, so there is one opinion about which strings are UUIDs) BEFORE `evolve()`, so no ALTER is issued and the insert is a typed append. It is not optional: DuckDB's implicit VARCHAR->UUID cast is all-or-nothing (`ConversionException` for the whole insert on one bad value, every retry) and refuses `urn:uuid:` which our grammar accepts. The other DuckLake direction needs nothing — DuckDB casts UUID->VARCHAR natively on INSERT, at the cost of one refused ALTER per flush. On the filter side an unparseable value is dropped from the comparison and the rest of the set still applies (`errors_total{type="filter_value_invalid"}`); only a set with none left falls back to the filter's direction, the allowlist under `records_skipped_total{reason="filter_value_invalid"}`. `is_retryable` now names `pa.ArrowInvalid | pa.ArrowTypeError | pa.ArrowNotImplementedError` explicitly rather than catching two of the three by their `ValueError`/`TypeError` bases. A column already the target type, or absent from the batch, is skipped. Non-fatal and type-consistent per column: a present, configured column is always emitted as the target type — values that can't be cast are **nulled** (only the unconvertible ones; good values kept), never left as the source type, so buffered batches stay concat-compatible at flush (`pa.concat_tables`) instead of raising `ArrowTypeError` outside the write-retry path. Failures bump `errors_total{type="column_coercion"}` (loud via metrics) and never raise on the consume path (a raise there would unwind past the offset bookkeeping). Clean coercions count via `columns_coerced_total{target_type=...}`.

Source files for reference:
- `DucklakeTableManager.java` — DDL detection and execution
- `ArrowSchemaMerge.java` — intra-batch schema unification
- DuckLake extension `ducklake_table_entry.cpp` lines 698-770 — native type promotion rules

## Reference: PostHog Events Schema

The primary use case is consuming from the `clickhouse_events_json` topic. The schema is defined by the [PostHog ingestion pipeline](https://posthog.com/docs/how-posthog-works/ingestion-pipeline) and documented in the [data model](https://posthog.com/docs/how-posthog-works/data-model).

| Field | Type | Description |
|-------|------|-------------|
| `uuid` | String | UUIDv4/v7 event identifier |
| `event` | String | Event name (`page_view`, `$autocapture`, custom) |
| `properties` | String | **JSON-encoded string** — not a nested object |
| `timestamp` | String (ISO 8601) | When the event was captured |
| `team_id` | Int64 | PostHog project identifier |
| `distinct_id` | String | User identifier |
| `created_at` | String (ISO 8601) | Server receipt time |
| `elements_chain` | String | DOM hierarchy for autocapture events |
| `elements_hash` | String | Hash of elements chain |

Key observations:
- **`properties` is a JSON string within the JSON record**, not a nested object. From Millpond's perspective it's a VARCHAR column — no struct/map type inference needed.
- **Top-level schema is extremely stable.** All extensibility lives inside `properties`. New top-level fields are rare, validating the "schema rarely changes" assumption.
- **`_timestamp` and `_offset`** appear in ClickHouse's [Kafka table engine](https://posthog.com/docs/how-posthog-works/clickhouse) but are Kafka metadata not present in the message payload. Millpond adds `_inserted_at` instead.

Source: [PostHog architecture](https://posthog.com/docs/how-posthog-works), [plugin-server](https://github.com/PostHog/plugin-server) (event producer).

## Metrics

Prometheus via `prometheus_client`, HTTP on port 8000.

| Metric | Type | Description |
|--------|------|-------------|
| `millpond_records_consumed_total` | Counter | Records polled (by partition) |
| `millpond_records_written_total` | Counter | Records written to the lake |
| `millpond_batches_flushed_total` | Counter | Flush cycles completed (by trigger: `size` or `time`) |
| `millpond_records_skipped_total` | Counter | Records skipped (by reason: json_parse (incl. corrupt or oversized LZ4 frames), unsafe_field_name, variant_companion_collision, filter_*) |
| `millpond_errors_total` | Counter | Errors by type (kafka, write_retry, offset_commit, schema, …) |
| `millpond_arrow_conversion_seconds` | Histogram | Time to convert JSON to Arrow table |
| `millpond_flush_duration_seconds` | Histogram | Time per lake write |
| `millpond_flush_size_bytes` | Histogram | Arrow bytes per flush |
| `millpond_flush_size_records` | Histogram | Records per flush |
| `millpond_flush_files` | Histogram | Objects (parquet files) written per flush (hoglake destinations only) |
| `millpond_flush_file_rows` | Histogram | Rows per object written, one observation per object (hoglake destinations only) |
| `millpond_pending_bytes` | Gauge | Current pending Arrow bytes awaiting flush |
| `millpond_flush_held` | Gauge | 1 while the pending flush is held (offsets uncommitted, consumption paused), by `reason` |
| `millpond_consumer_lag` | Gauge | Highwater - committed (by partition) |
| `millpond_last_committed_offset` | Gauge | Last committed offset (by partition) |
| `millpond_schema_columns_added_total` | Counter | Columns added via schema evolution |
| `millpond_schema_columns_widened_total` | Counter | Columns widened via schema evolution |
| `millpond_rdkafka_replyq` | Gauge | Ops waiting for broker response (librdkafka) |
| `millpond_rdkafka_msg_cnt` | Gauge | Messages in internal librdkafka queues |
| `millpond_rdkafka_msg_size` | Gauge | Bytes in internal librdkafka queues |
| `millpond_rdkafka_broker_rtt_avg_seconds` | Gauge | Broker round-trip time average (by broker) |
| `millpond_rdkafka_broker_rtt_p99_seconds` | Gauge | Broker round-trip time p99 (by broker) |

## Known Risks and Mitigations (Architect Review)

### Critical

| Risk | Mitigation |
|------|------------|
| Partition count desync | Partition count discovered via `admin.list_topics()` at startup — no env var. `REPLICA_COUNT` env var must match `spec.replicas`; desync causes uneven assignment but not data loss (some partitions double-assigned, some unassigned). |
| Concurrent DDL from multiple pods (two pods both evolve schema simultaneously) | `ADD COLUMN IF NOT EXISTS` is idempotent — multiple pods racing is harmless. `ALTER COLUMN SET DATA TYPE` widening to the same target is also idempotent. Cannot designate a single schema-owner pod because schema discovery is distributed (new fields can appear in any partition). In practice, schema changes are rare — the primary use case (events) uses a stable schema that relies on maps/dictionaries for extensibility rather than adding columns. |
| Liveness probe only checks prometheus HTTP, not app health | **Mitigated.** `/healthz` and `/readyz` endpoints at `millpond/server.py` check `last_poll` recency against `max_poll_age_s=300`; pod reports 503 if no poll in the last 5 minutes. |

### High

| Risk | Mitigation |
|------|------------|
| Duplicate writes on crash (INSERT succeeds, commitSync doesn't) | At-least-once is the design point. Duplicates bounded by flush interval. Downstream consumers must tolerate duplicates. |
| Shutdown sequencing must be explicit | SIGTERM sets shutdown flag → exit loop → flush pending → commit → close consumer. `terminationGracePeriodSeconds: 120` covers S3 latency. The `millpond` entry point is `main.run`: main(), then `os._exit`, skipping atexit hooks. pyarrow's atexit S3 finalization never returns with IRSA web-identity credentials and a live S3FileSystem (apache/arrow#50188), and it holds the GIL while it blocks, so it can't be bounded from Python; before this, every hoglake pod sat out its full grace period. |
| Offset tracking must be max-per-partition across accumulated batches | Track `dict[TopicPartition, offset]`, update with max on each batch append. |

### Medium

| Risk | Mitigation |
|------|------------|
| Poison records (malformed JSON) | `orjson.loads()` failure skips record, increments `millpond_errors_total{type=json}`, logs. Does not kill batch or pod. |
| Memory limits (pending batches + DuckDB + PyArrow + librdkafka) | Pending size bounded by `FLUSH_SIZE`. Steady-state ~250-300MB (Python ~30MB, librdkafka ~50-100MB, pending Arrow ~100-128MB, DuckDB ~20-30MB). 512Mi limit with 256Mi request. |

### What We Lose

| Feature | Impact |
|---------|--------|
| Consumer-level fan-out (N consumers for M partitions where N > M) | Not needed. A single Python consumer handles 500K+ msg/sec; per-partition peak is ~9.5K. Fan-out would require consumer groups, which we've eliminated. |
| Auto-healing (consumer group reassigns partitions from failed consumers) | A failed pod's partitions stop being consumed until K8s restarts it. If a partition can't consistently be read, that's a Kafka-side problem, not a consumer architecture problem. |
| DLQ (dead letter queue) | See below. |

#### Why We Don't Implement a DLQ

Kafka Connect provides DLQ [for free](https://www.confluent.io/blog/kafka-connect-deep-dive-error-handling-dead-letter-queues/), but in practice DLQs are an anti-pattern for pipelines with ordering and at-least-once guarantees.

**DLQs break ordering.** Rerouting a message to a DLQ and reprocessing it later means it arrives out of order relative to newer events. For idempotent data (logs) that's tolerable. For anything with ordering semantics, [it's catastrophic](https://www.kai-waehner.de/blog/2022/05/30/error-handling-via-dead-letter-queue-in-apache-kafka/). You can't re-insert a message into its original partition order.

**DLQs become silent graveyards.** They're [enabled after the first outage, then nobody monitors them](https://www.confluent.io/learn/kafka-dead-letter-queue/). The topic exists but nobody watches it grow. Without a recovery workflow, they just accumulate unresolved messages.

**DLQ floods are almost always one root cause.** [Debugging 25,000 failed DLQ messages](https://skey.uk/post/kafka-dead-letter-queue-troubleshooting-guide/) typically reveals 1-2 underlying issues amplified by batch processing and retries. The DLQ is a noisy symptom log, not a resolution mechanism.

**DLQs defer decisions, they don't help make them.** You still need to investigate, fix, and replay. At which point you could have just fixed the root cause and replayed from Kafka offsets directly — which is exactly what `assign()` + explicit offset commit gives you for free.

Even [Confluent's own docs](https://www.confluent.io/learn/kafka-dead-letter-queue/) admit the feature is "currently limited in scope," and Confluent's Kai Waehner [explicitly calls out](https://www.kai-waehner.de/blog/2022/05/30/error-handling-via-dead-letter-queue-in-apache-kafka/) using DLQ for backpressure as an anti-pattern.

**Millpond approach:** Poison records get logged, metricked (`millpond_records_skipped_total`), and skipped. If the skip rate spikes, fix the root cause and replay from committed offsets.

### Deferred Complexity (not for v1)

| Feature | Status |
|---------|--------|
| Type promotion (int8→int16→int32→int64→float) | v1: integers normalized to INT64, floats to FLOAT64, all strings VARCHAR, nested objects JSON. Add finer promotion later if storage costs justify it. |
| Timestamp detection heuristic | v1: store as VARCHAR. Let query engine cast. The ISO8601 regex will misfire on non-timestamp strings that happen to match the pattern. Add opt-in timestamp columns later. When adding this, port the ID field heuristic from ducklake-kafka-connect's `SinkRecordToArrowConverter`: fields ending in `_uuid`, `uuid`, `_id`, `id`, `_key`, `key` must be forced to VARCHAR to prevent UUID strings like `"2024-02-28T23:59:59Z"` from being mis-inferred as timestamps. |

## DuckDB Logging

Unlike the JVM client (which supports custom log storage callbacks — see `duckdb-jvm`'s `NativeLogRouter.kt`), the Python client only supports `memory`, `stdout`, and `file` log storage. No way to route DuckDB internal logs into Python's `logging` module.

For now, DuckDB logging is left at defaults. If needed, enable with `CALL enable_logging(storage='stdout')` and DuckDB will write to stderr in CSV format alongside Python's structured logs.

## Releases

Every merge to `main` triggers `.github/workflows/release.yaml`:

1. Auto-bumps patch version from latest git tag (`v0.0.1` → `v0.0.2`)
2. Builds a source tarball (`millpond-v0.0.X.tar.gz`) containing `pyproject.toml`, `uv.lock`, and all source — attached to the GitHub release
3. Builds and pushes Docker image to `ghcr.io/posthog/millpond:<tag>`, `:<commit-sha>`, and `:latest`
4. Dispatches `commit_state_update` to PostHog/charts with the manifest digest, so `state/millpond.yaml` records `<commit>@sha256:<digest>` and ArgoCD rolls the pinned image (prod-approval gated). Deployment must not follow the mutable `:prod`/`:latest` tags.
5. Creates GitHub release with auto-generated changelog

The tarball is the primary artifact for external Docker builds (e.g. `posthog-cloud-infra`). It includes the lockfile so `uv sync --frozen` produces reproducible installs with pinned binary wheels. Do not distribute standalone wheels — they lack the lockfile and resolve unpinned deps from PyPI.

## Promoting to Prod

Dev tracks head automatically: the `commit_state_update` dispatch above
writes `state.millpond.image.sha` in PostHog/charts and the deploy bot
promotes `image.dev` (mw-dev rolls immediately). Prod is manual by
policy — `state/millpond.yaml` sets `require_prod_approval: true`, so
the ONLY path to prod is the charts repo's `promote-to-prod.yml`
workflow, gated by required reviewers on the
`prod-promote-managed-warehouse` GitHub environment. Results post to
#alerts-managed-warehouse. (Same mechanism as duckgres and viaduck.)

1. **Resolve the ref** — the promotable ref is the multi-arch manifest
   digest recorded in the state file, never a per-arch digest:

   ```bash
   STATE=$(gh api -H "Accept: application/vnd.github.raw" \
     /repos/PostHog/charts/contents/state/millpond.yaml)
   DEV=$(echo "$STATE" | yq '.state.millpond.image.dev')
   PROD=$(echo "$STATE" | yq '.state.millpond.image.prod')
   echo "dev:  $DEV"; echo "prod: $PROD"
   # The <git-sha> prefix of $DEV must be the millpond main commit you
   # intend to ship. If dev lags sha, the CD/deploy-bot hop hasn't
   # landed yet — wait.
   ```

2. **Show the delta going out**: `git log --oneline "${PROD%%@*}..${DEV%%@*}"`

3. **Fire the promotion** (parks at the approval gate; nothing deploys yet):

   ```bash
   gh workflow run promote-to-prod.yml -R PostHog/charts \
     -f app=millpond -f image="$DEV"
   ```

   Open the run page (`gh run list -R PostHog/charts
   --workflow=promote-to-prod.yml --limit 1 --json url --jq '.[0].url'`)
   and have a required reviewer approve the pending deployment. Never
   self-approve programmatically on the operator's behalf.

4. **Watch and verify**: `gh run watch <run-id> -R PostHog/charts
   --exit-status`, then confirm `image.prod` in the state file moved.
   ArgoCD rolls the prod StatefulSets; `kubectl -n millpond get pods -w`
   for verification beyond ArgoCD. Rollback = promote the previous
   known-good ref (visible in `git log -- state/millpond.yaml` in the
   charts repo) through the same workflow.

Two millpond-specific notes:

- The `viaduck-metrics` Deployment (viaduck namespace) runs THIS image
  at millpond's prod pin — it hosts `tools/ducklake_metrics.py`. A
  millpond prod promotion rolls that daemon too.
- The repo-local `.github/workflows/promote-to-prod.yaml` (registry
  retag of `:prod`) is NOT the fleet deploy path anymore; the mutable
  `:prod` tag remains only for consumers that deliberately pull it
  fresh per run (maintenance CronJobs). The ingest StatefulSets follow
  the digest-pinned state file only.

## Deployment Strategy

Rolling updates are a poor fit for static partition assignment — during the roll, pods run with different `REPLICA_COUNT` values, causing temporary double-assignment (duplicate writes) or gaps. Since Kafka is the durable buffer, a simpler strategy works:

1. **Canary**: Deploy one pod with the new version. Verify it consumes and flushes correctly (check metrics, lag, error rate).
2. **Graceful shutdown**: Scale the StatefulSet to 0. All pods flush pending writes, commit offsets, and exit. Partitions stop being consumed — Kafka holds the data.
3. **Full redeploy**: Update the image/config, scale back up. Each pod picks up from committed offsets. Zero data loss.

Downtime = time to drain + time to start new pods. With `terminationGracePeriodSeconds: 120` and typical S3 flush latency, expect ~2-3 minutes of no consumption. Kafka buffers this trivially.

**Never `kubectl scale` without updating `REPLICA_COUNT`.** Use Helm to manage both atomically. If someone scales without Helm, partitions will be unevenly or doubly assigned until corrected.

## HTTP Server

Prometheus metrics and health checks on port 8000 via a custom `http.server.HTTPServer` (`prometheus_client.start_http_server()` doesn't support custom routes):

- `GET /metrics` → Prometheus exposition format (via `prometheus_client.generate_latest()`)
- `GET /healthz` → liveness: 200 if started and last poll within `max_poll_age_s` (300s), 503 otherwise
- `GET /readyz` → readiness: 200 if started and last poll within `max_poll_age_s` (300s), 503 otherwise. A consumer with no incoming data is still ready — it's sitting in its consume-write loop.

## Toolchain

- **Flox**: System dependencies (Python 3.12+, uv)
- **uv**: Python package management. `pyproject.toml` is source of truth, `uv.lock` is committed.

## Dependencies

| Package | Why |
|---------|-----|
| `confluent-kafka>=2.6` | librdkafka Python wrapper |
| `duckdb==1.5.5` | DuckDB Python client (pinned; the ducklake extension is sensitive to minor-version moves) |
| `pyarrow>=21.0` | Arrow tables, zero-copy DuckDB integration (floor set by pyhoglake 1.3.0) |
| `pyhoglake[fast-upload]>=1.4.6` | Hoglake destination client. 1.3.0 was the first floor, so a uuid column's parquet carries the UUID logical annotation; 1.3.7 adds `prepare_append_tables` (Arrow -> buffer -> one `PutObject`, 64 uploads in flight), the typed commit refusals that let the sink stop re-reading the table before every commit, and `info(totals=False)`; 1.4.0 adds `author` / `message` on every DDL call, which the sink passes on creation and every alter; 1.4.4 adds `compression=` / `compression_level=` and `parquet_write_options`; 1.4.5 adds `deferred_stats=` on `prepare_append_tables` (`HOGLAKE_DEFERRED_STATS`) and the typed `IdlessFilesPresentError` the alter path catches; 1.4.6 accompanies the hoglake SERVER 1.4.6 change that narrows that refusal to a live file PROVEN id-less (never pending hydration), so it is permanent and the sink treats it so; deferred stats require that server version, which no client floor can check. The `fast-upload` extra is boto3: without it pyhoglake warns and falls back to pyarrow's three-request multipart writer for every small object |
| `orjson>=3.10` | Fast JSON parsing (Rust) |
| `prometheus-client>=0.21` | Metrics exposition |
| `pytz>=2024.1` | Required by duckdb's TIMESTAMPTZ Python conversion (1.5.x doesn't accept stdlib zoneinfo) |
| `pyyaml>=6.0.3` | `tools/ducklake_metrics.py` query definitions |
| `opentelemetry-sdk>=1.30` | Structured-log OTLP export plumbing for millpond's PostHog Logs export |
| `opentelemetry-exporter-otlp-proto-http>=1.30` | OTLP/HTTP exporter — ships millpond logs to PostHog Logs when `POSTHOG_PROJECT_TOKEN` is set |
| `opentelemetry-instrumentation-logging>=0.50b0,<0.64` | Ships the non-deprecated `LoggingHandler` (SDK 1.42 deprecated the `sdk._logs` one); ceiling bounds surprise since the handler's module path isn't the package's documented public surface |

## hoglake Wire Contract

The upcoming hoglake integration consumes the catalog through
`pyhoglake` (PyPI, our client — PostHog/hoglake, `pyhoglake/`). The
wire contract is the server's OpenAPI spec, pinned per release tag:

- v1.2.0: <https://raw.githubusercontent.com/PostHog/hoglake/v1.2.0/server/src/main/resources/openapi/hoglake.yaml>
- A live server also serves its own copy at `/openapi.yaml`.

The `[tool.uv]` `exclude-newer` cooldown excludes a fresh release, so
`exclude-newer-package` carries a fixed-date carve-out for `pyhoglake`.
BUMP BOTH TOGETHER: the version floor in
`[project].dependencies` and that date. A floor the cooldown cannot
reach makes `uv lock` fail with a resolution error that says nothing
about the date.

## Project Structure

```
millpond/
├── pyproject.toml            # Dependencies and metadata (uv source of truth)
├── uv.lock                   # Resolved dependency lock (committed)
├── .flox/                    # Flox environment
├── .github/workflows/
│   ├── ci.yaml               # Format, lint, unit tests on PR/push
│   └── release.yaml          # Auto-version, tarball, Docker image, GitHub release
├── Dockerfile                # Builds one image with the `millpond` console-script entry point
├── docker-compose.yaml       # DuckLake dev stack (Kafka, Postgres, MinIO, Grafana)
├── docker-compose.ssl.yaml   # Overlay adding SSL Kafka to docker-compose.yaml
├── k8s/
│   ├── statefulset.yaml
│   ├── service.yaml          # Headless service for StatefulSet
│   └── pdb.yaml              # PodDisruptionBudget
├── millpond/                 # The writer
│   ├── __init__.py
│   ├── main.py               # Entry point, main loop, signal handling
│   ├── config.py             # Env var → dataclass; startup validation
│   ├── arrow_converter.py    # JSON → PyArrow Table (orjson + from_pylist + numeric normalization)
│   ├── sink.py               # Sink protocol + make_sink dispatch (shared seam helpers)
│   ├── ducklake.py           # DuckLake backend: connect, write, DuckLakeSink class
│   ├── hoglake.py            # Hoglake backend: HoglakeSink over pyhoglake (text-only)
│   ├── schema.py             # DuckLake SchemaManager
│   ├── consumer.py           # Kafka consumer + AdminClient for partition discovery
│   ├── backpressure.py       # Adaptive batch sizing
│   ├── metrics.py            # Prometheus metric definitions
│   ├── logging_config.py     # Two-phase logging setup + PostHog Logs OTLP attach
│   ├── structured_logging.py # JSON formatter + optional OTLP/HTTP export to PostHog Logs
│   └── server.py             # HTTP server for /metrics, /healthz, /readyz
├── tools/
│   ├── ducklake_maintenance.py     # DuckLake maintenance CLI (K8s CronJob, uses installed millpond._postgres)
│   ├── ducklake_maintenance.sql    # Macros loaded at session start
│   ├── ducklake_metrics.py         # DuckLake state metrics: daemon or --once push; direct-Postgres or DuckDB catalog mode (DuckLake-only)
│   ├── justfile                    # Interactive wrapper for ducklake_maintenance.py + DuckDB CLI shell
│   └── sizing-calculator.html      # Interactive flush/object sizing calculator
├── tests/
│   ├── unit/                 # Fast, no external deps
│   ├── integration/          # In-memory DuckDB write/metrics tests (no docker), throwaway-Postgres catalog suites (postgres_server.py) + docker-gated hoglake server suite
│   ├── hoglake_stack/        # Throwaway hoglake compose stack (project millpond-hog-it, high 127.0.0.1 ports)
│   └── e2e/                  # Full docker-compose DuckLake stack via testcontainers + hoglake pipeline e2e
└── test/                     # Dev fixtures (producer.py, ducklake-init.sql)
```

`tools/` scripts are DuckLake-specific (maintenance and state-metrics).
