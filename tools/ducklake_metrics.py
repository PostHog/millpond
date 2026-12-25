#!/usr/bin/env python3
"""DuckLake state-metrics daemon / one-shot exporter.

Two modes over the same query set:

- Daemon (default): long-running scheduler + /metrics HTTP server, one
  process per tenant (the legacy deployment model).
- ``--once``: run every query once and POST the exposition payload to a
  Prometheus-import endpoint (``--push-url``, e.g. VictoriaMetrics
  vmagent ``/api/v1/import/prometheus``) — the per-tenant metrics
  CronJob's mode, mirroring the maintenance cron's scoped-lifecycle
  model. Metric names and the ``tenant`` label are identical across
  modes, so dashboards don't care which produced the samples.

Periodically (or once) runs a fixed set of catalog-side
queries against a DuckLake and exposes the results as Prometheus gauges.
Built-in queries cover lake-shape signals (size-band distribution,
compaction-tier candidate counts, pending-deletion queue depth, snapshot
age) and the size of the catalog database's Postgres system catalogs.
Operators can supply additional queries via a YAML file referenced by
``DUCKLAKE_METRICS_CONFIG``.

Catalog mode (``--catalog-mode`` / ``DUCKLAKE_METRICS_CATALOG_MODE``):

- ``postgres``: a direct psycopg connection to the catalog database
  (``ducklake_maintenance._pg_direct_connect``, application_name
  ``millpond-metrics``). DuckDB is never opened and there is no DuckLake
  ATTACH; each query's Postgres form (``server_sql``, against
  ``public.*``) runs in its own read-only transaction with a
  ``statement_timeout`` and a ``lock_timeout``. The ATTACH reads the whole
  Postgres system catalog, which on a catalog with many inlined-data tables
  exceeds the job's memory limit — so this mode keeps metrics flowing
  exactly when the catalog is unhealthy. ``--duckdb-memory-limit`` is
  ignored.
- ``duckdb``: ``ducklake_maintenance.connect()`` — the lake + postgres
  ATTACH, S3 secret, and session tunables that ducklake_maintenance.py runs
  under (see that module's docstring for the env-var contract: RDS_* and
  DUCKDB_S3_REGION required; DUCKDB_S3_ACCESS_KEY_ID/_SECRET_ACCESS_KEY
  optional — omit both to use DuckDB's credential_chain provider). Needed
  for dev/file lakes and for user queries with only a DuckDB form.
- ``auto`` (default): postgres when DUCKLAKE_RDS_HOST is set and every
  selected query has a Postgres form, duckdb otherwise.

Metric names, labels and the ``tenant`` label are identical across catalog
modes and run modes.

Caveat for long-running duckdb-mode deployments: ``connect()`` resolves S3
credentials via ``CREATE SECRET`` at startup. Under credential_chain, the
SDK-resolved temporary credentials (e.g. an IRSA STS token) are valid for
~1h and are NOT refreshed by the secret over the connection lifetime. Once
the underlying creds expire the daemon will see ExpiredToken errors and
only recover after the consecutive-failure threshold trips a reconnect.
The compactor CronJob is unaffected (short-lived). Refresh handling is a
known follow-up. Postgres mode does not touch S3.

Optional:
  DUCKLAKE_METRICS_PORT                  — HTTP listen port (default 9100)
  DUCKLAKE_METRICS_CONFIG                — path to user-supplied queries YAML
  DUCKLAKE_METRICS_DISABLE               — comma-separated query names to skip
  DUCKLAKE_METRICS_CATALOG_MODE          — auto (default) | postgres | duckdb
  DUCKLAKE_METRICS_PG_STATEMENT_TIMEOUT  — postgres mode, seconds (default 30)
  DUCKLAKE_METRICS_PG_LOCK_TIMEOUT       — postgres mode, seconds (default 5)
"""

from __future__ import annotations

import argparse
import contextlib
import heapq
import itertools
import logging
import os
import re
import signal
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import duckdb
import ducklake_maintenance
import psycopg
import yaml
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    REGISTRY,
    CollectorRegistry,
    Counter,
    Gauge,
    generate_latest,
)

log = logging.getLogger("ducklake_metrics")

# Query names whose server_sql fallback has already been logged — the
# fallback is retried every run (self-healing if the attach appears after
# a reconnect) but only worth one log line per process.
_SERVER_SQL_FALLBACK_LOGGED: set[str] = set()


# Built-in queries are embedded so the binary is self-contained; they parse
# through the same loader as user YAML so the two paths can't diverge.
#
# SQL refers to the metadata schema by its literal name. ducklake_maintenance.connect()
# always ATTACHes the lake as ``lake``, which fixes the schema as
# ``__ducklake_metadata_lake`` (per ducklake_maintenance.py's METADATA_SCHEMA). Built-in
# queries hardcode that name; user-supplied queries are passed through verbatim
# and may reference whatever schema they like.
#
# Every built-in also carries a `server_sql` form: the same query in Postgres
# dialect against the real catalog schema, `public` (PG_CATALOG_SCHEMA —
# `__ducklake_metadata_lake` exists only DuckDB-side). Postgres catalog mode
# runs only that form, so a built-in without one is a test failure. Same
# column names and value semantics as `sql`; the dialect differences that
# matter are noted per query (regexp_extract -> substring(x FROM re),
# regexp_matches -> ~, DOUBLE -> double precision, VARCHAR -> text, GROUP BY
# an output alias -> GROUP BY position). tests/integration/
# test_ducklake_metrics_postgres.py asserts both forms agree on a real catalog.
BUILTIN_YAML = """
queries:
  - name: ducklake_pending_deletes
    help: |
      Pending-deletion queue depth. `total` is the row count
      (`ducklake_files_scheduled_for_deletion`); each row references one file
      path. `unique_paths` is the distinct file count (use this for "how many
      files are queued"). `dup_rows = total - unique_paths` surfaces the
      duplicate-row pathology that self-poisons the next cleanup
      (DuckLake upstream bug c5).
    interval_mins: 5
    values: [total, unique_paths, dup_rows]
    sql: |
      SELECT
        COUNT(*) AS total,
        COUNT(DISTINCT path) AS unique_paths,
        COUNT(*) - COUNT(DISTINCT path) AS dup_rows
      FROM __ducklake_metadata_lake.ducklake_files_scheduled_for_deletion
    server_sql: |
      SELECT
        COUNT(*) AS total,
        COUNT(DISTINCT path) AS unique_paths,
        COUNT(*) - COUNT(DISTINCT path) AS dup_rows
      FROM public.ducklake_files_scheduled_for_deletion

  - name: ducklake_data_files
    help: |
      Live data-file (parquet) totals. `files` = file count, `bytes` = total
      on-disk size, `rows` = total records across all live files. "Live" =
      `end_snapshot IS NULL`. Per-band breakdown lives in
      `ducklake_files_per_band`; this is the rollup for "how big is the lake."
    interval_mins: 5
    values: [files, bytes, rows]
    sql: |
      SELECT
        COUNT(*) AS files,
        COALESCE(SUM(file_size_bytes), 0) AS bytes,
        COALESCE(SUM(record_count), 0)    AS rows
      FROM __ducklake_metadata_lake.ducklake_data_file
      WHERE end_snapshot IS NULL
    server_sql: |
      SELECT
        COUNT(*) AS files,
        COALESCE(SUM(file_size_bytes), 0) AS bytes,
        COALESCE(SUM(record_count), 0)    AS rows
      FROM public.ducklake_data_file
      WHERE end_snapshot IS NULL

  - name: ducklake_delete_files
    help: |
      Live delete-vector (puffin/parquet) totals. Same shape as
      ducklake_data_files but for the delete side. Outsized vs.
      ducklake_data_files_files = lots of unmerged deletes; ripe for
      `ducklake_rewrite_data_files` maintenance.
    interval_mins: 5
    values: [files, bytes]
    sql: |
      SELECT
        COUNT(*) AS files,
        COALESCE(SUM(file_size_bytes), 0) AS bytes
      FROM __ducklake_metadata_lake.ducklake_delete_file
      WHERE end_snapshot IS NULL
    server_sql: |
      SELECT
        COUNT(*) AS files,
        COALESCE(SUM(file_size_bytes), 0) AS bytes
      FROM public.ducklake_delete_file
      WHERE end_snapshot IS NULL

  - name: ducklake_files_per_band
    help: |
      Live data files grouped into compaction-relevant size bands. Tiers
      match `ducklake_maintenance.py`'s TIERS spec — `tier1` (<1 MiB),
      `tier2` (1-10 MiB), `tier3` (10-64 MiB) are compaction targets;
      `large` (>=64 MiB) is past the compaction threshold and is just
      reported for shape. Sum across bands equals `ducklake_data_files_files`.
    interval_mins: 5
    labels: [band]
    values: [count, bytes]
    sql: |
      SELECT
        CASE
          WHEN file_size_bytes < 1048576   THEN 'tier1'
          WHEN file_size_bytes < 10485760  THEN 'tier2'
          WHEN file_size_bytes < 67108864  THEN 'tier3'
          ELSE 'large'
        END AS band,
        COUNT(*) AS count,
        COALESCE(SUM(file_size_bytes), 0) AS bytes
      FROM __ducklake_metadata_lake.ducklake_data_file
      WHERE end_snapshot IS NULL
      GROUP BY band
    server_sql: |
      SELECT
        CASE
          WHEN file_size_bytes < 1048576   THEN 'tier1'
          WHEN file_size_bytes < 10485760  THEN 'tier2'
          WHEN file_size_bytes < 67108864  THEN 'tier3'
          ELSE 'large'
        END AS band,
        COUNT(*) AS count,
        COALESCE(SUM(file_size_bytes), 0) AS bytes
      FROM public.ducklake_data_file
      WHERE end_snapshot IS NULL
      GROUP BY 1

  - name: ducklake_mergeable_files_per_band
    help: |
      Compaction-tier files that are actually MERGEABLE: in-band files that
      share a (table, partition-values) group with at least one other
      in-band file, and carry no live delete files. Mirrors
      `ducklake_maintenance.py`'s enumeration semantics (merge_adjacent
      merges per partition group), so `ducklake_files_per_band` minus this
      is the structural singleton floor compaction can never shrink —
      graph THIS as the compaction queue, not the raw band count.
      `groups` approximates the post-merge output file count. `large` is
      excluded (never a compaction target). The partition-value join is
      shipped to the catalog via `server_sql` where a direct Postgres
      attach exists; the local form is the dev/file-lake fallback.
    interval_mins: 15
    labels: [band]
    values: [count, bytes, groups]
    sql: |
      WITH band_files AS (
        SELECT df.table_id, df.data_file_id, df.file_size_bytes,
          CASE
            WHEN df.file_size_bytes < 1048576  THEN 'tier1'
            WHEN df.file_size_bytes < 10485760 THEN 'tier2'
            ELSE 'tier3'
          END AS band
        FROM __ducklake_metadata_lake.ducklake_data_file df
        WHERE df.end_snapshot IS NULL
          AND df.file_size_bytes < 67108864
          AND NOT EXISTS (
            SELECT 1 FROM __ducklake_metadata_lake.ducklake_delete_file dl
            WHERE dl.data_file_id = df.data_file_id AND dl.end_snapshot IS NULL
          )
      ), file_groups AS (
        SELECT bf.band, bf.table_id, bf.data_file_id, bf.file_size_bytes,
          COALESCE(string_agg(fpv.partition_value, '/' ORDER BY fpv.partition_key_index), '') AS pk
        FROM band_files bf
        LEFT JOIN __ducklake_metadata_lake.ducklake_file_partition_value fpv
          ON fpv.data_file_id = bf.data_file_id AND fpv.table_id = bf.table_id
        GROUP BY bf.band, bf.table_id, bf.data_file_id, bf.file_size_bytes
      ), mergeable AS (
        SELECT band, table_id, pk,
          COUNT(*) AS n_files, SUM(file_size_bytes) AS n_bytes
        FROM file_groups
        GROUP BY band, table_id, pk
        HAVING COUNT(*) >= 2
      )
      SELECT band,
        COALESCE(SUM(n_files), 0) AS count,
        COALESCE(SUM(n_bytes), 0) AS bytes,
        COUNT(*) AS "groups"
      FROM mergeable
      GROUP BY band
    server_sql: |
      WITH band_files AS (
        SELECT df.table_id, df.data_file_id, df.file_size_bytes,
          CASE
            WHEN df.file_size_bytes < 1048576  THEN 'tier1'
            WHEN df.file_size_bytes < 10485760 THEN 'tier2'
            ELSE 'tier3'
          END AS band
        FROM public.ducklake_data_file df
        WHERE df.end_snapshot IS NULL
          AND df.file_size_bytes < 67108864
          AND NOT EXISTS (
            SELECT 1 FROM public.ducklake_delete_file dl
            WHERE dl.data_file_id = df.data_file_id AND dl.end_snapshot IS NULL
          )
      ), file_groups AS (
        SELECT bf.band, bf.table_id, bf.data_file_id, bf.file_size_bytes,
          COALESCE(string_agg(fpv.partition_value, '/' ORDER BY fpv.partition_key_index), '') AS pk
        FROM band_files bf
        LEFT JOIN public.ducklake_file_partition_value fpv
          ON fpv.data_file_id = bf.data_file_id AND fpv.table_id = bf.table_id
        GROUP BY bf.band, bf.table_id, bf.data_file_id, bf.file_size_bytes
      ), mergeable AS (
        SELECT band, table_id, pk,
          COUNT(*) AS n_files, SUM(file_size_bytes) AS n_bytes
        FROM file_groups
        GROUP BY band, table_id, pk
        HAVING COUNT(*) >= 2
      )
      SELECT band,
        COALESCE(SUM(n_files), 0) AS count,
        COALESCE(SUM(n_bytes), 0) AS bytes,
        COUNT(*) AS "groups"
      FROM mergeable
      GROUP BY band

  - name: ducklake_snapshots
    help: |
      Snapshot population, ages (seconds), and id bounds. Expose the raw
      `oldest_id`/`newest_id` (counter-like, monotonic) so PromQL can
      derive the commit rate via `deriv(ducklake_snapshots_newest_id[5m])`
      — no per-sample storage in the daemon.
    interval_mins: 5
    values: [count, oldest_seconds_ago, newest_seconds_ago, oldest_id, newest_id]
    sql: |
      SELECT
        COUNT(*) AS count,
        COALESCE(EXTRACT(EPOCH FROM (now() - MIN(CAST(snapshot_time AS TIMESTAMPTZ)))), 0) AS oldest_seconds_ago,
        COALESCE(EXTRACT(EPOCH FROM (now() - MAX(CAST(snapshot_time AS TIMESTAMPTZ)))), 0) AS newest_seconds_ago,
        COALESCE(MIN(snapshot_id), 0) AS oldest_id,
        COALESCE(MAX(snapshot_id), 0) AS newest_id
      FROM __ducklake_metadata_lake.ducklake_snapshot
    server_sql: |
      SELECT
        COUNT(*) AS count,
        COALESCE(EXTRACT(EPOCH FROM (now() - MIN(CAST(snapshot_time AS timestamptz)))), 0) AS oldest_seconds_ago,
        COALESCE(EXTRACT(EPOCH FROM (now() - MAX(CAST(snapshot_time AS timestamptz)))), 0) AS newest_seconds_ago,
        COALESCE(MIN(snapshot_id), 0) AS oldest_id,
        COALESCE(MAX(snapshot_id), 0) AS newest_id
      FROM public.ducklake_snapshot

  - name: ducklake_inlined_data_tables
    help: |
      Count of rows in `ducklake_inlined_data_tables` (the registry of
      per-table inline-data tables that DuckLake creates when a write goes
      through the inlining path). Should stay small in steady state;
      runaway growth indicates `data_inlining_row_limit` isn't being
      honored by writers, or writers are creating tables faster than
      maintenance can drop them (see `ducklake_unreachable_inline_tables`).
    interval_mins: 5
    values: [total]
    sql: |
      SELECT COUNT(*) AS total
      FROM __ducklake_metadata_lake.ducklake_inlined_data_tables
    server_sql: |
      SELECT COUNT(*) AS total
      FROM public.ducklake_inlined_data_tables

  - name: ducklake_unreachable_inline_tables
    help: |
      Count of `ducklake_inlined_data_tables` entries whose parent
      `ducklake_table` has no snapshot-reachable row. These are orphans
      that DuckLake's own GC (DropEmptySupersededInlinedTables) won't
      reach because it only acts on superseded-and-empty, not
      parent-dropped. Should be 0 or near-0 after cleanup; growing trend
      means the data_imports DROP+CREATE pattern is producing orphans.
      Uses the range-overlap predicate (strict superset of "actually
      reachable"; safe-conservative — won't false-positive an unreachable
      table). Remediation: `just drop-orphan-inline-tables`
      (ducklake_maintenance.py drop-orphan-inline-tables), which shares
      this predicate and runs without the DuckLake ATTACH.
    interval_mins: 5
    values: [total]
    sql: |
      WITH bounds AS (
        SELECT MIN(snapshot_id) AS lo, MAX(snapshot_id) AS hi
        FROM __ducklake_metadata_lake.ducklake_snapshot
      ),
      reachable AS (
        SELECT DISTINCT t.table_id
        FROM __ducklake_metadata_lake.ducklake_table t, bounds
        WHERE t.begin_snapshot <= bounds.hi
          AND (t.end_snapshot IS NULL OR t.end_snapshot > bounds.lo)
      )
      SELECT COUNT(*) AS total
      FROM __ducklake_metadata_lake.ducklake_inlined_data_tables idt
      WHERE NOT EXISTS (SELECT 1 FROM reachable r WHERE r.table_id = idt.table_id)
    server_sql: |
      WITH bounds AS (
        SELECT MIN(snapshot_id) AS lo, MAX(snapshot_id) AS hi
        FROM public.ducklake_snapshot
      ),
      reachable AS (
        SELECT DISTINCT t.table_id
        FROM public.ducklake_table t, bounds
        WHERE t.begin_snapshot <= bounds.hi
          AND (t.end_snapshot IS NULL OR t.end_snapshot > bounds.lo)
      )
      SELECT COUNT(*) AS total
      FROM public.ducklake_inlined_data_tables idt
      WHERE NOT EXISTS (SELECT 1 FROM reachable r WHERE r.table_id = idt.table_id)

  - name: ducklake_tables
    help: |
      Count of `ducklake_table` rows split by lifecycle state.
      `state="live"` = `end_snapshot IS NULL` (currently visible to the
      latest snapshot). `state="dropped"` = `end_snapshot` set (still
      readable by historical snapshots until expire+cleanup reaps them).
      Imbalance — many dropped, few live — indicates DROP+CREATE churn
      (data_imports anti-pattern).
    interval_mins: 5
    labels: [state]
    values: [count]
    sql: |
      SELECT
        CASE WHEN end_snapshot IS NULL THEN 'live' ELSE 'dropped' END AS state,
        COUNT(*) AS count
      FROM __ducklake_metadata_lake.ducklake_table
      GROUP BY state
    server_sql: |
      SELECT
        CASE WHEN end_snapshot IS NULL THEN 'live' ELSE 'dropped' END AS state,
        COUNT(*) AS count
      FROM public.ducklake_table
      GROUP BY 1

  - name: ducklake_files_per_partition_top20
    help: Twenty heaviest partitions by live data-file count (composite values joined with '/').
    interval_mins: 5
    labels: [partition]
    values: [count]
    sql: |
      WITH labels AS (
        SELECT data_file_id,
               string_agg(partition_value, '/' ORDER BY partition_key_index) AS partition
        FROM __ducklake_metadata_lake.ducklake_file_partition_value
        GROUP BY data_file_id
      )
      SELECT
        COALESCE(l.partition, '<none>') AS partition,
        COUNT(*) AS count
      FROM __ducklake_metadata_lake.ducklake_data_file df
      LEFT JOIN labels l USING (data_file_id)
      WHERE df.end_snapshot IS NULL
      GROUP BY partition
      ORDER BY count DESC
      LIMIT 20
    # Postgres form: GROUP BY / ORDER BY by position, because Postgres
    # resolves a bare GROUP BY name to the INPUT column l.partition before
    # the output alias. The extra ORDER BY key makes the top-20 cut
    # deterministic on ties; the DuckDB form picks an arbitrary tie.
    server_sql: |
      WITH labels AS (
        SELECT data_file_id,
               string_agg(partition_value, '/' ORDER BY partition_key_index) AS partition
        FROM public.ducklake_file_partition_value
        GROUP BY data_file_id
      )
      SELECT
        COALESCE(l.partition, '<none>') AS partition,
        COUNT(*) AS count
      FROM public.ducklake_data_file df
      LEFT JOIN labels l USING (data_file_id)
      WHERE df.end_snapshot IS NULL
      GROUP BY 1
      ORDER BY 2 DESC, 1
      LIMIT 20

  - name: ducklake_metadata_live_file_lookup
    help: |
      Hourly bounded metadata lookup for one live data file. This exercises
      the catalog read path DuckLake uses after selecting a visible file,
      without reading the file itself or exposing table/customer identifiers.
    interval_mins: 60
    values: [files]
    sql: |
      WITH target AS (
        SELECT data_file_id
        FROM __ducklake_metadata_lake.ducklake_data_file
        WHERE end_snapshot IS NULL
        LIMIT 1
      )
      SELECT COUNT(*) AS files
      FROM (
        SELECT df.data_file_id
        FROM __ducklake_metadata_lake.ducklake_data_file df
        JOIN target USING (data_file_id)
        WHERE df.end_snapshot IS NULL
        LIMIT 256
      ) AS lookup_rows
    server_sql: |
      WITH target AS (
        SELECT data_file_id
        FROM public.ducklake_data_file
        WHERE end_snapshot IS NULL
        LIMIT 1
      )
      SELECT COUNT(*) AS files
      FROM (
        SELECT df.data_file_id
        FROM public.ducklake_data_file df
        JOIN target USING (data_file_id)
        WHERE df.end_snapshot IS NULL
        LIMIT 256
      ) AS lookup_rows

  - name: ducklake_metadata_partition_value_lookup
    help: |
      Hourly bounded metadata lookup for partition values of one live data
      file. It exercises DuckLake's file-to-partition metadata read path
      without querying data files or emitting partition values.
    interval_mins: 60
    values: [values]
    sql: |
      WITH target AS (
        SELECT data_file_id
        FROM __ducklake_metadata_lake.ducklake_data_file
        WHERE end_snapshot IS NULL
        LIMIT 1
      )
      SELECT COUNT(*) AS values
      FROM (
        SELECT fpv.partition_key_index
        FROM __ducklake_metadata_lake.ducklake_file_partition_value fpv
        JOIN target USING (data_file_id)
        LIMIT 256
      ) AS lookup_rows
    # VALUES is a reserved word in Postgres, so the alias is quoted.
    server_sql: |
      WITH target AS (
        SELECT data_file_id
        FROM public.ducklake_data_file
        WHERE end_snapshot IS NULL
        LIMIT 1
      )
      SELECT COUNT(*) AS "values"
      FROM (
        SELECT fpv.partition_key_index
        FROM public.ducklake_file_partition_value fpv
        JOIN target USING (data_file_id)
        LIMIT 256
      ) AS lookup_rows

  - name: ducklake_metadata_file_column_stats_lookup
    help: |
      Hourly bounded metadata lookup for column statistics of one live data
      file. It exercises DuckLake's file-statistics read path without reading
      Parquet data or emitting column identifiers or statistics.
    interval_mins: 60
    values: [stats]
    sql: |
      WITH target AS (
        SELECT data_file_id
        FROM __ducklake_metadata_lake.ducklake_data_file
        WHERE end_snapshot IS NULL
        LIMIT 1
      )
      SELECT COUNT(*) AS stats
      FROM (
        SELECT fcs.column_id
        FROM __ducklake_metadata_lake.ducklake_file_column_stats fcs
        JOIN target USING (data_file_id)
        LIMIT 256
      ) AS lookup_rows
    server_sql: |
      WITH target AS (
        SELECT data_file_id
        FROM public.ducklake_data_file
        WHERE end_snapshot IS NULL
        LIMIT 1
      )
      SELECT COUNT(*) AS stats
      FROM (
        SELECT fcs.column_id
        FROM public.ducklake_file_column_stats fcs
        JOIN target USING (data_file_id)
        LIMIT 256
      ) AS lookup_rows

  - name: ducklake_catalog
    help: |
      DuckLake catalog format version. The numeric major.minor lands in the
      gauge value (1.0, 1.1, 2.0…); any trailing non-numeric tag DuckLake
      attaches (currently '-dev1' on main after MigrateV10, future '-rcN' /
      '-betaN' shapes welcome) lands in the `suffix` label so dashboards
      can flag dev/pre-release builds without losing PromQL ordering on
      the value. Empty `suffix=""` means a clean release. Pure-junk values
      like 'foo' fail loudly via the error counter — the correct signal.
    interval_mins: 60
    labels: [suffix]
    values: [format_version]
    sql: |
      SELECT
        CAST(regexp_extract(value, '^[0-9]+(\\.[0-9]+)?') AS DOUBLE) AS format_version,
        regexp_replace(value, '^[0-9]+(\\.[0-9]+)?', '') AS suffix
      FROM __ducklake_metadata_lake.ducklake_metadata
      WHERE key = 'version' AND scope IS NULL
    # Postgres form. substring(x FROM re) returns the first capture group
    # when the pattern has one, so the group is non-capturing (?:...). It
    # returns NULL on no match where regexp_extract returns '', so the
    # COALESCE keeps junk values failing loudly on the cast.
    server_sql: |
      SELECT
        CAST(
          CASE WHEN value IS NULL THEN NULL
               ELSE COALESCE(substring(value FROM '^[0-9]+(?:\\.[0-9]+)?'), '')
          END AS double precision
        ) AS format_version,
        regexp_replace(value, '^[0-9]+(\\.[0-9]+)?', '') AS suffix
      FROM public.ducklake_metadata
      WHERE key = 'version' AND scope IS NULL

  - name: ducklake_config
    help: |
      Operationally-relevant DuckLake catalog config values from
      `ducklake_metadata`. Currently tracks `auto_compact` and
      `data_inlining_row_limit` at every scope (global / schema / table) —
      `auto_compact != 'true'` silently disables every maintenance
      function call against the affected table, and a non-zero
      `data_inlining_row_limit` is what generates the inline-table
      backlog this daemon watches. Boolean strings ('true'/'false') map
      to 1/0; numeric strings cast directly; anything else returns NULL
      and the sample is dropped (error counter still ticks, surfacing
      the bad value).
    interval_mins: 5
    labels: [key, scope, scope_id]
    values: [value]
    sql: |
      SELECT
        key,
        COALESCE(scope, '') AS scope,
        COALESCE(CAST(scope_id AS VARCHAR), '') AS scope_id,
        CASE
          WHEN value = 'true'  THEN 1.0
          WHEN value = 'false' THEN 0.0
          WHEN regexp_matches(value, '^-?[0-9]+(\\.[0-9]+)?$') THEN CAST(value AS DOUBLE)
          ELSE NULL
        END AS value
      FROM __ducklake_metadata_lake.ducklake_metadata
      WHERE key IN ('auto_compact', 'data_inlining_row_limit')
    server_sql: |
      SELECT
        key,
        COALESCE(scope, '') AS scope,
        COALESCE(CAST(scope_id AS text), '') AS scope_id,
        CASE
          WHEN value = 'true'  THEN 1.0
          WHEN value = 'false' THEN 0.0
          WHEN value ~ '^-?[0-9]+(\\.[0-9]+)?$' THEN CAST(value AS double precision)
          ELSE NULL
        END AS value
      FROM public.ducklake_metadata
      WHERE key IN ('auto_compact', 'data_inlining_row_limit')

  - name: ducklake_pg_catalog_size
    help: |
      Size of the Postgres system catalogs pg_class and pg_attribute in the
      catalog database. Every inlined-data table adds rows to them, and the
      DuckDB DuckLake ATTACH reads them in full, so a large value makes the
      ATTACH slow and memory-hungry. Rows are planner estimates
      (pg_class.reltuples). Remediation: `drop-orphan-inline-tables`, then
      VACUUM FULL of pg_class / pg_attribute / pg_type. Postgres catalog
      mode only.
    interval_mins: 5
    values: [pg_class_rows, pg_attribute_rows, pg_attribute_bytes]
    # Postgres-only (no `sql`). reltuples, not COUNT(*): an exact count is a
    # sequential scan of the whole catalog heap, and on a bloated catalog
    # (the case this query exists to detect) that is hundreds of MB of
    # reads every run. autovacuum and ANALYZE keep reltuples current enough
    # for a trend signal. reltuples is -1 before the first ANALYZE; that
    # becomes NULL, which drops the sample. pg_total_relation_size reads
    # only file sizes. Both catalogs are per-database, so this measures
    # the current catalog database only.
    server_sql: |
      SELECT
        MAX(CASE WHEN oid = 'pg_catalog.pg_class'::regclass AND reltuples >= 0
                 THEN reltuples END) AS pg_class_rows,
        MAX(CASE WHEN oid = 'pg_catalog.pg_attribute'::regclass AND reltuples >= 0
                 THEN reltuples END) AS pg_attribute_rows,
        pg_total_relation_size('pg_catalog.pg_attribute'::regclass) AS pg_attribute_bytes
      FROM pg_catalog.pg_class
      WHERE oid IN ('pg_catalog.pg_class'::regclass, 'pg_catalog.pg_attribute'::regclass)
"""

# Intervals are specified in whole minutes via the YAML field `interval_mins`
# (integer, >= 1). The unit is encoded in the field name so the value is just
# a number — no "1m" suffix parsing, no ambiguity. Sub-minute polling buys
# nothing for the catalog signals this daemon publishes.
_MIN_INTERVAL_MINS = 1

_NAME_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")


@dataclass
class Query:
    name: str
    help: str
    # DuckDB-dialect form against the `__ducklake_metadata_lake` attach.
    # None for a Postgres-only query (skipped in duckdb catalog mode).
    sql: str | None
    interval_seconds: int
    labels: list[str] = field(default_factory=list)
    values: list[str] = field(default_factory=list)
    # Postgres-dialect form of the same query against the real catalog
    # schema (`public.*`, ducklake_maintenance.PG_CATALOG_SCHEMA). Two
    # consumers:
    #   - postgres catalog mode runs it directly on the psycopg connection
    #     (the only form that mode uses; a query without one makes auto
    #     mode fall back to duckdb, and an explicit postgres mode refuse).
    #   - duckdb catalog mode ships it to the catalog via postgres_query()
    #     when the connection has the direct pg attach (the duckdb postgres
    #     scanner pulls whole tables with projection pushdown only, so
    #     join-heavy metadata queries are tens-to-hundreds of MB per run
    #     client-side on a big catalog), and falls back to `sql` on lakes
    #     without the attach (dev/file lakes, unit-test stubs).
    # Must return the same column names and value semantics as `sql`.
    server_sql: str | None = None


def _validate_interval_mins(v: object) -> int:
    """Validate the YAML ``interval_mins`` field; return seconds.

    Must be a positive integer. ``bool`` is rejected explicitly because
    it's an ``int`` subclass and would otherwise sneak through.
    """
    if isinstance(v, bool) or not isinstance(v, int):
        raise ValueError(f"interval_mins must be an integer (whole minutes), got {type(v).__name__}: {v!r}")
    if v < _MIN_INTERVAL_MINS:
        raise ValueError(f"interval_mins must be >= {_MIN_INTERVAL_MINS}, got {v!r}")
    return v * 60


def _load_yaml_doc(text: str, source: str) -> list[dict]:
    doc = yaml.safe_load(text) or {}
    if not isinstance(doc, dict) or "queries" not in doc:
        raise ValueError(f"{source}: top-level must be a mapping with a 'queries' key")
    queries = doc["queries"]
    if queries is None:
        return []
    if not isinstance(queries, list):
        raise ValueError(f"{source}: 'queries' must be a list")
    return queries


def _query_from_dict(d: dict, source: str) -> Query:
    for key in ("name", "help", "interval_mins"):
        if key not in d:
            raise ValueError(f"{source}: query missing required key {key!r}")
    # `sql` is required unless a `server_sql` form is given: a query with
    # only `server_sql` is Postgres-only and is skipped in duckdb mode.
    if d.get("sql") is None and d.get("server_sql") is None:
        raise ValueError(f"{source}: query missing required key 'sql' (or 'server_sql' for a Postgres-only query)")
    name = d["name"]
    if not isinstance(name, str) or not _NAME_RE.match(name):
        raise ValueError(f"{source}: query name {name!r} must match {_NAME_RE.pattern}")
    labels = d.get("labels") or []
    values = d.get("values") or []
    if not isinstance(labels, list) or not all(isinstance(x, str) for x in labels):
        raise ValueError(f"{source}: query {name!r} labels must be a list of strings")
    if not isinstance(values, list) or not all(isinstance(x, str) for x in values):
        raise ValueError(f"{source}: query {name!r} values must be a list of strings")
    sql = d.get("sql")
    if sql is not None and not isinstance(sql, str):
        raise ValueError(f"{source}: query {name!r} sql must be a string")
    server_sql = d.get("server_sql")
    if server_sql is not None and not isinstance(server_sql, str):
        raise ValueError(f"{source}: query {name!r} server_sql must be a string")
    return Query(
        name=name,
        help=d["help"],
        sql=sql,
        interval_seconds=_validate_interval_mins(d["interval_mins"]),
        labels=labels,
        values=values,
        server_sql=server_sql,
    )


def load_queries(user_yaml_path: str | None, disable: set[str]) -> list[Query]:
    """Load built-in queries, then merge user queries by name (user wins)."""
    by_name: dict[str, Query] = {}
    for raw in _load_yaml_doc(BUILTIN_YAML, "builtin"):
        q = _query_from_dict(raw, "builtin")
        by_name[q.name] = q
    if user_yaml_path:
        with open(user_yaml_path) as f:
            text = f.read()
        for raw in _load_yaml_doc(text, user_yaml_path):
            q = _query_from_dict(raw, user_yaml_path)
            by_name[q.name] = q
    for name in disable:
        by_name.pop(name, None)
    return list(by_name.values())


# ---------------------------------------------------------------------------
# Catalog mode: how the queries reach the catalog.
#
#   postgres — a direct psycopg connection to the catalog database
#              (ducklake_maintenance._pg_direct_connect). DuckDB is never
#              opened, so there is no DuckLake ATTACH. The ATTACH reads the
#              whole Postgres system catalog (pg_class / pg_attribute /
#              pg_type / pg_description); on a catalog with many
#              inlined-data tables that alone exceeds the job's memory
#              limit, and the tenant stops reporting exactly when its
#              catalog is unhealthy. Runs each query's `server_sql`.
#   duckdb   — ducklake_maintenance.connect(): DuckDB + the DuckLake and
#              Postgres ATTACHes. Needed for dev/file lakes and for user
#              queries that only have a DuckDB form.
#   auto     — postgres when DUCKLAKE_RDS_HOST is set AND every selected
#              query has a `server_sql` form; duckdb otherwise (logged).
# ---------------------------------------------------------------------------

CATALOG_MODE_AUTO = "auto"
CATALOG_MODE_POSTGRES = "postgres"
CATALOG_MODE_DUCKDB = "duckdb"
CATALOG_MODES = (CATALOG_MODE_AUTO, CATALOG_MODE_POSTGRES, CATALOG_MODE_DUCKDB)

# application_name on the direct connection, so pg_stat_activity tells the
# metrics job apart from the maintenance ops that share the catalog role.
PG_APPLICATION_NAME = "millpond-metrics"

_DEFAULT_PG_STATEMENT_TIMEOUT_SECONDS = 30.0
_DEFAULT_PG_LOCK_TIMEOUT_SECONDS = 5.0


def _resolve_catalog_mode(requested: str, queries: list[Query], env: dict | None = None) -> str:
    """Turn the requested mode into ``postgres`` or ``duckdb``.

    Raises ValueError for an explicit ``postgres`` request that cannot be
    honored (no DUCKLAKE_RDS_HOST, or a selected query without a
    Postgres form) — a forced mode must not silently become the other one.
    """
    env = os.environ if env is None else env
    if requested not in CATALOG_MODES:
        raise ValueError(f"catalog mode must be one of {', '.join(CATALOG_MODES)}; got {requested!r}")
    if requested == CATALOG_MODE_DUCKDB:
        return CATALOG_MODE_DUCKDB
    has_host = bool(env.get("DUCKLAKE_RDS_HOST"))
    no_pg_form = sorted(q.name for q in queries if q.server_sql is None)
    if requested == CATALOG_MODE_POSTGRES:
        if not has_host:
            raise ValueError("catalog mode postgres requires DUCKLAKE_RDS_HOST")
        if no_pg_form:
            raise ValueError(
                f"catalog mode postgres: these queries have no `server_sql` (Postgres) form: {no_pg_form}. "
                "Add one, drop them via DUCKLAKE_METRICS_DISABLE, or use --catalog-mode duckdb."
            )
        return CATALOG_MODE_POSTGRES
    if not has_host:
        log.info("catalog mode auto -> duckdb: DUCKLAKE_RDS_HOST is not set")
        return CATALOG_MODE_DUCKDB
    if no_pg_form:
        log.warning(
            "catalog mode auto -> duckdb: these queries have no `server_sql` (Postgres) form: %s. "
            "duckdb mode performs the full DuckLake ATTACH; add Postgres forms to use the direct connection.",
            no_pg_form,
        )
        return CATALOG_MODE_DUCKDB
    return CATALOG_MODE_POSTGRES


def _queries_for_mode(queries: list[Query], mode: str) -> list[Query]:
    """Drop the queries the resolved mode cannot run.

    Postgres mode needs nothing dropped (_resolve_catalog_mode guarantees a
    Postgres form). Duckdb mode skips Postgres-only queries (no `sql`), e.g.
    ``ducklake_pg_catalog_size``.
    """
    if mode == CATALOG_MODE_POSTGRES:
        return list(queries)
    skipped = [q.name for q in queries if q.sql is None]
    if skipped:
        log.info("catalog mode duckdb: skipping Postgres-only queries %s", skipped)
    return [q for q in queries if q.sql is not None]


@dataclass(frozen=True)
class PgOptions:
    """Per-transaction limits for postgres catalog mode."""

    statement_timeout_seconds: float = _DEFAULT_PG_STATEMENT_TIMEOUT_SECONDS
    lock_timeout_seconds: float = _DEFAULT_PG_LOCK_TIMEOUT_SECONDS

    def __post_init__(self) -> None:
        for name in ("statement_timeout_seconds", "lock_timeout_seconds"):
            v = getattr(self, name)
            if isinstance(v, bool) or not isinstance(v, int | float) or not v > 0:
                raise ValueError(f"{name} must be a positive number of seconds, got {v!r}")


class _PostgresCatalog:
    """A direct psycopg connection to the catalog, used by postgres mode.

    Each fetch() runs ONE query in its own short transaction:
    ``BEGIN; SET TRANSACTION READ ONLY; SET LOCAL statement_timeout;
    SET LOCAL lock_timeout; <query>; COMMIT``. The settings are
    transaction-local (SET LOCAL), never session-level, because the
    catalog is reached through a pooler that can hand the next
    transaction a different server connection. The transaction commits
    as soon as the rows are fetched, so no idle-in-transaction snapshot
    stays open on the catalog between queries (it would hold back vacuum
    and widen every writer's conflict window). Any error rolls the
    transaction back (psycopg's transaction() context) and propagates.

    lock_timeout: the queries take only ACCESS SHARE locks, which wait
    only behind an ACCESS EXCLUSIVE lock (e.g. a VACUUM FULL of a catalog
    table). Waiting there also blocks every later lock request on that
    table, so the query gives up quickly instead.
    """

    def __init__(self, conn: psycopg.Connection, options: PgOptions):
        self.conn = conn
        self.options = options

    def fetch(self, q: Query) -> tuple[list[str], list[tuple]]:
        if q.server_sql is None:
            raise RuntimeError(f"query {q.name}: no `server_sql` form; cannot run in postgres catalog mode")
        statement_ms = int(self.options.statement_timeout_seconds * 1000)
        lock_ms = int(self.options.lock_timeout_seconds * 1000)
        with self.conn.transaction():
            # No parameters, so psycopg sends the three statements in one
            # round trip. SET TRANSACTION must come first in the transaction.
            self.conn.execute(
                "SET TRANSACTION READ ONLY; "
                f"SET LOCAL statement_timeout = {statement_ms}; "
                f"SET LOCAL lock_timeout = {lock_ms}"
            )
            cur = self.conn.execute(q.server_sql)
            cols = [d.name for d in cur.description]
            rows = cur.fetchall()
        return cols, rows

    def close(self) -> None:
        self.conn.close()


def _connect_postgres(options: PgOptions) -> _PostgresCatalog:
    """Open the direct catalog connection for postgres mode. Never opens DuckDB."""
    conn = ducklake_maintenance._pg_direct_connect(application_name=PG_APPLICATION_NAME)
    # No server-side prepared statements: psycopg prepares a statement after
    # it has run a few times, and a transaction-mode pooler does not
    # guarantee the next transaction sees the backend that holds it.
    conn.prepare_threshold = None
    log.info(
        "Connected to the DuckLake catalog over a direct Postgres connection "
        "(no DuckDB, no ATTACH; statement_timeout=%gs lock_timeout=%gs)",
        options.statement_timeout_seconds,
        options.lock_timeout_seconds,
    )
    return _PostgresCatalog(conn, options)


def _log_memory_limit_ignored(memory_limit: str | None) -> None:
    if memory_limit is not None:
        log.info(
            "DuckDB memory limit %r (--duckdb-memory-limit / DUCKLAKE_METRICS_MEMORY_LIMIT) is ignored "
            "in postgres catalog mode: DuckDB is not opened",
            memory_limit,
        )


@dataclass
class SelfMetrics:
    duration: Gauge
    errors: Counter
    last_success: Gauge
    up: Gauge
    liveness_failures: Counter


def _build_self_metrics(registry: CollectorRegistry | None = None) -> SelfMetrics:
    """Construct the daemon's own health metrics.

    Every metric carries a ``tenant`` label (injected at sample time from
    the daemon's resolved tenant identity, see main()) so a Prometheus
    instance scraping many ducklake_metrics deployments can distinguish
    series by catalog without relying on per-target relabeling.
    """
    kwargs = {"registry": registry} if registry is not None else {}
    return SelfMetrics(
        duration=Gauge(
            "ducklake_metrics_query_duration_seconds",
            "Wall-clock duration of the most recent run for each query.",
            ["tenant", "query"],
            **kwargs,
        ),
        errors=Counter(
            "ducklake_metrics_query_errors_total",
            "Cumulative count of failed query runs.",
            ["tenant", "query"],
            **kwargs,
        ),
        last_success=Gauge(
            "ducklake_metrics_query_last_success_timestamp",
            "Unix timestamp of the most recent successful run for each query.",
            ["tenant", "query"],
            **kwargs,
        ),
        up=Gauge(
            "ducklake_metrics_up",
            "1 while the daemon has a live catalog connection; 0 during reconnect.",
            ["tenant"],
            **kwargs,
        ),
        liveness_failures=Counter(
            "ducklake_metrics_liveness_failures_total",
            (
                "Cumulative count of /-/healthy responses that returned 503, by reason. "
                "`in_flight` = a single query exceeded the liveness timeout; "
                "`stale_tick` = no scheduler tick (loop iteration or reconnect retry) "
                "in that long. Alert on rate(...) > 0 to catch a wedged daemon BEFORE "
                "kubelet's failureThreshold restarts the pod."
            ),
            ["tenant", "reason"],
            **kwargs,
        ),
    )


def _build_query_gauges(
    queries: list[Query],
    registry: CollectorRegistry | None = None,
) -> dict[str, dict[str, Gauge]]:
    """For each query, register one Gauge per value column.

    Metric name is ``<query_name>_<value>``. Labels come from
    ``["tenant"] + query.labels`` — ``tenant`` is prepended so every
    series the daemon emits is tenant-scoped, matching PostHog's
    per-team labeling convention. Always suffixes (no special-case for
    single-value queries) so the metric name shape is uniform across
    the daemon.
    """
    kwargs = {"registry": registry} if registry is not None else {}
    out: dict[str, dict[str, Gauge]] = {}
    for q in queries:
        gs: dict[str, Gauge] = {}
        for v in q.values:
            gs[v] = Gauge(f"{q.name}_{v}", q.help, ["tenant", *q.labels], **kwargs)
        out[q.name] = gs
    return out


class _ReconnectNeeded(Exception):
    """Raised by the scheduler when it wants the outer loop to drop and re-establish the catalog connection."""


# When this many query runs in a row fail, assume the connection is
# wedged (vs. a single bad query) and force a reconnect. Tuned higher
# than the number of built-in queries so a single sticky query name
# can't trip the reset on its own.
CONSECUTIVE_FAILURE_THRESHOLD = 10


# Default liveness ceiling. A single catalog query stuck in flight, or a
# scheduler thread that has stopped ticking entirely, will trip /-/healthy
# 503 after this many seconds and let k8s restart the pod. Sized well above
# the slowest realistic catalog query so a genuinely long query (e.g. counting
# inlined-data tables on a multi-million-row catalog) doesn't flap the probe.
# Tunable via --liveness-timeout-seconds / DUCKLAKE_METRICS_LIVENESS_TIMEOUT.
_DEFAULT_LIVENESS_TIMEOUT_SECONDS = 300.0


@dataclass
class _Liveness:
    """Shared timing state between the scheduler loop and the health handler.

    The scheduler updates ``current_query_start`` / ``last_tick`` from one
    thread; the HTTP handler reads them from another. Both fields are plain
    floats, and CPython's bytecode-level atomicity for single-attribute
    float load/store is enough here — we only need approximate timing for
    a liveness signal, not strict consistency, and any read that races a
    write either sees the old or the new value (both bounded by the
    timeout) so the worst case is one extra grace period before /-/healthy
    flips. A Lock would just add overhead without changing the outcome.

    ``scheduler_started`` flips True once the scheduler loop has begun
    iterating. While False, /-/healthy is unconditionally 200 so the
    startup probe doesn't kill the pod during the initial connect backoff
    (which can be minutes if the catalog is cold).

    ``timeout`` is per-instance so tests can construct short-deadline
    instances without monkeypatching the module constant.
    """

    timeout: float = _DEFAULT_LIVENESS_TIMEOUT_SECONDS
    scheduler_started: bool = False
    current_query_start: float = 0.0  # monotonic; 0 means no query in flight
    last_tick: float = 0.0  # monotonic; 0 means scheduler hasn't ticked yet


# Stable reason codes for the /-/healthy decision. Kept as a small enum-ish
# set rather than ad-hoc strings so the `ducklake_metrics_liveness_failures_total`
# counter can label by reason without scraping free text. The free-text
# message returned alongside the code is for humans (probe body, log lines)
# and may evolve; the code is part of the metrics contract.
LIVENESS_REASON_STARTING = "starting"
LIVENESS_REASON_OK = "ok"
LIVENESS_REASON_IN_FLIGHT = "in_flight"
LIVENESS_REASON_STALE_TICK = "stale_tick"


def _liveness_status(liveness: _Liveness | None, now: float) -> tuple[bool, str, str]:
    """Return (is_healthy, reason_code, message). Pure function — drives both probes + tests + metrics.

    `reason_code` is one of LIVENESS_REASON_* (stable; safe as a metric label).
    `message` is human-readable (probe body, log lines; may evolve).
    """
    if liveness is None or not liveness.scheduler_started:
        # Pre-scheduler: process is up, that's enough for liveness. Readiness
        # is gated separately on the catalog connect.
        return True, LIVENESS_REASON_STARTING, "starting"
    cur_start = liveness.current_query_start
    if cur_start > 0.0 and now - cur_start > liveness.timeout:
        return (
            False,
            LIVENESS_REASON_IN_FLIGHT,
            f"current query running >{liveness.timeout:.0f}s ({now - cur_start:.0f}s)",
        )
    last_tick = liveness.last_tick
    if last_tick > 0.0 and now - last_tick > liveness.timeout:
        return False, LIVENESS_REASON_STALE_TICK, f"no scheduler tick in {now - last_tick:.0f}s"
    return True, LIVENESS_REASON_OK, "ok"


def _fetch_duckdb(conn: duckdb.DuckDBPyConnection, q: Query) -> tuple[list[str], list[tuple]]:
    """Run one query on a DuckDB connection (duckdb catalog mode)."""
    # Explicit transaction bracket, NOT for atomicity (these are
    # single read-only statements) but for remote-connection hygiene.
    # Under autocommit, duckdb-postgres ends the REMOTE transaction
    # lazily: after a statement completes, the attached-Postgres
    # connection sits in its REPEATABLE READ transaction ("idle in
    # transaction" in pg_stat_activity) until the next statement
    # reuses it — for this daemon, the entire inter-query interval
    # (minutes). An idle-in-transaction snapshot on the shared
    # catalog pins vacuum and lengthens every writer's OCC conflict
    # window. An explicit COMMIT ends the remote transaction eagerly
    # (verified against megaduck 2026-09-10: bare scan left the
    # connection in-transaction for the full idle window;
    # pg_pool_max_connections=0 did NOT help — the primary
    # connection is exempt from the pool; a BEGIN/COMMIT bracket
    # returned it clean). Safe here: the scheduler is strictly
    # serial on this connection.
    conn.execute("BEGIN")
    cur = None
    if q.server_sql is not None:
        # Server-side first (see Query.server_sql). Bind/catalog errors
        # mean "this lake has no direct pg attach" (dev/file lakes,
        # test stubs) — expected shape, fall back to the local form.
        # Any other error is a real failure and takes the normal path.
        try:
            cur = conn.execute(
                f"SELECT * FROM postgres_query('{ducklake_maintenance.PG_ATTACH_NAME}', "
                f"{ducklake_maintenance._sql_string_literal(q.server_sql)})"
            )
        except (duckdb.BinderException, duckdb.CatalogException) as e:
            # The failed statement may have aborted the explicit
            # transaction; reopen it so the fallback runs cleanly.
            # ROLLBACK is best-effort: depending on the duckdb
            # version the failed statement either aborts the
            # transaction (ROLLBACK required) or unwinds it
            # (ROLLBACK raises "no transaction is active").
            try:
                conn.execute("ROLLBACK")
            except duckdb.Error:
                pass
            conn.execute("BEGIN")
            if q.name not in _SERVER_SQL_FALLBACK_LOGGED:
                _SERVER_SQL_FALLBACK_LOGGED.add(q.name)
                log.info("query %s: server-side form unavailable (%s); using local metadata attach", q.name, e)
    if cur is None:
        if q.sql is None:
            raise RuntimeError(f"query {q.name}: Postgres-only (no `sql` form) and no direct pg attach")
        cur = conn.execute(q.sql)
    cols = [d[0] for d in cur.description]
    rows = cur.fetchall()
    # Commit as soon as the cursor is drained: gauge bookkeeping in the
    # caller must not extend the remote transaction's lifetime, and a
    # gauge-side exception must not leave the transaction open.
    conn.execute("COMMIT")
    return cols, rows


def _run_query(
    conn: duckdb.DuckDBPyConnection | _PostgresCatalog,
    q: Query,
    gauges: dict[str, Gauge],
    self_metrics: SelfMetrics,
    tenant: str,
    liveness: _Liveness | None = None,
) -> bool:
    """Execute one query and update its gauges. Returns True on success.

    ``tenant`` is prepended to every gauge sample's label tuple — see
    _build_query_gauges / _build_self_metrics. The query's SQL itself
    is tenant-agnostic; the daemon-level tenant identity gets stitched
    on at emit time so user-supplied YAML doesn't need to know about
    the multi-tenant deployment model.

    ``conn`` is a DuckDB connection (duckdb catalog mode) or a
    _PostgresCatalog (postgres catalog mode); only the fetch differs.

    On success: clears each value gauge before re-populating so label
    combinations that drop out between runs don't linger as stale series.
    On failure: increments the error counter and logs; the daemon stays
    up. Catalog flap is the expected steady-state failure mode. The
    outer scheduler watches the sequence of return values to decide
    whether to escalate to a reconnect.
    """
    t0 = time.monotonic()
    if liveness is not None:
        liveness.current_query_start = t0
    try:
        if isinstance(conn, _PostgresCatalog):
            cols, rows = conn.fetch(q)
        else:
            cols, rows = _fetch_duckdb(conn, q)
        try:
            label_idx = [cols.index(name) for name in q.labels]
            value_idx = [cols.index(name) for name in q.values]
        except ValueError as e:
            raise RuntimeError(
                f"query {q.name}: SQL must return columns named in labels+values; "
                f"got cols={cols} labels={q.labels} values={q.values}"
            ) from e
        # Always clear since every gauge has at least the tenant label
        # — clear() drops all (tenant, ...) label combinations registered
        # so far for this gauge, so per-run label set churn doesn't leak
        # stale series.
        for g in gauges.values():
            g.clear()
        for row in rows:
            label_vals = [str(row[i]) if row[i] is not None else "" for i in label_idx]
            for v_name, v_i in zip(q.values, value_idx):
                v = row[v_i]
                if v is None:
                    continue
                gauges[v_name].labels(tenant, *label_vals).set(float(v))
        elapsed = time.monotonic() - t0
        self_metrics.duration.labels(tenant, q.name).set(elapsed)
        self_metrics.last_success.labels(tenant, q.name).set_to_current_time()
        log.debug("query %s: %d rows in %.3fs", q.name, len(rows), elapsed)
        return True
    except Exception:
        # Close any transaction the failure left open (including the
        # explicit bracket in _fetch_duckdb). Best-effort: on a dead
        # connection the ROLLBACK fails too, and the reconnect path owns
        # recovery. _PostgresCatalog.fetch already rolled back.
        if not isinstance(conn, _PostgresCatalog):
            try:
                conn.execute("ROLLBACK")
            except Exception:  # noqa: BLE001
                pass
        log.exception("query %s failed", q.name)
        self_metrics.errors.labels(tenant, q.name).inc()
        return False
    finally:
        if liveness is not None:
            # Tick before clearing current_query_start so a concurrent reader
            # can never see "no query in flight AND no recent tick" — that
            # combination should only ever mean "scheduler dead".
            liveness.last_tick = time.monotonic()
            liveness.current_query_start = 0.0


def _scheduler_loop(
    conn: duckdb.DuckDBPyConnection | _PostgresCatalog,
    queries: list[Query],
    gauges: dict[str, dict[str, Gauge]],
    self_metrics: SelfMetrics,
    stop: threading.Event,
    tenant: str,
    liveness: _Liveness | None = None,
) -> None:
    """Run queries on per-query intervals until stop is set.

    Min-heap of ``(next_monotonic_ts, seq, idx)``. ``seq`` is a strict
    tiebreaker so the heap never compares Query objects (which would
    fail). Initial schedule fires every query at startup so /metrics
    populates as quickly as the catalog will respond. Catalog reads are
    short and serial — no need for parallel execution; one duckdb
    connection isn't safe for concurrent calls anyway.

    Tracks consecutive query failures across all queries; once the
    threshold is reached the scheduler raises ``_ReconnectNeeded`` so
    the outer loop can drop and re-establish the connection. Any
    successful run resets the counter — a single misbehaving query
    won't trip the reset on its own (threshold is well above the
    number of built-in queries).
    """
    seq = itertools.count()
    heap: list[tuple[float, int, int]] = []
    now = time.monotonic()
    for idx in range(len(queries)):
        heapq.heappush(heap, (now, next(seq), idx))
    if liveness is not None:
        # Flip BEFORE the first query runs so /-/healthy starts gating on
        # actual scheduler progress immediately. Without this the handler
        # stays in "starting → 200" mode until the first query completes,
        # masking a hang on the very first query.
        liveness.scheduler_started = True
    consecutive_failures = 0
    while not stop.is_set():
        next_ts, _, idx = heap[0]
        wait_for = next_ts - time.monotonic()
        if wait_for > 0 and stop.wait(wait_for):
            return
        heapq.heappop(heap)
        q = queries[idx]
        ok = _run_query(conn, q, gauges[q.name], self_metrics, tenant, liveness)
        if ok:
            consecutive_failures = 0
        else:
            consecutive_failures += 1
            if consecutive_failures >= CONSECUTIVE_FAILURE_THRESHOLD:
                raise _ReconnectNeeded(f"{consecutive_failures} consecutive query failures; reconnecting")
        heapq.heappush(heap, (time.monotonic() + q.interval_seconds, next(seq), idx))


class _HealthHandler(BaseHTTPRequestHandler):
    """Serve /metrics, /-/healthy, /-/ready.

    Liveness (/-/healthy): 200 while the scheduler is making progress
    (either ticking on schedule or currently running a query within the
    liveness timeout). 503 if a single query has been in flight past the
    timeout OR no query has ticked in that long — both mean the catalog
    connection or scheduler thread is wedged and a restart is the only
    recovery. Pre-scheduler-start the endpoint is unconditionally 200 so
    the startup probe doesn't kill the pod during initial connect backoff.

    Readiness (/-/ready): 200 once the scheduler has started; we
    deliberately do NOT gate on any individual query completing because
    some queries can be slow and blocking readiness on them would block
    rollout.
    """

    server_version = "ducklake-metrics/0"

    def log_message(self, format: str, *args) -> None:  # noqa: A002 - stdlib signature
        log.debug("http: " + format, *args)

    def _send(self, status: int, body: bytes, content_type: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802 - stdlib signature
        if self.path == "/metrics":
            reg = getattr(self.server, "registry", REGISTRY)
            body = generate_latest(reg)
            self._send(200, body, CONTENT_TYPE_LATEST)
        elif self.path == "/-/healthy":
            liveness = getattr(self.server, "liveness", None)
            alive, reason_code, message = _liveness_status(liveness, time.monotonic())
            body = f"{message}\n".encode()
            if not alive:
                # Fire the counter + the (debounced) log line before sending
                # the response so the signal goes out even if the kubelet
                # connection dies mid-write. See _on_unhealthy in main() for
                # the bound callback.
                cb = getattr(self.server, "on_unhealthy", None)
                if cb is not None:
                    cb(reason_code, message)
            self._send(200 if alive else 503, body, "text/plain; charset=utf-8")
        elif self.path == "/-/ready":
            ready = getattr(self.server, "ready", False)
            self._send(200 if ready else 503, b"ok\n" if ready else b"not ready\n", "text/plain; charset=utf-8")
        else:
            self._send(404, b"not found\n", "text/plain; charset=utf-8")


def _start_http(
    port: int,
    registry: CollectorRegistry | None = None,
    host: str = "",
    liveness: _Liveness | None = None,
    on_unhealthy: object | None = None,
) -> ThreadingHTTPServer:
    srv = ThreadingHTTPServer((host, port), _HealthHandler)
    srv.ready = False  # type: ignore[attr-defined]
    srv.registry = registry if registry is not None else REGISTRY  # type: ignore[attr-defined]
    srv.liveness = liveness  # type: ignore[attr-defined]
    srv.on_unhealthy = on_unhealthy  # type: ignore[attr-defined]
    threading.Thread(target=srv.serve_forever, name="http", daemon=True).start()
    log.info("HTTP server listening on %s:%d", host or "*", port)
    return srv


def _connect_settings(memory_limit: str | None) -> dict[str, str] | None:
    """connect() settings for --memory-limit; None keeps DuckDB's default."""
    return None if memory_limit is None else {"memory_limit": memory_limit}


_BACKOFF_INITIAL_SECONDS = 1.0
_BACKOFF_MAX_SECONDS = 60.0


def _connect_with_backoff(
    stop: threading.Event,
    self_metrics: SelfMetrics,
    tenant: str,
    liveness: _Liveness | None = None,
    memory_limit: str | None = None,
    catalog_mode: str = CATALOG_MODE_DUCKDB,
    pg_options: PgOptions | None = None,
) -> duckdb.DuckDBPyConnection | _PostgresCatalog | None:
    """Connect to the catalog with exponential backoff until it succeeds or stop is set.

    duckdb mode calls ducklake_maintenance.connect(); postgres mode calls
    _connect_postgres() and ignores ``memory_limit`` (main() logs that once).

    Returns the new connection on success, or None if the daemon was asked
    to shut down before connect succeeded. ``self_metrics.up`` is held at 0
    while we're trying. Backoff starts at 1s and caps at 60s; the cap is
    intentional so that a long catalog outage doesn't grow into 30-minute
    sleeps that miss the recovery window.

    Each retry stamps ``liveness.last_tick`` so the /-/healthy probe doesn't
    report "no scheduler tick" while we're legitimately waiting on the
    catalog to come back. Semantically: a daemon retrying connect IS doing
    useful work, even though no query has run yet. Without this stamp a
    >5min outage would flip the probe and k8s would restart the pod with a
    misleading reason that points at the scheduler thread instead of the
    catalog.

    ``memory_limit`` (when set) is handed to connect(), which applies it before
    it locks the session's configuration — DuckDB's default budget is ~75% of detected
    RAM, which inside a constrained pod (cgroup limit small, host RAM
    large) means DuckDB tries to grow well past the cgroup and the kernel
    OOM-kills the pod before the daemon can do anything useful. Setting it
    explicitly to a number that fits within `resources.limits.memory` (less
    Python interpreter + extension overhead, ~250-500Mi) keeps DuckDB inside
    the budget — e.g. '1GB' for a pod limit of 1.5Gi. The value is
    validated ONCE up-front (outside the retry loop) so a bad value fails
    fast at daemon startup rather than retrying forever in a tight loop
    that the broad except-clause below would otherwise swallow.
    """
    postgres = catalog_mode == CATALOG_MODE_POSTGRES
    if memory_limit is not None and not postgres:
        ducklake_maintenance._sanitize_setting_value(memory_limit)
    delay = _BACKOFF_INITIAL_SECONDS
    self_metrics.up.labels(tenant).set(0)
    while not stop.is_set():
        if liveness is not None:
            liveness.last_tick = time.monotonic()
        try:
            if postgres:
                return _connect_postgres(pg_options or PgOptions())
            conn = ducklake_maintenance.connect(settings=_connect_settings(memory_limit))
            if memory_limit is not None:
                log.info("Connected to DuckLake catalog (memory_limit=%s)", memory_limit)
            else:
                log.info("Connected to DuckLake catalog (memory_limit=DuckDB default)")
            return conn
        except Exception:
            log.exception("connect to DuckLake failed; retrying in %.0fs", delay)
            if stop.wait(delay):
                return None
            delay = min(delay * 2, _BACKOFF_MAX_SECONDS)
    return None


def _connect_once(memory_limit: str | None) -> duckdb.DuckDBPyConnection:
    """Single connect attempt for --once mode: no backoff — the CronJob's
    next tick IS the retry, and a loud fast failure is the signal we want
    (kube_job_status_failed is the alert surface, same as the maintenance
    cron)."""
    if memory_limit is not None:
        ducklake_maintenance._sanitize_setting_value(memory_limit)
    conn = ducklake_maintenance.connect(settings=_connect_settings(memory_limit))
    log.info(
        "Connected to DuckLake catalog (memory_limit=%s)",
        memory_limit if memory_limit is not None else "DuckDB default",
    )
    return conn


def _push_metrics(url: str, registry: CollectorRegistry) -> None:
    """POST the registry in exposition format to a Prometheus-import
    endpoint (VictoriaMetrics vmagent/vminsert `/api/v1/import/prometheus`).

    Plain exposition text over HTTP — the payload is byte-identical to what
    a scrape of the daemon would have produced, which is what keeps every
    existing dashboard selector working. urllib raises on >=400; VM answers
    204 on success.

    Scheme is validated to http(s) before opening: urllib also accepts
    file:// (the semgrep dynamic-urllib finding), and a misconfigured
    push URL must fail loudly rather than "succeed" against the local
    filesystem. The URL itself is operator-supplied deploy config (helm
    value → env), never request data."""
    scheme = urllib.parse.urlsplit(url).scheme
    if scheme not in ("http", "https"):
        raise ValueError(f"push-url must be http(s), got scheme {scheme!r}")
    body = generate_latest(registry)
    req = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={"Content-Type": CONTENT_TYPE_LATEST},
    )
    # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected
    with urllib.request.urlopen(req, timeout=30) as resp:  # noqa: S310 - scheme-validated operator config
        log.info("Pushed %d bytes to %s (HTTP %d)", len(body), url, resp.status)


def _run_once(
    queries: list[Query],
    tenant: str,
    push_url: str,
    memory_limit: str | None,
    catalog_mode: str = CATALOG_MODE_DUCKDB,
    pg_options: PgOptions | None = None,
) -> int:
    """One-shot mode: connect, run every query once, push, exit.

    ``catalog_mode`` is a resolved mode (postgres or duckdb, see
    _resolve_catalog_mode). In postgres mode DuckDB is never opened and
    ``memory_limit`` is ignored (logged once).

    Per-query failures do NOT fail the run — they are themselves pushed
    (ducklake_metrics_query_errors_total) and therefore visible where the
    dashboards already look. The run exits nonzero only when nothing useful
    could be produced or delivered: connect failure, zero successful
    queries, or push failure.

    A DEDICATED registry, never the global default: the default registry
    carries the untenanted python_*/process_* collectors, and pushing
    those through an import endpoint (no scrape instance label) would make
    every tenant's job fight over the same series. The push must contain
    exactly the tenant-labeled metrics and nothing else.
    """
    queries = _queries_for_mode(queries, catalog_mode)
    registry = CollectorRegistry()
    self_metrics = _build_self_metrics(registry)
    gauges = _build_query_gauges(queries, registry)

    try:
        if catalog_mode == CATALOG_MODE_POSTGRES:
            _log_memory_limit_ignored(memory_limit)
            conn = _connect_postgres(pg_options or PgOptions())
        else:
            conn = _connect_once(memory_limit)
    except Exception:
        log.exception("connect to DuckLake catalog failed (catalog mode %s)", catalog_mode)
        return 1
    try:
        self_metrics.up.labels(tenant).set(1)
        succeeded = 0
        for q in queries:
            if _run_query(conn, q, gauges[q.name], self_metrics, tenant):
                succeeded += 1
        log.info("Ran %d/%d queries successfully", succeeded, len(queries))
    finally:
        with contextlib.suppress(Exception):
            conn.close()

    if succeeded == 0:
        log.error("no query succeeded; not pushing a metrics payload of pure errors")
        return 1
    try:
        _push_metrics(push_url, registry)
    except Exception:
        log.exception("metrics push failed")
        return 1
    return 0


def _setup_logging() -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)-5s [%(name)s] %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
        stream=sys.stderr,
    )


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="DuckLake state-metrics daemon")
    p.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("DUCKLAKE_METRICS_PORT", "9100")),
        help="HTTP listen port (default 9100)",
    )
    p.add_argument(
        "--config",
        default=os.environ.get("DUCKLAKE_METRICS_CONFIG"),
        help="Path to user-supplied queries YAML (extends built-ins)",
    )
    p.add_argument(
        "--disable",
        default=os.environ.get("DUCKLAKE_METRICS_DISABLE", ""),
        help="Comma-separated query names to skip from built-ins",
    )
    p.add_argument(
        "--tenant",
        default=os.environ.get("DUCKLAKE_TENANT"),
        help=(
            "Tenant identity stamped onto every emitted metric as the "
            "`tenant` label. Required for the multi-tenant deployment "
            "model — one daemon per tenant, distinguished in Prometheus "
            "via this label. Falls back to DUCKLAKE_TENANT env."
        ),
    )
    p.add_argument(
        "--liveness-timeout-seconds",
        type=float,
        default=float(os.environ.get("DUCKLAKE_METRICS_LIVENESS_TIMEOUT", _DEFAULT_LIVENESS_TIMEOUT_SECONDS)),
        help=(
            "Liveness ceiling for /-/healthy: 503 returned when a single query has "
            "been running, OR no scheduler tick has happened, for this many seconds. "
            "Sized to allow the slowest legitimate query a comfortable margin. "
            f"Default {_DEFAULT_LIVENESS_TIMEOUT_SECONDS:.0f}s."
        ),
    )
    p.add_argument(
        "--duckdb-memory-limit",
        default=os.environ.get("DUCKLAKE_METRICS_MEMORY_LIMIT"),
        help=(
            "duckdb catalog mode only (ignored in postgres mode). "
            "DuckDB `memory_limit` applied right after connect (e.g. '512MB', '1GB'). "
            "DuckDB's default is ~75%% of detected RAM; inside a cgroup-limited pod "
            "that often resolves to the host RAM rather than the cgroup limit, and "
            "the kernel OOM-kills the pod once DuckDB tries to grow into "
            "non-existent memory. Size this WELL UNDER the pod's "
            "resources.limits.memory (leave headroom for the Python interpreter, "
            "the ducklake extension's in-memory catalog model, and HTTP server "
            "buffers — ~150-200Mi typical). Unset = DuckDB default (only safe on "
            "a host where DuckDB can actually use ~75%% of the reported RAM)."
        ),
    )
    p.add_argument(
        "--catalog-mode",
        default=os.environ.get("DUCKLAKE_METRICS_CATALOG_MODE", CATALOG_MODE_AUTO),
        help=(
            "How queries reach the catalog: `postgres` = direct Postgres connection, "
            "no DuckDB and no DuckLake ATTACH (runs each query's server_sql); "
            "`duckdb` = DuckDB with the full DuckLake ATTACH; `auto` (default) = "
            "postgres when DUCKLAKE_RDS_HOST is set and every selected query has a "
            "server_sql form, else duckdb. Falls back to DUCKLAKE_METRICS_CATALOG_MODE env."
        ),
    )
    p.add_argument(
        "--pg-statement-timeout-seconds",
        type=float,
        default=float(os.environ.get("DUCKLAKE_METRICS_PG_STATEMENT_TIMEOUT", _DEFAULT_PG_STATEMENT_TIMEOUT_SECONDS)),
        help=(
            "postgres mode: statement_timeout for each query's transaction "
            f"(default {_DEFAULT_PG_STATEMENT_TIMEOUT_SECONDS:g}s). Falls back to "
            "DUCKLAKE_METRICS_PG_STATEMENT_TIMEOUT env."
        ),
    )
    p.add_argument(
        "--pg-lock-timeout-seconds",
        type=float,
        default=float(os.environ.get("DUCKLAKE_METRICS_PG_LOCK_TIMEOUT", _DEFAULT_PG_LOCK_TIMEOUT_SECONDS)),
        help=(
            "postgres mode: lock_timeout for each query's transaction "
            f"(default {_DEFAULT_PG_LOCK_TIMEOUT_SECONDS:g}s). Falls back to "
            "DUCKLAKE_METRICS_PG_LOCK_TIMEOUT env."
        ),
    )
    p.add_argument(
        "--list-queries",
        action="store_true",
        help="Print resolved query list and exit (validates config without connecting)",
    )
    p.add_argument(
        "--once",
        action="store_true",
        help=(
            "One-shot mode for the per-tenant metrics CronJob: connect, run "
            "every query once, POST the exposition-format payload to "
            "--push-url, exit. No HTTP server, no scheduler, no backoff — "
            "the cron's next tick is the retry and a failed Job is the "
            "alert surface. Requires --push-url."
        ),
    )
    p.add_argument(
        "--push-url",
        default=os.environ.get("DUCKLAKE_METRICS_PUSH_URL"),
        help=(
            "Prometheus-import endpoint for --once mode, e.g. a "
            "VictoriaMetrics vmagent's /api/v1/import/prometheus. Falls "
            "back to DUCKLAKE_METRICS_PUSH_URL env."
        ),
    )
    return p


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    _setup_logging()

    disable = {s.strip() for s in args.disable.split(",") if s.strip()}
    queries = load_queries(args.config, disable)
    log.info("Loaded %d queries: %s", len(queries), [q.name for q in queries])

    if args.list_queries:
        for q in queries:
            print(f"{q.name}\t{q.interval_seconds}s\t{q.help}")
        return

    if not args.tenant:
        sys.exit(
            "tenant identity required: pass --tenant <name> or set DUCKLAKE_TENANT "
            "env. Stamped onto every emitted metric as the `tenant` label."
        )
    tenant: str = args.tenant
    log.info("Tenant: %s", tenant)

    try:
        catalog_mode = _resolve_catalog_mode(args.catalog_mode, queries)
        pg_options = PgOptions(args.pg_statement_timeout_seconds, args.pg_lock_timeout_seconds)
    except ValueError as e:
        sys.exit(str(e))
    log.info("Catalog mode: %s (requested %s)", catalog_mode, args.catalog_mode)

    if args.once:
        if not args.push_url:
            sys.exit("--once requires --push-url (or DUCKLAKE_METRICS_PUSH_URL env)")
        sys.exit(_run_once(queries, tenant, args.push_url, args.duckdb_memory_limit, catalog_mode, pg_options))

    queries = _queries_for_mode(queries, catalog_mode)
    if catalog_mode == CATALOG_MODE_POSTGRES:
        _log_memory_limit_ignored(args.duckdb_memory_limit)

    self_metrics = _build_self_metrics()
    gauges = _build_query_gauges(queries)

    stop = threading.Event()

    def _handle_signal(signum: int, _frame: object) -> None:
        log.info("Received signal %d; shutting down", signum)
        stop.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    liveness = _Liveness(timeout=args.liveness_timeout_seconds)

    # Debounce so kubelet's per-N-seconds /-/healthy scrape doesn't spam
    # the log while the probe stays 503 — log on the first transition into
    # an unhealthy reason and again only when the reason CHANGES. Counter
    # increments every time (operators alert off rate(); they don't want
    # debounce baked into the metric).
    last_logged_reason: dict[str, str | None] = {"reason": None}

    def _on_unhealthy(reason_code: str, message: str) -> None:
        self_metrics.liveness_failures.labels(tenant, reason_code).inc()
        if last_logged_reason["reason"] != reason_code:
            log.warning("liveness probe 503 (%s): %s", reason_code, message)
            last_logged_reason["reason"] = reason_code

    srv = _start_http(args.port, liveness=liveness, on_unhealthy=_on_unhealthy)
    log.info(
        "Scheduler starting; %d query(ies) registered; liveness timeout %.0fs",
        len(queries),
        liveness.timeout,
    )

    # Outer reconnect loop: every iteration establishes a fresh connection
    # (with backoff) and runs the scheduler against it. The scheduler exits
    # cleanly only on stop; on _ReconnectNeeded we drop the connection and
    # loop again. Readiness flips true after the first successful connect
    # and stays true thereafter — k8s shouldn't yank metrics traffic on
    # transient catalog flap, and there's no real "traffic" anyway.
    while not stop.is_set():
        conn = _connect_with_backoff(
            stop, self_metrics, tenant, liveness, args.duckdb_memory_limit, catalog_mode, pg_options
        )
        if conn is None:
            break
        self_metrics.up.labels(tenant).set(1)
        srv.ready = True  # type: ignore[attr-defined]
        try:
            _scheduler_loop(conn, queries, gauges, self_metrics, stop, tenant, liveness)
        except _ReconnectNeeded as e:
            log.warning("%s", e)
        finally:
            self_metrics.up.labels(tenant).set(0)
            with contextlib.suppress(Exception):
                conn.close()


if __name__ == "__main__":
    main()
