#!/usr/bin/env python3
"""DuckLake maintenance operations.

Standalone script for running DuckLake maintenance tasks (snapshot expiry,
file cleanup, orphan deletion, checkpoint) from a K8s CronJob or manually.

Requires the same env vars as the tools/justfile:
  DUCKLAKE_RDS_HOST, DUCKLAKE_RDS_PORT, DUCKLAKE_RDS_DATABASE,
  DUCKLAKE_RDS_USERNAME, DUCKLAKE_RDS_PASSWORD, DUCKLAKE_DATA_PATH,
  DUCKDB_S3_REGION
  (plus optional DUCKDB_S3_ENDPOINT, DUCKDB_S3_USE_SSL, DUCKDB_S3_URL_STYLE)

S3 credentials are optional:
  - Set BOTH DUCKDB_S3_ACCESS_KEY_ID and DUCKDB_S3_SECRET_ACCESS_KEY for the
    static-keys path (used by megaduck/viaduck where creds come from an IAM
    user synced via ExternalSecret).
  - Leave BOTH unset to use DuckDB's credential_chain provider, which picks up
    creds from the standard AWS chain (IRSA, instance profile, env, shared
    config). This is the path for per-tenant ducklings, where the pod is
    associated with a PodIdentityAssociation and no static-key Secret exists.
  - Setting exactly one of the two is a misconfiguration and refused at
    startup.

Optional:
  PUSHGATEWAY_URL — Prometheus Pushgateway address (e.g. http://pushgateway:9091).
                     If unset, metrics are not pushed and the script runs without instrumentation.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import logging
import os
import random
import re
import sys
import tempfile
import threading
import time
from collections import defaultdict
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Literal

import duckdb
import psycopg
from prometheus_client import CollectorRegistry, Gauge, pushadd_to_gateway
from psycopg import sql as pgsql

log = logging.getLogger("maintenance")


def _log_version() -> None:
    try:
        v = version("millpond")
    except PackageNotFoundError:
        v = "0.0.0+unknown"
    parts = [f"millpond {v} (maintenance)"]
    image = os.environ.get("MILLPOND_IMAGE")
    if image:
        parts.append(f"image={image}")
    log.info(" ".join(parts))


_SETTING_VALUE_RE = re.compile(r"^[a-zA-Z0-9_.:/\-@+=]+$")

# Tiered compaction spec.
# Bin semantics on DuckLake 1.4.x: min_file_size is inclusive, max_file_size is
# exclusive — verified empirically. Files at exactly the boundary fall into the
# higher tier. Targets are MiB (binary) so they line up with the byte literals.
_MIB = 1024 * 1024
TIERS = {
    1: {"min": None, "max": 1 * _MIB, "target": "128MiB"},  # < 1 MiB    -> ~128 MiB
    2: {"min": 1 * _MIB, "max": 10 * _MIB, "target": "128MiB"},  # [1, 10) MiB -> ~128 MiB
    3: {"min": 10 * _MIB, "max": 64 * _MIB, "target": "128MiB"},  # [10, 64) MiB -> ~128 MiB
}

# DuckLake's `ducklake_set_option('target_file_size', ...)` persists in the
# catalog across sessions and cannot be unset (NULL is rejected). When the
# option was unset before we touched it, restore to this documented default
# rather than leaving the catalog at whatever the last tier set.
DEFAULT_TARGET_FILE_SIZE = "128MiB"

# Single source of truth for the DuckLake ATTACH name. DuckLake creates a
# Postgres metadata schema named ``__ducklake_metadata_<attach_name>``, so the
# attach name and the schema name must always be derived from the same value
# or queries silently target the wrong schema.
ATTACH_NAME = "lake"
METADATA_SCHEMA = f"__ducklake_metadata_{ATTACH_NAME}"

# Direct Postgres ATTACH name used for `postgres_execute` / `postgres_query`
# calls; distinct from the DuckLake-catalog ATTACH (ATTACH_NAME).
PG_ATTACH_NAME = "pg"

# Name of the DuckDB S3 SECRET created at connect() time. Single source of
# truth so a future multi-region/cross-account scheme can scope additional
# SECRETs by name without dredging up every literal.
S3_SECRET_NAME = "s3"

# Postgres schema containing the DuckLake catalog tables. DuckLake 1.5.x on
# Postgres stores catalog tables in `public` directly (verified on megaduck);
# the `__ducklake_metadata_lake` name is a DuckDB-side namespace alias that
# the DuckLake extension exposes for `conn.execute()` queries but does NOT
# exist as an actual Postgres schema. Any SQL sent through `postgres_execute`
# or `postgres_query` (which bypass the DuckLake extension and hit Postgres
# directly) must use PG_CATALOG_SCHEMA, not METADATA_SCHEMA.
PG_CATALOG_SCHEMA = "public"

# DuckDB spill directory. The default ('.tmp' relative to CWD) is on the
# read-only rootfs in the millpond image, so any compaction that needs to spill
# crashes. /tmp is the writable emptyDir in the cron pod.
SPILL_DIR = "/tmp/duckdb_spill"

# Companion SQL file: header conventions plus runtime-loadable macros.
MAINTENANCE_SQL_PATH = Path(__file__).resolve().parent / "ducklake_maintenance.sql"

# Stable identifier for `pg_try_advisory_lock`. The lock guards mutual
# exclusion *between maintenance invocations*: it is held by the `pg`
# ATTACH connection, not by the catalog connection DuckLake uses
# internally for ducklake_* function calls, so it does NOT serialize
# against arbitrary other writers (e.g. the millpond ingest pods).
ADVISORY_LOCK_KEY_SQL = "hashtext('millpond-ducklake-maintenance')::bigint"


def _setup_logging(verbose: bool = False) -> None:
    level = "DEBUG" if verbose else os.environ.get("LOG_LEVEL", "INFO").upper()
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)-5s [%(name)s] %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
        stream=sys.stderr,
    )


def _require(name: str) -> str:
    val = os.environ.get(name)
    if not val:
        raise RuntimeError(f"Required environment variable {name} is not set")
    return val


def _escape_libpq(value: str | None) -> str:
    """Escape a value for a libpq connection string.

    Wraps in single quotes and backslash-escapes internal single quotes and
    backslashes, per the libpq connstring grammar (NOT the Postgres SQL
    parser's grammar — they're different parsers with different rules).
    """
    if value is None:
        return "''"
    escaped = value.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def _sanitize_setting_value(val: str) -> str:
    if not _SETTING_VALUE_RE.match(val):
        raise ValueError(f"Illegal character in DuckDB setting value: {val!r}")
    return val


def _positive_int(s: str) -> int:
    n = int(s)
    if n < 1:
        raise argparse.ArgumentTypeError(f"must be >= 1, got {n}")
    return n


def _nonneg_int(s: str) -> int:
    n = int(s)
    if n < 0:
        raise argparse.ArgumentTypeError(f"must be >= 0, got {n}")
    return n


def _positive_float(s: str) -> float:
    v = float(s)
    if not v > 0:
        raise argparse.ArgumentTypeError(f"must be > 0, got {v}")
    return v


def _as_directory(path: str) -> str:
    """`path` with a trailing slash, so a prefix match stops at the directory boundary."""
    return path if path.endswith("/") else path + "/"


def _lockdown_statements(data_path: str) -> list[str]:
    """The statements that end connect(): no new code, no new files, no new settings.

    DuckLake evaluates SQL text it reads from the catalog (sort expressions,
    inlined-data table names), and the catalog database is not trusted to hold
    only what DuckLake wrote. After these, a session can reach the lake's own
    files, the spill directory and the databases already attached.

    The order matters: allowed_directories cannot change once external access
    is off, and nothing can change once the configuration is locked.
    """
    directories = ", ".join(_sql_string_literal(_as_directory(d)) for d in (data_path, SPILL_DIR))
    return [
        "SET allow_community_extensions = false",
        "SET autoinstall_known_extensions = false",
        "SET autoload_known_extensions = false",
        f"SET allowed_directories = [{directories}]",
        "SET enable_external_access = false",
        "SET lock_configuration = true",
    ]


def connect(debug: bool = False, settings: dict[str, str] | None = None) -> duckdb.DuckDBPyConnection:
    """Connect to DuckLake using environment variables.

    debug=True re-enables DuckDB's HTTP logging and the postgres extension's
    query debug output. Both are off by default because they add per-call
    overhead that compounds across 30k+ S3 deletes and many catalog reads.

    settings are DuckDB settings for the session (see _compaction_settings).
    They must be passed here: the returned connection is locked down
    (_lockdown_statements) and rejects every later SET, LOAD and ATTACH.
    """
    settings = {name: _sanitize_setting_value(value) for name, value in (settings or {}).items()}
    # The image ships PostHog's unsigned DuckLake build (see the Dockerfile).
    conn = duckdb.connect(config={"allow_unsigned_extensions": "true"})

    conn.execute(f"SET temp_directory = '{SPILL_DIR}'")

    # Static keys are optional. If both DUCKDB_S3_ACCESS_KEY_ID and
    # DUCKDB_S3_SECRET_ACCESS_KEY are set, we use PROVIDER config (the
    # megaduck/viaduck path: an IAM user's static creds synced from Secrets
    # Manager). If both are absent, we use PROVIDER credential_chain so DuckDB
    # picks up creds from the standard AWS chain (IRSA, instance profile, env
    # vars, etc.) — the per-tenant duckling path, where the pod is associated
    # with a PodIdentityAssociation and there's no static-key Secret to sync.
    # Refuse a partial config: a single key set by itself is a misconfiguration
    # operators should hear about immediately, not silently swap to a
    # different credential source. Note: an empty-string env var (`""`) is
    # treated as unset, matching the way K8s ExternalSecrets sometimes mount
    # an empty value when a remote secret key is missing.
    s3_key = os.environ.get("DUCKDB_S3_ACCESS_KEY_ID")
    s3_secret = os.environ.get("DUCKDB_S3_SECRET_ACCESS_KEY")
    if bool(s3_key) != bool(s3_secret):
        key_state = "set" if s3_key else "unset"
        secret_state = "set" if s3_secret else "unset"
        raise RuntimeError(
            "DUCKDB_S3_ACCESS_KEY_ID and DUCKDB_S3_SECRET_ACCESS_KEY must be set together or both omitted; "
            f"got DUCKDB_S3_ACCESS_KEY_ID={key_state}, DUCKDB_S3_SECRET_ACCESS_KEY={secret_state}"
        )
    use_credential_chain = not s3_key

    # Region: required when on credential_chain. The legacy us-east-1 default
    # is kept for the static-keys path because megaduck/viaduck both run there
    # and have run without setting the var explicitly, but silently defaulting
    # a per-tenant duckling in (say) eu-west-1 to us-east-1 would resolve creds
    # to a region whose bucket may not exist. Fail loudly instead.
    if use_credential_chain:
        s3_region = _require("DUCKDB_S3_REGION")
    else:
        s3_region = os.environ.get("DUCKDB_S3_REGION", "us-east-1")
    s3_defaults = {
        "s3_region": s3_region,
        "s3_endpoint": f"s3.{s3_region}.amazonaws.com",
        "s3_use_ssl": "true",
        "s3_url_style": "vhost",
    }

    for key in (
        "DUCKDB_S3_ENDPOINT",
        "DUCKDB_S3_ACCESS_KEY_ID",
        "DUCKDB_S3_SECRET_ACCESS_KEY",
        "DUCKDB_S3_USE_SSL",
        "DUCKDB_S3_URL_STYLE",
        "DUCKDB_S3_REGION",
    ):
        val = os.environ.get(key)
        setting = key.lower().replace("duckdb_", "")
        if val is not None:
            conn.execute(f"SET {setting} = '{_sanitize_setting_value(val)}'")
        elif setting in s3_defaults:
            conn.execute(f"SET {setting} = '{_sanitize_setting_value(s3_defaults[setting])}'")

    conn.execute("LOAD httpfs")
    conn.execute("LOAD ducklake")
    conn.execute("LOAD postgres")
    if use_credential_chain:
        # Provides PROVIDER credential_chain. Loaded by name because autoload
        # is off by the time connect() returns.
        conn.execute("LOAD aws")
    conn.execute(f"SET enable_http_logging = {str(debug).lower()}")
    conn.execute(f"SET pg_debug_show_queries = {str(debug).lower()}")

    # On a high-frequency write workload (millpond ingest pods writing
    # continuously), the snapshot_id sequence advances rapidly. A large
    # compaction commit retries up to ducklake_max_retry_count times on
    # snapshot ID collision before giving up. The default of 10 is far too
    # low when millpond is committing hundreds of snapshots per minute.
    retry_count = int(os.environ.get("COMPACTION_MAX_RETRY_COUNT", "200"))
    conn.execute(f"SET ducklake_max_retry_count = {retry_count}")

    # After the LOADs: http_timeout only exists once httpfs is loaded.
    for name, value in settings.items():
        conn.execute(f"SET {name} = '{value}'")
    if settings:
        log.info("session settings: %s", " ".join(f"{name}={value}" for name, value in settings.items()))

    # Modern DuckLake (1.5.x, pinned by millpond) reads S3 through the SECRET
    # manager from both the catalog driver and ad-hoc httpfs ops (`glob`,
    # `read_parquet`, ATTACH against `ducklake:s3://...`). The legacy
    # `SET s3_*` block above is kept for httpfs-pre-secret compatibility, but
    # the SECRET below is what actually authenticates the runtime path on
    # 1.5.x.
    s3_endpoint_val = os.environ.get("DUCKDB_S3_ENDPOINT", s3_defaults["s3_endpoint"])
    s3_use_ssl_val = os.environ.get("DUCKDB_S3_USE_SSL", s3_defaults["s3_use_ssl"])
    s3_url_style_val = os.environ.get("DUCKDB_S3_URL_STYLE", s3_defaults["s3_url_style"])
    for v in (s3_endpoint_val, s3_use_ssl_val, s3_url_style_val, s3_region):
        if v:
            _sanitize_setting_value(v)
    if use_credential_chain:
        # No KEY_ID/SECRET — credential_chain delegates to the AWS SDK chain
        # (IRSA token at /var/run/secrets/eks.amazonaws.com/..., ECS container
        # role, EC2 instance profile, env vars, shared config). DuckDB
        # validates the chain at CREATE time: if no provider resolves, CREATE
        # itself raises `Secret Validation Failure: ... Credential Chain`, so
        # an empty IRSA / missing PodIdentityAssociation surfaces here rather
        # than as an opaque HTTP 403 on the first httpfs op. The resolved
        # temporary creds (e.g. an STS token from IRSA) are cached on the
        # SECRET for the connection lifetime and NOT refreshed — fine for the
        # short-lived compactor CronJob, but long-running daemons need
        # external refresh (see ducklake_metrics.py's docstring).
        try:
            conn.execute(
                f"CREATE OR REPLACE SECRET {S3_SECRET_NAME} ("
                f"TYPE s3, PROVIDER credential_chain, "
                f"REGION '{s3_region}', ENDPOINT '{s3_endpoint_val}', "
                f"URL_STYLE '{s3_url_style_val}', USE_SSL {s3_use_ssl_val})"
            )
        except duckdb.Error as e:
            raise RuntimeError(
                "S3 credential_chain resolution failed at CREATE SECRET; verify the pod has a working "
                "PodIdentityAssociation / IRSA / instance-profile / env-var / shared-config credential chain. "
                f"Original error: {e}"
            ) from e
    else:
        # Static keys path: validate to keep the f-string injection-safe
        # alongside the rest of the inputs already validated above.
        _sanitize_setting_value(s3_key)
        _sanitize_setting_value(s3_secret)
        conn.execute(
            f"CREATE OR REPLACE SECRET {S3_SECRET_NAME} ("
            f"TYPE s3, PROVIDER config, "
            f"KEY_ID '{s3_key}', SECRET '{s3_secret}', "
            f"REGION '{s3_region}', ENDPOINT '{s3_endpoint_val}', "
            f"URL_STYLE '{s3_url_style_val}', USE_SSL {s3_use_ssl_val})"
        )

    rds_host = _require("DUCKLAKE_RDS_HOST")
    rds_port = os.environ.get("DUCKLAKE_RDS_PORT", "5432")
    rds_database = os.environ.get("DUCKLAKE_RDS_DATABASE", "ducklake")
    rds_username = os.environ.get("DUCKLAKE_RDS_USERNAME", "ducklake")
    rds_password = _require("DUCKLAKE_RDS_PASSWORD")
    data_path = _require("DUCKLAKE_DATA_PATH")

    pg_connstr = (
        f"host={rds_host} port={rds_port} "
        f"dbname={_escape_libpq(rds_database)} user={_escape_libpq(rds_username)} "
        f"password={_escape_libpq(rds_password)}"
    )
    pg_connstr_sql = pg_connstr.replace("'", "''")
    conn.execute(f"""
        ATTACH 'ducklake:postgres:{pg_connstr_sql}' AS {ATTACH_NAME} (
            DATA_PATH '{data_path.replace("'", "''")}'
        )
    """)
    # Direct Postgres ATTACH for postgres_execute / postgres_query; needed by
    # the catalog-maintenance recipes that touch ctid or run DML the duckdb
    # postgres extension doesn't expose duckdb-side.
    conn.execute(f"ATTACH '{pg_connstr_sql}' AS {PG_ATTACH_NAME} (TYPE postgres)")

    if MAINTENANCE_SQL_PATH.exists():
        # File is executed verbatim by both ducklake_maintenance.py and the duckdb CLI's
        # `.read` meta-command (the `just shell` recipe), so it must contain no
        # templating placeholders — references to `__ducklake_metadata_lake`
        # are written literally to keep both paths consistent.
        conn.execute(MAINTENANCE_SQL_PATH.read_text())
        log.debug("Loaded SQL macros from %s", MAINTENANCE_SQL_PATH)
    else:
        log.warning("ducklake_maintenance.sql not found at %s; macros unavailable", MAINTENANCE_SQL_PATH)

    for statement in _lockdown_statements(data_path):
        conn.execute(statement)

    log.info(
        "Connected: metadata=%s:%s/%s data=%s",
        rds_host,
        rds_port,
        rds_database,
        data_path,
    )
    return conn


def expire(conn: duckdb.DuckDBPyConnection, days: int, dry_run: bool) -> None:
    """Expire snapshots older than N days."""
    log.info("Expiring snapshots older than %d days (dry_run=%s)", days, dry_run)
    if not dry_run:
        # Mutating path: mutex against expire-snapshots / cleanup-family
        # invocations. Racing queue-INSERTs from two expiry paths produce
        # duplicate ducklake_files_scheduled_for_deletion rows, which poison
        # cleanup-all via NoSuchKey (see dedup_deletions).
        _acquire_advisory_lock(conn)
    result = conn.execute(
        f"CALL ducklake_expire_snapshots('{ATTACH_NAME}', "
        f"older_than => now() - INTERVAL '{days} days', "
        f"dry_run => {str(dry_run).lower()})"
    ).fetchall()
    for row in result:
        log.info("expire: %s", row)


def _pg_query_one(conn: duckdb.DuckDBPyConnection, sql: str) -> tuple:
    """Run a SELECT via the pg ATTACH and return the first row."""
    return conn.execute(f"SELECT * FROM postgres_query('{PG_ATTACH_NAME}', {_sql_string_literal(sql)})").fetchone()


def _pg_execute(conn: duckdb.DuckDBPyConnection, sql: str) -> None:
    """Run a DML statement via the pg ATTACH."""
    conn.execute(f"CALL postgres_execute('{PG_ATTACH_NAME}', {_sql_string_literal(sql)})")


def expire_snapshots(
    conn: duckdb.DuckDBPyConnection, days: int, batch_size: int, num_batches: int | None, dry_run: bool
) -> None:
    """Postgres-native snapshot expiry that bypasses ducklake_expire_snapshots.

    DuckLake's built-in OOMs on large catalogs because it loads all matching
    snapshot rows into a DuckDB in-memory vector at bind time, before deleting
    anything. This function replicates the same DELETE cascade entirely via
    postgres_execute, in bounded snapshot_id-ordered batches.

    Per batch (ONE postgres_execute call = ONE transaction):
      1. SELECT next `batch_size` expired snapshot_ids (ORDER BY snapshot_id),
         always excluding MAX(snapshot_id) — the head snapshot is never
         expired, no matter how old. This mirrors the guard in the fork
         built-in (ducklake_expire_snapshots.cpp): DuckLake resolves ALL
         state from the newest snapshot row, so expiring it bricks the
         catalog (an idle tenant older than --days would otherwise lose
         every snapshot).
      2. Find dead DATA files: end_snapshot in batch, and NO snapshot outside
         this batch bridges [begin, end)
         → INSERT paths into ducklake_files_scheduled_for_deletion
         → DELETE cascade: column_stats → partition_value → variant_stats → data_file
      3. Find dead DELETE VECTORS: same liveness check against ducklake_delete_file
         → INSERT paths into ducklake_files_scheduled_for_deletion
         → DELETE from ducklake_delete_file
      4. DELETE ducklake_snapshot_changes, then ducklake_snapshot rows

    After all batches: run cleanup-all to physically delete S3 objects.

    Liveness is STRUCTURAL, matching the cascade in the fork: a file
    survives if ANY snapshot row in [begin_snapshot, end_snapshot) survives
    this run's deletions — expressed as "a bridging snapshot NOT IN this
    batch's id list" (ids are processed in ascending order, so every id
    below the batch was deleted by an earlier batch or is being deleted
    now; ids above it are retained). The previous predicate mixed a
    snapshot_time-vs-cutoff test into the bridging check, which could
    classify a file as dead while a later-batch or --num-batches-spared
    snapshot still referenced it — queueing live data for S3 deletion.

    Atomicity: each batch's INSERT + DELETE cascade + snapshot DELETE
    ships as one multi-statement postgres_execute call — one transaction. A
    crash between batches leaves whole batches applied or not applied —
    never a snapshot row whose data-file rows are missing (readers of a
    surviving snapshot would otherwise see its files vanish). Re-running
    converges: the batch SELECT simply finds the remaining expired ids.

    Schema note: SQL sent via _pg_execute/_pg_query_one hits Postgres directly
    and must use PG_CATALOG_SCHEMA ('public'), not METADATA_SCHEMA
    ('__ducklake_metadata_lake'). The latter is a DuckDB-side alias exposed by
    the DuckLake extension and does not exist as an actual Postgres schema.
    """
    s = PG_CATALOG_SCHEMA  # short alias; all SQL here goes through postgres_execute
    _acquire_advisory_lock(conn)

    # Capture the expiry cutoff once as a Postgres timestamptz literal so that
    # every statement in this run uses the identical boundary. Without this,
    # each postgres_execute call re-evaluates NOW() in its own transaction and
    # a snapshot right at the boundary could be classified as "expired" by the
    # batch SELECT but "live" by the NOT EXISTS liveness check (or vice versa).
    cutoff_text = _pg_query_one(conn, f"SELECT (NOW() - INTERVAL '{days} days')::text")[0]
    cutoff_sql = f"TIMESTAMPTZ '{cutoff_text}'"

    head_guard = f"snapshot_id != (SELECT MAX(snapshot_id) FROM {s}.ducklake_snapshot)"

    if dry_run:
        row = _pg_query_one(
            conn,
            f"SELECT COUNT(*) FROM {s}.ducklake_snapshot WHERE snapshot_time < {cutoff_sql} AND {head_guard}",
        )
        log.info(
            "expire-snapshots dry-run: %d snapshots older than %d days (batch_size=%d); "
            "run without --dry-run to see per-batch dead file counts",
            row[0],
            days,
            batch_size,
        )
        return

    total_snapshots = 0
    total_dead_data_files = 0
    total_dead_delete_vectors = 0
    batch_num = 0

    while True:
        batch_select = (
            f"SELECT snapshot_id FROM {s}.ducklake_snapshot "
            f"WHERE snapshot_time < {cutoff_sql} AND {head_guard} "
            f"ORDER BY snapshot_id LIMIT {batch_size}"
        )
        rows = conn.execute(
            f"SELECT snapshot_id FROM postgres_query('{PG_ATTACH_NAME}', {_sql_string_literal(batch_select)})"
        ).fetchall()
        if not rows:
            log.info("expire-snapshots: no expired snapshots remaining, done")
            break
        if num_batches is not None and batch_num >= num_batches:
            log.info("expire-snapshots: reached --num-batches limit (%d), stopping", num_batches)
            break

        batch_num += 1
        snapshot_ids = [row[0] for row in rows]
        id_list = ", ".join(str(i) for i in snapshot_ids)

        # WHERE clause for both data-file and delete-vector dead checks.
        # A file/vector is dead when its end_snapshot is in this expired
        # batch AND no snapshot OUTSIDE this batch bridges [begin_snapshot,
        # end_snapshot). Structural, matching the cascade in the fork — NOT
        # a time comparison: ids are deleted in ascending order, so at the
        # moment a file's end_snapshot is processed, every potential bridge
        # below it is already gone (earlier batch) or in this batch's
        # id_list; a later-batch id or --num-batches survivor that bridges
        # keeps the file alive (it is re-examined if that id expires later).
        # Excluding the batch by id also makes the predicate evaluate
        # identically before and after this transaction's own snapshot
        # DELETEs, so statement order within the batch txn is irrelevant.
        # Concurrent writers only append ids above MAX, which can never
        # fall inside an old [begin, end) window.
        def _dead_where(alias: str) -> str:
            return (
                f"{alias}.end_snapshot IN ({id_list}) "
                f"AND NOT EXISTS ("
                f"  SELECT 1 FROM {s}.ducklake_snapshot live "
                f"  WHERE live.snapshot_id >= {alias}.begin_snapshot "
                f"  AND live.snapshot_id < {alias}.end_snapshot "
                f"  AND live.snapshot_id NOT IN ({id_list})"
                f")"
            )

        # --- Dead data files ---
        dead_data_where = _dead_where("df")
        dead_data_full_subq = (
            f"SELECT df.data_file_id, df.path, df.path_is_relative "
            f"FROM {s}.ducklake_data_file df WHERE {dead_data_where}"
        )

        dead_data_count = _pg_query_one(conn, f"SELECT COUNT(*) FROM ({dead_data_full_subq}) _d")[0]

        # --- Dead delete vectors (positional delete files) ---
        dead_dv_where = _dead_where("dv")
        dead_dv_full_subq = (
            f"SELECT dv.delete_file_id AS data_file_id, dv.path, dv.path_is_relative "
            f"FROM {s}.ducklake_delete_file dv WHERE {dead_dv_where}"
        )

        dead_dv_count = _pg_query_one(conn, f"SELECT COUNT(*) FROM ({dead_dv_full_subq}) _d")[0]

        log.info(
            "expire-snapshots: batch %d: snapshot_ids [%d..%d] (%d), dead_data_files=%d dead_delete_vectors=%d",
            batch_num,
            snapshot_ids[0],
            snapshot_ids[-1],
            len(snapshot_ids),
            dead_data_count,
            dead_dv_count,
        )

        # One postgres_execute call = one transaction for the whole batch:
        # queue-INSERTs, file-row cascade, and snapshot DELETEs commit
        # together or not at all (see docstring "Atomicity"). The dead-file
        # sets are materialized ONCE into ON COMMIT DROP temp tables (same
        # pattern as repair-partition-values) so the expensive
        # ducklake_data_file scan runs once per batch instead of once per
        # referencing statement. Queue INSERTs stay textually before the
        # file DELETEs to preserve the schedule-before-drop invariant if
        # this is ever split up again. SET LOCAL bounds a blocked/runaway
        # batch so the advisory lock cannot be held forever.
        _pg_execute(
            conn,
            f"SET LOCAL statement_timeout = '{_EXPIRE_SNAPSHOTS_STATEMENT_TIMEOUT}'; "
            f"SET LOCAL lock_timeout = '{_EXPIRE_SNAPSHOTS_LOCK_TIMEOUT}'; "
            f"CREATE TEMP TABLE _expire_dead_data ON COMMIT DROP AS {dead_data_full_subq}; "
            f"CREATE TEMP TABLE _expire_dead_dv ON COMMIT DROP AS {dead_dv_full_subq}; "
            f"INSERT INTO {s}.ducklake_files_scheduled_for_deletion "
            f"  (data_file_id, path, path_is_relative, schedule_start) "
            f"SELECT d.data_file_id, d.path, d.path_is_relative, NOW() "
            f"FROM _expire_dead_data d "
            f"WHERE NOT EXISTS ("
            f"  SELECT 1 FROM {s}.ducklake_files_scheduled_for_deletion x "
            f"  WHERE x.data_file_id = d.data_file_id"
            f"); "
            f"INSERT INTO {s}.ducklake_files_scheduled_for_deletion "
            f"  (data_file_id, path, path_is_relative, schedule_start) "
            f"SELECT d.data_file_id, d.path, d.path_is_relative, NOW() "
            f"FROM _expire_dead_dv d "
            f"WHERE NOT EXISTS ("
            f"  SELECT 1 FROM {s}.ducklake_files_scheduled_for_deletion x "
            f"  WHERE x.data_file_id = d.data_file_id"
            f"); "
            f"DELETE FROM {s}.ducklake_file_column_stats "
            f"  WHERE data_file_id IN (SELECT data_file_id FROM _expire_dead_data); "
            f"DELETE FROM {s}.ducklake_file_partition_value "
            f"  WHERE data_file_id IN (SELECT data_file_id FROM _expire_dead_data); "
            f"DELETE FROM {s}.ducklake_file_variant_stats "
            f"  WHERE data_file_id IN (SELECT data_file_id FROM _expire_dead_data); "
            f"DELETE FROM {s}.ducklake_data_file "
            f"  WHERE data_file_id IN (SELECT data_file_id FROM _expire_dead_data); "
            f"DELETE FROM {s}.ducklake_delete_file "
            f"  WHERE delete_file_id IN (SELECT data_file_id FROM _expire_dead_dv); "
            f"DELETE FROM {s}.ducklake_snapshot_changes WHERE snapshot_id IN ({id_list}); "
            f"DELETE FROM {s}.ducklake_snapshot WHERE snapshot_id IN ({id_list})",
        )

        total_snapshots += len(snapshot_ids)
        total_dead_data_files += dead_data_count
        total_dead_delete_vectors += dead_dv_count

    log.info(
        "expire-snapshots: done: %d snapshots expired, %d dead data files + %d delete vectors "
        "scheduled for deletion (%d batches, batch_size=%d, num_batches=%s); run cleanup-all to delete S3 objects",
        total_snapshots,
        total_dead_data_files,
        total_dead_delete_vectors,
        batch_num,
        batch_size,
        str(num_batches) if num_batches is not None else "unlimited",
    )


def _scheduled_for_deletion_count(conn: duckdb.DuckDBPyConnection) -> int:
    """Queue depth of ducklake_files_scheduled_for_deletion."""
    return conn.execute(f"SELECT COUNT(*) FROM {METADATA_SCHEMA}.ducklake_files_scheduled_for_deletion").fetchone()[0]


def _log_cleanup_throughput(
    operation: str,
    files_processed: int,
    elapsed_s: float,
    queue_depth_after: int,
) -> None:
    """Emit one structured line with cleanup throughput stats.

    Single line, key=value pairs, grep-friendly. ``files_processed`` is taken
    directly from the count of rows ``ducklake_cleanup_old_files`` returned
    rather than from a queue-depth delta — the delta is wrong if any other
    writer enqueues deletions during the call (and the maintenance advisory
    lock by design only mutexes maintenance invocations, not arbitrary
    writers). ``queue_depth_after`` gives a "how much remains" signal but
    isn't used in the rate.
    """
    rate = files_processed / elapsed_s if elapsed_s > 0 else 0.0
    log.info(
        "%s throughput: files_processed=%d elapsed_s=%.1f rate_obj_s=%.1f queue_depth_after=%d",
        operation,
        files_processed,
        elapsed_s,
        rate,
        queue_depth_after,
    )


# Bound on the live-path guard's DELETE. If it times out, cleanup does not run.
# The count queries before and after it are read-only and not bounded here.
_PROTECT_LIVE_PATHS_STATEMENT_TIMEOUT = "300s"
_PROTECT_LIVE_PATHS_SAMPLE = 20


def _table_paths_cte() -> str:
    """CTE `tp(table_id, tpath)`: every version of every table's path, absolute.

    Needs a preceding CTE `dp(data_path)`.
    """
    s = PG_CATALOG_SCHEMA
    return (
        f"tp AS (SELECT DISTINCT t.table_id, "
        f"  CASE WHEN t.path_is_relative THEN "
        f"    (CASE WHEN sc.path_is_relative THEN dp.data_path || sc.path ELSE sc.path END) || t.path "
        f"  ELSE t.path END AS tpath "
        f"  FROM {s}.ducklake_table t JOIN {s}.ducklake_schema sc USING (schema_id), dp)"
    )


def _queued_live_paths_cte() -> str:
    """CTE prefix exposing `hit(rid)`: queue rows whose file another catalog row still references.

    The queue stores a path, not a file identity, and deletion is by path. The
    same path can be registered twice (ducklake_add_data_files has no
    dedup-by-path): once in a row that was later ended, once in a row that is
    live. Expiring the ended row queues the path, and cleanup would then delete
    the object under the live row.

    Paths are compared in absolute form. Queue paths are relative to the
    catalog data_path; data and delete file paths are relative to their table
    path (data_path + schema path + table path) or absolute when registered
    with ducklake_add_data_files. A table can have several versions with
    different paths; every version is considered, which can only protect more.

    Any remaining data or delete file row with the path protects it, ended or
    not, as long as it is not the queued file itself: an ended row that has not
    expired is still read by time travel, and expiring it later queues the path
    again. Expiry removes the rows it queues, so this cannot keep a path queued
    forever.
    """
    s = PG_CATALOG_SCHEMA
    return (
        f"WITH dp AS (SELECT value AS data_path FROM {s}.ducklake_metadata "
        f"  WHERE key = 'data_path' AND scope IS NULL), "
        f"{_table_paths_cte()}, "
        f"ref AS ("
        f"  SELECT d.data_file_id AS fid, "
        f"    CASE WHEN d.path_is_relative THEN tp.tpath || d.path ELSE d.path END AS abs "
        f"  FROM {s}.ducklake_data_file d LEFT JOIN tp USING (table_id) "
        f"  UNION ALL "
        f"  SELECT d.delete_file_id, CASE WHEN d.path_is_relative THEN tp.tpath || d.path ELSE d.path END "
        f"  FROM {s}.ducklake_delete_file d LEFT JOIN tp USING (table_id)), "
        f"hit AS (SELECT q.ctid AS rid, q.path FROM {s}.ducklake_files_scheduled_for_deletion q, dp "
        f"  WHERE EXISTS (SELECT 1 FROM ref "
        f"    WHERE ref.abs = (CASE WHEN q.path_is_relative THEN dp.data_path || q.path ELSE q.path END) "
        f"      AND ref.fid IS DISTINCT FROM q.data_file_id)) "
    )


def _queued_live_paths_count_sql() -> str:
    sample = f"SELECT path FROM hit ORDER BY path LIMIT {_PROTECT_LIVE_PATHS_SAMPLE}"
    return (
        _queued_live_paths_cte()
        # Named columns: the query runs through postgres_query, which rejects duplicate column names.
        + f"SELECT (SELECT COUNT(*) FROM hit) AS hits, (SELECT string_agg(path, ', ') FROM ({sample}) x) AS sample, "
        "(SELECT COUNT(*) FROM dp WHERE data_path IS NOT NULL) AS data_paths"
    )


def _queued_live_paths_delete_sql() -> str:
    return (
        _queued_live_paths_cte() + f"DELETE FROM {PG_CATALOG_SCHEMA}.ducklake_files_scheduled_for_deletion "
        "WHERE ctid IN (SELECT rid FROM hit)"
    )


def _queued_live_paths_check(conn: duckdb.DuckDBPyConnection) -> tuple:
    """Run the count query. Raises when the catalog data path does not resolve to one value.

    Every comparison goes through the data path, so without exactly one the
    query matches nothing and would report a clean queue.
    """
    count, sample, data_paths = _pg_query_one(conn, _queued_live_paths_count_sql())
    if data_paths != 1:
        raise RuntimeError(
            f"protect-live-paths: expected one catalog data_path in ducklake_metadata, found {data_paths}; "
            "refusing to run cleanup"
        )
    return count, sample, data_paths


def protect_live_paths(conn: duckdb.DuckDBPyConnection, dry_run: bool) -> int:
    """Remove from the deletion queue every path another data or delete file row still references.

    Runs before every ducklake_cleanup_old_files call. A hit means something
    upstream registered one path twice and ended one of the registrations; it
    is logged at ERROR because without this guard the live file would have
    been deleted. Returns the number of queue rows that matched.
    """
    count, sample, data_paths = _queued_live_paths_check(conn)
    if not count:
        return 0
    log.error(
        "protect-live-paths: %d queued path(s) are still referenced by a file in the catalog and will NOT be "
        "deleted, including where a dry-run cleanup lists them below (dry_run=%s); first %d: %s",
        count,
        dry_run,
        _PROTECT_LIVE_PATHS_SAMPLE,
        sample,
    )
    if dry_run:
        return count
    _pg_execute(
        conn,
        # One call = one transaction; SET LOCAL bounds the statement.
        f"SET LOCAL statement_timeout = '{_PROTECT_LIVE_PATHS_STATEMENT_TIMEOUT}'; {_queued_live_paths_delete_sql()}",
    )
    remaining = _queued_live_paths_check(conn)[0]
    if remaining:
        raise RuntimeError(
            f"protect-live-paths: {remaining} queued path(s) still reference a live file after removal; "
            "refusing to run cleanup"
        )
    log.info("protect-live-paths: removed %d queue row(s)", count)
    return count


def cleanup(conn: duckdb.DuckDBPyConnection, days: int, dry_run: bool) -> None:
    """Delete files scheduled for deletion older than N days."""
    if not dry_run:
        # Mutating path: mutex against other maintenance invocations (the
        # extension-side maintenance in ingest pods does NOT take this lock;
        # see _acquire_advisory_lock docstring). Same-session re-acquisition
        # by nested callers (maintain -> expire/cleanup, fsck -> cleanup_all_safe)
        # is fine: pg advisory locks are reentrant per session.
        _acquire_advisory_lock(conn)
    log.info("Cleaning up files older than %d days (dry_run=%s)", days, dry_run)
    # Never delete a path a live file still references, whatever queued it.
    protect_live_paths(conn, dry_run)
    t0 = time.monotonic()
    result = conn.execute(
        f"CALL ducklake_cleanup_old_files('{ATTACH_NAME}', "
        f"older_than => now() - INTERVAL '{days} days', "
        f"dry_run => {str(dry_run).lower()})"
    ).fetchall()
    elapsed = time.monotonic() - t0
    for row in result:
        log.info("cleanup: %s", row)
    if not dry_run:
        # Skip throughput log on dry_run: ducklake_cleanup_old_files returns the
        # would-be-deleted rows in dry-run mode, so len(result) is the preview
        # count, not actually-processed work — claiming a rate from that would
        # be misleading.
        _log_cleanup_throughput("cleanup", len(result), elapsed, _scheduled_for_deletion_count(conn))


def cleanup_all(conn: duckdb.DuckDBPyConnection) -> None:
    """Delete all files scheduled for deletion regardless of age.

    Deliberately no dry_run parameter: ducklake_cleanup_old_files with
    cleanup_all => true has no preview form, and the previous "accept
    --dry-run, log 'skipping', do nothing" behavior taught operators they
    had previewed something when they had previewed nothing. The CLI now
    rejects --dry-run outright; age-gated previews exist as cleanup-dry-run
    and the full pipeline preview as fsck-dry-run.
    """
    _acquire_advisory_lock(conn)
    log.info("Cleaning up all files scheduled for deletion")
    protect_live_paths(conn, dry_run=False)
    t0 = time.monotonic()
    result = conn.execute(f"CALL ducklake_cleanup_old_files('{ATTACH_NAME}', cleanup_all => true)").fetchall()
    elapsed = time.monotonic() - t0
    for row in result:
        log.info("cleanup-all: %s", row)
    _log_cleanup_throughput("cleanup-all", len(result), elapsed, _scheduled_for_deletion_count(conn))


def _sql_string_literal(s: str) -> str:
    """Quote a Python string as a SQL string literal (single-quote-doubled)."""
    return "'" + s.replace("'", "''") + "'"


def _acquire_advisory_lock(conn: duckdb.DuckDBPyConnection) -> None:
    """Take the maintenance advisory lock or raise if another session holds it.

    The lock is taken on the `pg` ATTACH and released automatically when that
    connection closes (including on crash); no explicit release needed for
    single-subcommand invocations. Any subcommand that mutates the catalog
    should call this before doing so.
    """
    inner_sql = f"SELECT pg_try_advisory_lock({ADVISORY_LOCK_KEY_SQL}) AS acquired"
    held = conn.execute(
        f"SELECT acquired FROM postgres_query('{PG_ATTACH_NAME}', {_sql_string_literal(inner_sql)})"
    ).fetchone()[0]
    if not held:
        raise RuntimeError(
            "Another maintenance session is holding the advisory lock; aborting. "
            "If you're sure no other invocation is running, the previous holder's "
            "connection may not have closed cleanly — wait a few seconds and retry."
        )
    log.info("Acquired advisory lock %s", ADVISORY_LOCK_KEY_SQL)


def dedup_deletions(conn: duckdb.DuckDBPyConnection, dry_run: bool) -> None:
    """Drop duplicate rows from ducklake_files_scheduled_for_deletion.

    The same path can land in the queue across multiple snapshots (DuckLake
    bug c5); combined with c1, the second visit poisons cleanup-all because
    the S3 DELETE returns NoSuchKey and rolls back the whole transaction.
    Keep one row per distinct path (the lowest ctid) and drop the rest.

    The DELETE is ctid-based and runs through the duckdb postgres extension
    (`postgres_execute`); duckdb-side DML can't see Postgres system columns.
    """
    dups = conn.execute("SELECT count_pending_dups()").fetchone()[0]
    log.info("dedup-deletions: %d duplicate rows in queue (dry_run=%s)", dups, dry_run)
    if dry_run or dups == 0:
        return
    _acquire_advisory_lock(conn)
    delete_sql = (
        f"DELETE FROM {PG_CATALOG_SCHEMA}.ducklake_files_scheduled_for_deletion "
        f"WHERE ctid NOT IN ("
        f"SELECT MIN(ctid) FROM {PG_CATALOG_SCHEMA}.ducklake_files_scheduled_for_deletion GROUP BY path"
        f")"
    )
    conn.execute(f"CALL postgres_execute('{PG_ATTACH_NAME}', {_sql_string_literal(delete_sql)})")
    after = conn.execute("SELECT count_pending_dups()").fetchone()[0]
    log.info("dedup-deletions: queue now has %d duplicate rows", after)


# Bounds on the purge deletes so a blocked or runaway statement can't hold
# the maintenance advisory lock forever. Same pattern as the
# repair-partition-values timeout constants.
_PURGE_ORPHAN_STATS_STATEMENT_TIMEOUT = "300s"
_PURGE_ORPHAN_STATS_LOCK_TIMEOUT = "30s"

# Bounds for one expire-snapshots batch transaction (INSERT + full cascade +
# snapshot DELETE for up to --batch-size snapshots). Generous statement
# timeout: the dead-file subqueries scan ducklake_data_file, which reaches
# tens of millions of rows on large catalogs.
_EXPIRE_SNAPSHOTS_STATEMENT_TIMEOUT = "600s"
_EXPIRE_SNAPSHOTS_LOCK_TIMEOUT = "30s"
# Upper bound on --batch-size: the batch id list is interpolated as a literal
# into every statement of the batch transaction (including a per-row NOT IN
# inside the bridging check) — unbounded batches produce multi-megabyte SQL.
_EXPIRE_SNAPSHOTS_MAX_BATCH_SIZE = 10_000


def _orphan_stats_predicate(alias: str) -> str:
    """WHERE fragment selecting stats rows whose table has no live version.

    NOT EXISTS, never NOT IN: stats-table `table_id` is nullable and the
    stats tables have no PK. NOT IN goes three-valued on NULLs — it skips
    NULL-key rows (leaving permanent residue the monitoring counts as
    orphaned), and if the live set ever contained a NULL table_id it would
    silently delete NOTHING. NOT EXISTS treats NULL-key rows as orphaned,
    which is correct: they are unreadable and pure commit-path weight.

    Kept in lockstep with the `ducklake_stats_rows_orphaned` metric in
    ducklake-metrics-daemon — metric and purge must count the same rows.

    This is NOT `_inline_orphan_predicate`, the file's other definition of
    "orphaned". Retention is irrelevant here and decisive there. Nothing ever
    USES a non-live table's stats row: the commit path scans both stats tables
    in full (that is precisely why orphans tax commits — see
    purge_orphan_stats) but only consults the rows of tables it is writing,
    and time travel does not read global stats at all. An inlined-data table
    by contrast IS read by a time-travel query against a retained snapshot,
    so there "can any retained snapshot still reach it" is the whole test.
    Deliberately two predicates, not one helper: different questions.
    """
    return (
        f"NOT EXISTS ("
        f"SELECT 1 FROM {PG_CATALOG_SCHEMA}.ducklake_table t "
        f"WHERE t.table_id = {alias}.table_id AND t.end_snapshot IS NULL"
        f")"
    )


def purge_orphan_stats(conn: duckdb.DuckDBPyConnection, dry_run: bool) -> None:
    """Delete global-stats rows left behind by dropped tables.

    DROP TABLE only end-snapshots the `ducklake_table` row; the table's rows
    in `ducklake_table_stats` / `ducklake_table_column_stats` linger until
    snapshot expiry deletes the last table version. The commit path reads
    BOTH stats tables in full on every commit attempt, so on catalogs with
    heavy DROP+CREATE churn the orphans directly inflate every writer's
    commit latency (observed: a catalog at 99.3% orphaned column-stats rows
    committed 30-50x slower until purged).

    Safe to run at any time, concurrently with writers:
      - Orphanhood is permanent — table_ids are allocated monotonically and
        never reused, there is no undrop, and post-drop writes are rejected
        at commit. Nothing can un-orphan a row.
      - BOTH deletes run in ONE postgres_execute call = ONE REPEATABLE READ
        transaction. This is load-bearing, not style: the commit path's
        conflict read (GetSnapshotAndStatsAndChanges) does
        `ducklake_table_stats LEFT JOIN ducklake_table_column_stats` with a
        WHERE that only filters table_stats columns, and
        TransformGlobalStatsRow does an UNGUARDED GetValue on column_id — a
        reader-visible state of "table_stats row present, column_stats rows
        gone" turns every contended commit into an InternalException. One
        transaction means readers see either both tables purged or neither.
        Within it, table_stats is deleted first to match the DeleteSnapshots
        cascade order (same cross-table lock order → no lock-order-inversion
        deadlock with concurrent expiry); the intermediate no-parent
        column_stats state is invisible anyway (single txn) and harmless to
        the LEFT JOIN even if it weren't.
      - Live tables' stats rows are never touched, so concurrent stats
        UPDATEs from committing writers don't contend with the deletes.
      - A concurrent ducklake_expire_snapshots cascade (which does NOT take
        our advisory lock) deleting the same rows can surface as a
        serialization error or deadlock; the tool raises and a re-run is
        fully convergent (rows already gone, predicate re-evaluates).

    Column-stats rows are matched on table_id only: a row with NULL
    column_id (observed in the wild) is still dead weight once its table is
    gone. VACUUM cannot run here (postgres_execute wraps every call in a
    transaction block), so after a large purge the commit path keeps
    scanning dead pages until autovacuum catches up — for multi-100k purges
    run `VACUUM (ANALYZE)` on both stats tables manually to realize the
    full win immediately.
    """
    s = PG_CATALOG_SCHEMA
    counts_sql = (
        f"SELECT "
        f"(SELECT COUNT(*) FROM {s}.ducklake_table_stats ts "
        f" WHERE {_orphan_stats_predicate('ts')}) AS table_rows, "
        f"(SELECT COUNT(*) FROM {s}.ducklake_table_column_stats cs "
        f" WHERE {_orphan_stats_predicate('cs')}) AS column_rows"
    )
    table_rows, column_rows = _pg_query_one(conn, counts_sql)
    log.info(
        "purge-orphan-stats: %d orphaned table-stats rows, %d orphaned column-stats rows (dry_run=%s)",
        table_rows,
        column_rows,
        dry_run,
    )
    if dry_run or (table_rows == 0 and column_rows == 0):
        return

    _acquire_advisory_lock(conn)
    # One call = one transaction (see docstring); SET LOCAL bounds a blocked
    # or runaway delete so the advisory lock can't be held forever — same
    # pattern as repair-partition-values.
    _pg_execute(
        conn,
        f"SET LOCAL statement_timeout = '{_PURGE_ORPHAN_STATS_STATEMENT_TIMEOUT}'; "
        f"SET LOCAL lock_timeout = '{_PURGE_ORPHAN_STATS_LOCK_TIMEOUT}'; "
        f"DELETE FROM {s}.ducklake_table_stats ts WHERE {_orphan_stats_predicate('ts')}; "
        f"DELETE FROM {s}.ducklake_table_column_stats cs WHERE {_orphan_stats_predicate('cs')}",
    )

    after_table, after_column = _pg_query_one(conn, counts_sql)
    log.info(
        "purge-orphan-stats: deleted ~%d table-stats and ~%d column-stats rows "
        "(%d/%d orphans remain from churn during the run)",
        max(0, table_rows - after_table),
        max(0, column_rows - after_column),
        after_table,
        after_column,
    )
    if table_rows + column_rows >= 100_000:
        log.info(
            "purge-orphan-stats: large purge — run VACUUM (ANALYZE) on "
            "%s.ducklake_table_stats and %s.ducklake_table_column_stats to reclaim "
            "dead pages now instead of waiting for autovacuum",
            s,
            s,
        )


# ---------------------------------------------------------------------------
# repair-partition-values: recurring catalog cleanup
# ---------------------------------------------------------------------------
# Workaround for an upstream DuckLake bug in ducklake_add_data_files(): when a
# partition spec applies multiple transforms to one source column (events:
# year/month/day on `timestamp`; persons: year/month on `_timestamp`), every
# ducklake_file_partition_value row lands at the HIGHEST partition_key_index
# instead of being spread across the spec's columns. Tier-3 compaction then
# fails with "Files have different hive partition path", and partition pruning
# silently misses files.
#
# A dagster duckling backfill fix-up reduces new-write bleeding (PostHog repo,
# posthog/dags/events_backfill_to_duckling.py:_fixup_partition_values_for_added_files),
# but it's per-batch and may not be deployed everywhere. This subcommand is the
# catalog-side backstop: wired as the first step of the 15-minute compaction
# cronjob, it cleans up any rot (historical or freshly-introduced) on every
# tick. The cheap pre-flight EXISTS query short-circuits when there's nothing
# to do, so clean catalogs pay near-zero cost.
#
# REMOVE this subcommand (and the matching just-recipes) once the upstream
# DuckLake source fix is deployed across every customer warehouse AND every
# customer's catalog has had at least one clean pre-flight (no rot detected).

# REMOVE-WHEN: upstream-ducklake-fix-deployed
# Per-kind partition spec. "events" / "persons" are the logical kinds; the
# actual catalog table name can carry a per-team suffix (events_<suffix> /
# persons_<suffix>) per DuckgresServerTeam.table_suffix on the posthog side.
# The spec is identical across suffix variants since the partition layout
# doesn't change. Must mirror the live catalog
# (ducklake_partition_column.transform for the active partition_id). Asserted
# at runtime before any DML — drift fails loud.
_REPAIR_PARTITION_VALUE_SPEC: dict[str, tuple[tuple[int, str], ...]] = {
    "events": ((0, "year"), (1, "month"), (2, "day")),
    "persons": ((0, "year"), (1, "month")),
}

# Catalog-derived table names must be plain identifiers before they are ever
# interpolated into SQL (defense-in-depth: interpolation sites ALSO escape
# via _sql_string_literal, but a quote-bearing name has no business in this
# repair pipeline at all).
_CATALOG_TABLE_NAME_RE = re.compile(r"^[A-Za-z0-9_]+$")

# Bounds on the per-table repair statement so a runaway query can't hold the
# advisory lock forever and block all other maintenance.
_REPAIR_PARTITION_VALUE_STATEMENT_TIMEOUT = "300s"
_REPAIR_PARTITION_VALUE_LOCK_TIMEOUT = "30s"


def _repair_partition_values_path_shape_predicate(
    table_kind: Literal["events", "persons"], *, column: str = "path"
) -> str:
    """SQL regex that matches the kind's expected hive layout — numeric year/
    month[/day] segments followed by a single .parquet file name. Tighter than
    a LIKE chain: it rejects non-numeric segments (e.g. `day=ab`) at the
    targets stage. Without this, `substring(path from '<col>=([0-9]+)')`
    silently returns NULL on a non-matching path, which would produce NULL
    partition_value rows — a third class of catalog rot worse than the bug
    we're repairing. `column` defaults to bare `path`; pass the aliased form
    (e.g. `df.path`) when the surrounding SELECT uses a table alias."""
    if table_kind == "events":
        return f"({column} ~ '/year=[0-9]+/month=[0-9]+/day=[0-9]+/[^/]+\\.parquet$')"
    if table_kind == "persons":
        return f"({column} ~ '/year=[0-9]+/month=[0-9]+/[^/]+\\.parquet$')"
    raise ValueError(f"unknown table_kind: {table_kind!r}")


def _repair_partition_values_discover_tables(conn: duckdb.DuckDBPyConnection) -> list[tuple[str, str]]:
    """Find every live posthog.events* / posthog.persons* table in this catalog.

    Returns a list of (kind, table_name), where kind is "events"/"persons" and
    table_name is the actual catalog name (potentially suffixed). LIKE escapes
    the underscore because PG treats _ as a single-char wildcard — without the
    escape, "events" itself would match the "events_%" pattern.
    """
    discover_sql = (
        f"SELECT t.table_name "
        f"FROM {PG_CATALOG_SCHEMA}.ducklake_table t "
        f"JOIN {PG_CATALOG_SCHEMA}.ducklake_schema sch "
        f"  ON sch.schema_id = t.schema_id AND sch.end_snapshot IS NULL "
        f"WHERE sch.schema_name = 'posthog' "
        f"  AND t.end_snapshot IS NULL "
        f"  AND ("
        f"    t.table_name = 'events' OR t.table_name LIKE 'events\\_%' ESCAPE '\\' "
        f"    OR t.table_name = 'persons' OR t.table_name LIKE 'persons\\_%' ESCAPE '\\'"
        f"  ) "
        f"ORDER BY t.table_name"
    )
    rows = conn.execute(
        f"SELECT * FROM postgres_query('{PG_ATTACH_NAME}', {_sql_string_literal(discover_sql)})"
    ).fetchall()
    discovered: list[tuple[str, str]] = []
    for (table_name,) in rows:
        # Catalog-derived names are attacker/typo-controlled via ordinary
        # DDL and get interpolated into later postgres_query/postgres_execute
        # statements. A name outside the strict identifier shape (e.g.
        # containing a quote) is by definition not a millpond-written
        # events_*/persons_* table, so it is skipped LOUDLY rather than
        # repaired — never interpolated.
        if not _CATALOG_TABLE_NAME_RE.fullmatch(table_name):
            log.warning(
                "repair-partition-values: skipping table with non-identifier name %r "
                "(not millpond-written; refusing to interpolate it into SQL)",
                table_name,
            )
            continue
        if table_name == "events" or table_name.startswith("events_"):
            discovered.append(("events", table_name))
        elif table_name == "persons" or table_name.startswith("persons_"):
            discovered.append(("persons", table_name))
    return discovered


def _repair_partition_values_pre_flight_any_rot(conn: duckdb.DuckDBPyConnection) -> bool:
    """Cheap one-shot EXISTS across all in-scope posthog events/persons tables.

    Returns True iff at least one file's fpv INDEX SET is not exactly
    {0..N-1} for its kind (events {0,1,2}, persons {0,1}), or ANY fpv row in
    scope has a NULL partition_value. The array-set check mirrors
    _count_broken / _execute's post-condition and catches BOTH missing rows
    AND the collapsed-index shape (N rows all stacked on the top index —
    ducklake_add_data_files rot with the RIGHT row count at the WRONG
    indexes). A bare row-count check passed that shape, so the pre-flight
    short-circuited "clean" over real rot and _execute never ran — exactly
    the corruption the partition-value-corruption dashboard metric flags.
    EXISTS short-circuits at the first matching row inside the LIMIT 1
    subquery — keeps this snappy on clean catalogs.

    Important because this subcommand runs as the first step of the
    15-minute compaction cronjob: most invocations will be against clean
    catalogs and should exit before doing N per-table count queries.
    """
    # Restrict to files a real _execute run would actually touch:
    #   - Table must be PARTITIONED (has a live ducklake_partition_info row) —
    #     otherwise events_nrt / other unpartitioned events*/persons* variants
    #     produce an empty fpv index set and trip the HAVING branch forever.
    #   - Path must be S3-absolute — lake-relative files (ducklake-{uuid}.parquet
    #     at the lake root) don't fit the hive layout the repair targets.
    #   - Path must match the kind-specific hive layout _execute expects
    #     (events: year/month/day; persons: year/month) — some persons files
    #     were written under a legacy `/year=/month=/day=/…` path that this
    #     tool can't currently parse (persons has no `day` partition column),
    #     so they're out of _execute's scope and shouldn't fire pre-flight.
    # Without these filters this always returns TRUE on any catalog with
    # unpartitioned variants, lake-relative files, or those legacy paths,
    # defeating the cron short-circuit.
    events_path_shape = _repair_partition_values_path_shape_predicate("events", column="df.path")
    persons_path_shape = _repair_partition_values_path_shape_predicate("persons", column="df.path")
    # Same index-set aggregate + expected arrays as _count_broken and
    # _execute's post-condition — all three MUST agree, or the pre-flight
    # short-circuits over rot the repair would fix (or the reverse: fires
    # forever over files the repair won't touch).
    index_set_agg = (
        "COALESCE(array_agg(fpv.partition_key_index ORDER BY fpv.partition_key_index) "
        "FILTER (WHERE fpv.partition_key_index IS NOT NULL), '{}'::bigint[])"
    )
    expected = {
        kind: "ARRAY[" + ",".join(str(idx) for idx, _ in spec) + "]::bigint[]"
        for kind, spec in _REPAIR_PARTITION_VALUE_SPEC.items()
    }
    pre_flight_sql = (
        "SELECT EXISTS ( "
        "  SELECT 1 FROM ( "
        "    SELECT df.data_file_id, df.table_id, t.table_name, "
        f"           {index_set_agg} AS index_set, "
        "           BOOL_OR(fpv.partition_value IS NULL) AS has_null "
        f"    FROM {PG_CATALOG_SCHEMA}.ducklake_data_file df "
        f"    JOIN {PG_CATALOG_SCHEMA}.ducklake_table t USING (table_id) "
        f"    JOIN {PG_CATALOG_SCHEMA}.ducklake_schema sch "
        "      ON sch.schema_id = t.schema_id AND sch.end_snapshot IS NULL "
        f"    JOIN {PG_CATALOG_SCHEMA}.ducklake_partition_info pi "
        "      ON pi.table_id = t.table_id AND pi.end_snapshot IS NULL "
        f"    LEFT JOIN {PG_CATALOG_SCHEMA}.ducklake_file_partition_value fpv "
        "      ON fpv.data_file_id = df.data_file_id AND fpv.table_id = df.table_id "
        "    WHERE sch.schema_name = 'posthog' "
        "      AND t.end_snapshot IS NULL "
        "      AND df.end_snapshot IS NULL "
        # Match the discovery gate (_CATALOG_TABLE_NAME_RE): a table whose
        # name isn't a plain identifier is skipped by the repair, so it must
        # not make pre-flight report rot the plan will never touch (else the
        # cron alternates has_rot=true / repaired-nothing forever).
        "      AND t.table_name ~ '^[A-Za-z0-9_]+$' "
        "      AND df.path LIKE 's3://%' "
        "      AND df.path NOT LIKE '%/full/%' "
        "      AND ( "
        f"        ((t.table_name = 'events' OR t.table_name LIKE 'events\\_%' ESCAPE '\\') "
        f"          AND {events_path_shape}) "
        f"        OR ((t.table_name = 'persons' OR t.table_name LIKE 'persons\\_%' ESCAPE '\\') "
        f"          AND {persons_path_shape}) "
        "      ) "
        "    GROUP BY df.data_file_id, df.table_id, t.table_name "
        # Index-SET comparison, not row count: the collapsed shape (3 rows all
        # at index 2) has the right count at the wrong indexes, and the
        # non-DISTINCT array_agg also catches duplicated rows per index.
        f"    HAVING (t.table_name LIKE 'events%' AND {index_set_agg} IS DISTINCT FROM {expected['events']}) "
        f"        OR (t.table_name LIKE 'persons%' AND {index_set_agg} IS DISTINCT FROM {expected['persons']}) "
        "        OR BOOL_OR(fpv.partition_value IS NULL) "
        "    LIMIT 1 "
        "  ) s "
        ") AS has_rot"
    )
    row = conn.execute(
        f"SELECT * FROM postgres_query('{PG_ATTACH_NAME}', {_sql_string_literal(pre_flight_sql)})"
    ).fetchone()
    if row is None:
        raise RuntimeError("repair-partition-values pre-flight: EXISTS query returned no row")
    return bool(row[0])


def _repair_partition_values_log_outliers(conn: duckdb.DuckDBPyConnection, tables: list[tuple[str, str]]) -> None:
    # Lake-relative files (`ducklake-{uuid}.parquet` at the lake root) and the
    # persons /full/ singleton don't fit the hive layout this subcommand
    # repairs. They're known and intentional; just log counts so the operator
    # sees they exist (they're skipped by the repair filters).
    if not tables:
        return
    table_names_sql = ", ".join(_sql_string_literal(tn) for _, tn in tables)
    counts_sql = (
        f"SELECT t.table_name, "
        f"  COUNT(*) FILTER (WHERE df.path NOT LIKE 's3://%') AS lake_relative, "
        f"  COUNT(*) FILTER (WHERE df.path LIKE '%/full/%')   AS full_singleton "
        f"FROM {PG_CATALOG_SCHEMA}.ducklake_data_file df "
        f"JOIN {PG_CATALOG_SCHEMA}.ducklake_table t USING (table_id) "
        f"JOIN {PG_CATALOG_SCHEMA}.ducklake_schema sch "
        f"  ON sch.schema_id = t.schema_id AND sch.end_snapshot IS NULL "
        f"WHERE df.end_snapshot IS NULL AND t.end_snapshot IS NULL "
        f"  AND sch.schema_name = 'posthog' "
        f"  AND t.table_name IN ({table_names_sql}) "
        f"GROUP BY t.table_name "
        f"HAVING COUNT(*) FILTER (WHERE df.path NOT LIKE 's3://%') > 0 "
        f"    OR COUNT(*) FILTER (WHERE df.path LIKE '%/full/%') > 0"
    )
    rows = conn.execute(
        f"SELECT * FROM postgres_query('{PG_ATTACH_NAME}', {_sql_string_literal(counts_sql)})"
    ).fetchall()
    for table_name, lake_relative, full_singleton in rows:
        log.warning(
            "repair-partition-values: %s has %d lake-relative + %d /full/ file(s) "
            "(skipped — not in scope of this repair)",
            table_name,
            lake_relative,
            full_singleton,
        )


def _repair_partition_values_resolve(
    conn: duckdb.DuckDBPyConnection, table_kind: Literal["events", "persons"], table_name: str
) -> tuple[int, int] | None:
    """Look up (table_id, partition_id) for posthog.<table_name> and verify the
    live partition_column spec matches _REPAIR_PARTITION_VALUE_SPEC[kind].

    Returns None if the table was discovered earlier but has since gone away
    (race against ALTER/DROP, or end_snapshot was set between discover and
    resolve). Raises if the live spec doesn't match what we'd write.
    """
    lookup_sql = (
        f"SELECT t.table_id, pi.partition_id "
        f"FROM {PG_CATALOG_SCHEMA}.ducklake_table t "
        f"JOIN {PG_CATALOG_SCHEMA}.ducklake_schema sch "
        f"  ON sch.schema_id = t.schema_id AND sch.end_snapshot IS NULL "
        f"JOIN {PG_CATALOG_SCHEMA}.ducklake_partition_info pi "
        f"  ON pi.table_id = t.table_id AND pi.end_snapshot IS NULL "
        f"WHERE sch.schema_name = 'posthog' "
        f"  AND t.table_name = {_sql_string_literal(table_name)} "
        f"  AND t.end_snapshot IS NULL"
    )
    rows = conn.execute(
        f"SELECT * FROM postgres_query('{PG_ATTACH_NAME}', {_sql_string_literal(lookup_sql)})"
    ).fetchall()
    if len(rows) == 0:
        log.warning(
            "repair-partition-values: posthog.%s was discovered but no live partition_info found — "
            "table may have been dropped or unpartitioned between discovery and resolve. Skipping.",
            table_name,
        )
        return None
    if len(rows) != 1:
        raise RuntimeError(
            f"repair-partition-values: expected exactly one live partition_info for "
            f"posthog.{table_name}, got {len(rows)}"
        )
    table_id, partition_id = rows[0]

    # Assert live spec matches our hardcoded expectation for this kind.
    spec_sql = (
        f"SELECT partition_key_index, transform "
        f"FROM {PG_CATALOG_SCHEMA}.ducklake_partition_column "
        f"WHERE partition_id = {int(partition_id)} AND table_id = {int(table_id)} "
        f"ORDER BY partition_key_index"
    )
    spec_rows = conn.execute(
        f"SELECT * FROM postgres_query('{PG_ATTACH_NAME}', {_sql_string_literal(spec_sql)})"
    ).fetchall()
    actual = tuple((int(idx), str(transform)) for idx, transform in spec_rows)
    expected = _REPAIR_PARTITION_VALUE_SPEC[table_kind]
    if actual != expected:
        raise RuntimeError(
            f"repair-partition-values: live catalog spec for posthog.{table_name} "
            f"(kind={table_kind}, partition_id={partition_id}) is {actual}; expected {expected}. "
            f"Update _REPAIR_PARTITION_VALUE_SPEC and redeploy before re-running. "
            f"Inspect with: SELECT partition_key_index, transform FROM public.ducklake_partition_column "
            f"WHERE partition_id = {int(partition_id)} AND table_id = {int(table_id)} ORDER BY partition_key_index;"
        )
    return int(table_id), int(partition_id)


def _repair_partition_values_count_broken(
    conn: duckdb.DuckDBPyConnection,
    table_kind: Literal["events", "persons"],
    table_id: int,
    partition_id: int,
    spec: tuple[tuple[int, str], ...],
) -> tuple[int, int]:
    """Return (wrong_indexes, null_values) for files this table needs repaired.

    A file is "wrong_indexes" if its actual fpv partition_key_index set is NOT
    exactly {0,1,...,len(spec)-1}, OR its partition_id is NULL on a legacy
    team_id=... path. A file is "null_values" if ANY of its fpv rows has a
    NULL partition_value — separately reported because that's a third class of
    rot (e.g. from a hypothetical write that registered a path the substring
    regex couldn't parse). Lake-relative + /full/ files are deliberately
    excluded (warned about separately). Scoped by table_id (so per-team
    suffixed tables don't bleed into each other); the legacy-path filter uses
    kind because the S3 layout is keyed on the LOGICAL kind, not the suffixed
    table_name."""
    expected_index_set = "ARRAY[" + ",".join(str(idx) for idx, _ in spec) + "]"
    path_shape_predicate = _repair_partition_values_path_shape_predicate(table_kind, column="df.path")
    count_sql = (
        f"WITH targets AS ( "
        f"  SELECT df.data_file_id "
        f"  FROM {PG_CATALOG_SCHEMA}.ducklake_data_file df "
        f"  WHERE df.table_id = {table_id} "
        f"    AND df.end_snapshot IS NULL "
        f"    AND df.path NOT LIKE '%/full/%' "
        f"    AND {path_shape_predicate} "
        f"    AND ( "
        f"      df.partition_id = {partition_id} "
        f"      OR (df.partition_id IS NULL "
        f"          AND df.path LIKE '%/backfill/{table_kind}/team_id=%') "
        f"    ) "
        f"), "
        f"state AS ( "
        f"  SELECT t.data_file_id, "
        f"         COALESCE( "
        f"           array_agg(fpv.partition_key_index ORDER BY fpv.partition_key_index) "
        f"           FILTER (WHERE fpv.partition_key_index IS NOT NULL), "
        f"           '{{}}'::bigint[] "
        f"         ) AS indexes, "
        f"         BOOL_OR(fpv.partition_value IS NULL) AS has_null "
        f"  FROM targets t "
        f"  LEFT JOIN {PG_CATALOG_SCHEMA}.ducklake_file_partition_value fpv "
        f"    ON fpv.data_file_id = t.data_file_id AND fpv.table_id = {table_id} "
        f"  GROUP BY t.data_file_id "
        f") "
        f"SELECT "
        f"  COUNT(*) FILTER (WHERE indexes IS DISTINCT FROM {expected_index_set}::bigint[]) AS wrong_indexes, "
        f"  COUNT(*) FILTER (WHERE has_null) AS null_values "
        f"FROM state"
    )
    row = conn.execute(f"SELECT * FROM postgres_query('{PG_ATTACH_NAME}', {_sql_string_literal(count_sql)})").fetchone()
    if row is None:
        raise RuntimeError(
            "repair-partition-values: count query returned no row (Postgres protocol invariant violated)"
        )
    return int(row[0]), int(row[1])


def _repair_partition_values_execute(
    conn: duckdb.DuckDBPyConnection,
    table_kind: Literal["events", "persons"],
    table_id: int,
    partition_id: int,
    spec: tuple[tuple[int, str], ...],
) -> None:
    """Race-safe per-table repair, executed as ONE postgres_execute call.

    DuckDB's postgres extension wraps every postgres_execute call in
    ``BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ; ...; COMMIT;``. All
    statements in this call therefore share one snapshot — concurrent dagster
    commits that land DURING the call are invisible to every read in this
    call (including the trailing post-condition), and our own writes are
    visible to that post-condition. No operator-side freeze of dagster is
    required.

    Statements (one call, one snapshot):
      1. SET LOCAL statement_timeout + lock_timeout — bound runaway so the
         advisory lock can't be held forever.
      2. CREATE TEMP TABLE _repair_targets ON COMMIT DROP AS SELECT … —
         materialize Class A (NULL partition_id at legacy team_id= path) +
         Class B (partition_id set, partial fpv rows) + Era 3 (N fpv rows
         all at highest index) into a temp table. ON COMMIT DROP means it
         auto-cleans at the end of this txn, so the next per-table call
         sees no leftover state.
      3. wCTE INSERT — relabel UPDATEs partition_id on the Class A subset,
         deleted DELETEs existing fpv rows for the target set, INSERT
         re-emits canonical fpv rows parsed from each target's path. All
         three driven off _repair_targets, scoped consistently with the
         post-condition. relabel + deleted are unreferenced from INSERT;
         PG §7.8.2 guarantees data-modifying CTEs in WITH run exactly once
         "to completion, independently of whether the primary query reads
         all (or indeed any) of their output." A defensive reference
         (WHERE EXISTS) would silently filter Class A files whose DELETE
         returns 0 rows.
      4. DO block — re-derives fpv state for _repair_targets including
         our own writes; RAISE EXCEPTION if any row still has wrong indexes
         or NULL partition_value. The exception surfaces to Python as a
         duckdb error; the orchestrator catches it and continues to the
         next table.

    Scoped by table_id; the legacy-path predicate uses kind because the
    dagster backfill writes to s3://.../backfill/<kind>/<team_id>/...
    regardless of whether the catalog table carries a suffix. The hive-
    shape predicate rejects non-conforming paths at the targets stage —
    without it, ``substring(...)`` would silently return NULL on a non-
    matching path and we'd insert NULL partition_value rows.

    Silent skip worth knowing: a NULL-partition_id file at a path that does
    NOT match the legacy ``/backfill/<kind>/team_id=`` layout is excluded
    from _repair_targets. This tool is scoped to the dagster-bug rot; other
    NULL-partition_id origins (if any ever appear) are not in scope.

    A dagster commit whose data_file_id was allocated below our visible MAX
    but committed AFTER our snapshot is invisible to this call and goes
    unrepaired. A re-run picks it up — convergent."""
    expected_index_set = "ARRAY[" + ",".join(str(idx) for idx, _ in spec) + "]"
    targets_path_shape = _repair_partition_values_path_shape_predicate(table_kind, column="df.path")
    insert_branches = " UNION ALL ".join(
        f"SELECT t.data_file_id, {table_id}, {idx}, "
        f"(substring(t.path from '{col_name}=([0-9]+)'))::INT::TEXT "
        f"FROM _repair_targets t"
        for idx, col_name in spec
    )
    repair_sql = (
        f"SET LOCAL statement_timeout = '{_REPAIR_PARTITION_VALUE_STATEMENT_TIMEOUT}'; "
        f"SET LOCAL lock_timeout = '{_REPAIR_PARTITION_VALUE_LOCK_TIMEOUT}'; "
        f"CREATE TEMP TABLE _repair_targets ON COMMIT DROP AS "
        f"  SELECT df.data_file_id, df.path "
        f"  FROM {PG_CATALOG_SCHEMA}.ducklake_data_file df "
        f"  WHERE df.table_id = {table_id} "
        f"    AND df.end_snapshot IS NULL "
        f"    AND df.path NOT LIKE '%/full/%' "
        f"    AND {targets_path_shape} "
        f"    AND ( "
        f"      df.partition_id = {partition_id} "
        f"      OR (df.partition_id IS NULL "
        f"          AND df.path LIKE '%/backfill/{table_kind}/team_id=%') "
        f"    ); "
        f"WITH relabel AS ( "
        f"  UPDATE {PG_CATALOG_SCHEMA}.ducklake_data_file "
        f"  SET partition_id = {partition_id} "
        f"  WHERE data_file_id IN (SELECT data_file_id FROM _repair_targets) "
        f"    AND partition_id IS NULL "
        f"), "
        f"deleted AS ( "
        f"  DELETE FROM {PG_CATALOG_SCHEMA}.ducklake_file_partition_value "
        f"  WHERE table_id = {table_id} "
        f"    AND data_file_id IN (SELECT data_file_id FROM _repair_targets) "
        f") "
        f"INSERT INTO {PG_CATALOG_SCHEMA}.ducklake_file_partition_value "
        f"  (data_file_id, table_id, partition_key_index, partition_value) "
        f"{insert_branches}; "
        f"DO $repair$ "
        f"DECLARE wrong INT; nulls INT; "
        f"BEGIN "
        f"  WITH state AS ( "
        f"    SELECT t.data_file_id, "
        f"           COALESCE( "
        f"             array_agg(fpv.partition_key_index ORDER BY fpv.partition_key_index) "
        f"             FILTER (WHERE fpv.partition_key_index IS NOT NULL), "
        f"             '{{}}'::bigint[] "
        f"           ) AS indexes, "
        f"           BOOL_OR(fpv.partition_value IS NULL) AS has_null "
        f"    FROM _repair_targets t "
        f"    LEFT JOIN {PG_CATALOG_SCHEMA}.ducklake_file_partition_value fpv "
        f"      ON fpv.data_file_id = t.data_file_id AND fpv.table_id = {table_id} "
        f"    GROUP BY t.data_file_id "
        f"  ) "
        f"  SELECT COUNT(*) FILTER (WHERE indexes IS DISTINCT FROM {expected_index_set}::bigint[]), "
        f"         COUNT(*) FILTER (WHERE has_null) "
        f"    INTO wrong, nulls FROM state; "
        f"  IF wrong > 0 OR nulls > 0 THEN "
        f"    RAISE EXCEPTION 'repair-partition-values post-condition failed for table_id={table_id}: "
        f"wrong_indexes=% null_values=%', wrong, nulls; "
        f"  END IF; "
        f"END $repair$;"
    )
    conn.execute(f"CALL postgres_execute('{PG_ATTACH_NAME}', {_sql_string_literal(repair_sql)})")


def repair_partition_values(conn: duckdb.DuckDBPyConnection, dry_run: bool) -> None:
    """Recurring catalog repair for the ducklake_add_data_files partition index bug.

    Designed to run as the first step of the 15-minute compaction cronjob, so
    every invocation must be cheap on clean catalogs and safe alongside the
    dagster backfill. See the module-level repair-partition-values block above
    for full context.

    Order of operations:
      1. Acquire millpond's session-scoped maintenance advisory lock (unless
         dry_run) so concurrent millpond maintenance jobs don't race. The lock
         does NOT serialize against dagster — REPEATABLE READ does that.
      2. Discover every live posthog.events* / posthog.persons* table in this
         catalog (covers DuckgresServerTeam.table_suffix variants).
      3. Cheap pre-flight EXISTS: short-circuit and return clean if no file in
         scope has wrong fpv shape or NULL partition_value. This is the hot
         path for cron-driven invocations on already-clean catalogs.
      4. Per-table plan: resolve (table_id, partition_id), verify the live
         catalog spec matches our hardcoded expectation, count broken files.
      5. Per-table repair: one postgres_execute call per table (race-safe via
         REPEATABLE READ snapshot — see _repair_partition_values_execute).

    Per-table failures (post-condition raise, lock timeout, statement timeout,
    network blip) are logged and the loop continues — one bad table doesn't
    block the rest. The orchestrator raises iff every planned table failed
    (the tool achieved nothing); otherwise warns and returns clean.

    Convergent: safe to re-run on already-repaired catalogs (pre-flight
    short-circuits) or on catalogs without events/persons tables (exits after
    discover). A data_file_id that dagster allocates below our snapshot's
    visible MAX but commits AFTER our snapshot is invisible to this run;
    the next 15-minute tick picks it up.
    """
    log.info("repair-partition-values: starting (dry_run=%s)", dry_run)

    if not dry_run:
        _acquire_advisory_lock(conn)

    discovered = _repair_partition_values_discover_tables(conn)
    if not discovered:
        log.info("repair-partition-values: no posthog.events* / posthog.persons* tables in this catalog, exiting")
        return
    log.info(
        "repair-partition-values: discovered %d table(s): %s",
        len(discovered),
        ", ".join(f"{name} ({kind})" for kind, name in discovered),
    )

    if not _repair_partition_values_pre_flight_any_rot(conn):
        log.info("repair-partition-values: pre-flight clean (no rot detected in scope), exiting")
        return

    _repair_partition_values_log_outliers(conn, discovered)

    plan: list[tuple[Literal["events", "persons"], str, int, int, tuple[tuple[int, str], ...], int, int]] = []
    for table_kind, table_name in discovered:
        spec = _REPAIR_PARTITION_VALUE_SPEC[table_kind]
        try:
            resolved = _repair_partition_values_resolve(conn, table_kind, table_name)
            if resolved is None:
                continue
            table_id, partition_id = resolved
            wrong_indexes, null_values = _repair_partition_values_count_broken(
                conn, table_kind, table_id, partition_id, spec
            )
        except Exception as exc:
            log.warning(
                "repair-partition-values: table=%s kind=%s planning failed; skipping (likely out of scope — "
                "different partition spec, dropped table, or transient catalog read). error=%s",
                table_name,
                table_kind,
                exc,
            )
            continue
        log.info(
            "repair-partition-values: table=%s kind=%s table_id=%d partition_id=%d "
            "pre_wrong_indexes=%d pre_null_values=%d",
            table_name,
            table_kind,
            table_id,
            partition_id,
            wrong_indexes,
            null_values,
        )
        if wrong_indexes > 0 or null_values > 0:
            plan.append((table_kind, table_name, table_id, partition_id, spec, wrong_indexes, null_values))

    if not plan:
        log.info("repair-partition-values: nothing to repair after planning, exiting")
        return

    if dry_run:
        log.info("repair-partition-values: dry_run=True, skipping execute")
        return

    failed: list[str] = []
    for table_kind, table_name, table_id, partition_id, spec, pre_wrong, pre_null in plan:
        try:
            _repair_partition_values_execute(conn, table_kind, table_id, partition_id, spec)
            post_wrong, post_null = _repair_partition_values_count_broken(
                conn, table_kind, table_id, partition_id, spec
            )
        except Exception as exc:
            log.error(
                "repair-partition-values: table=%s kind=%s table_id=%d partition_id=%d "
                "execute failed; continuing. error=%s",
                table_name,
                table_kind,
                table_id,
                partition_id,
                exc,
            )
            failed.append(table_name)
            continue
        log.info(
            "repair-partition-values: table=%s kind=%s table_id=%d partition_id=%d "
            "pre_wrong_indexes=%d pre_null_values=%d post_wrong_indexes=%d post_null_values=%d",
            table_name,
            table_kind,
            table_id,
            partition_id,
            pre_wrong,
            pre_null,
            post_wrong,
            post_null,
        )

    if failed and len(failed) == len(plan):
        raise RuntimeError(f"repair-partition-values: all {len(plan)} planned table(s) failed: {', '.join(failed)}")
    if failed:
        log.warning(
            "repair-partition-values: %d/%d table(s) failed: %s (next cron tick will retry)",
            len(failed),
            len(plan),
            ", ".join(failed),
        )


def _heal_orphans_b1_counts(conn: duckdb.DuckDBPyConnection, data_path: str) -> tuple[int, int]:
    """Run heal-orphans's B1 gate counts against an already-populated _orphans.

    Returns ``(total_live_data_files, would_be_live)``. Filters
    ducklake_data_file to live rows (``end_snapshot IS NULL``) and normalizes
    both sides to absolute form so cross-table mismatches in storage form
    don't slip past the gate. Extracted from heal_orphans so production and
    tests share the same query — without this, regressions to the
    ``LIKE 's3://%' OR LIKE '/%'`` branch silently slip past test fixtures
    that only use one or the other.
    """
    return conn.execute(
        f"""
        WITH orphan_abs AS (
            SELECT CASE WHEN path LIKE 's3://%' OR path LIKE '/%' THEN path
                        ELSE rtrim(?, '/') || '/' || path END AS abs_path
            FROM _orphans
        ),
        live_data_abs AS (
            SELECT CASE WHEN path LIKE 's3://%' OR path LIKE '/%' THEN path
                        ELSE rtrim(?, '/') || '/' || path END AS abs_path
            FROM {METADATA_SCHEMA}.ducklake_data_file
            WHERE end_snapshot IS NULL
        )
        SELECT
            (SELECT COUNT(*) FROM {METADATA_SCHEMA}.ducklake_data_file
             WHERE end_snapshot IS NULL) AS total_live,
            (SELECT COUNT(*) FROM live_data_abs
             WHERE abs_path IN (SELECT abs_path FROM orphan_abs)) AS would_be_live
        """,
        [data_path, data_path],
    ).fetchone()


def heal_orphans(conn: duckdb.DuckDBPyConnection, dry_run: bool) -> None:
    """Delete catalog rows whose S3 key no longer exists.

    Five-step gated procedure (addresses lead-QE punch list B1/B2/B3/H1/H4):

      1. Take the advisory lock (skipped on --dry-run since nothing
         mutates and the dry-run output is informational only).
      2. Materialize the orphan set into a TEMP TABLE so subsequent
         safety gates and the final DELETE all see the same snapshot.
         Done under the lock so the snapshot is stable for the whole
         procedure — without this ordering another maintenance
         invocation could change ducklake_files_scheduled_for_deletion
         between scan and DELETE, invalidating the gates.
      3. Safety gate B1: prove `ducklake_data_file` is non-empty AND that
         none of the orphan paths are referenced as live data files. A
         vacuous pass (gate succeeds because the lake is empty) is not
         allowed.
      4. Safety gate B3: prove no positional delete vector
         (`ducklake_delete_file`) points at an orphan `data_file_id`.
         If one does, the file is still live for vector lookups — abort.
      5. One `postgres_execute` DELETE matching on `path` (UUIDv7-unique
         per quirk r3); single statement, atomic at the Postgres layer.
    """
    data_path = _require("DUCKLAKE_DATA_PATH")
    log.info("heal-orphans: scanning for catalog-side orphans (dry_run=%s)", dry_run)

    if not dry_run:
        _acquire_advisory_lock(conn)

    conn.execute(
        "CREATE OR REPLACE TEMP TABLE _orphans AS SELECT data_file_id, path FROM find_catalog_orphans(?)",
        [data_path],
    )
    n_orphans = conn.execute("SELECT COUNT(*) FROM _orphans").fetchone()[0]
    log.info("heal-orphans: %d catalog rows reference S3 paths that no longer exist", n_orphans)
    if n_orphans == 0:
        return

    # B1: positive-proof gate. Both clauses must hold. The query lives in
    # _heal_orphans_b1_counts so production and tests share one source.
    total_live_data_files, would_be_live = _heal_orphans_b1_counts(conn, data_path)
    if total_live_data_files == 0:
        raise RuntimeError(
            "heal-orphans safety gate B1 failed: ducklake_data_file has zero "
            "live rows (end_snapshot IS NULL). Refusing to operate on a "
            "vacuous catalog."
        )
    if would_be_live > 0:
        raise RuntimeError(
            f"heal-orphans safety gate B1 failed: {would_be_live} of the "
            f"{n_orphans} 'orphan' paths still appear as live rows in "
            "ducklake_data_file. Aborting — these are not orphans."
        )

    # B3: any LIVE positional-delete vector pointing at an orphan id is a hard
    # abort. The delete-vector table references the data file by
    # data_file_id, so a match here means the file is still live for vector
    # lookups. Historical (end_snapshot IS NOT NULL) delete vectors are no
    # longer live and must not block heal-orphans, mirroring the B1 gate.
    delete_vector_refs = conn.execute(
        f"SELECT COUNT(*) FROM {METADATA_SCHEMA}.ducklake_delete_file "
        f"WHERE end_snapshot IS NULL "
        f"  AND data_file_id IN (SELECT data_file_id FROM _orphans)"
    ).fetchone()[0]
    if delete_vector_refs > 0:
        raise RuntimeError(
            f"heal-orphans safety gate B3 failed: {delete_vector_refs} positional "
            "delete vector(s) reference 'orphan' data_file_ids. Aborting — those "
            "files are still live for delete-vector lookups."
        )

    log.info("heal-orphans: safety gates B1+B3 passed; %d rows queued for delete", n_orphans)
    if dry_run:
        return

    # Lock already held from step 1; materialize the path list out of the temp
    # table and ship it as a single DELETE through postgres_execute. The duckdb
    # postgres extension autocommits per statement, so this one DELETE is
    # atomic at the upstream Postgres layer (per quirk r4).
    paths = [row[0] for row in conn.execute("SELECT path FROM _orphans").fetchall()]
    path_list = ", ".join(_sql_string_literal(p) for p in paths)
    delete_sql = f"DELETE FROM {PG_CATALOG_SCHEMA}.ducklake_files_scheduled_for_deletion WHERE path IN ({path_list})"
    conn.execute(f"CALL postgres_execute('{PG_ATTACH_NAME}', {_sql_string_literal(delete_sql)})")

    after = conn.execute(
        "SELECT COUNT(*) FROM _orphans o "
        f"JOIN {METADATA_SCHEMA}.ducklake_files_scheduled_for_deletion s ON o.path = s.path"
    ).fetchone()[0]
    if after != 0:
        log.warning("heal-orphans: %d orphan rows remain in the queue after DELETE", after)
    else:
        log.info("heal-orphans: %d orphan rows removed from the queue", n_orphans)


def cleanup_all_safe(conn: duckdb.DuckDBPyConnection, max_iterations: int) -> None:
    """Loop dedup + heal-orphans + cleanup-all until cleanup-all exits clean.

    Each crashed `ducklake_cleanup_old_files` (DuckLake bug c1: a NoSuchKey
    on S3 DELETE rolls back the txn but the S3 deletes already-committed are
    permanent) creates fresh catalog-side orphans. The orchestrator heals
    those between attempts so the next cleanup-all sees a clean queue.

    The advisory lock is acquired once for the whole orchestration so all
    three steps share mutual exclusion.
    """
    _acquire_advisory_lock(conn)
    for attempt in range(1, max_iterations + 1):
        log.info("cleanup-all-safe: attempt %d / %d", attempt, max_iterations)
        dedup_deletions(conn, dry_run=False)
        heal_orphans(conn, dry_run=False)
        try:
            cleanup_all(conn)
            log.info("cleanup-all-safe: cleanup-all succeeded on attempt %d", attempt)
            return
        except duckdb.IOException as e:
            log.warning(
                "cleanup-all-safe: cleanup-all crashed on attempt %d (%s); looping to heal fresh orphans",
                attempt,
                e,
            )
    raise RuntimeError(f"cleanup-all-safe exhausted {max_iterations} iterations without a clean cleanup-all run")


def fsck(conn: duckdb.DuckDBPyConnection, dry_run: bool, max_iterations: int) -> None:
    """End-to-end "lake catalog is healthy" recipe.

    Runs `cleanup-all-safe` (dedup + heal-orphans + cleanup-all in a loop)
    followed by `ducklake_delete_orphaned_files` to mop up S3-side orphans
    from any prior interrupted writes. Tiered compaction is intentionally
    out of scope for this recipe; run `compact-to-tier-N` separately.

    Dry-run delegates to the dry-run forms of each step rather than counting
    queue rows manually, so the B1/B3 safety gates inside heal-orphans
    actually run. A real fsck that would abort because of a failed gate
    aborts the dry-run too — operators see the same outcome.
    """
    if dry_run:
        log.info("fsck dry-run: starting")
        dedup_deletions(conn, dry_run=True)
        heal_orphans(conn, dry_run=True)
        orphans(conn, dry_run=True)
        log.info("fsck dry-run: done")
        return

    cleanup_all_safe(conn, max_iterations)
    orphans(conn, dry_run=False)


def find_orphans(conn: duckdb.DuckDBPyConnection) -> None:
    """List catalog rows whose S3 key no longer exists.

    Pure SELECT via the `find_catalog_orphans(data_path)` macro. Logs the
    summary on stderr and prints `data_file_id<TAB>path` rows on stdout,
    so the output is grep / wc / xargs-friendly.
    """
    data_path = _require("DUCKLAKE_DATA_PATH")
    rows = conn.execute(
        "SELECT data_file_id, path FROM find_catalog_orphans(?)",
        [data_path],
    ).fetchall()
    log.info("find-orphans: %d catalog rows reference S3 paths that no longer exist", len(rows))
    for data_file_id, path in rows:
        print(f"{data_file_id}\t{path}")


def orphans(conn: duckdb.DuckDBPyConnection, dry_run: bool) -> None:
    """Find and delete orphaned S3 files."""
    if not dry_run:
        # Mutating path: mutex against other maintenance invocations (the
        # extension-side maintenance in ingest pods does NOT take this lock;
        # see _acquire_advisory_lock docstring). Same-session re-acquisition
        # by nested callers (maintain -> expire/cleanup, fsck -> cleanup_all_safe)
        # is fine: pg advisory locks are reentrant per session.
        _acquire_advisory_lock(conn)
    log.info("Deleting orphaned files (dry_run=%s)", dry_run)
    result = conn.execute(
        f"CALL ducklake_delete_orphaned_files('{ATTACH_NAME}', dry_run => {str(dry_run).lower()})"
    ).fetchall()
    for row in result:
        log.info("orphans: %s", row)


def checkpoint(conn: duckdb.DuckDBPyConnection) -> None:
    """Run CHECKPOINT (integrated merge + expire + cleanup)."""
    # Always mutating (no dry-run form exists for CHECKPOINT).
    _acquire_advisory_lock(conn)
    log.info("Running CHECKPOINT")
    conn.execute(f"CHECKPOINT {ATTACH_NAME}")
    log.info("CHECKPOINT complete")


def maintain(conn: duckdb.DuckDBPyConnection, days: int, dry_run: bool) -> None:
    """Full maintenance: expire snapshots then cleanup files.

    No direct DML of its own; the advisory lock is taken (reentrantly, same
    session) inside expire() and cleanup().
    """
    expire(conn, days, dry_run)
    cleanup(conn, days, dry_run)


def _bytes_to_human(stored_value: str) -> str | None:
    """Convert a DuckLake-stored byte-count string back to a units-suffixed form.

    DuckLake persists ``target_file_size`` as raw bytes (e.g. ``'67108864'``)
    but ``ducklake_set_option`` rejects that form on input — it needs a
    KiB/MiB/GiB suffix. Pick the largest 1024^i unit that divides the value
    cleanly. Returns None when the input is not a clean integer or has no
    clean power-of-1024 representation; the caller should fall back to a
    safe default in that case.
    """
    try:
        n = int(stored_value)
    except (TypeError, ValueError):
        return None
    if n <= 0:
        return None
    for unit, scale in (("TiB", 2**40), ("GiB", 2**30), ("MiB", 2**20), ("KiB", 2**10)):
        if n >= scale and n % scale == 0:
            return f"{n // scale}{unit}"
    return None


@contextlib.contextmanager
def _scoped_target_file_size(conn_getter: Callable[[], duckdb.DuckDBPyConnection | None], value: str):
    """Set target_file_size for the body, restore the prior catalog value on exit.

    Reads the prior GLOBAL value before the body runs and restores it in the
    finally block. Operators who have intentionally configured a non-default
    global target_file_size keep it; this command's tier-specific override
    only applies during the wrapped body.

    Three subtleties from DuckLake 1.4 internals:

    * ``ducklake_options`` returns one row per GLOBAL/SCHEMA/TABLE scope, so
      filter to ``scope = 'GLOBAL'`` — the unfiltered fetchone in the
      original implementation could return ``('',)`` from a TABLE-scope row.
    * DuckLake persists the value as a raw byte count (e.g. ``'67108864'``),
      but ``ducklake_set_option`` rejects that form on input — it needs a
      KiB/MiB/GiB suffix. Convert via ``_bytes_to_human`` before restoring.
    * If the prior value isn't a clean power of 1024, we can't represent it
      with a units suffix; log a warning and fall back to
      ``DEFAULT_TARGET_FILE_SIZE`` rather than leaving the catalog at the
      tier-specific value we set during the body.
    """
    _sanitize_setting_value(value)
    prior_row = (
        conn_getter()
        .execute(
            f"SELECT value FROM ducklake_options('{ATTACH_NAME}') "
            f"WHERE option_name = 'target_file_size' AND scope = 'GLOBAL'"
        )
        .fetchone()
    )
    # Distinguish three cases so we only warn on a genuine conversion failure
    # (a prior GLOBAL value of 134217728 converts to '128MiB' which equals
    # DEFAULT_TARGET_FILE_SIZE — without this distinction we'd emit a noisy
    # warning on every compaction in a healthy default install).
    if prior_row is None or not prior_row[0]:
        restore = DEFAULT_TARGET_FILE_SIZE
    else:
        converted = _bytes_to_human(prior_row[0])
        if converted is None:
            log.warning(
                "target_file_size GLOBAL value %r could not be converted to a "
                "units-suffixed form; falling back to %s on restore",
                prior_row[0],
                DEFAULT_TARGET_FILE_SIZE,
            )
            restore = DEFAULT_TARGET_FILE_SIZE
        else:
            restore = converted
    _sanitize_setting_value(restore)
    conn_getter().execute(f"CALL ducklake_set_option('{ATTACH_NAME}', 'target_file_size', '{value}')")
    try:
        yield
    finally:
        # conn_getter (not a bound conn): compact() may replace its connection
        # mid-run after an instance-fatal error, and the restore must land on
        # whichever connection is live at exit — or be skipped when none is.
        current = conn_getter()
        if current is None:
            # A skipped restore leaves the tier target set; every tier target
            # and the default are the same value in practice, and skipping
            # beats blocking on a wedged instance.
            log.warning("target_file_size restore skipped: no live connection")
        else:
            current.execute(f"CALL ducklake_set_option('{ATTACH_NAME}', 'target_file_size', '{restore}')")
            log.info("target_file_size restored to %s", restore)


def _compaction_settings(threads: int, memory_limit: str) -> dict[str, str]:
    """DuckDB settings that bound resource use for compaction; pass to connect().

    Defaults are conservative to keep ducklake_merge_adjacent_files within a
    cron pod's memory limit: empirically the merge plan still over-uses memory
    relative to a pure streaming op (see DuckLake bug c8), so 2 threads / 4 GB
    is the safe floor that succeeded where 12 threads / 20 GB OOMKilled.
    Operators can raise via --threads / --memory-limit when the lake fits.
    """
    return {
        "threads": str(threads),
        "memory_limit": memory_limit,
        # Skip the implicit sort to preserve insert order; not needed for a merge
        # that already orders by (begin_snapshot, row_id_start, data_file_id).
        "preserve_insertion_order": "false",
        # Default 30s is too tight for the multi-MB GETs/PUTs that compaction
        # drives; 10 min covers the worst-case S3 hiccup without livelocking.
        "http_timeout": "600000",
    }


# Errors after which the DuckDB instance must be treated as unusable. The
# per-table continue-on-error contract assumed the connection survives a
# failed CALL; production wedges (a hive-path compaction assertion followed by
# total silence — no per-table logs, no heartbeats — until the activeDeadline
# killed the run) showed an InternalException can leave the instance blocking
# every later query without raising. Rebuilding the connection is the only
# safe continuation.
_INSTANCE_FATAL_ERRORS = (duckdb.InternalException, duckdb.FatalException)
# One rebuild per run: duckdb memory_limit is per INSTANCE and a wedged
# instance's buffers may never free (its close can hang), so every additional
# live instance stacks another memory_limit against the pod cgroup. A second
# invalidation in one run is systemic poison, not bad luck — stop compacting
# and let the (exit-0) failure gauges tell the story.
_MAX_CONNECTION_REBUILDS = 1

# Rebuild count of the last compact() run, exported by main() as the
# maintenance_compact_connection_rebuilds gauge. Module state rather than a
# richer compact() return type so the existing int contract (failed tables)
# and its callers stay untouched.
_last_compact_rebuilds = 0


def _connection_alive(conn: duckdb.DuckDBPyConnection, timeout_s: float = 5.0) -> bool:
    """Probe the instance from a side thread so a wedged one can't hang us.

    Most InternalExceptions (e.g. the hive-path compaction assertion) leave
    the instance fully usable; the probe distinguishes those from the
    production wedge where every later query blocks without raising.
    """
    alive: list[bool] = []

    def _probe() -> None:
        with contextlib.suppress(Exception):
            conn.execute("SELECT 1").fetchone()
            alive.append(True)

    prober = threading.Thread(target=_probe, daemon=True)
    prober.start()
    prober.join(timeout=timeout_s)
    return bool(alive)


def _quiet_close(conn: duckdb.DuckDBPyConnection) -> None:
    with contextlib.suppress(Exception):
        conn.close()


def _abandon_connection(conn: duckdb.DuckDBPyConnection) -> None:
    """Close a possibly-wedged connection without risking a hang.

    close() on an instance that just failed an internal assertion can block on
    the same internal state that wedged it; run it from a daemon thread with a
    short grace period and otherwise leak the object — the process is a
    short-lived cron step.
    """
    with contextlib.suppress(Exception):
        # Cancel any in-flight work first: it materially raises the odds the
        # close completes, which is what actually frees the instance's buffers
        # and rolls back its Postgres-side metadata session.
        conn.interrupt()
    closer = threading.Thread(target=_quiet_close, args=(conn,), daemon=True)
    closer.start()
    closer.join(timeout=5.0)
    if closer.is_alive():
        log.warning("abandoned a wedged duckdb connection without close()")


def _fresh_compaction_connection(threads: int, memory_limit: str, target: str) -> duckdb.DuckDBPyConnection:
    conn = connect(settings=_compaction_settings(threads, memory_limit))
    _sanitize_setting_value(target)
    conn.execute(f"CALL ducklake_set_option('{ATTACH_NAME}', 'target_file_size', '{target}')")
    return conn


def _rss_bytes() -> int | None:
    """Current process RSS, or None if unreadable.

    Reads /proc/self/status (the prod container is Linux); falls back to
    getrusage peak RSS elsewhere (macOS dev — note: peak, not current).
    RSS is the number that matters for compaction OOMs: DuckLake's merge
    keeps a large working set OUTSIDE DuckDB's memory accounting (bug c8),
    so the cgroup kills the pod while duckdb's own gauge looks healthy.
    """
    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        pass
    try:
        import resource

        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return peak if sys.platform == "darwin" else peak * 1024
    except Exception:
        return None


def _net_bytes() -> tuple[int, int] | None:
    """Current cumulative (rx_bytes, tx_bytes) for eth0, or None if unreadable.

    Reads /proc/self/net/dev (Linux only). The heartbeat diffs two readings
    across the interval to compute MB/s — distinguishes the S3 read phase
    (high RX, rising RSS) from the catalog-scan phase (low network, flat RSS)
    without manual pod exec sampling.
    """
    try:
        with open("/proc/self/net/dev") as f:
            for line in f:
                if "eth0:" in line:
                    fields = line.split()
                    return int(fields[1]), int(fields[9])
    except (OSError, ValueError, IndexError):
        pass
    return None


def _heartbeat_line(
    conn: duckdb.DuckDBPyConnection,
    label: str,
    elapsed: float,
    prev_net: tuple[int, int] | None,
    interval_s: float,
) -> tuple[str, tuple[int, int] | None]:
    """One heartbeat log line: elapsed, RSS, and network rate."""
    parts = [f"{label}: {elapsed:.0f}s elapsed"]
    rss = _rss_bytes()
    if rss is not None:
        parts.append(f"rss={rss / 1024**3:.1f}GiB")
    cur_net = _net_bytes()
    if cur_net is not None and prev_net is not None and interval_s > 0:
        # max(0, ...) guards against 32-bit counter wrap (~4 GiB rolls over at
        # ~200 MB/s in 20s); a negative delta produces a misleading log line.
        rx_mbs = max(0, cur_net[0] - prev_net[0]) / interval_s / 1024**2
        tx_mbs = max(0, cur_net[1] - prev_net[1]) / interval_s / 1024**2
        parts.append(f"net=↓{rx_mbs:.1f}/↑{tx_mbs:.1f} MiB/s")
    return ", ".join(parts), cur_net


def _start_heartbeat(conn: duckdb.DuckDBPyConnection, label: str, interval_s: float = 60.0) -> threading.Event:
    """Log a heartbeat line every `interval_s` while a long blocking call runs
    on `conn` from the main thread. Returns the Event to .set() when done
    (use try/finally). Daemon thread; safe to leak on crash.
    """
    stop = threading.Event()
    start_t = time.monotonic()

    def _tick() -> None:
        prev_net = _net_bytes()
        while not stop.wait(timeout=interval_s):
            line, prev_net = _heartbeat_line(conn, label, time.monotonic() - start_t, prev_net, interval_s)
            log.info("%s", line)

    threading.Thread(target=_tick, daemon=True).start()
    return stop


def _enumerate_compaction_tables(
    conn: duckdb.DuckDBPyConnection, min_b: int | None, max_b: int
) -> list[tuple[str, str]]:
    """Tables with a MERGEABLE group in the tier's band, biggest backlog first.

    Candidate-driven (from ducklake_data_file), NOT information_schema: a
    catalog can carry thousands of live tables (dlt/Fivetran staging) with
    zero tier candidates — enumerating all of them costs a bind-time
    candidate scan per table per tier against a PG catalog with a history
    of read-tax problems, and alphabetical order let trivially-small
    early-alphabet tables (2-file cosmetic merges) eat the global file
    budget every run while the real backlog starved. Observed in prod:
    3,074 live tables, the budget exhausted on five 2-file billing tables,
    and the 15k-candidate events table never reached. Mergeable-count DESC
    serves the most backlogged table first; ties break by name for
    determinism.

    Mergeability is judged per (table, partition values) group, matching the
    extension's own grouping: merge_adjacent can never combine files from
    different partitions, so a table whose in-band files are all partition
    singletons is a guaranteed zero-group no-op. Enumerating those anyway is
    what kept the compactor grinding an hourly-partitioned import catalog
    forever (one measured catalog: 86% of 126k tier-1 candidates were
    partition singletons), holding catalog contention against the tenant's
    writer with zero merges to show for it. Row-id non-contiguity within a
    group can still no-op an enumerated table — the caller's zero-group
    accounting stays.

    Catalog-derived names are ordinary-DDL-controlled and get interpolated
    into the per-table CALL statements below, so anything outside the
    conservative identifier shape is skipped LOUDLY rather than quoted
    heroically (same defense as repair-partition-values discovery).
    """

    def _enumeration_sql(schema: str) -> str:
        where = [
            "df.end_snapshot IS NULL",
            "t.end_snapshot IS NULL",
            "sch.end_snapshot IS NULL",
            f"df.file_size_bytes < {max_b}",
            # Mirror the compactor's own selection: merge_adjacent skips any file
            # carrying live delete files, so counting them here would let an
            # unmergeable-but-huge table rank first and no-op at the top of every
            # run (rank inflated by files the extension refuses to touch).
            (
                f"NOT EXISTS (SELECT 1 FROM {schema}.ducklake_delete_file dl "
                "WHERE dl.data_file_id = df.data_file_id AND dl.end_snapshot IS NULL)"
            ),
        ]
        if min_b is not None:
            where.append(f"df.file_size_bytes >= {min_b}")
        return (
            "WITH band_files AS ("
            "  SELECT df.table_id, df.data_file_id "
            f" FROM {schema}.ducklake_data_file df "
            f" JOIN {schema}.ducklake_table t USING (table_id) "
            f" JOIN {schema}.ducklake_schema sch ON sch.schema_id = t.schema_id "
            f" WHERE {' AND '.join(where)} "
            "), file_groups AS ("
            "  SELECT bf.table_id, bf.data_file_id, "
            "         COALESCE(string_agg(fpv.partition_value, '/' ORDER BY fpv.partition_key_index), '') AS pk "
            f" FROM band_files bf "
            f" LEFT JOIN {schema}.ducklake_file_partition_value fpv "
            "    ON fpv.data_file_id = bf.data_file_id AND fpv.table_id = bf.table_id "
            "  GROUP BY bf.table_id, bf.data_file_id "
            "), mergeable AS ("
            "  SELECT table_id, COUNT(*) AS n_mergeable "
            "  FROM file_groups "
            "  GROUP BY table_id, pk "
            "  HAVING COUNT(*) >= 2 "
            ") "
            "SELECT sch.schema_name, t.table_name "
            f"FROM mergeable m "
            f"JOIN {schema}.ducklake_table t ON t.table_id = m.table_id AND t.end_snapshot IS NULL "
            f"JOIN {schema}.ducklake_schema sch ON sch.schema_id = t.schema_id AND sch.end_snapshot IS NULL "
            "GROUP BY sch.schema_name, t.table_name "
            "ORDER BY SUM(m.n_mergeable) DESC, sch.schema_name, t.table_name"
        )

    # Server-side first: through the duckdb postgres scanner this query pulls
    # the ENTIRE file_partition_value table client-side per call (projection
    # pushdown only — measured), which is tens-to-hundreds of MB per tier on
    # a megaduck-sized catalog. postgres_query ships the aggregation to the
    # catalog (the bootstrap indexes cover it) and only (schema, table) rows
    # cross the wire.
    try:
        rows = conn.execute(
            f"SELECT * FROM postgres_query('{PG_ATTACH_NAME}', "
            f"{_sql_string_literal(_enumeration_sql(PG_CATALOG_SCHEMA))})"
        ).fetchall()
    except duckdb.BinderException as error:
        # No pg attach: the dev/file-backed lake shape. Expected there; the
        # local form is identical modulo the schema prefix.
        log.info("compact: server-side enumeration unavailable (%s); using local metadata attach", error)
        rows = conn.execute(_enumeration_sql(METADATA_SCHEMA)).fetchall()
    except duckdb.Error as error:
        # The pg attach exists but the server-side query failed — every prod
        # run degrading to the full client-side pull is worth alarming on.
        log.warning("compact: server-side enumeration failed (%s); using local metadata attach", error)
        rows = conn.execute(_enumeration_sql(METADATA_SCHEMA)).fetchall()
    tables: list[tuple[str, str]] = []
    for schema_name, table_name in rows:
        # _CATALOG_TABLE_NAME_RE (strict [A-Za-z0-9_]+, fullmatch): these names
        # are interpolated into single-quoted CALL args, and a millpond-written
        # table is always a plain identifier — anything else is skipped, never
        # quoted heroically.
        if not _CATALOG_TABLE_NAME_RE.fullmatch(schema_name) or not _CATALOG_TABLE_NAME_RE.fullmatch(table_name):
            log.warning(
                "compact: skipping table with non-identifier name %r.%r (not millpond-written)",
                schema_name,
                table_name,
            )
            continue
        tables.append((schema_name, table_name))
    return tables


def _merge_adjacent_call(schema_name: str | None, table_name: str, args: list[str], file_budget: int) -> str:
    """Build the per-table ducklake_merge_adjacent_files CALL."""
    call_args = [*args, f"max_compacted_files => {file_budget}"]
    if schema_name is None:
        return f"CALL ducklake_merge_adjacent_files('{ATTACH_NAME}', '{table_name}', {', '.join(call_args)})"
    return (
        f"CALL ducklake_merge_adjacent_files('{ATTACH_NAME}', '{table_name}', "
        f"schema => '{schema_name}', {', '.join(call_args)})"
    )


# Canonical DuckLake sort keys: (schema, table) -> sort columns. Applied to
# megaduck on 2026-08-19. Nothing schedules this routine yet: run the
# `ensure-sort-keys` recipe by hand, or add it to the maintenance job's
# recipe list to keep the keys in place. The DuckLake extension sorts new
# writes per file and honors the sort in compaction merges, so parquet
# row-group min/max stats become tight for the tenant column — the
# ClickHouse reader's row-group pruning then skips most of a file for
# team_id-filtered queries (measured: 4/4 row groups reduced to 1 on sorted
# files; before this, every file's stats spanned the full team_id range and
# a `team_id = X` query was a full table scan).
SORT_KEYS: dict[tuple[str, str], list[str]] = {
    ("main", "events"): ["team_id", "timestamp"],
    ("main", "events_nrt"): ["team_id", "timestamp"],
    ("main", "heatmap_events"): ["team_id", "timestamp"],
    ("main", "person"): ["team_id"],
    ("main", "person_distinct_id"): ["team_id"],
    ("main", "groups"): ["team_id"],
}


def _current_sort_keys(conn: duckdb.DuckDBPyConnection) -> dict[tuple[str, str], list[str]]:
    """(schema, table) -> ordered sort expressions, from the catalog's sort tables."""
    try:
        rows = conn.execute(
            f"""
            SELECT sch.schema_name, t.table_name, e.expression
            FROM {METADATA_SCHEMA}.ducklake_sort_expression e
            JOIN {METADATA_SCHEMA}.ducklake_sort_info i
              ON i.sort_id = e.sort_id AND i.table_id = e.table_id AND i.end_snapshot IS NULL
            JOIN {METADATA_SCHEMA}.ducklake_table t ON t.table_id = e.table_id
            JOIN {METADATA_SCHEMA}.ducklake_schema sch ON sch.schema_id = t.schema_id
            WHERE t.end_snapshot IS NULL
            ORDER BY sch.schema_name, t.table_name, e.sort_key_index
            """
        ).fetchall()
    except duckdb.CatalogException:
        # Catalog predates sorted tables (no ducklake_sort_* tables yet).
        return {}
    current: dict[tuple[str, str], list[str]] = {}
    for schema_name, table_name, expression in rows:
        current.setdefault((schema_name, table_name), []).append(expression)
    return current


def _live_tables(conn: duckdb.DuckDBPyConnection) -> set[tuple[str, str]]:
    """(schema, table) of every live table in the catalog."""
    rows = conn.execute(
        f"""
        SELECT sch.schema_name, t.table_name
        FROM {METADATA_SCHEMA}.ducklake_table t
        JOIN {METADATA_SCHEMA}.ducklake_schema sch ON sch.schema_id = t.schema_id
        WHERE t.end_snapshot IS NULL AND sch.end_snapshot IS NULL
        """
    ).fetchall()
    return {(schema_name, table_name) for schema_name, table_name in rows}


def ensure_sort_keys(
    conn: duckdb.DuckDBPyConnection,
    sort_keys: dict[tuple[str, str], list[str]] | None = None,
    dry_run: bool = False,
) -> list[tuple[str, str]]:
    """Apply SORT_KEYS to the catalog, idempotently. Returns the tables (re)applied.

    A table whose current sort key already matches is skipped; a table with a
    different sort key is re-set (SET SORTED BY replaces the sort spec).
    A table the catalog does not have is skipped, so the routine is safe to
    run against a catalog that holds only some of the canonical tables.
    Dry-run reports what would change without touching the catalog.
    """
    wanted = SORT_KEYS if sort_keys is None else sort_keys
    current = _current_sort_keys(conn)
    live = _live_tables(conn)
    applied: list[tuple[str, str]] = []
    for (schema_name, table_name), columns in sorted(wanted.items()):
        if (schema_name, table_name) not in live:
            log.info("ensure-sort-keys: %s.%s is not in this catalog, skipping", schema_name, table_name)
            continue
        existing = current.get((schema_name, table_name))
        if existing == columns:
            log.info(
                "ensure-sort-keys: %s.%s already sorted by (%s), skipping",
                schema_name,
                table_name,
                ", ".join(columns),
            )
            continue
        key_sql = ", ".join(f'"{c}"' if not c.isidentifier() else c for c in columns)
        log.info(
            "ensure-sort-keys: %s %s.%s SET SORTED BY (%s)%s",
            "would apply" if dry_run else "applying",
            schema_name,
            table_name,
            ", ".join(columns),
            " (dry run)" if dry_run else "",
        )
        if not dry_run:
            if existing:
                # SET SORTED BY appends a new sort spec; it does not end the old one.
                conn.execute(f'ALTER TABLE {ATTACH_NAME}."{schema_name}"."{table_name}" RESET SORTED BY')
            conn.execute(f'ALTER TABLE {ATTACH_NAME}."{schema_name}"."{table_name}" SET SORTED BY ({key_sql})')
        applied.append((schema_name, table_name))
    return applied


def compact(
    conn: duckdb.DuckDBPyConnection,
    tier: int,
    table: str | None,
    dry_run: bool,
    threads: int,
    memory_limit: str,
    max_compacted_files: int,
    max_outputs_per_call: int | None = None,
) -> int:
    """Compact files in tier N (1, 2, or 3) for the catalog or one table.

    Returns the number of tables whose per-table merge FAILED (0 when
    everything succeeded, and always 0 for the single-table form, which
    propagates its error raw instead). main() exports this as the
    maintenance_compact_tables_failed gauge so a permanently-poisoned
    table is alertable even though partial failure deliberately exits 0.

    max_outputs_per_call decouples per-TRANSACTION size from the per-RUN
    budget. The fork CALL's `max_compacted_files =>` bounds OUTPUT files
    (txn size ~ outputs x target_file_size), while this function's run
    budget accounts INPUT files consumed. Unset (default): one CALL per
    table with the legacy grant — byte-identical behavior to before the
    knob existed. Set: each CALL is capped at this many outputs and a
    table is called REPEATEDLY (until its grant or the run budget is
    consumed, or a call produces nothing) — many small always-committable
    transactions per run instead of one. Built for the megaduck source
    catalog, where a single large merge txn cannot commit inside the
    activeDeadline (documented DeadlineExceeded history) but dozens of
    ~10-output txns per run converge its tier-3 backlog.

    `conn` must already carry _compaction_settings(threads, memory_limit):
    a connection from connect() rejects SET. Here the two values only
    configure the replacement connection after an instance-fatal error.
    """
    spec = TIERS[tier]
    min_b, max_b, target = spec["min"], spec["max"], spec["target"]
    scope = f"table '{table}'" if table else "catalog-wide"
    range_str = f"[{min_b or 0}, {max_b}) bytes"
    log.info(
        "Compact tier %d (%s): merge files %s into ~%s targets, max %d files/run (dry_run=%s)",
        tier,
        scope,
        range_str,
        target,
        max_compacted_files,
        dry_run,
    )

    where = ["end_snapshot IS NULL", f"file_size_bytes < {max_b}"]
    if min_b is not None:
        where.append(f"file_size_bytes >= {min_b}")
    if table:
        if not _SETTING_VALUE_RE.match(table):
            raise ValueError(f"Illegal character in table name: {table!r}")
        where.append(
            f"table_id IN (SELECT table_id FROM {METADATA_SCHEMA}.ducklake_table WHERE table_name = '{table}')"
        )
    candidate_count, candidate_bytes = conn.execute(
        f"SELECT COUNT(*), COALESCE(SUM(file_size_bytes), 0) "
        f"FROM {METADATA_SCHEMA}.ducklake_data_file WHERE {' AND '.join(where)}"
    ).fetchone()
    log.info(
        "compact tier-%d candidates: %d files, %d bytes total",
        tier,
        candidate_count,
        candidate_bytes,
    )
    global _last_compact_rebuilds
    _last_compact_rebuilds = 0

    if dry_run:
        return 0
    if candidate_count == 0:
        log.info("compact tier-%d: nothing to do, skipping merge", tier)
        return 0

    # Bound each run: the prod backlog (600k+ tier-1 candidates) is far too
    # large for one merge transaction — it would blow the cron pod's
    # activeDeadlineSeconds and produce one giant catalog commit. A capped
    # run finishes in bounded time and the cron schedule grinds the backlog
    # down incrementally.
    args = [f"max_file_size => {max_b}"]
    if min_b is not None:
        args.append(f"min_file_size => {min_b}")

    t0 = time.monotonic()
    result: list[tuple] = []
    failed: list[str] = []
    table_total = 1
    noop_tables = 0
    rebuilds = 0

    if table:
        # Single-table invocation. Errors propagate raw, exactly as before.
        # max_outputs_per_call applies here too (review finding: silently
        # ignoring the pod-wide env on a manual `compact --table` run would
        # issue exactly the giant single txn the knob exists to prevent).
        heartbeat = _start_heartbeat(conn, f"compact tier-{tier} merge")
        try:
            with _scoped_target_file_size(lambda: conn, target):
                remaining = max_compacted_files
                while remaining > 0:
                    call_cap = remaining if max_outputs_per_call is None else min(max_outputs_per_call, remaining)
                    sql = _merge_adjacent_call(None, table, args, call_cap)
                    rows = conn.execute(sql).fetchall()
                    if any(len(r) < 4 for r in rows):
                        raise ValueError(f"unexpected merge result shape: {rows[:2]!r}")
                    if not rows:
                        break
                    consumed = sum(r[2] for r in rows)
                    if consumed <= 0:
                        raise ValueError(f"merge returned rows but zero inputs consumed: {rows[:2]!r}")
                    result.extend(rows)
                    remaining -= consumed
                    if max_outputs_per_call is None:
                        break
        finally:
            heartbeat.set()
    else:
        # Catalog-wide compaction, one CALL PER TABLE. The catalog-scope form
        # of ducklake_merge_adjacent_files aborts the ENTIRE run when any one
        # table can't compact — e.g. a merge group mixing hive-path
        # conventions after an add_data_files backfill registered foreign
        # paths into a live table (seen in production on `events`: the
        # compactor groups by logical partition_values, then asserts all
        # files share one hive directory string), or the orphaned
        # inlined-data/schema-version classes. Per-table calls isolate the
        # failure: every healthy table still compacts and the broken one is
        # reported. Mirrors the battle-tested standalone posthog maintenance
        # script, which loops tables for exactly this reason.
        tables = _enumerate_compaction_tables(conn, min_b, max_b)
        table_total = len(tables)
        log.info(
            "compact tier-%d: %d table(s) with a mergeable partition group, biggest mergeable backlog first",
            tier,
            table_total,
        )
        if not tables and candidate_count > 0:
            # Candidates exist but no table qualified: every candidate is a
            # partition singleton (nothing shares its partition values —
            # benign, however many candidates a table holds), or the holders
            # were skipped by the identifier gate (per-table WARNs above say
            # which). INFO, not a failure.
            log.info(
                "compact tier-%d: %d candidate file(s) but none form a >= 2-file partition group — "
                "nothing mergeable this run",
                tier,
                candidate_count,
            )
        conn_dead = [False]
        abort_run = False
        with _scoped_target_file_size(lambda: None if conn_dead[0] else conn, target):
            # max_compacted_files stays a GLOBAL budget across the run — the
            # same bound as the old catalog-scope call — so run duration
            # stays predictable. Leftover tables wait for the next cron tick.
            #
            # Per-table GRANT cap: on multi-table runs no single table may
            # claim more than half the budget in one CALL. Backlog-DESC
            # ordering without the cap re-created starvation in mirror image —
            # a whale whose ingest outpaces the drain rate would consume the
            # entire budget every tick and tables #2..N would never be
            # served. Biggest backlog still gets the biggest cut; it just
            # can't take the whole pie.
            remaining = max_compacted_files
            for table_index, (schema_name, table_name) in enumerate(tables):
                if remaining <= 0:
                    log.info(
                        "compact tier-%d: file budget exhausted; remaining tables wait for the next run",
                        tier,
                    )
                    break
                grant = remaining if table_total == 1 else min(remaining, max(1, max_compacted_files // 2))
                # Inner loop: legacy mode (max_outputs_per_call unset) makes
                # exactly ONE call with the whole grant — unchanged behavior.
                # Capped mode re-calls the same table with small per-txn
                # output caps until the grant/budget is consumed or a call
                # produces nothing (table drained for this tier).
                call_idx = 0
                while grant > 0 and remaining > 0:
                    # min() with the grant: when the remaining grant is
                    # smaller than the cap, degrade to exactly legacy
                    # semantics — never issue a larger per-txn cap than the
                    # legacy single call would have.
                    call_cap = grant if max_outputs_per_call is None else min(max_outputs_per_call, grant)
                    sql = _merge_adjacent_call(schema_name, table_name, args, call_cap)
                    heartbeat = _start_heartbeat(
                        conn,
                        f"compact tier-{tier} {schema_name}.{table_name}"
                        + (f" call {call_idx + 1}" if call_idx else ""),
                    )
                    try:
                        rows = conn.execute(sql).fetchall()
                        # Validate shape BEFORE mutating shared state: if a fork/
                        # version drift changes the CALL's result schema, this
                        # table's accounting fails loudly but the run-wide
                        # aggregation below never sees malformed rows.
                        if any(len(r) < 4 for r in rows):
                            raise ValueError(f"unexpected merge result shape: {rows[:2]!r}")
                        if not rows:
                            if call_idx == 0:
                                # >= 2 in-band files but zero merge groups:
                                # candidates are per-partition singletons,
                                # row-id-non-contiguous, or otherwise
                                # unmergeable. Counted so a catalog full of
                                # these is visible, not a silent perpetual
                                # no-op. (An empty LATER call just means the
                                # table drained — not a no-op table.)
                                noop_tables += 1
                            break
                        consumed = sum(r[2] for r in rows)
                        if consumed <= 0:
                            # Progress guard: termination of this loop rests
                            # on every productive call consuming >= 2 inputs
                            # (a merge group by definition). A fork bump that
                            # reorders result columns or emits zero-input
                            # rows must fail THIS table loudly, not re-issue
                            # identical merge txns until the activeDeadline
                            # kills the pod.
                            raise ValueError(f"merge returned rows but zero inputs consumed: {rows[:2]!r}")
                        result.extend(rows)
                        remaining -= consumed
                        grant -= consumed
                    except duckdb.CatalogException:
                        # Table vanished between enumeration and the CALL
                        # (dropped mid-run) — benign, not a failure.
                        log.warning(
                            "compact tier-%d: %s.%s disappeared before merge (dropped?); skipping",
                            tier,
                            schema_name,
                            table_name,
                        )
                        break
                    except _INSTANCE_FATAL_ERRORS:
                        failed.append(f"{schema_name}.{table_name}")
                        heartbeat.set()
                        if _connection_alive(conn):
                            # The common case: the error was table-local and
                            # the instance is fine — keep the long-standing
                            # continue-on-error contract on the same conn.
                            log.exception(
                                "compact tier-%d: %s.%s failed; connection alive, continuing with remaining tables",
                                tier,
                                schema_name,
                                table_name,
                            )
                            break
                        # The production wedge: every later query would block
                        # without raising, silencing the run until the
                        # activeDeadline. Abandon the instance; progress
                        # committed by earlier calls is durable.
                        rebuilds += 1
                        log.exception(
                            "compact tier-%d: %s.%s left the connection unresponsive; rebuilding (%d/%d)",
                            tier,
                            schema_name,
                            table_name,
                            rebuilds,
                            _MAX_CONNECTION_REBUILDS,
                        )
                        _abandon_connection(conn)
                        if rebuilds > _MAX_CONNECTION_REBUILDS:
                            log.error(
                                "compact tier-%d: connection invalidated %d times in one run; "
                                "abandoning the remaining tables (they count as failed)",
                                tier,
                                rebuilds,
                            )
                            conn_dead[0] = True
                            abort_run = True
                            break
                        try:
                            conn = _fresh_compaction_connection(threads, memory_limit, target)
                        except Exception:
                            # Correlated failure is likely (the catalog just
                            # misbehaved); never let the rebuild's own error
                            # wedge the run or land the restore on a dead conn.
                            log.exception(
                                "compact tier-%d: connection rebuild failed; "
                                "abandoning the remaining tables (they count as failed)",
                                tier,
                            )
                            conn_dead[0] = True
                            abort_run = True
                        break
                    except Exception:
                        # Non-fatal per-table failure: the connection survives
                        # the failed CALL and the loop continues on it. A
                        # mid-loop failure keeps the progress already
                        # committed by earlier calls.
                        failed.append(f"{schema_name}.{table_name}")
                        log.exception(
                            "compact tier-%d: %s.%s failed; continuing with remaining tables",
                            tier,
                            schema_name,
                            table_name,
                        )
                        break
                    finally:
                        heartbeat.set()
                    call_idx += 1
                    if max_outputs_per_call is None:
                        break
                if abort_run:
                    failed.extend(f"{s}.{t}" for s, t in tables[table_index + 1 :])
                    break
    _last_compact_rebuilds = rebuilds
    elapsed = time.monotonic() - t0

    # Aggregate result rows (one per output group: schema, table, input_files, output_files)
    # into one log line per table rather than one line per group.
    totals: dict[tuple[str, str], list[int]] = defaultdict(lambda: [0, 0, 0])
    for schema, tbl, inputs, outputs in result:
        totals[(schema, tbl)][0] += 1  # groups
        totals[(schema, tbl)][1] += inputs  # input files
        totals[(schema, tbl)][2] += outputs  # output files
    for (schema, tbl), (groups, inputs, outputs) in totals.items():
        log.info(
            "compact tier-%d: %s.%s: %d groups, %d files → %d output files",
            tier,
            schema,
            tbl,
            groups,
            inputs,
            outputs,
        )
    total_groups = sum(v[0] for v in totals.values())
    total_inputs = sum(v[1] for v in totals.values())
    total_outputs = sum(v[2] for v in totals.values())
    log.info(
        "compact tier-%d: %d groups total, %d files → %d output files, duration=%.1fs",
        tier,
        total_groups,
        total_inputs,
        total_outputs,
        elapsed,
    )
    if noop_tables:
        log.info(
            "compact tier-%d: %d/%d table(s) had >= 2 in-band files but zero merge groups "
            "(per-partition singletons / non-contiguous row-ids)",
            tier,
            noop_tables,
            table_total,
        )
    if failed:
        # Per-table failures NEVER raise, no matter how many. An
        # all-failed raise sounds like a systemic-failure detector, but
        # candidate-driven enumeration converges on exactly the failed set:
        # healthy tables drain out of the enumeration once compacted while
        # poisoned tables never do, so failed == table_total is this
        # system's steady state under any persistent poison — and raising
        # would wedge the recipe chain (later tiers + cleanup-all) forever,
        # the exact incident this loop exists to prevent. The WARN + the
        # maintenance_compact_tables_failed gauge carry the alert; genuinely
        # systemic failures still fail the run elsewhere (a dead catalog
        # fails the candidate query above; dead object storage fails
        # cleanup-all right after).
        log.warning(
            "compact tier-%d: %d/%d table(s) failed: %s",
            tier,
            len(failed),
            table_total,
            ", ".join(failed),
        )
    return len(failed)


def compact_probe(conn: duckdb.DuckDBPyConnection, table: str, max_compacted_files: int) -> None:
    """Merge up to N adjacent files in one table without changing target_file_size."""
    if not _SETTING_VALUE_RE.match(table):
        raise ValueError(f"Illegal character in table name: {table!r}")
    log.info("compact-probe: table=%s max_compacted_files=%d", table, max_compacted_files)
    heartbeat = _start_heartbeat(conn, f"compact-probe {table}")
    try:
        result = conn.execute(
            f"CALL ducklake_merge_adjacent_files('{ATTACH_NAME}', '{table}', "
            f"max_compacted_files => {max_compacted_files})"
        ).fetchall()
    finally:
        heartbeat.set()
    for row in result:
        log.info("compact-probe: %s", row)


# ---------------------------------------------------------------------------
# drop-partitions / list-droppable-partitions
#
# Server-side partition retention for DuckLake: forge the catalog writes of an
# engine whole-file-drop commit (snapshot row, end_snapshot UPDATE, RELATIVE
# stats decrement, deleted_from_table conflict token) WITHOUT the engine's
# full-coverage scan — the fork's OCC conflicts insert-vs-delete at table
# level and hard-aborts any DELETE whose window overlaps a concurrent insert,
# so the engine path dies deterministically on high-commit-rate tables.
# Design, verification trail and hazard list: DROP_PARTITIONS_PLAN.md (v3)
# and partition-drop-findings.md.
#
# Unlike every other op in this file, these two do NOT use the duckdb-attach
# postgres_execute path: it forces REPEATABLE READ, returns no result sets to
# the driver, and its duckdb teardown core-dumps after success (observed exit
# 134 on the compaction jobs). They run on a direct libpq (psycopg) connection
# — native READ COMMITTED, real RETURNING, no duckdb lifecycle at all.
# ---------------------------------------------------------------------------

# Catalog versions this op is verified against (fork merge-upstream-2026-08-26).
# A fork upgrade re-runs the validation protocol before this set moves.
_DROP_CATALOG_VERSIONS = frozenset({"1.0", "1.1-dev1"})
_DROP_STATEMENT_TIMEOUT_MS = 10_000
_DROP_LOCK_TIMEOUT_MS = 5_000
_DROP_MAX_ATTEMPTS = 50
# Structural floor: never select files whose begin_snapshot is newer than the
# newest snapshot older than (cutoff + 48h). Snapshot ids only move forward,
# so applying it at selection time is safe.
_DROP_FLOOR_HOURS = 48
_DROP_MIN_CUTOFF_AGE_DAYS = 7
# Retryable PG error classes: snapshot PK race (the universal max+1
# allocation), serialization failure, lock_timeout, statement_timeout (the
# last burns attempts against the same cap rather than retrying forever), and
# deadlock (40P01). The engine's FlushDrop locks rows in ascending id order;
# our leaf selection is ORDER BY data_file_id to match — though the UPDATE's
# actual lock order is planner-chosen, so the retry, not the ordering, is the
# real mitigation.
_DROP_RETRYABLE_SQLSTATES = frozenset({"23505", "40001", "55P03", "57014", "40P01"})
_DROP_LOCK_ATTEMPTS = 30
_TIME_TRANSFORMS = ("year", "month", "day", "hour")  # composition order
_SUPPORTED_TRANSFORMS = frozenset({"identity", *_TIME_TRANSFORMS})
_NO_GUARD = 2**63 - 1  # begin_snapshot upper bound when the viaduck guard is off
_SAFE_IDENTIFIER_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")


class _DropAbort(RuntimeError):
    """Non-retryable: an assertion or precondition failed. Aborts the RUN."""


class _LeafSkip(Exception):
    """The leaf is not droppable this run (guard-ineligible or vanished). Not an error."""


class _LeafOversized(_DropAbort):
    """Pathological leaf (> --max-files). In --partition mode this aborts the
    run (the operator explicitly asked for that leaf); the manifest loop
    catches it, skips the leaf loudly, and continues the campaign."""


class _LockContended(Exception):
    """The maintenance advisory lock is held elsewhere mid-run; retryable
    within the leaf attempt budget (crons interleave), then the run aborts."""


@dataclass
class _PartitionKey:
    index: int
    column_id: int
    transform: str
    column_name: str | None


@dataclass
class _PartitionSpec:
    partition_id: int
    keys: list[_PartitionKey]  # ordered by partition_key_index

    @property
    def grain(self) -> str:
        return "hour" if any(k.transform == "hour" for k in self.keys) else "day"

    def address(self, key: _PartitionKey) -> str:
        """The name a leaf tuple uses for this key: identity keys by column
        name, time keys by transform name (their source column is irrelevant
        to the operator)."""
        if key.transform == "identity":
            return str(key.column_name)
        return key.transform


@dataclass
class _LeafFile:
    data_file_id: int
    record_count: int
    file_size_bytes: int
    begin_snapshot: int


@dataclass
class _Leaf:
    partition: str  # canonical "k=v,..." in spec order (display only)
    values: dict[str, str]  # tuple address -> stored fpv value (round-trips exactly)
    part_ts: datetime
    files: list[_LeafFile] = field(default_factory=list)
    oversized: bool = False

    @property
    def rows(self) -> int:
        return sum(f.record_count for f in self.files)

    @property
    def bytes(self) -> int:
        return sum(f.file_size_bytes for f in self.files)

    @property
    def max_begin_snapshot(self) -> int:
        return max(f.begin_snapshot for f in self.files)


def _pg_direct_connect(application_name: str = "millpond-drop-partitions") -> psycopg.Connection:
    """Direct libpq connection to the catalog database (same DUCKLAKE_RDS_*
    env vars as the duckdb ATTACH path). autocommit=True; the drop path opens
    explicit short transactions with conn.transaction().

    statement_timeout covers the autocommit-phase reads (guard/selection/lock)
    — the drop txn overrides it with SET LOCAL. TCP keepalives bound a
    half-open socket to ~90s instead of the kernel-default hours (a zombie
    would otherwise hold the advisory lock and defeat --max-seconds)."""
    conninfo = (
        f"host={_escape_libpq(_require('DUCKLAKE_RDS_HOST'))} "
        f"port={_escape_libpq(os.environ.get('DUCKLAKE_RDS_PORT', '5432'))} "
        f"dbname={_escape_libpq(os.environ.get('DUCKLAKE_RDS_DATABASE', 'ducklake'))} "
        f"user={_escape_libpq(os.environ.get('DUCKLAKE_RDS_USERNAME', 'ducklake'))} "
        f"password={_escape_libpq(_require('DUCKLAKE_RDS_PASSWORD'))} "
        f"application_name={_escape_libpq(application_name)} "
        f"keepalives=1 keepalives_idle=60 keepalives_interval=10 keepalives_count=3 "
        # 10-min session budget covers the driver-phase whole-table reads
        # (enumeration pivot, unageable anti-join); the drop txn overrides it
        # with SET LOCAL 10s.
        f"options='-c statement_timeout=600000'"
    )
    return psycopg.connect(conninfo, autocommit=True, connect_timeout=10)


def _resolve_table_id(pg: psycopg.Connection, schema_table: str) -> tuple[int, str, str]:
    """Resolve schema.table -> table_id. Bare table_ids are refused (a
    fat-fingered id is the worst possible outcome); the name resolution is
    cross-checked for exactly one live row."""
    parts = schema_table.split(".")
    if len(parts) != 2 or not all(parts):
        raise _DropAbort(f"--table must be schema.table (e.g. main.events_nrt), got {schema_table!r}")
    schema_name, table_name = parts
    rows = pg.execute(
        f"SELECT t.table_id FROM {PG_CATALOG_SCHEMA}.ducklake_table t "
        f"JOIN {PG_CATALOG_SCHEMA}.ducklake_schema s ON s.schema_id = t.schema_id AND s.end_snapshot IS NULL "
        f"WHERE s.schema_name = %s AND t.table_name = %s AND t.end_snapshot IS NULL",
        (schema_name, table_name),
    ).fetchall()
    if len(rows) != 1:
        raise _DropAbort(f"table {schema_table!r}: expected exactly 1 live catalog row, found {len(rows)}")
    return rows[0][0], schema_name, table_name


def _resolve_live_spec(pg: psycopg.Connection, table_id: int) -> _PartitionSpec:
    """The table's LIVE partition spec: key indexes are per-spec-epoch via
    data_file.partition_id, so every selection pins the live partition_id and
    old-spec files are handled explicitly (never silently mis-bucketed)."""
    s = PG_CATALOG_SCHEMA
    rows = pg.execute(
        f"SELECT partition_id FROM {s}.ducklake_partition_info WHERE table_id = %s AND end_snapshot IS NULL",
        (table_id,),
    ).fetchall()
    if not rows:
        raise _DropAbort(f"table_id={table_id} has no live partition spec (not a partitioned table?)")
    if len(rows) > 1:
        raise _DropAbort(f"table_id={table_id}: {len(rows)} live partition specs — catalog corruption")
    partition_id = rows[0][0]
    cols = pg.execute(
        f"SELECT pc.partition_key_index, pc.column_id, pc.transform, c.column_name "
        f"FROM {s}.ducklake_partition_column pc "
        f"LEFT JOIN {s}.ducklake_column c "
        f"  ON c.table_id = pc.table_id AND c.column_id = pc.column_id AND c.end_snapshot IS NULL "
        f"WHERE pc.table_id = %s AND pc.partition_id = %s "
        f"ORDER BY pc.partition_key_index",
        (table_id, partition_id),
    ).fetchall()
    keys = [_PartitionKey(index=r[0], column_id=r[1], transform=r[2], column_name=r[3]) for r in cols]
    if {k.index for k in keys} != set(range(len(keys))):
        raise _DropAbort(f"table_id={table_id}: non-contiguous partition key indexes {[k.index for k in keys]}")
    for k in keys:
        if k.transform not in _SUPPORTED_TRANSFORMS:
            raise _DropAbort(
                f"table_id={table_id}: unsupported partition transform {k.transform!r} at key {k.index} "
                "(only identity/year/month/day/hour are composable by this tool)"
            )
        if k.transform == "identity" and not k.column_name:
            raise _DropAbort(f"table_id={table_id}: identity key {k.index} has no live column name")
    transforms = {k.transform for k in keys}
    for required in ("year", "month", "day"):
        if required not in transforms:
            raise _DropAbort(
                f"table_id={table_id}: spec has no {required!r} time transform — "
                "drop-partitions requires a time-partitioned table"
            )
    # Tuple addressing ambiguity: an identity column literally named 'year'
    # etc. would collide with a time-transform address.
    seen: set[str] = set()
    for k in keys:
        name = k.column_name if k.transform == "identity" else k.transform
        if name in seen:
            raise _DropAbort(f"table_id={table_id}: ambiguous partition tuple address {name!r}")
        seen.add(name)
    return _PartitionSpec(partition_id=partition_id, keys=keys)


def _tuple_from_values(spec: _PartitionSpec, name_to_value: dict) -> dict[int, str]:
    """Validate an address->value mapping against the spec -> {key_index: value}.
    Must cover exactly the spec's keys; time-key values must be integers.
    JSON manifests may carry real ints for time keys — those coerce via str;
    anything else (floats, lists, …) is rejected."""
    by_name = {spec.address(k): k for k in spec.keys}
    out: dict[int, str] = {}
    for name, value in name_to_value.items():
        if name not in by_name:
            raise _DropAbort(f"partition tuple key {name!r} not in spec {sorted(by_name)}")
        k = by_name[name]
        if isinstance(value, int) and not isinstance(value, bool):
            value = str(value)
        if not isinstance(value, str):
            raise _DropAbort(f"partition tuple key {name!r}: expected string/int value, got {type(value).__name__}")
        if k.transform in _TIME_TRANSFORMS:
            if not re.fullmatch(r"-?[0-9]{1,9}", value):
                raise _DropAbort(f"time key {name!r} must be an integer, got {value!r}")
        elif not value or re.search(r"[,\s=]", value):
            raise _DropAbort(f"identity key {name!r}: illegal value {value!r}")
        out[k.index] = value
    missing = [name for name, k in by_name.items() if k.index not in out]
    if missing:
        raise _DropAbort(f"partition tuple missing keys {missing} (spec requires {sorted(by_name)})")
    return out


def _parse_partition_tuple(spec: _PartitionSpec, text: str) -> dict[int, str]:
    """Parse 'team_id=2,year=2026,month=8,day=1,hour=13' -> {key_index: value}."""
    name_to_value: dict[str, str] = {}
    for part in text.split(","):
        name, sep, value = part.partition("=")
        name = name.strip()
        if not sep or not name:
            raise _DropAbort(f"malformed partition tuple component {part!r} in {text!r}")
        if name in name_to_value:
            raise _DropAbort(f"partition tuple repeats key {name!r}")
        name_to_value[name] = value
    return _tuple_from_values(spec, name_to_value)


def _canonical_leaf_str(spec: _PartitionSpec, values: dict[int, str]) -> str:
    return ",".join(f"{spec.address(k)}={values[k.index]}" for k in spec.keys)


def _compose_part_ts(spec: _PartitionSpec, values: dict[int, str | None]) -> datetime | None:
    """Compose the partition instant from the spec's time-transform keys.

    Python-side composition, deliberately NOT make_timestamptz in SQL: a CASE
    guard cannot safely exclude invalid day-of-month combinations (SQL reorders
    AND terms), so SQL composition can raise mid-enumeration; datetime() is
    total under try/except and carries the same explicit-UTC, never-string-
    comparison semantics the plan mandates."""
    raw: dict[str, int] = {}
    for t in _TIME_TRANSFORMS:
        key = next((k for k in spec.keys if k.transform == t), None)
        if key is None:
            continue
        v = values.get(key.index)
        if v is None:
            return None
        try:
            raw[t] = int(v)
        except (TypeError, ValueError):
            return None
    try:
        return datetime(raw["year"], raw["month"], raw["day"], raw.get("hour", 0), tzinfo=UTC)
    except ValueError:
        return None


def _check_cutoff(cutoff: datetime, grain: str, force_young: bool) -> None:
    """Grain alignment + the young-cutoff refusal (shared by CLI and manifest
    cutoffs)."""
    aligned = cutoff.replace(minute=0, second=0, microsecond=0)
    if grain == "day":
        aligned = aligned.replace(hour=0)
    if aligned != cutoff:
        raise _DropAbort(f"cutoff {cutoff.isoformat()} is not aligned to the spec's {grain} grain")
    age = datetime.now(UTC) - cutoff
    if age < timedelta(days=_DROP_MIN_CUTOFF_AGE_DAYS) and not force_young:
        raise _DropAbort(
            f"cutoff {cutoff.isoformat()} is only {age.days}d old (< {_DROP_MIN_CUTOFF_AGE_DAYS}d); "
            "pass --force-young-cutoff to override"
        )


def _resolve_cutoff(args: argparse.Namespace, grain: str) -> datetime:
    """Exactly one of --cutoff / --retention-days; grain-aligned; refuses
    cutoffs younger than 7 days without --force-young-cutoff."""
    if args.cutoff and args.retention_days is not None:
        raise _DropAbort("pass exactly one of --cutoff / --retention-days, not both")
    if args.cutoff:
        try:
            cutoff = datetime.fromisoformat(args.cutoff)
        except ValueError as e:
            raise _DropAbort(f"--cutoff {args.cutoff!r} is not ISO 8601: {e}") from e
        if cutoff.tzinfo is None:
            cutoff = cutoff.replace(tzinfo=UTC)
        cutoff = cutoff.astimezone(UTC)
    elif args.retention_days is not None:
        # Computed cutoffs are truncated to the grain (explicit --cutoff
        # values are NOT: misalignment there is an operator error to refuse).
        cutoff = datetime.now(UTC) - timedelta(days=args.retention_days)
        cutoff = cutoff.replace(minute=0, second=0, microsecond=0)
        if grain == "day":
            cutoff = cutoff.replace(hour=0)
    else:
        raise _DropAbort("one of --cutoff / --retention-days is required")
    _check_cutoff(cutoff, grain, args.force_young_cutoff)
    return cutoff


def _floor_snapshot(pg: psycopg.Connection, cutoff: datetime) -> int:
    """Structural floor: files with begin_snapshot NEWER than this are never
    selected (young writes in old partitions survive).

    Primary: newest snapshot older than (cutoff + 48h). But the megaduck
    expire cron runs with 3-day retention, so no snapshot row that old
    survives — the max() is NULL. Fallback: min(surviving snapshot_id) - 1,
    i.e. the expiry horizon becomes the effective floor (~3d of write-time
    protection instead of 12d; the cursor guard is the primary protection,
    this is defense-in-depth). A NULL min means an empty catalog: fail
    closed."""
    s = PG_CATALOG_SCHEMA
    row = pg.execute(
        f"SELECT max(snapshot_id) FROM {s}.ducklake_snapshot WHERE snapshot_time < %s",
        (cutoff + timedelta(hours=_DROP_FLOOR_HOURS),),
    ).fetchone()
    if row is not None and row[0] is not None:
        return row[0]
    row = pg.execute(f"SELECT min(snapshot_id) FROM {s}.ducklake_snapshot").fetchone()
    if row is None or row[0] is None:
        raise _DropAbort("floor: ducklake_snapshot is empty — refusing to derive a floor on an empty catalog")
    floor = row[0] - 1
    log.warning(
        "floor: no snapshot older than cutoff+%dh survives expiry; using min(surviving)-1=%d "
        "(expiry horizon is the effective floor, not retention-%dh)",
        _DROP_FLOOR_HOURS,
        floor,
        _DROP_FLOOR_HOURS,
    )
    return floor


@dataclass
class _Guard:
    snapshot_id: int  # min cursor; files with begin_snapshot >= this are ineligible
    cursor_rows: int
    oldest_cursor_time: datetime | None
    overridden: bool


def _cursor_guard(
    pg: psycopg.Connection, state_schema: str, state_table: str, floor_time: datetime, allow_override: bool
) -> _Guard:
    """Min over ALL rows of viaduck's durable cursor store (direct SQL — never
    scraped gauges: flush-failure rewinds move cursors backward below a sampled
    value). Run-level abort when any consumer lags past the floor — that, not
    the guard value, is the actual loss condition."""
    for name, value in (("viaduck-state-schema", state_schema), ("viaduck-state-table", state_table)):
        if not _SAFE_IDENTIFIER_RE.match(value):
            raise _DropAbort(f"--{name} {value!r} is not a safe identifier")
    qualified = f"{state_schema}.{state_table}"
    try:
        rows = pg.execute(
            f"SELECT v.destination_id, v.instance_id, v.last_snapshot_id, s.snapshot_time "
            f"FROM {qualified} v LEFT JOIN {PG_CATALOG_SCHEMA}.ducklake_snapshot s "
            f"ON s.snapshot_id = v.last_snapshot_id"
        ).fetchall()
    except psycopg.errors.UndefinedTable:
        rows = None

    if not rows:
        if not allow_override:
            why = f"{qualified} does not exist" if rows is None else f"{qualified} has no cursor rows"
            raise _DropAbort(
                f"viaduck cursor guard: {why} — refusing to drop unguarded. "
                "Fix the --viaduck-state-* arguments or pass --no-viaduck-guard."
            )
        log.warning("--no-viaduck-guard: cursor store unreadable/empty (%s); dropping UNGUARDED", qualified)
        return _Guard(snapshot_id=_NO_GUARD, cursor_rows=0, oldest_cursor_time=None, overridden=True)

    # Lag check: a cursor whose snapshot row is gone (expired) or older than
    # the floor is >= (retention - 48h) behind — dropping could destroy rows it
    # has not consumed. This aborts the RUN regardless of the guard value.
    # A NULL last_snapshot_id (never-committed row) counts as lagging.
    lagging = [(d, i, ls, ts) for d, i, ls, ts in rows if ls is None or ts is None or ts < floor_time]
    guard = min((ls for _, _, ls, _ in rows if ls is not None), default=0)
    oldest = min((ts for _, _, _, ts in rows if ts is not None), default=None)
    if lagging and not allow_override:
        worst = ", ".join(f"{d}/{i}@{ls}" for d, i, ls, _ in lagging[:5])
        raise _DropAbort(
            f"viaduck cursor lag beyond (cutoff + {_DROP_FLOOR_HOURS}h) on {len(lagging)} cursor row(s): "
            f"{worst} — that is the actual loss condition; aborting. "
            "--no-viaduck-guard prints and overrides."
        )
    if allow_override:
        log.warning(
            "--no-viaduck-guard override: min_cursor=%d oldest_cursor_time=%s lagging_rows=%d%s",
            guard,
            oldest,
            len(lagging),
            " (WOULD HAVE ABORTED)" if lagging else "",
        )
    return _Guard(snapshot_id=guard, cursor_rows=len(rows), oldest_cursor_time=oldest, overridden=allow_override)


def _enumeration_sql(spec: _PartitionSpec) -> str:
    """One aggregated fpv pass over the table (bitmap via the fpv table_id
    index), pivoted to one row per data_file_id, joined to LIVE data files.
    Not partition_id-filtered: old-spec live files must be SEEN so they fail
    loud instead of silently never dropping."""
    s = PG_CATALOG_SCHEMA
    pivoted = ", ".join(
        f"max(CASE WHEN fpv.partition_key_index = {k.index} THEN fpv.partition_value END) AS k{k.index}"
        for k in spec.keys
    )
    cols = ", ".join(f"p.k{k.index}" for k in spec.keys)
    return f"""
SELECT p.data_file_id, {cols}, p.fpv_rows, p.fpv_keys,
       df.record_count, df.file_size_bytes, df.begin_snapshot, df.partition_id
FROM (
  SELECT fpv.data_file_id, {pivoted},
         count(*) AS fpv_rows, count(DISTINCT fpv.partition_key_index) AS fpv_keys
  FROM {s}.ducklake_file_partition_value fpv
  WHERE fpv.table_id = %s
  GROUP BY fpv.data_file_id
) p
JOIN {s}.ducklake_data_file df ON df.data_file_id = p.data_file_id
WHERE df.table_id = %s AND df.end_snapshot IS NULL
"""


def _classify_enumeration(
    rows: list[tuple],
    spec: _PartitionSpec,
    cutoff: datetime,
    floor_snap: int,
    max_files: int,
    max_rot: int,
) -> tuple[list[_Leaf], dict]:
    """Pure classification of enumeration rows -> leaf manifest.

    Per file: fpv sanity (exactly the spec's key set, one value each, time
    values composable) else rot-excluded; partition_id != live spec fails the
    RUN when the file is provably in (or unprovably out of) the candidate
    window; structural floor excludes young stragglers per-file. Returns
    (leaves oldest-first, diagnostics)."""
    n_keys = len(spec.keys)
    rot = 0
    rot_samples: list[int] = []
    floored = 0
    old_spec_blocking: list[tuple[int, str]] = []
    buckets: dict[tuple[str, ...], _Leaf] = {}
    for row in rows:
        data_file_id = row[0]
        values = {k.index: row[1 + i] for i, k in enumerate(spec.keys)}
        fpv_rows, fpv_keys = row[1 + len(spec.keys)], row[2 + len(spec.keys)]
        record_count, file_size_bytes, begin_snapshot, partition_id = row[-4:]
        sane = fpv_rows == n_keys and fpv_keys == n_keys and all(v is not None for v in values.values())
        part_ts = _compose_part_ts(spec, values) if sane else None
        if partition_id != spec.partition_id:
            # Old-spec file: never droppable by us (its fpv key semantics
            # differ). Abort the run unless it is PROVABLY outside the
            # candidate window — "can't compose its time" is not proof.
            if part_ts is None or part_ts < cutoff:
                old_spec_blocking.append((data_file_id, str(part_ts)))
            else:
                log.debug("old-spec file %d provably >= cutoff (%s); ignoring", data_file_id, part_ts)
            continue
        if not sane or part_ts is None:
            rot += 1
            if len(rot_samples) < 10:
                rot_samples.append(data_file_id)
            continue
        if part_ts >= cutoff:
            continue  # leaf above the retention cutoff — not a candidate
        if begin_snapshot > floor_snap:
            floored += 1
            continue
        bucket_key = tuple(str(values[k.index]) for k in spec.keys)
        leaf = buckets.get(bucket_key)
        if leaf is None:
            leaf = buckets[bucket_key] = _Leaf(
                partition=_canonical_leaf_str(spec, values),
                values={spec.address(k): str(values[k.index]) for k in spec.keys},
                part_ts=part_ts,
            )
        leaf.files.append(
            _LeafFile(
                data_file_id=data_file_id,
                record_count=record_count or 0,
                file_size_bytes=file_size_bytes or 0,
                begin_snapshot=begin_snapshot,
            )
        )
    if old_spec_blocking:
        raise _DropAbort(
            f"{len(old_spec_blocking)} live file(s) on a NON-LIVE partition spec are in/unverifiable in the "
            f"candidate window (e.g. {old_spec_blocking[:3]}). Refusing to mis-bucket old-spec data — "
            "run repair-partition-values (see runbook) and retry."
        )
    if rot > max_rot:
        raise _DropAbort(
            f"{rot} fpv-rot file(s) (samples {rot_samples}) exceed --max-rot {max_rot}; "
            "run repair-partition-values (see runbook) and retry"
        )
    leaves = sorted(buckets.values(), key=lambda lf: (lf.part_ts, lf.partition))
    for leaf in leaves:
        if len(leaf.files) > max_files:
            leaf.oversized = True
    diagnostics = {"rot_files": rot, "rot_samples": rot_samples, "floored_files": floored}
    return leaves, diagnostics


def _assert_no_unageable_files(pg: psycopg.Connection, table_id: int) -> None:
    """Live files with NO fpv rows at all (unpartitioned-era residue or
    catalog rot): the fpv-pivot enumeration never sees them, so they would
    linger forever without a word — and with partition_id == live spec they
    would not even trip the old-spec check. Fail closed: the operator runs
    repair-partition-values (which backfills partition_id/fpv) first."""
    s = PG_CATALOG_SCHEMA
    n = pg.execute(
        f"SELECT count(*) FROM {s}.ducklake_data_file df "
        f"WHERE df.table_id = %s AND df.end_snapshot IS NULL "
        f"AND NOT EXISTS (SELECT 1 FROM {s}.ducklake_file_partition_value f WHERE f.data_file_id = df.data_file_id)",
        (table_id,),
    ).fetchone()[0]
    if n:
        samples = pg.execute(
            f"SELECT df.data_file_id FROM {s}.ducklake_data_file df "
            f"WHERE df.table_id = %s AND df.end_snapshot IS NULL "
            f"AND NOT EXISTS ("
            f"  SELECT 1 FROM {s}.ducklake_file_partition_value f WHERE f.data_file_id = df.data_file_id"
            f") LIMIT 5",
            (table_id,),
        ).fetchall()
        raise _DropAbort(
            f"{n} live file(s) have NO partition values at all (e.g. ids {[r[0] for r in samples]}): "
            "invisible to retention and undroppable by this tool. Run repair-partition-values (see runbook) and retry."
        )


def _leaf_selection_sql(spec: _PartitionSpec) -> str:
    """Fresh per-leaf selection by fully-resolved tuple: live, live-spec,
    below the structural floor, exactly the spec's fpv key set (no dups, no
    extras), one EXISTS per key. Indexed lookups only."""
    s = PG_CATALOG_SCHEMA
    exists = " AND ".join(
        f"EXISTS (SELECT 1 FROM {s}.ducklake_file_partition_value f{k.index} "
        f"WHERE f{k.index}.data_file_id = df.data_file_id "
        f"AND f{k.index}.partition_key_index = {k.index} AND f{k.index}.partition_value = %s)"
        for k in spec.keys
    )
    return f"""
SELECT df.data_file_id, df.record_count, df.file_size_bytes, df.begin_snapshot
FROM {s}.ducklake_data_file df
WHERE df.table_id = %s AND df.end_snapshot IS NULL AND df.partition_id = %s
  AND df.begin_snapshot <= %s
  AND (SELECT count(*) FROM {s}.ducklake_file_partition_value fx WHERE fx.data_file_id = df.data_file_id) = %s
  AND {exists}
ORDER BY df.data_file_id
"""


def _select_leaf_files(
    pg: psycopg.Connection,
    table_id: int,
    spec: _PartitionSpec,
    tuple_map: dict[int, str],
    floor_snap: int,
    max_files: int,
) -> list[_LeafFile]:
    params = (table_id, spec.partition_id, floor_snap, len(spec.keys)) + tuple(tuple_map[k.index] for k in spec.keys)
    rows = pg.execute(_leaf_selection_sql(spec), params).fetchall()
    files = [
        _LeafFile(data_file_id=r[0], record_count=r[1] or 0, file_size_bytes=r[2] or 0, begin_snapshot=r[3])
        for r in rows
    ]
    if len(files) > max_files:
        raise _LeafOversized(f"pathological leaf: {len(files)} files > --max-files {max_files}; refusing to drop")
    return files


def _old_spec_leaf_check(
    pg: psycopg.Connection, table_id: int, spec: _PartitionSpec, tuple_map: dict[int, str]
) -> None:
    """A bare --partition invocation skips enumeration, so re-run the old-spec
    guard scoped to this tuple: any live file on a DIFFERENT partition_id whose
    fpv rows match the tuple under the live key indexes is a mis-bucketing
    hazard — fail loud."""
    s = PG_CATALOG_SCHEMA
    exists = " AND ".join(
        f"EXISTS (SELECT 1 FROM {s}.ducklake_file_partition_value f{k.index} "
        f"WHERE f{k.index}.data_file_id = df.data_file_id "
        f"AND f{k.index}.partition_key_index = {k.index} AND f{k.index}.partition_value = %s)"
        for k in spec.keys
    )
    row = pg.execute(
        f"SELECT count(*) FROM {s}.ducklake_data_file df "
        f"WHERE df.table_id = %s AND df.end_snapshot IS NULL AND df.partition_id IS DISTINCT FROM %s AND {exists}",
        (table_id, spec.partition_id) + tuple(tuple_map[k.index] for k in spec.keys),
    ).fetchone()
    if row[0]:
        raise _DropAbort(
            f"{row[0]} live file(s) match the tuple but sit on a NON-LIVE partition spec "
            f"(partition_id != {spec.partition_id}) — run repair-partition-values, never mis-bucket"
        )


def _assert_catalog_version(cur: psycopg.Cursor) -> None:
    rows = cur.execute(f"SELECT value FROM {PG_CATALOG_SCHEMA}.ducklake_metadata WHERE key = 'version'").fetchall()
    if len(rows) != 1 or rows[0][0] not in _DROP_CATALOG_VERSIONS:
        raise _DropAbort(
            f"catalog version pin: expected exactly one ducklake_metadata version row in "
            f"{sorted(_DROP_CATALOG_VERSIONS)}, got {[r[0] for r in rows]} — re-validate the fork before moving the pin"
        )


def _guard_predicate(guard_sql: str | None) -> str:
    """The cursor guard as a SELF-FRESHENING subquery evaluated in the same
    READ COMMITTED statement snapshot as the rows it gates — a flush-failure
    rewind (cursor moves BACKWARD) between driver pre-check and this statement
    is caught here, not by a frozen scalar (M2/H1). None = --no-viaduck-guard."""
    if guard_sql is None:
        return "TRUE"
    return f"begin_snapshot < (SELECT min(last_snapshot_id) FROM {guard_sql})"


def _drop_leaf_txn(
    pg: psycopg.Connection,
    table_id: int,
    leaf_files: list[_LeafFile],
    guard_sql: str | None,
    message: str,
    check_isolation: bool,
) -> dict:
    """One leaf drop = one short transaction = one forged engine commit.

    Order: version pin -> baseline read -> delete-vector assertion -> snapshot
    INSERT (the PK race; next_file_id = baseline + 1 busts the per-process
    stats ObjectCache — F1) -> file UPDATE (per-row liveness + the cursor
    guard as an in-statement subquery) -> skipped-id classification (M1
    tolerance) -> RELATIVE stats decrement from RETURNING sums -> conflict
    token."""
    ids = [f.data_file_id for f in leaf_files]
    s = PG_CATALOG_SCHEMA
    guard_pred = _guard_predicate(guard_sql)
    with conn_transaction(pg) as cur:
        cur.execute(f"SET LOCAL statement_timeout = '{_DROP_STATEMENT_TIMEOUT_MS}'")
        cur.execute(f"SET LOCAL lock_timeout = '{_DROP_LOCK_TIMEOUT_MS}'")
        if check_isolation:
            iso = cur.execute("SHOW transaction_isolation").fetchone()[0]
            if iso != "read committed":
                raise _DropAbort(f"expected READ COMMITTED, got {iso!r}")
        _assert_catalog_version(cur)
        n_dv = cur.execute(
            f"SELECT count(*) FROM {s}.ducklake_delete_file "
            f"WHERE table_id = %s AND end_snapshot IS NULL AND data_file_id = ANY(%s)",
            (table_id, ids),
        ).fetchone()[0]
        if n_dv:
            raise _DropAbort(f"{n_dv} LIVE delete vector(s) reference leaf files — refusing to orphan them")
        base = cur.execute(
            f"SELECT snapshot_id, schema_version, next_catalog_id, next_file_id "
            f"FROM {s}.ducklake_snapshot ORDER BY snapshot_id DESC LIMIT 1"
        ).fetchone()
        if base is None:
            raise _DropAbort("empty catalog: no rows in ducklake_snapshot")
        snap = base[0] + 1
        cur.execute(
            f"INSERT INTO {s}.ducklake_snapshot (snapshot_id, snapshot_time, schema_version, "
            f"next_catalog_id, next_file_id) VALUES (%s, clock_timestamp(), %s, %s, %s)",
            (snap, base[1], base[2], base[3] + 1),
        )
        updated = cur.execute(
            f"UPDATE {s}.ducklake_data_file SET end_snapshot = %s "
            f"WHERE data_file_id = ANY(%s) AND end_snapshot IS NULL AND {guard_pred} "
            f"RETURNING data_file_id, record_count, file_size_bytes",
            (snap, ids),
        ).fetchall()
        returned = {r[0] for r in updated}
        skipped = [i for i in ids if i not in returned]
        ended_concurrently = 0
        if skipped:
            info = cur.execute(
                f"SELECT data_file_id, end_snapshot, begin_snapshot, ({guard_pred}) AS eligible "
                f"FROM {s}.ducklake_data_file WHERE data_file_id = ANY(%s)",
                (skipped,),
            ).fetchall()
            still_live_eligible = [r[0] for r in info if r[1] is None and r[3]]
            still_live_ineligible = [r[0] for r in info if r[1] is None and not r[3]]
            if still_live_eligible:
                # Under READ COMMITTED the classification runs on a FRESHER
                # snapshot than the UPDATE: a cursor that ADVANCED in between
                # makes a correct guard-skip read eligible here. Re-check once
                # after a beat; abort only if it persists (a real miss).
                time.sleep(0.05)
                info2 = cur.execute(
                    f"SELECT data_file_id FROM {s}.ducklake_data_file "
                    f"WHERE data_file_id = ANY(%s) AND end_snapshot IS NULL AND ({guard_pred})",
                    (still_live_eligible,),
                ).fetchall()
                if info2:
                    raise _DropAbort(
                        f"UPDATE missed {len(info2)} row(s) it should have hit (still live AND guard-eligible "
                        f"on recheck): {still_live_eligible[:5]} — tool bug, aborting"
                    )
                raise _LeafSkip("transient eligibility read on a skipped member (cursor advance mid-txn)")
            if still_live_ineligible:
                # The guard rewound (flush failure) between the driver
                # pre-check and this txn: whole-leaf skip, not partial drop.
                raise _LeafSkip(f"{len(still_live_ineligible)} member(s) became guard-ineligible mid-txn")
            ended_concurrently = len(skipped)
        if not updated:
            raise _LeafSkip("leaf vanished: every member was ended concurrently (compaction)")
        # Rewind verification: the guard subquery and the row locks share the
        # UPDATE's statement snapshot, but a rewind committed BETWEEN that
        # snapshot and now would have ended files the rewound consumer hasn't
        # read. Fresh-statement check narrows the exposure to sub-ms; anything
        # tighter needs the engine's conflict tokens (a rewind emits none).
        if guard_sql is not None:
            rewound = cur.execute(
                f"SELECT count(*) FROM {s}.ducklake_data_file "
                f"WHERE data_file_id = ANY(%s) AND end_snapshot = %s AND NOT ({guard_pred})",
                (ids, snap),
            ).fetchone()[0]
            if rewound:
                raise _LeafSkip(f"cursor rewound across {rewound} ended member(s) mid-drop — rolled back, retry later")
        rows_delta = sum(r[1] or 0 for r in updated)
        bytes_delta = sum(r[2] or 0 for r in updated)
        stats_rows = cur.execute(
            f"UPDATE {s}.ducklake_table_stats "
            f"SET record_count = record_count - %s, file_size_bytes = file_size_bytes - %s "
            f"WHERE table_id = %s AND record_count >= %s AND file_size_bytes >= %s AND record_count - %s > 0 "
            f"RETURNING record_count",
            (rows_delta, bytes_delta, table_id, rows_delta, bytes_delta, rows_delta),
        ).fetchall()
        if len(stats_rows) != 1:
            diag = cur.execute(
                f"SELECT record_count, file_size_bytes FROM {s}.ducklake_table_stats WHERE table_id = %s",
                (table_id,),
            ).fetchall()
            raise _DropAbort(
                f"stats assertion failed: expected exactly 1 row update, got {len(stats_rows)} "
                f"(decrement rows={rows_delta} bytes={bytes_delta}; current stats rows: {diag})"
            )
        cur.execute(
            f"INSERT INTO {s}.ducklake_snapshot_changes (snapshot_id, changes_made, author, commit_message) "
            f"VALUES (%s, %s, 'drop-partitions', %s)",
            (snap, f"deleted_from_table:{table_id}", message),
        )
    return {
        "snapshot_id": snap,
        "files": len(updated),
        "rows": rows_delta,
        "bytes": bytes_delta,
        "ended_concurrently": ended_concurrently,
    }


@contextlib.contextmanager
def conn_transaction(pg: psycopg.Connection):
    """Explicit short transaction on the autocommit connection, yielding a
    cursor; commit on clean exit, rollback on exception."""
    with pg.transaction():
        cur = pg.cursor()
        try:
            yield cur
            cur.close()
        except BaseException:
            cur.close()
            raise


def _is_retryable_pg_error(exc: BaseException) -> bool:
    return getattr(exc, "sqlstate", None) in _DROP_RETRYABLE_SQLSTATES


def _lock_refresh(pg: psycopg.Connection) -> None:
    """(Re)acquire the maintenance advisory lock for this leaf. Session-scoped
    and REFCOUNTED, so reset to a clean state with unlock_all() first; a
    dropped pg session loses the lock silently, which is why this runs per
    leaf, not per run."""
    pg.execute("SELECT pg_advisory_unlock_all()")
    acquired = pg.execute(f"SELECT pg_try_advisory_lock({ADVISORY_LOCK_KEY_SQL})").fetchone()[0]
    if not acquired:
        raise _LockContended("another maintenance session holds the advisory lock")


def _drop_leaf_with_retries(
    pg_holder: dict,
    table_id: int,
    leaf_files: list[_LeafFile],
    guard_sql: str | None,
    message: str,
    check_isolation: bool,
    metrics: dict,
    leaf: str = "?",
    deadline: float | None = None,
) -> dict:
    """Retry wrapper: the whole short txn re-runs on retryable PG errors with
    jittered backoff; cap _DROP_MAX_ATTEMPTS per leaf, then abort the run.

    Retry classes: whitelisted sqlstates (23505 PK race / 40001 / 55P03 /
    57014 / 40P01 deadlock — full rollback makes the drop idempotent) AND any
    OperationalError/InterfaceError (connection loss, failover, admin
    termination — broader than the whitelist on purpose; the txn re-verifies
    everything on the next attempt). Connection loss reconnects and re-takes
    the advisory lock on the next attempt (a dropped session loses the lock
    silently). Lock contention gets its own budget (_DROP_LOCK_ATTEMPTS):
    expire/cleanup crons can hold the lock for minutes."""
    attempt = 0
    lock_attempts = 0
    need_iso_check = check_isolation
    while True:
        attempt += 1
        if attempt > _DROP_MAX_ATTEMPTS:
            raise _DropAbort(f"exceeded {_DROP_MAX_ATTEMPTS} attempts on one leaf — aborting the run")
        if deadline is not None and time.monotonic() > deadline:
            raise _DropAbort("wall-clock budget exhausted mid-leaf — aborting the run")
        try:
            pg = pg_holder["conn"]
            if pg.closed:
                log.warning("pg connection lost; reconnecting")
                pg_holder["conn"] = pg = _pg_direct_connect()
                need_iso_check = True  # new session: re-assert its isolation once
            _lock_refresh(pg)
            t0 = time.monotonic()
            result = _drop_leaf_txn(pg, table_id, leaf_files, guard_sql, message, need_iso_check)
            result["txn_ms"] = (time.monotonic() - t0) * 1000
            result["attempts"] = attempt
            return result
        except (_LeafSkip, _DropAbort):
            raise
        except _LockContended as exc:
            lock_attempts += 1
            if lock_attempts > _DROP_LOCK_ATTEMPTS:
                raise _DropAbort(
                    f"advisory lock contended for {_DROP_LOCK_ATTEMPTS} consecutive attempts on one leaf "
                    "— aborting the run (a long expire/cleanup is holding it; reschedule)"
                ) from exc
            metrics["retries"] += 1
            sleep = min(8.0, random.uniform(2.0, 5.0) * (1 + lock_attempts / 10))
            log.warning("leaf %s lock contended (attempt %d): %s; sleeping %.1fs", leaf, lock_attempts, exc, sleep)
            time.sleep(sleep)
            continue
        except psycopg.Error as exc:
            if _is_retryable_pg_error(exc) or isinstance(exc, (psycopg.OperationalError, psycopg.InterfaceError)):
                metrics["retries"] += 1
                sleep = min(2.0, random.uniform(0.05, 0.15) * (1.5 ** min(attempt, 8)))
                log.warning(
                    "leaf %s attempt %d retryable (sqlstate=%s: %s); sleeping %.2fs",
                    leaf,
                    attempt,
                    getattr(exc, "sqlstate", None),
                    exc,
                    sleep,
                )
                time.sleep(sleep)
                continue
            raise
        finally:
            pg = pg_holder.get("conn")
            if pg is not None and not pg.closed:
                with contextlib.suppress(Exception):
                    pg.execute("SELECT pg_advisory_unlock_all()")


def _load_manifest(path: str) -> dict:
    try:
        with open(path) as f:
            manifest = json.load(f)
    except (OSError, json.JSONDecodeError) as e:
        raise _DropAbort(f"cannot read manifest {path!r}: {e}") from e
    if manifest.get("tool") != "list-droppable-partitions" or manifest.get("manifest_version") != 1:
        raise _DropAbort(f"{path!r} is not a list-droppable-partitions v1 manifest")
    missing = [k for k in ("table", "cutoff", "leaves") if k not in manifest]
    if missing:
        raise _DropAbort(f"manifest {path!r} is missing keys {missing}")
    return manifest


def list_droppable_partitions(args: argparse.Namespace, gauges: dict) -> None:
    """Read-only enumeration: emit the leaf manifest (JSON) for every leaf
    wholly below the cutoff. Never writes; never takes the advisory lock."""
    with _pg_direct_connect() as pg:
        table_id, schema_name, table_name = _resolve_table_id(pg, args.table)
        spec = _resolve_live_spec(pg, table_id)
        cutoff = _resolve_cutoff(args, spec.grain)
        floor_snap = _floor_snapshot(pg, cutoff)
        log.info(
            "list-droppable-partitions: table=%s table_id=%d partition_id=%d cutoff=%s floor_snapshot=%d",
            args.table,
            table_id,
            spec.partition_id,
            cutoff.isoformat(),
            floor_snap,
        )
        rows = pg.execute(_enumeration_sql(spec), (table_id, table_id)).fetchall()
        _assert_no_unageable_files(pg, table_id)
        leaves, diag = _classify_enumeration(rows, spec, cutoff, floor_snap, args.max_files, args.max_rot)
    manifest = {
        "tool": "list-droppable-partitions",
        "manifest_version": 1,
        "table": args.table,
        "table_id": table_id,
        "partition_id": spec.partition_id,
        "spec": [f"{k.index}:{spec.address(k)}(column={k.column_name})" for k in spec.keys],
        "cutoff": cutoff.isoformat(),
        "generated_at": datetime.now(UTC).isoformat(),
        "floor_snapshot": floor_snap,
        "leaves": [
            {
                "partition": leaf.partition,
                "values": leaf.values,
                "partition_ts": leaf.part_ts.isoformat(),
                "files": len(leaf.files),
                "rows": leaf.rows,
                "bytes": leaf.bytes,
                "max_begin_snapshot": leaf.max_begin_snapshot,
                "oversized": leaf.oversized,
                # The drop side re-selects by tuple (fresher); id lists are
                # audit-only and huge at campaign scale — opt-in.
                **({"file_ids": [f.data_file_id for f in leaf.files]} if args.with_file_ids else {}),
            }
            for leaf in leaves
        ],
        "diagnostics": diag,
    }
    out = json.dumps(manifest, indent=1)
    oversized = [lf.partition for lf in leaves if lf.oversized]
    log.info(
        "enumeration: %d droppable leaves (%d files, %d rows, %d bytes); rot=%d floored=%d oversized=%s",
        len(leaves),
        sum(len(lf.files) for lf in leaves),
        sum(lf.rows for lf in leaves),
        sum(lf.bytes for lf in leaves),
        diag["rot_files"],
        diag["floored_files"],
        oversized or "none",
    )
    gauges["excluded_rot"].labels(table=args.table).set(diag["rot_files"])
    if args.out:
        # Atomic write: a concurrent manifest reader must never see a
        # truncated JSON (fail-closed, but needlessly).
        tmp = Path(args.out).with_suffix(".tmp")
        tmp.write_text(out + "\n")
        os.replace(tmp, args.out)
        log.info("manifest written to %s", args.out)
    else:
        print(out)


def drop_partitions(args: argparse.Namespace, gauges: dict) -> None:
    """Drop partition leaves, one forged OCC commit per leaf. Dry-run by
    default; --execute writes. Leaf sources: --partition (one fully-resolved
    tuple) or --manifest (list-droppable-partitions output, oldest first)."""
    if bool(args.partition) == bool(args.manifest):
        raise _DropAbort("exactly one of --partition / --manifest is required")
    if args.manifest and (args.cutoff or args.retention_days is not None):
        raise _DropAbort("--manifest supplies the cutoff; --cutoff/--retention-days are refused with it")
    metrics = {
        "retries": 0,
        "aborts": 0,
        "files_dropped": 0,
        "leaves_dropped": 0,
        "leaves_skipped": 0,
        "skipped_files": 0,
    }
    holder: dict = {"conn": None}
    t0 = time.monotonic()
    run_clean = False
    try:
        holder["conn"] = _pg_direct_connect()
        pg = holder["conn"]
        table_id, schema_name, table_name = _resolve_table_id(pg, args.table)
        spec = _resolve_live_spec(pg, table_id)
        _assert_no_unageable_files(pg, table_id)
        # The viaduck state identifiers get interpolated into SQL (in-txn guard
        # subquery) — validate once up front, not just inside _cursor_guard.
        for value in (args.viaduck_state_schema, args.viaduck_state_table):
            if not _SAFE_IDENTIFIER_RE.match(value):
                raise _DropAbort(f"viaduck state identifier {value!r} is not a safe identifier")
        guard_sql = None if args.no_viaduck_guard else f"{args.viaduck_state_schema}.{args.viaduck_state_table}"

        # Build the leaf work list. In manifest mode the cutoff comes from the
        # manifest (stale manifests only get MORE conservative); in
        # --partition mode from the CLI. The floor snapshot is derived once per
        # RUN (monotonic — a stale floor is strictly more conservative); the
        # cursor guard is re-read per leaf AND bound as an in-statement
        # subquery. Selection is advisory; everything re-verifies in-txn.
        work: list[tuple[str, dict[int, str]]] = []  # (canonical partition str, tuple_map)
        if args.manifest:
            manifest = _load_manifest(args.manifest)
            if manifest["table"] != args.table:
                raise _DropAbort(f"manifest table {manifest['table']!r} != --table {args.table!r}")
            if manifest.get("table_id") != table_id or manifest.get("partition_id") != spec.partition_id:
                raise _DropAbort(
                    f"manifest table_id/partition_id ({manifest.get('table_id')}/{manifest.get('partition_id')}) "
                    f"!= live ({table_id}/{spec.partition_id}) — table recreated or spec changed mid-campaign"
                )
            try:
                cutoff = datetime.fromisoformat(manifest["cutoff"])
            except ValueError as e:
                raise _DropAbort(f"manifest cutoff {manifest['cutoff']!r} unparseable: {e}") from e
            if cutoff.tzinfo is None:  # hand-built manifest: naive means UTC (never host-local)
                cutoff = cutoff.replace(tzinfo=UTC)
            cutoff = cutoff.astimezone(UTC)
            _check_cutoff(cutoff, spec.grain, args.force_young_cutoff)
            for entry in manifest["leaves"]:
                work.append((entry["partition"], _tuple_from_values(spec, entry["values"])))
        else:
            cutoff = _resolve_cutoff(args, spec.grain)
            tuple_map = _parse_partition_tuple(spec, args.partition)
            part_ts = _compose_part_ts(spec, tuple_map)
            if part_ts is None or part_ts >= cutoff:
                raise _DropAbort(f"partition {args.partition!r} composes to {part_ts} — not below cutoff {cutoff}")
            _old_spec_leaf_check(pg, table_id, spec, tuple_map)
            work.append((_canonical_leaf_str(spec, tuple_map), tuple_map))
        floor_snap = _floor_snapshot(pg, cutoff)
        floor_time = cutoff + timedelta(hours=_DROP_FLOOR_HOURS)
        log.info(
            "drop-partitions: table=%s table_id=%d partition_id=%d cutoff=%s floor_snapshot=%d execute=%s leaves=%d",
            args.table,
            table_id,
            spec.partition_id,
            cutoff.isoformat(),
            floor_snap,
            args.execute,
            len(work),
        )

        first_txn = True
        for partition, tuple_map in work:
            pg = holder["conn"]
            if time.monotonic() - t0 > args.max_seconds:
                log.warning("wall-clock budget %ds exhausted; stopping with leaves remaining", args.max_seconds)
                break
            # The enumeration invariant must hold on the mutating path too —
            # re-verify per leaf (a stale or hand-built manifest is advisory).
            part_ts = _compose_part_ts(spec, tuple_map)
            if part_ts is None or part_ts >= cutoff:
                log.info("leaf %s SKIPPED: no longer below the cutoff (or uncomposable)", partition)
                metrics["leaves_skipped"] += 1
                continue
            guard = _cursor_guard(
                pg, args.viaduck_state_schema, args.viaduck_state_table, floor_time, args.no_viaduck_guard
            )
            try:
                leaf_files = _select_leaf_files(pg, table_id, spec, tuple_map, floor_snap, args.max_files)
            except _LeafOversized as oversized:
                if not args.manifest:
                    raise  # single-leaf invocation: the operator asked for THIS leaf — abort
                log.warning("leaf %s SKIPPED (oversized, needs manual review): %s", partition, oversized)
                metrics["leaves_skipped"] += 1
                continue
            if not leaf_files:
                log.info("leaf %s: nothing live below the cutoff — skipping", partition)
                metrics["leaves_skipped"] += 1
                continue
            guard_blocked = [f.data_file_id for f in leaf_files if f.begin_snapshot >= guard.snapshot_id]
            if guard_blocked:
                log.info(
                    "leaf %s SKIPPED: %d/%d members guard-ineligible (begin_snapshot >= cursor guard %d); "
                    "it ages into eligibility",
                    partition,
                    len(guard_blocked),
                    len(leaf_files),
                    guard.snapshot_id,
                )
                metrics["leaves_skipped"] += 1
                continue
            if not args.execute:
                log.info(
                    "leaf %s: DRY-RUN would drop files=%d rows=%d bytes=%d (guard=%d cursors=%d oldest_cursor=%s)",
                    partition,
                    len(leaf_files),
                    sum(f.record_count for f in leaf_files),
                    sum(f.file_size_bytes for f in leaf_files),
                    guard.snapshot_id,
                    guard.cursor_rows,
                    guard.oldest_cursor_time,
                )
                continue
            message = (
                f"drop-partitions table={schema_name}.{table_name} leaf={partition} "
                f"campaign={args.campaign or '-'} files={len(leaf_files)}"
            )
            try:
                result = _drop_leaf_with_retries(
                    holder,
                    table_id,
                    leaf_files,
                    guard_sql,
                    message,
                    first_txn,
                    metrics,
                    leaf=partition,
                    deadline=t0 + args.max_seconds,
                )
            except _LeafSkip as skip:
                log.info("leaf %s SKIPPED in-txn: %s", partition, skip)
                metrics["leaves_skipped"] += 1
                continue
            first_txn = False
            metrics["files_dropped"] += result["files"]
            metrics["leaves_dropped"] += 1
            metrics["skipped_files"] += result["ended_concurrently"]
            log.info(
                "leaf %s DROPPED: snapshot=%d files=%d rows=%d bytes=%d ended_concurrently=%d attempts=%d txn_ms=%.0f",
                partition,
                result["snapshot_id"],
                result["files"],
                result["rows"],
                result["bytes"],
                result["ended_concurrently"],
                result["attempts"],
                result["txn_ms"],
            )
            time.sleep(args.pace_ms / 1000.0)
        run_clean = True
    except _DropAbort:
        metrics["aborts"] += 1
        raise
    except Exception:
        # Non-_DropAbort propagation (psycopg failures, bugs): still an abort
        # for the metric, exit code comes from main().
        metrics["aborts"] += 1
        raise
    finally:
        if holder["conn"] is not None:
            with contextlib.suppress(Exception):
                holder["conn"].close()
        if args.execute:
            # Dry-runs leave NO metric footprint: pushadd POST replaces
            # same-name+label series, so a manual dry-run would otherwise
            # zero the cron's counters and — worst — refresh
            # last_success_timestamp, masking a wedged --execute cron.
            gauges["files_dropped"].labels(table=args.table).set(metrics["files_dropped"])
            gauges["leaves_dropped"].labels(table=args.table).set(metrics["leaves_dropped"])
            gauges["leaves_skipped"].labels(table=args.table).set(metrics["leaves_skipped"])
            gauges["retries"].labels(table=args.table).set(metrics["retries"])
            gauges["aborts"].labels(table=args.table).set(metrics["aborts"])
            gauges["skipped_files"].labels(table=args.table).set(metrics["skipped_files"])
            # "success" = the run completed cleanly, even if every leaf
            # skipped (a healthy all-skipped day must not read as staleness).
            if run_clean:
                gauges["last_success"].labels(table=args.table).set(time.time())
    log.info(
        "drop-partitions done: leaves_dropped=%d leaves_skipped=%d files_dropped=%d execute=%s",
        metrics["leaves_dropped"],
        metrics["leaves_skipped"],
        metrics["files_dropped"],
        args.execute,
    )


# ---------------------------------------------------------------------------
# drop-orphan-inline-tables: inlined-data tables of dropped DuckLake tables
# ---------------------------------------------------------------------------
# DuckLake (Postgres catalog) creates one Postgres table per (table,
# schema_version) for data inlining, `public.ducklake_inlined_data_<table_id>_
# <schema_version>`, registered in `ducklake_inlined_data_tables`. DuckLake's
# own GC (DropEmptySupersededInlinedTables) only drops superseded-and-empty
# ones, not the inlined tables of a DROPPED parent table; once nothing
# retained can reach the parent, nothing reaps them. Catalogs with
# DROP+CREATE-per-sync churn have accumulated them without bound in
# production, and every one adds rows to pg_class / pg_attribute / pg_type.
#
# That bloat is what makes this op necessary AND why it must not use the
# DuckLake ATTACH: DuckDB's ATTACH runs a full Postgres system-catalog scan
# (pg_class x pg_attribute x pg_type x pg_description). On a catalog with
# ~230k orphaned inlined tables (~18.7M pg_attribute rows) that scan spilled
# ~1.5GB per session, ran for ~10 minutes and OOMed 4Gi DuckDB processes, so
# every ATTACH-based recipe failed before doing anything. This op runs on the
# direct libpq connection (`_DIRECT_PG_COMMANDS`) and never touches duckdb.

_INLINE_TABLE_NAME_RE = re.compile(r"ducklake_inlined_data_[0-9]+_[0-9]+")  # used with fullmatch()
_DROP_INLINE_DEFAULT_BATCH_SIZE = 500
# Shared lock-table entries one `LOCK TABLE ... ACCESS EXCLUSIVE` + `DROP
# TABLE` of an inlined table holds until COMMIT, MEASURED off pg_locks on
# 16.15 / 17.10 / 18.6 (identical on all three): 5 = three locktype=relation
# entries (the heap, its TOAST heap, the TOAST index) + two locktype=object
# entries on pg_type for the composite rowtype and its array type, which
# AcquireDeletionLock takes. A heap with no varlena column (hence no TOAST)
# takes 3; one index would make it 6. The row updates the drop makes in
# pg_class / pg_attribute / pg_depend take no lock-table entry at all.
#
# This constant is the DENOMINATOR of the cap, so UNDERestimating it inflates
# the cap: a conservative estimate is a HIGH one. 5 is the measured value for
# exactly the shape this op drops (inlined tables always carry varlena
# columns and never carry indexes).
#
#   capacity  = max_locks_per_transaction * (max_connections + max_prepared_transactions)
#   batch_cap = floor(capacity * _DROP_INLINE_LOCK_TABLE_SHARE / _DROP_INLINE_ENTRIES_PER_DROP)
#
# `capacity` is the lock table's documented FLOOR, not its total: Postgres
# sizes the table max_locks_per_transaction * (MaxBackends +
# max_prepared_transactions) where MaxBackends = max_connections +
# autovacuum workers + 1 + max_worker_processes + max_wal_senders, and the
# underlying hash table is not fixed-size (measurement fit ~10x the
# documented count before 53200). So the quarter-share below is slack on top
# of an already pessimistic number.
#
# Where this bites: a stock / CNPG-default server (64 * (100 + 0) = 6400)
# gets a cap of 320, BELOW the 500 default, so the derivation governs there.
# It does NOT govern the production targets: RDS's default max_connections is
# LEAST(DBInstanceClassMemory/9531392, 5000), i.e. ~1,800 on a db.r7g.large
# and 5,000 on a 2xlarge, so the raw cap lands at 7,200-20,000 and
# _DROP_INLINE_MAX_BATCH_SIZE (2000, = 10,000 entries, well inside a stock
# server's whole documented table by itself) is what actually governs. Read
# the two as: the ceiling bounds prod, the derivation bounds small servers.
_DROP_INLINE_LOCK_TABLE_SHARE = 0.25
_DROP_INLINE_ENTRIES_PER_DROP = 5
_DROP_INLINE_MAX_BATCH_SIZE = 2000
# Floor for the server-derived cap and for the 53200 halving: 10 drops is ~50
# lock entries, inside any usable configuration, and a run has to keep making
# progress instead of converging on a zero-row batch. NOTE the floor is only
# reachable ACROSS batches — within one batch _DROP_INLINE_MAX_ATTEMPTS caps
# the halving chain (500 -> 250 -> 125 -> 62 -> 31, then fatal).
_DROP_INLINE_MIN_BATCH_SIZE = 10
# Consecutive retry-free batches after which a shrunken batch size doubles
# again (never above the size the run started with). Without this a few
# transient 53200s would hold a multi-hour run at a fraction of its size
# forever: three of them take 500 to 62.
_DROP_INLINE_REGROW_AFTER_BATCHES = 10
# Per-batch txn bounds. lock_timeout is short on purpose: a table someone still
# holds a lock on is not worth waiting for (the batch rolls back and retries).
_DROP_INLINE_STATEMENT_TIMEOUT = "120s"
_DROP_INLINE_LOCK_TIMEOUT = "5s"
_DROP_INLINE_MAX_ATTEMPTS = 5
_DROP_INLINE_OUT_OF_SHARED_MEMORY = "53200"
# drop-partitions' retryable classes plus 42P01 (undefined_table): an inlined
# table dropped by a concurrent session between our selection and our LOCK.
# The retry re-selects, sees it gone from pg_class, and only deletes the row.
# Plus 53200: retried with the batch halved, because a run that has been
# dropping for hours must not die fatally on a transient shortage caused by
# other sessions. 53200 is the GENERIC out_of_memory, not a lock-table-specific
# code — a palloc failure in the registry DELETE's unnest() reports it too, and
# a smaller batch is the right response to that as well. A lock table that is
# STILL full after _DROP_INLINE_MAX_ATTEMPTS halvings is not something a cron
# should paper over, so that case stays fatal. 53100 (disk full), 53300 (too
# many connections) and 53400 (configuration limit exceeded) are deliberately
# NOT retryable: a smaller batch does not help any of them.
_DROP_INLINE_RETRYABLE_SQLSTATES = _DROP_RETRYABLE_SQLSTATES | {"42P01", _DROP_INLINE_OUT_OF_SHARED_MEMORY}

# Module-level so tests can monkeypatch the run-budget clock without touching
# the `time` module everything else in this file uses.
_monotonic = time.monotonic

# The GUCs the per-batch lock budget is derived from. Read on the direct
# connection at the start of a run; the integration test runs this same SQL to
# predict the effective batch size the op logs.
_INLINE_LOCK_GUC_SQL = (
    "SELECT current_setting('max_locks_per_transaction')::int, "
    "current_setting('max_connections')::int, "
    "current_setting('max_prepared_transactions')::int"
)


@dataclass(frozen=True)
class _InlineLockBudget:
    """How many orphans one batch may drop, derived from the server's GUCs."""

    requested: int
    max_locks_per_transaction: int
    max_connections: int
    max_prepared_transactions: int
    capacity: int  # total shared lock-table entries on this server
    cap: int  # rows per batch this server allows (clamped to MIN/MAX)
    batch_size: int  # effective: min(requested, cap)

    @property
    def lowered(self) -> bool:
        return self.batch_size < self.requested


def _inline_lock_budget(
    requested: int, max_locks_per_transaction: int, max_connections: int, max_prepared_transactions: int
) -> _InlineLockBudget:
    """Pure cap arithmetic; see the ENTRIES_PER_DROP comment for the derivation."""
    capacity = max_locks_per_transaction * (max_connections + max_prepared_transactions)
    cap = int(capacity * _DROP_INLINE_LOCK_TABLE_SHARE / _DROP_INLINE_ENTRIES_PER_DROP)
    cap = max(_DROP_INLINE_MIN_BATCH_SIZE, min(cap, _DROP_INLINE_MAX_BATCH_SIZE))
    return _InlineLockBudget(
        requested=requested,
        max_locks_per_transaction=max_locks_per_transaction,
        max_connections=max_connections,
        max_prepared_transactions=max_prepared_transactions,
        capacity=capacity,
        cap=cap,
        batch_size=min(requested, cap),
    )


def _read_inline_lock_budget(pg: psycopg.Connection, requested: int) -> _InlineLockBudget:
    return _inline_lock_budget(requested, *pg.execute(_INLINE_LOCK_GUC_SQL).fetchone())


def _inline_orphan_predicate(alias: str) -> str:
    """WHERE fragment: the registry row's table has no `ducklake_table` row
    reachable from any retained snapshot.

    Kept in lockstep with the `ducklake_unreachable_inline_tables` metric in
    tools/ducklake_metrics.py (same range-overlap predicate: a table version
    is reachable if begin_snapshot <= max(snapshot_id) and it was not ended
    at or before min(snapshot_id)). The overlap test is a superset of "truly
    visible from some retained snapshot", so it can only under-count orphans,
    never flag a reachable table. The integration test asserts metric and
    predicate count the same rows.

    Orphanhood is permanent: table_ids are never reused, there is no undrop,
    and snapshot expiry only shrinks the retained range. So a row selected as
    orphaned stays orphaned for the rest of the transaction. The bounds are
    evaluated per statement, i.e. re-evaluated for every batch.

    This is NOT `_orphan_stats_predicate`, the file's other definition of
    "orphaned": that one calls any dropped table's stats rows orphaned and
    ignores retention entirely, which is correct there because the commit
    path reads only LIVE tables' stats. Here retention is the whole test — a
    time-travel read of a retained snapshot can still read this table's
    inlined rows, so a table version reachable from one must survive.
    Deliberately two predicates, not one helper: different questions.
    """
    s = PG_CATALOG_SCHEMA
    return (
        f"NOT EXISTS ("
        f"SELECT 1 FROM {s}.ducklake_table t "
        f"WHERE t.table_id = {alias}.table_id "
        f"AND t.begin_snapshot <= (SELECT MAX(snapshot_id) FROM {s}.ducklake_snapshot) "
        f"AND (t.end_snapshot IS NULL "
        f"OR t.end_snapshot > (SELECT MIN(snapshot_id) FROM {s}.ducklake_snapshot))"
        f")"
    )


def _inline_orphan_counts_sql() -> str:
    """(registry_rows, orphaned, orphaned_present_in_pg_class)."""
    s = PG_CATALOG_SCHEMA
    return (
        f"SELECT "
        f"(SELECT COUNT(*) FROM {s}.ducklake_inlined_data_tables), "
        f"COUNT(*), "
        f"COUNT(c.oid) "
        f"FROM {s}.ducklake_inlined_data_tables idt "
        f"LEFT JOIN pg_catalog.pg_class c "
        f"ON c.relname = idt.table_name AND c.relnamespace = '{s}'::regnamespace "
        f"WHERE {_inline_orphan_predicate('idt')}"
    )


def _inline_orphan_batch_sql(for_update: bool) -> str:
    """Next keyset page of orphaned registry rows after (table_id,
    schema_version) = (%s, %s), with whether the table exists in pg_class.

    Keyset, not plain LIMIT: rows we skip (non-empty, bad name, row-locked)
    stay in the registry, and a plain LIMIT would reselect them forever.
    FOR UPDATE OF idt SKIP LOCKED: a concurrent DuckLake GC deleting the same
    registry row is skipped this run rather than waited on."""
    s = PG_CATALOG_SCHEMA
    return (
        f"SELECT idt.table_id, idt.schema_version, idt.table_name, c.oid IS NOT NULL "
        f"FROM {s}.ducklake_inlined_data_tables idt "
        f"LEFT JOIN pg_catalog.pg_class c "
        f"ON c.relname = idt.table_name AND c.relnamespace = '{s}'::regnamespace "
        f"WHERE (idt.table_id, idt.schema_version) > (%s, %s) "
        f"AND {_inline_orphan_predicate('idt')} "
        f"ORDER BY idt.table_id, idt.schema_version "
        f"LIMIT %s" + (" FOR UPDATE OF idt SKIP LOCKED" if for_update else "")
    )


def _inline_table_has_rows(cur: psycopg.Cursor, table_name: str) -> bool:
    """True if the table holds at least one row (any row, live or not in
    DuckLake's begin/end_snapshot sense).

    Deliberately NOT pg_class.reltuples: it is a planner estimate refreshed
    only by VACUUM / ANALYZE / CREATE INDEX — -1 on a never-vacuumed table and
    0 on a table that received rows after its last analyze. `SELECT 1 ...
    LIMIT 1` is exact and cheap: an empty heap has zero pages, so the scan
    ends immediately; a non-empty one stops at the first visible tuple. In
    execute mode the caller holds ACCESS EXCLUSIVE on the table first, so no
    writer can insert between this check and the DROP."""
    query = pgsql.SQL("SELECT 1 FROM {} LIMIT 1").format(pgsql.Identifier(PG_CATALOG_SCHEMA, table_name))
    return cur.execute(query).fetchone() is not None


@dataclass
class _InlineBatchResult:
    truncated: bool = False  # stopped mid-page on the run deadline (P7)
    rows: int = 0  # registry rows selected this batch
    dropped: int = 0  # Postgres tables dropped
    registry_deleted: int = 0  # registry rows deleted (dropped + already-missing tables)
    missing: int = 0  # orphan registry rows whose table was already gone
    skipped_nonempty: int = 0
    skipped_invalid: int = 0
    last_key: tuple[int, int] | None = None


def _drop_inline_batch(
    pg: psycopg.Connection,
    after: tuple[int, int],
    batch_size: int,
    dry_run: bool,
    deadline: float | None = None,
) -> _InlineBatchResult:
    """One batch in ONE transaction: select orphans, (lock, check, drop) each
    present table, delete the matching registry rows, commit. Dry-run reads
    the same page and checks emptiness without locking or writing.

    `deadline` (a _monotonic() reading) bounds the batch from the INSIDE,
    which the per-statement settings cannot: statement_timeout applies to one
    statement and a batch issues roughly 1 + 3*batch_size + 1 of them, and
    PG 16 has no transaction_timeout. Reaching it stops the loop from taking
    NEW rows; the row in flight finishes, the registry rows for everything
    processed are deleted, and the transaction commits, so a truncated batch
    is still all-or-nothing for what it touched. `last_key` is then the last
    row actually processed (the caller resumes there) and `truncated` tells
    the caller to stop. Absent a deadline the batch's own bound is ~3 round
    trips per row plus at most one _DROP_INLINE_LOCK_TIMEOUT wait, which
    aborts the batch rather than extending it."""
    res = _InlineBatchResult()
    with conn_transaction(pg) as cur:
        if not dry_run:
            cur.execute(f"SET LOCAL statement_timeout = '{_DROP_INLINE_STATEMENT_TIMEOUT}'")
            cur.execute(f"SET LOCAL lock_timeout = '{_DROP_INLINE_LOCK_TIMEOUT}'")
        rows = cur.execute(_inline_orphan_batch_sql(for_update=not dry_run), (*after, batch_size)).fetchall()
        res.rows = len(rows)
        to_delete: list[tuple[int, int, str]] = []
        for table_id, schema_version, table_name, present in rows:
            if deadline is not None and res.last_key is not None and _monotonic() >= deadline:
                # Take no new row; commit what this transaction already did.
                # `last_key is not None` guarantees forward progress: a budget
                # already spent when the batch starts still processes one row,
                # so a run can never consume a cron tick doing nothing.
                res.truncated = True
                break
            res.last_key = (table_id, schema_version)
            if not isinstance(table_name, str) or not _INLINE_TABLE_NAME_RE.fullmatch(table_name):
                # Never DROP a name we did not expect; the registry row stays
                # so the anomaly remains visible in the metric. This check is
                # deliberately BEFORE the LOCK TABLE below: an unexpected name
                # must not cost an ACCESS EXCLUSIVE lock on whatever relation
                # it happens to be, on this run or any of the runs that will
                # re-select it forever.
                log.warning(
                    "drop-orphan-inline-tables: skipping registry row table_id=%s schema_version=%s: "
                    "unexpected table_name %r",
                    table_id,
                    schema_version,
                    table_name,
                )
                res.skipped_invalid += 1
                continue
            if present:
                ident = pgsql.Identifier(PG_CATALOG_SCHEMA, table_name)
                if not dry_run:
                    cur.execute(pgsql.SQL("LOCK TABLE {} IN ACCESS EXCLUSIVE MODE").format(ident))
                if _inline_table_has_rows(cur, table_name):
                    log.warning(
                        "drop-orphan-inline-tables: skipping non-empty orphan %s.%s (table_id=%s)",
                        PG_CATALOG_SCHEMA,
                        table_name,
                        table_id,
                    )
                    res.skipped_nonempty += 1
                    continue
                if not dry_run:
                    cur.execute(pgsql.SQL("DROP TABLE IF EXISTS {}").format(ident))
                res.dropped += 1
            else:
                res.missing += 1
            to_delete.append((table_id, schema_version, table_name))
        if res.truncated:
            # `rows` means the work this batch took on, so a deadline-truncated
            # batch does not report rows it never looked at as selected.
            res.rows = res.dropped + res.missing + res.skipped_nonempty + res.skipped_invalid
        if to_delete and not dry_run:
            cur.execute(
                f"DELETE FROM {PG_CATALOG_SCHEMA}.ducklake_inlined_data_tables idt "
                f"USING unnest(%s::bigint[], %s::bigint[], %s::text[]) AS d(table_id, schema_version, table_name) "
                f"WHERE idt.table_id = d.table_id AND idt.schema_version = d.schema_version "
                f"AND idt.table_name = d.table_name",
                ([r[0] for r in to_delete], [r[1] for r in to_delete], [r[2] for r in to_delete]),
            )
            res.registry_deleted = cur.rowcount
    return res


def drop_orphan_inline_tables(
    dry_run: bool,
    batch_size: int,
    max_batches: int | None,
    gauges: dict,
    pg: psycopg.Connection | None = None,
    run_budget_s: float | None = None,
) -> None:
    """Drop the inlined-data tables (and registry rows) of DuckLake tables no
    retained snapshot can reach. See the section header for why this exists
    and why it runs on a direct libpq connection.

    Safety:
      - Takes the maintenance advisory lock (execute mode) so it cannot race
        expire / cleanup / compaction. Like every maintenance op it does NOT
        serialize against ingest writers; the per-batch predicate and the
        row locks below are what make that safe.
      - One transaction per batch: DROP TABLE and the registry DELETE commit
        together, so the registry never points at a dropped table and a
        dropped table is never left registered.
      - Non-empty orphans are skipped and counted, never dropped.
      - No VACUUM FULL: it takes ACCESS EXCLUSIVE on system catalogs and would
        stall every catalog session. Plain autovacuum reuses the freed
        pg_class / pg_attribute space for new rows.

    Bounds:
      - batch_size is an upper bound only. The effective size is derived from
        the server's lock-table GUCs (see _inline_lock_budget) and halved for
        the rest of the run on SQLSTATE 53200.
      - run_budget_s bounds the wall clock. A 230k-row backlog at 500 per
        batch is ~460 transactions, and the advisory lock is held for all of
        them, so expire / cleanup / compaction wait behind an unbounded run.
        The budget is enforced both between batches and INSIDE one (see
        _drop_inline_batch's `deadline`), and a run that stops on it is a
        success, not a failure: keyset paging restarts from the orphan
        predicate rather than a saved cursor, so the next cron tick picks the
        backlog up where this one left it.
      - That convergence covers DROPPABLE rows only. Rows skipped as non-empty
        or as unexpected names are never deleted, so every run re-selects them
        from the head of the registry, and they consume batch capacity (and,
        for non-empty ones, an ACCESS EXCLUSIVE lock) on every tick. Under a
        budget a large enough stuck set can spend the whole budget on rows
        that will never drop — which is why the run logs the skipped share and
        the metric keeps counting them.
    """
    owned = pg is None
    if owned:
        pg = _pg_direct_connect("millpond-drop-orphan-inline-tables")
    total = _InlineBatchResult()
    batches = 0
    retries = 0
    budget_exhausted = False
    started = _monotonic()
    # One deadline for the whole run: the between-batch check and the
    # inside-the-batch check (and the retry backoff) all read it.
    deadline = None if run_budget_s is None else started + run_budget_s
    try:
        budget = _read_inline_lock_budget(pg, batch_size)
        # Mutable run state, not a constant: a 53200 retry halves it below.
        batch_size = budget.batch_size
        log.info(
            "drop-orphan-inline-tables: lock budget: max_locks_per_transaction=%d max_connections=%d "
            "max_prepared_transactions=%d capacity=%d entries_per_drop=%d share=%.2f batch_cap=%d "
            "batch_size=%d requested=%d",
            budget.max_locks_per_transaction,
            budget.max_connections,
            budget.max_prepared_transactions,
            budget.capacity,
            _DROP_INLINE_ENTRIES_PER_DROP,
            _DROP_INLINE_LOCK_TABLE_SHARE,
            budget.cap,
            budget.batch_size,
            budget.requested,
        )
        if budget.lowered:
            # INFO, not WARN: on a server whose GUCs produce a cap below the
            # requested size this fires on every run (dry-runs included) and
            # nothing is wrong. WARN is reserved for the 53200 halving.
            log.info(
                "drop-orphan-inline-tables: --batch-size %d lowered to %d: this server's shared lock table "
                "holds at least %d entries and one DROP holds ~%d of them until commit",
                budget.requested,
                budget.batch_size,
                budget.capacity,
                _DROP_INLINE_ENTRIES_PER_DROP,
            )
        registry = pg.execute(
            f"SELECT to_regclass('{PG_CATALOG_SCHEMA}.ducklake_inlined_data_tables') IS NOT NULL"
        ).fetchone()[0]
        if not registry:
            log.info("drop-orphan-inline-tables: no ducklake_inlined_data_tables registry; nothing to do")
            return
        snapshots = pg.execute(f"SELECT COUNT(*) FROM {PG_CATALOG_SCHEMA}.ducklake_snapshot").fetchone()[0]
        if snapshots == 0:
            # MIN/MAX would be NULL and the predicate would call every table
            # orphaned. A catalog without snapshots is not one to touch.
            raise RuntimeError("drop-orphan-inline-tables: ducklake_snapshot is empty; refusing to run")

        registry_rows, orphaned, orphaned_present = pg.execute(_inline_orphan_counts_sql()).fetchone()
        log.info(
            "drop-orphan-inline-tables: registry_rows=%d orphaned=%d orphaned_present_in_pg_class=%d "
            "(dry_run=%s, batch_size=%d, max_batches=%s, run_budget_s=%s)",
            registry_rows,
            orphaned,
            orphaned_present,
            dry_run,
            batch_size,
            max_batches,
            run_budget_s,
        )
        if orphaned == 0:
            if not dry_run:
                gauges["remaining"].set(0)
            return

        if not dry_run:
            _lock_refresh(pg)
            log.info("Acquired advisory lock %s", ADVISORY_LOCK_KEY_SQL)

        after = (-1, -1)
        clean_batches = 0
        while max_batches is None or batches < max_batches:
            attempt = 0
            res = None
            while True:
                attempt += 1
                try:
                    res = _drop_inline_batch(pg, after, batch_size, dry_run, deadline)
                    break
                except psycopg.Error as exc:
                    if not _is_retryable_inline_error(exc) or attempt >= _DROP_INLINE_MAX_ATTEMPTS:
                        raise
                    retries += 1
                    log.warning(
                        "drop-orphan-inline-tables: batch after %s failed (attempt %d/%d, sqlstate=%s); retrying",
                        after,
                        attempt,
                        _DROP_INLINE_MAX_ATTEMPTS,
                        exc.sqlstate,
                    )
                    if exc.sqlstate == _DROP_INLINE_OUT_OF_SHARED_MEMORY:
                        # Retrying at the same size would hit the same wall, so
                        # shrink for the rest of the run (other retryable
                        # classes keep the size). The outer min() keeps this a
                        # shrink — an operator who asked for fewer rows than
                        # the floor keeps theirs.
                        halved = min(batch_size, max(_DROP_INLINE_MIN_BATCH_SIZE, batch_size // 2))
                        log.warning(
                            "drop-orphan-inline-tables: out of shared memory (53200): batch size %d -> %d "
                            "for the rest of the run (floor %d, fatal after attempt %d)",
                            batch_size,
                            halved,
                            _DROP_INLINE_MIN_BATCH_SIZE,
                            _DROP_INLINE_MAX_ATTEMPTS,
                        )
                        batch_size = halved
                    if deadline is not None and _monotonic() >= deadline:
                        # The backoff sleeps (up to ~30s each) are elapsed time
                        # too; do not spend budget we no longer have.
                        log.warning(
                            "drop-orphan-inline-tables: run budget reached while backing off from "
                            "sqlstate=%s; abandoning this batch instead of retrying",
                            exc.sqlstate,
                        )
                        break
                    time.sleep(min(2**attempt, 30) * (0.5 + random.random()))
            if res is None:  # gave up mid-retry on the budget
                budget_exhausted = True
                break
            if res.rows == 0:
                budget_exhausted = res.truncated
                break
            batches += 1
            clean_batches = clean_batches + 1 if attempt == 1 else 0
            if res.last_key is not None:
                after = res.last_key
            total.rows += res.rows
            total.dropped += res.dropped
            total.registry_deleted += res.registry_deleted
            total.missing += res.missing
            total.skipped_nonempty += res.skipped_nonempty
            total.skipped_invalid += res.skipped_invalid
            log.info(
                "drop-orphan-inline-tables: batch %d: selected=%d %s=%d already_missing=%d registry_deleted=%d "
                "skipped_nonempty=%d skipped_invalid_name=%d truncated=%s last_key=%s",
                batches,
                res.rows,
                "would_drop" if dry_run else "dropped",
                res.dropped,
                res.missing,
                res.registry_deleted,
                res.skipped_nonempty,
                res.skipped_invalid,
                res.truncated,
                after,
            )
            if res.truncated:
                budget_exhausted = True
                break
            if res.rows < batch_size:
                break
            if deadline is not None and _monotonic() >= deadline:
                budget_exhausted = True
                break
            if clean_batches >= _DROP_INLINE_REGROW_AFTER_BATCHES and batch_size < budget.batch_size:
                regrown = min(budget.batch_size, batch_size * 2)
                log.info(
                    "drop-orphan-inline-tables: %d clean batches: batch size %d -> %d (ceiling %d, the size "
                    "this run started with)",
                    clean_batches,
                    batch_size,
                    regrown,
                    budget.batch_size,
                )
                batch_size = regrown
                clean_batches = 0

        remaining = pg.execute(
            f"SELECT COUNT(*) FROM {PG_CATALOG_SCHEMA}.ducklake_inlined_data_tables idt "
            f"WHERE {_inline_orphan_predicate('idt')}"
        ).fetchone()[0]
    finally:
        if owned:
            with contextlib.suppress(Exception):
                pg.close()
        elif not dry_run:
            # The advisory lock is SESSION-scoped and the caller keeps the
            # session, so closing is not an option and letting go is not
            # optional: the next op on that connection would self-deadlock.
            with contextlib.suppress(Exception):
                pg.execute("SELECT pg_advisory_unlock_all()")

    skipped = total.skipped_nonempty + total.skipped_invalid
    log.info(
        "drop-orphan-inline-tables done: dry_run=%s batches=%d selected=%d %s=%d already_missing=%d "
        "registry_deleted=%d skipped_nonempty=%d skipped_invalid_name=%d skipped_share=%.1f%% retries=%d "
        "batch_size_start=%d batch_size_final=%d remaining_orphans=%d",
        dry_run,
        batches,
        total.rows,
        "would_drop" if dry_run else "dropped",
        total.dropped,
        total.missing,
        total.registry_deleted,
        total.skipped_nonempty,
        total.skipped_invalid,
        100.0 * skipped / total.rows if total.rows else 0.0,
        retries,
        budget.batch_size,
        batch_size,
        remaining,
    )
    if skipped and total.rows and skipped == total.rows:
        # Every row this run touched is stuck: the budget (and every future
        # run's) is being spent re-walking rows that will never drop.
        log.warning(
            "drop-orphan-inline-tables: all %d selected rows were skipped (non-empty or unexpected name); "
            "these are re-selected from the head of the registry by every run and never converge",
            total.rows,
        )
    if budget_exhausted:
        log.warning(
            "drop-orphan-inline-tables: budget_exhausted=true run_budget_s=%s batches=%d remaining_orphans=%d; "
            "stopping cleanly so the rest of the maintenance chain gets the advisory lock. The next run "
            "resumes from the orphan predicate (keyset paging, no saved cursor), so the backlog converges "
            "across cron ticks",
            run_budget_s,
            batches,
            remaining,
        )
    if not dry_run:
        gauges["dropped"].set(total.dropped)
        gauges["skipped_nonempty"].set(total.skipped_nonempty)
        gauges["remaining"].set(remaining)
        gauges["budget_exhausted"].set(1 if budget_exhausted else 0)
        if total.dropped:
            log.info(
                "drop-orphan-inline-tables: pg_class / pg_attribute / pg_type keep their dead tuples until "
                "autovacuum runs; plain autovacuum reuses that space for new rows. This tool never runs "
                "VACUUM FULL (it takes ACCESS EXCLUSIVE on the system catalogs). To shrink them on disk, run "
                "VACUUM FULL pg_catalog.pg_attribute (and pg_class, pg_type) manually in a quiet window."
            )


def _is_retryable_inline_error(exc: BaseException) -> bool:
    return getattr(exc, "sqlstate", None) in _DROP_INLINE_RETRYABLE_SQLSTATES


# ---------------------------------------------------------------------------
# sweep-landing-orphans: import files no catalog row references
# ---------------------------------------------------------------------------
# Import jobs upload files to a landing prefix under the data path and then
# register them with ducklake_add_data_files. A job that dies in between, or
# that uploads again on retry, leaves files the catalog never knew about, so no
# expiry or cleanup ever reaches them.
#
# `orphans` (ducklake_delete_orphaned_files) covers the whole data path. This
# op looks at the two landing layouts only and never lists anything else as a
# candidate:
#
#   <data_path>_ph_imports/<schema>/<table>/<uuid>/<job>/...
#   <data_path><schema>/<table>/_imports/<uuid>/<job>/...
#
# The order is what makes it safe: storage is listed BEFORE the catalog is
# read, so a file registered in between is seen as referenced. Every check that
# cannot be answered aborts the run without deleting.
#
# S3 goes through boto3, not DuckDB: DuckDB cannot return ETags or delete by
# key, and connect() locks its session down.

_LANDING_ROOT = "_ph_imports"
_LANDING_DIR = "_imports"
_LANDING_TAIL = r"[0-9a-fA-F]{8}-?(?:[0-9a-fA-F]{4}-?){3}[0-9a-fA-F]{12}/[^/]+/(?:[^/]+/)*[^/]+"
# A key relative to the data path; used with fullmatch().
_LANDING_KEY_RE = re.compile(
    rf"(?P<root>{_LANDING_ROOT}/[^/]+/[^/]+/{_LANDING_TAIL})|[^/]+/[^/]+/(?P<table>{_LANDING_DIR}/{_LANDING_TAIL})"
)
# The same shapes at the end of any catalog path, whatever comes before them.
_LANDING_REF_RE = re.compile(rf"(?:^|/)(?:{_LANDING_ROOT}/[^/]+/[^/]+|{_LANDING_DIR})/{_LANDING_TAIL}\Z")
# Every position where a landing suffix can start (zero-width, so the
# `_imports/` inside `_ph_imports/` counts too).
_LANDING_MARKER_RE = re.compile(rf"(?={_LANDING_ROOT}/|{_LANDING_DIR}/)")
# Files DuckLake names itself (data and delete files). Never a candidate.
_NATIVE_FILE_RE = re.compile(r"(?:^|/)ducklake-[^/]*\.parquet\Z")

_LANDING_SNAPSHOT_MARGIN = timedelta(hours=24)
_LANDING_MIN_AGE_HOURS = 72
_LANDING_MAX_DELETE_OBJECTS = 10_000
_LANDING_MAX_DELETE_BYTES = 100 * 1024**3
_LANDING_DELETE_BATCH = 1000  # the DeleteObjects limit
_LANDING_HEAD_WORKERS = 16
_LANDING_MANIFEST_TOOL = "sweep-landing-orphans"
_LANDING_MANIFEST_VERSION = 1
_LANDING_ABORT_REASONS = (
    "data_path",
    "lock",
    "snapshot",
    "self_check",
    "manifest",
    "cap",
    "delete",
    "live_missing",
    "error",
)


class _LandingAbort(RuntimeError):
    """A safety check failed. `reason` is the label on ducklake_landing_sweep_aborted."""

    def __init__(self, reason: str, message: str):
        super().__init__(f"sweep-landing-orphans: {message}")
        self.reason = reason


@dataclass(frozen=True, slots=True)
class _LandingObject:
    key: str
    size: int
    last_modified: datetime
    etag: str

    def same_version(self, etag: str, last_modified: datetime) -> bool:
        # Whole seconds: a listing can carry milliseconds, HeadObject never does.
        return self.etag == etag.strip('"') and int(self.last_modified.timestamp()) == int(last_modified.timestamp())


@dataclass
class _LandingState:
    """What the run knows about the lake, for the gauges. None until it has been measured."""

    objects: int | None = None
    # Unreferenced and older than the cutoff, by key. Shrinks as --apply deletes.
    unreferenced: dict[str, _LandingObject] | None = None


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _split_s3_uri(uri: str) -> tuple[str, str]:
    """`s3://bucket/key` -> (bucket, key)."""
    bucket, _, key = uri.removeprefix("s3://").partition("/")
    if not uri.startswith("s3://") or not bucket:
        raise ValueError(f"not an s3:// URI: {uri!r}")
    return bucket, key


def _landing_s3_client():
    """An S3 client from the DUCKDB_S3_* variables connect() reads, with the same credential rule."""
    # Imported here: no other maintenance op needs boto3.
    import boto3
    from botocore.config import Config

    key = os.environ.get("DUCKDB_S3_ACCESS_KEY_ID") or None
    secret = os.environ.get("DUCKDB_S3_SECRET_ACCESS_KEY") or None
    if bool(key) != bool(secret):
        raise RuntimeError("DUCKDB_S3_ACCESS_KEY_ID and DUCKDB_S3_SECRET_ACCESS_KEY must be set together")
    endpoint = os.environ.get("DUCKDB_S3_ENDPOINT") or None
    if endpoint and "://" not in endpoint:
        scheme = "http" if os.environ.get("DUCKDB_S3_USE_SSL", "true").lower() == "false" else "https"
        endpoint = f"{scheme}://{endpoint}"
    return boto3.client(
        "s3",
        region_name=os.environ.get("DUCKDB_S3_REGION") or "us-east-1",
        endpoint_url=endpoint,
        # Both None = boto3's own credential chain.
        aws_access_key_id=key,
        aws_secret_access_key=secret,
        config=Config(
            retries={"mode": "standard", "max_attempts": 5},
            max_pool_connections=_LANDING_HEAD_WORKERS,
            s3={"addressing_style": "path" if os.environ.get("DUCKDB_S3_URL_STYLE") == "path" else "virtual"},
        ),
    )


def _landing_suffix(relative_key: str) -> str | None:
    """The part of a landing key from its landing directory on, or None if the key is not a landing file.

    `relative_key` is relative to the data path.
    """
    m = _LANDING_KEY_RE.fullmatch(relative_key)
    if not m or _NATIVE_FILE_RE.search(relative_key) or not {".", ".."}.isdisjoint(relative_key.split("/")):
        return None
    return m["root"] or m["table"]


def _landing_suffixes(path: str) -> set[str]:
    """Every string a landing suffix must equal for `path` to end with it."""
    return {path[m.start() :] for m in _LANDING_MARKER_RE.finditer(path)}


def _landing_cutoff(now: datetime, min_age_hours: int, oldest_snapshot: datetime | None) -> datetime:
    """Only objects last modified before this may be deleted."""
    if oldest_snapshot is None:
        raise _LandingAbort("snapshot", "the catalog has no snapshot, so no safe cutoff exists; refusing to run")
    return min(now - timedelta(hours=min_age_hours), oldest_snapshot - _LANDING_SNAPSHOT_MARGIN)


def _s3_pages(s3, bucket: str, prefix: str, delimiter: str = ""):
    """Every ListObjectsV2 page under `prefix`."""
    request = {"Bucket": bucket, "Prefix": prefix}
    if delimiter:
        request["Delimiter"] = delimiter
    while True:
        page = s3.list_objects_v2(**request)
        yield page
        if not page.get("IsTruncated"):
            return
        request["ContinuationToken"] = page["NextContinuationToken"]


def _s3_children(s3, bucket: str, prefix: str) -> list[str]:
    """The "directories" directly under `prefix`, as full prefixes."""
    return [p["Prefix"] for page in _s3_pages(s3, bucket, prefix, "/") for p in page.get("CommonPrefixes", [])]


def _list_landing(s3, bucket: str, prefix: str) -> tuple[list[_LandingObject], int]:
    """Landing files under the data path, any age, and how many other objects the landing prefixes hold.

    `<schema>/<table>/` is walked with a delimiter, so table data is never listed.
    """
    root = f"{prefix}{_LANDING_ROOT}/"
    landing_prefixes = [root]
    for schema in _s3_children(s3, bucket, prefix):
        if schema != root:
            landing_prefixes += [f"{table}{_LANDING_DIR}/" for table in _s3_children(s3, bucket, schema)]
    found: list[_LandingObject] = []
    skipped = 0
    for landing_prefix in landing_prefixes:
        for page in _s3_pages(s3, bucket, landing_prefix):
            for o in page.get("Contents", []):
                if _landing_suffix(o["Key"].removeprefix(prefix)) is None:
                    skipped += 1
                else:
                    found.append(_LandingObject(o["Key"], o["Size"], o["LastModified"], o["ETag"].strip('"')))
    return found, skipped


def _landing_references(pg: psycopg.Connection, data_path: str, names: list[str] | None = None) -> set[str]:
    """Every catalog path that could name a landing file, as stored and resolved to absolute.

    All rows of ducklake_data_file and ducklake_delete_file, ended ones
    included, plus the deletion queue: ended rows are still read by time
    travel, and queued files belong to cleanup. The stored form is kept because
    a relative row whose table is gone does not resolve.

    `names` limits the result to paths with one of these file names.
    """
    s = PG_CATALOG_SCHEMA
    by_name = (
        "AND (reverse(split_part(reverse(path), '/', 1)) = ANY(%(names)s) "
        "  OR reverse(split_part(reverse(abs), '/', 1)) = ANY(%(names)s))"
        if names is not None
        else ""
    )
    rows = pg.execute(
        f"WITH dp AS (SELECT %(data_path)s::text AS data_path), {_table_paths_cte()}, "
        f"ref AS ("
        f"  SELECT d.path, CASE WHEN d.path_is_relative THEN tp.tpath || d.path ELSE d.path END AS abs "
        f"  FROM {s}.ducklake_data_file d LEFT JOIN tp USING (table_id) "
        f"  UNION ALL "
        f"  SELECT d.path, CASE WHEN d.path_is_relative THEN tp.tpath || d.path ELSE d.path END "
        f"  FROM {s}.ducklake_delete_file d LEFT JOIN tp USING (table_id) "
        f"  UNION ALL "
        f"  SELECT q.path, CASE WHEN q.path_is_relative THEN dp.data_path || q.path ELSE q.path END "
        f"  FROM {s}.ducklake_files_scheduled_for_deletion q, dp) "
        # `_imports/` is also the end of `_ph_imports/`, so one test covers both layouts.
        f"SELECT DISTINCT path, abs FROM ref "
        f"WHERE (strpos(path, %(marker)s) > 0 OR strpos(abs, %(marker)s) > 0) {by_name}",
        {"data_path": data_path, "marker": f"{_LANDING_DIR}/", "names": names},
    ).fetchall()
    return {path for row in rows for path in row if path}


def _unreferenced_landing(objects: list[_LandingObject], references: set[str], prefix: str) -> list[_LandingObject]:
    """The objects no reference names.

    A key counts as referenced when a catalog path ends with its landing
    suffix, not only when the paths are equal, so another spelling of the same
    location (scheme, bucket alias, unresolved relative path) still protects it.
    """
    protected = {suffix for path in references for suffix in _landing_suffixes(path)}
    return [o for o in objects if _landing_suffix(o.key.removeprefix(prefix)) not in protected]


def _check_landing_overlap(objects: list[_LandingObject], references: set[str], prefix: str) -> None:
    """Abort when the catalog names landing files and storage holds none of them.

    That means the two do not describe the same lake or the paths do not
    compare, and then every file looks unreferenced. Objects of any age count,
    so a lake whose landing files are all recent passes.
    """
    named = [p for p in references if _LANDING_REF_RE.search(p) and not _NATIVE_FILE_RE.search(p)]
    if not named:
        return
    listed = {_landing_suffix(o.key.removeprefix(prefix)) for o in objects}
    if all(listed.isdisjoint(_landing_suffixes(path)) for path in named):
        raise _LandingAbort(
            "self_check",
            f"the catalog references landing files ({len(named)} paths) but none of them is among the "
            f"{len(objects)} listed; refusing to treat any file as unreferenced",
        )


def _check_catalog_data_path(pg: psycopg.Connection, data_path: str) -> None:
    rows = pg.execute(
        f"SELECT value FROM {PG_CATALOG_SCHEMA}.ducklake_metadata WHERE key = 'data_path' AND scope IS NULL"
    ).fetchall()
    if len(rows) != 1 or not rows[0][0] or _as_directory(rows[0][0]) != data_path:
        raise _LandingAbort(
            "data_path", f"the catalog data_path is {[r[0] for r in rows]}, DUCKLAKE_DATA_PATH is {data_path!r}"
        )


def _check_manifest_target(target: str, data_path: str) -> None:
    """Refuse a manifest the lake itself could list, reference or clean up."""
    if "://" not in target:
        return  # a local file; the data path is always s3:// here
    try:
        _, key = _split_s3_uri(target)
    except ValueError as e:
        raise _LandingAbort("manifest", f"--manifest-out: {e}") from e
    if not {"", ".", ".."}.isdisjoint(key.split("/")):
        raise _LandingAbort("manifest", f"--manifest-out {target!r} is not a plain object key")
    if target.startswith(data_path):
        raise _LandingAbort("manifest", f"--manifest-out {target!r} is inside the data path {data_path!r}")


def _write_landing_manifest(
    s3, target: str, data_path: str, cutoff: datetime, now: datetime, objects: list[_LandingObject]
) -> str:
    """Write the manifest to a local path or s3:// URI; return the SHA-256 of its bytes."""
    manifest = {
        "tool": _LANDING_MANIFEST_TOOL,
        "manifest_version": _LANDING_MANIFEST_VERSION,
        "data_path": data_path,
        "cutoff": cutoff.isoformat(),
        "generated_at": now.isoformat(),
        "object_count": len(objects),
        "total_bytes": sum(o.size for o in objects),
        "objects": [
            {"key": o.key, "size": o.size, "last_modified": o.last_modified.isoformat(), "etag": o.etag}
            for o in objects
        ],
    }
    body = (json.dumps(manifest, indent=1) + "\n").encode()
    if "://" in target:
        bucket, key = _split_s3_uri(target)
        s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/json")
    else:
        # Atomic: a reader never sees half a manifest.
        tmp = Path(f"{target}.tmp")
        tmp.write_bytes(body)
        os.replace(tmp, target)
    return hashlib.sha256(body).hexdigest()


def _load_landing_manifest(s3, source: str, sha256: str, data_path: str) -> list[_LandingObject]:
    """Read a manifest this op wrote for this data path. Anything unexpected aborts.

    A manifest only narrows what is deleted, but its keys are still held to
    the landing layouts, so a hand-edited one cannot name another file.
    """
    if "://" in source:
        bucket, key = _split_s3_uri(source)
        body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    else:
        body = Path(source).read_bytes()
    actual = hashlib.sha256(body).hexdigest()
    if actual != sha256.strip().lower():
        raise _LandingAbort("manifest", f"{source!r} has SHA-256 {actual}, --manifest-sha256 is {sha256!r}")
    prefix = _split_s3_uri(data_path)[1]
    try:
        manifest = json.loads(body)
        header = (manifest["tool"], manifest["manifest_version"], manifest["data_path"])
        objects = [
            _LandingObject(str(o["key"]), int(o["size"]), datetime.fromisoformat(o["last_modified"]), str(o["etag"]))
            for o in manifest["objects"]
        ]
    except (ValueError, KeyError, TypeError) as e:
        raise _LandingAbort("manifest", f"{source!r} is not a valid manifest: {e!r}") from e
    if header != (_LANDING_MANIFEST_TOOL, _LANDING_MANIFEST_VERSION, data_path):
        raise _LandingAbort("manifest", f"{source!r} is for {header}, not for this tool version and {data_path!r}")
    for o in objects:
        if not o.key.startswith(prefix) or _landing_suffix(o.key.removeprefix(prefix)) is None:
            raise _LandingAbort("manifest", f"{source!r} names {o.key!r}, which is not a landing file")
        if o.last_modified.tzinfo is None:
            raise _LandingAbort("manifest", f"{source!r} has a last_modified without a time zone for {o.key!r}")
    return objects


def _s3_head(s3, bucket: str, key: str) -> dict | None:
    """HeadObject, or None if the object does not exist. Any other failure raises."""
    from botocore.exceptions import ClientError

    try:
        return s3.head_object(Bucket=bucket, Key=key)
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
            return None
        raise


def _head_landing_object(s3, bucket: str, expected: _LandingObject) -> str:
    """Compare the object with the version that was listed: "ok", "changed" or "missing"."""
    head = _s3_head(s3, bucket, expected.key)
    if head is None:
        return "missing"
    return "ok" if expected.same_version(head["ETag"], head["LastModified"]) else "changed"


def _delete_landing_batch(
    s3, pg: psycopg.Connection, bucket: str, prefix: str, data_path: str, batch: list[_LandingObject]
) -> dict[str, list[str]]:
    """Re-check one batch against storage and the catalog, then delete what still qualifies.

    Returns the batch's keys by outcome. The catalog check runs last, right
    before the delete, and on its own statement snapshot: the run's
    repeatable-read transaction cannot see files registered after it began.
    """
    with ThreadPoolExecutor(max_workers=_LANDING_HEAD_WORKERS) as pool:
        heads = list(pool.map(lambda o: _head_landing_object(s3, bucket, o), batch))
    unchanged = [o for o, head in zip(batch, heads, strict=True) if head == "ok"]
    names = sorted({o.key.rsplit("/", 1)[-1] for o in unchanged})
    doomed = _unreferenced_landing(unchanged, _landing_references(pg, data_path, names), prefix)
    keys = {o.key for o in doomed}
    outcome = {
        "deleted": [o.key for o in doomed],
        "referenced": [o.key for o in unchanged if o.key not in keys],
        "changed": [o.key for o, head in zip(batch, heads, strict=True) if head == "changed"],
        "missing": [o.key for o, head in zip(batch, heads, strict=True) if head == "missing"],
    }
    for why in ("referenced", "changed", "missing"):
        for key in outcome[why]:
            log.warning("sweep-landing-orphans: %s since it was listed, not deleted: %s", why, key)
    if doomed:
        response = s3.delete_objects(
            Bucket=bucket, Delete={"Objects": [{"Key": key} for key in outcome["deleted"]], "Quiet": True}
        )
        errors = response.get("Errors", [])
        if errors:
            raise _LandingAbort("delete", f"{len(errors)} of {len(doomed)} deletes failed; first: {errors[0]}")
    return outcome


def _live_landing_files(pg: psycopg.Connection, data_path: str) -> list[list[str]]:
    """The paths of every live data file in a landing layout, one list per file.

    A relative path gives one candidate per version of its table's path. An
    unresolved one stays as stored, so it counts as missing, not as checked.
    """
    rows = pg.execute(
        f"WITH dp AS (SELECT %(data_path)s::text AS data_path), {_table_paths_cte()}, "
        f"live AS (SELECT d.data_file_id, "
        f"  COALESCE(CASE WHEN d.path_is_relative THEN tp.tpath || d.path ELSE d.path END, d.path) AS path "
        f"  FROM {PG_CATALOG_SCHEMA}.ducklake_data_file d LEFT JOIN tp USING (table_id) "
        f"  WHERE d.end_snapshot IS NULL) "
        f"SELECT array_agg(DISTINCT path) FROM live WHERE strpos(path, %(marker)s) > 0 GROUP BY data_file_id",
        {"data_path": data_path, "marker": f"{_LANDING_DIR}/"},
    ).fetchall()
    return [paths for (paths,) in rows if any(_LANDING_REF_RE.search(p) for p in paths)]


def _verify_live_landing_files(
    s3, pg: psycopg.Connection, bucket: str, prefix: str, data_path: str, candidates: set[str]
) -> None:
    """Abort if storage lacks a landing file that a live catalog row needs.

    Runs right after the deletes: a table nobody queries would otherwise hide a
    lost file for as long as nobody reads it. The catalog is read before the
    listing, because files are uploaded before they are registered.
    """
    live = _live_landing_files(pg, data_path)
    present = {o.key for o in _list_landing(s3, bucket, prefix)[0]}
    uri = f"s3://{bucket}/"

    def lost(paths: list[str]) -> bool:
        return all(not p.startswith(uri) or _s3_head(s3, bucket, p.removeprefix(uri)) is None for p in paths)

    # The listing leaves out some names (ducklake-*.parquet), so what it does not show is asked for by key.
    unlisted = [paths for paths in live if present.isdisjoint(p.removeprefix(uri) for p in paths)]
    with ThreadPoolExecutor(max_workers=_LANDING_HEAD_WORKERS) as pool:
        verdicts = list(pool.map(lost, unlisted))
    missing = sorted(
        {p.removeprefix(uri) for paths, gone in zip(unlisted, verdicts, strict=True) if gone for p in paths}
    )
    for key in missing:
        log.error(
            "sweep-landing-orphans: live data file is missing from storage (selected for deletion by this run: %s): %s",
            key in candidates,
            key,
        )
    if missing:
        raise _LandingAbort(
            "live_missing", f"{len(missing)} live landing file(s) are missing from storage; first: {missing[0]}"
        )
    log.info("sweep-landing-orphans: all %d live landing files are in storage", len(live))


def _lock_landing_sweep(conn: duckdb.DuckDBPyConnection) -> None:
    try:
        _acquire_advisory_lock(conn)
    except RuntimeError as e:
        raise _LandingAbort("lock", str(e)) from e


def sweep_landing_orphans(conn: duckdb.DuckDBPyConnection, args: argparse.Namespace, state: _LandingState) -> None:
    """Report landing files no catalog row references; with --apply, delete them.

    With --from-manifest the run deletes the files that are in the manifest AND
    still qualify now, so a manifest can only narrow a run, never widen it.
    """
    data_path = _as_directory(_require("DUCKLAKE_DATA_PATH"))
    try:
        bucket, prefix = _split_s3_uri(data_path)
    except ValueError as e:
        raise _LandingAbort("data_path", f"DUCKLAKE_DATA_PATH: {e}") from e
    now = _utcnow()
    manifest_out = args.manifest_out or f"{tempfile.gettempdir()}/landing-orphans-{now:%Y%m%dT%H%M%SZ}.json"
    _check_manifest_target(manifest_out, data_path)
    s3 = _landing_s3_client()
    approved = (
        _load_landing_manifest(s3, args.from_manifest, args.manifest_sha256, data_path) if args.from_manifest else None
    )

    if args.apply:
        _lock_landing_sweep(conn)
    with _pg_direct_connect("millpond-sweep-landing-orphans") as pg:
        _check_catalog_data_path(pg, data_path)
        listed, skipped = _list_landing(s3, bucket, prefix)
        with pg.transaction():
            pg.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            oldest = pg.execute(
                f"SELECT MIN(snapshot_time)::timestamptz FROM {PG_CATALOG_SCHEMA}.ducklake_snapshot"
            ).fetchone()[0]
            references = _landing_references(pg, data_path)
        cutoff = _landing_cutoff(now, args.min_age_hours, oldest)
        _check_landing_overlap(listed, references, prefix)
        unreferenced = _unreferenced_landing(listed, references, prefix)
        candidates = sorted((o for o in unreferenced if o.last_modified < cutoff), key=lambda o: o.key)
        state.objects = len(listed)
        state.unreferenced = {o.key: o for o in candidates}
        log.info(
            "sweep-landing-orphans: cutoff=%s oldest_snapshot=%s landing_objects=%d referenced=%d too_recent=%d "
            "unreferenced=%d unreferenced_bytes=%d skipped_other_keys=%d (apply=%s)",
            cutoff.isoformat(),
            oldest.isoformat(),
            len(listed),
            len(listed) - len(unreferenced),
            len(unreferenced) - len(candidates),
            len(candidates),
            sum(o.size for o in candidates),
            skipped,
            args.apply,
        )

        if approved is not None:
            stale = [
                o.key
                for o in approved
                if o.key not in state.unreferenced
                or not o.same_version(state.unreferenced[o.key].etag, state.unreferenced[o.key].last_modified)
            ]
            for key in stale:
                log.warning("sweep-landing-orphans: in the manifest but no longer qualifies, not deleted: %s", key)
            keep = {o.key for o in approved}.difference(stale)
            candidates = [o for o in candidates if o.key in keep]

        total_bytes = sum(o.size for o in candidates)
        over_cap = len(candidates) > args.max_delete_objects or total_bytes > args.max_delete_bytes
        cap_message = (
            f"{len(candidates)} objects / {total_bytes} bytes exceed --max-delete-objects {args.max_delete_objects} "
            f"or --max-delete-bytes {args.max_delete_bytes}"
        )
        if args.from_manifest:
            print(f"manifest={args.from_manifest} objects={len(candidates)} bytes={total_bytes}")
        else:
            digest = _write_landing_manifest(s3, manifest_out, data_path, cutoff, now, candidates)
            print(f"manifest={manifest_out} sha256={digest} objects={len(candidates)} bytes={total_bytes}")
        if not args.apply:
            if over_cap:
                log.warning("sweep-landing-orphans: --apply would refuse: %s", cap_message)
            return
        if over_cap:
            raise _LandingAbort("cap", f"{cap_message}; nothing deleted")

        totals = dict.fromkeys(("deleted", "referenced", "changed", "missing"), 0)
        try:
            for start in range(0, len(candidates), _LANDING_DELETE_BATCH):
                # Per batch, because a dropped session loses the lock silently.
                _lock_landing_sweep(conn)
                batch = candidates[start : start + _LANDING_DELETE_BATCH]
                outcome = _delete_landing_batch(s3, pg, bucket, prefix, data_path, batch)
                for why, keys in outcome.items():
                    totals[why] += len(keys)
                # Whatever the outcome, none of the batch is an old unreferenced file any more.
                for o in batch:
                    del state.unreferenced[o.key]
                state.objects -= len(outcome["deleted"]) + len(outcome["missing"])
                log.info("sweep-landing-orphans: %d/%d checked, %s", start + len(batch), len(candidates), totals)
        finally:
            # Also after a failed batch: the ones before it are already deleted.
            _verify_live_landing_files(s3, pg, bucket, prefix, data_path, {o.key for o in candidates})
        log.info("sweep-landing-orphans: done, %s", " ".join(f"{why}={n}" for why, n in totals.items()))


def _export_landing_gauges(registry: CollectorRegistry, state: _LandingState, abort_reason: str | None) -> None:
    """Register the sweep's gauges at the end of its run, only those with a real value.

    A registered gauge without labels always exports a sample. Registering
    these up front would push zeros over the last run's values at the start of
    every run, and from every other command.
    """
    aborted = Gauge(
        "ducklake_landing_sweep_aborted",
        "1 for the reason the last sweep-landing-orphans run aborted, else 0",
        ["reason"],
        registry=registry,
    )
    # Every reason, every run: the pushgateway keeps the last value.
    for reason in _LANDING_ABORT_REASONS:
        aborted.labels(reason=reason).set(1 if reason == abort_reason else 0)

    def export(name: str, description: str, value: float) -> None:
        Gauge(name, description, registry=registry).set(value)

    if state.unreferenced is not None:
        old = state.unreferenced.values()
        now = _utcnow()
        export("ducklake_landing_objects", "Import landing files in storage", state.objects)
        export(
            "ducklake_landing_unreferenced_objects",
            "Landing files older than the sweep cutoff that no catalog row references",
            len(old),
        )
        export("ducklake_landing_unreferenced_bytes", "Total size of those files", sum(o.size for o in old))
        export(
            "ducklake_landing_unreferenced_oldest_age_seconds",
            "Age of the oldest of those files; 0 when there are none",
            max(((now - o.last_modified).total_seconds() for o in old), default=0),
        )
    if abort_reason is None:
        export(
            "ducklake_landing_sweep_last_success_timestamp",
            "Unix timestamp of the last sweep-landing-orphans run that completed, dry run or not",
            time.time(),
        )


# ---------------------------------------------------------------------------
# Catalog pre-flight
#
# Runs on a direct libpq connection before DuckDB attaches the catalog. DuckLake
# runs some catalog values as SQL and uses others as object keys, so they are
# checked before it reads them. connect()'s lockdown is the second layer: it
# bounds what gets past these checks, or changes after them.
#
# Two outcomes, on purpose:
#   * A bad table name, sort expression or file path raises
#     CatalogViolationError. The run exits non-zero and does nothing.
#   * A bad deletion-queue row is removed and the run continues. One such row
#     would otherwise abort every cleanup.
# ---------------------------------------------------------------------------


class CatalogViolationError(RuntimeError):
    """The catalog holds a value DuckLake maintenance must not act on."""


# A sort key DuckLake can store for a plain column: bare, or double-quoted when
# the name needs it. Anything else is an expression. Used with fullmatch().
_SORT_COLUMN_RE = re.compile(r'[A-Za-z_][A-Za-z0-9_]*|"(?:[^"]|"")+"')
_PREFLIGHT_SAMPLE = 5
_PREFLIGHT_CHECKS = ("inlined_table_name", "sort_expression", "table_path", "data_file_path", "delete_file_path")


def _invalid_inline_tables(rows: list[tuple]) -> list[str]:
    """Registry rows (table_id, table_name) whose name is not the one DuckLake gives that table."""
    return [
        f"table_id={table_id} table_name={table_name!r}"
        for table_id, table_name in rows
        if not isinstance(table_name, str)
        or not _INLINE_TABLE_NAME_RE.fullmatch(table_name)
        or not table_name.startswith(f"ducklake_inlined_data_{table_id}_")
    ]


def _invalid_sort_expressions(rows: list[tuple]) -> list[str]:
    """Sort rows (table_id, expression) that are not a plain column name."""
    return [
        f"table_id={table_id} expression={expression!r}"
        for table_id, expression in rows
        if not isinstance(expression, str) or not _SORT_COLUMN_RE.fullmatch(expression)
    ]


def _unsafe_path_sql(path: str, is_relative: str = "false") -> str:
    """Postgres predicate: the path leaves %(data_path)s.

    An absolute path must start with the data path. No path, relative or not,
    may hold a `..` segment or a `?`: DuckDB's allowed_directories check does
    not stop either on S3, and httpfs reads the part after `?` as connection
    parameters (`?s3_endpoint=...` sends the request to another host). DuckLake
    writes neither.
    """
    return (
        f"(({is_relative} IS NOT TRUE AND NOT starts_with({path}, %(data_path)s)) "
        f"OR {path} ~ '(^|/)\\.\\.(/|$)' OR strpos({path}, '?') > 0)"
    )


def _count_and_sample(pg: psycopg.Connection, sql: str, data_path: str) -> tuple[int, list[str]]:
    """Run a `SELECT COUNT(*) OVER (), <path>` query; return the count and the sampled paths."""
    rows = pg.execute(f"{sql} LIMIT {_PREFLIGHT_SAMPLE}", {"data_path": data_path}).fetchall()
    return (rows[0][0], [repr(path) for _, path in rows]) if rows else (0, [])


def _catalog_violations(pg: psycopg.Connection, data_path: str, present: set[str]) -> dict[str, tuple[int, list[str]]]:
    """Every pre-flight check -> (violations, sample). `present` names the catalog tables that exist."""
    s = PG_CATALOG_SCHEMA
    found: dict[str, tuple[int, list[str]]] = dict.fromkeys(_PREFLIGHT_CHECKS, (0, []))

    if "ducklake_inlined_data_tables" in present:
        rows = pg.execute(f"SELECT table_id, table_name FROM {s}.ducklake_inlined_data_tables").fetchall()
        bad = _invalid_inline_tables(rows)
        found["inlined_table_name"] = (len(bad), bad[:_PREFLIGHT_SAMPLE])

    if {"ducklake_sort_info", "ducklake_sort_expression", "ducklake_snapshot"} <= present:
        # The same join and liveness rule as DuckLake's own query: sort_id only,
        # and an end_snapshot the catalog has not reached yet is still live.
        rows = pg.execute(
            f"SELECT i.table_id, e.expression FROM {s}.ducklake_sort_info i "
            f"JOIN {s}.ducklake_sort_expression e USING (sort_id) "
            f"WHERE i.end_snapshot IS NULL "
            f"  OR i.end_snapshot > (SELECT COALESCE(MAX(snapshot_id), -1) FROM {s}.ducklake_snapshot)"
        ).fetchall()
        bad = _invalid_sort_expressions(rows)
        found["sort_expression"] = (len(bad), bad[:_PREFLIGHT_SAMPLE])

    # A relative file path is resolved against its table's path, so the table
    # paths are checked once here and the file checks need no join.
    if {"ducklake_table", "ducklake_schema"} <= present:
        found["table_path"] = _count_and_sample(
            pg,
            f"WITH dp AS (SELECT %(data_path)s::text AS data_path), {_table_paths_cte()} "
            f"SELECT COUNT(*) OVER (), tpath FROM tp WHERE {_unsafe_path_sql('tpath')}",
            data_path,
        )
    for check, table in (("data_file_path", "ducklake_data_file"), ("delete_file_path", "ducklake_delete_file")):
        if table in present:
            found[check] = _count_and_sample(
                pg,
                f"SELECT COUNT(*) OVER (), path FROM {s}.{table} WHERE {_unsafe_path_sql('path', 'path_is_relative')}",
                data_path,
            )
    return found


def _strip_unsafe_queue_rows(pg: psycopg.Connection, data_path: str, read_only: bool) -> int:
    """Remove deletion-queue rows whose path leaves the data path. Returns how many matched."""
    queue = f"{PG_CATALOG_SCHEMA}.ducklake_files_scheduled_for_deletion"
    unsafe = _unsafe_path_sql("path", "path_is_relative")
    count, sample = _count_and_sample(pg, f"SELECT COUNT(*) OVER (), path FROM {queue} WHERE {unsafe}", data_path)
    if not count:
        return 0
    log.error(
        "pre-flight: %d row(s) in the deletion queue point outside the data path and will NOT be deleted from "
        "storage (read_only=%s); first %d: %s",
        count,
        read_only,
        _PREFLIGHT_SAMPLE,
        ", ".join(sample),
    )
    if read_only:
        return count
    with conn_transaction(pg) as cur:
        if not cur.execute(f"SELECT pg_try_advisory_xact_lock({ADVISORY_LOCK_KEY_SQL})").fetchone()[0]:
            # Another maintenance run may be working through the queue. Leaving
            # the rows is safe: every command that deletes files needs this
            # lock too, and the lockdown refuses paths outside the data path.
            log.warning("pre-flight: another maintenance session holds the advisory lock; queue rows left in place")
            return count
        removed = cur.execute(f"DELETE FROM {queue} WHERE {unsafe}", {"data_path": data_path}).rowcount
    log.info("pre-flight: removed %d deletion-queue row(s)", removed)
    return count


def preflight_catalog(operation: str, read_only: bool, gauges: dict) -> None:
    """Check the catalog before DuckDB attaches it; raise CatalogViolationError if it is not safe to.

    read_only (dry runs, find-orphans) reports unsafe queue rows without
    removing them. Violations are never repaired: they need a person.
    """
    # The configured path, not the catalog's own data_path value.
    data_path = _as_directory(_require("DUCKLAKE_DATA_PATH"))
    with _pg_direct_connect("millpond-maintenance-preflight") as pg:
        # A new catalog has no tables yet and an old one lacks the sort tables.
        present = {
            name
            for (name,) in pg.execute(
                "SELECT c.relname::text FROM pg_catalog.pg_class c "
                "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = %s AND c.relname = ANY(%s::name[])",
                (
                    PG_CATALOG_SCHEMA,
                    [
                        "ducklake_inlined_data_tables",
                        "ducklake_sort_info",
                        "ducklake_sort_expression",
                        "ducklake_snapshot",
                        "ducklake_table",
                        "ducklake_schema",
                        "ducklake_data_file",
                        "ducklake_delete_file",
                        "ducklake_files_scheduled_for_deletion",
                    ],
                ),
            )
        }
        violations = _catalog_violations(pg, data_path, present)
        # Zeros too: the pushgateway keeps the last value, so a clean run has
        # to clear the alert.
        for check, (count, sample) in violations.items():
            gauges["violations"].labels(operation=operation, check=check).set(count)
            if count:
                log.error(
                    "pre-flight: %d %s violation(s); first %d: %s", count, check, _PREFLIGHT_SAMPLE, ", ".join(sample)
                )
        failed = [f"{check}={count}" for check, (count, _) in violations.items() if count]
        if failed:
            raise CatalogViolationError(f"catalog pre-flight failed ({', '.join(failed)}); refusing to run {operation}")

        if "ducklake_files_scheduled_for_deletion" in present:
            stripped = _strip_unsafe_queue_rows(pg, data_path, read_only)
            gauges["queue_rows"].labels(operation=operation).set(stripped)


_DIRECT_PG_COMMANDS = frozenset({"drop-partitions", "list-droppable-partitions", "drop-orphan-inline-tables"})


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="DuckLake maintenance operations",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--verbose", action="store_true", help="Debug logging")
    parser.add_argument(
        "--debug",
        action="store_true",
        help="Enable DuckDB HTTP + postgres query debug logging (high overhead; off by default)",
    )

    sub = parser.add_subparsers(dest="command", required=True)

    # expire
    p = sub.add_parser("expire", help="Expire snapshots older than N days")
    p.add_argument("--days", type=int, default=7)
    p.add_argument("--dry-run", action="store_true")

    # expire-snapshots (postgres-native, no DuckDB memory overhead)
    p = sub.add_parser(
        "expire-snapshots",
        help="Postgres-native snapshot expiry (avoids ducklake_expire_snapshots OOM)",
    )
    p.add_argument("--days", type=int, default=7, help="Expire snapshots older than N days (default 7)")
    p.add_argument(
        "--batch-size",
        type=_positive_int,
        default=1000,
        help="Snapshot IDs to process per iteration (default 1000)",
    )
    p.add_argument(
        "--num-batches",
        type=_positive_int,
        default=None,
        help="Stop after processing this many batches (default: unlimited)",
    )
    p.add_argument("--dry-run", action="store_true", help="Report counts without making changes")

    # cleanup
    p = sub.add_parser("cleanup", help="Delete files scheduled for deletion")
    p.add_argument("--days", type=int, default=1)
    p.add_argument("--dry-run", action="store_true")

    # cleanup-all
    # No --dry-run on purpose: there is no preview form of cleanup_all =>
    # true, and silently accepting the flag (old behavior) made operators
    # believe they had previewed something. Use cleanup-dry-run (age-gated
    # subset) or fsck-dry-run instead.
    sub.add_parser(
        "cleanup-all",
        help="Delete all scheduled files (no dry-run; see cleanup-dry-run / fsck-dry-run)",
        description=(
            "Delete ALL files scheduled for deletion regardless of age. There is no dry-run "
            "mode: ducklake_cleanup_old_files with cleanup_all => true has no preview form. "
            "Preview the age-gated subset with `cleanup --dry-run`, or the full maintenance "
            "pipeline with `fsck --dry-run`."
        ),
    )

    # dedup-deletions
    p = sub.add_parser(
        "dedup-deletions",
        help="Drop duplicate rows from ducklake_files_scheduled_for_deletion (workaround for DuckLake bug c5)",
    )
    p.add_argument("--dry-run", action="store_true")

    # purge-orphan-stats
    p = sub.add_parser(
        "purge-orphan-stats",
        help="Delete global-stats rows for dropped tables (commit-path tax; see ducklake_stats_rows_orphaned metric)",
    )
    p.add_argument("--dry-run", action="store_true")

    # REMOVE-WHEN: upstream-ducklake-fix-deployed
    # repair-partition-values (one-shot per customer; remove with the upstream DuckLake source fix)
    p = sub.add_parser(
        "repair-partition-values",
        help="Repair ducklake_file_partition_value rows wrecked by the ducklake_add_data_files bug",
    )
    p.add_argument("--dry-run", action="store_true")

    # find-orphans
    sub.add_parser(
        "find-orphans",
        help="List ducklake_files_scheduled_for_deletion rows whose S3 key no longer exists",
    )

    # heal-orphans
    p = sub.add_parser(
        "heal-orphans",
        help="Delete catalog rows whose S3 key no longer exists (gated; see B1/B3 safety checks)",
    )
    p.add_argument("--dry-run", action="store_true")

    # cleanup-all-safe
    p = sub.add_parser(
        "cleanup-all-safe",
        help="Orchestrator: dedup + heal-orphans + cleanup-all in a loop until cleanup-all exits clean",
    )
    p.add_argument(
        "--max-iterations",
        type=_positive_int,
        default=10,
        help="Maximum dedup/heal/cleanup-all iterations before giving up (default 10)",
    )

    # fsck
    p = sub.add_parser(
        "fsck",
        help="cleanup-all-safe + ducklake_delete_orphaned_files (catalog-healthy end-to-end recipe)",
    )
    p.add_argument("--dry-run", action="store_true")
    p.add_argument(
        "--max-iterations",
        type=_positive_int,
        default=10,
        help="Maximum cleanup-all-safe iterations before giving up (default 10)",
    )

    # orphans
    p = sub.add_parser("orphans", help="Delete orphaned S3 files")
    p.add_argument("--dry-run", action="store_true")

    # maintain
    p = sub.add_parser("maintain", help="Full maintenance (expire + cleanup)")
    p.add_argument("--days", type=int, default=7)
    p.add_argument("--dry-run", action="store_true")

    # ensure-sort-keys
    p = sub.add_parser(
        "ensure-sort-keys",
        help="Apply the canonical DuckLake sort keys (SORT_KEYS) idempotently",
        description=(
            "Apply the canonical sort keys so new writes and compaction outputs are "
            "sorted by the tenant column (tight parquet row-group stats -> ClickHouse "
            "row-group pruning on team_id filters). Idempotent; safe to run every pass."
        ),
    )
    p.add_argument("--dry-run", action="store_true")

    # checkpoint
    sub.add_parser("checkpoint", help="CHECKPOINT (merge + expire + cleanup)")

    # compact
    p = sub.add_parser("compact", help="Tiered compaction (merge small files into larger ones)")
    p.add_argument("--tier", type=int, choices=[1, 2, 3], required=True)
    p.add_argument("--table", default="", help="Limit to one table; empty = catalog-wide")
    p.add_argument("--dry-run", action="store_true")
    # Defaults are env-overridable so the K8s CronJob (which runs the bare
    # `just compact-all-tiers` recipe with no CLI args) can be tuned per
    # environment from chart values without an image rebuild.
    p.add_argument(
        "--threads",
        type=_positive_int,
        default=_positive_int(os.environ.get("COMPACTION_THREADS", "2")),
        help="DuckDB threads during the merge (default $COMPACTION_THREADS or 2; raise cautiously, see bug c8)",
    )
    p.add_argument(
        "--memory-limit",
        default=os.environ.get("COMPACTION_MEMORY_LIMIT", "4GB"),
        help="DuckDB memory_limit during the merge (default $COMPACTION_MEMORY_LIMIT or 4GB)",
    )
    p.add_argument(
        "--max-compacted-files",
        type=_positive_int,
        # Fallback matches the justfile's exported default: a direct python
        # invocation must not be 1250x more aggressive than `just compact-*`.
        default=_positive_int(os.environ.get("COMPACTION_MAX_FILES", "80")),
        help="Cap on INPUT files merged per run (default $COMPACTION_MAX_FILES or 80)",
    )
    p.add_argument(
        "--max-outputs-per-call",
        type=_positive_int,
        default=(
            _positive_int(os.environ["COMPACTION_MAX_OUTPUTS_PER_CALL"])
            if os.environ.get("COMPACTION_MAX_OUTPUTS_PER_CALL")
            else None
        ),
        help=(
            "Cap OUTPUT files per merge CALL/transaction (txn size ~ this x "
            "target_file_size) and re-call each table until its grant is "
            "consumed. Unset = legacy single-call-per-table behavior. "
            "(default $COMPACTION_MAX_OUTPUTS_PER_CALL or unset)"
        ),
    )

    # compact-probe
    p = sub.add_parser("compact-probe", help="Probe: merge a few adjacent files in one table")
    p.add_argument("--table", required=True)
    p.add_argument("--max-compacted-files", type=_positive_int, default=2)

    # list-droppable-partitions (read-only; direct libpq, no duckdb lifecycle)
    p = sub.add_parser(
        "list-droppable-partitions",
        help="Enumerate droppable partition leaves below the cutoff (read-only), emit a JSON manifest",
    )
    p.add_argument("--table", required=True, help="schema.table (e.g. main.events_nrt); bare table_id refused")
    p.add_argument("--cutoff", default="", help="ISO 8601; partitions strictly older are droppable")
    p.add_argument("--retention-days", type=_positive_int, default=None, help="Alternative to --cutoff: now - N days")
    p.add_argument(
        "--max-files",
        type=_positive_int,
        default=_positive_int(os.environ.get("DROP_PARTITIONS_MAX_FILES", "10000")),
        help="Per-leaf sanity ceiling; oversized leaves are marked and the drop aborts on them",
    )
    p.add_argument(
        "--max-rot",
        type=int,
        default=int(os.environ.get("DROP_PARTITIONS_MAX_ROT", "0")),
        help="Tolerated fpv-rot file count before the run aborts (default 0 = any rot aborts)",
    )
    p.add_argument("--force-young-cutoff", action="store_true", help="Allow cutoffs younger than 7 days")
    p.add_argument("--out", default="", help="Manifest output path (default: stdout)")
    p.add_argument(
        "--with-file-ids",
        action="store_true",
        help="Embed per-leaf file-id lists in the manifest (audit detail; large at campaign scale)",
    )

    # drop-partitions (direct libpq, no duckdb lifecycle; dry-run default)
    p = sub.add_parser(
        "drop-partitions",
        help="Drop partition leaves via forged engine commits (dry-run unless --execute)",
    )
    p.add_argument("--table", required=True, help="schema.table (e.g. main.events_nrt); bare table_id refused")
    p.add_argument(
        "--partition",
        default="",
        help="One fully-resolved leaf tuple, e.g. team_id=2,year=2026,month=8,day=1,hour=13",
    )
    p.add_argument(
        "--manifest", default="", help="list-droppable-partitions JSON manifest; loops its leaves oldest-first"
    )
    p.add_argument("--cutoff", default="", help="ISO 8601 (--partition mode only; manifest mode uses the manifest's)")
    p.add_argument("--retention-days", type=_positive_int, default=None, help="Alternative to --cutoff: now - N days")
    p.add_argument("--execute", action="store_true", help="Actually write (default: dry-run)")
    p.add_argument(
        "--max-files",
        type=_positive_int,
        default=_positive_int(os.environ.get("DROP_PARTITIONS_MAX_FILES", "10000")),
        help="Per-leaf sanity ceiling (abort on a pathological leaf)",
    )
    p.add_argument(
        "--no-viaduck-guard",
        action="store_true",
        help="Drop without the viaduck cursor guard; prints the lag numbers it overrides",
    )
    p.add_argument("--viaduck-state-schema", default=os.environ.get("VIADUCK_STATE_SCHEMA", "viaduck"))
    p.add_argument("--viaduck-state-table", default=os.environ.get("VIADUCK_STATE_TABLE", "viaduck_state"))
    p.add_argument("--force-young-cutoff", action="store_true", help="Allow cutoffs younger than 7 days")
    p.add_argument(
        "--pace-ms",
        type=_nonneg_int,
        default=_nonneg_int(os.environ.get("DROP_PARTITIONS_PACE_MS", "250")),
        help="Sleep between leaf drops so expire/cleanup crons interleave",
    )
    p.add_argument(
        "--max-seconds",
        type=_positive_int,
        default=_positive_int(os.environ.get("DROP_PARTITIONS_MAX_SECONDS", "3300")),
        help="Wall-clock budget per invocation",
    )
    p.add_argument(
        "--campaign", default=os.environ.get("CAMPAIGN", ""), help="Campaign id embedded in the commit message"
    )

    # drop-orphan-inline-tables (direct libpq, no duckdb lifecycle — must work
    # when the DuckLake ATTACH itself cannot complete)
    p = sub.add_parser(
        "drop-orphan-inline-tables",
        help="Drop inlined-data tables (and registry rows) of DuckLake tables no retained snapshot can reach",
    )
    p.add_argument(
        "--batch-size",
        type=_positive_int,
        default=_DROP_INLINE_DEFAULT_BATCH_SIZE,
        help=(
            f"Upper bound on orphaned registry rows per transaction (default "
            f"{_DROP_INLINE_DEFAULT_BATCH_SIZE}, absolute max {_DROP_INLINE_MAX_BATCH_SIZE}, which is what "
            "governs an RDS-sized server). The effective size is derived from the server at run time: a "
            "quarter of max_locks_per_transaction * (max_connections + max_prepared_transactions), divided "
            f"by the {_DROP_INLINE_ENTRIES_PER_DROP} shared lock-table entries each DROP of an inlined "
            "table holds until commit (measured) — a stock server caps at 320. A lower value than "
            "requested is used and logged. SQLSTATE 53200 ('out of shared memory') is retried with the "
            f"size halved for the rest of the run, which within ONE batch means at most "
            f"{_DROP_INLINE_MAX_ATTEMPTS} attempts (500/250/125/62/31) and then a FATAL exit — a lock "
            f"table still full after that is a catalog problem a cron must not paper over. The "
            f"{_DROP_INLINE_MIN_BATCH_SIZE}-row floor and the re-growth after "
            f"{_DROP_INLINE_REGROW_AFTER_BATCHES} clean batches apply across batches"
        ),
    )
    p.add_argument(
        "--max-batches",
        type=_positive_int,
        default=None,
        help="Stop after this many batches (default: until no orphans remain)",
    )
    p.add_argument(
        "--run-budget-s",
        type=_positive_float,
        default=None,
        help=(
            "Wall-clock budget in seconds (default: unbounded; pass 'inf' to say unbounded "
            "explicitly, e.g. from a wrapper that always sets the flag). Enforced between batches AND "
            "inside one: the row in flight finishes, its registry rows commit, and the run stops cleanly "
            "and exits 0. Bounds how long the maintenance advisory lock is held in a recipe chain. The "
            "next run resumes from the orphan predicate (keyset paging, no saved cursor), so a budgeted "
            "backlog of DROPPABLE rows converges across runs; rows skipped as non-empty or oddly named "
            "are re-walked every run and never converge"
        ),
    )
    p.add_argument("--dry-run", action="store_true", help="Report counts and walk the batches without DDL/DML")

    # sweep-landing-orphans (dry-run unless --apply)
    p = sub.add_parser(
        "sweep-landing-orphans",
        help="Report import landing files no catalog row references; --apply deletes them",
    )
    p.add_argument(
        "--min-age-hours",
        type=_positive_int,
        default=_LANDING_MIN_AGE_HOURS,
        help=(
            f"Only files last modified more than this many hours ago (default {_LANDING_MIN_AGE_HOURS}). Files "
            "newer than 24h before the oldest retained snapshot are always kept, whatever this says"
        ),
    )
    p.add_argument(
        "--apply",
        action="store_true",
        help="Delete (default: dry-run). Needs --manifest-out or --from-manifest",
    )
    p.add_argument(
        "--max-delete-objects",
        type=_positive_int,
        default=_LANDING_MAX_DELETE_OBJECTS,
        help=f"--apply deletes nothing if there are more files than this (default {_LANDING_MAX_DELETE_OBJECTS})",
    )
    p.add_argument(
        "--max-delete-bytes",
        type=_positive_int,
        default=_LANDING_MAX_DELETE_BYTES,
        help=f"--apply deletes nothing if the files total more than this (default {_LANDING_MAX_DELETE_BYTES})",
    )
    p.add_argument(
        "--manifest-out",
        default="",
        help=(
            "Where to write the JSON list of files: a local path or s3:// URI outside DUCKLAKE_DATA_PATH "
            "(dry-run default: a file in the temp directory)"
        ),
    )
    p.add_argument(
        "--from-manifest",
        default="",
        help="With --apply: delete only files in this manifest (local path or s3:// URI) that still qualify",
    )
    p.add_argument("--manifest-sha256", default="", help="Expected SHA-256 of the --from-manifest file")

    return parser


def _push(registry: CollectorRegistry, pushgateway: str) -> None:
    """Push metrics to the pushgateway, logging but not raising on failure.

    pushadd (POST), NOT push (PUT): every maintenance cron shares
    job="ducklake-maintenance" with no grouping key, and a PUT replaces the
    ENTIRE job group — the 15-minute compaction cron would delete the daily
    drop-partitions' series minutes after they were pushed. POST replaces only
    series with identical name+labels, so sibling ops' gauges survive."""
    try:
        pushadd_to_gateway(pushgateway, job="ducklake-maintenance", registry=registry)
    except Exception:
        log.exception("Failed to push metrics to %s", pushgateway)


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)
    _setup_logging(args.verbose)
    _log_version()

    pushgateway = os.environ.get("PUSHGATEWAY_URL")
    registry = CollectorRegistry()
    start_time = Gauge(
        "maintenance_start_time",
        "Unix timestamp when the maintenance operation started",
        ["operation"],
        registry=registry,
    )
    duration = Gauge(
        "maintenance_duration_seconds",
        "Duration of the maintenance operation",
        ["operation", "status"],
        registry=registry,
    )
    # Partial compaction failures deliberately exit 0 (the recipe chain must
    # still run later tiers + cleanup-all), so a permanently-poisoned table
    # would otherwise be invisible to metrics. Alert on sustained nonzero.
    compact_tables_failed = Gauge(
        "maintenance_compact_tables_failed",
        "Tables whose per-table merge failed in the last compact run",
        ["tier"],
        registry=registry,
    )
    # A rebuild means the duckdb instance wedged mid-run and the tool
    # recovered — a fork-bug signal worth alerting on at >= 1, distinct from
    # ordinary per-table failures.
    compact_connection_rebuilds = Gauge(
        "maintenance_compact_connection_rebuilds",
        "DuckDB instance invalidations handled (rebuilt or abandoned) in the last compact run",
        ["tier"],
        registry=registry,
    )
    # drop-partitions gauges: per-RUN values (the pushgateway convention here —
    # successive pushes overwrite). alerts key on aborts and on
    # last_success_timestamp going stale for the daily cron.
    drop_gauges = {
        "files_dropped": Gauge(
            "maintenance_drop_files_dropped_total",
            "Files ended by drop-partitions in this run",
            ["table"],
            registry=registry,
        ),
        "leaves_dropped": Gauge(
            "maintenance_drop_leaves_dropped_total",
            "Partition leaves dropped in this run",
            ["table"],
            registry=registry,
        ),
        "leaves_skipped": Gauge(
            "maintenance_drop_leaves_skipped_total",
            "Leaves skipped this run (guard-ineligible / vanished / empty)",
            ["table"],
            registry=registry,
        ),
        "retries": Gauge(
            "maintenance_drop_retries_total",
            "Retryable PG errors and advisory-lock contention waits absorbed this run",
            ["table"],
            registry=registry,
        ),
        "aborts": Gauge("maintenance_drop_aborts_total", "Non-retryable aborts this run", ["table"], registry=registry),
        "skipped_files": Gauge(
            "maintenance_drop_skipped_files_total",
            "Leaf members ended concurrently (compaction interleave), skipped mid-leaf",
            ["table"],
            registry=registry,
        ),
        "excluded_rot": Gauge(
            "maintenance_drop_excluded_rot_files", "fpv-rot files excluded from selection", ["table"], registry=registry
        ),
        "last_success": Gauge(
            "maintenance_drop_last_success_timestamp",
            "Unix timestamp of the last cleanly-completed drop-partitions run (execute mode only)",
            ["table"],
            registry=registry,
        ),
    }
    # drop-orphan-inline-tables gauges are unlabeled, so they are registered
    # ONLY for an execute run of that command. An unlabeled gauge always
    # exports a sample: registered unconditionally, every other cron's pushadd
    # (and any manual dry-run) would overwrite the last real values with 0.
    inline_registry = (
        registry if args.command == "drop-orphan-inline-tables" and not getattr(args, "dry_run", False) else None
    )
    inline_gauges = {
        "dropped": Gauge(
            "maintenance_inline_orphans_dropped_total",
            "Orphaned DuckLake inlined-data tables dropped by drop-orphan-inline-tables in this run",
            registry=inline_registry,
        ),
        "skipped_nonempty": Gauge(
            "maintenance_inline_orphans_skipped_nonempty_total",
            "Orphaned inlined-data tables skipped this run because they still hold rows",
            registry=inline_registry,
        ),
        "remaining": Gauge(
            "maintenance_inline_orphans_remaining",
            "Orphaned inlined-data registry rows left after the last drop-orphan-inline-tables run",
            registry=inline_registry,
        ),
        "budget_exhausted": Gauge(
            "maintenance_inline_orphans_budget_exhausted",
            "1 if the last drop-orphan-inline-tables run stopped on its --run-budget-s, else 0",
            registry=inline_registry,
        ),
    }
    preflight_gauges = {
        "violations": Gauge(
            "maintenance_preflight_violations",
            "Catalog values the pre-flight rejected; any nonzero value failed the run",
            ["operation", "check"],
            registry=registry,
        ),
        "queue_rows": Gauge(
            "maintenance_preflight_unsafe_queue_rows",
            "Deletion-queue rows pointing outside the data path that the pre-flight found (removed unless read-only)",
            ["operation"],
            registry=registry,
        ),
    }
    operation = args.command
    if hasattr(args, "days") and args.days < 1:
        parser.error("--days must be >= 1")
    if args.command == "expire-snapshots" and args.batch_size > _EXPIRE_SNAPSHOTS_MAX_BATCH_SIZE:
        parser.error(
            f"--batch-size must be <= {_EXPIRE_SNAPSHOTS_MAX_BATCH_SIZE}: the id list is interpolated "
            "into every batch statement, and huge batches produce multi-MB SQL and giant NOT-IN lists"
        )
    if args.command == "drop-orphan-inline-tables" and args.batch_size > _DROP_INLINE_MAX_BATCH_SIZE:
        parser.error(
            f"--batch-size must be <= {_DROP_INLINE_MAX_BATCH_SIZE}: every DROP in a batch holds "
            "AccessExclusiveLock until commit, and the shared lock table is bounded by "
            "max_locks_per_transaction * (max_connections + max_prepared_transactions). This is the "
            "absolute ceiling only; the run derives its own, usually lower, cap from those GUCs"
        )
    if args.command == "sweep-landing-orphans":
        if bool(args.from_manifest) != bool(args.manifest_sha256):
            parser.error("--from-manifest and --manifest-sha256 must be given together")
        if args.from_manifest and not args.apply:
            parser.error("--from-manifest needs --apply")
        if args.from_manifest and args.manifest_out:
            parser.error("--from-manifest and --manifest-out cannot be combined")
        if args.apply and not (args.from_manifest or args.manifest_out):
            parser.error("--apply needs --manifest-out or --from-manifest: the list of deleted files must be kept")
    landing_state = _LandingState()
    landing_abort: str | None = "error"  # until the sweep returns

    start_time.labels(operation=operation).set(time.time())
    if pushgateway:
        _push(registry, pushgateway)

    t0 = time.monotonic()
    status = "success"
    conn = None
    try:
        # drop-partitions / list-droppable-partitions / drop-orphan-inline-tables
        # run on a direct libpq connection and never touch duckdb (see the
        # section headers above them).
        if args.command not in _DIRECT_PG_COMMANDS:
            read_only = (
                getattr(args, "dry_run", False)
                or args.command == "find-orphans"
                or not getattr(args, "apply", True)  # sweep-landing-orphans: dry-run is the default
            )
            preflight_catalog(operation, read_only, preflight_gauges)
            settings = _compaction_settings(args.threads, args.memory_limit) if args.command == "compact" else None
            conn = connect(debug=args.debug, settings=settings)
        match args.command:
            case "list-droppable-partitions":
                list_droppable_partitions(args, drop_gauges)
            case "drop-partitions":
                drop_partitions(args, drop_gauges)
            case "drop-orphan-inline-tables":
                drop_orphan_inline_tables(
                    args.dry_run,
                    args.batch_size,
                    args.max_batches,
                    inline_gauges,
                    run_budget_s=args.run_budget_s,
                )
            case "sweep-landing-orphans":
                sweep_landing_orphans(conn, args, landing_state)
                landing_abort = None
            case "expire":
                expire(conn, args.days, args.dry_run)
            case "expire-snapshots":
                expire_snapshots(conn, args.days, args.batch_size, args.num_batches, args.dry_run)
            case "cleanup":
                cleanup(conn, args.days, args.dry_run)
            case "cleanup-all":
                cleanup_all(conn)
            case "dedup-deletions":
                dedup_deletions(conn, args.dry_run)
            case "purge-orphan-stats":
                purge_orphan_stats(conn, args.dry_run)
            case "repair-partition-values":  # REMOVE-WHEN: upstream-ducklake-fix-deployed
                repair_partition_values(conn, args.dry_run)
            case "find-orphans":
                find_orphans(conn)
            case "heal-orphans":
                heal_orphans(conn, args.dry_run)
            case "cleanup-all-safe":
                cleanup_all_safe(conn, args.max_iterations)
            case "fsck":
                fsck(conn, args.dry_run, args.max_iterations)
            case "orphans":
                orphans(conn, args.dry_run)
            case "ensure-sort-keys":
                ensure_sort_keys(conn, dry_run=args.dry_run)
            case "maintain":
                maintain(conn, args.days, args.dry_run)
            case "checkpoint":
                checkpoint(conn)
            case "compact":
                n_failed = compact(
                    conn,
                    args.tier,
                    args.table or None,
                    args.dry_run,
                    args.threads,
                    args.memory_limit,
                    args.max_compacted_files,
                    max_outputs_per_call=args.max_outputs_per_call,
                )
                compact_tables_failed.labels(tier=str(args.tier)).set(n_failed)
                compact_connection_rebuilds.labels(tier=str(args.tier)).set(_last_compact_rebuilds)
            case "compact-probe":
                compact_probe(conn, args.table, args.max_compacted_files)
    except Exception as e:
        status = "error"
        if isinstance(e, _LandingAbort):
            landing_abort = e.reason
        log.exception("Maintenance operation %s failed", operation)
        raise
    finally:
        elapsed = time.monotonic() - t0
        duration.labels(operation=operation, status=status).set(elapsed)
        if args.command == "sweep-landing-orphans":
            _export_landing_gauges(registry, landing_state, landing_abort)
        # Push BEFORE close: closing a wedged instance can block, and the
        # metrics for a completed run must not be hostage to teardown.
        if pushgateway:
            _push(registry, pushgateway)
        if conn is not None:
            # Guarded close: after a mid-run rebuild this is the abandoned
            # original (compact() owns the fresh one; process exit reaps it),
            # and its close may hang on the wedged instance state.
            _abandon_connection(conn)
        log.info("Operation %s finished: status=%s duration=%.1fs", operation, status, elapsed)


if __name__ == "__main__":
    main()
