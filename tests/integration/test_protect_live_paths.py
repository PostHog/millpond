"""The cleanup live-path guard against a real Postgres.

The guard is two SQL statements over the catalog, so what matters (path
resolution, which queue rows match) only shows up against a real server.

The scenario is the one that deleted live data: the same path registered
twice with ducklake_add_data_files, the first registration ended by a DELETE
and later expired, which queues the path while the second registration is
still live.
"""

from __future__ import annotations

import duckdb
import ducklake_maintenance as dm
import pytest

pytestmark = pytest.mark.integration

DATA_PATH = "s3://bucket/"
ABS = "s3://bucket/backfill/events/1/year=2026/month=12/day=09/run_0.parquet"


def _make_catalog(pg) -> None:
    pg.execute(
        "CREATE TABLE ducklake_metadata (key VARCHAR, value VARCHAR, scope VARCHAR, scope_id BIGINT);"
        "CREATE TABLE ducklake_schema (schema_id BIGINT, schema_name VARCHAR, path VARCHAR, path_is_relative BOOLEAN);"
        "CREATE TABLE ducklake_table (table_id BIGINT, schema_id BIGINT, table_name VARCHAR, "
        "  begin_snapshot BIGINT, end_snapshot BIGINT, path VARCHAR, path_is_relative BOOLEAN);"
        "CREATE TABLE ducklake_data_file (data_file_id BIGINT, table_id BIGINT, begin_snapshot BIGINT, "
        "  end_snapshot BIGINT, path VARCHAR, path_is_relative BOOLEAN);"
        "CREATE TABLE ducklake_delete_file (delete_file_id BIGINT, table_id BIGINT, begin_snapshot BIGINT, "
        "  end_snapshot BIGINT, data_file_id BIGINT, path VARCHAR, path_is_relative BOOLEAN);"
        "CREATE TABLE ducklake_files_scheduled_for_deletion (data_file_id BIGINT, path VARCHAR, "
        "  path_is_relative BOOLEAN, schedule_start TIMESTAMPTZ)"
    )
    pg.execute("INSERT INTO ducklake_metadata VALUES ('data_path', %s, NULL, NULL)", (DATA_PATH,))
    # A table-scoped data_path-like key must not be picked up as the catalog data path.
    pg.execute("INSERT INTO ducklake_metadata VALUES ('data_path', 's3://wrong/', 'table', 7)")
    pg.execute("INSERT INTO ducklake_schema VALUES (1, 'posthog', 'posthog/', true)")
    pg.execute("INSERT INTO ducklake_table VALUES (10, 1, 'events', 1, NULL, 'events/', true)")


def _queue(pg, file_id: int, path: str, relative: bool = True) -> None:
    pg.execute(
        "INSERT INTO ducklake_files_scheduled_for_deletion VALUES (%s, %s, %s, now())", (file_id, path, relative)
    )


def _data_file(pg, file_id: int, path: str, relative: bool, end: int | None = None, table_id: int = 10) -> None:
    pg.execute(
        "INSERT INTO ducklake_data_file VALUES (%s, %s, 1, %s, %s, %s)", (file_id, table_id, end, path, relative)
    )


def _queued(pg) -> set[str]:
    return {r[0] for r in pg.execute("SELECT path FROM ducklake_files_scheduled_for_deletion").fetchall()}


def _count(pg) -> int:
    return pg.execute(dm._queued_live_paths_count_sql()).fetchone()[0]


def test_path_registered_twice_is_taken_out_of_the_queue(pg):
    _make_catalog(pg)
    # Second registration of the path: live, stored absolute by add_data_files.
    _data_file(pg, 2, ABS, relative=False)
    # The first registration (data_file_id 1) was ended and expired: its row is
    # gone and its path is queued, relative to the data path.
    _queue(pg, 1, ABS.removeprefix(DATA_PATH))
    # A file that is really dead stays queued.
    _queue(pg, 3, "posthog/events/ducklake-dead.parquet")

    assert _count(pg) == 1
    pg.execute(dm._queued_live_paths_delete_sql())

    assert _queued(pg) == {"posthog/events/ducklake-dead.parquet"}
    assert _count(pg) == 0


def test_engine_written_relative_file_is_resolved_against_its_table(pg):
    _make_catalog(pg)
    _data_file(pg, 5, "year=2026/ducklake-live.parquet", relative=True)
    _queue(pg, 4, "posthog/events/year=2026/ducklake-live.parquet")
    # Same file name under another table is a different object.
    _queue(pg, 6, "posthog/persons/year=2026/ducklake-live.parquet")

    pg.execute(dm._queued_live_paths_delete_sql())

    assert _queued(pg) == {"posthog/persons/year=2026/ducklake-live.parquet"}


def test_live_delete_file_and_absolute_queue_row_are_protected(pg):
    _make_catalog(pg)
    pg.execute("INSERT INTO ducklake_delete_file VALUES (8, 10, 1, NULL, 5, 'ducklake-x-delete.parquet', true)")
    _queue(pg, 7, DATA_PATH + "posthog/events/ducklake-x-delete.parquet", relative=False)

    pg.execute(dm._queued_live_paths_delete_sql())

    assert _queued(pg) == set()


def test_another_ended_registration_still_protects_the_path(pg):
    _make_catalog(pg)
    # Registered three times: the first expired (queued), the second ended but
    # not yet expired, so time travel still reads the object.
    _data_file(pg, 2, ABS, relative=False, end=5)
    _queue(pg, 1, ABS.removeprefix(DATA_PATH))

    assert _count(pg) == 1
    pg.execute(dm._queued_live_paths_delete_sql())

    assert _queued(pg) == set()


def test_missing_data_path_is_reported(pg):
    _make_catalog(pg)
    pg.execute("DELETE FROM ducklake_metadata WHERE scope IS NULL")
    _data_file(pg, 2, ABS, relative=False)
    _queue(pg, 1, ABS.removeprefix(DATA_PATH))

    assert pg.execute(dm._queued_live_paths_count_sql()).fetchone()[2] == 0


def test_queued_file_does_not_protect_its_own_path(pg):
    _make_catalog(pg)
    # The queued file's own row, should one remain, is not another reference.
    _data_file(pg, 9, ABS, relative=False, end=5)
    _queue(pg, 9, ABS.removeprefix(DATA_PATH))

    assert _count(pg) == 0
    pg.execute(dm._queued_live_paths_delete_sql())

    assert _queued(pg) == {ABS.removeprefix(DATA_PATH)}


def test_duplicate_queue_rows_for_a_live_path_are_all_removed(pg):
    _make_catalog(pg)
    _data_file(pg, 2, ABS, relative=False)
    _queue(pg, 1, ABS.removeprefix(DATA_PATH))
    _queue(pg, 11, ABS.removeprefix(DATA_PATH))

    assert _count(pg) == 2
    pg.execute(dm._queued_live_paths_delete_sql())

    assert _queued(pg) == set()


def _duckdb_over_catalog(db: dict) -> duckdb.DuckDBPyConnection:
    """The connection shape the tool uses: DuckDB with the catalog database attached as Postgres."""
    conn = duckdb.connect()
    conn.execute("INSTALL postgres; LOAD postgres")
    conn.execute(
        f"ATTACH 'host={db['host']} port={db['port']} dbname={db['dbname']} user={db['user']} "
        f"password={db['password']}' AS {dm.PG_ATTACH_NAME} (TYPE postgres)"
    )
    return conn


def test_guard_runs_through_the_postgres_attach(catalog_db, pg):
    """The guard's SQL reaches Postgres through postgres_query and postgres_execute, which
    have rules of their own (unique column names, one call per transaction)."""
    _make_catalog(pg)
    _data_file(pg, 2, ABS, relative=False)
    _queue(pg, 1, ABS.removeprefix(DATA_PATH))
    _queue(pg, 3, "posthog/events/ducklake-dead.parquet")
    conn = _duckdb_over_catalog(catalog_db)

    assert dm.protect_live_paths(conn, dry_run=True) == 1
    assert len(_queued(pg)) == 2
    assert dm.protect_live_paths(conn, dry_run=False) == 1
    assert _queued(pg) == {"posthog/events/ducklake-dead.parquet"}
    assert dm.protect_live_paths(conn, dry_run=False) == 0


def test_guard_refuses_through_the_postgres_attach_without_a_data_path(catalog_db, pg):
    _make_catalog(pg)
    pg.execute("DELETE FROM ducklake_metadata WHERE scope IS NULL")
    conn = _duckdb_over_catalog(catalog_db)

    with pytest.raises(RuntimeError, match="expected one catalog data_path"):
        dm.protect_live_paths(conn, dry_run=False)
