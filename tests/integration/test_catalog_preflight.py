"""The catalog pre-flight and the connect() lockdown on a real lake.

A real DuckLake catalog in Postgres with local data files, opened through the
real connect() and driven through main(). Mocks cannot cover this: what counts
is which catalog rows the checks match, and that DuckLake's own compaction and
cleanup still work in the locked session.
"""

from __future__ import annotations

import logging
import os

import duckdb
import ducklake_maintenance as dm
import pytest
from prometheus_client import CollectorRegistry, Gauge

pytestmark = pytest.mark.integration


@pytest.fixture()
def data_path(catalog_db, tmp_path, monkeypatch):
    """DUCKLAKE_DATA_PATH plus dummy S3 keys: everything connect() reads from the environment."""
    probe = duckdb.connect()
    try:
        probe.execute("INSTALL httpfs; INSTALL postgres; INSTALL ducklake")
    except duckdb.Error:
        pytest.skip("duckdb extensions unavailable (offline?)")
    finally:
        probe.close()
    path = tmp_path.resolve() / "data"
    path.mkdir()
    monkeypatch.setenv("DUCKLAKE_DATA_PATH", str(path))
    monkeypatch.setenv("DUCKDB_S3_ACCESS_KEY_ID", "unused")
    monkeypatch.setenv("DUCKDB_S3_SECRET_ACCESS_KEY", "unused")
    monkeypatch.delenv("PUSHGATEWAY_URL", raising=False)
    return path


@pytest.fixture()
def lake(data_path):
    """A catalog with one sorted table of three mergeable files and one inlined-data table."""
    conn = dm.connect()
    conn.execute(f'CREATE TABLE {dm.ATTACH_NAME}.main.t (a INTEGER, "Odd Name" INTEGER)')
    conn.execute(f'ALTER TABLE {dm.ATTACH_NAME}.main.t SET SORTED BY (a, "Odd Name")')
    conn.execute(f"INSERT INTO {dm.ATTACH_NAME}.main.t VALUES (0, 0)")  # inlined
    conn.execute(f"CALL ducklake_set_option('{dm.ATTACH_NAME}', 'data_inlining_row_limit', 0)")
    for i in range(3):
        conn.execute(f"INSERT INTO {dm.ATTACH_NAME}.main.t VALUES ({i}, {i})")
    conn.close()
    return data_path


def _gauges() -> dict:
    registry = CollectorRegistry()
    return {
        "violations": Gauge("v", "v", ["operation", "check"], registry=registry),
        "queue_rows": Gauge("q", "q", ["operation"], registry=registry),
    }


def _violations(gauges: dict) -> dict[str, float]:
    return {s.labels["check"]: s.value for m in gauges["violations"].collect() for s in m.samples}


def _queue_rows(gauges: dict) -> float:
    return gauges["queue_rows"].labels(operation="cleanup-all")._value.get()


def _queue(pg, path: str, relative: bool) -> None:
    pg.execute(
        "INSERT INTO ducklake_files_scheduled_for_deletion VALUES (999, %s, %s, now() - INTERVAL '30 days')",
        (path, relative),
    )


def _queued(pg) -> list[str]:
    return [p for (p,) in pg.execute("SELECT path FROM ducklake_files_scheduled_for_deletion ORDER BY path")]


def _live_files(pg) -> int:
    return pg.execute("SELECT COUNT(*) FROM ducklake_data_file WHERE end_snapshot IS NULL").fetchone()[0]


def test_new_catalog_passes(data_path, pg):
    """No DuckLake tables exist until the first ATTACH creates them."""
    dm.preflight_catalog("compact", False, _gauges())


def test_clean_lake_passes_and_zeroes_every_gauge(lake, pg):
    assert pg.execute("SELECT COUNT(*) FROM ducklake_inlined_data_tables").fetchone()[0] == 1
    gauges = _gauges()
    dm.preflight_catalog("cleanup-all", False, gauges)
    assert _violations(gauges) == dict.fromkeys(dm._PREFLIGHT_CHECKS, 0)
    assert _queue_rows(gauges) == 0


@pytest.mark.parametrize(
    ("check", "poison"),
    [
        ("inlined_table_name", "UPDATE ducklake_inlined_data_tables SET table_name = 'pg_class'"),
        ("inlined_table_name", "UPDATE ducklake_inlined_data_tables SET table_id = table_id + 1"),
        ("sort_expression", "UPDATE ducklake_sort_expression SET expression = 'error(''x'')' WHERE sort_key_index = 0"),
        # DuckLake evaluates a sort until its end_snapshot is reached, so a far
        # one does not hide the expression.
        (
            "sort_expression",
            "UPDATE ducklake_sort_info SET end_snapshot = 99999999;"
            "UPDATE ducklake_sort_expression SET expression = 'error(''x'')' WHERE sort_key_index = 0",
        ),
        ("table_path", "UPDATE ducklake_table SET path = 's3://other/t/', path_is_relative = false"),
        ("table_path", "UPDATE ducklake_schema SET path = '../other/'"),
        (
            "data_file_path",
            "UPDATE ducklake_data_file SET path = 's3://other/x.parquet', path_is_relative = false "
            "WHERE data_file_id = (SELECT MIN(data_file_id) FROM ducklake_data_file)",
        ),
        (
            "data_file_path",
            "UPDATE ducklake_data_file SET path = '../../../x.parquet' "
            "WHERE data_file_id = (SELECT MIN(data_file_id) FROM ducklake_data_file)",
        ),
        (
            "data_file_path",
            "UPDATE ducklake_data_file SET path = path || '?s3_endpoint=other:80' "
            "WHERE data_file_id = (SELECT MIN(data_file_id) FROM ducklake_data_file)",
        ),
        (
            "delete_file_path",
            "INSERT INTO ducklake_delete_file (delete_file_id, table_id, path, path_is_relative) "
            "VALUES (900, 1, 's3://other/d.parquet', false)",
        ),
    ],
)
def test_violation_fails_the_run_and_changes_nothing(lake, pg, caplog, check, poison):
    pg.execute(poison)
    _queue(pg, "/elsewhere/x.parquet", relative=False)
    files = _live_files(pg)
    gauges = _gauges()

    with caplog.at_level(logging.ERROR, logger="maintenance"), pytest.raises(dm.CatalogViolationError, match=check):
        dm.preflight_catalog("compact", False, gauges)
    assert {name for name, count in _violations(gauges).items() if count} == {check}
    assert check in caplog.text

    with pytest.raises(dm.CatalogViolationError):
        dm.main(["compact", "--tier", "1"])
    assert _live_files(pg) == files
    assert _queued(pg) == ["/elsewhere/x.parquet"]


def test_replaced_sort_key_is_not_checked(lake, pg):
    """An ended sort is history DuckLake no longer evaluates; it must not fail every later run."""
    pg.execute("UPDATE ducklake_sort_expression SET expression = 'date_trunc(''hour'', a)'")
    pg.execute("UPDATE ducklake_sort_info SET end_snapshot = (SELECT MAX(snapshot_id) FROM ducklake_snapshot)")
    dm.preflight_catalog("compact", False, _gauges())


def test_absolute_path_under_the_data_path_passes(lake, pg):
    """ducklake_add_data_files registers absolute paths."""
    pg.execute("UPDATE ducklake_data_file SET path = %s || '/main/t/' || path, path_is_relative = false", (str(lake),))
    dm.preflight_catalog("compact", False, _gauges())


def test_compact_and_cleanup_all_work_in_the_locked_session(lake, pg, tmp_path):
    """The run this protects: merge, then delete the merged inputs, with a poisoned row in the queue."""
    victim = tmp_path.resolve() / "victim.parquet"
    victim.write_text("not ours")
    sibling = tmp_path.resolve() / "data-other"
    sibling.mkdir()
    for path in (str(victim), str(sibling / "x.parquet"), f"{lake}/../victim.parquet"):
        _queue(pg, path, relative=False)
    _queue(pg, "../victim.parquet", relative=True)
    assert _live_files(pg) == 3

    dm.main(["compact", "--tier", "1"])
    assert _live_files(pg) == 1
    # The merge inputs are queued now; the poisoned rows are gone already.
    inputs = _queued(pg)
    assert len(inputs) == 3
    assert all(os.path.exists(lake / p) for p in inputs)

    dm.main(["cleanup-all"])
    assert _queued(pg) == []
    assert not any(os.path.exists(lake / p) for p in inputs)
    assert victim.exists()

    conn = dm.connect()
    assert conn.execute(f"SELECT COUNT(*) FROM {dm.ATTACH_NAME}.main.t").fetchone()[0] == 4
    conn.close()


def test_lockdown_alone_refuses_to_delete_outside_the_data_path(lake, pg, tmp_path):
    """Second layer: a row queued after the pre-flight fails the cleanup instead of deleting the file."""
    victim = tmp_path.resolve() / "victim.parquet"
    victim.write_text("not ours")
    _queue(pg, str(victim), relative=False)
    conn = dm.connect()
    try:
        with pytest.raises(duckdb.PermissionException):
            dm.cleanup_all(conn)
    finally:
        conn.close()
    assert victim.exists()


def test_read_only_run_reports_queue_rows_without_removing_them(lake, pg, caplog):
    _queue(pg, "/elsewhere/x.parquet", relative=False)
    gauges = _gauges()
    with caplog.at_level(logging.ERROR, logger="maintenance"):
        dm.preflight_catalog("cleanup-all", True, gauges)
    assert "/elsewhere/x.parquet" in caplog.text
    assert _queue_rows(gauges) == 1
    assert _queued(pg) == ["/elsewhere/x.parquet"]


def test_queue_rows_stay_while_another_session_holds_the_lock(lake, pg, caplog):
    _queue(pg, "/elsewhere/x.parquet", relative=False)
    pg.execute(f"SELECT pg_advisory_lock({dm.ADVISORY_LOCK_KEY_SQL})")
    gauges = _gauges()
    with caplog.at_level(logging.WARNING, logger="maintenance"):
        dm.preflight_catalog("cleanup-all", False, gauges)
    assert "holds the advisory lock" in caplog.text
    assert _queue_rows(gauges) == 1
    assert _queued(pg) == ["/elsewhere/x.parquet"]

    pg.execute("SELECT pg_advisory_unlock_all()")
    dm.preflight_catalog("cleanup-all", False, gauges)
    assert _queued(pg) == []
