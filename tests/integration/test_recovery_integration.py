"""Real DuckLake sink + recovery ledger integration tests."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pyarrow as pa
import pytest

from millpond.ducklake import DuckLakeSink
from millpond.recovery import RecoveryController, RecoveryLedger


def _cfg(table: str = "events"):
    cfg = MagicMock()
    cfg.ducklake_schema = "main"
    cfg.ducklake_table = table
    cfg.ducklake_connection = ":memory:"
    cfg.ducklake_data_path = "unused"
    cfg.rds_host = "localhost"
    cfg.rds_port = "5432"
    cfg.rds_database = "ducklake"
    cfg.rds_username = "ducklake"
    cfg.rds_password = "pass"
    cfg.partition_by = None
    cfg.variant_columns = None
    cfg.topic = "events"
    return cfg


def _batch(offset: int, uuid: str = "u1", team_id: int = 7) -> pa.Table:
    return pa.table({"team_id": [team_id], "uuid": [uuid], "source_offset": [offset]})


def _rows(conn, table: str = "events") -> int:
    return conn.execute(f"SELECT count(*) FROM lake.main.{table}").fetchone()[0]


@pytest.mark.integration
class TestDuckLakeRecoveryPath:
    def test_commit_receipt_and_checkpoint_round_trip(self, ducklake_conn, tmp_path):
        batch = _batch(10)
        with patch("millpond.ducklake.connect", return_value=ducklake_conn):
            sink = DuckLakeSink(_cfg())
            ctrl = RecoveryController.open(tmp_path / "state.db", sink, "w1", reconcile_wait_s=0)
            assert ctrl.scope is None
            ctrl.record_delivery("events", 0, 10)
            scope = ctrl.ensure_bound(sink, batch.schema)
            assert scope.table_id and scope.generation
            key = sink.commit_key(scope, (("events", 0, 10, 10),))
            attempt = ctrl.begin_flush((("events", 0, 10, 10),), commit_key=key)
            assert sink.reconcile_commit(scope, attempt) == "not_committed"
            assert sink.write(batch, commit_key=key) == 1
            assert sink.reconcile_commit(scope, attempt) == "committed"
            assert _rows(ducklake_conn) == 1
            receipt = ducklake_conn.execute("SELECT commit_key FROM lake.__millpond.commit_receipts").fetchall()
            assert receipt == [(key,)]
            # Retrying the same commit key after a lost response must not
            # append the rows a second time.
            assert sink.write(batch, commit_key=key) == 0
            assert _rows(ducklake_conn) == 1
            ctrl.commit_flush(attempt)
            assert ctrl.advance_checkpoint("events", 0) == 11
            assert ctrl.uncommitted_ranges("events", 0, 10, 15) == [(11, 15)]
            assert ctrl.ledger.committed_intervals(scope, "events", 0) == [(10, 10)]
            ctrl.close()

    def test_restart_after_sink_commit_reconciles_without_another_append(self, ducklake_conn, tmp_path):
        batch = _batch(20)
        state = tmp_path / "state.db"
        with patch("millpond.ducklake.connect", return_value=ducklake_conn):
            sink = DuckLakeSink(_cfg())
            sink.prepare_scope(batch.schema)
            ctrl = RecoveryController.open(state, sink, "w1", reconcile_wait_s=0)
            ctrl.record_delivery("events", 0, 20)
            key = sink.commit_key(ctrl.scope, (("events", 0, 20, 20),))
            ctrl.begin_flush((("events", 0, 20, 20),), commit_key=key)
            # Sink commits data + receipt atomically, then the process dies
            # before the ledger records the commit or checkpoints the offset.
            sink.write(batch, commit_key=key)
            assert _rows(ducklake_conn) == 1
            ctrl.close()

            replacement = RecoveryController.open(state, sink, "w2", reconcile_wait_s=0)
            assert replacement.scope is not None
            assert replacement.ledger.pending_flushes(replacement.scope) == []
            assert replacement.ledger.is_committed(replacement.scope, "events", 0, 20)
            assert replacement.advance_checkpoint("events", 0) == 21
            assert _rows(ducklake_conn) == 1
            replacement.close()

            # Restart again after checkpointing: still no second append.
            again = RecoveryController.open(state, sink, "w3", reconcile_wait_s=0)
            assert again.advance_checkpoint("events", 0) == 21
            assert _rows(ducklake_conn) == 1
            again.close()

    def test_restart_after_failed_commit_aborts_and_retry_appends_once(self, ducklake_conn, tmp_path):
        batch = _batch(30)
        state = tmp_path / "state.db"
        with patch("millpond.ducklake.connect", return_value=ducklake_conn):
            sink = DuckLakeSink(_cfg())
            sink.prepare_scope(batch.schema)
            ctrl = RecoveryController.open(state, sink, "w1", reconcile_wait_s=0)
            ctrl.record_delivery("events", 0, 30)
            key = sink.commit_key(ctrl.scope, (("events", 0, 30, 30),))
            ctrl.begin_flush((("events", 0, 30, 30),), commit_key=key)
            # No sink.write: the commit never reached the catalog.
            ctrl.close()

            replacement = RecoveryController.open(state, sink, "w2", reconcile_wait_s=0)
            assert replacement.ledger.pending_flushes(replacement.scope) == []
            assert not replacement.ledger.is_committed(replacement.scope, "events", 0, 30)
            assert replacement.advance_checkpoint("events", 0) == 30
            retry = replacement.begin_flush((("events", 0, 30, 30),), commit_key=key)
            assert sink.write(batch, commit_key=key) == 1
            replacement.commit_flush(retry)
            assert replacement.advance_checkpoint("events", 0) == 31
            assert _rows(ducklake_conn) == 1
            replacement.close()

    def test_two_tables_and_replacement_generation_are_isolated(self, ducklake_conn, tmp_path):
        state = tmp_path / "state.db"
        events_batch = _batch(40)
        nrt_batch = _batch(40, uuid="u2")
        with patch("millpond.ducklake.connect", return_value=ducklake_conn):
            events_sink = DuckLakeSink(_cfg("events"))
            nrt_sink = DuckLakeSink(_cfg("events_nrt"))
            events_scope = events_sink.prepare_scope(events_batch.schema)
            nrt_scope = nrt_sink.prepare_scope(nrt_batch.schema)
            assert events_scope.key != nrt_scope.key

            ledger = RecoveryLedger(state)
            events_token = ledger.acquire(events_scope, "events-writer")
            ledger.record_delivery(events_token, "events", 0, 40)
            events_key = events_sink.commit_key(events_scope, (("events", 0, 40, 40),))
            attempt = ledger.begin_flush(events_token, (("events", 0, 40, 40),), commit_key=events_key)
            events_sink.write(events_batch, commit_key=events_key)
            ledger.mark_committed(events_token, attempt)
            assert ledger.advance_checkpoint(events_token, "events", 0) == 41

            nrt_token = ledger.acquire(nrt_scope, "nrt-writer")
            assert ledger.checkpoint(nrt_scope, "events", 0) is None
            assert ledger.uncommitted_ranges(nrt_scope, "events", 0, 40, 40) == [(40, 40)]
            ledger.record_delivery(nrt_token, "events", 0, 40)
            nrt_key = nrt_sink.commit_key(nrt_scope, (("events", 0, 40, 40),))
            nrt_attempt = ledger.begin_flush(nrt_token, (("events", 0, 40, 40),), commit_key=nrt_key)
            nrt_sink.write(nrt_batch, commit_key=nrt_key)
            ledger.mark_committed(nrt_token, nrt_attempt)
            assert ledger.advance_checkpoint(nrt_token, "events", 0) == 41
            assert _rows(ducklake_conn, "events") == 1
            assert _rows(ducklake_conn, "events_nrt") == 1

            # Drop and recreate: a new physical generation must not inherit
            # the predecessor's committed intervals or checkpoint.
            ducklake_conn.execute("DROP TABLE lake.main.events")
            recreated_sink = DuckLakeSink(_cfg("events"))
            recreated_scope = recreated_sink.prepare_scope(events_batch.schema)
            assert recreated_scope.generation != events_scope.generation
            assert recreated_scope.key != events_scope.key
            new_token = ledger.acquire(recreated_scope, "events-writer-2")
            assert ledger.checkpoint(recreated_scope, "events", 0) is None
            assert ledger.uncommitted_ranges(recreated_scope, "events", 0, 40, 40) == [(40, 40)]
            assert ledger.is_committed(recreated_scope, "events", 0, 40) is False
            ledger.close()
            nrt_token = new_token  # keep ruff quiet about intentionally unused local in trace
            assert nrt_token is not None
