from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from millpond import staged
from millpond.clock_receipts import PostgresClockReceipts
from millpond.staged import ReceiptKey

NOW = datetime(2026, 3, 1, 12, 0, 0, tzinfo=UTC)
CLOCK = datetime(2026, 3, 1, 11, 59, 59, 123456, tzinfo=UTC)
EXPIRES = NOW + timedelta(days=1)


class _Result:
    def __init__(self, rows):
        self._rows = rows

    def fetchall(self):
        return list(self._rows)


class _FakeConnection:
    def __init__(self, rows_by_team=None):
        self.rows_by_team = rows_by_team or {}
        self.read_only = None
        self.calls = []

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False

    def execute(self, sql, params):
        self.calls.append((sql, list(params)))
        team_id = params[-1]
        return _Result(self.rows_by_team.get(team_id, []))


def _row(team_id, generation, source_id, copy_id, inserted_at, version=1, expires_at=EXPIRES):
    return (team_id, generation, source_id, copy_id, inserted_at, version, NOW, expires_at)


def _lookup(connection, keys, now=NOW):
    receipts = PostgresClockReceipts("postgresql://readonly/db", connect=lambda _dsn: connection, now=lambda: now)
    return receipts.lookup(keys)


def test_lookup_returns_active_receipts_with_explicit_null_and_ignores_expired():
    connection = _FakeConnection(
        {
            7: [
                _row(7, "gen-a", "s1", "c1", CLOCK),
                _row(7, "gen-a", "s2", "c2", None),
                _row(7, "gen-a", "s3", "c3", CLOCK, expires_at=NOW),
                _row(7, "gen-a", "s4", "c4", CLOCK, expires_at=None),
                _row(7, "gen-a", "s5", "c5", CLOCK, version=2),
            ]
        }
    )
    keys = [
        ReceiptKey("7", "gen-a", "s1", "c1"),
        ReceiptKey("7", "gen-a", "s2", "c2"),
        ReceiptKey("7", "gen-a", "s3", "c3"),
        ReceiptKey("7", "gen-a", "s4", "c4"),
        ReceiptKey("7", "gen-a", "s5", "c5"),
        ReceiptKey("7", "gen-a", "s6", "c6"),
    ]

    receipts = _lookup(connection, keys)

    assert connection.read_only is True
    assert [receipt.source_id for receipt in receipts] == ["s1", "s2", "s5"]
    assert receipts[0].inserted_at == CLOCK
    assert receipts[1].inserted_at is None
    assert receipts[1].inserted_at_present is True
    assert receipts[1].evidence().valid is True
    assert receipts[2].source_inserted_at_version == 2
    assert receipts[2].evidence().valid is False


def test_lookup_deduplicates_groups_by_team_and_chunks_keys():
    connection = _FakeConnection()
    keys = [ReceiptKey("7", "gen-a", f"s{i}", "c") for i in range(251)]
    keys.append(keys[0])
    keys.append(ReceiptKey("8", "gen-a", "s0", "c"))

    receipts = _lookup(connection, keys)

    assert receipts == ()
    assert connection.read_only is True
    assert [call[1][-1] for call in connection.calls] == [7, 7, 8]
    assert len(connection.calls[0][1]) == 250 * 3 + 1
    assert len(connection.calls[1][1]) == 1 * 3 + 1
    assert len(connection.calls[2][1]) == 1 * 3 + 1
    assert "WHERE r.team_id = %s" in connection.calls[0][0]


def test_lookup_rechecks_expiry_after_a_late_chunk_advances_the_clock():
    current = [NOW]
    connection = _FakeConnection(
        {
            7: [
                _row(
                    7,
                    "gen-a",
                    "s0",
                    "c",
                    CLOCK,
                    expires_at=NOW + timedelta(seconds=1),
                )
            ]
        }
    )
    original_execute = connection.execute

    def execute(sql, params):
        result = original_execute(sql, params)
        current[0] = NOW + timedelta(seconds=2)
        return result

    connection.execute = execute
    keys = [ReceiptKey("7", "gen-a", f"s{i}", "c") for i in range(251)]
    receipts = PostgresClockReceipts(
        "postgresql://readonly/db",
        connect=lambda _dsn: connection,
        now=lambda: current[0],
    ).lookup(keys)

    assert receipts == ()


def test_expired_at_handoff_keeps_staged_sink_held():
    class _Sink:
        def __init__(self):
            self.writes = []

        def require_columns(self, columns):
            pass

        def require_columns_when_present(self, columns):
            pass

        def prepare_staged_generation(self, schema):
            return "events-v1"

        def staged_generation(self):
            return "events-v1"

        def row_exactness_problem(self, batch):
            return None

        def write(self, batch, **kwargs):
            self.writes.append((batch, kwargs))
            return batch.num_rows

    current = [NOW]
    connection = _FakeConnection(
        {
            7: [
                _row(
                    7,
                    "events-v1",
                    "s1",
                    "c1",
                    CLOCK,
                    expires_at=NOW + timedelta(seconds=1),
                )
            ]
        }
    )

    def connect(_dsn):
        current[0] = NOW + timedelta(seconds=2)
        return connection

    receipts = PostgresClockReceipts(
        "postgresql://readonly/db",
        connect=connect,
        now=lambda: current[0],
    )
    inner = _Sink()
    sink = staged.StagedSink(inner, receipt_lookup=receipts.lookup)
    conversion = staged.convert(
        [b'{"uuid":"a","event":"e","team_id":7,"source_id":"s1","copy_id":"c1"}']
    )

    with pytest.raises(staged.StagingEvidenceHeld, match="missing_receipt=1"):
        sink.write(conversion)

    assert inner.writes == []


def test_lookup_returns_empty_without_connecting_for_no_keys():
    def connect(_dsn):
        raise AssertionError("must not connect without keys")

    receipts = PostgresClockReceipts("postgresql://readonly/db", connect=connect)
    assert receipts.lookup([]) == ()


def test_lookup_validates_key_shapes():
    connection = _FakeConnection()
    with pytest.raises(TypeError):
        _lookup(connection, ["not-a-key"])
    with pytest.raises(ValueError):
        _lookup(connection, [ReceiptKey("0", "gen-a", "s", "c")])
    with pytest.raises(ValueError):
        _lookup(connection, [ReceiptKey("7", "", "s", "c")])
    with pytest.raises(ValueError):
        _lookup(connection, [ReceiptKey("7", "gen-a", "s" * 513, "c")])


def test_lookup_sorts_results_deterministically():
    connection = _FakeConnection(
        {
            10: [_row(10, "gen-a", "s2", "c", CLOCK), _row(10, "gen-a", "s1", "c", CLOCK)],
            2: [_row(2, "gen-a", "s1", "c", CLOCK)],
        }
    )
    keys = [
        ReceiptKey("10", "gen-a", "s2", "c"),
        ReceiptKey("2", "gen-a", "s1", "c"),
        ReceiptKey("10", "gen-a", "s1", "c"),
    ]

    receipts = _lookup(connection, keys)

    assert [(receipt.team_id, receipt.source_id) for receipt in receipts] == [
        (2, "s1"),
        (10, "s1"),
        (10, "s2"),
    ]
