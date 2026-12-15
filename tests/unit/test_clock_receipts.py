from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from millpond import staged
from millpond.clock_receipts import ClockReceiptLookupTimeout, PostgresClockReceipts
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
        rows = []
        for team_id in dict.fromkeys(params[0::4]):
            rows.extend(self.rows_by_team.get(team_id, []))
        return _Result(rows)


def _row(team_id, generation, source_id, copy_id, inserted_at, version=1, expires_at=EXPIRES):
    return (team_id, generation, source_id, copy_id, inserted_at, version, NOW, expires_at)


def _lookup(connection, keys, now=NOW):
    receipts = PostgresClockReceipts("postgresql://readonly/db", connect=lambda _dsn: connection, now=lambda: now)
    return receipts.lookup(keys)


class _StagedInner:
    def __init__(self, deadline=(100.0, 20.0)):
        self.writes = []
        self.deadline = deadline

    def require_columns(self, columns):
        pass

    def require_columns_when_present(self, columns):
        pass

    def prepare_staged_generation(self, schema):
        return "events-v1"

    def staged_generation(self):
        return "events-v1"

    def write_flush_deadline(self):
        return self.deadline

    def write(self, batch, *, expected_table_uuid=None, **kwargs):
        self.writes.append((batch, kwargs))
        return batch.num_rows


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


def test_lookup_deduplicates_keys_and_chunks_across_teams():
    from millpond import clock_receipts

    chunk_size = clock_receipts._CHUNK_SIZE
    connection = _FakeConnection()
    keys = [ReceiptKey("7", "gen-a", f"s{i:06d}", "c") for i in range(chunk_size + 1)]
    keys.append(keys[0])
    keys.append(ReceiptKey("8", "gen-a", "s0", "c"))

    receipts = _lookup(connection, keys)

    assert receipts == ()
    assert connection.read_only is True
    assert len(connection.calls) == 2
    assert connection.calls[0][1][0::4] == [7] * chunk_size
    assert connection.calls[1][1][0::4] == [7, 8]
    assert len(connection.calls[0][1]) == chunk_size * 4
    assert len(connection.calls[1][1]) == 2 * 4
    assert "r.team_id = k.team_id" in connection.calls[0][0]


def test_lookup_finishes_100k_keys_with_15ms_round_trip_latency(monkeypatch):
    import math

    from millpond import clock_receipts

    current = [0.0]

    class _LatencyConnection:
        def __init__(self):
            self.read_only = None
            self.calls = []

        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            return False

        def execute(self, sql, params=None):
            self.calls.append((sql, list(params or [])))
            current[0] += 0.015
            if sql.startswith("SET LOCAL"):
                return _Result([])
            if params and params[0:3] == [7, "gen-a", "s000000"]:
                return _Result([_row(7, "gen-a", "s000000", "c", CLOCK)])
            return _Result([])

    connection = _LatencyConnection()
    monkeypatch.setattr(
        PostgresClockReceipts,
        "_set_statement_timeout",
        staticmethod(lambda conn, _remaining: conn.execute("SET LOCAL statement_timeout = 1", [])),
    )
    keys = [ReceiptKey("7", "gen-a", f"s{i:06d}", "c") for i in range(100_000)]
    receipts = PostgresClockReceipts(
        "postgresql://readonly/db",
        connect=lambda _dsn: connection,
        now=lambda: NOW,
        monotonic=lambda: current[0],
    ).lookup(keys)

    assert [receipt.source_id for receipt in receipts] == ["s000000"]
    expected_chunks = math.ceil(len(keys) / clock_receipts._CHUNK_SIZE)
    assert len(connection.calls) == expected_chunks * 2
    assert current[0] < 10.0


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
    inner = _StagedInner()
    sink = staged.StagedSink(inner, receipt_lookup=receipts.lookup)
    conversion = staged.convert([b'{"uuid":"a","event":"e","team_id":7,"source_id":"s1","copy_id":"c1"}'])

    with pytest.raises(staged.StagingEvidenceHeld, match="missing_receipt=1"):
        sink.write(conversion)

    assert inner.writes == []


def test_lookup_times_out_whole_lookup_before_second_chunk():
    connection = _FakeConnection()
    times = iter([0.0, 0.0, 11.0])
    receipts = PostgresClockReceipts(
        "postgresql://readonly/db",
        connect=lambda _dsn: connection,
        timeout_s=10.0,
        monotonic=lambda: next(times),
    )

    with pytest.raises(ClockReceiptLookupTimeout):
        receipts.lookup([ReceiptKey("7", "gen-a", f"s{i}", "c") for i in range(251)])

    assert len(connection.calls) == 1


def test_lookup_rejects_last_chunk_returned_after_deadline():
    connection = _FakeConnection({7: [_row(7, "gen-a", "s1", "c1", CLOCK)]})
    current = [0.0]
    original_execute = connection.execute

    def execute(sql, params):
        result = original_execute(sql, params)
        current[0] = 2.0
        return result

    connection.execute = execute
    receipts = PostgresClockReceipts(
        "postgresql://readonly/db",
        connect=lambda _dsn: connection,
        timeout_s=1.0,
        monotonic=lambda: current[0],
    )

    with pytest.raises(ClockReceiptLookupTimeout):
        receipts.lookup([ReceiptKey("7", "gen-a", "s1", "c1")])


def test_receipt_lookup_timeout_holds_staged_sink_and_reserves_lookup_budget():
    class _TimedLookup:
        timeout_s = 5.0

        def __call__(self, keys):
            raise ClockReceiptLookupTimeout("lookup timed out")

    inner = _StagedInner()
    sink = staged.StagedSink(inner, receipt_lookup=_TimedLookup())
    conversion = staged.convert([b'{"uuid":"a","event":"e","team_id":7,"source_id":"s1","copy_id":"c1"}'])

    assert sink.write_flush_deadline() == (100.0, 25.0)
    with pytest.raises(staged.StagingEvidenceHeld, match="receipt lookup timed out"):
        sink.write(conversion)
    assert inner.writes == []


def test_default_connection_uses_bounded_connect_timeout(monkeypatch):
    connection = _FakeConnection()
    calls = []

    def connect(dsn, **kwargs):
        calls.append((dsn, kwargs))
        return connection

    monkeypatch.setattr("millpond.clock_receipts.psycopg.connect", connect)
    receipts = PostgresClockReceipts(
        "postgresql://readonly/db",
        timeout_s=2.2,
        monotonic=lambda: 0.0,
    )

    assert receipts.lookup([ReceiptKey("7", "gen-a", "s1", "c")]) == ()
    assert calls == [("postgresql://readonly/db", {"connect_timeout": 3})]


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
    with pytest.raises(ValueError):
        _lookup(connection, [ReceiptKey("7", "gen-a", "é" * 257, "c")])
    with pytest.raises(ValueError):
        _lookup(connection, [ReceiptKey("7", "g" * 513, "s", "c")])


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
