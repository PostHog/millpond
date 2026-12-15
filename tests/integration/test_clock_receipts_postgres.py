from __future__ import annotations

from datetime import UTC, datetime, timedelta

import psycopg
import pytest

from millpond.clock_receipts import PostgresClockReceipts
from millpond.staged import ReceiptKey
from tests.integration.postgres_server import _conninfo

pytestmark = pytest.mark.integration

GENERATION = "0e0b6c8e-0000-0000-0000-000000000001"
OTHER_GENERATION = "0e0b6c8e-0000-0000-0000-000000000002"


class _RecordingConnection:
    def __init__(self, conn):
        self._conn = conn
        self.read_only_values = []
        self.transaction_read_only = None

    def __enter__(self):
        self._conn.__enter__()
        return self

    def __exit__(self, *exc):
        try:
            self.transaction_read_only = self._conn.execute("SHOW transaction_read_only").fetchone()[0]
        finally:
            return self._conn.__exit__(*exc)

    @property
    def read_only(self):
        return self._conn.read_only

    @read_only.setter
    def read_only(self, value):
        self.read_only_values.append(value)
        self._conn.read_only = value

    def execute(self, sql, params=None):
        return self._conn.execute(sql, params)


def test_lookup_reads_exact_active_receipts_from_postgres(pg, catalog_db):
    pg.execute(
        """
        CREATE TABLE clock_receipts (
            team_id bigint NOT NULL,
            target_generation text NOT NULL,
            source_id text NOT NULL,
            copy_id text NOT NULL,
            inserted_at timestamptz(6),
            _source_inserted_at_version smallint NOT NULL,
            recorded_at timestamptz NOT NULL,
            expires_at timestamptz NOT NULL,
            PRIMARY KEY (team_id, target_generation, source_id, copy_id)
        )
        """
    )
    now = datetime(2026, 3, 1, 12, 0, 0, tzinfo=UTC)
    clock = datetime(2026, 3, 1, 11, 59, 59, 123456, tzinfo=UTC)
    expires = now + timedelta(days=1)
    rows = [
        (7, GENERATION, "s1", "c1", clock, 1, now, expires),
        (7, GENERATION, "s2", "c2", None, 1, now, expires),
        (7, GENERATION, "expired", "c", clock, 1, now, now - timedelta(seconds=1)),
        (7, OTHER_GENERATION, "s1", "c1", clock, 1, now, expires),
        (8, GENERATION, "s1", "c1", clock, 1, now, expires),
    ]
    for row in rows:
        pg.execute(
            """
            INSERT INTO clock_receipts
                (team_id, target_generation, source_id, copy_id, inserted_at,
                 _source_inserted_at_version, recorded_at, expires_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            row,
        )

    opened = []

    def connect(dsn):
        proxy = _RecordingConnection(psycopg.connect(dsn))
        opened.append(proxy)
        return proxy

    receipts = PostgresClockReceipts(_conninfo(catalog_db), connect=connect, now=lambda: now).lookup(
        [
            ReceiptKey("7", GENERATION, "s1", "c1"),
            ReceiptKey("7", GENERATION, "s2", "c2"),
            ReceiptKey("7", GENERATION, "expired", "c"),
            ReceiptKey("7", GENERATION, "missing", "c"),
            ReceiptKey("8", GENERATION, "s1", "c1"),
        ]
    )

    assert opened[0].read_only_values == [True]
    assert opened[0].transaction_read_only == "on"
    assert [(receipt.team_id, receipt.source_id) for receipt in receipts] == [
        (7, "s1"),
        (7, "s2"),
        (8, "s1"),
    ]
    assert receipts[0].target_generation == GENERATION
    assert receipts[0].inserted_at == clock
    assert receipts[0].inserted_at.utcoffset() == timedelta(0)
    assert receipts[1].inserted_at is None
    assert receipts[1].inserted_at_present is True
    assert receipts[1].evidence().valid is True
    assert all(receipt.source_inserted_at_version == 1 for receipt in receipts)


def test_default_connection_sets_statement_timeout_and_reads_receipts(pg, catalog_db):
    pg.execute(
        """
        CREATE TABLE clock_receipts (
            team_id bigint NOT NULL,
            target_generation text NOT NULL,
            source_id text NOT NULL,
            copy_id text NOT NULL,
            inserted_at timestamptz(6),
            _source_inserted_at_version smallint NOT NULL,
            recorded_at timestamptz NOT NULL,
            expires_at timestamptz NOT NULL,
            PRIMARY KEY (team_id, target_generation, source_id, copy_id)
        )
        """
    )
    now = datetime(2026, 3, 1, 12, 0, 0, tzinfo=UTC)
    clock = datetime(2026, 3, 1, 11, 59, 59, 123456, tzinfo=UTC)
    pg.execute(
        """
        INSERT INTO clock_receipts
            (team_id, target_generation, source_id, copy_id, inserted_at,
             _source_inserted_at_version, recorded_at, expires_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (7, GENERATION, "s1", "c1", clock, 1, now, now + timedelta(days=1)),
    )

    receipts = PostgresClockReceipts(_conninfo(catalog_db), now=lambda: now).lookup(
        [ReceiptKey("7", GENERATION, "s1", "c1")]
    )

    assert len(receipts) == 1
    assert receipts[0].source_id == "s1"
    assert receipts[0].inserted_at == clock


def test_lookup_rechecks_expiry_against_fresh_clock_after_final_query(pg, catalog_db):
    pg.execute(
        """
        CREATE TABLE clock_receipts (
            team_id bigint NOT NULL,
            target_generation text NOT NULL,
            source_id text NOT NULL,
            copy_id text NOT NULL,
            inserted_at timestamptz(6),
            _source_inserted_at_version smallint NOT NULL,
            recorded_at timestamptz NOT NULL,
            expires_at timestamptz NOT NULL,
            PRIMARY KEY (team_id, target_generation, source_id, copy_id)
        )
        """
    )
    now = datetime(2026, 3, 1, 12, 0, 0, tzinfo=UTC)
    clock = datetime(2026, 3, 1, 11, 59, 59, 123456, tzinfo=UTC)
    for source_id, expires in (
        ("short", now + timedelta(seconds=1)),
        ("long", now + timedelta(days=1)),
    ):
        pg.execute(
            """
            INSERT INTO clock_receipts
                (team_id, target_generation, source_id, copy_id, inserted_at,
                 _source_inserted_at_version, recorded_at, expires_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (7, GENERATION, source_id, "c", clock, 1, now, expires),
        )

    current = [now]
    advanced = [False]

    class _AdvancingConnection(_RecordingConnection):
        def execute(self, sql, params=None):
            result = super().execute(sql, params)
            if not advanced[0]:
                advanced[0] = True
                current[0] = now + timedelta(seconds=2)
            return result

    receipts = PostgresClockReceipts(
        _conninfo(catalog_db),
        connect=lambda dsn: _AdvancingConnection(psycopg.connect(dsn)),
        now=lambda: current[0],
    ).lookup(
        [
            ReceiptKey("7", GENERATION, "short", "c"),
            ReceiptKey("7", GENERATION, "long", "c"),
        ]
    )

    assert [receipt.source_id for receipt in receipts] == ["long"]
