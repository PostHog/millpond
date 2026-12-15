"""Read-only Postgres lookup of committed clock receipts for staging."""

from __future__ import annotations

import math
import time
from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from typing import Any

import psycopg

from millpond.staged import Receipt, ReceiptKey, valid_receipt_id

_CHUNK_SIZE = 4096
_INT64_MAX = 2**63 - 1
_DEFAULT_TIMEOUT_S = 10.0
_COLUMNS = (
    "r.team_id, r.target_generation, r.source_id, r.copy_id, r.inserted_at, "
    "r._source_inserted_at_version, r.recorded_at, r.expires_at"
)


class ClockReceiptLookupTimeout(TimeoutError):
    """The receipt lookup exceeded its bounded budget."""


class PostgresClockReceipts:
    """Exact bounded batch lookup against ``clock_receipts`` over a read-only connection.

    Keys are deduplicated, sorted and queried in chunks of 4096 through a
    ``VALUES`` join across teams. The whole lookup, including connect and every
    query, is bounded by ``timeout_s``. Missing and expired receipts are omitted
    so staged rows stay held; an active row with a NULL ``inserted_at`` is
    returned as an explicit null receipt.
    """

    def __init__(
        self,
        dsn: str,
        *,
        connect: Callable[[str], Any] | None = None,
        now: Callable[[], datetime] | None = None,
        timeout_s: float = _DEFAULT_TIMEOUT_S,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        if not isinstance(dsn, str) or not dsn:
            raise ValueError("clock_receipts DSN must be a non-empty string")
        if (
            not isinstance(timeout_s, int | float)
            or isinstance(timeout_s, bool)
            or not math.isfinite(timeout_s)
            or timeout_s <= 0
        ):
            raise ValueError("clock_receipts timeout must be a positive number")
        self._dsn = dsn
        self._connect = connect
        self._now = now or (lambda: datetime.now(UTC))
        self.timeout_s = float(timeout_s)
        self._monotonic = monotonic

    def _open_connection(self):
        if self._connect is not None:
            return self._connect(self._dsn)
        return psycopg.connect(self._dsn, connect_timeout=max(1, math.ceil(self.timeout_s)))

    @staticmethod
    def _set_statement_timeout(conn, remaining_s: float) -> None:
        if isinstance(conn, psycopg.Connection):
            milliseconds = max(1, int(remaining_s * 1000))
            conn.execute(f"SET LOCAL statement_timeout = {milliseconds}")

    def lookup(self, keys: Iterable[ReceiptKey]) -> tuple[Receipt, ...]:
        unique_keys = _unique_keys(keys)
        if not unique_keys:
            return ()
        deadline = self._monotonic() + self.timeout_s
        candidates: list[tuple[datetime, Receipt]] = []
        try:
            with self._open_connection() as conn:
                conn.read_only = True
                for start in range(0, len(unique_keys), _CHUNK_SIZE):
                    remaining = deadline - self._monotonic()
                    if remaining <= 0:
                        raise ClockReceiptLookupTimeout(f"clock receipt lookup exceeded {self.timeout_s:g}s")
                    self._set_statement_timeout(conn, remaining)
                    chunk = unique_keys[start : start + _CHUNK_SIZE]
                    sql, params = _lookup_query(chunk)
                    rows = conn.execute(sql, params).fetchall()
                    now = _utc(self._now())
                    for row in rows:
                        team, target, source, copy, inserted_at, version, _recorded_at, expires_at = row
                        expires = _utc(expires_at)
                        if expires is None or expires <= now:
                            continue
                        candidates.append(
                            (
                                expires,
                                Receipt(
                                    team_id=int(team),
                                    target_generation=target,
                                    source_id=source,
                                    copy_id=copy,
                                    inserted_at=_utc(inserted_at),
                                    source_inserted_at_version=int(version) if version is not None else None,
                                ),
                            )
                        )
        except psycopg.errors.QueryCanceled as exc:
            raise ClockReceiptLookupTimeout(f"clock receipt lookup exceeded {self.timeout_s:g}s") from exc
        except psycopg.OperationalError as exc:
            if self._monotonic() >= deadline:
                raise ClockReceiptLookupTimeout(f"clock receipt lookup exceeded {self.timeout_s:g}s") from exc
            raise
        if self._monotonic() >= deadline:
            raise ClockReceiptLookupTimeout(f"clock receipt lookup exceeded {self.timeout_s:g}s")
        handoff_now = _utc(self._now())
        found = [
            receipt
            for expires, receipt in candidates
            if expires is not None and handoff_now is not None and expires > handoff_now
        ]
        found.sort(
            key=lambda receipt: (
                int(receipt.team_id),
                receipt.target_generation,
                receipt.source_id,
                receipt.copy_id,
            )
        )
        return tuple(found)


def _utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None or value.utcoffset() is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _team_id_int(value: object) -> int:
    if isinstance(value, str) and value.isascii() and value.isdigit() and not value.startswith("0"):
        team_id = int(value)
        if 1 <= team_id <= _INT64_MAX:
            return team_id
    raise ValueError("invalid clock receipt key team_id")


def _unique_keys(keys: Iterable[ReceiptKey]) -> list[tuple[int, str, str, str]]:
    unique: dict[tuple[int, str, str, str], tuple[int, str, str, str]] = {}
    for key in keys:
        if not isinstance(key, ReceiptKey):
            raise TypeError("clock receipt lookup requires ReceiptKey values")
        team_id = _team_id_int(key.team_id)
        for name, value in (
            ("target_generation", key.target_generation),
            ("source_id", key.source_id),
            ("copy_id", key.copy_id),
        ):
            if not valid_receipt_id(value):
                raise ValueError(f"invalid clock receipt key {name}")
        unique[(team_id, key.target_generation, key.source_id, key.copy_id)] = (
            team_id,
            key.target_generation,
            key.source_id,
            key.copy_id,
        )
    return sorted(unique.values())


def _lookup_query(chunk: list[tuple[int, str, str, str]]) -> tuple[str, list[object]]:
    placeholders = ", ".join(["(%s, %s, %s, %s)"] * len(chunk))
    sql = (
        f"SELECT {_COLUMNS} "
        "FROM clock_receipts r "
        f"JOIN (VALUES {placeholders}) AS k(team_id, target_generation, source_id, copy_id) "
        "ON r.team_id = k.team_id "
        "AND r.target_generation = k.target_generation "
        "AND r.source_id = k.source_id "
        "AND r.copy_id = k.copy_id"
    )
    params: list[object] = [value for key in chunk for value in key]
    return sql, params
