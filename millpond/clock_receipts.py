"""Read-only Postgres lookup of committed clock receipts for staging."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from typing import Any

import psycopg

from millpond.staged import Receipt, ReceiptKey

_CHUNK_SIZE = 250
_INT64_MAX = 2**63 - 1
_MAX_KEY_LENGTH = 512
_COLUMNS = (
    "r.team_id, r.target_generation, r.source_id, r.copy_id, r.inserted_at, "
    "r._source_inserted_at_version, r.recorded_at, r.expires_at"
)


class PostgresClockReceipts:
    """Exact batch lookup against ``clock_receipts`` over a read-only connection.

    Keys are deduplicated, sorted, grouped by positive team ID and queried in
    chunks of 250 through a team-filtered ``VALUES`` join. Missing and expired
    receipts are omitted so staged rows stay held; an active row with a NULL
    ``inserted_at`` is returned as an explicit null receipt.
    """

    def __init__(
        self,
        dsn: str,
        *,
        connect: Callable[[str], Any] = psycopg.connect,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        if not isinstance(dsn, str) or not dsn:
            raise ValueError("clock_receipts DSN must be a non-empty string")
        self._dsn = dsn
        self._connect = connect
        self._now = now or (lambda: datetime.now(UTC))

    def lookup(self, keys: Iterable[ReceiptKey]) -> tuple[Receipt, ...]:
        grouped = _group_keys(keys)
        if not grouped:
            return ()
        candidates: list[tuple[datetime, Receipt]] = []
        with self._connect(self._dsn) as conn:
            conn.read_only = True
            for team_id, team_keys in grouped.items():
                for start in range(0, len(team_keys), _CHUNK_SIZE):
                    now = _utc(self._now())
                    chunk = team_keys[start : start + _CHUNK_SIZE]
                    sql, params = _lookup_query(team_id, chunk)
                    for row in conn.execute(sql, params).fetchall():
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


def _group_keys(keys: Iterable[ReceiptKey]) -> dict[int, list[tuple[str, str, str]]]:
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
            if not isinstance(value, str) or not (1 <= len(value) <= _MAX_KEY_LENGTH):
                raise ValueError(f"invalid clock receipt key {name}")
        unique[(team_id, key.target_generation, key.source_id, key.copy_id)] = (
            team_id,
            key.target_generation,
            key.source_id,
            key.copy_id,
        )
    grouped: dict[int, list[tuple[str, str, str]]] = {}
    for team_id, target, source, copy in sorted(unique.values()):
        grouped.setdefault(team_id, []).append((target, source, copy))
    return grouped


def _lookup_query(team_id: int, chunk: list[tuple[str, str, str]]) -> tuple[str, list[object]]:
    placeholders = ", ".join(["(%s, %s, %s)"] * len(chunk))
    sql = (
        f"SELECT {_COLUMNS} "
        "FROM clock_receipts r "
        f"JOIN (VALUES {placeholders}) AS k(target_generation, source_id, copy_id) "
        "ON r.target_generation = k.target_generation "
        "AND r.source_id = k.source_id "
        "AND r.copy_id = k.copy_id "
        "WHERE r.team_id = %s"
    )
    params: list[object] = [value for key in chunk for value in key]
    params.append(team_id)
    return sql, params
