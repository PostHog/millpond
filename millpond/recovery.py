"""Destination-scoped writer fencing, commit reconciliation, and checkpoints.

The writer ledger here exists for one job: make replay after a deletion
impossible to turn into a second publication, and make a checkpoint mean
something stronger than "the last flush call returned".

Scope
-----

Every durable record is keyed by a :class:`DestinationScope` — destination
catalog, table id, physical generation, and source stream.  A replacement
table has a new generation, a different destination has a different catalog
or table id, and another topic is another stream, so none of them can credit
one another's committed intervals, commit receipts, or checkpoints.  The
partition is part of every interval and checkpoint key.

Ownership
---------

One owner at a time holds an ownership generation for a scope.  This first
milestone targets scale-through-zero handoffs: stop the old owners, let the
new owner acquire a higher generation and reconcile every outstanding flush
against the destination, then start consuming.  The old generation is fenced
at every ledger write, including exclusion recording and checkpoint
advancement.  Live handoffs also need the destination catalog to validate
the generation at commit; that catalog-side guard is deliberately not
claimed here.

Commit reconciliation
---------------------

Before submitting a flush, the writer durably records its source stream,
partitions, and exact offset ranges as a pending attempt.  After the sink
confirms publication the writer marks the attempt committed and records the
committed intervals.  If the process dies between those two steps, the next
owner finds the pending attempt and asks the sink for its definitive outcome
before forming any new batch.  A committed attempt advances the checkpoint
without another append; a definitively uncommitted attempt is aborted and
the source range is replayed once.

Checkpoints
-----------

A checkpoint advances only over a contiguous prefix whose source positions
are either delivered records with a durable outcome for every expected copy,
or explicitly confirmed sparse positions.  Valid outcomes are: committed
exactly once, already handled by a closed committed range, outside the
sink's recorded selection, excluded by a verified sealed deletion or
permanent team block, or rejected for a missing/invalid team id.  A later
offset never implies coverage of a gap, and an expired exclusion never
satisfies a checkpoint.

Verified exclusions
-------------------

Rows removed before publication are excluded against a :class:`SealedSelection`
(team, sealed copy identities, inclusive source-clock cutoff, deletion
revision, and replay expiry).  The exclusion is recorded per offset and
stable copy identity, under the same ownership check as every other write.
On restart an exclusion is reusable only for that exact copy; empty output
alone never advances a checkpoint, and excluding rows does not discharge
staging cleanup (which lives outside this module).
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import sqlite3
import time
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

log = logging.getLogger(__name__)

_COMMIT_NAMESPACE = uuid.UUID("7b0f6f3e-4c4a-5a25-9d2f-1a8f3c6b9e21")
_SQLITE_INT64_MAX = (1 << 63) - 1
_CHECKPOINT_BATCH_SIZE = 512
_VALID_OUTCOMES = frozenset({"committed", "already_handled", "outside_selection", "excluded", "rejected"})
STATE_PREPARING = "preparing"
STATE_UNCERTAIN = "uncertain"
_OPEN_FLUSH_STATES = (STATE_PREPARING, STATE_UNCERTAIN)


class FencedError(RuntimeError):
    """The writer's ownership generation is no longer current."""


class ReconciliationPending(RuntimeError):
    """An outstanding flush has no definitive outcome yet."""


class AlreadyCommittedError(RuntimeError):
    """A flush range is already durably committed for this scope."""


class OverlappingCommittedRangeError(RuntimeError):
    """A new flush overlaps a committed interval; subtract it before writing."""


class DestinationChangedError(RuntimeError):
    """The live destination scope no longer matches the bound ownership scope."""


class OutcomeConflictError(ValueError):
    """A copy already has a different durable outcome."""


class InvalidExclusionError(ValueError):
    """An exclusion did not verify against its sealed selection/cutoff."""


class UnsupportedRecoveryTransformError(RuntimeError):
    """A transformation can drop or change rows without per-copy proof."""


@dataclass(frozen=True)
class DestinationScope:
    """Destination identity every recovery record is scoped to."""

    catalog: str
    table_id: str
    generation: str
    stream: str
    #: Stable Kafka stream identity (cluster id and topic incarnation id).
    #: A recreated topic or a move to another cluster can reuse the topic
    #: name and offset values, so the name alone is not a stream identity.
    stream_identity: str | None = None

    @property
    def key(self) -> str:
        fields: list[str | None] = [self.catalog, self.table_id, self.generation, self.stream]
        if self.stream_identity is not None:
            fields.append(self.stream_identity)
        raw = json.dumps(fields, separators=(",", ":"), sort_keys=False)
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class OwnershipToken:
    scope: DestinationScope
    generation: int
    owner_id: str


@dataclass(frozen=True)
class OffsetRange:
    topic: str
    partition: int
    first: int
    last: int

    def __post_init__(self) -> None:
        if self.partition < 0:
            raise ValueError(f"partition must be non-negative, got {self.partition}")
        if self.first < 0 or self.last < self.first or self.last >= _SQLITE_INT64_MAX:
            raise ValueError(f"invalid offset range {self.first}-{self.last}")

    def to_wire(self) -> list[Any]:
        return [self.topic, self.partition, self.first, self.last]

    @classmethod
    def from_wire(cls, value: Sequence[Any]) -> OffsetRange:
        topic, partition, first, last = value
        return cls(str(topic), int(partition), int(first), int(last))


def _normalize_staged_team_id(value: object) -> str:
    if isinstance(value, bool):
        raise ValueError("staged copy team_id must be a positive integer")
    if isinstance(value, int):
        if value <= 0 or value > _SQLITE_INT64_MAX:
            raise ValueError("staged copy team_id must be a positive SQLite int64")
        return str(value)
    if isinstance(value, str) and value.isascii() and value.isdigit() and not value.startswith("0"):
        parsed = int(value)
        if parsed <= 0 or parsed > _SQLITE_INT64_MAX:
            raise ValueError("staged copy team_id must be a positive SQLite int64")
        return str(parsed)
    raise ValueError("staged copy team_id must be a positive integer")


def _valid_staged_receipt_id(value: object) -> bool:
    if not isinstance(value, str) or not value or "\x00" in value:
        return False
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return len(encoded) <= 512


@dataclass(frozen=True)
class PublishedCopy:
    """One stable copy identity proven published at a source offset."""

    topic: str
    partition: int
    offset: int
    copy_id: str

    def to_wire(self) -> list[Any]:
        return [self.topic, self.partition, self.offset, self.copy_id]

    @classmethod
    def from_wire(cls, value: Sequence[Any]) -> PublishedCopy:
        topic, partition, offset, copy_id = value
        return cls(str(topic), int(partition), int(offset), str(copy_id))


@dataclass(frozen=True)
class StagedPlanCopy:
    """Full staged identity plus Kafka coordinates for a recovery plan entry."""

    topic: str
    partition: int
    offset: int
    team_id: str
    source_id: str
    copy_id: str

    def __post_init__(self) -> None:
        if not isinstance(self.topic, str) or not self.topic:
            raise ValueError("staged plan topic must be a non-empty string")
        if type(self.partition) is not int or self.partition < 0:
            raise ValueError("staged plan partition must be a non-negative integer")
        if type(self.offset) is not int or self.offset < 0:
            raise ValueError("staged plan offset must be a non-negative integer")
        object.__setattr__(self, "team_id", _normalize_staged_team_id(self.team_id))
        if not _valid_staged_receipt_id(self.source_id):
            raise ValueError("staged plan source_id must be a valid receipt id")
        if not _valid_staged_receipt_id(self.copy_id):
            raise ValueError("staged plan copy_id must be a valid receipt id")

    @property
    def delivery_key(self) -> tuple[str, int, int, str]:
        return (self.topic, self.partition, self.offset, self.copy_id)

    @property
    def projection(self) -> PublishedCopy:
        return PublishedCopy(self.topic, self.partition, self.offset, self.copy_id)

    def to_wire(self) -> list[Any]:
        return [self.topic, self.partition, self.offset, self.team_id, self.source_id, self.copy_id]

    @classmethod
    def from_wire(cls, value: Sequence[Any]) -> StagedPlanCopy:
        if len(value) != 6:
            raise ValueError(f"staged plan copy must have 6 fields, got {len(value)}")
        topic, partition, offset, team_id, source_id, copy_id = value
        return cls(
            str(topic),
            int(partition),
            int(offset),
            team_id,
            str(source_id),
            str(copy_id),
        )


def _copy_delivery_key(copy: PublishedCopy | StagedPlanCopy) -> tuple[str, int, int, str]:
    return (copy.topic, copy.partition, copy.offset, copy.copy_id)


def _staged_plan_key(copy: StagedPlanCopy) -> tuple[Any, ...]:
    return (copy.topic, copy.partition, copy.offset, copy.team_id, copy.source_id, copy.copy_id)


def _staged_plan_projection(plan: tuple[StagedPlanCopy, ...]) -> tuple[PublishedCopy, ...]:
    return tuple(
        sorted((entry.projection for entry in plan), key=lambda c: (c.topic, c.partition, c.offset, c.copy_id))
    )


def _validate_staged_plan_projection(
    staged_plan: tuple[StagedPlanCopy, ...],
    planned: tuple[PublishedCopy, ...],
) -> None:
    if not staged_plan:
        return
    delivery_keys = [entry.delivery_key for entry in staged_plan]
    if len(delivery_keys) != len(set(delivery_keys)):
        raise UnsupportedRecoveryTransformError("staged recovery plan contains duplicate delivery coordinates")
    if _staged_plan_projection(staged_plan) != planned:
        raise UnsupportedRecoveryTransformError(
            "staged recovery plan does not match the planned published-copy projections"
        )


def deterministic_copy_id(topic: str, partition: int, offset: int) -> str:
    """The stable copy identity derived from a source position."""
    return f"{topic}:{partition}:{offset}"


@dataclass(frozen=True)
class FlushAttempt:
    scope: DestinationScope
    flush_id: str
    ranges: tuple[OffsetRange, ...]
    commit_key: str | None
    state: str
    generation: int
    planned_copies: tuple[PublishedCopy, ...] = ()
    exact: bool = False
    already_handled_copies: tuple[tuple[PublishedCopy, PublishedCopy], ...] = ()
    staged_plan: tuple[StagedPlanCopy, ...] = ()
    staged_evidence_digest: str | None = None

    @property
    def key_plan(self) -> tuple[PublishedCopy | StagedPlanCopy, ...]:
        """Plan entries passed to the sink's commit-key verifier."""
        return self.staged_plan if self.staged_plan else self.planned_copies

    @property
    def published_plan_copies(self) -> tuple[PublishedCopy | StagedPlanCopy, ...]:
        """Planned entries excluding verified duplicate deliveries handled elsewhere."""
        handled = {_copy_delivery_key(duplicate) for duplicate, _committed in self.already_handled_copies}
        plan: tuple[PublishedCopy | StagedPlanCopy, ...] = self.staged_plan if self.staged_plan else self.planned_copies
        return tuple(entry for entry in plan if _copy_delivery_key(entry) not in handled)


@dataclass(frozen=True)
class CheckpointState:
    topic: str
    partition: int
    start_offset: int | None
    next_position: int | None
    committed_offset: int
    updated_at: float


@dataclass(frozen=True)
class SealedSelection:
    """A sealed deletion selection plus its applicable cutoff and expiry.

    ``copy_ids`` are stable copy identities sealed by the selection.  An
    empty set with ``permanent=True`` matches every copy of the team (a
    permanent team write block).  ``cutoff_us`` is an inclusive source-clock
    cutoff; the row-conversion layer owns extracting the clock and its
    presence marker.  A documented legacy null (present marker true, value
    null) passes the cutoff; an absent field does not.
    """

    revision: str
    team_id: int
    copy_ids: frozenset[str] = frozenset()
    cutoff_us: int | None = None
    expires_at: float | None = None
    permanent: bool = False

    def __post_init__(self) -> None:
        if not self.revision:
            raise ValueError("sealed selection requires a deletion revision")
        if self.permanent:
            if self.expires_at is not None:
                raise ValueError("a permanent team block cannot expire")
            if self.cutoff_us is not None:
                raise ValueError("a permanent team block has no cutoff")
        else:
            if not self.copy_ids:
                raise ValueError("a temporary sealed selection requires sealed copy identities")
            if self.cutoff_us is None:
                raise ValueError("a temporary sealed selection requires a source-clock cutoff")
            if self.expires_at is None:
                raise ValueError("a temporary sealed selection requires an expiry")
            if (
                isinstance(self.expires_at, bool)
                or not isinstance(self.expires_at, (int, float))
                or not math.isfinite(self.expires_at)
            ):
                raise ValueError("a temporary sealed selection requires a finite expiry")
            if self.cutoff_us < 0:
                raise ValueError("a temporary sealed selection cutoff must be non-negative")

    def matches(
        self,
        *,
        team_id: int,
        copy_id: str,
        source_clock_us: int | None,
        source_clock_present: bool,
    ) -> bool:
        if not isinstance(source_clock_present, bool):
            raise ValueError("source_clock_present must be an explicit boolean")
        if team_id != self.team_id:
            return False
        if not copy_id:
            return False
        if self.copy_ids and copy_id not in self.copy_ids:
            return False
        if self.permanent:
            return True
        if not source_clock_present:
            return False
        # A documented legacy null (the field was present with value null)
        # passes the cutoff; an absent field does not.
        if source_clock_us is None:
            return True
        return source_clock_us <= self.cutoff_us


def _normalize_ranges(ranges: Iterable[OffsetRange | Sequence[Any]]) -> tuple[OffsetRange, ...]:
    out: list[OffsetRange] = []
    for item in ranges:
        if isinstance(item, OffsetRange):
            out.append(item)
        else:
            out.append(OffsetRange.from_wire(item))
    return tuple(sorted(out, key=lambda r: (r.topic, r.partition, r.first, r.last)))


def _derive_legacy_commit_key(
    scope: DestinationScope,
    ranges: Iterable[OffsetRange | Sequence[Any]],
    *,
    planned_copies: Iterable[PublishedCopy | Sequence[Any]] | None = None,
) -> str:
    """The original newline-delimited key encoding, kept for pending attempts.

    Pending attempts written by older writers carry this key and may still
    have a matching receipt on the destination, so reconciliation accepts
    it alongside the canonical encoding below.
    """
    normalized = _normalize_ranges(ranges)
    lines = [
        scope.key,
        *(f"{r.topic}:{r.partition}:{r.first}-{r.last}" for r in normalized),
    ]
    if planned_copies is not None:
        copies = _normalize_published_copies(planned_copies)
        lines.append("recovery-plan-v1")
        lines.extend(f"copy:{c.topic}:{c.partition}:{c.offset}:{c.copy_id}" for c in copies)
    name = "\n".join(lines)
    return str(uuid.uuid5(_COMMIT_NAMESPACE, name))


def derive_commit_key(
    scope: DestinationScope,
    ranges: Iterable[OffsetRange | Sequence[Any]],
    *,
    planned_copies: Iterable[PublishedCopy | Sequence[Any]] | None = None,
) -> str:
    """Deterministic commit key scoped to destination and exact ranges.

    When ``planned_copies`` is supplied the key also binds the exact
    submitted copy set: a receipt under this key can only belong to a
    commit whose range endpoints and payload copies match this plan.
    The plan is encoded as canonical JSON so arbitrary copy IDs
    (including delimiters and newlines) cannot alias another plan.  A
    legacy filtered writer's receipt uses a different key namespace and
    cannot satisfy it.
    """
    normalized = _normalize_ranges(ranges)
    if planned_copies is None:
        return _derive_legacy_commit_key(scope, normalized)
    copies = _normalize_published_copies(planned_copies)
    payload = {
        "version": 2,
        "scope": scope.key,
        "ranges": [r.to_wire() for r in normalized],
        "planned_copies": [c.to_wire() for c in copies],
    }
    name = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return str(uuid.uuid5(_COMMIT_NAMESPACE, name))


def commit_key_matches_plan(
    scope: DestinationScope,
    ranges: Iterable[OffsetRange | Sequence[Any]],
    planned_copies: Iterable[PublishedCopy | Sequence[Any]] | None,
    commit_key: str | None,
) -> bool:
    """Whether ``commit_key`` names this exact plan under a supported encoding."""
    if commit_key is None:
        return False
    expected = derive_commit_key(scope, ranges, planned_copies=planned_copies)
    if commit_key == expected:
        return True
    return commit_key == _derive_legacy_commit_key(scope, ranges, planned_copies=planned_copies)


def commit_key_matches_sink(
    sink: Any,
    scope: DestinationScope,
    ranges: Iterable[OffsetRange | Sequence[Any]],
    planned_copies: Iterable[PublishedCopy | Sequence[Any]] | None,
    commit_key: str | None,
) -> bool:
    """Whether ``commit_key`` binds this plan according to the sink's own semantics.

    Staged sinks expose a staged-only verifier that rejects ordinary writer
    keys and legacy recovery keys; other sinks keep the recovery plan check.
    """
    normalized = tuple((r.topic, r.partition, r.first, r.last) for r in _normalize_ranges(ranges))
    verifier = getattr(sink, "commit_key_matches", None)
    if callable(verifier):
        try:
            return bool(verifier(scope, normalized, planned_copies, commit_key))
        except Exception:
            return False
    return commit_key_matches_plan(scope, normalized, planned_copies, commit_key)


def _flush_key(scope_key: str, ranges: tuple[OffsetRange, ...]) -> str:
    raw = json.dumps([scope_key, [r.to_wire() for r in ranges]], separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _normalize_published_copies(
    copies: Iterable[PublishedCopy | Sequence[Any]] | None,
) -> tuple[PublishedCopy, ...]:
    if copies is None:
        return ()
    out: list[PublishedCopy] = []
    for item in copies:
        if isinstance(item, PublishedCopy):
            out.append(item)
        else:
            out.append(PublishedCopy.from_wire(item))
    return tuple(sorted(out, key=lambda c: (c.topic, c.partition, c.offset, c.copy_id)))


def _normalize_staged_plan(
    plan: Iterable[StagedPlanCopy | Sequence[Any]] | None,
) -> tuple[StagedPlanCopy, ...]:
    if plan is None:
        return ()
    out: list[StagedPlanCopy] = []
    for item in plan:
        if isinstance(item, StagedPlanCopy):
            out.append(item)
        else:
            out.append(StagedPlanCopy.from_wire(item))
    return tuple(sorted(out, key=lambda c: (c.topic, c.partition, c.offset, c.team_id, c.source_id, c.copy_id)))


def _normalize_already_handled_copies(
    pairs: Iterable[tuple[PublishedCopy | Sequence[Any], PublishedCopy | Sequence[Any]]] | None,
) -> tuple[tuple[PublishedCopy, PublishedCopy], ...]:
    if pairs is None:
        return ()
    out: list[tuple[PublishedCopy, PublishedCopy]] = []
    seen: set[tuple[str, int, int, str]] = set()
    for item in pairs:
        if len(item) != 2:
            raise ValueError("already-handled copy entries require a duplicate and committed copy")
        duplicate = item[0] if isinstance(item[0], PublishedCopy) else PublishedCopy.from_wire(item[0])
        committed = item[1] if isinstance(item[1], PublishedCopy) else PublishedCopy.from_wire(item[1])
        key = _copy_delivery_key(duplicate)
        if key in seen:
            raise ValueError(f"duplicate already-handled copy entry {duplicate!r}")
        seen.add(key)
        out.append((duplicate, committed))
    return tuple(
        sorted(
            out,
            key=lambda pair: (
                pair[0].topic,
                pair[0].partition,
                pair[0].offset,
                pair[0].copy_id,
                pair[1].offset,
            ),
        )
    )


def _validate_already_handled_plan(
    pairs: tuple[tuple[PublishedCopy, PublishedCopy], ...],
    planned: tuple[PublishedCopy, ...],
    ranges: tuple[OffsetRange, ...],
    *,
    staged_plan: tuple[StagedPlanCopy, ...] = (),
) -> None:
    _validate_staged_plan_projection(staged_plan, planned)
    plan_ids = {_copy_delivery_key(c) for c in planned}
    staged_by_delivery: dict[tuple[str, int, int, str], StagedPlanCopy] = {}
    if staged_plan:
        staged_by_delivery = {entry.delivery_key: entry for entry in staged_plan}
    for duplicate, committed in pairs:
        duplicate_key = _copy_delivery_key(duplicate)
        committed_key = _copy_delivery_key(committed)
        if duplicate_key not in plan_ids or committed_key not in plan_ids:
            raise UnsupportedRecoveryTransformError(
                "already-handled duplicate and its committed copy must both belong to the publication plan"
            )
        if duplicate.topic != committed.topic:
            raise ValueError("already-handled duplicate must reference a committed copy in the same topic")
        if duplicate.copy_id != committed.copy_id:
            raise ValueError("already-handled duplicate must reference a committed copy with the same copy_id")
        if staged_plan:
            duplicate_entry = staged_by_delivery.get(duplicate_key)
            committed_entry = staged_by_delivery.get(committed_key)
            if duplicate_entry is None or committed_entry is None:
                raise UnsupportedRecoveryTransformError(
                    "already-handled duplicate is missing from the staged recovery plan"
                )
            if (
                duplicate_entry.team_id != committed_entry.team_id
                or duplicate_entry.source_id != committed_entry.source_id
                or duplicate_entry.copy_id != committed_entry.copy_id
            ):
                raise ValueError(
                    "already-handled duplicate must reference a committed copy with the same staged identity"
                )
        elif duplicate.partition != committed.partition:
            raise ValueError("already-handled duplicate must reference a committed copy in the same partition")
        if duplicate_key == committed_key:
            raise ValueError("already-handled duplicate must reference a different committed delivery")
        if not any(
            r.topic == duplicate.topic and r.partition == duplicate.partition and r.first <= duplicate.offset <= r.last
            for r in ranges
        ):
            raise ValueError(f"already-handled copy {duplicate!r} is outside flush attempt ranges")


def _require_attempt_matches_stored(
    attempt: FlushAttempt,
    ranges: tuple[OffsetRange, ...],
    planned: tuple[PublishedCopy, ...],
    stored_key: str | None,
    *,
    exact: bool,
    staged_plan: tuple[StagedPlanCopy, ...] = (),
    handled: tuple[tuple[PublishedCopy, PublishedCopy], ...] = (),
) -> None:
    if (
        _normalize_ranges(attempt.ranges) != ranges
        or _normalize_published_copies(attempt.planned_copies) != planned
        or _normalize_staged_plan(attempt.staged_plan) != staged_plan
        or _normalize_already_handled_copies(attempt.already_handled_copies) != handled
        or attempt.commit_key != stored_key
        or bool(attempt.exact) != exact
    ):
        raise OutcomeConflictError(
            f"flush attempt {attempt.flush_id} callback does not match the stored submission plan; "
            "refusing to mark a superseded or different attempt"
        )


def _offset_spans(offsets: Iterable[int]) -> list[tuple[int, int]]:
    if isinstance(offsets, range):
        if len(offsets) == 0:
            return []
        if offsets.step == 1:
            first, last = offsets.start, offsets.stop - 1
            if first < 0 or last < first:
                raise ValueError("offset must be non-negative")
            return [(first, last)]
        values = sorted(set(offsets))
    else:
        values = sorted({int(offset) for offset in offsets})
    spans: list[tuple[int, int]] = []
    for value in values:
        if value < 0:
            raise ValueError("offset must be non-negative")
        if spans and value == spans[-1][1] + 1:
            spans[-1] = (spans[-1][0], value)
        else:
            spans.append((value, value))
    return spans


def _coalesce_sparse_spans(spans: Iterable[Sequence[Any]]) -> tuple[tuple[str, int, int, int], ...]:
    """Validate and merge adjacent/overlapping sparse spans per partition."""
    parsed: list[tuple[str, int, int, int]] = []
    for span in spans:
        if len(span) != 4:
            raise ValueError(f"invalid sparse span {span!r}")
        topic, partition, first, last = span
        offset_range = OffsetRange(str(topic), int(partition), int(first), int(last))
        parsed.append((offset_range.topic, offset_range.partition, offset_range.first, offset_range.last))
    parsed.sort(key=lambda item: (item[0], item[1], item[2], item[3]))
    merged: list[tuple[str, int, int, int]] = []
    for topic, partition, first, last in parsed:
        if merged and merged[-1][0] == topic and merged[-1][1] == partition and first <= merged[-1][3] + 1:
            previous = merged[-1]
            merged[-1] = (previous[0], previous[1], previous[2], max(previous[3], last))
        else:
            merged.append((topic, partition, first, last))
    return tuple(merged)


def _merge_bounded_spans(
    conn: sqlite3.Connection,
    *,
    table: str,
    key_where: str,
    key_params: tuple[Any, ...],
    first: int,
    last: int,
) -> tuple[int, int]:
    """Merge adjacent/overlapping spans using nearest-neighbor lookups only."""
    predecessor = conn.execute(
        f"""
        SELECT first_offset, last_offset FROM {table}
        WHERE {key_where} AND first_offset <= ?
        ORDER BY first_offset DESC, last_offset DESC
        LIMIT 1
        """,
        (*key_params, first),
    ).fetchone()
    merged_first, merged_last = first, last
    old_rows: set[tuple[int, int]] = set()
    scan_after = first - 1
    if predecessor is not None:
        pred_first, pred_last = int(predecessor[0]), int(predecessor[1])
        scan_after = pred_first
        if pred_last >= first - 1:
            merged_first = min(merged_first, pred_first)
            merged_last = max(merged_last, pred_last)
            old_rows.add((pred_first, pred_last))
    while True:
        following = conn.execute(
            f"""
            SELECT first_offset, last_offset FROM {table}
            WHERE {key_where} AND first_offset > ? AND first_offset <= ?
            ORDER BY first_offset, last_offset
            """,
            (*key_params, scan_after, merged_last + 1),
        ).fetchall()
        if not following:
            break
        for old_first, old_last in following:
            old_first, old_last = int(old_first), int(old_last)
            merged_first = min(merged_first, old_first)
            merged_last = max(merged_last, old_last)
            old_rows.add((old_first, old_last))
        scan_after = int(following[-1][0])
    for old_first, old_last in old_rows:
        conn.execute(
            f"""
            DELETE FROM {table}
            WHERE {key_where} AND first_offset = ? AND last_offset = ?
            """,
            (*key_params, old_first, old_last),
        )
    return merged_first, merged_last


class RecoveryLedger:
    """Durable SQLite ledger for ownership, flush attempts, outcomes and checkpoints."""

    def __init__(self, path: str | Path, *, now: Callable[[], float] = time.time) -> None:
        self._path = str(path)
        if self._path != ":memory:":
            Path(self._path).parent.mkdir(parents=True, exist_ok=True)
        self._now = now
        self._conn = sqlite3.connect(self._path, isolation_level=None, timeout=30.0)
        self._conn.execute("PRAGMA busy_timeout = 30000")
        if self._path != ":memory:":
            self._conn.execute("PRAGMA journal_mode = WAL")
        self._conn.execute("PRAGMA synchronous = FULL")
        self._create_schema()

    def _create_schema(self) -> None:
        self._conn.executescript(
            """
                CREATE TABLE IF NOT EXISTS ownership (
                    scope_key TEXT PRIMARY KEY,
                    generation INTEGER NOT NULL,
                    owner_id TEXT NOT NULL,
                    acquired_at REAL NOT NULL,
                    released_at REAL
                );
                CREATE TABLE IF NOT EXISTS flushes (
                    flush_id TEXT PRIMARY KEY,
                    scope_key TEXT NOT NULL,
                    flush_key TEXT NOT NULL,
                    generation INTEGER NOT NULL,
                    owner_id TEXT NOT NULL,
                    ranges_json TEXT NOT NULL,
                    planned_copies_json TEXT NOT NULL DEFAULT '[]',
                    staged_plan_json TEXT NOT NULL DEFAULT '[]',
                    already_handled_copies_json TEXT NOT NULL DEFAULT '[]',
                    exact INTEGER NOT NULL DEFAULT 0,
                    commit_key TEXT,
                    staged_evidence_digest TEXT,
                    state TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    resolved_at REAL
                );
                CREATE INDEX IF NOT EXISTS flushes_scope_state
                    ON flushes(scope_key, state);
                CREATE INDEX IF NOT EXISTS flushes_scope_key
                    ON flushes(scope_key, flush_key);
                CREATE TABLE IF NOT EXISTS committed_intervals (
                    scope_key TEXT NOT NULL,
                    topic TEXT NOT NULL,
                    partition_id INTEGER NOT NULL,
                    first_offset INTEGER NOT NULL,
                    last_offset INTEGER NOT NULL,
                    flush_id TEXT NOT NULL,
                    PRIMARY KEY (scope_key, topic, partition_id, first_offset, last_offset, flush_id)
                );
                CREATE TABLE IF NOT EXISTS committed_copies (
                    scope_key TEXT NOT NULL,
                    topic TEXT NOT NULL,
                    partition_id INTEGER NOT NULL,
                    offset_value INTEGER NOT NULL,
                    copy_id TEXT NOT NULL,
                    flush_id TEXT NOT NULL,
                    PRIMARY KEY (scope_key, topic, partition_id, offset_value, copy_id)
                );
                CREATE TABLE IF NOT EXISTS deterministic_committed_ranges (
                    scope_key TEXT NOT NULL,
                    topic TEXT NOT NULL,
                    partition_id INTEGER NOT NULL,
                    first_offset INTEGER NOT NULL,
                    last_offset INTEGER NOT NULL,
                    PRIMARY KEY (scope_key, topic, partition_id, first_offset, last_offset)
                );
                CREATE TABLE IF NOT EXISTS sparse_ranges (
                    scope_key TEXT NOT NULL,
                    topic TEXT NOT NULL,
                    partition_id INTEGER NOT NULL,
                    first_offset INTEGER NOT NULL,
                    last_offset INTEGER NOT NULL,
                    PRIMARY KEY (scope_key, topic, partition_id, first_offset, last_offset)
                );
                CREATE TABLE IF NOT EXISTS deliveries (
                    scope_key TEXT NOT NULL,
                    topic TEXT NOT NULL,
                    partition_id INTEGER NOT NULL,
                    offset_value INTEGER NOT NULL,
                    kind TEXT NOT NULL,
                    copies_json TEXT NOT NULL,
                    PRIMARY KEY (scope_key, topic, partition_id, offset_value)
                );
                CREATE TABLE IF NOT EXISTS outcomes (
                    scope_key TEXT NOT NULL,
                    topic TEXT NOT NULL,
                    partition_id INTEGER NOT NULL,
                    offset_value INTEGER NOT NULL,
                    copy_id TEXT NOT NULL,
                    outcome TEXT NOT NULL,
                    deletion_revision TEXT,
                    reason TEXT,
                    expires_at REAL,
                    flush_id TEXT,
                    recorded_at REAL NOT NULL,
                    PRIMARY KEY (scope_key, topic, partition_id, offset_value, copy_id)
                );
                CREATE INDEX IF NOT EXISTS outcomes_excluded_expiry
                    ON outcomes(scope_key, topic, partition_id, expires_at)
                    WHERE outcome = 'excluded';
                CREATE INDEX IF NOT EXISTS outcomes_already_handled_reason
                    ON outcomes(scope_key, reason)
                    WHERE outcome = 'already_handled';
                CREATE TABLE IF NOT EXISTS checkpoints (
                    scope_key TEXT NOT NULL,
                    topic TEXT NOT NULL,
                    partition_id INTEGER NOT NULL,
                    start_offset INTEGER,
                    next_position INTEGER,
                    committed_offset INTEGER NOT NULL,
                    updated_at REAL NOT NULL,
                    PRIMARY KEY (scope_key, topic, partition_id)
                );
                CREATE TABLE IF NOT EXISTS bootstrap_sparse_ranges (
                    bootstrap_key TEXT NOT NULL,
                    topic TEXT NOT NULL,
                    partition_id INTEGER NOT NULL,
                    first_offset INTEGER NOT NULL,
                    last_offset INTEGER NOT NULL,
                    PRIMARY KEY (bootstrap_key, topic, partition_id, first_offset, last_offset)
                );
                CREATE TABLE IF NOT EXISTS bootstrap_fetch_positions (
                    bootstrap_key TEXT NOT NULL,
                    topic TEXT NOT NULL,
                    partition_id INTEGER NOT NULL,
                    start_offset INTEGER NOT NULL,
                    next_position INTEGER NOT NULL,
                    PRIMARY KEY (bootstrap_key, topic, partition_id)
                );
                """
        )
        columns = {row[1] for row in self._conn.execute("PRAGMA table_info(flushes)").fetchall()}
        if "already_handled_copies_json" not in columns:
            self._conn.execute("ALTER TABLE flushes ADD COLUMN already_handled_copies_json TEXT NOT NULL DEFAULT '[]'")
        if "staged_plan_json" not in columns:
            self._conn.execute("ALTER TABLE flushes ADD COLUMN staged_plan_json TEXT NOT NULL DEFAULT '[]'")
        if "staged_evidence_digest" not in columns:
            self._conn.execute("ALTER TABLE flushes ADD COLUMN staged_evidence_digest TEXT")
        # Rows written before preparation and uncertain submission were
        # separate states are uncertain: a commit request may have been sent.
        self._conn.execute("UPDATE flushes SET state = 'uncertain' WHERE state = 'pending'")

    @contextmanager
    def _tx(self):
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            yield self._conn
        except BaseException:
            self._conn.execute("ROLLBACK")
            raise
        else:
            self._conn.execute("COMMIT")

    def close(self) -> None:
        self._conn.close()

    def _require_owner(self, conn: sqlite3.Connection, token: OwnershipToken) -> None:
        row = conn.execute(
            "SELECT generation, owner_id, released_at FROM ownership WHERE scope_key = ?",
            (token.scope.key,),
        ).fetchone()
        if row is None or row[0] != token.generation or row[1] != token.owner_id or row[2] is not None:
            raise FencedError(
                f"writer {token.owner_id!r} generation {token.generation} is no longer the owner "
                f"of {token.scope.catalog}/{token.scope.table_id}/{token.scope.generation}/{token.scope.stream}"
            )

    def acquire(self, scope: DestinationScope, owner_id: str) -> OwnershipToken:
        if not owner_id:
            raise ValueError("owner_id is required")
        now = self._now()
        with self._tx() as conn:
            row = conn.execute("SELECT generation FROM ownership WHERE scope_key = ?", (scope.key,)).fetchone()
            generation = (row[0] + 1) if row is not None else 1
            conn.execute(
                """
                INSERT INTO ownership (scope_key, generation, owner_id, acquired_at, released_at)
                VALUES (?, ?, ?, ?, NULL)
                ON CONFLICT(scope_key) DO UPDATE SET
                    generation = excluded.generation,
                    owner_id = excluded.owner_id,
                    acquired_at = excluded.acquired_at,
                    released_at = NULL
                """,
                (scope.key, generation, owner_id, now),
            )
        return OwnershipToken(scope=scope, generation=generation, owner_id=owner_id)

    def release(self, token: OwnershipToken) -> None:
        now = self._now()
        with self._tx() as conn:
            self._require_owner(conn, token)
            conn.execute(
                "UPDATE ownership SET released_at = ? WHERE scope_key = ? AND generation = ? AND owner_id = ?",
                (now, token.scope.key, token.generation, token.owner_id),
            )

    def pending_flushes(self, scope: DestinationScope) -> list[FlushAttempt]:
        rows = self._conn.execute(
            """
            SELECT flush_id, ranges_json, commit_key, state, generation,
                   planned_copies_json, exact, already_handled_copies_json, staged_plan_json,
                   staged_evidence_digest
            FROM flushes
            WHERE scope_key = ? AND state IN (?, ?)
            ORDER BY created_at, flush_id
            """,
            (scope.key, STATE_PREPARING, STATE_UNCERTAIN),
        ).fetchall()
        return [self._attempt_from_row(scope, row) for row in rows]

    def _attempt_from_row(self, scope: DestinationScope, row: tuple[Any, ...]) -> FlushAttempt:
        (
            flush_id,
            ranges_json,
            commit_key,
            state,
            generation,
            planned_json,
            exact,
            handled_json,
            staged_json,
            staged_evidence_digest,
        ) = row
        ranges = tuple(OffsetRange.from_wire(r) for r in json.loads(ranges_json))
        planned = tuple(PublishedCopy.from_wire(c) for c in json.loads(planned_json or "[]"))
        handled = tuple(
            (PublishedCopy.from_wire(pair[0]), PublishedCopy.from_wire(pair[1]))
            for pair in json.loads(handled_json or "[]")
        )
        staged_plan = _normalize_staged_plan(json.loads(staged_json or "[]"))
        return FlushAttempt(
            scope=scope,
            flush_id=flush_id,
            ranges=ranges,
            commit_key=commit_key,
            state=state,
            generation=int(generation),
            planned_copies=planned,
            exact=bool(exact),
            already_handled_copies=handled,
            staged_plan=staged_plan,
            staged_evidence_digest=staged_evidence_digest,
        )

    def _committed_overlap(
        self,
        conn: sqlite3.Connection,
        scope_key: str,
        ranges: tuple[OffsetRange, ...],
    ) -> bool:
        for r in ranges:
            row = conn.execute(
                """
                SELECT last_offset FROM committed_intervals
                WHERE scope_key = ? AND topic = ? AND partition_id = ?
                  AND first_offset <= ?
                ORDER BY first_offset DESC, last_offset DESC
                LIMIT 1
                """,
                (scope_key, r.topic, r.partition, r.last),
            ).fetchone()
            if row is not None and int(row[0]) >= r.first:
                return True
            checkpoint = conn.execute(
                """
                SELECT start_offset, committed_offset FROM checkpoints
                WHERE scope_key = ? AND topic = ? AND partition_id = ?
                """,
                (scope_key, r.topic, r.partition),
            ).fetchone()
            if checkpoint is not None:
                start, committed = int(checkpoint[0]), int(checkpoint[1])
                if committed > start and r.first < committed and r.last >= start:
                    return True
        return False

    def _state_overlap(
        self,
        conn: sqlite3.Connection,
        scope_key: str,
        ranges: tuple[OffsetRange, ...],
        state: str,
        *,
        exclude_flush_id: str | None = None,
    ) -> OffsetRange | None:
        rows = conn.execute(
            "SELECT flush_id, ranges_json FROM flushes WHERE scope_key = ? AND state = ?",
            (scope_key, state),
        ).fetchall()
        for flush_id, ranges_json in rows:
            if exclude_flush_id is not None and flush_id == exclude_flush_id:
                continue
            for old in (OffsetRange.from_wire(x) for x in json.loads(ranges_json)):
                for r in ranges:
                    if (
                        r.topic == old.topic
                        and r.partition == old.partition
                        and r.first <= old.last
                        and old.first <= r.last
                    ):
                        return old
        return None

    def _unproven_overlap(
        self,
        conn: sqlite3.Connection,
        scope_key: str,
        ranges: tuple[OffsetRange, ...],
    ) -> OffsetRange | None:
        return self._state_overlap(conn, scope_key, ranges, "unproven")

    def _uncertain_overlap(
        self,
        conn: sqlite3.Connection,
        scope_key: str,
        ranges: tuple[OffsetRange, ...],
    ) -> OffsetRange | None:
        return self._state_overlap(conn, scope_key, ranges, STATE_UNCERTAIN)

    def _preparing_overlap(
        self,
        conn: sqlite3.Connection,
        scope_key: str,
        ranges: tuple[OffsetRange, ...],
    ) -> OffsetRange | None:
        return self._state_overlap(conn, scope_key, ranges, STATE_PREPARING)

    def _conflicting_planned_copy(
        self,
        conn: sqlite3.Connection,
        scope_key: str,
        planned: tuple[PublishedCopy, ...],
        ranges: tuple[OffsetRange, ...],
    ) -> tuple[PublishedCopy, str] | None:
        outcomes: dict[tuple[str, int, int], list[tuple[str, str, Any, Any, Any]]] = {}
        for r in ranges:
            rows = conn.execute(
                """
                SELECT topic, partition_id, offset_value, copy_id, outcome,
                       deletion_revision, reason, expires_at
                FROM outcomes
                WHERE scope_key = ? AND topic = ? AND partition_id = ?
                  AND offset_value BETWEEN ? AND ?
                """,
                (scope_key, r.topic, r.partition, r.first, r.last),
            ).fetchall()
            for topic, partition, offset, copy_id, outcome, deletion_revision, reason, expires_at in rows:
                outcomes.setdefault((topic, int(partition), int(offset)), []).append(
                    (copy_id, outcome, deletion_revision, reason, expires_at)
                )
        for copy in planned:
            for row_copy_id, outcome, deletion_revision, reason, expires_at in outcomes.get(
                (copy.topic, copy.partition, copy.offset), ()
            ):
                if row_copy_id not in (copy.copy_id, ""):
                    continue
                if outcome == "committed" and deletion_revision is None and reason is None and expires_at is None:
                    continue
                return copy, str(outcome)
        return None

    def _require_planned_copies_finalizable(
        self,
        conn: sqlite3.Connection,
        scope_key: str,
        planned: tuple[PublishedCopy, ...],
        ranges: tuple[OffsetRange, ...],
    ) -> None:
        conflicting = self._conflicting_planned_copy(conn, scope_key, planned, ranges)
        if conflicting is None:
            return
        copy, outcome = conflicting
        if outcome == "excluded":
            raise OutcomeConflictError(
                f"planned copy {copy!r} is covered by a verified exclusion; refusing to submit it"
            )
        raise OutcomeConflictError(
            f"planned copy {copy!r} already has conflicting outcome {outcome!r}; refusing to submit it"
        )

    def _copy_in_submitted_plan(
        self,
        conn: sqlite3.Connection,
        scope_key: str,
        topic: str,
        partition: int,
        offset: int,
        copy_id: str,
    ) -> bool:
        rows = conn.execute(
            "SELECT planned_copies_json FROM flushes WHERE scope_key = ? AND state = ?",
            (scope_key, STATE_UNCERTAIN),
        ).fetchall()
        for (planned_json,) in rows:
            for copy in _normalize_published_copies(json.loads(planned_json or "[]")):
                if (
                    copy.topic == topic
                    and copy.partition == partition
                    and copy.offset == offset
                    and copy.copy_id == copy_id
                ):
                    return True
        return False

    def begin_flush(
        self,
        token: OwnershipToken,
        ranges: Iterable[OffsetRange | Sequence[Any]],
        *,
        commit_key: str | None = None,
        planned_copies: Iterable[PublishedCopy | Sequence[Any]] | None = None,
        staged_plan: Iterable[StagedPlanCopy | Sequence[Any]] | None = None,
        already_handled_copies: Iterable[tuple[PublishedCopy | Sequence[Any], PublishedCopy | Sequence[Any]]]
        | None = None,
        exact: bool = False,
    ) -> FlushAttempt:
        normalized = _normalize_ranges(ranges)
        if not normalized:
            raise ValueError("a flush requires at least one offset range")
        normalized_staged_plan = _normalize_staged_plan(staged_plan)
        if normalized_staged_plan:
            projected = _staged_plan_projection(normalized_staged_plan)
            if planned_copies is None:
                planned = projected
            else:
                planned = _normalize_published_copies(planned_copies)
                if planned != projected:
                    raise UnsupportedRecoveryTransformError(
                        "staged recovery plan does not match the planned published-copy projections"
                    )
        else:
            planned = _normalize_published_copies(planned_copies)
        handled = _normalize_already_handled_copies(already_handled_copies)
        _validate_already_handled_plan(handled, planned, normalized, staged_plan=normalized_staged_plan)
        if commit_key is None and not normalized_staged_plan:
            commit_key = derive_commit_key(token.scope, normalized, planned_copies=planned)
        flush_key = _flush_key(token.scope.key, normalized)
        now = self._now()
        with self._tx() as conn:
            self._require_owner(conn, token)
            self._require_planned_copies_finalizable(conn, token.scope.key, planned, normalized)
            existing = conn.execute(
                """
                SELECT flush_id, ranges_json, commit_key, state, generation,
                       planned_copies_json, exact, already_handled_copies_json, staged_plan_json,
                       staged_evidence_digest
                FROM flushes
                WHERE scope_key = ? AND flush_key = ?
                ORDER BY CASE WHEN state = 'aborted' THEN 1 ELSE 0 END,
                         created_at DESC, flush_id DESC
                LIMIT 1
                """,
                (token.scope.key, flush_key),
            ).fetchone()
            if existing is not None:
                state = existing[3]
                if state in _OPEN_FLUSH_STATES:
                    stored_planned = _normalize_published_copies(json.loads(existing[5] or "[]"))
                    stored_handled = _normalize_already_handled_copies(
                        [
                            (PublishedCopy.from_wire(pair[0]), PublishedCopy.from_wire(pair[1]))
                            for pair in json.loads(existing[7] or "[]")
                        ]
                    )
                    stored_staged_plan = _normalize_staged_plan(json.loads(existing[8] or "[]"))
                    if (
                        existing[2] != commit_key
                        or bool(existing[6]) != bool(exact)
                        or stored_planned != planned
                        or stored_handled != handled
                        or stored_staged_plan != normalized_staged_plan
                    ):
                        raise OutcomeConflictError(
                            f"open flush range {normalized!r} has a different commit key, exactness "
                            "or publication plan; refusing to reuse it"
                        )
                    return self._attempt_from_row(token.scope, existing)
                if state == "committed":
                    raise AlreadyCommittedError(
                        f"flush range {normalized!r} is already committed for scope {token.scope.key}"
                    )
                if state == "unproven":
                    raise UnsupportedRecoveryTransformError(
                        f"flush range {normalized!r} was previously blocked as unproven"
                    )
                # An aborted attempt can be retried under the current owner.
                # A fresh flush ID keeps late callbacks from the aborted
                # attempt from resolving the replacement attempt, and removing
                # superseded aborted rows bounds storage during repeated holds.
                conn.execute(
                    "DELETE FROM flushes WHERE scope_key = ? AND flush_key = ? AND state = 'aborted'",
                    (token.scope.key, flush_key),
                )
            unproven = self._unproven_overlap(conn, token.scope.key, normalized)
            if unproven is not None:
                raise UnsupportedRecoveryTransformError(
                    f"flush range {normalized!r} overlaps unproven range {unproven!r}; "
                    "refusing to replay uncertain copies until the outcome is verified"
                )
            uncertain = self._uncertain_overlap(conn, token.scope.key, normalized)
            if uncertain is not None:
                raise UnsupportedRecoveryTransformError(
                    f"flush range {normalized!r} overlaps uncertain range {uncertain!r}; "
                    "refusing changed flush boundaries until the submission is reconciled"
                )
            preparing = self._preparing_overlap(conn, token.scope.key, normalized)
            if preparing is not None:
                raise UnsupportedRecoveryTransformError(
                    f"flush range {normalized!r} overlaps preparing range {preparing!r}; "
                    "retry the existing flush or wait for its preparation to finish"
                )
            if self._committed_overlap(conn, token.scope.key, normalized):
                raise OverlappingCommittedRangeError(
                    "flush ranges overlap committed intervals; subtract committed ranges before writing"
                )
            flush_id = str(uuid.uuid4())
            conn.execute(
                """
                INSERT INTO flushes
                    (flush_id, scope_key, flush_key, generation, owner_id, ranges_json,
                     planned_copies_json, staged_plan_json, already_handled_copies_json, exact,
                     commit_key, state, created_at, resolved_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
                """,
                (
                    flush_id,
                    token.scope.key,
                    flush_key,
                    token.generation,
                    token.owner_id,
                    json.dumps([r.to_wire() for r in normalized]),
                    json.dumps([c.to_wire() for c in planned]),
                    json.dumps([c.to_wire() for c in normalized_staged_plan]),
                    json.dumps([[dup.to_wire(), done.to_wire()] for dup, done in handled]),
                    int(exact),
                    commit_key,
                    STATE_PREPARING,
                    now,
                ),
            )
            return FlushAttempt(
                scope=token.scope,
                flush_id=flush_id,
                ranges=normalized,
                commit_key=commit_key,
                state=STATE_PREPARING,
                generation=token.generation,
                planned_copies=planned,
                exact=exact,
                already_handled_copies=handled,
                staged_plan=normalized_staged_plan,
            )

    def _merge_committed_interval(
        self,
        conn: sqlite3.Connection,
        scope_key: str,
        r: OffsetRange,
        flush_id: str,
    ) -> None:
        first, last = _merge_bounded_spans(
            conn,
            table="committed_intervals",
            key_where="scope_key = ? AND topic = ? AND partition_id = ?",
            key_params=(scope_key, r.topic, r.partition),
            first=r.first,
            last=r.last,
        )
        conn.execute(
            """
            INSERT OR IGNORE INTO committed_intervals
                (scope_key, topic, partition_id, first_offset, last_offset, flush_id)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (scope_key, r.topic, r.partition, first, last, flush_id),
        )

    def _merge_deterministic_range(
        self,
        conn: sqlite3.Connection,
        scope_key: str,
        topic: str,
        partition: int,
        first: int,
        last: int,
    ) -> None:
        merged_first, merged_last = _merge_bounded_spans(
            conn,
            table="deterministic_committed_ranges",
            key_where="scope_key = ? AND topic = ? AND partition_id = ?",
            key_params=(scope_key, topic, partition),
            first=first,
            last=last,
        )
        conn.execute(
            """
            INSERT OR IGNORE INTO deterministic_committed_ranges
                (scope_key, topic, partition_id, first_offset, last_offset)
            VALUES (?, ?, ?, ?, ?)
            """,
            (scope_key, topic, partition, merged_first, merged_last),
        )

    def _published_copy_in_ranges(self, attempt: FlushAttempt, copy: PublishedCopy) -> bool:
        return any(
            r.topic == copy.topic and r.partition == copy.partition and r.first <= copy.offset <= r.last
            for r in attempt.ranges
        )

    def _deliveries_in_ranges(
        self,
        conn: sqlite3.Connection,
        scope_key: str,
        ranges: tuple[OffsetRange, ...],
    ) -> list[tuple[str, int, int, str]]:
        found: list[tuple[str, int, int, str]] = []
        for r in ranges:
            rows = conn.execute(
                """
                SELECT topic, partition_id, offset_value, copies_json
                FROM deliveries
                WHERE scope_key = ? AND kind = 'record' AND topic = ? AND partition_id = ?
                  AND offset_value >= ? AND offset_value <= ?
                ORDER BY offset_value
                """,
                (scope_key, r.topic, r.partition, r.first, r.last),
            ).fetchall()
            found.extend(rows)
        return found

    def _has_non_commit_outcome(
        self,
        conn: sqlite3.Connection,
        scope_key: str,
        topic: str,
        partition: int,
        offset: int,
        copy_id: str,
        now: float,
    ) -> bool:
        rows = conn.execute(
            """
            SELECT copy_id, outcome, deletion_revision, reason, expires_at
            FROM outcomes
            WHERE scope_key = ? AND topic = ? AND partition_id = ?
              AND offset_value = ? AND copy_id IN (?, '')
            """,
            (scope_key, topic, partition, offset, copy_id),
        ).fetchall()
        for row_copy_id, outcome, deletion_revision, reason, expires_at in rows:
            if outcome == "excluded":
                if row_copy_id != copy_id or not deletion_revision:
                    continue
                if expires_at is not None and now >= expires_at:
                    continue
                return True
            if outcome == "already_handled":
                if row_copy_id != copy_id or not reason:
                    continue
                if not self._committed_copy_exists(conn, scope_key, topic, reason, copy_id):
                    continue
                return True
            if outcome in {"outside_selection", "rejected"}:
                if outcome == "rejected" and not reason:
                    continue
                return True
        return False

    def _has_expired_exclusion_outcome(
        self,
        conn: sqlite3.Connection,
        scope_key: str,
        topic: str,
        partition: int,
        offset: int,
        copy_id: str,
        now: float,
    ) -> bool:
        rows = conn.execute(
            """
            SELECT copy_id, outcome, deletion_revision, expires_at
            FROM outcomes
            WHERE scope_key = ? AND topic = ? AND partition_id = ?
              AND offset_value = ? AND copy_id IN (?, '')
            """,
            (scope_key, topic, partition, offset, copy_id),
        ).fetchall()
        for row_copy_id, outcome, deletion_revision, expires_at in rows:
            if (
                outcome == "excluded"
                and row_copy_id == copy_id
                and deletion_revision
                and expires_at is not None
                and now >= expires_at
            ):
                return True
        return False

    def mark_committed(
        self,
        token: OwnershipToken,
        attempt: FlushAttempt,
        *,
        published_copies: Iterable[PublishedCopy | StagedPlanCopy | Sequence[Any]] | None = None,
    ) -> None:
        """Mark an attempt committed and credit ONLY its exact submitted copy set.

        The durable ``planned_copies_json`` (and full staged plan for staged
        attempts) frozen before submission is the exact payload copy set
        bound into the commit key. A receipt under that key proves that exact
        set was published atomically; a caller cannot substitute a different
        subset after the fact. Ordinary recovery attempts name four-field
        ``(topic, partition, offset, copy_id)`` copies; staged attempts
        require full six-field ``(topic, partition, offset, team_id,
        source_id, copy_id)`` entries matching the durable staged plan, with
        verified duplicate deliveries handled separately. Every delivered
        copy in the attempt ranges must be either in the exact published set
        or carry a verified non-commit outcome (excluded, outside selection,
        already handled, rejected); an expired temporary exclusion leaves the
        checkpoint blocked until fresh evidence arrives instead of rolling
        back a sibling copy's publication proof. Anything else unaccounted
        fails closed and credits nothing.
        """
        now = self._now()
        with self._tx() as conn:
            self._require_owner(conn, token)
            row = conn.execute(
                "SELECT state, exact, ranges_json, planned_copies_json, staged_plan_json, "
                "already_handled_copies_json, commit_key FROM flushes "
                "WHERE flush_id = ? AND scope_key = ?",
                (attempt.flush_id, token.scope.key),
            ).fetchone()
            if row is None:
                raise ValueError(f"unknown flush attempt {attempt.flush_id}")
            state, exact = row[0], bool(row[1])
            stored_ranges = tuple(OffsetRange.from_wire(r) for r in json.loads(row[2]))
            ranges_by_partition: dict[tuple[str, int], list[OffsetRange]] = {}
            for stored_range in stored_ranges:
                ranges_by_partition.setdefault((stored_range.topic, stored_range.partition), []).append(stored_range)
            stored_plan = _normalize_published_copies(json.loads(row[3] or "[]"))
            stored_staged_plan = _normalize_staged_plan(json.loads(row[4] or "[]"))
            stored_handled = _normalize_already_handled_copies(
                [
                    (PublishedCopy.from_wire(pair[0]), PublishedCopy.from_wire(pair[1]))
                    for pair in json.loads(row[5] or "[]")
                ]
            )
            stored_key = row[6]
            _validate_staged_plan_projection(stored_staged_plan, stored_plan)
            _validate_already_handled_plan(stored_handled, stored_plan, stored_ranges, staged_plan=stored_staged_plan)
            _require_attempt_matches_stored(
                attempt,
                stored_ranges,
                stored_plan,
                stored_key,
                exact=exact,
                staged_plan=stored_staged_plan,
                handled=stored_handled,
            )
            plan_identities = [(c.topic, c.partition, c.offset, c.copy_id) for c in stored_plan]
            if len(plan_identities) != len(set(plan_identities)):
                raise UnsupportedRecoveryTransformError(
                    f"flush attempt {attempt.flush_id} publication plan contains duplicate copy identities; "
                    "refusing to credit it"
                )
            if state == "aborted":
                raise ValueError(f"flush attempt {attempt.flush_id} was aborted")
            if state == "unproven":
                raise UnsupportedRecoveryTransformError(f"flush attempt {attempt.flush_id} was blocked as unproven")
            if not exact:
                raise UnsupportedRecoveryTransformError(
                    f"flush attempt {attempt.flush_id} was not recorded as an exact row-preserving flush"
                )
            if state == "committed":
                return
            if state not in _OPEN_FLUSH_STATES:
                raise ValueError(f"flush attempt {attempt.flush_id} has invalid state {state!r}")
            if state != STATE_UNCERTAIN:
                raise UnsupportedRecoveryTransformError(
                    f"flush attempt {attempt.flush_id} has not been submitted (state {state!r}); "
                    "refusing to record committed proof"
                )
            if stored_staged_plan:
                staged_by_delivery = {entry.delivery_key: entry for entry in stored_staged_plan}
                handled_delivery_keys = {_copy_delivery_key(duplicate) for duplicate, _ in stored_handled}
                expected_published_staged = tuple(
                    entry for entry in stored_staged_plan if entry.delivery_key not in handled_delivery_keys
                )
                if published_copies is None:
                    published_staged = expected_published_staged
                else:
                    try:
                        published_staged = _normalize_staged_plan(published_copies)
                    except (TypeError, ValueError) as exc:
                        raise UnsupportedRecoveryTransformError(
                            "staged recovery publication requires full (topic, partition, offset, team_id, "
                            "source_id, copy_id) copies matching the staged plan"
                        ) from exc
                published = tuple(entry.projection for entry in published_staged)
                plan_identity_ids = {_staged_plan_key(entry) for entry in stored_staged_plan}
                published_identity_ids = {_staged_plan_key(entry) for entry in published_staged}
                validation_entries: tuple[PublishedCopy | StagedPlanCopy, ...] = published_staged
                expected_published_identity_ids = {_staged_plan_key(entry) for entry in expected_published_staged}
            else:
                handled_delivery_keys = {_copy_delivery_key(duplicate) for duplicate, _ in stored_handled}
                expected_published = tuple(
                    entry for entry in stored_plan if _copy_delivery_key(entry) not in handled_delivery_keys
                )
                if published_copies is None:
                    published = expected_published
                else:
                    try:
                        published = _normalize_published_copies(published_copies)
                    except (TypeError, ValueError) as exc:
                        raise UnsupportedRecoveryTransformError(
                            "ordinary recovery publication requires four-field published copies"
                        ) from exc
                published_staged = ()
                plan_identity_ids = {_copy_delivery_key(entry) for entry in stored_plan}
                published_identity_ids = {_copy_delivery_key(entry) for entry in published}
                staged_by_delivery = {}
                validation_entries = published
                expected_published_identity_ids = {_copy_delivery_key(entry) for entry in expected_published}
            published_ids = {_copy_delivery_key(copy) for copy in published}
            range_deliveries = [
                (topic, partition, offset, tuple(json.loads(copies_json)))
                for topic, partition, offset, copies_json in self._deliveries_in_ranges(
                    conn, token.scope.key, stored_ranges
                )
            ]
            delivered_by_position: dict[tuple[str, int, int], set[str]] = {}
            for topic, partition, offset, copies in range_deliveries:
                delivered_by_position.setdefault((topic, partition, offset), set()).update(copies)
            for copy in validation_entries:
                identity_key = _staged_plan_key(copy) if stored_staged_plan else _copy_delivery_key(copy)
                if identity_key not in plan_identity_ids:
                    raise UnsupportedRecoveryTransformError(
                        f"published copy {copy!r} is not in the durable publication plan for flush "
                        f"{attempt.flush_id}; refusing to credit it"
                    )
                if not any(
                    r.first <= copy.offset <= r.last for r in ranges_by_partition.get((copy.topic, copy.partition), ())
                ):
                    raise ValueError(f"published copy {copy!r} is outside flush attempt {attempt.flush_id} ranges")
                delivered = delivered_by_position.get((copy.topic, copy.partition, copy.offset))
                if delivered is None or copy.copy_id not in delivered:
                    raise ValueError(f"published copy {copy!r} is not an expected copy of a delivered record")
            if published_identity_ids != expected_published_identity_ids:
                raise UnsupportedRecoveryTransformError(
                    f"published copies for flush {attempt.flush_id} do not match the exact submitted copy set "
                    "bound into its commit key; refusing to credit a subset"
                )
            handled_ids: set[tuple[str, int, int, str]] = set()
            handled_identity_ids: set[tuple[Any, ...]] = set()
            for duplicate, committed in stored_handled:
                duplicate_key = _copy_delivery_key(duplicate)
                committed_key = _copy_delivery_key(committed)
                if stored_staged_plan:
                    duplicate_entry = staged_by_delivery.get(duplicate_key)
                    committed_entry = staged_by_delivery.get(committed_key)
                    if duplicate_entry is None or committed_entry is None:
                        raise UnsupportedRecoveryTransformError(
                            "already-handled duplicate is missing from the staged recovery plan"
                        )
                    if (
                        duplicate_entry.team_id != committed_entry.team_id
                        or duplicate_entry.source_id != committed_entry.source_id
                        or duplicate_entry.copy_id != committed_entry.copy_id
                    ):
                        raise ValueError(
                            "already-handled duplicate must reference a committed copy with the same staged identity"
                        )
                    duplicate_identity_key = _staged_plan_key(duplicate_entry)
                    committed_identity_key = _staged_plan_key(committed_entry)
                else:
                    duplicate_identity_key = duplicate_key
                    committed_identity_key = committed_key
                if duplicate_identity_key in published_identity_ids:
                    raise UnsupportedRecoveryTransformError(
                        f"duplicate copy {duplicate!r} cannot be both published and already handled"
                    )
                if committed_identity_key not in published_identity_ids:
                    raise UnsupportedRecoveryTransformError(
                        f"already-handled duplicate {duplicate!r} references committed copy "
                        f"{committed!r} that was not published by flush {attempt.flush_id}"
                    )
                delivered = delivered_by_position.get((duplicate.topic, duplicate.partition, duplicate.offset))
                if delivered is None or duplicate.copy_id not in delivered:
                    raise ValueError(
                        f"already-handled copy {duplicate!r} is not an expected copy of a delivered record"
                    )
                handled_ids.add(duplicate_key)
                handled_identity_ids.add(duplicate_identity_key)
            for topic, partition, offset, copies in range_deliveries:
                for copy_id in copies:
                    if (topic, partition, offset, copy_id) in published_ids:
                        continue
                    if (topic, partition, offset, copy_id) in handled_ids:
                        continue
                    if self._has_non_commit_outcome(conn, token.scope.key, topic, partition, offset, copy_id, now):
                        continue
                    if self._has_expired_exclusion_outcome(
                        conn, token.scope.key, topic, partition, offset, copy_id, now
                    ):
                        continue
                    raise UnsupportedRecoveryTransformError(
                        f"delivery {topic}:{partition}:{offset} copy {copy_id!r} is not accounted for "
                        "by a published copy or a verified non-commit outcome"
                    )
            conn.execute(
                "UPDATE flushes SET state = 'committed', resolved_at = ? WHERE flush_id = ?",
                (now, attempt.flush_id),
            )
            # Committed intervals cover only positions with a proven
            # published copy, never an unproven hole inside the flush's
            # planned range.
            proven: dict[tuple[str, int], set[int]] = {}
            for copy in published:
                proven.setdefault((copy.topic, copy.partition), set()).add(copy.offset)
            for (topic, partition), offsets in sorted(proven.items()):
                ordered = sorted(offsets)
                start = end = ordered[0]
                for offset in ordered[1:]:
                    if offset == end + 1:
                        end = offset
                        continue
                    self._merge_committed_interval(
                        conn, token.scope.key, OffsetRange(topic, partition, start, end), attempt.flush_id
                    )
                    start = end = offset
                self._merge_committed_interval(
                    conn, token.scope.key, OffsetRange(topic, partition, start, end), attempt.flush_id
                )
            deterministic: dict[tuple[str, int], set[int]] = {}
            for copy in published:
                if copy.copy_id == deterministic_copy_id(copy.topic, copy.partition, copy.offset):
                    deterministic.setdefault((copy.topic, copy.partition), set()).add(copy.offset)
                else:
                    conn.execute(
                        """
                        INSERT OR IGNORE INTO committed_copies
                            (scope_key, topic, partition_id, offset_value, copy_id, flush_id)
                        VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        (
                            token.scope.key,
                            copy.topic,
                            copy.partition,
                            copy.offset,
                            copy.copy_id,
                            attempt.flush_id,
                        ),
                    )
                self._upsert_outcome(
                    conn,
                    token,
                    copy.topic,
                    copy.partition,
                    copy.offset,
                    copy.copy_id,
                    "committed",
                    flush_id=attempt.flush_id,
                    now=now,
                )
            for (topic, partition), offsets in sorted(deterministic.items()):
                ordered = sorted(offsets)
                start = end = ordered[0]
                for offset in ordered[1:]:
                    if offset == end + 1:
                        end = offset
                        continue
                    self._merge_deterministic_range(conn, token.scope.key, topic, partition, start, end)
                    start = end = offset
                self._merge_deterministic_range(conn, token.scope.key, topic, partition, start, end)
            for duplicate, committed in stored_handled:
                self._upsert_outcome(
                    conn,
                    token,
                    duplicate.topic,
                    duplicate.partition,
                    duplicate.offset,
                    duplicate.copy_id,
                    "already_handled",
                    reason=(
                        f"committed-copy:{committed.topic}:{committed.partition}:{committed.offset}:{committed.copy_id}"
                    ),
                    now=now,
                )

    def mark_submitted(
        self,
        token: OwnershipToken,
        attempt: FlushAttempt,
        *,
        staged_evidence_digest: str | None = None,
    ) -> None:
        """Record that the catalog commit call is about to be issued.

        This durable transition separates a hard stop during preparation
        (``preparing``: no commit request exists, so a replacement may abort
        and retry) from an uncertain submission (``uncertain``: a request may
        have reached the catalog and must be reconciled against its receipt).
        Before transitioning it verifies that the commit key binds the
        durable exact submitted copy set, so a receipt can only credit the
        payload copies frozen before submission.
        """
        if staged_evidence_digest is not None and (
            not isinstance(staged_evidence_digest, str) or not staged_evidence_digest
        ):
            raise UnsupportedRecoveryTransformError("staged evidence digest must be a non-empty string")
        with self._tx() as conn:
            self._require_owner(conn, token)
            row = conn.execute(
                "SELECT state, exact, ranges_json, planned_copies_json, staged_plan_json, "
                "already_handled_copies_json, commit_key, staged_evidence_digest FROM flushes "
                "WHERE flush_id = ? AND scope_key = ?",
                (attempt.flush_id, token.scope.key),
            ).fetchone()
            if row is None:
                raise ValueError(f"unknown flush attempt {attempt.flush_id}")
            state, exact = row[0], bool(row[1])
            ranges = tuple(OffsetRange.from_wire(x) for x in json.loads(row[2]))
            planned = _normalize_published_copies(json.loads(row[3] or "[]"))
            staged_plan = _normalize_staged_plan(json.loads(row[4] or "[]"))
            handled = _normalize_already_handled_copies(
                [
                    (PublishedCopy.from_wire(pair[0]), PublishedCopy.from_wire(pair[1]))
                    for pair in json.loads(row[5] or "[]")
                ]
            )
            stored_key = row[6]
            stored_digest = row[7]
            _validate_staged_plan_projection(staged_plan, planned)
            _validate_already_handled_plan(handled, planned, ranges, staged_plan=staged_plan)
            _require_attempt_matches_stored(
                attempt,
                ranges,
                planned,
                stored_key,
                exact=exact,
                staged_plan=staged_plan,
                handled=handled,
            )
            if not exact:
                raise UnsupportedRecoveryTransformError(
                    f"flush attempt {attempt.flush_id} was not recorded as an exact row-preserving flush; "
                    "refusing to submit"
                )
            if state == STATE_UNCERTAIN:
                if staged_plan and staged_evidence_digest is not None and stored_digest is None:
                    conn.execute(
                        "UPDATE flushes SET staged_evidence_digest = ? WHERE flush_id = ?",
                        (staged_evidence_digest, attempt.flush_id),
                    )
                return
            if state != STATE_PREPARING:
                raise ValueError(f"flush attempt {attempt.flush_id} is already {state}")
            if staged_plan and staged_evidence_digest is not None and stored_digest is not None:
                if staged_evidence_digest != stored_digest:
                    raise UnsupportedRecoveryTransformError(
                        f"flush attempt {attempt.flush_id} staged evidence digest does not match its "
                        "recorded submission evidence; refusing to submit"
                    )
            self._require_planned_copies_finalizable(conn, token.scope.key, planned, ranges)
            plan_identities = [(c.topic, c.partition, c.offset, c.copy_id) for c in planned]
            if len(plan_identities) != len(set(plan_identities)):
                raise UnsupportedRecoveryTransformError(
                    f"flush attempt {attempt.flush_id} submitted copy plan contains duplicate copy identities; "
                    "refusing to submit"
                )
            if staged_plan:
                if not isinstance(stored_key, str) or not stored_key:
                    raise UnsupportedRecoveryTransformError(
                        f"staged flush attempt {attempt.flush_id} is missing its plan-bound commit key; "
                        "refusing to submit"
                    )
            else:
                canonical_key = derive_commit_key(token.scope, ranges, planned_copies=planned)
                if stored_key != canonical_key:
                    raise UnsupportedRecoveryTransformError(
                        f"flush attempt {attempt.flush_id} commit key does not bind its exact submitted copy set "
                        "under the canonical encoding; refusing to submit"
                    )
            planned_by_id = {(c.topic, c.partition, c.offset, c.copy_id): c for c in planned}
            unmatched = set(planned_by_id)
            now = self._now()
            for topic, partition, offset, copies_json in self._deliveries_in_ranges(conn, token.scope.key, ranges):
                for copy_id in json.loads(copies_json):
                    key = (topic, partition, offset, copy_id)
                    if key in planned_by_id:
                        unmatched.discard(key)
                        continue
                    if self._has_non_commit_outcome(conn, token.scope.key, topic, partition, offset, copy_id, now):
                        continue
                    raise UnsupportedRecoveryTransformError(
                        f"delivery {topic}:{partition}:{offset} copy {copy_id!r} is omitted from the exact "
                        "submitted copy set and has no verified non-commit outcome; refusing to submit"
                    )
            if unmatched:
                copy = next(c for key, c in planned_by_id.items() if key in unmatched)
                raise UnsupportedRecoveryTransformError(
                    f"planned copy {copy!r} is not an expected delivered copy inside the flush ranges; "
                    "refusing to submit"
                )
            for competing_state in (STATE_PREPARING, STATE_UNCERTAIN, "unproven"):
                overlap = self._state_overlap(
                    conn,
                    token.scope.key,
                    ranges,
                    competing_state,
                    exclude_flush_id=attempt.flush_id,
                )
                if overlap is not None:
                    raise UnsupportedRecoveryTransformError(
                        f"flush attempt {attempt.flush_id} overlaps {competing_state} range "
                        f"{overlap!r}; refusing to submit overlapping attempts"
                    )
            conn.execute(
                "UPDATE flushes SET state = ?, staged_evidence_digest = COALESCE(?, staged_evidence_digest) "
                "WHERE flush_id = ?",
                (STATE_UNCERTAIN, staged_evidence_digest, attempt.flush_id),
            )

    def mark_unproven(self, token: OwnershipToken, attempt: FlushAttempt) -> None:
        """Resolve an attempt as unproven without crediting any copy.

        Used when a sink reports fewer rows written than the flush carried:
        the range must neither retry (which could duplicate a partial
        publish) nor be credited by reconciliation.  The checkpoint stays
        blocked until an operator or verified recovery resolves the range.
        """
        now = self._now()
        with self._tx() as conn:
            self._require_owner(conn, token)
            row = conn.execute(
                "SELECT state, exact, ranges_json, planned_copies_json, staged_plan_json, "
                "already_handled_copies_json, commit_key FROM flushes "
                "WHERE flush_id = ? AND scope_key = ?",
                (attempt.flush_id, token.scope.key),
            ).fetchone()
            if row is None:
                raise ValueError(f"unknown flush attempt {attempt.flush_id}")
            state, exact = row[0], bool(row[1])
            ranges = tuple(OffsetRange.from_wire(x) for x in json.loads(row[2]))
            planned = _normalize_published_copies(json.loads(row[3] or "[]"))
            staged_plan = _normalize_staged_plan(json.loads(row[4] or "[]"))
            handled = _normalize_already_handled_copies(
                [
                    (PublishedCopy.from_wire(pair[0]), PublishedCopy.from_wire(pair[1]))
                    for pair in json.loads(row[5] or "[]")
                ]
            )
            _validate_staged_plan_projection(staged_plan, planned)
            _validate_already_handled_plan(handled, planned, ranges, staged_plan=staged_plan)
            _require_attempt_matches_stored(
                attempt,
                ranges,
                planned,
                row[6],
                exact=exact,
                staged_plan=staged_plan,
                handled=handled,
            )
            if state in {"committed", "aborted"}:
                raise ValueError(f"flush attempt {attempt.flush_id} is already {state}")
            if state == "unproven":
                return
            if state not in _OPEN_FLUSH_STATES:
                raise ValueError(f"flush attempt {attempt.flush_id} has invalid state {state!r}")
            conn.execute(
                "UPDATE flushes SET state = 'unproven', resolved_at = ? WHERE flush_id = ?",
                (now, attempt.flush_id),
            )

    def mark_aborted(
        self,
        token: OwnershipToken,
        attempt: FlushAttempt,
        *,
        verified_not_committed: bool = False,
    ) -> None:
        now = self._now()
        with self._tx() as conn:
            self._require_owner(conn, token)
            row = conn.execute(
                "SELECT state, exact, ranges_json, planned_copies_json, staged_plan_json, "
                "already_handled_copies_json, commit_key FROM flushes "
                "WHERE flush_id = ? AND scope_key = ?",
                (attempt.flush_id, token.scope.key),
            ).fetchone()
            if row is None:
                raise ValueError(f"unknown flush attempt {attempt.flush_id}")
            state, exact = row[0], bool(row[1])
            ranges = tuple(OffsetRange.from_wire(x) for x in json.loads(row[2]))
            planned = _normalize_published_copies(json.loads(row[3] or "[]"))
            staged_plan = _normalize_staged_plan(json.loads(row[4] or "[]"))
            handled = _normalize_already_handled_copies(
                [
                    (PublishedCopy.from_wire(pair[0]), PublishedCopy.from_wire(pair[1]))
                    for pair in json.loads(row[5] or "[]")
                ]
            )
            _validate_staged_plan_projection(staged_plan, planned)
            _validate_already_handled_plan(handled, planned, ranges, staged_plan=staged_plan)
            _require_attempt_matches_stored(
                attempt,
                ranges,
                planned,
                row[6],
                exact=exact,
                staged_plan=staged_plan,
                handled=handled,
            )
            if state == "committed":
                raise ValueError(f"flush attempt {attempt.flush_id} is already committed")
            if state == "aborted":
                return
            if state in {STATE_UNCERTAIN, "unproven"} and not verified_not_committed:
                raise OutcomeConflictError(
                    f"flush attempt {attempt.flush_id} is {state}; only a definitive "
                    "reconciliation outcome may abort it"
                )
            conn.execute(
                "UPDATE flushes SET state = 'aborted', resolved_at = ? WHERE flush_id = ?",
                (now, attempt.flush_id),
            )

    def _ensure_checkpoint_row(
        self,
        conn: sqlite3.Connection,
        scope_key: str,
        topic: str,
        partition: int,
        offset: int,
        now: float,
    ) -> None:
        self._ensure_checkpoint_span(conn, scope_key, topic, partition, offset, offset, now)

    def _ensure_checkpoint_span(
        self,
        conn: sqlite3.Connection,
        scope_key: str,
        topic: str,
        partition: int,
        first: int,
        last: int,
        now: float,
    ) -> None:
        conn.execute(
            """
            INSERT INTO checkpoints
                (scope_key, topic, partition_id, start_offset, next_position, committed_offset, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(scope_key, topic, partition_id) DO UPDATE SET
                next_position = MAX(
                    COALESCE(checkpoints.next_position, excluded.next_position),
                    excluded.next_position
                ),
                updated_at = excluded.updated_at
            """,
            (scope_key, topic, partition, first, last + 1, first, now),
        )

    def _uncertain_flush_ranges(
        self,
        conn: sqlite3.Connection,
        scope_key: str,
    ) -> list[tuple[str, OffsetRange]]:
        rows = conn.execute(
            "SELECT flush_id, ranges_json FROM flushes WHERE scope_key = ? AND state = ?",
            (scope_key, STATE_UNCERTAIN),
        ).fetchall()
        ranges: list[tuple[str, OffsetRange]] = []
        for flush_id, ranges_json in rows:
            ranges.extend((flush_id, OffsetRange.from_wire(item)) for item in json.loads(ranges_json))
        return ranges

    def _record_delivery_row(
        self,
        conn: sqlite3.Connection,
        token: OwnershipToken,
        topic: str,
        partition: int,
        offset: int,
        copies: Iterable[str] | None,
        now: float,
        *,
        submitted_ranges: list[tuple[str, OffsetRange]] | None = None,
        ensure_checkpoint: bool = True,
    ) -> None:
        if offset < 0:
            raise ValueError("offset must be non-negative")
        if offset >= _SQLITE_INT64_MAX:
            raise ValueError("offset exceeds SQLite int64 range")
        if copies is None:
            copies = (f"{topic}:{partition}:{offset}",)
        copy_tuple = tuple(sorted({str(c) for c in copies if str(c)}))
        if not copy_tuple:
            raise ValueError("a delivered record requires at least one stable copy identity")
        sparse = conn.execute(
            """
            SELECT last_offset FROM sparse_ranges
            WHERE scope_key = ? AND topic = ? AND partition_id = ?
              AND first_offset <= ?
            ORDER BY first_offset DESC, last_offset DESC
            LIMIT 1
            """,
            (token.scope.key, topic, partition, offset),
        ).fetchone()
        if sparse is not None and int(sparse[0]) >= offset:
            raise OutcomeConflictError(f"offset {topic}:{partition}:{offset} was already recorded as sparse")
        existing = conn.execute(
            """
            SELECT kind, copies_json FROM deliveries
            WHERE scope_key = ? AND topic = ? AND partition_id = ? AND offset_value = ?
            """,
            (token.scope.key, topic, partition, offset),
        ).fetchone()
        if existing is not None:
            if existing[0] != "record" or json.loads(existing[1]) != list(copy_tuple):
                raise OutcomeConflictError(
                    f"delivery {topic}:{partition}:{offset} was already recorded with different copies"
                )
        else:
            if submitted_ranges is None:
                submitted_ranges = self._uncertain_flush_ranges(conn, token.scope.key)
            for flush_id, r in submitted_ranges:
                if r.topic == topic and r.partition == partition and r.first <= offset <= r.last:
                    raise OutcomeConflictError(
                        f"delivery {topic}:{partition}:{offset} is inside submitted flush {flush_id} "
                        "range; refusing to add a new delivery"
                    )
            conn.execute(
                """
                INSERT INTO deliveries
                    (scope_key, topic, partition_id, offset_value, kind, copies_json)
                VALUES (?, ?, ?, ?, 'record', ?)
                """,
                (token.scope.key, topic, partition, offset, json.dumps(list(copy_tuple))),
            )
        if ensure_checkpoint:
            self._ensure_checkpoint_row(conn, token.scope.key, topic, partition, offset, now)

    def record_delivery(
        self,
        token: OwnershipToken,
        topic: str,
        partition: int,
        offset: int,
        copies: Iterable[str] | None = None,
    ) -> None:
        now = self._now()
        with self._tx() as conn:
            self._require_owner(conn, token)
            self._record_delivery_row(conn, token, topic, partition, offset, copies, now)

    def record_deliveries(
        self,
        token: OwnershipToken,
        deliveries: Iterable[Sequence[Any]],
    ) -> None:
        """Record a batch of deliveries in ONE transaction (never per message)."""
        now = self._now()
        with self._tx() as conn:
            self._require_owner(conn, token)
            submitted_ranges = self._uncertain_flush_ranges(conn, token.scope.key)
            checkpoint_spans: dict[tuple[str, int], tuple[int, int]] = {}
            for item in deliveries:
                if len(item) == 3:
                    topic, partition, offset = item
                    copies = None
                elif len(item) == 4:
                    topic, partition, offset, copies = item
                else:
                    raise ValueError(f"invalid delivery record {item!r}")
                topic_value = str(topic)
                partition_value = int(partition)
                offset_value = int(offset)
                self._record_delivery_row(
                    conn,
                    token,
                    topic_value,
                    partition_value,
                    offset_value,
                    copies,
                    now,
                    submitted_ranges=submitted_ranges,
                    ensure_checkpoint=False,
                )
                key = (topic_value, partition_value)
                if key not in checkpoint_spans:
                    checkpoint_spans[key] = (offset_value, offset_value)
                else:
                    first, last = checkpoint_spans[key]
                    checkpoint_spans[key] = (first, max(last, offset_value))
            for (topic_value, partition_value), (first, last) in checkpoint_spans.items():
                self._ensure_checkpoint_span(conn, token.scope.key, topic_value, partition_value, first, last, now)

    def _record_sparse_range_row(
        self,
        conn: sqlite3.Connection,
        token: OwnershipToken,
        topic: str,
        partition: int,
        first: int,
        last: int,
        now: float,
    ) -> None:
        if first < 0 or last < first or last >= _SQLITE_INT64_MAX:
            raise ValueError(f"invalid sparse offset range {first}-{last}")
        conflict = conn.execute(
            """
            SELECT 1 FROM deliveries
            WHERE scope_key = ? AND topic = ? AND partition_id = ? AND kind = 'record'
              AND offset_value BETWEEN ? AND ?
            LIMIT 1
            """,
            (token.scope.key, topic, partition, first, last),
        ).fetchone()
        if conflict is not None:
            raise OutcomeConflictError(f"sparse range {topic}:{partition}:{first}-{last} overlaps a delivered record")
        new_first, new_last = _merge_bounded_spans(
            conn,
            table="sparse_ranges",
            key_where="scope_key = ? AND topic = ? AND partition_id = ?",
            key_params=(token.scope.key, topic, partition),
            first=first,
            last=last,
        )
        conn.execute(
            """
            INSERT OR IGNORE INTO sparse_ranges
                (scope_key, topic, partition_id, first_offset, last_offset)
            VALUES (?, ?, ?, ?, ?)
            """,
            (token.scope.key, topic, partition, new_first, new_last),
        )
        self._ensure_checkpoint_span(conn, token.scope.key, topic, partition, first, last, now)

    def record_sparse_range(
        self,
        token: OwnershipToken,
        topic: str,
        partition: int,
        *,
        first_offset: int,
        last_offset: int,
        source_confirmed: bool,
    ) -> None:
        if not source_confirmed:
            raise ValueError("sparse positions require explicit source confirmation")
        now = self._now()
        with self._tx() as conn:
            self._require_owner(conn, token)
            self._record_sparse_range_row(conn, token, topic, partition, first_offset, last_offset, now)

    def record_sparse_ranges(
        self,
        token: OwnershipToken,
        spans: Iterable[Sequence[Any]],
        *,
        source_confirmed: bool,
    ) -> None:
        if not source_confirmed:
            raise ValueError("sparse positions require explicit source confirmation")
        merged = _coalesce_sparse_spans(spans)
        if not merged:
            return
        now = self._now()
        with self._tx() as conn:
            self._require_owner(conn, token)
            for topic, partition, first, last in merged:
                self._record_sparse_range_row(conn, token, topic, partition, first, last, now)

    def record_bootstrap_sparse(
        self,
        bootstrap_key: str,
        spans: Iterable[Sequence[Any]],
        *,
        source_confirmed: bool,
    ) -> None:
        """Persist coalesced sparse evidence before a destination scope exists."""
        if not source_confirmed:
            raise ValueError("sparse positions require explicit source confirmation")
        key = str(bootstrap_key)
        if not key:
            raise ValueError("bootstrap sparse evidence requires a destination bootstrap key")
        incoming = _coalesce_sparse_spans(spans)
        if not incoming:
            return
        with self._tx() as conn:
            for topic, partition, first, last in incoming:
                merged_first, merged_last = _merge_bounded_spans(
                    conn,
                    table="bootstrap_sparse_ranges",
                    key_where="bootstrap_key = ? AND topic = ? AND partition_id = ?",
                    key_params=(key, topic, partition),
                    first=first,
                    last=last,
                )
                conn.execute(
                    """
                    INSERT OR IGNORE INTO bootstrap_sparse_ranges
                        (bootstrap_key, topic, partition_id, first_offset, last_offset)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (key, topic, partition, merged_first, merged_last),
                )

    def bootstrap_sparse_ranges(self, bootstrap_key: str) -> list[tuple[str, int, int, int]]:
        rows = self._conn.execute(
            """
            SELECT topic, partition_id, first_offset, last_offset
            FROM bootstrap_sparse_ranges
            WHERE bootstrap_key = ?
            ORDER BY topic, partition_id, first_offset, last_offset
            """,
            (str(bootstrap_key),),
        ).fetchall()
        return [(str(r[0]), int(r[1]), int(r[2]), int(r[3])) for r in rows]

    def record_bootstrap_fetch_positions(
        self,
        bootstrap_key: str,
        topic: str,
        partition: int,
        *,
        start_offset: int,
        next_position: int,
    ) -> None:
        """Persist broker-validated consumer positions before a scope exists."""
        if start_offset < 0 or next_position < start_offset or next_position > _SQLITE_INT64_MAX:
            raise ValueError("invalid consumer positions")
        key = str(bootstrap_key)
        if not key:
            raise ValueError("bootstrap fetch positions require a destination bootstrap key")
        with self._tx() as conn:
            conn.execute(
                """
                INSERT INTO bootstrap_fetch_positions
                    (bootstrap_key, topic, partition_id, start_offset, next_position)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(bootstrap_key, topic, partition_id) DO UPDATE SET
                    start_offset = MIN(bootstrap_fetch_positions.start_offset, excluded.start_offset),
                    next_position = MAX(bootstrap_fetch_positions.next_position, excluded.next_position)
                """,
                (key, str(topic), int(partition), int(start_offset), int(next_position)),
            )

    def bootstrap_fetch_positions(self, bootstrap_key: str) -> list[tuple[str, int, int, int]]:
        rows = self._conn.execute(
            """
            SELECT topic, partition_id, start_offset, next_position
            FROM bootstrap_fetch_positions
            WHERE bootstrap_key = ?
            ORDER BY topic, partition_id
            """,
            (str(bootstrap_key),),
        ).fetchall()
        return [(str(r[0]), int(r[1]), int(r[2]), int(r[3])) for r in rows]

    def consume_bootstrap_fetch_positions(self, token: OwnershipToken, bootstrap_key: str) -> int:
        """Initialize validated checkpoints before migrating bootstrap sparse evidence."""
        key = str(bootstrap_key)
        now = self._now()
        with self._tx() as conn:
            self._require_owner(conn, token)
            rows = conn.execute(
                """
                SELECT topic, partition_id, start_offset, next_position
                FROM bootstrap_fetch_positions
                WHERE bootstrap_key = ?
                ORDER BY topic, partition_id
                """,
                (key,),
            ).fetchall()
            if not rows:
                return 0
            for topic, partition, start_offset, next_position in rows:
                existing = conn.execute(
                    """
                    SELECT 1 FROM checkpoints
                    WHERE scope_key = ? AND topic = ? AND partition_id = ?
                    """,
                    (token.scope.key, str(topic), int(partition)),
                ).fetchone()
                if existing is None:
                    conn.execute(
                        """
                        INSERT INTO checkpoints
                            (scope_key, topic, partition_id, start_offset, next_position,
                             committed_offset, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            token.scope.key,
                            str(topic),
                            int(partition),
                            int(start_offset),
                            int(next_position),
                            int(start_offset),
                            now,
                        ),
                    )
                else:
                    conn.execute(
                        """
                        UPDATE checkpoints
                        SET start_offset = MIN(COALESCE(start_offset, ?), ?),
                            next_position = MAX(COALESCE(next_position, ?), ?),
                            updated_at = ?
                        WHERE scope_key = ? AND topic = ? AND partition_id = ?
                        """,
                        (
                            int(start_offset),
                            int(start_offset),
                            int(next_position),
                            int(next_position),
                            now,
                            token.scope.key,
                            str(topic),
                            int(partition),
                        ),
                    )
            conn.execute("DELETE FROM bootstrap_fetch_positions WHERE bootstrap_key = ?", (key,))
            return len(rows)

    def consume_bootstrap_sparse(self, token: OwnershipToken, bootstrap_key: str) -> int:
        """Attach persisted bootstrap sparse evidence only to validated partitions."""
        key = str(bootstrap_key)
        now = self._now()
        with self._tx() as conn:
            self._require_owner(conn, token)
            rows = conn.execute(
                """
                SELECT topic, partition_id, first_offset, last_offset
                FROM bootstrap_sparse_ranges
                WHERE bootstrap_key = ?
                ORDER BY topic, partition_id, first_offset, last_offset
                """,
                (key,),
            ).fetchall()
            if not rows:
                return 0
            migrated = []
            for topic, partition, first, last in rows:
                checkpoint = conn.execute(
                    """
                    SELECT 1 FROM checkpoints
                    WHERE scope_key = ? AND topic = ? AND partition_id = ?
                    """,
                    (token.scope.key, str(topic), int(partition)),
                ).fetchone()
                if checkpoint is None:
                    continue
                self._record_sparse_range_row(conn, token, str(topic), int(partition), int(first), int(last), now)
                migrated.append((str(topic), int(partition), int(first), int(last)))
            for topic, partition, first, last in migrated:
                conn.execute(
                    """
                    DELETE FROM bootstrap_sparse_ranges
                    WHERE bootstrap_key = ? AND topic = ? AND partition_id = ?
                      AND first_offset = ? AND last_offset = ?
                    """,
                    (key, topic, partition, first, last),
                )
            return len(migrated)

    def record_sparse(
        self,
        token: OwnershipToken,
        topic: str,
        partition: int,
        offsets: Iterable[int],
        *,
        source_confirmed: bool,
    ) -> None:
        if not source_confirmed:
            raise ValueError("sparse positions require explicit source confirmation")
        spans = _offset_spans(offsets)
        now = self._now()
        with self._tx() as conn:
            self._require_owner(conn, token)
            for first, last in spans:
                self._record_sparse_range_row(conn, token, topic, partition, first, last, now)

    def record_fetch_positions(
        self,
        token: OwnershipToken,
        topic: str,
        partition: int,
        *,
        start_offset: int,
        next_position: int,
    ) -> None:
        if start_offset < 0 or next_position < start_offset or next_position > _SQLITE_INT64_MAX:
            raise ValueError("invalid consumer positions")
        now = self._now()
        with self._tx() as conn:
            self._require_owner(conn, token)
            existing = conn.execute(
                """
                SELECT 1 FROM checkpoints
                WHERE scope_key = ? AND topic = ? AND partition_id = ?
                """,
                (token.scope.key, topic, partition),
            ).fetchone()
            if existing is None:
                conn.execute(
                    """
                    INSERT INTO checkpoints
                        (scope_key, topic, partition_id, start_offset, next_position, committed_offset, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (token.scope.key, topic, partition, start_offset, next_position, start_offset, now),
                )
            else:
                conn.execute(
                    """
                    UPDATE checkpoints
                    SET start_offset = MIN(COALESCE(start_offset, ?), ?),
                        next_position = MAX(COALESCE(next_position, ?), ?),
                        updated_at = ?
                    WHERE scope_key = ? AND topic = ? AND partition_id = ?
                    """,
                    (
                        start_offset,
                        start_offset,
                        next_position,
                        next_position,
                        now,
                        token.scope.key,
                        topic,
                        partition,
                    ),
                )

    def initialize_checkpoint(
        self,
        token: OwnershipToken,
        topic: str,
        partition: int,
        *,
        start_offset: int,
    ) -> None:
        now = self._now()
        with self._tx() as conn:
            self._require_owner(conn, token)
            conn.execute(
                """
                INSERT OR IGNORE INTO checkpoints
                    (scope_key, topic, partition_id, start_offset, next_position, committed_offset, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (token.scope.key, topic, partition, start_offset, start_offset, start_offset, now),
            )

    def _upsert_outcome(
        self,
        conn: sqlite3.Connection,
        token: OwnershipToken,
        topic: str,
        partition: int,
        offset: int,
        copy_id: str,
        outcome: str,
        *,
        deletion_revision: str | None = None,
        reason: str | None = None,
        expires_at: float | None = None,
        flush_id: str | None = None,
        now: float,
    ) -> None:
        if outcome not in _VALID_OUTCOMES:
            raise ValueError(f"unknown outcome {outcome!r}")
        existing = conn.execute(
            """
            SELECT outcome, deletion_revision, reason, expires_at, flush_id
            FROM outcomes
            WHERE scope_key = ? AND topic = ? AND partition_id = ?
              AND offset_value = ? AND copy_id = ?
            """,
            (token.scope.key, topic, partition, offset, copy_id),
        ).fetchone()
        desired = (outcome, deletion_revision, reason, expires_at, flush_id)
        if existing is not None:
            existing_expired_exclusion = existing[0] == "excluded" and existing[3] is not None and existing[3] <= now
            if existing_expired_exclusion and outcome == "excluded":
                # An expired exclusion cannot satisfy a checkpoint; a fresh
                # verified seal (new revision/cutoff/expiry) replaces it.
                conn.execute(
                    """
                    UPDATE outcomes
                    SET outcome = ?, deletion_revision = ?, reason = ?, expires_at = ?,
                        flush_id = ?, recorded_at = ?
                    WHERE scope_key = ? AND topic = ? AND partition_id = ?
                      AND offset_value = ? AND copy_id = ?
                    """,
                    (
                        outcome,
                        deletion_revision,
                        reason,
                        expires_at,
                        flush_id,
                        now,
                        token.scope.key,
                        topic,
                        partition,
                        offset,
                        copy_id,
                    ),
                )
                return
            if existing[0] != desired[0] or existing[1] != desired[1] or existing[2] != desired[2]:
                raise OutcomeConflictError(
                    f"copy {copy_id!r} at {topic}:{partition}:{offset} already has outcome {existing[0]!r}"
                )
            if existing[3] != desired[3]:
                raise OutcomeConflictError(
                    f"copy {copy_id!r} at {topic}:{partition}:{offset} already has expiry {existing[3]!r}"
                )
            return
        conn.execute(
            """
            INSERT INTO outcomes
                (scope_key, topic, partition_id, offset_value, copy_id, outcome,
                 deletion_revision, reason, expires_at, flush_id, recorded_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                token.scope.key,
                topic,
                partition,
                offset,
                copy_id,
                outcome,
                deletion_revision,
                reason,
                expires_at,
                flush_id,
                now,
            ),
        )

    def record_outcome(
        self,
        token: OwnershipToken,
        topic: str,
        partition: int,
        offset: int,
        copy_id: str,
        outcome: str,
        *,
        reason: str | None = None,
    ) -> None:
        if outcome == "excluded":
            raise InvalidExclusionError("exclusions must go through record_verified_exclusion")
        if outcome == "committed":
            raise ValueError("committed outcomes must be recorded through mark_committed for a flush attempt")
        if outcome in {"committed", "already_handled"} and not copy_id:
            raise ValueError(f"outcome {outcome!r} requires a stable copy identity")
        if outcome in {"rejected", "already_handled"} and not reason:
            raise ValueError(f"outcome {outcome!r} requires a reason")
        if offset < 0:
            raise ValueError("offset must be non-negative")
        if offset > _SQLITE_INT64_MAX:
            raise ValueError("offset exceeds SQLite int64 range")
        now = self._now()
        with self._tx() as conn:
            self._require_owner(conn, token)
            if copy_id and self._copy_in_submitted_plan(conn, token.scope.key, topic, partition, offset, copy_id):
                raise OutcomeConflictError(
                    f"copy {copy_id!r} at {topic}:{partition}:{offset} belongs to a submitted flush plan; "
                    f"refusing to record outcome {outcome!r}"
                )
            if outcome == "already_handled":
                delivery = conn.execute(
                    """
                    SELECT copies_json FROM deliveries
                    WHERE scope_key = ? AND topic = ? AND partition_id = ?
                      AND offset_value = ? AND kind = 'record'
                    """,
                    (token.scope.key, topic, partition, offset),
                ).fetchone()
                if delivery is None or copy_id not in json.loads(delivery[0]):
                    raise ValueError(f"already-handled copy {copy_id!r} is not a delivered record copy")
                if not self._committed_copy_exists(conn, token.scope.key, topic, reason, copy_id):
                    raise ValueError(
                        f"already-handled outcome for {topic}:{partition}:{offset} requires evidence "
                        "naming a committed publication of the same stable copy identity with a "
                        "canonical non-negative SQLite int64 offset"
                    )
            self._upsert_outcome(
                conn,
                token,
                topic,
                partition,
                offset,
                copy_id,
                outcome,
                reason=reason,
                now=now,
            )

    def record_rejection(
        self,
        token: OwnershipToken,
        topic: str,
        partition: int,
        offset: int,
        reason: str,
    ) -> None:
        if not reason:
            raise ValueError("rejection requires a reason")
        self.record_outcome(token, topic, partition, offset, "", "rejected", reason=reason)

    def record_outside_selection(
        self,
        token: OwnershipToken,
        topic: str,
        partition: int,
        offset: int,
        *,
        reason: str | None = None,
    ) -> None:
        self.record_outcome(token, topic, partition, offset, "", "outside_selection", reason=reason)

    def record_already_handled(
        self,
        token: OwnershipToken,
        topic: str,
        partition: int,
        offset: int,
        copy_id: str,
        *,
        reason: str,
    ) -> None:
        self.record_outcome(token, topic, partition, offset, copy_id, "already_handled", reason=reason)

    def record_verified_exclusion(
        self,
        token: OwnershipToken,
        topic: str,
        partition: int,
        offset: int,
        copy_id: str,
        selection: SealedSelection,
        *,
        team_id: int,
        source_clock_us: int | None,
        source_clock_present: bool,
    ) -> None:
        if not copy_id:
            raise InvalidExclusionError("an exclusion requires a stable copy identity")
        if not isinstance(source_clock_present, bool):
            raise InvalidExclusionError("source_clock_present must be an explicit boolean")
        now = self._now()
        if not selection.permanent and selection.expires_at is not None and now >= selection.expires_at:
            raise InvalidExclusionError(f"sealed selection {selection.revision!r} has expired")
        if not selection.matches(
            team_id=team_id,
            copy_id=copy_id,
            source_clock_us=source_clock_us,
            source_clock_present=source_clock_present,
        ):
            raise InvalidExclusionError(
                f"copy {copy_id!r} does not match sealed selection {selection.revision!r} for team {selection.team_id}"
            )
        with self._tx() as conn:
            self._require_owner(conn, token)
            if self._copy_in_submitted_plan(conn, token.scope.key, topic, partition, offset, copy_id):
                raise OutcomeConflictError(
                    f"copy {copy_id!r} at {topic}:{partition}:{offset} belongs to a submitted flush plan; "
                    "refusing to record an exclusion"
                )
            self._upsert_outcome(
                conn,
                token,
                topic,
                partition,
                offset,
                copy_id,
                "excluded",
                deletion_revision=selection.revision,
                reason="permanent_team_block" if selection.permanent else None,
                expires_at=selection.expires_at,
                now=now,
            )

    def _pending_ranges(self, conn: sqlite3.Connection, scope_key: str) -> list[OffsetRange]:
        rows = conn.execute(
            "SELECT ranges_json FROM flushes WHERE scope_key = ? AND state IN (?, ?, ?)",
            (scope_key, STATE_PREPARING, STATE_UNCERTAIN, "unproven"),
        ).fetchall()
        out: list[OffsetRange] = []
        for (ranges_json,) in rows:
            out.extend(OffsetRange.from_wire(x) for x in json.loads(ranges_json))
        return out

    @staticmethod
    def _parse_committed_copy_reason(
        topic: str,
        reason: str | None,
    ) -> tuple[int, int, str] | None:
        if not reason:
            return None
        prefix = f"committed-copy:{topic}:"
        if not reason.startswith(prefix):
            return None
        rest = reason[len(prefix) :]
        partition_text, sep, rest = rest.partition(":")
        if not sep:
            return None
        offset_text, sep, referenced_copy = rest.partition(":")
        if not sep or not referenced_copy:
            return None
        if not partition_text.isascii() or not partition_text.isdigit() or len(partition_text) > 19:
            return None
        referenced_partition = int(partition_text)
        if str(referenced_partition) != partition_text or referenced_partition > _SQLITE_INT64_MAX:
            return None
        if not offset_text.isascii() or not offset_text.isdigit() or len(offset_text) > 19:
            return None
        referenced_offset = int(offset_text)
        if str(referenced_offset) != offset_text or referenced_offset > _SQLITE_INT64_MAX:
            return None
        return referenced_partition, referenced_offset, referenced_copy

    def _committed_copy_exists(
        self,
        conn: sqlite3.Connection,
        scope_key: str,
        topic: str,
        reason: str | None,
        copy_id: str,
    ) -> bool:
        parsed = self._parse_committed_copy_reason(topic, reason)
        if parsed is None:
            return False
        referenced_partition, referenced_offset, referenced_copy = parsed
        if referenced_copy != copy_id:
            return False
        if copy_id == deterministic_copy_id(topic, referenced_partition, referenced_offset):
            row = conn.execute(
                """
                SELECT last_offset FROM deterministic_committed_ranges
                WHERE scope_key = ? AND topic = ? AND partition_id = ?
                  AND first_offset <= ?
                ORDER BY first_offset DESC, last_offset DESC
                LIMIT 1
                """,
                (scope_key, topic, referenced_partition, referenced_offset),
            ).fetchone()
            if row is not None and int(row[0]) >= referenced_offset:
                return True
        row = conn.execute(
            """
            SELECT 1 FROM committed_copies
            WHERE scope_key = ? AND topic = ? AND partition_id = ?
              AND offset_value = ? AND copy_id = ?
            LIMIT 1
            """,
            (scope_key, topic, referenced_partition, referenced_offset, copy_id),
        ).fetchone()
        return row is not None

    def _committed_plan_copies(
        self,
        conn: sqlite3.Connection,
        scope_key: str,
        flush_id: str,
        cache: dict[str, set[tuple[str, int, int, str]] | None],
    ) -> set[tuple[str, int, int, str]] | None:
        if flush_id in cache:
            return cache[flush_id]
        flush = conn.execute(
            "SELECT state, planned_copies_json FROM flushes WHERE flush_id = ? AND scope_key = ?",
            (flush_id, scope_key),
        ).fetchone()
        if flush is None or flush[0] != "committed":
            cache[flush_id] = None
            return None
        planned = {
            (copy.topic, copy.partition, copy.offset, copy.copy_id)
            for copy in _normalize_published_copies(json.loads(flush[1] or "[]"))
        }
        cache[flush_id] = planned
        return planned

    def _outcome_valid(
        self,
        conn: sqlite3.Connection,
        scope_key: str,
        topic: str,
        partition: int,
        offset: int,
        copy_id: str,
        now: float,
        plan_cache: dict[str, set[tuple[str, int, int, str]] | None],
        *,
        outcome_by_copy: Mapping[str, tuple[Any, ...]] | None = None,
    ) -> bool:
        if outcome_by_copy is None:
            rows = conn.execute(
                """
                SELECT copy_id, outcome, deletion_revision, reason, expires_at, flush_id
                FROM outcomes
                WHERE scope_key = ? AND topic = ? AND partition_id = ?
                  AND offset_value = ? AND copy_id IN (?, '')
                """,
                (scope_key, topic, partition, offset, copy_id),
            ).fetchall()
            exact = None
            offset_scoped = None
            for row in rows:
                if row[0] == copy_id:
                    exact = row
                else:
                    offset_scoped = row
        else:
            exact = outcome_by_copy.get(copy_id)
            offset_scoped = outcome_by_copy.get("")
        for row in (exact, offset_scoped):
            if row is None:
                continue
            _, outcome, deletion_revision, reason, expires_at, flush_id = row
            if outcome == "excluded":
                if row is not exact:
                    continue
                if not deletion_revision:
                    continue
                if expires_at is not None and now >= expires_at:
                    continue
                return True
            if outcome == "committed":
                if row is not exact or not flush_id:
                    continue
                planned = self._committed_plan_copies(conn, scope_key, flush_id, plan_cache)
                if planned is None or (topic, partition, offset, copy_id) not in planned:
                    continue
                return True
            if outcome == "already_handled":
                if row is not exact or not reason:
                    continue
                if not self._committed_copy_exists(conn, scope_key, topic, reason, copy_id):
                    continue
                return True
            if outcome in {"outside_selection", "rejected"}:
                if outcome == "rejected" and not reason:
                    continue
                return True
        return False

    def _prune_below_checkpoint(
        self,
        conn: sqlite3.Connection,
        scope_key: str,
        topic: str,
        partition: int,
        committed_offset: int,
        now: float,
        *,
        previous_offset: int | None = None,
    ) -> None:
        """Drop per-offset rows already covered by the checkpoint.

        Committed intervals that end before the checkpoint boundary are
        closed; retain only the latest closed interval below the boundary
        so sparse partitions stay bounded while keeping one recent proof.
        Deterministic copy proofs are recorded as compact ranges, and
        non-expired exclusion rows stay until their replay expiry.
        Deterministic and per-copy proofs are pruned topic-wide by
        ``_prune_topic_proofs`` once per checkpoint batch, not once per
        advancing partition. Cleanup here only scans the newly covered
        offset range and separately sweeps expired exclusions through the
        partial expiry index, so retained permanent exclusions do not make
        every advance rescan partition history.
        """
        lower = 0 if previous_offset is None else max(0, int(previous_offset))
        conn.execute(
            """
            DELETE FROM committed_intervals
            WHERE scope_key = ? AND topic = ? AND partition_id = ? AND last_offset < ?
              AND rowid NOT IN (
                  SELECT rowid FROM committed_intervals
                  WHERE scope_key = ? AND topic = ? AND partition_id = ? AND last_offset < ?
                  ORDER BY last_offset DESC, first_offset DESC
                  LIMIT 1
              )
            """,
            (scope_key, topic, partition, committed_offset, scope_key, topic, partition, committed_offset),
        )
        conn.execute(
            """
            DELETE FROM outcomes
            WHERE scope_key = ? AND topic = ? AND partition_id = ?
              AND offset_value >= ? AND offset_value < ?
              AND NOT EXISTS (
                  SELECT 1 FROM outcomes o
                  WHERE o.scope_key = outcomes.scope_key
                    AND o.topic = outcomes.topic
                    AND o.partition_id = outcomes.partition_id
                    AND o.offset_value = outcomes.offset_value
                    AND o.outcome = 'excluded'
                    AND (o.expires_at IS NULL OR o.expires_at > ?)
              )
            """,
            (scope_key, topic, partition, lower, committed_offset, now),
        )
        conn.execute(
            """
            DELETE FROM deliveries
            WHERE scope_key = ? AND topic = ? AND partition_id = ?
              AND offset_value >= ? AND offset_value < ?
              AND NOT EXISTS (
                  SELECT 1 FROM outcomes o
                  WHERE o.scope_key = deliveries.scope_key
                    AND o.topic = deliveries.topic
                    AND o.partition_id = deliveries.partition_id
                    AND o.offset_value = deliveries.offset_value
                    AND o.outcome = 'excluded'
                    AND (o.expires_at IS NULL OR o.expires_at > ?)
              )
            """,
            (scope_key, topic, partition, lower, committed_offset, now),
        )
        expired = """
            SELECT offset_value FROM outcomes
            WHERE scope_key = ? AND topic = ? AND partition_id = ?
              AND offset_value < ? AND outcome = 'excluded'
              AND expires_at IS NOT NULL AND expires_at <= ?
        """
        conn.execute(
            f"""
            DELETE FROM deliveries
            WHERE scope_key = ? AND topic = ? AND partition_id = ?
              AND offset_value IN ({expired})
              AND NOT EXISTS (
                  SELECT 1 FROM outcomes o
                  WHERE o.scope_key = deliveries.scope_key
                    AND o.topic = deliveries.topic
                    AND o.partition_id = deliveries.partition_id
                    AND o.offset_value = deliveries.offset_value
                    AND o.outcome = 'excluded'
                    AND (o.expires_at IS NULL OR o.expires_at > ?)
              )
            """,
            (scope_key, topic, partition, scope_key, topic, partition, committed_offset, now, now),
        )
        conn.execute(
            f"""
            DELETE FROM outcomes
            WHERE scope_key = ? AND topic = ? AND partition_id = ?
              AND offset_value IN ({expired})
              AND NOT EXISTS (
                  SELECT 1 FROM outcomes o
                  WHERE o.scope_key = outcomes.scope_key
                    AND o.topic = outcomes.topic
                    AND o.partition_id = outcomes.partition_id
                    AND o.offset_value = outcomes.offset_value
                    AND o.outcome = 'excluded'
                    AND (o.expires_at IS NULL OR o.expires_at > ?)
              )
            """,
            (scope_key, topic, partition, scope_key, topic, partition, committed_offset, now, now),
        )
        conn.execute(
            """
            DELETE FROM outcomes
            WHERE scope_key = ? AND topic = ? AND partition_id = ?
              AND offset_value < ? AND outcome = 'excluded'
              AND expires_at IS NOT NULL AND expires_at <= ?
              AND EXISTS (
                  SELECT 1 FROM outcomes o
                  WHERE o.scope_key = outcomes.scope_key
                    AND o.topic = outcomes.topic
                    AND o.partition_id = outcomes.partition_id
                    AND o.offset_value = outcomes.offset_value
                    AND o.outcome = 'excluded'
                    AND (o.expires_at IS NULL OR o.expires_at > ?)
              )
            """,
            (scope_key, topic, partition, committed_offset, now, now),
        )
        conn.execute(
            """
            DELETE FROM sparse_ranges
            WHERE scope_key = ? AND topic = ? AND partition_id = ? AND last_offset < ?
            """,
            (scope_key, topic, partition, committed_offset),
        )

    def _prune_topic_proofs(self, conn: sqlite3.Connection, scope_key: str, topic: str) -> None:
        """Drop topic-wide publication proofs below the current checkpoints.

        This runs once per topic after a checkpoint batch has applied all
        partition updates, so a wide staged flush does not rescan the topic
        once for every advancing partition.
        """
        conn.execute(
            """
            DELETE FROM committed_copies
            WHERE scope_key = ? AND topic = ?
              AND EXISTS (
                  SELECT 1 FROM checkpoints cp
                  WHERE cp.scope_key = committed_copies.scope_key
                    AND cp.topic = committed_copies.topic
                    AND cp.partition_id = committed_copies.partition_id
                    AND cp.committed_offset > committed_copies.offset_value
              )
              AND NOT EXISTS (
                  SELECT 1 FROM outcomes o
                  WHERE o.scope_key = committed_copies.scope_key
                    AND o.outcome = 'already_handled'
                    AND o.reason = 'committed-copy:' || committed_copies.topic || ':'
                        || committed_copies.partition_id || ':' || committed_copies.offset_value
                        || ':' || committed_copies.copy_id
              )
            """,
            (scope_key, topic),
        )
        referenced_deterministic: dict[int, set[int]] = {}
        for (reason,) in conn.execute(
            """
            SELECT reason FROM outcomes
            WHERE scope_key = ? AND topic = ?
              AND outcome = 'already_handled' AND reason IS NOT NULL
            """,
            (scope_key, topic),
        ).fetchall():
            parsed = self._parse_committed_copy_reason(topic, reason)
            if parsed is None:
                continue
            referenced_partition, referenced_offset, referenced_copy = parsed
            if referenced_copy == deterministic_copy_id(topic, referenced_partition, referenced_offset):
                referenced_deterministic.setdefault(referenced_partition, set()).add(referenced_offset)
        deterministic_ranges = conn.execute(
            """
            SELECT d.partition_id, d.first_offset, d.last_offset
            FROM deterministic_committed_ranges d
            JOIN checkpoints cp
              ON cp.scope_key = d.scope_key
             AND cp.topic = d.topic
             AND cp.partition_id = d.partition_id
            WHERE d.scope_key = ? AND d.topic = ?
              AND d.last_offset < cp.committed_offset
            """,
            (scope_key, topic),
        ).fetchall()
        for range_partition, first, last in deterministic_ranges:
            referenced = referenced_deterministic.get(int(range_partition), ())
            if any(int(first) <= offset <= int(last) for offset in referenced):
                continue
            conn.execute(
                """
                DELETE FROM deterministic_committed_ranges
                WHERE scope_key = ? AND topic = ? AND partition_id = ?
                  AND first_offset = ? AND last_offset = ?
                """,
                (scope_key, topic, int(range_partition), int(first), int(last)),
            )

    def _prune_resolved_flushes(self, conn: sqlite3.Connection, scope_key: str) -> None:
        rows = conn.execute(
            "SELECT flush_id, ranges_json FROM flushes WHERE scope_key = ? AND state NOT IN (?, ?, ?)",
            (scope_key, STATE_PREPARING, STATE_UNCERTAIN, "unproven"),
        ).fetchall()
        if not rows:
            return
        checkpoint_rows = conn.execute(
            "SELECT topic, partition_id, committed_offset FROM checkpoints WHERE scope_key = ?",
            (scope_key,),
        ).fetchall()
        checkpoints = {(str(row[0]), int(row[1])): int(row[2]) for row in checkpoint_rows}
        for flush_id, ranges_json in rows:
            ranges = [OffsetRange.from_wire(x) for x in json.loads(ranges_json)]
            if all(
                (r.topic, r.partition) in checkpoints and checkpoints[(r.topic, r.partition)] > r.last for r in ranges
            ):
                conn.execute("DELETE FROM flushes WHERE flush_id = ?", (flush_id,))

    def _advance_partition_checkpoint(
        self,
        conn: sqlite3.Connection,
        token: OwnershipToken,
        topic: str,
        partition: int,
        now: float,
        pending_ranges: list[OffsetRange],
        plan_cache: dict[str, set[tuple[str, int, int, str]] | None],
        changed_topics: set[str] | None = None,
    ) -> int | None:
        row = conn.execute(
            """
            SELECT committed_offset, next_position FROM checkpoints
            WHERE scope_key = ? AND topic = ? AND partition_id = ?
            """,
            (token.scope.key, topic, partition),
        ).fetchone()
        if row is None:
            return None
        committed, next_position = int(row[0]), row[1]
        pending_spans = [(r.first, r.last) for r in pending_ranges if r.topic == topic and r.partition == partition]
        sparse_ranges = [
            (int(first), int(last))
            for first, last in conn.execute(
                """
                SELECT first_offset, last_offset FROM sparse_ranges
                WHERE scope_key = ? AND topic = ? AND partition_id = ?
                ORDER BY first_offset, last_offset
                """,
                (token.scope.key, topic, partition),
            ).fetchall()
        ]
        sparse_index = 0
        candidate = committed
        delivery_batch: dict[int, tuple[str, str]] = {}
        outcome_batch: dict[int, dict[str, tuple[Any, ...]]] = {}
        while True:
            if next_position is not None and candidate >= int(next_position):
                break
            while sparse_index < len(sparse_ranges) and sparse_ranges[sparse_index][1] < candidate:
                sparse_index += 1
            if sparse_index < len(sparse_ranges):
                sparse_first, sparse_last = sparse_ranges[sparse_index]
                if sparse_first <= candidate <= sparse_last:
                    end = sparse_last
                    if next_position is not None:
                        end = min(end, int(next_position) - 1)
                    if end < candidate:
                        break
                    if any(first <= end and candidate <= last for first, last in pending_spans):
                        break
                    candidate = end + 1
                    continue
            if candidate not in delivery_batch:
                rows = conn.execute(
                    """
                    SELECT offset_value, kind, copies_json FROM deliveries
                    WHERE scope_key = ? AND topic = ? AND partition_id = ? AND offset_value >= ?
                    ORDER BY offset_value
                    LIMIT ?
                    """,
                    (token.scope.key, topic, partition, candidate, _CHECKPOINT_BATCH_SIZE),
                ).fetchall()
                delivery_batch = {int(row[0]): (row[1], row[2]) for row in rows}
                outcome_batch = {}
                if delivery_batch:
                    batch_offsets = sorted(delivery_batch)
                    placeholders = ", ".join("?" for _ in batch_offsets)
                    outcome_rows = conn.execute(
                        f"""
                        SELECT offset_value, copy_id, outcome, deletion_revision, reason, expires_at, flush_id
                        FROM outcomes
                        WHERE scope_key = ? AND topic = ? AND partition_id = ?
                          AND offset_value IN ({placeholders})
                        ORDER BY offset_value, copy_id
                        """,
                        (token.scope.key, topic, partition, *batch_offsets),
                    ).fetchall()
                    for outcome_row in outcome_rows:
                        outcome_batch.setdefault(int(outcome_row[0]), {})[str(outcome_row[1])] = outcome_row[1:]
            delivery = delivery_batch.get(candidate)
            if delivery is None:
                break
            kind, copies_json = delivery
            if any(first <= candidate <= last for first, last in pending_spans):
                break
            if kind == "sparse":
                candidate += 1
                continue
            copies = json.loads(copies_json)
            if not copies:
                break
            if not all(
                self._outcome_valid(
                    conn,
                    token.scope.key,
                    topic,
                    partition,
                    candidate,
                    copy_id,
                    now,
                    plan_cache,
                    outcome_by_copy=outcome_batch.get(candidate, {}),
                )
                for copy_id in copies
            ):
                break
            candidate += 1
        if candidate > committed:
            conn.execute(
                """
                UPDATE checkpoints SET committed_offset = ?, updated_at = ?
                WHERE scope_key = ? AND topic = ? AND partition_id = ?
                """,
                (candidate, now, token.scope.key, topic, partition),
            )
            self._prune_below_checkpoint(
                conn,
                token.scope.key,
                topic,
                partition,
                candidate,
                now,
                previous_offset=committed,
            )
            if changed_topics is not None:
                changed_topics.add(topic)
        return candidate

    def advance_checkpoints(
        self,
        token: OwnershipToken,
        partitions: Iterable[tuple[str, int]],
    ) -> dict[tuple[str, int], int | None]:
        pairs = list(dict.fromkeys((str(topic), int(partition)) for topic, partition in partitions))
        if not pairs:
            return {}
        result: dict[tuple[str, int], int | None] = {}
        with self._tx() as conn:
            now = self._now()
            self._require_owner(conn, token)
            pending_ranges = self._pending_ranges(conn, token.scope.key)
            plan_cache: dict[str, set[tuple[str, int, int, str]] | None] = {}
            changed_topics: set[str] = set()
            for topic, partition in pairs:
                result[(topic, partition)] = self._advance_partition_checkpoint(
                    conn, token, topic, partition, now, pending_ranges, plan_cache, changed_topics
                )
            for topic in sorted(changed_topics):
                self._prune_topic_proofs(conn, token.scope.key, topic)
            self._prune_resolved_flushes(conn, token.scope.key)
        return result

    def advance_checkpoint(
        self,
        token: OwnershipToken,
        topic: str,
        partition: int,
    ) -> int | None:
        return self.advance_checkpoints(token, [(topic, partition)]).get((str(topic), int(partition)))

    def checkpoint(self, scope: DestinationScope, topic: str, partition: int) -> CheckpointState | None:
        row = self._conn.execute(
            """
            SELECT start_offset, next_position, committed_offset, updated_at
            FROM checkpoints
            WHERE scope_key = ? AND topic = ? AND partition_id = ?
            """,
            (scope.key, topic, partition),
        ).fetchone()
        if row is None:
            return None
        return CheckpointState(
            topic=topic,
            partition=partition,
            start_offset=row[0],
            next_position=row[1],
            committed_offset=int(row[2]),
            updated_at=float(row[3]),
        )

    def checkpoint_offsets(self, scope: DestinationScope) -> dict[tuple[str, int], int]:
        rows = self._conn.execute(
            """
            SELECT topic, partition_id, committed_offset FROM checkpoints
            WHERE scope_key = ?
            """,
            (scope.key,),
        ).fetchall()
        return {(row[0], int(row[1])): int(row[2]) for row in rows}

    def is_committed(self, scope: DestinationScope, topic: str, partition: int, offset: int) -> bool:
        row = self._conn.execute(
            """
            SELECT last_offset FROM committed_intervals
            WHERE scope_key = ? AND topic = ? AND partition_id = ?
              AND first_offset <= ?
            ORDER BY first_offset DESC, last_offset DESC
            LIMIT 1
            """,
            (scope.key, topic, partition, offset),
        ).fetchone()
        return row is not None and int(row[0]) >= offset

    def committed_intervals(self, scope: DestinationScope, topic: str, partition: int) -> list[tuple[int, int]]:
        rows = self._conn.execute(
            """
            SELECT first_offset, last_offset FROM committed_intervals
            WHERE scope_key = ? AND topic = ? AND partition_id = ?
            ORDER BY first_offset, last_offset
            """,
            (scope.key, topic, partition),
        ).fetchall()
        return [(int(r[0]), int(r[1])) for r in rows]

    def uncommitted_ranges(
        self,
        scope: DestinationScope,
        topic: str,
        partition: int,
        first: int,
        last: int,
    ) -> list[tuple[int, int]]:
        if last < first:
            return []
        intervals = self.committed_intervals(scope, topic, partition)
        checkpoint = self._conn.execute(
            """
            SELECT start_offset, committed_offset FROM checkpoints
            WHERE scope_key = ? AND topic = ? AND partition_id = ?
            """,
            (scope.key, topic, partition),
        ).fetchone()
        if checkpoint is not None:
            start, committed = int(checkpoint[0]), int(checkpoint[1])
            if committed > start:
                intervals.append((start, committed - 1))
        intervals.sort()
        merged: list[tuple[int, int]] = []
        for start, end in intervals:
            if end < first or start > last:
                continue
            start, end = max(start, first), min(end, last)
            if merged and start <= merged[-1][1] + 1:
                merged[-1] = (merged[-1][0], max(merged[-1][1], end))
            else:
                merged.append((start, end))
        out: list[tuple[int, int]] = []
        cursor = first
        for start, end in merged:
            if cursor < start:
                out.append((cursor, start - 1))
            cursor = max(cursor, end + 1)
        if cursor <= last:
            out.append((cursor, last))
        return out


class RecoveryController:
    """Ownership/reconciliation/checkpoint operations for one sink instance."""

    def __init__(
        self,
        ledger: RecoveryLedger,
        sink: Any,
        owner_id: str,
        *,
        now: Callable[[], float] = time.time,
        sleep: Callable[[float], None] = time.sleep,
        reconcile_wait_s: float = 30.0,
        reconcile_poll_s: float = 1.0,
        stream_identity: str | None = None,
    ) -> None:
        self.ledger = ledger
        self.sink = sink
        self.owner_id = owner_id
        self._now = now
        self._sleep = sleep
        self._reconcile_wait_s = reconcile_wait_s
        self._reconcile_poll_s = reconcile_poll_s
        self.stream_identity = stream_identity
        self.scope: DestinationScope | None = None
        self.token: OwnershipToken | None = None
        self._buffered: list[Callable[[], None]] = []

    def _normalize_scope(self, scope: DestinationScope | None) -> DestinationScope | None:
        if scope is None or self.stream_identity is None:
            return scope
        if scope.stream_identity is None:
            return replace(scope, stream_identity=self.stream_identity)
        if scope.stream_identity != self.stream_identity:
            raise DestinationChangedError(
                "destination stream identity changed while this writer held ownership; "
                "restart to reconcile the new stream"
            )
        return scope

    @classmethod
    def open(
        cls,
        state_path: str | Path,
        sink: Any,
        owner_id: str,
        **kwargs: Any,
    ) -> RecoveryController:
        ledger = RecoveryLedger(state_path, now=kwargs.get("now", time.time))
        controller = cls(ledger, sink, owner_id, **kwargs)
        scope = controller._normalize_scope(sink.destination_scope())
        if scope is not None:
            controller._bind(scope)
        return controller

    def _bootstrap_key(self) -> str | None:
        method = getattr(self.sink, "recovery_bootstrap_key", None)
        if callable(method):
            key = method()
            if isinstance(key, str) and key:
                return key
        if self.stream_identity:
            return f"stream:{self.stream_identity}"
        return None

    def bootstrap_fetch_positions(self) -> dict[tuple[str, int], tuple[int, int]]:
        """Saved broker-validated positions for a scope that is not bound yet."""
        if self.token is not None:
            return {}
        bootstrap_key = self._bootstrap_key()
        if bootstrap_key is None:
            return {}
        return {
            (topic, partition): (start_offset, next_position)
            for topic, partition, start_offset, next_position in self.ledger.bootstrap_fetch_positions(bootstrap_key)
        }

    def bootstrap_sparse_ranges(self) -> dict[tuple[str, int], list[tuple[int, int]]]:
        """Saved source-confirmed sparse evidence for an unbound scope."""
        if self.token is not None:
            return {}
        bootstrap_key = self._bootstrap_key()
        if bootstrap_key is None:
            return {}
        ranges: dict[tuple[str, int], list[tuple[int, int]]] = {}
        for topic, partition, first, last in self.ledger.bootstrap_sparse_ranges(bootstrap_key):
            ranges.setdefault((topic, partition), []).append((first, last))
        return ranges

    def _bind(self, scope: DestinationScope) -> None:
        scope = self._normalize_scope(scope)
        assert scope is not None
        token = self.ledger.acquire(scope, self.owner_id)
        self.scope = scope
        self.token = token
        self.reconcile_pending(wait_s=self._reconcile_wait_s)
        buffered, self._buffered = self._buffered, []
        for action in buffered:
            action()
        bootstrap_key = self._bootstrap_key()
        if bootstrap_key is not None:
            self.ledger.consume_bootstrap_fetch_positions(token, bootstrap_key)
            self.ledger.consume_bootstrap_sparse(token, bootstrap_key)

    def ensure_bound(self, sink: Any, batch_schema: Any = None) -> DestinationScope:
        if self.token is not None and self.scope is not None:
            resolve = getattr(sink, "resolve_recovery_scope", None)
            if resolve is not None and batch_schema is not None:
                current = resolve(batch_schema)
            else:
                current = sink.destination_scope()
            current = self._normalize_scope(current)
            if current is None or current.key != self.scope.key:
                raise DestinationChangedError(
                    "destination scope changed while this writer held ownership; restart to reconcile the new scope"
                )
            return self.scope
        scope = self._normalize_scope(sink.destination_scope())
        if scope is None and batch_schema is not None:
            prepare = getattr(sink, "prepare_scope", None)
            if prepare is not None:
                scope = self._normalize_scope(prepare(batch_schema))
        if scope is None:
            raise RuntimeError("destination scope could not be resolved")
        self._bind(scope)
        return scope

    def reconcile_attempt(self, attempt: FlushAttempt) -> str:
        """Ask the destination for one outstanding attempt's durable outcome."""
        if self.token is None or self.scope is None:
            raise RuntimeError("recovery controller is not bound to a destination scope")
        if attempt.staged_plan and not attempt.staged_evidence_digest:
            log.warning(
                "Pending staged flush %s has no persisted evidence digest; refusing to acknowledge its receipt",
                attempt.flush_id,
            )
            return "unknown"
        reconcile = getattr(self.sink, "reconcile_commit", None)
        if reconcile is None:
            return "unknown"
        try:
            return reconcile(self.scope, attempt)
        except Exception:  # noqa: BLE001 - unknown is the safe classification
            log.warning(
                "Commit reconciliation failed for flush %s; treating outcome as unknown",
                attempt.flush_id,
                exc_info=True,
            )
            return "unknown"

    def reconcile_pending(self, *, wait_s: float | None = None) -> None:
        if self.token is None or self.scope is None:
            return
        deadline = self._now() + (self._reconcile_wait_s if wait_s is None else wait_s)
        while True:
            pending = self.ledger.pending_flushes(self.scope)
            if not pending:
                return
            unresolved = False
            for attempt in pending:
                if attempt.state == STATE_PREPARING:
                    # A hard stop during schema work, encoding or upload
                    # never reached the catalog call, so no receipt can
                    # exist for this attempt. It is safe to retry.
                    self.ledger.mark_aborted(self.token, attempt)
                    continue
                outcome = self.reconcile_attempt(attempt)
                if outcome == "committed":
                    if not attempt.exact:
                        raise UnsupportedRecoveryTransformError(
                            f"pending flush {attempt.flush_id} is not an exact row-preserving attempt; "
                            "refusing to credit its deliveries"
                        )
                    if not commit_key_matches_sink(
                        self.sink,
                        self.scope,
                        attempt.ranges,
                        attempt.key_plan,
                        attempt.commit_key,
                    ):
                        raise UnsupportedRecoveryTransformError(
                            f"pending flush {attempt.flush_id} has a commit key that is not bound to its "
                            "recovery publication plan; refusing to credit a reused receipt"
                        )
                    self.ledger.mark_committed(
                        self.token,
                        attempt,
                        published_copies=attempt.published_plan_copies,
                    )
                    self.ledger.advance_checkpoints(
                        self.token,
                        sorted({(r.topic, r.partition) for r in attempt.ranges}),
                    )
                elif outcome == "not_committed":
                    self.ledger.mark_aborted(self.token, attempt, verified_not_committed=True)
                else:
                    unresolved = True
            if not unresolved:
                return
            if self._now() >= deadline:
                raise ReconciliationPending(
                    f"unresolved commit outcome for scope {self.scope.key}; refusing to start replacements"
                )
            self._sleep(self._reconcile_poll_s)

    def begin_flush(
        self,
        ranges: Iterable[OffsetRange | Sequence[Any]],
        *,
        commit_key: str | None = None,
        planned_copies: Iterable[PublishedCopy | Sequence[Any]] | None = None,
        staged_plan: Iterable[StagedPlanCopy | Sequence[Any]] | None = None,
        already_handled_copies: Iterable[tuple[PublishedCopy | Sequence[Any], PublishedCopy | Sequence[Any]]]
        | None = None,
        exact: bool = False,
    ) -> FlushAttempt:
        if self.token is None:
            raise RuntimeError("recovery controller is not bound to a destination scope")
        return self.ledger.begin_flush(
            self.token,
            ranges,
            commit_key=commit_key,
            planned_copies=planned_copies,
            staged_plan=staged_plan,
            already_handled_copies=already_handled_copies,
            exact=exact,
        )

    def commit_flush(
        self,
        attempt: FlushAttempt,
        *,
        published_copies: Iterable[PublishedCopy | StagedPlanCopy | Sequence[Any]] | None = None,
    ) -> None:
        if self.token is None:
            raise RuntimeError("recovery controller is not bound to a destination scope")
        self.ledger.mark_committed(self.token, attempt, published_copies=published_copies)

    def mark_submitted(
        self,
        attempt: FlushAttempt,
        *,
        staged_evidence_digest: str | None = None,
    ) -> FlushAttempt:
        if self.token is None or self.scope is None:
            raise RuntimeError("recovery controller is not bound to a destination scope")
        if attempt.staged_plan and not commit_key_matches_sink(
            self.sink,
            self.scope,
            attempt.ranges,
            attempt.key_plan,
            attempt.commit_key,
        ):
            raise UnsupportedRecoveryTransformError(
                f"staged flush attempt {attempt.flush_id} commit key does not bind its exact submitted copy set; "
                "refusing to submit"
            )
        if attempt.staged_plan and staged_evidence_digest is None:
            staged_evidence_digest = self._staged_evidence_digest_from_sink()
        if attempt.staged_plan and staged_evidence_digest is None and not attempt.staged_evidence_digest:
            raise UnsupportedRecoveryTransformError(
                f"staged flush attempt {attempt.flush_id} has no verified evidence digest; "
                "refusing to record a submission without it"
            )
        self.ledger.mark_submitted(self.token, attempt, staged_evidence_digest=staged_evidence_digest)
        if staged_evidence_digest is None:
            return attempt
        if attempt.state == STATE_UNCERTAIN and attempt.staged_evidence_digest is not None:
            return attempt
        if attempt.staged_evidence_digest == staged_evidence_digest:
            return attempt
        return replace(attempt, staged_evidence_digest=staged_evidence_digest)

    def _staged_evidence_digest_from_sink(self) -> str | None:
        for name in ("last_evidence_digest", "last_verified_evidence_digest", "prepared_evidence_digest"):
            getter = getattr(self.sink, name, None)
            if callable(getter):
                digest = getter()
                if isinstance(digest, str) and digest:
                    return digest
        return None

    def abort_flush(self, attempt: FlushAttempt, *, verified_not_committed: bool = False) -> None:
        if self.token is None:
            raise RuntimeError("recovery controller is not bound to a destination scope")
        self.ledger.mark_aborted(self.token, attempt, verified_not_committed=verified_not_committed)

    def mark_unproven(self, attempt: FlushAttempt) -> None:
        if self.token is None:
            raise RuntimeError("recovery controller is not bound to a destination scope")
        self.ledger.mark_unproven(self.token, attempt)

    def _require_bound(self) -> OwnershipToken:
        if self.token is None or self.scope is None:
            raise RuntimeError("recovery controller is not bound to a destination scope")
        return self.token

    def record_delivery(
        self,
        topic: str,
        partition: int,
        offset: int,
        copies: Iterable[str] | None = None,
    ) -> None:
        if self.token is None:
            frozen_copies = None if copies is None else tuple(copies)
            self._buffered.append(
                lambda: self.record_delivery(topic, partition, offset, frozen_copies)  # noqa: B023
            )
            return
        self.ledger.record_delivery(self.token, topic, partition, offset, copies)

    def record_deliveries(
        self,
        deliveries: Iterable[Sequence[Any]],
    ) -> None:
        batch = list(deliveries)
        if not batch:
            return
        if self.token is None:
            frozen = tuple((item[0], item[1], item[2], tuple(item[3]) if len(item) == 4 else None) for item in batch)
            self._buffered.append(lambda: self.record_deliveries(frozen))  # noqa: B023
            return
        self.ledger.record_deliveries(self.token, batch)

    def record_sparse_ranges(
        self,
        spans: Iterable[Sequence[Any]],
        *,
        source_confirmed: bool,
    ) -> None:
        if not source_confirmed:
            raise ValueError("sparse positions require explicit source confirmation")
        merged = _coalesce_sparse_spans(spans)
        if not merged:
            return
        if self.token is None:
            bootstrap_key = self._bootstrap_key()
            if bootstrap_key is None:
                raise RuntimeError(
                    "cannot persist sparse evidence before a destination scope binds without a "
                    "destination bootstrap identity"
                )
            self.ledger.record_bootstrap_sparse(
                bootstrap_key,
                merged,
                source_confirmed=True,
            )
            return
        self.ledger.record_sparse_ranges(self.token, merged, source_confirmed=True)

    def record_sparse_range(
        self,
        topic: str,
        partition: int,
        *,
        first_offset: int,
        last_offset: int,
        source_confirmed: bool,
    ) -> None:
        self.record_sparse_ranges(
            [(topic, partition, first_offset, last_offset)],
            source_confirmed=source_confirmed,
        )

    def record_sparse(
        self,
        topic: str,
        partition: int,
        offsets: Iterable[int],
        *,
        source_confirmed: bool,
    ) -> None:
        if not source_confirmed:
            raise ValueError("sparse positions require explicit source confirmation")
        spans = [(topic, partition, first, last) for first, last in _offset_spans(offsets)]
        self.record_sparse_ranges(spans, source_confirmed=True)

    def record_fetch_positions(
        self,
        topic: str,
        partition: int,
        *,
        start_offset: int,
        next_position: int,
    ) -> None:
        if self.token is None:
            bootstrap_key = self._bootstrap_key()
            if bootstrap_key is not None:
                self.ledger.record_bootstrap_fetch_positions(
                    bootstrap_key,
                    topic,
                    partition,
                    start_offset=start_offset,
                    next_position=next_position,
                )
                return
            self._buffered.append(
                lambda: self.record_fetch_positions(
                    topic, partition, start_offset=start_offset, next_position=next_position
                )  # noqa: B023
            )
            return
        self.ledger.record_fetch_positions(
            self.token, topic, partition, start_offset=start_offset, next_position=next_position
        )

    def consume_bootstrap_sparse(self) -> int:
        """Attach deferred bootstrap sparse ranges once a validated checkpoint exists."""
        if self.token is None:
            return 0
        bootstrap_key = self._bootstrap_key()
        if bootstrap_key is None:
            return 0
        return self.ledger.consume_bootstrap_sparse(self.token, bootstrap_key)

    def initialize_checkpoint(self, topic: str, partition: int, *, start_offset: int) -> None:
        token = self._require_bound()
        self.ledger.initialize_checkpoint(token, topic, partition, start_offset=start_offset)

    def record_outcome(
        self,
        topic: str,
        partition: int,
        offset: int,
        copy_id: str,
        outcome: str,
        *,
        reason: str | None = None,
    ) -> None:
        token = self._require_bound()
        self.ledger.record_outcome(token, topic, partition, offset, copy_id, outcome, reason=reason)

    def record_rejection(self, topic: str, partition: int, offset: int, reason: str) -> None:
        token = self._require_bound()
        self.ledger.record_rejection(token, topic, partition, offset, reason)

    def record_outside_selection(
        self,
        topic: str,
        partition: int,
        offset: int,
        *,
        reason: str | None = None,
    ) -> None:
        token = self._require_bound()
        self.ledger.record_outside_selection(token, topic, partition, offset, reason=reason)

    def record_already_handled(
        self,
        topic: str,
        partition: int,
        offset: int,
        copy_id: str,
        *,
        reason: str,
    ) -> None:
        token = self._require_bound()
        self.ledger.record_already_handled(token, topic, partition, offset, copy_id, reason=reason)

    def record_verified_exclusion(
        self,
        topic: str,
        partition: int,
        offset: int,
        copy_id: str,
        selection: SealedSelection,
        *,
        team_id: int,
        source_clock_us: int | None,
        source_clock_present: bool,
    ) -> None:
        token = self._require_bound()
        self.ledger.record_verified_exclusion(
            token,
            topic,
            partition,
            offset,
            copy_id,
            selection,
            team_id=team_id,
            source_clock_us=source_clock_us,
            source_clock_present=source_clock_present,
        )

    def advance_checkpoints(self, partitions: Iterable[tuple[str, int]]) -> dict[tuple[str, int], int | None]:
        token = self._require_bound()
        return self.ledger.advance_checkpoints(token, partitions)

    def advance_checkpoint(self, topic: str, partition: int) -> int | None:
        token = self._require_bound()
        return self.ledger.advance_checkpoint(token, topic, partition)

    def checkpoint(self, topic: str, partition: int) -> CheckpointState | None:
        if self.scope is None:
            return None
        return self.ledger.checkpoint(self.scope, topic, partition)

    def checkpoint_offsets(self) -> dict[tuple[str, int], int]:
        if self.scope is None:
            return {}
        return self.ledger.checkpoint_offsets(self.scope)

    def uncommitted_ranges(self, topic: str, partition: int, first: int, last: int) -> list[tuple[int, int]]:
        if self.scope is None:
            return [(first, last)]
        return self.ledger.uncommitted_ranges(self.scope, topic, partition, first, last)

    def is_committed(self, topic: str, partition: int, offset: int) -> bool:
        if self.scope is None:
            return False
        return self.ledger.is_committed(self.scope, topic, partition, offset)

    def close(self) -> None:
        try:
            if self.token is not None:
                self.ledger.release(self.token)
        finally:
            self.ledger.close()
