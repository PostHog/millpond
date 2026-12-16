"""Unit tests for destination-scoped writer fencing and checkpoint recovery."""

from __future__ import annotations

import json
import time
from contextlib import contextmanager
from unittest.mock import MagicMock, patch

import httpx
import pyarrow as pa
import pytest
from confluent_kafka import TopicPartition

from millpond import staged
from millpond.main import (
    _commit_sparse_progress,
    _flush,
    _recovery_message_position,
    _recovery_partition_eof,
    _seed_recovery_checkpoints,
)
from millpond.recovery import (
    AlreadyCommittedError,
    DestinationChangedError,
    DestinationScope,
    FencedError,
    InvalidExclusionError,
    OffsetRange,
    OutcomeConflictError,
    OverlappingCommittedRangeError,
    PublishedCopy,
    ReconciliationPending,
    RecoveryController,
    RecoveryLedger,
    SealedSelection,
    StagedPlanCopy,
    UnsupportedRecoveryTransformError,
    _derive_legacy_commit_key,
    commit_key_matches_plan,
    derive_commit_key,
    deterministic_copy_id,
)


class _Clock:
    def __init__(self, value: float = 1_000.0) -> None:
        self.value = value

    def __call__(self) -> float:
        return self.value


class _FakeSink:
    def __init__(
        self,
        scope: DestinationScope | None,
        outcomes=None,
        *,
        write_rows=None,
        replay=False,
        exact_problem=None,
        write_error=None,
        definitive_refusal=False,
    ) -> None:
        self.scope = scope
        self.outcomes = list(outcomes or [])
        self.reconcile_calls = []
        self.writes = []
        self.write_rows = write_rows
        self.replay = replay
        self.exact_problem = exact_problem
        self.write_error = write_error
        self.definitive_refusal = definitive_refusal
        self.pre_submit = True

    def destination_scope(self):
        return self.scope

    def recovery_bootstrap_key(self):
        return "fake-bootstrap"

    def resolve_recovery_scope(self, batch_schema=None):
        return self.scope

    def commit_key(self, scope, kafka_offsets, planned_copies=None):
        return derive_commit_key(scope, kafka_offsets, planned_copies=planned_copies)

    def reconcile_commit(self, scope, attempt):
        self.reconcile_calls.append(attempt)
        if not self.outcomes:
            return "unknown"
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    def row_exactness_problem(self, batch):
        return self.exact_problem

    def reset_caches(self):
        pass

    def last_write_was_replay(self):
        return self.replay

    def last_write_was_pre_submit(self):
        return self.pre_submit

    def last_write_was_definitive_refusal(self):
        return self.definitive_refusal

    def write(self, batch, **kwargs):
        self.writes.append((batch, kwargs))
        self.pre_submit = True
        if self.write_error is not None:
            raise self.write_error
        self.pre_submit = False
        on_submit = kwargs.get("on_commit_submit")
        if on_submit is not None:
            on_submit()
        if self.write_rows is None:
            return len(batch)
        return self.write_rows


class _FakeStagedRecoverySink(staged.StagedSink):
    def __init__(self, scope: DestinationScope, actions, *, attempts: int = 1, reconcile_outcomes=None) -> None:
        self.scope = scope
        self.actions = list(actions)
        self.attempts = attempts
        self.reconcile_outcomes = list(reconcile_outcomes or ["unknown"])
        self.write_calls = []
        self.reconcile_calls = []
        self._sink = None
        self._last_write_copy_ids = ()
        self._last_write_replayed = False
        self._last_write_pre_submit = True
        self._last_write_definitive_refusal = False
        self._last_write_confirmed_pre_send = False
        self._maybe_submitted = False
        self._evidence_digest = None

    def destination_scope(self):
        return self.scope

    def resolve_recovery_scope(self, batch_schema=None):
        return self.scope

    def recovery_bootstrap_key(self):
        return "fake-staged-bootstrap"

    def reconcile_commit(self, scope, attempt):
        self.reconcile_calls.append(attempt)
        return self.reconcile_outcomes.pop(0) if self.reconcile_outcomes else "unknown"

    def is_retryable(self, exc):
        return True

    def write_flush_deadline(self):
        return None

    def commit_key(self, scope, kafka_offsets, planned_copies=None):
        return "staged-key"

    def commit_key_matches(self, scope, kafka_offsets, planned_copies, commit_key):
        return commit_key == "staged-key"

    def row_exactness_problem(self, batch):
        return None

    def write_retry_budget(self):
        return self.attempts, 0.0

    def last_write_was_replay(self):
        return self._last_write_replayed

    def last_write_was_pre_submit(self):
        return self._last_write_pre_submit

    def last_write_was_definitive_refusal(self):
        return self._last_write_definitive_refusal

    def last_write_failure_confirmed_pre_send(self):
        return self._last_write_confirmed_pre_send

    def prepared_may_have_been_submitted(self):
        return self._maybe_submitted

    def last_evidence_digest(self):
        return self._evidence_digest

    def reset_caches(self):
        pass

    def close(self):
        pass

    def write(self, batch, **kwargs):
        self.write_calls.append(dict(kwargs))
        kind, digest = self.actions.pop(0)
        self._last_write_copy_ids = ()
        self._last_write_replayed = False
        self._last_write_pre_submit = True
        self._last_write_definitive_refusal = False
        self._last_write_confirmed_pre_send = False
        self._evidence_digest = digest
        if kind == "replay":
            self._last_write_replayed = True
            return 0
        on_submit = kwargs.get("on_commit_submit")
        if on_submit is not None:
            on_submit()
        self._last_write_pre_submit = False
        if kind == "pre_send":
            self._last_write_confirmed_pre_send = True
            raise httpx.ConnectError("refused")
        if kind == "ambiguous":
            self._maybe_submitted = True
            raise httpx.ReadTimeout("lost")
        self._maybe_submitted = True
        self._last_write_copy_ids = tuple(batch.column("copy_id").to_pylist())
        return batch.num_rows


class _FakeKafka:
    def __init__(self, assigned, committed, *, seek_error=None):
        self._assigned = assigned
        self._committed = committed
        self._seek_error = seek_error
        self.commits = []
        self.seeks = []

    def assignment(self):
        return self._assigned

    def committed(self, tps, timeout=None):
        return self._committed

    def commit(self, offsets, asynchronous=False):
        self.commits.append((offsets, asynchronous))

    def seek(self, tp):
        if self._seek_error is not None:
            raise self._seek_error
        self.seeks.append(tp)


class _CountingCursor:
    def __init__(self, cursor, owner):
        self._cursor = cursor
        self._owner = owner

    def fetchone(self):
        row = self._cursor.fetchone()
        if row is not None:
            self._owner.rows_read += 1
        return row

    def fetchall(self):
        rows = self._cursor.fetchall()
        self._owner.rows_read += len(rows)
        return rows

    def __getattr__(self, name):
        return getattr(self._cursor, name)


class _CountingConnection:
    def __init__(self, conn):
        self._conn = conn
        self.rows_read = 0

    def execute(self, sql, params=()):
        cursor = self._conn.execute(sql, params)
        if sql.lstrip().upper().startswith("SELECT"):
            return _CountingCursor(cursor, self)
        return cursor

    def __getattr__(self, name):
        return getattr(self._conn, name)


def _scope(stream: str = "events", table_id: str = "table-1", generation: str = "gen-1") -> DestinationScope:
    return DestinationScope("catalog", table_id, generation, stream)


def _copy(topic: str, partition: int, offset: int, copy_id: str | None = None) -> PublishedCopy:
    return PublishedCopy(topic, partition, offset, copy_id or f"{topic}:{partition}:{offset}")


def _staged_recovery_table(copy_id: str = "c1", source_id: str = "s1", team_id: int = 7) -> pa.Table:
    return pa.table(
        {
            "team_id": pa.array([team_id], type=pa.int64()),
            "source_id": [source_id],
            "copy_id": [copy_id],
            "event": ["pageview"],
        }
    )


def _capture_flush_rows_before_checkpoint_advance(ctrl, ledger):
    captured = []
    advance = ctrl.advance_checkpoints

    def capture(partitions):
        captured.append(ledger._conn.execute("SELECT state, staged_evidence_digest FROM flushes").fetchall())
        return advance(partitions)

    ctrl.advance_checkpoints = capture
    return captured


def _mark_committed(
    ledger: RecoveryLedger,
    token,
    topic: str,
    partition: int,
    offset: int,
    copy_id: str | None = None,
) -> PublishedCopy:
    copy = _copy(topic, partition, offset, copy_id)
    ranges = [(topic, partition, offset, offset)]
    key = derive_commit_key(token.scope, ranges, planned_copies=[copy])
    attempt = ledger.begin_flush(token, ranges, commit_key=key, planned_copies=[copy], exact=True)
    ledger.mark_submitted(token, attempt)
    ledger.mark_committed(token, attempt, published_copies=[copy])
    return copy


class TestOwnershipFencing:
    def test_new_generation_fences_the_old_owner(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        old = ledger.acquire(scope, "old")
        new = ledger.acquire(scope, "new")
        assert new.generation == old.generation + 1

        with pytest.raises(FencedError):
            ledger.begin_flush(old, [("events", 0, 1, 2)])
        with pytest.raises(FencedError):
            ledger.record_delivery(old, "events", 0, 1)
        with pytest.raises(FencedError):
            ledger.record_outside_selection(old, "events", 0, 1)
        with pytest.raises(FencedError):
            ledger.record_sparse(old, "events", 0, [3], source_confirmed=True)
        with pytest.raises(FencedError):
            ledger.advance_checkpoint(old, "events", 0)
        ledger.record_delivery(new, "events", 0, 1)
        _mark_committed(ledger, new, "events", 0, 1)
        assert ledger.advance_checkpoint(new, "events", 0) == 2

    def test_scope_includes_catalog_table_generation_and_stream(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        events = ledger.acquire(_scope(stream="events"), "w1")
        nrt = ledger.acquire(_scope(stream="events_nrt"), "w2")
        replacement = ledger.acquire(_scope(generation="gen-2"), "w3")
        assert events.scope.key != nrt.scope.key != replacement.scope.key

        ledger.record_delivery(events, "events", 0, 10)
        _mark_committed(ledger, events, "events", 0, 10)
        ledger.record_fetch_positions(events, "events", 0, start_offset=10, next_position=11)
        assert ledger.advance_checkpoint(events, "events", 0) == 11

        assert ledger.checkpoint(_scope(stream="events_nrt"), "events", 0) is None
        assert ledger.checkpoint(_scope(generation="gen-2"), "events", 0) is None
        assert ledger.uncommitted_ranges(_scope(generation="gen-2"), "events", 0, 10, 10) == [(10, 10)]

    def test_begin_flush_rejects_overlapping_committed_ranges(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        token = ledger.acquire(scope, "w1")
        ledger.record_delivery(token, "events", 0, 10)
        copy = _copy("events", 0, 10)
        attempt = ledger.begin_flush(token, [("events", 0, 10, 20)], planned_copies=[copy], exact=True)
        ledger.mark_submitted(token, attempt)
        ledger.mark_committed(token, attempt, published_copies=[copy])
        assert ledger.uncommitted_ranges(scope, "events", 0, 10, 25) == [(11, 25)]
        with pytest.raises(OverlappingCommittedRangeError):
            ledger.begin_flush(token, [("events", 0, 10, 15)])
        with pytest.raises(AlreadyCommittedError):
            ledger.begin_flush(token, [("events", 0, 10, 20)])
        allowed = ledger.begin_flush(token, [("events", 0, 11, 25)], planned_copies=[], exact=True)
        assert allowed.state == "preparing"
        ledger.close()

    def test_pending_flush_rejects_different_plan_key_or_exactness(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        copy = _copy("events", 0, 10)
        first = ledger.begin_flush(
            token, [("events", 0, 10, 10)], commit_key="key-1", planned_copies=[copy], exact=True
        )
        with pytest.raises(OutcomeConflictError, match="different commit key"):
            ledger.begin_flush(token, [("events", 0, 10, 10)], commit_key="key-2", planned_copies=[copy], exact=True)
        with pytest.raises(OutcomeConflictError, match="different commit key"):
            ledger.begin_flush(token, [("events", 0, 10, 10)], commit_key="key-1", planned_copies=[], exact=True)
        with pytest.raises(OutcomeConflictError, match="different commit key"):
            ledger.begin_flush(token, [("events", 0, 10, 10)], commit_key="key-1", planned_copies=[copy], exact=False)
        same = ledger.begin_flush(token, [("events", 0, 10, 10)], commit_key="key-1", planned_copies=[copy], exact=True)
        assert same.flush_id == first.flush_id
        ledger.close()

    def test_begin_flush_rejects_overlapping_preparing_attempt_and_allows_identical_retry(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        planned = [_copy("events", 0, offset) for offset in (10, 11, 12)]
        for copy in planned:
            ledger.record_delivery(token, copy.topic, copy.partition, copy.offset, [copy.copy_id])
        ranges = [("events", 0, 10, 12)]
        key = derive_commit_key(token.scope, ranges, planned_copies=planned)
        first = ledger.begin_flush(
            token,
            ranges,
            commit_key=key,
            planned_copies=planned,
            exact=True,
        )
        with pytest.raises(UnsupportedRecoveryTransformError, match="overlaps preparing"):
            ledger.begin_flush(
                token,
                [("events", 0, 10, 13)],
                commit_key="key-2",
                planned_copies=[*planned, _copy("events", 0, 13)],
                exact=True,
            )
        retry = ledger.begin_flush(
            token,
            ranges,
            commit_key=key,
            planned_copies=planned,
            exact=True,
        )
        assert retry.flush_id == first.flush_id
        assert retry.state == "preparing"
        ledger.close()

    def test_mark_submitted_rechecks_competing_attempts_atomically(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        token = ledger.acquire(scope, "w1")
        planned = [_copy("events", 0, offset) for offset in (10, 11, 12)]
        for copy in planned:
            ledger.record_delivery(token, copy.topic, copy.partition, copy.offset, [copy.copy_id])
        ranges = [("events", 0, 10, 12)]
        first = ledger.begin_flush(
            token,
            ranges,
            commit_key=derive_commit_key(scope, ranges, planned_copies=planned),
            planned_copies=planned,
            exact=True,
        )
        with ledger._tx() as conn:
            conn.execute(
                """
                INSERT INTO flushes
                    (flush_id, scope_key, flush_key, generation, owner_id, ranges_json,
                     planned_copies_json, exact, commit_key, state, created_at, resolved_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
                """,
                (
                    "legacy-competing",
                    scope.key,
                    "legacy-competing",
                    token.generation,
                    token.owner_id,
                    json.dumps([OffsetRange("events", 0, 10, 13).to_wire()]),
                    "[]",
                    1,
                    "key-2",
                    "preparing",
                    1.0,
                ),
            )
        for competing_state in ("preparing", "uncertain", "unproven"):
            with ledger._tx() as conn:
                conn.execute(
                    "UPDATE flushes SET state = ? WHERE flush_id = 'legacy-competing'",
                    (competing_state,),
                )
            with pytest.raises(UnsupportedRecoveryTransformError, match=f"overlaps {competing_state}"):
                ledger.mark_submitted(token, first)
            assert (
                ledger._conn.execute("SELECT state FROM flushes WHERE flush_id = ?", (first.flush_id,)).fetchone()[0]
                == "preparing"
            )
        with ledger._tx() as conn:
            conn.execute("DELETE FROM flushes WHERE flush_id = 'legacy-competing'")
        ledger.mark_submitted(token, first)
        assert (
            ledger._conn.execute("SELECT state FROM flushes WHERE flush_id = ?", (first.flush_id,)).fetchone()[0]
            == "uncertain"
        )
        ledger.close()

    def test_aborted_flush_cannot_reopen_over_committed_interval(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        aborted = ledger.begin_flush(token, [("events", 0, 10, 12)], commit_key="key-1", exact=True)
        ledger.mark_aborted(token, aborted)
        for offset in range(10, 14):
            ledger.record_delivery(token, "events", 0, offset)
        planned = [_copy("events", 0, offset) for offset in range(10, 14)]
        ranges = [("events", 0, 10, 13)]
        committed = ledger.begin_flush(
            token,
            ranges,
            commit_key=derive_commit_key(token.scope, ranges, planned_copies=planned),
            planned_copies=planned,
            exact=True,
        )
        ledger.mark_submitted(token, committed)
        ledger.mark_committed(token, committed, published_copies=planned)
        with pytest.raises(OverlappingCommittedRangeError):
            ledger.begin_flush(token, [("events", 0, 10, 12)], commit_key="key-1", exact=True)
        ledger.close()

    def test_begin_flush_rejects_any_overlap_with_unproven_attempt(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        attempt = ledger.begin_flush(token, [("events", 0, 10, 20)], exact=True)
        ledger.mark_unproven(token, attempt)
        with pytest.raises(UnsupportedRecoveryTransformError, match="overlaps unproven"):
            ledger.begin_flush(token, [("events", 0, 10, 21)], exact=True)
        with pytest.raises(UnsupportedRecoveryTransformError, match="overlaps unproven"):
            ledger.begin_flush(token, [("events", 0, 15, 25)], exact=True)
        # A disjoint range is still allowed.
        other = ledger.begin_flush(token, [("events", 0, 21, 30)], exact=True)
        assert other.state == "preparing"
        ledger.close()


class TestCheckpointRecovery:
    def test_sparse_positions_require_source_confirmation_and_advance(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        token = ledger.acquire(scope, "w1")
        ledger.record_fetch_positions(token, "events", 0, start_offset=20, next_position=24)
        ledger.record_delivery(token, "events", 0, 20)
        _mark_committed(ledger, token, "events", 0, 20)
        ledger.record_delivery(token, "events", 0, 23)
        _mark_committed(ledger, token, "events", 0, 23)
        with pytest.raises(ValueError, match="source confirmation"):
            ledger.record_sparse(token, "events", 0, [21, 22], source_confirmed=False)
        assert ledger.advance_checkpoint(token, "events", 0) == 21
        ledger.record_sparse(token, "events", 0, [21, 22], source_confirmed=True)
        assert ledger.advance_checkpoint(token, "events", 0) == 24
        cp = ledger.checkpoint(scope, "events", 0)
        assert (cp.start_offset, cp.next_position, cp.committed_offset) == (20, 24, 24)
        ledger.close()

    def test_later_offset_never_implies_coverage_of_a_gap(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        ledger.record_fetch_positions(token, "events", 0, start_offset=20, next_position=25)
        ledger.record_delivery(token, "events", 0, 20)
        _mark_committed(ledger, token, "events", 0, 20)
        ledger.record_delivery(token, "events", 0, 24)
        _mark_committed(ledger, token, "events", 0, 24)
        assert ledger.advance_checkpoint(token, "events", 0) == 21
        ledger.close()

    def test_delivered_uncommitted_record_blocks_until_verified(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        ledger.record_delivery(token, "events", 0, 20)
        _mark_committed(ledger, token, "events", 0, 20)
        ledger.record_delivery(token, "events", 0, 21)
        ledger.record_delivery(token, "events", 0, 22)
        _mark_committed(ledger, token, "events", 0, 22)
        assert ledger.advance_checkpoint(token, "events", 0) == 21
        _mark_committed(ledger, token, "events", 0, 21)
        assert ledger.advance_checkpoint(token, "events", 0) == 23
        ledger.close()

    def test_empty_output_alone_does_not_advance_checkpoint(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        ledger.record_delivery(token, "events", 0, 10, ["copy-a"])
        assert ledger.advance_checkpoint(token, "events", 0) == 10
        ledger.close()

    def test_outcome_vocabulary_and_rejection_reason(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        ledger.record_delivery(token, "events", 0, 0, ["copy-3"])
        _mark_committed(ledger, token, "events", 0, 0, "copy-3")
        ledger.record_delivery(token, "events", 0, 1)
        ledger.record_outside_selection(token, "events", 0, 1, reason="filter_excluded")
        ledger.record_delivery(token, "events", 0, 2)
        ledger.record_rejection(token, "events", 0, 2, "missing_team_id")
        ledger.record_delivery(token, "events", 0, 3, ["copy-3"])
        ledger.record_already_handled(token, "events", 0, 3, "copy-3", reason="committed-copy:events:0:0:copy-3")
        assert ledger.advance_checkpoint(token, "events", 0) == 4
        with pytest.raises(ValueError, match="requires a reason"):
            ledger.record_rejection(token, "events", 0, 4, "")
        with pytest.raises(ValueError, match="same stable copy identity"):
            ledger.record_delivery(token, "events", 0, 5, ["copy-5"])
            ledger.record_already_handled(token, "events", 0, 5, "copy-5", reason="committed-copy:events:0:4:copy-5")
        with pytest.raises(InvalidExclusionError):
            ledger.record_outcome(token, "events", 0, 4, "c", "excluded")
        ledger.close()

    def test_temporary_selection_requires_sealed_ids_cutoff_and_expiry(self):
        with pytest.raises(ValueError, match="copy identities"):
            SealedSelection("rev-1", team_id=7, cutoff_us=10, expires_at=200.0)
        with pytest.raises(ValueError, match="cutoff"):
            SealedSelection("rev-1", team_id=7, copy_ids=frozenset({"c1"}), expires_at=200.0)
        with pytest.raises(ValueError, match="expiry"):
            SealedSelection("rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=10)
        for bad_expiry in (float("nan"), float("inf"), float("-inf")):
            with pytest.raises(ValueError, match="finite expiry"):
                SealedSelection("rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=10, expires_at=bad_expiry)
        with pytest.raises(TypeError):
            SealedSelection("rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=10, expires_at=200.0).matches(
                team_id=7, copy_id="c1", source_clock_us=10
            )
        with pytest.raises(ValueError, match="explicit boolean"):
            SealedSelection("rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=10, expires_at=200.0).matches(
                team_id=7, copy_id="c1", source_clock_us=10, source_clock_present=1
            )  # type: ignore[arg-type]

    def test_fresh_verified_exclusion_replaces_expired_evidence(self, tmp_path):
        clock = _Clock(100.0)
        ledger = RecoveryLedger(tmp_path / "state.db", now=clock)
        token = ledger.acquire(_scope(), "w1")
        old = SealedSelection("rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=50, expires_at=110.0)
        new = SealedSelection("rev-2", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=60, expires_at=200.0)
        ledger.record_delivery(token, "events", 0, 10, ["c1"])
        ledger.record_verified_exclusion(
            token, "events", 0, 10, "c1", old, team_id=7, source_clock_us=50, source_clock_present=True
        )
        clock.value = 111.0
        assert ledger.advance_checkpoint(token, "events", 0) == 10
        ledger.record_verified_exclusion(
            token, "events", 0, 10, "c1", new, team_id=7, source_clock_us=50, source_clock_present=True
        )
        assert ledger.advance_checkpoint(token, "events", 0) == 11
        row = ledger._conn.execute(
            "SELECT deletion_revision, expires_at FROM outcomes WHERE offset_value = 10 AND copy_id = 'c1'"
        ).fetchone()
        assert row == ("rev-2", 200.0)
        ledger.close()

    def test_expired_exclusion_is_not_non_commit_proof_for_mark_committed(self, tmp_path):
        clock = _Clock(100.0)
        ledger = RecoveryLedger(tmp_path / "state.db", now=clock)
        token = ledger.acquire(_scope(), "w1")
        selection = SealedSelection("rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=50, expires_at=110.0)
        ledger.record_delivery(token, "events", 0, 10, ["c1"])
        ledger.record_verified_exclusion(
            token, "events", 0, 10, "c1", selection, team_id=7, source_clock_us=50, source_clock_present=True
        )
        clock.value = 111.0
        with pytest.raises(OutcomeConflictError, match="verified exclusion"):
            ledger.begin_flush(
                token, [("events", 0, 10, 10)], planned_copies=[_copy("events", 0, 10, "c1")], exact=True
            )
        ledger.close()

    def test_already_handled_requires_same_committed_copy_and_survives_merge(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        token = ledger.acquire(scope, "w1")
        ledger.record_delivery(token, "events", 0, 90, ["dup-copy"])
        _mark_committed(ledger, token, "events", 0, 90, "dup-copy")
        ledger.record_delivery(token, "events", 0, 91, ["other"])
        _mark_committed(ledger, token, "events", 0, 91, "other")
        assert ledger.committed_intervals(scope, "events", 0) == [(90, 91)]
        ledger.record_sparse_range(token, "events", 0, first_offset=92, last_offset=149, source_confirmed=True)
        ledger.record_delivery(token, "events", 0, 200, ["dup-copy"])
        ledger.record_already_handled(token, "events", 0, 200, "dup-copy", reason="committed-copy:events:0:90:dup-copy")
        # The gap at 150 stops the checkpoint after pruning rows below 150.
        # Proof 90 is below the checkpoint but still referenced by the
        # retained outcome at 200, so it must survive; proof 91 is not.
        assert ledger.advance_checkpoint(token, "events", 0) == 150
        rows = ledger._conn.execute("SELECT offset_value, copy_id FROM committed_copies").fetchall()
        assert rows == [(90, "dup-copy")]
        ledger.record_sparse_range(token, "events", 0, first_offset=150, last_offset=199, source_confirmed=True)
        assert ledger.advance_checkpoint(token, "events", 0) == 201
        assert ledger._conn.execute("SELECT count(*) FROM committed_copies").fetchone()[0] == 0
        # Once the outcome is checkpointed and its proof pruned, a replay
        # cannot be verified and is refused instead of being credited.
        ledger.record_delivery(token, "events", 0, 201, ["other-copy"])
        with pytest.raises(ValueError, match="same stable copy identity"):
            ledger.record_already_handled(
                token, "events", 0, 201, "other-copy", reason="committed-copy:events:0:90:dup-copy"
            )
        ledger.record_delivery(token, "events", 0, 202, ["dup-copy"])
        with pytest.raises(ValueError, match="same stable copy identity"):
            ledger.record_already_handled(
                token, "events", 0, 202, "dup-copy", reason="committed-copy:events:0:90:dup-copy"
            )
        ledger.close()

    def test_committed_copy_reason_rejects_noncanonical_and_out_of_range_offsets(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        ledger.record_delivery(token, "events", 0, 90, ["dup-copy"])
        _mark_committed(ledger, token, "events", 0, 90, "dup-copy")
        ledger.record_sparse_range(token, "events", 0, first_offset=92, last_offset=149, source_confirmed=True)
        ledger.record_delivery(token, "events", 0, 200, ["dup-copy"])
        for bad_reason in (
            "committed-copy:events:0:090:dup-copy",
            "committed-copy:events:0:+90:dup-copy",
            "committed-copy:events:0:-90:dup-copy",
            "committed-copy:events:0:9223372036854775808:dup-copy",
            f"committed-copy:events:0:{'9' * 5000}:dup-copy",
        ):
            with pytest.raises(ValueError, match="same stable copy identity"):
                ledger.record_already_handled(token, "events", 0, 200, "dup-copy", reason=bad_reason)
        assert (
            ledger._conn.execute("SELECT count(*) FROM outcomes WHERE outcome = 'already_handled'").fetchone()[0] == 0
        )
        with pytest.raises(ValueError, match="SQLite int64"):
            ledger.record_delivery(token, "events", 0, 2**63)
        ledger.close()

    def test_deterministic_copy_proofs_use_compact_ranges(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        token = ledger.acquire(scope, "w1")
        for offset in range(5):
            ledger.record_delivery(token, "events", 0, offset)
            _mark_committed(ledger, token, "events", 0, offset)
        assert ledger._conn.execute("SELECT count(*) FROM committed_copies").fetchone()[0] == 0
        ranges = ledger._conn.execute("SELECT first_offset, last_offset FROM deterministic_committed_ranges").fetchall()
        assert ranges == [(0, 4)]
        ledger.record_delivery(token, "events", 0, 10, [deterministic_copy_id("events", 0, 2)])
        ledger.record_already_handled(
            token,
            "events",
            0,
            10,
            deterministic_copy_id("events", 0, 2),
            reason="committed-copy:events:0:2:events:0:2",
        )
        # The gap at 5 stops the checkpoint before the outcome at 10, so
        # the deterministic range stays while the retained outcome needs it.
        assert ledger.advance_checkpoint(token, "events", 0) == 5
        ranges = ledger._conn.execute("SELECT first_offset, last_offset FROM deterministic_committed_ranges").fetchall()
        assert ranges == [(0, 4)]
        ledger.record_sparse_range(token, "events", 0, first_offset=5, last_offset=9, source_confirmed=True)
        assert ledger.advance_checkpoint(token, "events", 0) == 11
        assert ledger._conn.execute("SELECT count(*) FROM deterministic_committed_ranges").fetchone()[0] == 0
        # A deterministic identity for an offset that was committed with a
        # different copy identity is not credited by the compact range.
        ledger.record_delivery(token, "events", 0, 11, ["uuid-5"])
        _mark_committed(ledger, token, "events", 0, 11, "uuid-5")
        ledger.record_delivery(token, "events", 0, 12, [deterministic_copy_id("events", 0, 11)])
        with pytest.raises(ValueError, match="same stable copy identity"):
            ledger.record_already_handled(
                token,
                "events",
                0,
                12,
                deterministic_copy_id("events", 0, 11),
                reason="committed-copy:events:0:11:events:0:11",
            )
        assert ledger.advance_checkpoint(token, "events", 0) == 12
        assert ledger._conn.execute("SELECT count(*) FROM committed_copies").fetchone()[0] == 0
        ledger.record_delivery(token, "events", 0, 13, [deterministic_copy_id("events", 0, 2)])
        with pytest.raises(ValueError, match="same stable copy identity"):
            ledger.record_already_handled(
                token,
                "events",
                0,
                13,
                deterministic_copy_id("events", 0, 2),
                reason="committed-copy:events:0:2:events:0:2",
            )
        ledger.close()

    def test_sparse_range_persists_one_span_and_advances_without_expansion(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        ledger.record_sparse_range(token, "events", 0, first_offset=10, last_offset=1_000_000, source_confirmed=True)
        rows = ledger._conn.execute("SELECT first_offset, last_offset FROM sparse_ranges").fetchall()
        assert rows == [(10, 1_000_000)]
        assert ledger._conn.execute("SELECT count(*) FROM deliveries").fetchone()[0] == 0
        assert ledger.advance_checkpoint(token, "events", 0) == 1_000_001
        with pytest.raises(ValueError, match="source confirmation"):
            ledger.record_sparse_range(token, "events", 0, first_offset=2, last_offset=3, source_confirmed=False)
        ledger.close()

    def test_sparse_ranges_coalesce_and_refuse_record_overlap(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        ledger.record_sparse_range(token, "events", 0, first_offset=10, last_offset=20, source_confirmed=True)
        ledger.record_sparse_range(token, "events", 0, first_offset=21, last_offset=30, source_confirmed=True)
        ledger.record_sparse(token, "events", 0, range(5, 10), source_confirmed=True)
        rows = ledger._conn.execute("SELECT first_offset, last_offset FROM sparse_ranges").fetchall()
        assert rows == [(5, 30)]
        with pytest.raises(OutcomeConflictError, match="already recorded as sparse"):
            ledger.record_delivery(token, "events", 0, 15, ["copy-15"])
        ledger.record_delivery(token, "events", 0, 31, ["copy-31"])
        with pytest.raises(OutcomeConflictError, match="overlaps a delivered record"):
            ledger.record_sparse_range(token, "events", 0, first_offset=31, last_offset=32, source_confirmed=True)
        ledger.close()

    def test_active_sparse_merge_reads_bounded_neighbors_at_tip(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        count = 500
        for i in range(count):
            offset = i * 2
            ledger.record_sparse_range(
                token, "events", 0, first_offset=offset, last_offset=offset, source_confirmed=True
            )
        counting = _CountingConnection(ledger._conn)
        ledger._conn = counting
        tip = (count - 1) * 2 + 1
        ledger.record_sparse_range(token, "events", 0, first_offset=tip, last_offset=tip, source_confirmed=True)
        assert counting.rows_read <= 2
        ledger._conn = counting._conn
        assert ledger._conn.execute(
            "SELECT first_offset, last_offset FROM sparse_ranges ORDER BY first_offset DESC LIMIT 1"
        ).fetchone() == (tip - 1, tip)
        ledger.close()

    def test_delivery_sparse_conflict_lookup_is_bounded_at_tip(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        count = 500
        for i in range(count):
            offset = i * 2
            ledger.record_sparse_range(
                token, "events", 0, first_offset=offset, last_offset=offset, source_confirmed=True
            )
        counting = _CountingConnection(ledger._conn)
        ledger._conn = counting
        tip = (count - 1) * 2 + 1
        ledger.record_delivery(token, "events", 0, tip, ["copy-tip"])
        assert counting.rows_read <= 2
        ledger._conn = counting._conn
        with pytest.raises(OutcomeConflictError, match="already recorded as sparse"):
            ledger.record_delivery(token, "events", 0, 0, ["copy-zero"])
        ledger.close()

    def test_deterministic_proof_merge_reads_bounded_neighbors_at_tip(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        ledger.acquire(scope, "w1")
        count = 500
        with ledger._tx() as conn:
            for i in range(count):
                offset = i * 2
                ledger._merge_deterministic_range(conn, scope.key, "events", 0, offset, offset)
        counting = _CountingConnection(ledger._conn)
        ledger._conn = counting
        tip = (count - 1) * 2 + 1
        with ledger._tx() as conn:
            ledger._merge_deterministic_range(conn, scope.key, "events", 0, tip, tip)
        assert counting.rows_read <= 2
        ledger._conn = counting._conn
        assert ledger._committed_copy_exists(
            ledger._conn,
            scope.key,
            "events",
            f"committed-copy:events:0:{tip}:{deterministic_copy_id('events', 0, tip)}",
            deterministic_copy_id("events", 0, tip),
        )
        ledger.close()

    def test_committed_intervals_cover_only_proven_offsets(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        token = ledger.acquire(scope, "w1")
        for offset in (10, 12):
            ledger.record_delivery(token, "events", 0, offset)
        planned = [_copy("events", 0, 10), _copy("events", 0, 12)]
        attempt = ledger.begin_flush(token, [("events", 0, 10, 12)], planned_copies=planned, exact=True)
        ledger.mark_submitted(token, attempt)
        ledger.mark_committed(token, attempt, published_copies=planned)
        assert ledger.committed_intervals(scope, "events", 0) == [(10, 10), (12, 12)]
        assert ledger.is_committed(scope, "events", 0, 10)
        assert not ledger.is_committed(scope, "events", 0, 11)
        assert ledger.uncommitted_ranges(scope, "events", 0, 10, 12) == [(11, 11)]
        ledger.close()

    def test_mark_committed_records_identical_duplicate_as_already_handled(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        token = ledger.acquire(scope, "w1")
        ledger.initialize_checkpoint(token, "events", 0, start_offset=10)
        ledger.record_deliveries(token, [("events", 0, 10, ("c1",)), ("events", 0, 11, ("c1",))])
        kept = _copy("events", 0, 10, "c1")
        duplicate = _copy("events", 0, 11, "c1")
        planned = [kept, duplicate]
        attempt = ledger.begin_flush(
            token,
            [("events", 0, 10, 11)],
            planned_copies=planned,
            already_handled_copies=[(duplicate, kept)],
            exact=True,
        )
        assert attempt.already_handled_copies == ((duplicate, kept),)
        assert attempt.published_plan_copies == (kept,)
        ledger.mark_submitted(token, attempt)
        ledger.mark_committed(token, attempt, published_copies=[kept])
        assert ledger.committed_intervals(scope, "events", 0) == [(10, 10)]
        assert ledger.is_committed(scope, "events", 0, 10)
        assert not ledger.is_committed(scope, "events", 0, 11)
        outcome = ledger._conn.execute("SELECT outcome, reason FROM outcomes WHERE offset_value = 11").fetchone()
        assert outcome == ("already_handled", "committed-copy:events:0:10:c1")
        assert ledger.advance_checkpoint(token, "events", 0) == 12
        ledger.close()

    def test_staged_plan_copy_persists_full_identity_and_rejects_cross_identity_duplicate(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        token = ledger.acquire(scope, "w1")
        ledger.initialize_checkpoint(token, "events", 0, start_offset=10)
        ledger.record_deliveries(token, [("events", 0, 10, ("c1",)), ("events", 0, 11, ("c1",))])
        first = StagedPlanCopy("events", 0, 10, 7, "s1", "c1")
        other_identity = StagedPlanCopy("events", 0, 11, 8, "s2", "c1")
        assert first.to_wire() == ["events", 0, 10, "7", "s1", "c1"]
        assert StagedPlanCopy.from_wire(first.to_wire()) == first
        assert PublishedCopy("events", 0, 10, "c1").to_wire() == ["events", 0, 10, "c1"]
        with pytest.raises(ValueError, match="6 fields"):
            StagedPlanCopy.from_wire(["events", 0, 10, "c1"])

        with pytest.raises(ValueError, match="same staged identity"):
            ledger.begin_flush(
                token,
                [("events", 0, 10, 11)],
                planned_copies=[first.projection, other_identity.projection],
                staged_plan=[first, other_identity],
                already_handled_copies=[(other_identity.projection, first.projection)],
                exact=True,
            )

        duplicate = StagedPlanCopy("events", 0, 11, 7, "s1", "c1")
        attempt = ledger.begin_flush(
            token,
            [("events", 0, 10, 11)],
            commit_key="staged-plan-key",
            planned_copies=[first.projection, duplicate.projection],
            staged_plan=[first, duplicate],
            already_handled_copies=[(duplicate.projection, first.projection)],
            exact=True,
        )
        assert attempt.staged_plan == (first, duplicate)
        stored = ledger._conn.execute(
            "SELECT planned_copies_json, staged_plan_json FROM flushes WHERE flush_id = ?",
            (attempt.flush_id,),
        ).fetchone()
        assert json.loads(stored[0]) == [first.projection.to_wire(), duplicate.projection.to_wire()]
        assert json.loads(stored[1]) == [first.to_wire(), duplicate.to_wire()]
        ledger.mark_submitted(token, attempt)
        ledger.mark_committed(token, attempt, published_copies=[first])
        assert ledger.advance_checkpoint(token, "events", 0) == 12
        ledger.close()

    def test_cross_partition_staged_duplicate_credits_both_checkpoints(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        token = ledger.acquire(scope, "w1")
        ledger.initialize_checkpoint(token, "events", 0, start_offset=0)
        ledger.initialize_checkpoint(token, "events", 1, start_offset=0)
        ledger.record_deliveries(token, [("events", 0, 0, ("c1",)), ("events", 1, 0, ("c1",))])
        kept = StagedPlanCopy("events", 0, 0, 7, "s1", "c1")
        duplicate = StagedPlanCopy("events", 1, 0, 7, "s1", "c1")
        attempt = ledger.begin_flush(
            token,
            [("events", 0, 0, 0), ("events", 1, 0, 0)],
            commit_key="staged-plan-key",
            planned_copies=[kept.projection, duplicate.projection],
            staged_plan=[kept, duplicate],
            already_handled_copies=[(duplicate.projection, kept.projection)],
            exact=True,
        )
        ledger.mark_submitted(token, attempt)
        ledger.mark_committed(token, attempt, published_copies=[kept])
        assert ledger.advance_checkpoint(token, "events", 0) == 1
        assert ledger.advance_checkpoint(token, "events", 1) == 1
        assert ledger.checkpoint(scope, "events", 0).committed_offset == 1
        assert ledger.checkpoint(scope, "events", 1).committed_offset == 1
        assert ledger._conn.execute("SELECT count(*) FROM committed_copies").fetchone()[0] == 0
        ledger.close()

    def test_ordinary_recovery_attempt_persists_no_staged_plan(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        token = ledger.acquire(scope, "w1")
        ledger.record_delivery(token, "events", 0, 10)
        copy = _copy("events", 0, 10)
        attempt = ledger.begin_flush(
            token,
            [("events", 0, 10, 10)],
            planned_copies=[copy],
            exact=True,
        )
        assert attempt.staged_plan == ()
        stored = ledger._conn.execute(
            "SELECT planned_copies_json, staged_plan_json FROM flushes WHERE flush_id = ?",
            (attempt.flush_id,),
        ).fetchone()
        assert json.loads(stored[0]) == [["events", 0, 10, "events:0:10"]]
        assert json.loads(stored[1]) == []
        ledger.mark_submitted(token, attempt)
        ledger.mark_committed(token, attempt, published_copies=[copy])
        ledger.close()

    def test_committed_interval_merge_bridges_neighbors(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        ledger.acquire(scope, "w1")
        with ledger._tx() as conn:
            for start, end in ((10, 10), (12, 12), (14, 14), (20, 20)):
                ledger._merge_committed_interval(conn, scope.key, OffsetRange("events", 0, start, end), "seed")
            ledger._merge_committed_interval(conn, scope.key, OffsetRange("events", 0, 11, 13), "bridge")
        assert ledger.committed_intervals(scope, "events", 0) == [(10, 14), (20, 20)]
        with ledger._tx() as conn:
            ledger._merge_committed_interval(conn, scope.key, OffsetRange("events", 0, 21, 22), "tail")
            ledger._merge_committed_interval(conn, scope.key, OffsetRange("events", 0, 15, 19), "fill")
        assert ledger.committed_intervals(scope, "events", 0) == [(10, 22)]
        ledger.close()

    def test_committed_interval_merge_reads_bounded_neighbors(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        ledger.acquire(scope, "w1")
        count = 500
        with ledger._tx() as conn:
            for i in range(count):
                offset = i * 2
                ledger._merge_committed_interval(conn, scope.key, OffsetRange("events", 0, offset, offset), f"seed-{i}")
        assert len(ledger.committed_intervals(scope, "events", 0)) == count

        counting = _CountingConnection(ledger._conn)
        ledger._conn = counting
        tip = (count - 1) * 2 + 1
        with ledger._tx() as conn:
            ledger._merge_committed_interval(conn, scope.key, OffsetRange("events", 0, tip, tip), "tip")
        assert counting.rows_read <= 2
        ledger._conn = counting._conn
        assert ledger.committed_intervals(scope, "events", 0)[-1] == (tip - 1, tip)
        ledger.close()

    def test_committed_overlap_lookup_at_tip_is_bounded_and_partition_scoped(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        ledger.acquire(scope, "w1")
        count = 500
        with ledger._tx() as conn:
            for i in range(count):
                offset = i * 2
                ledger._merge_committed_interval(conn, scope.key, OffsetRange("events", 0, offset, offset), f"seed-{i}")
            ledger._merge_committed_interval(conn, scope.key, OffsetRange("events", 1, 10, 20), "other")
        statements = []
        ledger._conn.set_trace_callback(statements.append)
        try:
            with ledger._tx() as conn:
                assert ledger._committed_overlap(
                    conn, scope.key, (OffsetRange("events", 0, 2 * (count - 1), 2 * (count - 1)),)
                )
                assert not ledger._committed_overlap(
                    conn, scope.key, (OffsetRange("events", 0, 2 * (count - 1) + 1, 2 * (count - 1) + 2),)
                )
                assert ledger._committed_overlap(conn, scope.key, (OffsetRange("events", 1, 10, 10),))
        finally:
            ledger._conn.set_trace_callback(None)
        selects = [s for s in statements if "committed_intervals" in s and "SELECT" in s.upper()]
        assert len(selects) == 3
        for stmt in selects:
            assert "ORDER BY first_offset DESC" in stmt
            assert "LIMIT 1" in stmt
            assert "last_offset >=" not in stmt
        assert ledger.is_committed(scope, "events", 0, 0)
        assert not ledger.is_committed(scope, "events", 0, 2 * (count - 1) + 1)
        assert ledger.is_committed(scope, "events", 1, 10)
        ledger.close()

    def test_unproven_attempt_blocks_checkpoint_after_verified_exclusion(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        token = ledger.acquire(scope, "w1")
        ledger.record_delivery(token, "events", 0, 10, ["c1"])
        ledger.initialize_checkpoint(token, "events", 0, start_offset=10)
        attempt = ledger.begin_flush(
            token,
            [("events", 0, 10, 10)],
            planned_copies=[_copy("events", 0, 10, "c1")],
            exact=True,
        )
        ledger.mark_unproven(token, attempt)
        selection = SealedSelection("purge-1", team_id=7, permanent=True)
        ledger.record_verified_exclusion(
            token,
            "events",
            0,
            10,
            "c1",
            selection,
            team_id=7,
            source_clock_us=None,
            source_clock_present=False,
        )
        assert ledger.advance_checkpoint(token, "events", 0) == 10
        assert ledger._conn.execute("SELECT state FROM flushes WHERE flush_id = ?", (attempt.flush_id,)).fetchone() == (
            "unproven",
        )
        ledger.close()

    def test_begin_flush_rejects_planned_copy_with_verified_exclusion(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        ledger.record_delivery(token, "events", 0, 10, ["c1"])
        selection = SealedSelection("purge-1", team_id=7, permanent=True)
        ledger.record_verified_exclusion(
            token,
            "events",
            0,
            10,
            "c1",
            selection,
            team_id=7,
            source_clock_us=None,
            source_clock_present=False,
        )
        with pytest.raises(OutcomeConflictError, match="verified exclusion"):
            ledger.begin_flush(
                token,
                [("events", 0, 10, 10)],
                planned_copies=[_copy("events", 0, 10, "c1")],
                exact=True,
            )
        ledger.close()

    def test_begin_flush_rejects_planned_copy_with_already_handled_outcome(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        token = ledger.acquire(scope, "w1")
        first = _copy("events", 0, 10, "c1")
        ledger.record_delivery(token, "events", 0, 10, ["c1"])
        attempt = ledger.begin_flush(
            token,
            [("events", 0, 10, 10)],
            planned_copies=[first],
            exact=True,
        )
        ledger.mark_submitted(token, attempt)
        ledger.mark_committed(token, attempt, published_copies=[first])
        ledger.record_delivery(token, "events", 0, 11, ["c1"])
        ledger.record_already_handled(
            token,
            "events",
            0,
            11,
            "c1",
            reason="committed-copy:events:0:10:c1",
        )
        with pytest.raises(OutcomeConflictError, match="already_handled"):
            ledger.begin_flush(
                token,
                [("events", 0, 11, 11)],
                planned_copies=[_copy("events", 0, 11, "c1")],
                exact=True,
            )
        ledger.close()

    def test_begin_flush_rejects_planned_copy_with_expired_exclusion(self, tmp_path):
        clock = _Clock(100.0)
        ledger = RecoveryLedger(tmp_path / "state.db", now=clock)
        token = ledger.acquire(_scope(), "w1")
        selection = SealedSelection("rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=50, expires_at=110.0)
        ledger.record_delivery(token, "events", 0, 10, ["c1"])
        ledger.record_verified_exclusion(
            token, "events", 0, 10, "c1", selection, team_id=7, source_clock_us=50, source_clock_present=True
        )
        clock.value = 111.0
        with pytest.raises(OutcomeConflictError, match="verified exclusion"):
            ledger.begin_flush(
                token,
                [("events", 0, 10, 10)],
                planned_copies=[_copy("events", 0, 10, "c1")],
                exact=True,
            )
        ledger.close()

    def test_begin_flush_rejects_changed_boundary_overlapping_uncertain_attempt(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        planned = [_copy("events", 0, offset) for offset in (10, 11, 12)]
        for copy in planned:
            ledger.record_delivery(token, copy.topic, copy.partition, copy.offset, [copy.copy_id])
        ranges = [("events", 0, 10, 12)]
        key = derive_commit_key(_scope(), ranges, planned_copies=planned)
        attempt = ledger.begin_flush(
            token,
            ranges,
            commit_key=key,
            planned_copies=planned,
            exact=True,
        )
        ledger.mark_submitted(token, attempt)
        with pytest.raises(UnsupportedRecoveryTransformError, match="uncertain range"):
            ledger.begin_flush(
                token,
                [("events", 0, 10, 13)],
                commit_key="key-2",
                planned_copies=[*planned, _copy("events", 0, 13)],
                exact=True,
            )
        retry = ledger.begin_flush(
            token,
            ranges,
            commit_key=key,
            planned_copies=planned,
            exact=True,
        )
        assert retry.flush_id == attempt.flush_id
        assert retry.state == "uncertain"
        ledger.close()

    def test_checkpoint_pruning_bounds_closed_committed_intervals(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        token = ledger.acquire(scope, "w1")
        for offset in range(11):
            if offset % 2 == 0:
                copy = _copy("events", 0, offset)
                ledger.record_delivery(token, "events", 0, offset, [copy.copy_id])
                attempt = ledger.begin_flush(
                    token,
                    [("events", 0, offset, offset)],
                    planned_copies=[copy],
                    exact=True,
                )
                ledger.mark_submitted(token, attempt)
                ledger.mark_committed(token, attempt, published_copies=[copy])
            else:
                ledger.record_sparse_range(
                    token,
                    "events",
                    0,
                    first_offset=offset,
                    last_offset=offset,
                    source_confirmed=True,
                )
            assert ledger.advance_checkpoint(token, "events", 0) == offset + 1
        assert ledger.committed_intervals(scope, "events", 0) == [(10, 10)]
        assert not ledger.is_committed(scope, "events", 0, 0)
        assert ledger.is_committed(scope, "events", 0, 10)
        assert ledger.uncommitted_ranges(scope, "events", 0, 0, 10) == []
        assert ledger.uncommitted_ranges(scope, "events", 0, 0, 11) == [(11, 11)]
        with ledger._tx() as conn:
            assert ledger._committed_overlap(conn, scope.key, (OffsetRange("events", 0, 0, 0),))
        ledger.close()

    def test_generic_outcome_requires_plan_and_interval_evidence(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        ledger.record_delivery(token, "events", 0, 10, ["c1"])
        with pytest.raises(ValueError, match="mark_committed"):
            ledger.record_outcome(token, "events", 0, 10, "c1", "committed")
        with pytest.raises(ValueError, match="same stable copy identity"):
            ledger.record_already_handled(token, "events", 0, 10, "c1", reason="arbitrary")
        attempt = ledger.begin_flush(
            token,
            [("events", 0, 10, 10)],
            planned_copies=[_copy("events", 0, 10, "c1")],
            exact=True,
        )
        ledger.mark_submitted(token, attempt)
        with pytest.raises(UnsupportedRecoveryTransformError, match="not in the durable publication plan"):
            ledger.mark_committed(token, attempt, published_copies=[PublishedCopy("events", 0, 10, "outside-plan")])
        ledger.close()

    def test_exclusion_expiry_blocks_advancement(self, tmp_path):
        clock = _Clock(100.0)
        ledger = RecoveryLedger(tmp_path / "state.db", now=clock)
        token = ledger.acquire(_scope(), "w1")
        selection = SealedSelection("rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=50, expires_at=110.0)
        ledger.record_delivery(token, "events", 0, 10, ["c1"])
        ledger.record_verified_exclusion(
            token, "events", 0, 10, "c1", selection, team_id=7, source_clock_us=50, source_clock_present=True
        )
        clock.value = 109.0
        assert ledger.advance_checkpoint(token, "events", 0) == 11

        clock2 = _Clock(111.0)
        ledger2 = RecoveryLedger(tmp_path / "state2.db", now=clock2)
        token2 = ledger2.acquire(_scope(), "w2")
        ledger2.record_delivery(token2, "events", 0, 10, ["c1"])
        with pytest.raises(InvalidExclusionError, match="expired"):
            ledger2.record_verified_exclusion(
                token2, "events", 0, 10, "c1", selection, team_id=7, source_clock_us=50, source_clock_present=True
            )
        ledger.close()
        ledger2.close()

    def test_expired_exclusion_already_stored_does_not_satisfy_checkpoint(self, tmp_path):
        clock = _Clock(100.0)
        ledger = RecoveryLedger(tmp_path / "state.db", now=clock)
        token = ledger.acquire(_scope(), "w1")
        selection = SealedSelection("rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=50, expires_at=110.0)
        ledger.record_delivery(token, "events", 0, 10, ["c1"])
        ledger.record_verified_exclusion(
            token, "events", 0, 10, "c1", selection, team_id=7, source_clock_us=50, source_clock_present=True
        )
        clock.value = 111.0
        assert ledger.advance_checkpoint(token, "events", 0) == 10
        ledger.close()

    def test_exclusion_expiry_during_checkpoint_lock_blocks_advancement(self, tmp_path):
        clock = _Clock(100.0)
        ledger = RecoveryLedger(tmp_path / "state.db", now=clock)
        token = ledger.acquire(_scope(), "w1")
        selection = SealedSelection("rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=50, expires_at=110.0)
        ledger.record_delivery(token, "events", 0, 10, ["c1"])
        ledger.record_verified_exclusion(
            token, "events", 0, 10, "c1", selection, team_id=7, source_clock_us=50, source_clock_present=True
        )
        original_tx = ledger._tx

        @contextmanager
        def advancing_tx():
            with original_tx() as conn:
                clock.value = 111.0
                yield conn

        ledger._tx = advancing_tx
        assert ledger.advance_checkpoint(token, "events", 0) == 10
        ledger.close()

    def test_checkpoint_batches_coverage_reads_and_stops_at_first_unproven(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        ledger.record_deliveries(token, [("events", 0, offset) for offset in range(600)])
        planned = [_copy("events", 0, offset) for offset in range(550)]
        ranges = [("events", 0, 0, 549)]
        key = derive_commit_key(token.scope, ranges, planned_copies=planned)
        attempt = ledger.begin_flush(token, ranges, commit_key=key, planned_copies=planned, exact=True)
        ledger.mark_submitted(token, attempt)
        ledger.mark_committed(token, attempt, published_copies=planned)

        statements: list[str] = []
        ledger._conn.set_trace_callback(statements.append)
        try:
            assert ledger.advance_checkpoint(token, "events", 0) == 550
        finally:
            ledger._conn.set_trace_callback(None)
        normalized = [" ".join(statement.split()) for statement in statements]
        coverage_reads = [
            statement
            for statement in normalized
            if "SELECT offset_value, kind, copies_json FROM deliveries" in statement
            or "SELECT offset_value, copy_id, outcome" in statement
        ]
        assert len(coverage_reads) <= 6
        ledger.close()

    def test_checkpoint_validates_multi_copy_offset_with_batched_outcomes(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        copies = [f"c{i}" for i in range(50)]
        ledger.record_delivery(token, "events", 0, 10, copies)
        planned = [_copy("events", 0, 10, copy_id) for copy_id in copies]
        ranges = [("events", 0, 10, 10)]
        key = derive_commit_key(token.scope, ranges, planned_copies=planned)
        attempt = ledger.begin_flush(token, ranges, commit_key=key, planned_copies=planned, exact=True)
        ledger.mark_submitted(token, attempt)
        ledger.mark_committed(token, attempt, published_copies=planned)
        assert ledger.advance_checkpoint(token, "events", 0) == 11
        ledger.close()

    def test_record_deliveries_upserts_checkpoint_once_per_partition(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        statements: list[str] = []
        ledger._conn.set_trace_callback(statements.append)
        try:
            ledger.record_deliveries(token, [("events", 0, offset) for offset in range(1000)])
            ledger.record_deliveries(token, [("events", 0, 1000), ("events", 1, 5)])
        finally:
            ledger._conn.set_trace_callback(None)
        upserts = [" ".join(statement.split()) for statement in statements]
        assert sum("INSERT INTO checkpoints" in statement for statement in upserts) == 3
        checkpoint0 = ledger.checkpoint(_scope(), "events", 0)
        checkpoint1 = ledger.checkpoint(_scope(), "events", 1)
        assert checkpoint0 is not None
        assert (checkpoint0.start_offset, checkpoint0.next_position, checkpoint0.committed_offset) == (0, 1001, 0)
        assert checkpoint1 is not None
        assert (checkpoint1.start_offset, checkpoint1.next_position, checkpoint1.committed_offset) == (5, 6, 5)
        ledger.close()

    def test_batched_deliveries_and_bounded_prune(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        ledger.record_deliveries(token, [("events", 0, offset) for offset in range(50)])
        for offset in range(50):
            copy = _copy("events", 0, offset)
            attempt = ledger.begin_flush(token, [("events", 0, offset, offset)], planned_copies=[copy], exact=True)
            ledger.mark_submitted(token, attempt)
            ledger.mark_committed(token, attempt, published_copies=[copy])
            assert ledger.advance_checkpoint(token, "events", 0) == offset + 1
        scope = _scope()
        assert ledger.committed_intervals(scope, "events", 0) == [(0, 49)]
        counts = {
            table: ledger._conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            for table in ("deliveries", "outcomes", "flushes")
        }
        assert counts == {"deliveries": 0, "outcomes": 0, "flushes": 0}
        ledger.close()

    def test_checkpoint_batch_prunes_resolved_flush_once(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        token = ledger.acquire(scope, "w1")
        partition_count = 200
        ranges = [("events", partition, 10, 10) for partition in range(partition_count)]
        planned = [_copy("events", partition, 10) for partition in range(partition_count)]
        for copy in planned:
            ledger.record_delivery(token, copy.topic, copy.partition, copy.offset, [copy.copy_id])
        attempt = ledger.begin_flush(token, ranges, planned_copies=planned, exact=True)
        ledger.mark_submitted(token, attempt)
        ledger.mark_committed(token, attempt, published_copies=planned)

        statements = []
        ledger._conn.set_trace_callback(statements.append)
        try:
            first = ledger.advance_checkpoints(token, [(r[0], r[1]) for r in ranges[:-1]])
            assert ledger._conn.execute("SELECT count(*) FROM flushes").fetchone()[0] == 1
            second = ledger.advance_checkpoints(token, [(r[0], r[1]) for r in ranges[-1:]])
        finally:
            ledger._conn.set_trace_callback(None)
        assert set(first.values()) == {11}
        assert second == {("events", partition_count - 1): 11}
        assert ledger._conn.execute("SELECT count(*) FROM flushes").fetchone()[0] == 0
        checkpoint_selects = [
            statement
            for statement in statements
            if "FROM checkpoints" in statement and statement.lstrip().upper().startswith("SELECT")
        ]
        assert len(checkpoint_selects) <= partition_count + 4
        topic_proof_cleanups = [statement for statement in statements if "DELETE FROM committed_copies" in statement]
        assert len(topic_proof_cleanups) <= 2
        ledger.close()

    def test_sparse_only_checkpoint_batch_skips_checkpoint_snapshot_without_resolved_flushes(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        ledger.initialize_checkpoint(token, "events", 0, start_offset=10)
        ledger.record_sparse_range(token, "events", 0, first_offset=10, last_offset=10, source_confirmed=True)
        statements = []
        ledger._conn.set_trace_callback(statements.append)
        try:
            assert ledger.advance_checkpoints(token, [("events", 0)]) == {("events", 0): 11}
        finally:
            ledger._conn.set_trace_callback(None)
        checkpoint_selects = [
            statement
            for statement in statements
            if "FROM checkpoints" in statement and statement.lstrip().upper().startswith("SELECT")
        ]
        assert len(checkpoint_selects) == 1
        ledger.close()

    def test_non_expired_exclusion_survives_prune_until_expiry(self, tmp_path):
        clock = _Clock(100.0)
        ledger = RecoveryLedger(tmp_path / "state.db", now=clock)
        token = ledger.acquire(_scope(), "w1")
        selection = SealedSelection("rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=50, expires_at=200.0)
        ledger.record_delivery(token, "events", 0, 0, ["c1"])
        ledger.record_verified_exclusion(
            token, "events", 0, 0, "c1", selection, team_id=7, source_clock_us=50, source_clock_present=True
        )
        ledger.record_delivery(token, "events", 0, 1, ["c2"])
        _mark_committed(ledger, token, "events", 0, 1, "c2")
        assert ledger.advance_checkpoint(token, "events", 0) == 2
        kept = ledger._conn.execute("SELECT offset_value, outcome FROM outcomes WHERE offset_value = 0").fetchall()
        assert kept == [(0, "excluded")]
        clock.value = 201.0
        ledger.record_delivery(token, "events", 0, 2, ["c3"])
        _mark_committed(ledger, token, "events", 0, 2, "c3")
        assert ledger.advance_checkpoint(token, "events", 0) == 3
        assert ledger._conn.execute("SELECT count(*) FROM deliveries").fetchone()[0] == 0
        ledger.close()

    def test_expired_exclusion_prunes_sibling_outcomes_and_referenced_proof(self, tmp_path):
        clock = _Clock(100.0)
        ledger = RecoveryLedger(tmp_path / "state.db", now=clock)
        token = ledger.acquire(_scope(), "w1")
        ledger.record_delivery(token, "events", 0, 1, ["dup"])
        _mark_committed(ledger, token, "events", 0, 1, "dup")
        ledger.record_delivery(token, "events", 0, 0, ["c1", "c2", "dup"])
        selection = SealedSelection("rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=50, expires_at=200.0)
        ledger.record_verified_exclusion(
            token, "events", 0, 0, "c1", selection, team_id=7, source_clock_us=50, source_clock_present=True
        )
        ledger.record_already_handled(token, "events", 0, 0, "dup", reason="committed-copy:events:0:1:dup")
        c2 = _copy("events", 0, 0, "c2")
        ranges = [("events", 0, 0, 0)]
        key = derive_commit_key(token.scope, ranges, planned_copies=[c2])
        attempt = ledger.begin_flush(token, ranges, commit_key=key, planned_copies=[c2], exact=True)
        ledger.mark_submitted(token, attempt)
        ledger.mark_committed(token, attempt, published_copies=[c2])
        assert ledger.advance_checkpoint(token, "events", 0) == 2
        assert ledger._conn.execute("SELECT count(*) FROM outcomes WHERE offset_value = 0").fetchone()[0] == 3
        assert ledger._conn.execute("SELECT offset_value, copy_id FROM committed_copies").fetchall() == [(1, "dup")]
        clock.value = 201.0
        ledger.record_delivery(token, "events", 0, 2, ["c3"])
        _mark_committed(ledger, token, "events", 0, 2, "c3")
        assert ledger.advance_checkpoint(token, "events", 0) == 3
        assert ledger._conn.execute("SELECT count(*) FROM deliveries WHERE offset_value = 0").fetchone()[0] == 0
        assert ledger._conn.execute("SELECT count(*) FROM outcomes WHERE offset_value = 0").fetchone()[0] == 0
        assert ledger._conn.execute("SELECT count(*) FROM committed_copies").fetchone()[0] == 0
        ledger.close()

    def test_expired_exclusion_with_live_sibling_is_pruned(self, tmp_path):
        clock = _Clock(100.0)
        ledger = RecoveryLedger(tmp_path / "state.db", now=clock)
        token = ledger.acquire(_scope(), "w1")
        ledger.record_delivery(token, "events", 0, 0, ["c1", "c2"])
        temporary = SealedSelection("rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=50, expires_at=200.0)
        ledger.record_verified_exclusion(
            token, "events", 0, 0, "c1", temporary, team_id=7, source_clock_us=50, source_clock_present=True
        )
        permanent = SealedSelection("purge-1", team_id=7, permanent=True)
        ledger.record_verified_exclusion(
            token,
            "events",
            0,
            0,
            "c2",
            permanent,
            team_id=7,
            source_clock_us=None,
            source_clock_present=False,
        )
        assert ledger.advance_checkpoint(token, "events", 0) == 1
        clock.value = 201.0
        ledger.record_delivery(token, "events", 0, 1, ["c3"])
        _mark_committed(ledger, token, "events", 0, 1, "c3")
        assert ledger.advance_checkpoint(token, "events", 0) == 2
        rows = ledger._conn.execute(
            "SELECT copy_id, outcome FROM outcomes WHERE offset_value = 0 ORDER BY copy_id"
        ).fetchall()
        assert rows == [("c2", "excluded")]
        assert ledger._conn.execute("SELECT count(*) FROM deliveries WHERE offset_value = 0").fetchone()[0] == 1
        ledger.close()


class TestVerifiedExclusions:
    def test_sealed_selection_matches_team_copy_and_cutoff(self):
        selection = SealedSelection("rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=100, expires_at=200.0)
        assert selection.matches(team_id=7, copy_id="c1", source_clock_us=100, source_clock_present=True)
        assert selection.matches(team_id=7, copy_id="c1", source_clock_us=None, source_clock_present=True)
        assert not selection.matches(team_id=7, copy_id="c1", source_clock_us=None, source_clock_present=False)
        assert not selection.matches(team_id=7, copy_id="c1", source_clock_us=101, source_clock_present=True)
        assert not selection.matches(team_id=8, copy_id="c1", source_clock_us=50, source_clock_present=True)
        assert not selection.matches(team_id=7, copy_id="c2", source_clock_us=50, source_clock_present=True)
        permanent = SealedSelection("purge-1", team_id=7, permanent=True)
        assert permanent.matches(team_id=7, copy_id="anything", source_clock_us=None, source_clock_present=False)
        assert not permanent.matches(team_id=8, copy_id="anything", source_clock_us=None, source_clock_present=False)

    def test_record_verified_exclusion_rejects_unmatched_rows(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        selection = SealedSelection(
            "rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=100, expires_at=time.time() + 100
        )
        ledger.record_delivery(token, "events", 0, 10, ["c1", "c2"])
        with pytest.raises(InvalidExclusionError):
            ledger.record_verified_exclusion(
                token, "events", 0, 10, "c2", selection, team_id=7, source_clock_us=50, source_clock_present=True
            )
        with pytest.raises(InvalidExclusionError):
            ledger.record_verified_exclusion(
                token, "events", 0, 10, "c1", selection, team_id=8, source_clock_us=50, source_clock_present=True
            )
        with pytest.raises(InvalidExclusionError):
            ledger.record_verified_exclusion(
                token, "events", 0, 10, "c1", selection, team_id=7, source_clock_us=101, source_clock_present=True
            )
        ledger.close()

    def test_two_copies_one_offset_exclude_first_restart_before_second_commit(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        token = ledger.acquire(scope, "w1")
        selection = SealedSelection(
            "rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=100, expires_at=time.time() + 100
        )
        ledger.record_delivery(token, "events", 0, 50, ["c1", "c2"])
        ledger.record_verified_exclusion(
            token, "events", 0, 50, "c1", selection, team_id=7, source_clock_us=50, source_clock_present=True
        )
        assert ledger.advance_checkpoint(token, "events", 0) == 50
        ledger.close()

        ledger2 = RecoveryLedger(tmp_path / "state.db")
        token2 = ledger2.acquire(scope, "w2")
        assert ledger2.advance_checkpoint(token2, "events", 0) == 50
        copy = PublishedCopy("events", 0, 50, "c2")
        attempt = ledger2.begin_flush(token2, [("events", 0, 50, 50)], planned_copies=[copy], exact=True)
        ledger2.mark_submitted(token2, attempt)
        ledger2.mark_committed(token2, attempt, published_copies=[copy])
        assert ledger2.advance_checkpoint(token2, "events", 0) == 51
        # The excluded copy stayed excluded; only the survivor was committed.
        rows = ledger2._conn.execute(
            "SELECT copy_id, outcome FROM outcomes WHERE scope_key = ? ORDER BY copy_id",
            (scope.key,),
        ).fetchall()
        assert rows == [("c1", "excluded"), ("c2", "committed")]
        ledger2.close()

    def test_whole_batch_excluded_no_append_restart_and_post_cutoff_copy(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        token = ledger.acquire(scope, "w1")
        selection = SealedSelection(
            "del-1", team_id=1, copy_ids=frozenset({"old-copy"}), cutoff_us=100, expires_at=time.time() + 100
        )
        ledger.record_delivery(token, "events", 0, 100, ["old-copy"])
        ledger.record_verified_exclusion(
            token, "events", 0, 100, "old-copy", selection, team_id=1, source_clock_us=50, source_clock_present=True
        )
        ledger.close()

        ledger2 = RecoveryLedger(tmp_path / "state.db")
        token2 = ledger2.acquire(scope, "w2")
        ledger2.record_delivery(token2, "events", 0, 100, ["old-copy"])
        assert ledger2.advance_checkpoint(token2, "events", 0) == 101
        assert not ledger2.is_committed(scope, "events", 0, 100)

        ledger2.record_delivery(token2, "events", 0, 101, ["new-copy"])
        with pytest.raises(InvalidExclusionError):
            ledger2.record_verified_exclusion(
                token2,
                "events",
                0,
                101,
                "new-copy",
                selection,
                team_id=1,
                source_clock_us=200,
                source_clock_present=True,
            )
        assert ledger2.advance_checkpoint(token2, "events", 0) == 101
        copy = PublishedCopy("events", 0, 101, "new-copy")
        attempt = ledger2.begin_flush(token2, [("events", 0, 101, 101)], planned_copies=[copy], exact=True)
        ledger2.mark_submitted(token2, attempt)
        ledger2.mark_committed(token2, attempt, published_copies=[copy])
        assert ledger2.advance_checkpoint(token2, "events", 0) == 102
        ledger2.close()

    def test_withheld_exclusion_evidence_blocks_advancement(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        ledger.record_delivery(token, "events", 0, 100, ["old-copy"])
        assert ledger.advance_checkpoint(token, "events", 0) == 100
        ledger.close()

    def test_exclusion_reuse_is_only_for_exact_copy(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        selection = SealedSelection(
            "rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=100, expires_at=time.time() + 100
        )
        ledger.record_delivery(token, "events", 0, 10, ["c1"])
        ledger.record_verified_exclusion(
            token, "events", 0, 10, "c1", selection, team_id=7, source_clock_us=50, source_clock_present=True
        )
        with pytest.raises(OutcomeConflictError):
            ledger.record_delivery(token, "events", 0, 10, ["c1", "c2"])
        ledger.close()


class TestPublishedCopyCredit:
    def test_unaccounted_delivery_is_rejected_before_submission(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        ledger.record_delivery(token, "events", 0, 10)
        attempt = ledger.begin_flush(token, [("events", 0, 10, 10)], planned_copies=[], exact=True)
        with pytest.raises(UnsupportedRecoveryTransformError, match="omitted from the exact submitted copy set"):
            ledger.mark_submitted(token, attempt)
        assert (
            ledger._conn.execute("SELECT state FROM flushes WHERE flush_id = ?", (attempt.flush_id,)).fetchone()[0]
            == "preparing"
        )
        assert ledger.advance_checkpoint(token, "events", 0) == 10
        ledger.close()

    def test_only_published_copy_is_credited(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        token = ledger.acquire(scope, "w1")
        selection = SealedSelection(
            "rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=100, expires_at=time.time() + 100
        )
        ledger.record_delivery(token, "events", 0, 10, ["c1", "c2"])
        ledger.record_verified_exclusion(
            token, "events", 0, 10, "c1", selection, team_id=7, source_clock_us=50, source_clock_present=True
        )
        copy = PublishedCopy("events", 0, 10, "c2")
        attempt = ledger.begin_flush(token, [("events", 0, 10, 10)], planned_copies=[copy], exact=True)
        ledger.mark_submitted(token, attempt)
        ledger.mark_committed(token, attempt, published_copies=[copy])
        assert ledger.advance_checkpoint(token, "events", 0) == 11
        rows = ledger._conn.execute(
            "SELECT copy_id, outcome FROM outcomes WHERE scope_key = ? ORDER BY copy_id",
            (scope.key,),
        ).fetchall()
        assert rows == [("c1", "excluded"), ("c2", "committed")]
        ledger.close()

    def test_expired_sibling_exclusion_keeps_published_copy_proof_on_restart(self, tmp_path):
        clock = _Clock(100.0)
        scope = _scope()
        path = tmp_path / "state.db"
        ledger = RecoveryLedger(path, now=clock)
        token = ledger.acquire(scope, "w1")
        ledger.record_delivery(token, "events", 0, 10, ["c1", "c2"])
        selection = SealedSelection(
            "rev-1",
            team_id=7,
            copy_ids=frozenset({"c1"}),
            cutoff_us=50,
            expires_at=110.0,
        )
        ledger.record_verified_exclusion(
            token,
            "events",
            0,
            10,
            "c1",
            selection,
            team_id=7,
            source_clock_us=50,
            source_clock_present=True,
        )
        copy = PublishedCopy("events", 0, 10, "c2")
        key = derive_commit_key(scope, [("events", 0, 10, 10)], planned_copies=[copy])
        attempt = ledger.begin_flush(
            token,
            [("events", 0, 10, 10)],
            commit_key=key,
            planned_copies=[copy],
            exact=True,
        )
        ledger.mark_submitted(token, attempt)
        # Catalog commit happened before the local finalization; the
        # temporary exclusion expires before the restart reconciles it.
        clock.value = 111.0
        ledger.close()

        sink = _FakeSink(scope, outcomes=["committed"])
        ctrl = RecoveryController.open(path, sink, "w2", now=clock, reconcile_wait_s=0)
        assert [a.flush_id for a in sink.reconcile_calls] == [attempt.flush_id]
        assert ctrl.is_committed("events", 0, 10)
        assert ctrl.checkpoint("events", 0).committed_offset == 10
        rows = ctrl.ledger._conn.execute(
            "SELECT copy_id, outcome FROM outcomes WHERE scope_key = ? ORDER BY copy_id",
            (scope.key,),
        ).fetchall()
        assert rows == [("c1", "excluded"), ("c2", "committed")]
        fresh = SealedSelection(
            "rev-2",
            team_id=7,
            copy_ids=frozenset({"c1"}),
            cutoff_us=60,
            expires_at=200.0,
        )
        ctrl.record_verified_exclusion(
            "events",
            0,
            10,
            "c1",
            fresh,
            team_id=7,
            source_clock_us=50,
            source_clock_present=True,
        )
        assert ctrl.advance_checkpoint("events", 0) == 11
        assert ctrl.checkpoint("events", 0).committed_offset == 11
        ctrl.close()

    def test_mark_submitted_rejects_planned_copy_excluded_while_preparing(self, tmp_path):
        clock = _Clock(100.0)
        ledger = RecoveryLedger(tmp_path / "state.db", now=clock)
        token = ledger.acquire(_scope(), "w1")
        ledger.record_delivery(token, "events", 0, 10, ["c1", "c2"])
        planned = [PublishedCopy("events", 0, 10, "c1"), PublishedCopy("events", 0, 10, "c2")]
        ranges = [("events", 0, 10, 10)]
        attempt = ledger.begin_flush(
            token,
            ranges,
            commit_key=derive_commit_key(token.scope, ranges, planned_copies=planned),
            planned_copies=planned,
            exact=True,
        )
        selection = SealedSelection(
            "rev-1",
            team_id=7,
            copy_ids=frozenset({"c1"}),
            cutoff_us=50,
            expires_at=110.0,
        )
        ledger.record_verified_exclusion(
            token,
            "events",
            0,
            10,
            "c1",
            selection,
            team_id=7,
            source_clock_us=50,
            source_clock_present=True,
        )
        with pytest.raises(OutcomeConflictError, match="verified exclusion"):
            ledger.mark_submitted(token, attempt)
        assert (
            ledger._conn.execute("SELECT state FROM flushes WHERE flush_id = ?", (attempt.flush_id,)).fetchone()[0]
            == "preparing"
        )
        ledger.close()

    def test_submitted_plan_rejects_exclusion_and_controller_open_reconciles(self, tmp_path):
        clock = _Clock(100.0)
        scope = _scope()
        path = tmp_path / "state.db"
        ledger = RecoveryLedger(path, now=clock)
        token = ledger.acquire(scope, "w1")
        ledger.record_delivery(token, "events", 0, 10, ["c1", "c2"])
        planned = [PublishedCopy("events", 0, 10, "c1"), PublishedCopy("events", 0, 10, "c2")]
        key = derive_commit_key(scope, [("events", 0, 10, 10)], planned_copies=planned)
        attempt = ledger.begin_flush(
            token,
            [("events", 0, 10, 10)],
            commit_key=key,
            planned_copies=planned,
            exact=True,
        )
        ledger.mark_submitted(token, attempt)
        selection = SealedSelection(
            "rev-1",
            team_id=7,
            copy_ids=frozenset({"c1"}),
            cutoff_us=50,
            expires_at=110.0,
        )
        with pytest.raises(OutcomeConflictError, match="submitted flush plan"):
            ledger.record_verified_exclusion(
                token,
                "events",
                0,
                10,
                "c1",
                selection,
                team_id=7,
                source_clock_us=50,
                source_clock_present=True,
            )
        assert (
            ledger._conn.execute("SELECT count(*) FROM outcomes WHERE scope_key = ?", (scope.key,)).fetchone()[0] == 0
        )
        ledger.close()

        sink = _FakeSink(scope, outcomes=["committed"])
        ctrl = RecoveryController.open(path, sink, "w2", now=clock, reconcile_wait_s=0)
        assert [a.flush_id for a in sink.reconcile_calls] == [attempt.flush_id]
        assert ctrl.is_committed("events", 0, 10)
        assert ctrl.checkpoint("events", 0).committed_offset == 11
        assert ctrl.ledger.committed_intervals(scope, "events", 0) == [(10, 10)]
        ctrl.close()

    def test_controller_open_reconciles_exact_submitted_set_after_crash_without_post_submit_writes(self, tmp_path):
        clock = _Clock(100.0)
        scope = _scope()
        path = tmp_path / "state.db"
        ledger = RecoveryLedger(path, now=clock)
        token = ledger.acquire(scope, "w1")
        ledger.record_delivery(token, "events", 0, 10, ["c1"])
        ledger.record_delivery(token, "events", 0, 11, ["c2"])
        ledger.record_outside_selection(token, "events", 0, 10, reason="not selected")
        # Only c2 is in the exact payload submitted under the receipt key.
        planned = [PublishedCopy("events", 0, 11, "c2")]
        ranges = [("events", 0, 10, 11)]
        key = derive_commit_key(scope, ranges, planned_copies=planned)
        attempt = ledger.begin_flush(
            token,
            ranges,
            commit_key=key,
            planned_copies=planned,
            exact=True,
        )
        ledger.mark_submitted(token, attempt)
        # Hard crash after the catalog commit but before any post-submit
        # ledger write: reconciliation must credit only the exact submitted
        # set and must not turn the omitted delivered copy into committed.
        ledger.close()

        sink = _FakeSink(scope, outcomes=["committed"])
        ctrl = RecoveryController.open(path, sink, "w2", now=clock, reconcile_wait_s=0)
        assert [a.flush_id for a in sink.reconcile_calls] == [attempt.flush_id]
        assert ctrl.is_committed("events", 0, 11)
        assert not ctrl.is_committed("events", 0, 10)
        assert ctrl.checkpoint("events", 0).committed_offset == 12
        assert ctrl.ledger.committed_intervals(scope, "events", 0) == [(11, 11)]
        ctrl.close()

    def test_mark_committed_rejects_publication_subset_of_exact_submitted_set(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        ledger.record_delivery(token, "events", 0, 10, ["c1", "c2"])
        planned = [PublishedCopy("events", 0, 10, "c1"), PublishedCopy("events", 0, 10, "c2")]
        ranges = [("events", 0, 10, 10)]
        key = derive_commit_key(token.scope, ranges, planned_copies=planned)
        attempt = ledger.begin_flush(token, ranges, commit_key=key, planned_copies=planned, exact=True)
        ledger.mark_submitted(token, attempt)
        ledger.record_outside_selection(token, "events", 0, 10, reason="not selected")
        with pytest.raises(UnsupportedRecoveryTransformError, match="exact submitted copy set"):
            ledger.mark_committed(token, attempt, published_copies=[planned[1]])
        assert ledger._conn.execute("SELECT count(*) FROM outcomes WHERE outcome = 'committed'").fetchone()[0] == 0
        assert ledger.advance_checkpoint(token, "events", 0) == 10
        ledger.close()

    def test_mark_submitted_rejects_commit_key_not_bound_to_exact_submitted_set(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        copy = _copy("events", 0, 10)
        attempt = ledger.begin_flush(
            token,
            [("events", 0, 10, 10)],
            commit_key="unbound-key",
            planned_copies=[copy],
            exact=True,
        )
        with pytest.raises(UnsupportedRecoveryTransformError, match="commit key does not bind"):
            ledger.mark_submitted(token, attempt)
        assert (
            ledger._conn.execute("SELECT state FROM flushes WHERE flush_id = ?", (attempt.flush_id,)).fetchone()[0]
            == "preparing"
        )
        ledger.close()

    def test_mark_submitted_rejects_extra_planned_copy_outside_deliveries(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        delivered = _copy("events", 0, 10, "c1")
        extra = _copy("events", 0, 11, "extra")
        ledger.record_delivery(token, "events", 0, 10, ["c1"])
        ranges = [("events", 0, 10, 11)]
        planned = [delivered, extra]
        key = derive_commit_key(token.scope, ranges, planned_copies=planned)
        attempt = ledger.begin_flush(token, ranges, commit_key=key, planned_copies=planned, exact=True)
        with pytest.raises(UnsupportedRecoveryTransformError, match="not an expected delivered copy"):
            ledger.mark_submitted(token, attempt)
        assert (
            ledger._conn.execute("SELECT state FROM flushes WHERE flush_id = ?", (attempt.flush_id,)).fetchone()[0]
            == "preparing"
        )
        ledger.close()

    def test_mark_submitted_rejects_stale_callback_after_aborted_replan(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(scope, "w1")
        c1 = _copy("events", 0, 10, "c1")
        c2 = _copy("events", 0, 10, "c2")
        ledger.record_delivery(token, "events", 0, 10, ["c1", "c2"])
        ranges = [("events", 0, 10, 10)]
        old_key = derive_commit_key(scope, ranges, planned_copies=[c1])
        old = ledger.begin_flush(token, ranges, commit_key=old_key, planned_copies=[c1], exact=True)
        ledger.mark_aborted(token, old)
        selection = SealedSelection(
            "rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=100, expires_at=time.time() + 100
        )
        ledger.record_verified_exclusion(
            token,
            "events",
            0,
            10,
            "c1",
            selection,
            team_id=7,
            source_clock_us=50,
            source_clock_present=True,
        )
        new_key = derive_commit_key(scope, ranges, planned_copies=[c2])
        new = ledger.begin_flush(token, ranges, commit_key=new_key, planned_copies=[c2], exact=True)
        assert new.flush_id != old.flush_id
        with pytest.raises(ValueError, match="unknown flush attempt"):
            ledger.mark_submitted(token, old)
        assert (
            ledger._conn.execute("SELECT count(*) FROM flushes WHERE flush_id = ?", (old.flush_id,)).fetchone()[0] == 0
        )
        state, key = ledger._conn.execute(
            "SELECT state, commit_key FROM flushes WHERE flush_id = ?", (new.flush_id,)
        ).fetchone()
        assert (state, key) == ("preparing", new_key)
        ledger.mark_submitted(token, new)
        with pytest.raises(ValueError, match="unknown flush attempt"):
            ledger.mark_submitted(token, old)
        with pytest.raises(ValueError, match="unknown flush attempt"):
            ledger.mark_aborted(token, old, verified_not_committed=True)
        with pytest.raises(ValueError, match="unknown flush attempt"):
            ledger.mark_unproven(token, old)
        state, key = ledger._conn.execute(
            "SELECT state, commit_key FROM flushes WHERE flush_id = ?", (new.flush_id,)
        ).fetchone()
        assert (state, key) == ("uncertain", new_key)
        ledger.close()

    def test_stale_abort_callback_cannot_abort_identical_retry(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(scope, "w1")
        copy = _copy("events", 0, 10, "c1")
        ledger.record_delivery(token, "events", 0, 10, ["c1"])
        ranges = [("events", 0, 10, 10)]
        key = derive_commit_key(scope, ranges, planned_copies=[copy])
        old = ledger.begin_flush(token, ranges, commit_key=key, planned_copies=[copy], exact=True)
        ledger.mark_aborted(token, old)
        new = ledger.begin_flush(token, ranges, commit_key=key, planned_copies=[copy], exact=True)
        assert new.flush_id != old.flush_id
        ledger.mark_submitted(token, new)
        with pytest.raises(ValueError, match="unknown flush attempt"):
            ledger.mark_aborted(token, old, verified_not_committed=True)
        state, stored_key = ledger._conn.execute(
            "SELECT state, commit_key FROM flushes WHERE flush_id = ?", (new.flush_id,)
        ).fetchone()
        assert (state, stored_key) == ("uncertain", key)
        ledger.mark_committed(token, new, published_copies=[copy])
        assert ledger.is_committed(scope, "events", 0, 10)
        ledger.close()

    def test_repeated_aborted_reopen_bounds_retained_attempt_rows(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(scope, "w1")
        copy = _copy("events", 0, 10, "c1")
        ledger.record_delivery(token, "events", 0, 10, ["c1"])
        ranges = [("events", 0, 10, 10)]
        key = derive_commit_key(scope, ranges, planned_copies=[copy])
        for _ in range(5):
            attempt = ledger.begin_flush(token, ranges, commit_key=key, planned_copies=[copy], exact=True)
            ledger.mark_aborted(token, attempt)
        assert ledger._conn.execute("SELECT count(*) FROM flushes").fetchone()[0] == 1
        ledger.close()

    def test_reopening_aborted_attempt_checks_overlaps_once(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(scope, "w1")
        copy = _copy("events", 0, 10, "c1")
        ledger.record_delivery(token, "events", 0, 10, ["c1"])
        ranges = [("events", 0, 10, 10)]
        key = derive_commit_key(scope, ranges, planned_copies=[copy])
        aborted = ledger.begin_flush(token, ranges, commit_key=key, planned_copies=[copy], exact=True)
        ledger.mark_aborted(token, aborted)
        statements = []
        ledger._conn.set_trace_callback(statements.append)
        replacement = ledger.begin_flush(token, ranges, commit_key=key, planned_copies=[copy], exact=True)
        ledger._conn.set_trace_callback(None)
        assert replacement.flush_id != aborted.flush_id
        state_queries = [
            stmt for stmt in statements if "SELECT flush_id, ranges_json FROM flushes WHERE scope_key =" in stmt
        ]
        assert len(state_queries) == 3
        assert sum("FROM committed_intervals" in stmt for stmt in statements) == 1
        ledger.close()

    def test_mark_committed_reuses_range_delivery_scan(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(scope, "w1")
        copies = [_copy("events", 0, offset) for offset in (10, 11, 12)]
        ledger.record_deliveries(token, [("events", 0, copy.offset, (copy.copy_id,)) for copy in copies])
        ranges = [("events", 0, 10, 12)]
        key = derive_commit_key(scope, ranges, planned_copies=copies)
        attempt = ledger.begin_flush(token, ranges, commit_key=key, planned_copies=copies, exact=True)
        ledger.mark_submitted(token, attempt)
        statements = []
        ledger._conn.set_trace_callback(statements.append)
        ledger.mark_committed(token, attempt, published_copies=copies)
        ledger._conn.set_trace_callback(None)
        assert not any(stmt.strip().startswith("SELECT copies_json FROM deliveries") for stmt in statements)
        assert sum("FROM deliveries" in stmt for stmt in statements) == 1
        assert ledger.is_committed(scope, "events", 0, 10)
        assert ledger.is_committed(scope, "events", 0, 12)
        ledger.close()

    def test_record_delivery_cannot_add_new_copy_inside_uncertain_flush_range(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(scope, "w1")
        c10 = _copy("events", 0, 10, "c10")
        c12 = _copy("events", 0, 12, "c12")
        ledger.record_deliveries(token, [("events", 0, 10, ("c10",)), ("events", 0, 12, ("c12",))])
        ranges = [("events", 0, 10, 12)]
        key = derive_commit_key(scope, ranges, planned_copies=[c10, c12])
        attempt = ledger.begin_flush(token, ranges, commit_key=key, planned_copies=[c10, c12], exact=True)
        ledger.mark_submitted(token, attempt)
        with pytest.raises(OutcomeConflictError, match="inside submitted flush"):
            ledger.record_delivery(token, "events", 0, 11, ["late"])
        assert ledger._conn.execute("SELECT count(*) FROM deliveries WHERE offset_value = 11").fetchone()[0] == 0
        ledger.record_delivery(token, "events", 0, 10, ["c10"])
        ledger.mark_committed(token, attempt, published_copies=[c10, c12])
        assert ledger.is_committed(scope, "events", 0, 10)
        assert ledger.is_committed(scope, "events", 0, 12)
        ledger.close()

    def test_record_deliveries_loads_submitted_ranges_once_per_batch(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(scope, "w1")
        copy = _copy("events", 0, 100, "c100")
        ledger.record_delivery(token, "events", 0, 100, ["c100"])
        ranges = [("events", 0, 100, 100)]
        key = derive_commit_key(scope, ranges, planned_copies=[copy])
        attempt = ledger.begin_flush(token, ranges, commit_key=key, planned_copies=[copy], exact=True)
        ledger.mark_submitted(token, attempt)
        statements = []
        ledger._conn.set_trace_callback(statements.append)
        try:
            ledger.record_deliveries(token, [("events", 0, offset) for offset in range(50)])
        finally:
            ledger._conn.set_trace_callback(None)
        assert len([sql for sql in statements if "FROM flushes" in sql]) == 1
        ledger.close()

    def test_begin_flush_batches_planned_conflict_outcome_queries(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(scope, "w1")
        planned = [_copy("events", 0, offset, f"c{offset}") for offset in range(50)]
        ledger.record_deliveries(token, [("events", 0, copy.offset, (copy.copy_id,)) for copy in planned])
        ranges = [("events", 0, 0, 49)]
        key = derive_commit_key(scope, ranges, planned_copies=planned)
        statements = []
        ledger._conn.set_trace_callback(statements.append)
        try:
            attempt = ledger.begin_flush(token, ranges, commit_key=key, planned_copies=planned, exact=True)
        finally:
            ledger._conn.set_trace_callback(None)
        assert len([sql for sql in statements if "FROM outcomes" in sql]) == 1
        statements.clear()
        ledger._conn.set_trace_callback(statements.append)
        try:
            ledger.mark_submitted(token, attempt)
        finally:
            ledger._conn.set_trace_callback(None)
        assert len([sql for sql in statements if "FROM outcomes" in sql]) == 1
        ledger.close()

    def test_record_already_handled_rejects_copy_in_submitted_plan(self, tmp_path):
        scope = _scope()
        path = tmp_path / "state.db"
        ledger = RecoveryLedger(path)
        token = ledger.acquire(scope, "w1")
        copy = PublishedCopy("events", 0, 10, "c1")
        ledger.record_delivery(token, "events", 0, 10, ["c1"])
        ranges = [("events", 0, 10, 10)]
        key = derive_commit_key(scope, ranges, planned_copies=[copy])
        first = ledger.begin_flush(token, ranges, commit_key=key, planned_copies=[copy], exact=True)
        ledger.mark_submitted(token, first)
        ledger.mark_committed(token, first, published_copies=[copy])
        ledger.record_delivery(token, "events", 0, 11, ["c1"])
        retry_ranges = [("events", 0, 11, 11)]
        retry_copy = PublishedCopy("events", 0, 11, "c1")
        retry_key = derive_commit_key(scope, retry_ranges, planned_copies=[retry_copy])
        submitted = ledger.begin_flush(
            token, retry_ranges, commit_key=retry_key, planned_copies=[retry_copy], exact=True
        )
        ledger.mark_submitted(token, submitted)
        with pytest.raises(OutcomeConflictError, match="submitted flush plan"):
            ledger.record_already_handled(
                token,
                "events",
                0,
                11,
                "c1",
                reason="committed-copy:events:0:10:c1",
            )
        assert (
            ledger._conn.execute(
                "SELECT count(*) FROM outcomes WHERE offset_value = 11 AND outcome = 'already_handled'"
            ).fetchone()[0]
            == 0
        )
        ledger.close()

        sink = _FakeSink(scope, outcomes=["committed"])
        ctrl = RecoveryController.open(path, sink, "w2", reconcile_wait_s=0)
        assert ctrl.is_committed("events", 0, 11)
        assert ctrl.checkpoint("events", 0).committed_offset == 12
        ctrl.close()

    def test_mark_committed_refuses_preparing_attempt_until_submitted(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(scope, "w1")
        copy = _copy("events", 0, 10)
        ledger.record_delivery(token, "events", 0, 10, [copy.copy_id])
        attempt = ledger.begin_flush(token, [("events", 0, 10, 10)], planned_copies=[copy], exact=True)
        with pytest.raises(UnsupportedRecoveryTransformError, match="has not been submitted"):
            ledger.mark_committed(token, attempt, published_copies=[copy])
        assert not ledger.is_committed(scope, "events", 0, 10)
        assert ledger.advance_checkpoint(token, "events", 0) == 10
        ledger.mark_submitted(token, attempt)
        ledger.mark_committed(token, attempt, published_copies=[copy])
        assert ledger.is_committed(scope, "events", 0, 10)
        ledger.close()

    def test_mark_submitted_requires_outcomes_for_omitted_copies(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(scope, "w1")
        kept = _copy("events", 0, 10, "c2")
        ledger.record_delivery(token, "events", 0, 10, ["c1", "c2"])
        ranges = [("events", 0, 10, 10)]
        key = derive_commit_key(scope, ranges, planned_copies=[kept])
        attempt = ledger.begin_flush(token, ranges, commit_key=key, planned_copies=[kept], exact=True)
        with pytest.raises(UnsupportedRecoveryTransformError, match="omitted from the exact submitted copy set"):
            ledger.mark_submitted(token, attempt)
        assert (
            ledger._conn.execute("SELECT state FROM flushes WHERE flush_id = ?", (attempt.flush_id,)).fetchone()[0]
            == "preparing"
        )
        selection = SealedSelection(
            "rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=100, expires_at=time.time() + 100
        )
        ledger.record_verified_exclusion(
            token,
            "events",
            0,
            10,
            "c1",
            selection,
            team_id=7,
            source_clock_us=50,
            source_clock_present=True,
        )
        ledger.mark_submitted(token, attempt)
        ledger.mark_committed(token, attempt, published_copies=[kept])
        assert ledger.is_committed(scope, "events", 0, 10)
        ledger.close()

    def test_mark_submitted_rejects_expired_exclusion_for_omitted_copy(self, tmp_path):
        clock = _Clock(100.0)
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db", now=clock)
        token = ledger.acquire(scope, "w1")
        kept = _copy("events", 0, 10, "c2")
        ledger.record_delivery(token, "events", 0, 10, ["c1", "c2"])
        selection = SealedSelection("rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=100, expires_at=110.0)
        ledger.record_verified_exclusion(
            token,
            "events",
            0,
            10,
            "c1",
            selection,
            team_id=7,
            source_clock_us=50,
            source_clock_present=True,
        )
        ranges = [("events", 0, 10, 10)]
        key = derive_commit_key(scope, ranges, planned_copies=[kept])
        attempt = ledger.begin_flush(token, ranges, commit_key=key, planned_copies=[kept], exact=True)
        clock.value = 111.0
        with pytest.raises(UnsupportedRecoveryTransformError, match="omitted from the exact submitted copy set"):
            ledger.mark_submitted(token, attempt)
        assert (
            ledger._conn.execute("SELECT state FROM flushes WHERE flush_id = ?", (attempt.flush_id,)).fetchone()[0]
            == "preparing"
        )
        ledger.close()

    def test_mark_submitted_rejects_duplicate_planned_copy_identity(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(scope, "w1")
        copy = _copy("events", 0, 10, "c1")
        ledger.record_delivery(token, "events", 0, 10, ["c1"])
        ranges = [("events", 0, 10, 10)]
        planned = [copy, copy]
        key = derive_commit_key(scope, ranges, planned_copies=planned)
        attempt = ledger.begin_flush(token, ranges, commit_key=key, planned_copies=planned, exact=True)
        with pytest.raises(UnsupportedRecoveryTransformError, match="duplicate copy identities"):
            ledger.mark_submitted(token, attempt)
        assert (
            ledger._conn.execute("SELECT state FROM flushes WHERE flush_id = ?", (attempt.flush_id,)).fetchone()[0]
            == "preparing"
        )
        ledger.close()

    def test_non_exact_attempt_cannot_be_committed(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        ledger.record_delivery(token, "events", 0, 10)
        attempt = ledger.begin_flush(token, [("events", 0, 10, 10)])
        with pytest.raises(UnsupportedRecoveryTransformError, match="exact row-preserving"):
            ledger.mark_submitted(token, attempt)
        assert (
            ledger._conn.execute("SELECT state FROM flushes WHERE flush_id = ?", (attempt.flush_id,)).fetchone()[0]
            == "preparing"
        )
        with pytest.raises(UnsupportedRecoveryTransformError, match="exact row-preserving"):
            ledger.mark_committed(token, attempt, published_copies=[_copy("events", 0, 10)])
        ledger.close()

    def test_flush_verifies_stream_identity_before_sink_write(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        ctrl.ensure_bound(sink)
        kafka = MagicMock()
        cfg = MagicMock(
            destination="hoglake",
            table_label="events",
            sort_by=None,
            filter_keep_field=None,
            filter_drop_field=None,
        )
        seen = []

        def verify(tps):
            seen.append([(tp.topic, tp.partition) for tp in tps])
            raise UnsupportedRecoveryTransformError("Kafka stream identity changed")

        with (
            patch("millpond.main.time"),
            patch("millpond.main.server"),
            patch("millpond.main.metrics"),
            pytest.raises(UnsupportedRecoveryTransformError, match="stream identity"),
        ):
            _flush(
                sink,
                cfg,
                kafka,
                pa.table({"a": [1]}),
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10)],
                commit_verify=verify,
            )
        assert seen == [[("events", 0)]]
        assert sink.writes == []
        kafka.commit.assert_not_called()
        assert not ledger.is_committed(scope, "events", 0, 10)
        ctrl.close()

    def test_zero_row_write_blocks_attempt_as_unproven(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope, write_rows=0)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        ctrl.ensure_bound(sink)
        cfg = MagicMock()
        cfg.destination = "hoglake"
        cfg.table_label = "events"
        cfg.sort_by = None
        cfg.filter_keep_field = None
        cfg.filter_drop_field = None
        with (
            patch("millpond.main.time"),
            patch("millpond.main.server"),
            patch("millpond.main.metrics"),
            pytest.raises(UnsupportedRecoveryTransformError, match="published 0 of 1"),
        ):
            _flush(
                sink,
                cfg,
                MagicMock(),
                pa.table({"a": [1]}),
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10)],
            )
        assert ledger.pending_flushes(scope) == []
        assert ctrl.advance_checkpoint("events", 0) == 10
        with pytest.raises(UnsupportedRecoveryTransformError, match="blocked as unproven"):
            ctrl.begin_flush([("events", 0, 10, 10)])
        ctrl.close()

    def test_row_exactness_problem_fails_before_write(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope, exact_problem="object-prefix tables can drop unplaceable row groups")
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        ctrl.ensure_bound(sink)
        cfg = MagicMock()
        cfg.destination = "hoglake"
        cfg.table_label = "events"
        cfg.sort_by = None
        cfg.filter_keep_field = None
        cfg.filter_drop_field = None
        with (
            patch("millpond.main.time"),
            patch("millpond.main.server"),
            patch("millpond.main.metrics"),
            pytest.raises(UnsupportedRecoveryTransformError, match="object-prefix"),
        ):
            _flush(
                sink,
                cfg,
                MagicMock(),
                pa.table({"a": [1]}),
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10)],
            )
        assert sink.writes == []
        assert ledger.pending_flushes(scope) == []
        ctrl.close()

    def test_delivery_row_mismatch_fails_before_write(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        ctrl.ensure_bound(sink)
        cfg = MagicMock()
        cfg.destination = "hoglake"
        cfg.table_label = "events"
        cfg.sort_by = None
        cfg.filter_keep_field = None
        cfg.filter_drop_field = None
        with (
            patch("millpond.main.time"),
            patch("millpond.main.server"),
            patch("millpond.main.metrics"),
            pytest.raises(UnsupportedRecoveryTransformError, match="delivered records"),
        ):
            _flush(
                sink,
                cfg,
                MagicMock(),
                pa.table({"a": [1, 2]}),
                10,
                2,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10)],
            )
        assert sink.writes == []
        ctrl.close()


class TestCommitReconciliation:
    def test_scale_through_zero_reconciles_committed_pending_without_append(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope, outcomes=["committed"])
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        assert ctrl.ensure_bound(sink).key == scope.key
        ctrl.record_delivery("events", 0, 10)
        copy = _copy("events", 0, 10)
        key = derive_commit_key(scope, [("events", 0, 10, 10)], planned_copies=[copy])
        attempt = ctrl.begin_flush([("events", 0, 10, 10)], commit_key=key, planned_copies=[copy], exact=True)
        assert attempt.state == "preparing"
        ctrl.mark_submitted(attempt)
        assert sink.reconcile_calls == []
        ctrl.close()

        sink2 = _FakeSink(scope, outcomes=["committed"])
        ctrl2 = RecoveryController.open(tmp_path / "state.db", sink2, "w2", reconcile_wait_s=0)
        ledger2 = ctrl2.ledger
        assert [a.flush_id for a in sink2.reconcile_calls] == [attempt.flush_id]
        assert ledger2.pending_flushes(scope) == []
        assert ledger2.is_committed(scope, "events", 0, 10)
        assert ctrl2.checkpoint("events", 0).committed_offset == 11
        assert ctrl2.advance_checkpoint("events", 0) == 11
        assert sink2.writes == []
        ctrl2.close()

    def test_reconcile_pending_records_duplicate_delivery_as_already_handled(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope, outcomes=["committed"])
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        ctrl.ensure_bound(sink)
        ctrl.record_deliveries([("events", 0, 10, ("c1",)), ("events", 0, 11, ("c1",))])
        kept = _copy("events", 0, 10, "c1")
        duplicate = _copy("events", 0, 11, "c1")
        planned = [kept, duplicate]
        ranges = [("events", 0, 10, 11)]
        key = derive_commit_key(scope, ranges, planned_copies=planned)
        attempt = ctrl.begin_flush(
            ranges,
            commit_key=key,
            planned_copies=planned,
            already_handled_copies=[(duplicate, kept)],
            exact=True,
        )
        ctrl.mark_submitted(attempt)
        ctrl.close()

        sink2 = _FakeSink(scope, outcomes=["committed"])
        ctrl2 = RecoveryController.open(tmp_path / "state.db", sink2, "w2", reconcile_wait_s=0)
        ledger2 = ctrl2.ledger
        assert ledger2.pending_flushes(scope) == []
        assert ledger2.is_committed(scope, "events", 0, 10)
        assert not ledger2.is_committed(scope, "events", 0, 11)
        assert ctrl2.checkpoint("events", 0).committed_offset == 12
        ctrl2.close()

    def test_controller_open_reconciles_staged_duplicate_plan_without_post_submit_write(self, tmp_path):
        scope = _scope()
        path = tmp_path / "state.db"
        ledger = RecoveryLedger(path)
        token = ledger.acquire(scope, "w1")
        ledger.record_deliveries(token, [("events", 0, 10, ("c1",)), ("events", 0, 11, ("c1",))])
        kept = StagedPlanCopy("events", 0, 10, 7, "s1", "c1")
        duplicate = StagedPlanCopy("events", 0, 11, 7, "s1", "c1")
        ranges = [("events", 0, 10, 11)]
        attempt = ledger.begin_flush(
            token,
            ranges,
            commit_key="staged-plan-key",
            planned_copies=[kept.projection, duplicate.projection],
            staged_plan=[kept, duplicate],
            already_handled_copies=[(duplicate.projection, kept.projection)],
            exact=True,
        )
        ledger.mark_submitted(token, attempt, staged_evidence_digest="staged-evidence")
        ledger.close()

        class _StagedFakeSink(_FakeSink):
            def commit_key_matches(self, scope, ranges, planned, commit_key):
                return commit_key == "staged-plan-key"

        sink = _StagedFakeSink(scope, outcomes=["committed"])
        ctrl = RecoveryController.open(path, sink, "w2", reconcile_wait_s=0)
        assert ctrl.is_committed("events", 0, 10)
        assert not ctrl.is_committed("events", 0, 11)
        assert ctrl.ledger.committed_intervals(scope, "events", 0) == [(10, 10)]
        assert ctrl.checkpoint("events", 0).committed_offset == 12
        ctrl.close()

    def test_reconcile_pending_rejects_old_ambiguous_staged_plan(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(scope, "w1")
        ledger.record_delivery(token, "events", 0, 10, ["c1"])
        old_copy = PublishedCopy("events", 0, 10, "c1")
        key = derive_commit_key(scope, [("events", 0, 10, 10)], planned_copies=[old_copy])
        attempt = ledger.begin_flush(
            token,
            [("events", 0, 10, 10)],
            commit_key=key,
            planned_copies=[old_copy],
            exact=True,
        )
        ledger.mark_submitted(token, attempt)
        ledger.close()

        class _StagedLikeSink(_FakeSink):
            def commit_key_matches(self, scope, ranges, planned, commit_key):
                return False

        ledger2 = RecoveryLedger(tmp_path / "state.db")
        sink2 = _StagedLikeSink(scope, outcomes=["committed"])
        ctrl2 = RecoveryController(ledger2, sink2, "w2", reconcile_wait_s=0)
        with pytest.raises(UnsupportedRecoveryTransformError, match="not bound to its recovery publication plan"):
            ctrl2.ensure_bound(sink2)
        assert ledger2.pending_flushes(scope)[0].state == "uncertain"
        assert not ledger2.is_committed(scope, "events", 0, 10)
        assert sink2.writes == []
        ledger2.close()

    def test_hard_stop_during_preparation_aborts_without_receipt_lookup(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        ctrl.ensure_bound(sink)
        ctrl.record_delivery("events", 0, 10)
        copy = _copy("events", 0, 10)
        attempt = ctrl.begin_flush([("events", 0, 10, 10)], planned_copies=[copy], exact=True)
        assert attempt.state == "preparing"
        # Simulate a hard stop during schema work/upload: no catalog call,
        # no receipt, state still preparing.
        ctrl.close()

        sink2 = _FakeSink(scope, outcomes=["unknown"])
        ctrl2 = RecoveryController.open(tmp_path / "state.db", sink2, "w2", reconcile_wait_s=0)
        assert sink2.reconcile_calls == []
        assert ctrl2.ledger.pending_flushes(scope) == []
        retry = ctrl2.begin_flush([("events", 0, 10, 10)], planned_copies=[copy], exact=True)
        assert retry.state == "preparing"
        ctrl2.close()

    def test_uncertain_attempt_cannot_be_locally_aborted(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(scope, "w1")
        ranges = [("events", 0, 10, 10)]
        key = derive_commit_key(scope, ranges, planned_copies=[])
        attempt = ledger.begin_flush(token, ranges, commit_key=key, exact=True)
        ledger.mark_submitted(token, attempt)
        with pytest.raises(OutcomeConflictError, match="uncertain"):
            ledger.mark_aborted(token, attempt)
        assert ledger.pending_flushes(scope)[0].state == "uncertain"
        ledger.mark_aborted(token, attempt, verified_not_committed=True)
        assert ledger.pending_flushes(scope) == []
        ledger.close()

    def test_unproven_attempt_requires_definitive_proof_to_abort(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        ctrl.ensure_bound(sink)
        attempt = ctrl.begin_flush([("events", 0, 10, 20)], exact=True)
        ctrl.mark_unproven(attempt)
        with pytest.raises(OutcomeConflictError, match="unproven"):
            ctrl.abort_flush(attempt)
        with pytest.raises(UnsupportedRecoveryTransformError, match="overlaps unproven"):
            ctrl.begin_flush([("events", 0, 10, 25)], exact=True)
        ctrl.abort_flush(attempt, verified_not_committed=True)
        retry = ctrl.begin_flush([("events", 0, 10, 25)], exact=True)
        assert retry.state == "preparing"
        ctrl.close()

    def test_legacy_pending_commit_key_reconciles(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(scope, "w1")
        ledger.record_delivery(token, "events", 0, 10)
        copy = _copy("events", 0, 10)
        ranges = [("events", 0, 10, 10)]
        legacy_key = _derive_legacy_commit_key(scope, ranges, planned_copies=[copy])
        attempt = ledger.begin_flush(token, ranges, commit_key=legacy_key, planned_copies=[copy], exact=True)
        # Simulate an attempt submitted by an older writer that used the
        # legacy key encoding before mark_submitted required canonical keys.
        with ledger._tx() as conn:
            conn.execute("UPDATE flushes SET state = 'uncertain' WHERE flush_id = ?", (attempt.flush_id,))
        ledger.close()

        sink2 = _FakeSink(scope, outcomes=["committed"])
        ctrl2 = RecoveryController.open(tmp_path / "state.db", sink2, "w2", reconcile_wait_s=0)
        assert [a.flush_id for a in sink2.reconcile_calls] == [attempt.flush_id]
        assert ctrl2.ledger.pending_flushes(scope) == []
        assert ctrl2.checkpoint("events", 0).committed_offset == 11
        ctrl2.close()

    def test_mark_submitted_rejects_legacy_commit_key_for_new_submission(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        ctrl.ensure_bound(sink)
        ctrl.record_delivery("events", 0, 10)
        copy = _copy("events", 0, 10)
        ranges = [("events", 0, 10, 10)]
        legacy_key = _derive_legacy_commit_key(scope, ranges, planned_copies=[copy])
        attempt = ctrl.begin_flush(ranges, commit_key=legacy_key, planned_copies=[copy], exact=True)
        with pytest.raises(UnsupportedRecoveryTransformError, match="canonical"):
            ctrl.mark_submitted(attempt)
        assert ctrl.ledger.pending_flushes(scope)[0].state == "preparing"
        ctrl.close()

    def test_uncommitted_pending_aborts_and_retry_writes_once(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope, outcomes=["not_committed"])
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        ctrl.ensure_bound(sink)
        ctrl.record_delivery("events", 0, 10)
        copy = _copy("events", 0, 10)
        key = derive_commit_key(scope, [("events", 0, 10, 10)], planned_copies=[copy])
        attempt = ctrl.begin_flush([("events", 0, 10, 10)], commit_key=key, planned_copies=[copy], exact=True)
        ctrl.mark_submitted(attempt)
        ctrl.close()

        sink2 = _FakeSink(scope, outcomes=["not_committed"])
        ctrl2 = RecoveryController.open(tmp_path / "state.db", sink2, "w2", reconcile_wait_s=0)
        ledger2 = ctrl2.ledger
        assert ledger2.pending_flushes(scope) == []
        assert not ledger2.is_committed(scope, "events", 0, 10)
        assert ctrl2.advance_checkpoint("events", 0) == 10
        retry = ctrl2.begin_flush([("events", 0, 10, 10)], commit_key=key, planned_copies=[copy], exact=True)
        ctrl2.mark_submitted(retry)
        ctrl2.commit_flush(retry, published_copies=[copy])
        assert ctrl2.advance_checkpoint("events", 0) == 11
        ctrl2.close()

    def test_unknown_outcome_blocks_replacement(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        ctrl.ensure_bound(sink)
        ranges = [("events", 0, 1, 2)]
        key = derive_commit_key(scope, ranges, planned_copies=[])
        attempt = ctrl.begin_flush(ranges, commit_key=key, exact=True)
        ctrl.mark_submitted(attempt)
        ctrl.close()

        sink2 = _FakeSink(scope, outcomes=["unknown"])
        with pytest.raises(ReconciliationPending):
            RecoveryController.open(tmp_path / "state.db", sink2, "w2", reconcile_wait_s=0)

    def test_reconcile_exception_is_treated_as_unknown(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        ctrl.ensure_bound(sink)
        ranges = [("events", 0, 1, 2)]
        key = derive_commit_key(scope, ranges, planned_copies=[])
        attempt = ctrl.begin_flush(ranges, commit_key=key, exact=True)
        ctrl.mark_submitted(attempt)
        ctrl.close()

        sink2 = _FakeSink(scope, outcomes=[RuntimeError("catalog down")])
        with pytest.raises(ReconciliationPending):
            RecoveryController.open(tmp_path / "state.db", sink2, "w2", reconcile_wait_s=0)

    def test_non_exact_attempt_refuses_submission_and_reconciliation(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope, outcomes=["committed"])
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        ctrl.ensure_bound(sink)
        ranges = [("events", 0, 1, 2)]
        key = derive_commit_key(scope, ranges, planned_copies=[])
        attempt = ctrl.begin_flush(ranges, commit_key=key)
        with pytest.raises(UnsupportedRecoveryTransformError, match="exact row-preserving"):
            ctrl.mark_submitted(attempt)
        assert (
            ledger._conn.execute("SELECT state FROM flushes WHERE flush_id = ?", (attempt.flush_id,)).fetchone()[0]
            == "preparing"
        )
        # A non-exact uncertain row written by an older version still fails
        # closed at reconciliation instead of crediting a receipt.
        with ledger._tx() as conn:
            conn.execute("UPDATE flushes SET state = 'uncertain' WHERE flush_id = ?", (attempt.flush_id,))
        ctrl.close()

        sink2 = _FakeSink(scope, outcomes=["committed"])
        with pytest.raises(UnsupportedRecoveryTransformError):
            RecoveryController.open(tmp_path / "state.db", sink2, "w2", reconcile_wait_s=0)

    def test_pending_flush_blocks_advancement_over_sparse_position(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        token = ledger.acquire(scope, "w1")
        ledger.record_sparse(token, "events", 0, [10], source_confirmed=True)
        ledger.record_delivery(token, "events", 0, 11)
        ledger.begin_flush(token, [("events", 0, 10, 11)], exact=True)
        assert ledger.advance_checkpoint(token, "events", 0) == 10
        ledger.close()

    def test_pending_flush_blocks_checkpoint_even_with_outcome(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        token = ledger.acquire(scope, "w1")
        ledger.record_delivery(token, "events", 0, 10)
        ledger.begin_flush(token, [("events", 0, 10, 10)])
        ledger.record_outside_selection(token, "events", 0, 10)
        assert ledger.advance_checkpoint(token, "events", 0) == 10
        ledger.close()

    def test_closed_range_duplicate_and_gap_stop_checkpoint(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        token = ledger.acquire(scope, "w1")
        copy_id = deterministic_copy_id("events", 0, 90)
        ledger.record_delivery(token, "events", 0, 90, [copy_id])
        copy = _copy("events", 0, 90, copy_id)
        original = ledger.begin_flush(token, [("events", 0, 90, 90)], planned_copies=[copy], exact=True)
        ledger.mark_submitted(token, original)
        ledger.mark_committed(token, original, published_copies=[copy])
        ledger.record_sparse(token, "events", 0, range(91, 200), source_confirmed=True)
        assert ledger.is_committed(scope, "events", 0, 90)

        ledger.record_delivery(token, "events", 0, 200, [copy_id])
        ledger.record_already_handled(token, "events", 0, 200, copy_id, reason=f"committed-copy:events:0:90:{copy_id}")
        ledger.record_delivery(token, "events", 0, 201, ["new-copy"])
        _mark_committed(ledger, token, "events", 0, 201, "new-copy")
        assert ledger.advance_checkpoint(token, "events", 0) == 202

        ledger.record_delivery(token, "events", 0, 203, ["gap-copy"])
        assert ledger.advance_checkpoint(token, "events", 0) == 202
        ledger.close()

    def test_begin_flush_is_idempotent_for_pending_attempt(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        first = ledger.begin_flush(token, [("events", 0, 1, 2)], commit_key="k")
        second = ledger.begin_flush(token, [("events", 0, 1, 2)], commit_key="k")
        assert first.flush_id == second.flush_id
        ledger.close()


class TestDestinationChange:
    def test_live_destination_change_is_rejected_not_credited(self, tmp_path):
        sink = _FakeSink(_scope(generation="gen-1"))
        ctrl = RecoveryController.open(tmp_path / "state.db", sink, "w1", reconcile_wait_s=0)
        assert ctrl.ensure_bound(sink).generation == "gen-1"
        sink.scope = _scope(generation="gen-2")
        with pytest.raises(DestinationChangedError):
            ctrl.ensure_bound(sink)
        ctrl.close()


class TestSeedRecoveryCheckpoints:
    def _controller_with_checkpoint(self, tmp_path, checkpoint: int | None, *, stream_identity: str | None = None):
        scope = _scope()
        sink = _FakeSink(scope)
        ctrl = RecoveryController.open(
            tmp_path / "state.db", sink, "w1", reconcile_wait_s=0, stream_identity=stream_identity
        )
        if checkpoint is not None:
            ctrl.record_delivery("events", 0, 10)
            _mark_committed(ctrl.ledger, ctrl.token, "events", 0, 10)
            if checkpoint > 11:
                ctrl.ledger.initialize_checkpoint(ctrl.token, "events", 0, start_offset=checkpoint)
            assert ctrl.advance_checkpoint("events", 0) == 11
            if checkpoint != 11:
                # Force a ledger checkpoint different from the delivered offset.
                ctrl.ledger._conn.execute(
                    "UPDATE checkpoints SET committed_offset = ? WHERE scope_key = ?",
                    (checkpoint, scope.key),
                )
        return ctrl

    def _seed(self, ctrl, kafka, *, watermarks=None, reset="earliest"):
        cfg = MagicMock()
        cfg.auto_offset_reset = reset
        admin = MagicMock()
        if watermarks is None:
            watermarks = {tp.partition: (0, 100) for tp in kafka.assignment()}
        with patch("millpond.main.consumer.query_watermarks", return_value=watermarks) as query:
            positions = _seed_recovery_checkpoints(ctrl, kafka, cfg, admin)
            query.assert_called_once_with(admin, kafka.assignment())
            return positions

    def test_advances_and_seeks_to_ledger_checkpoint(self, tmp_path):
        ctrl = self._controller_with_checkpoint(tmp_path, 11)
        assigned = [TopicPartition("events", 0)]
        kafka = _FakeKafka(assigned, [TopicPartition("events", 0, 10)])
        self._seed(ctrl, kafka)
        assert len(kafka.commits) == 1
        committed = kafka.commits[0][0]
        assert [(tp.topic, tp.partition, tp.offset) for tp in committed] == [("events", 0, 11)]
        assert [(tp.topic, tp.partition, tp.offset) for tp in kafka.seeks] == [("events", 0, 11)]
        ctrl.close()

    def test_operator_initialized_checkpoint_preserves_existing_group_progress(self, tmp_path):
        expected = "kafka:cluster-A:events:topic-old"
        sink = _FakeSink(_scope())
        ctrl = RecoveryController.open(
            tmp_path / "state.db",
            sink,
            "cutover",
            reconcile_wait_s=0,
            stream_identity=expected,
        )
        ctrl.initialize_checkpoint("events", 0, start_offset=100)
        assigned = [TopicPartition("events", 0)]
        kafka = _FakeKafka(assigned, [TopicPartition("events", 0, 100)])
        cfg = MagicMock()
        cfg.auto_offset_reset = "earliest"
        admin = MagicMock()
        with (
            patch("millpond.main.consumer.query_watermarks", return_value={0: (0, 150)}),
            patch("millpond.main.consumer.resolve_stream_identity", return_value=expected),
        ):
            positions = _seed_recovery_checkpoints(ctrl, kafka, cfg, admin)
        assert positions == {("events", 0): 100}
        assert kafka.commits == []
        assert [(tp.topic, tp.partition, tp.offset) for tp in kafka.seeks] == [("events", 0, 100)]
        ctrl.close()

    def test_seeks_without_commit_when_offsets_match(self, tmp_path):
        ctrl = self._controller_with_checkpoint(tmp_path, 11)
        assigned = [TopicPartition("events", 0)]
        kafka = _FakeKafka(assigned, [TopicPartition("events", 0, 11)])
        self._seed(ctrl, kafka)
        assert kafka.commits == []
        assert [(tp.topic, tp.partition, tp.offset) for tp in kafka.seeks] == [("events", 0, 11)]
        ctrl.close()

    def test_refuses_to_seed_new_destination_from_kafka_group(self, tmp_path):
        ctrl = self._controller_with_checkpoint(tmp_path, None)
        assigned = [TopicPartition("events", 0)]
        kafka = _FakeKafka(assigned, [TopicPartition("events", 0, 10)])
        with pytest.raises(RuntimeError, match="another incarnation's group"):
            self._seed(ctrl, kafka)
        assert kafka.commits == []
        assert kafka.seeks == []
        ctrl.close()

    def test_refuses_existing_kafka_offset_before_table_bind(self, tmp_path):
        ctrl = RecoveryController.open(tmp_path / "state.db", _FakeSink(None), "w1", reconcile_wait_s=0)
        assert ctrl.token is None
        assigned = [TopicPartition("events", 0)]
        kafka = _FakeKafka(assigned, [TopicPartition("events", 0, 10)])
        with pytest.raises(RuntimeError, match="another incarnation's group"):
            self._seed(ctrl, kafka)
        assert kafka.commits == []
        assert kafka.seeks == []
        ctrl.close()

    def test_fresh_partition_without_kafka_commit_seeks_low(self, tmp_path):
        ctrl = self._controller_with_checkpoint(tmp_path, None)
        assigned = [TopicPartition("events", 0)]
        kafka = _FakeKafka(assigned, [TopicPartition("events", 0, -1001)])
        self._seed(ctrl, kafka, watermarks={0: (7, 100)})
        assert kafka.commits == []
        assert [(tp.topic, tp.partition, tp.offset) for tp in kafka.seeks] == [("events", 0, 7)]
        ctrl.close()

    def test_fresh_partition_before_table_bind_seeks_low(self, tmp_path):
        ctrl = RecoveryController.open(tmp_path / "state.db", _FakeSink(None), "w1", reconcile_wait_s=0)
        assigned = [TopicPartition("events", 0)]
        kafka = _FakeKafka(assigned, [TopicPartition("events", 0, -1001)])
        self._seed(ctrl, kafka, watermarks={0: (3, 100)})
        assert kafka.commits == []
        assert [(tp.topic, tp.partition, tp.offset) for tp in kafka.seeks] == [("events", 0, 3)]
        ctrl.close()

    def test_refuses_latest_for_fresh_partition(self, tmp_path):
        ctrl = self._controller_with_checkpoint(tmp_path, None)
        assigned = [TopicPartition("events", 0)]
        kafka = _FakeKafka(assigned, [TopicPartition("events", 0, -1001)])
        with pytest.raises(RuntimeError, match="start from latest"):
            self._seed(ctrl, kafka, reset="latest")
        assert kafka.commits == []
        assert kafka.seeks == []
        ctrl.close()

    def test_refuses_ledger_checkpoint_outside_broker_range(self, tmp_path):
        ctrl = self._controller_with_checkpoint(tmp_path, 11)
        assigned = [TopicPartition("events", 0)]
        kafka = _FakeKafka(assigned, [TopicPartition("events", 0, -1001)])
        with pytest.raises(RuntimeError, match="outside the broker range"):
            self._seed(ctrl, kafka, watermarks={0: (20, 100)})
        assert kafka.seeks == []
        with pytest.raises(RuntimeError, match="outside the broker range"):
            self._seed(ctrl, kafka, watermarks={0: (0, 5)})
        assert kafka.seeks == []
        ctrl.close()

    def test_allows_stale_kafka_offset_covered_by_valid_ledger_checkpoint(self, tmp_path):
        ctrl = self._controller_with_checkpoint(tmp_path, 11)
        assigned = [TopicPartition("events", 0)]
        kafka = _FakeKafka(assigned, [TopicPartition("events", 0, 1)])
        positions = self._seed(ctrl, kafka, watermarks={0: (5, 100)})
        assert positions == {("events", 0): 11}
        assert [(tp.topic, tp.partition, tp.offset) for tp in kafka.commits[0][0]] == [("events", 0, 11)]
        assert [(tp.topic, tp.partition, tp.offset) for tp in kafka.seeks] == [("events", 0, 11)]
        ctrl.close()

    def test_refuses_kafka_offset_ahead_of_ledger_even_when_above_high(self, tmp_path):
        ctrl = self._controller_with_checkpoint(tmp_path, 11)
        assigned = [TopicPartition("events", 0)]
        kafka = _FakeKafka(assigned, [TopicPartition("events", 0, 150)])
        with pytest.raises(RuntimeError, match="ahead of the recovery ledger checkpoint"):
            self._seed(ctrl, kafka, watermarks={0: (0, 100)})
        assert kafka.seeks == []
        assert kafka.commits == []
        ctrl.close()

    def test_seed_assigns_unassigned_consumer_at_retained_low_watermark(self, tmp_path):
        ctrl = RecoveryController.open(
            tmp_path / "state.db",
            _FakeSink(_scope()),
            "w1",
            reconcile_wait_s=0,
        )
        cfg = MagicMock()
        cfg.topic = "events"
        cfg.replica_count = 1
        cfg.ordinal = 0
        cfg.auto_offset_reset = "earliest"
        admin = MagicMock()

        class _UnassignedKafka:
            def __init__(self):
                self.assigned = []
                self.commits = []
                self.seeks = []

            def assignment(self):
                return list(self.assigned)

            def committed(self, tps, timeout=None):
                return [TopicPartition(tp.topic, tp.partition, -1001) for tp in tps]

            def commit(self, offsets, asynchronous=False):
                self.commits.append(offsets)

            def assign(self, tps):
                self.assigned = list(tps)

            def seek(self, tp):
                self.seeks.append(tp)

        kafka = _UnassignedKafka()
        with (
            patch("millpond.main.consumer.discover_partition_count", return_value=1) as discover,
            patch("millpond.main.consumer.query_watermarks", return_value={0: (50, 100)}) as query,
        ):
            positions = _seed_recovery_checkpoints(ctrl, kafka, cfg, admin)
        assert positions == {("events", 0): 50}
        assert [(tp.topic, tp.partition, tp.offset) for tp in kafka.assigned] == [("events", 0, 50)]
        assert kafka.commits == []
        assert kafka.seeks == []
        discover.assert_called_once_with(cfg)
        query.assert_called_once()
        ctrl.close()

    def test_refuses_missing_broker_watermark(self, tmp_path):
        ctrl = self._controller_with_checkpoint(tmp_path, 11)
        assigned = [TopicPartition("events", 0)]
        kafka = _FakeKafka(assigned, [TopicPartition("events", 0, 10)])
        with pytest.raises(RuntimeError, match="no broker watermark"):
            self._seed(ctrl, kafka, watermarks={})
        ctrl.close()

    def test_refuses_kafka_offset_ahead_of_ledger(self, tmp_path):
        ctrl = self._controller_with_checkpoint(tmp_path, 11)
        assigned = [TopicPartition("events", 0)]
        kafka = _FakeKafka(assigned, [TopicPartition("events", 0, 12)])
        with pytest.raises(RuntimeError, match="ahead of the recovery ledger checkpoint"):
            self._seed(ctrl, kafka)
        ctrl.close()

    def test_seed_exceptions_propagate(self, tmp_path):
        ctrl = self._controller_with_checkpoint(tmp_path, 11)
        assigned = [TopicPartition("events", 0)]
        kafka = _FakeKafka(assigned, [TopicPartition("events", 0, 10)], seek_error=RuntimeError("seek failed"))
        with pytest.raises(RuntimeError, match="seek failed"):
            self._seed(ctrl, kafka)
        ctrl.close()

    def test_committed_query_error_propagates(self, tmp_path):
        ctrl = self._controller_with_checkpoint(tmp_path, 11)
        assigned = [TopicPartition("events", 0)]
        tp = MagicMock()
        tp.topic = "events"
        tp.partition = 0
        tp.offset = 10
        tp.error = RuntimeError("broker unavailable")
        kafka = _FakeKafka(assigned, [tp])
        with pytest.raises(RuntimeError, match="committed\\(\\) failed"):
            self._seed(ctrl, kafka)
        ctrl.close()

    def test_refuses_recreated_topic_before_seeding(self, tmp_path):
        expected = "kafka:cluster-A:events:topic-old"
        ctrl = self._controller_with_checkpoint(tmp_path, 11, stream_identity=expected)
        assigned = [TopicPartition("events", 0)]
        kafka = _FakeKafka(assigned, [TopicPartition("events", 0, 10)])
        cfg = MagicMock()
        cfg.auto_offset_reset = "earliest"
        admin = MagicMock()
        with (
            patch("millpond.main.consumer.query_watermarks", return_value={0: (0, 100)}),
            patch(
                "millpond.main.consumer.resolve_stream_identity",
                return_value="kafka:cluster-A:events:topic-new",
            ) as resolve,
        ):
            with pytest.raises(RuntimeError, match="stream identity"):
                _seed_recovery_checkpoints(ctrl, kafka, cfg, admin)
        resolve.assert_called_once_with(admin, "events")
        assert kafka.commits == []
        assert kafka.seeks == []
        ctrl.close()

    @pytest.mark.parametrize("checkpoint", [None, 11])
    def test_refuses_topic_recreation_before_commit_or_seek(self, tmp_path, checkpoint):
        expected = "kafka:cluster-A:events:topic-old"
        ctrl = self._controller_with_checkpoint(tmp_path, checkpoint, stream_identity=expected)
        assigned = [TopicPartition("events", 0)]
        kafka = _FakeKafka(
            assigned,
            [TopicPartition("events", 0, 10 if checkpoint is not None else -1001)],
        )
        cfg = MagicMock()
        cfg.auto_offset_reset = "earliest"
        admin = MagicMock()
        with (
            patch("millpond.main.consumer.query_watermarks", return_value={0: (0, 100)}),
            patch(
                "millpond.main.consumer.resolve_stream_identity",
                side_effect=[expected, "kafka:cluster-A:events:topic-new"],
            ) as resolve,
        ):
            with pytest.raises(RuntimeError, match="stream identity"):
                _seed_recovery_checkpoints(ctrl, kafka, cfg, admin)
        assert resolve.call_count == 2
        assert kafka.commits == []
        assert kafka.seeks == []
        ctrl.close()

    def test_seed_surfaces_kafka_commit_partition_error(self, tmp_path):
        from types import SimpleNamespace

        expected = "kafka:cluster-A:events:topic-1"
        ctrl = self._controller_with_checkpoint(tmp_path, 11, stream_identity=expected)
        assigned = [TopicPartition("events", 0)]
        kafka = _FakeKafka(assigned, [TopicPartition("events", 0, 10)])
        kafka.commit = MagicMock(
            return_value=[SimpleNamespace(topic="events", partition=0, offset=11, error="not leader")]
        )
        cfg = MagicMock()
        cfg.auto_offset_reset = "earliest"
        admin = MagicMock()
        with (
            patch("millpond.main.consumer.query_watermarks", return_value={0: (0, 100)}),
            patch("millpond.main.consumer.resolve_stream_identity", return_value=expected),
        ):
            with pytest.raises(RuntimeError, match=r"events\[0\]@11: not leader"):
                _seed_recovery_checkpoints(ctrl, kafka, cfg, admin)
        assert kafka.seeks == []
        ctrl.close()

    def test_seed_accepts_matching_topic_incarnation(self, tmp_path):
        expected = "kafka:cluster-A:events:topic-1"
        ctrl = self._controller_with_checkpoint(tmp_path, 11, stream_identity=expected)
        assigned = [TopicPartition("events", 0)]
        kafka = _FakeKafka(assigned, [TopicPartition("events", 0, 10)])
        cfg = MagicMock()
        cfg.auto_offset_reset = "earliest"
        admin = MagicMock()
        with (
            patch("millpond.main.consumer.query_watermarks", return_value={0: (0, 100)}),
            patch("millpond.main.consumer.resolve_stream_identity", return_value=expected) as resolve,
        ):
            positions = _seed_recovery_checkpoints(ctrl, kafka, cfg, admin)
        assert positions == {("events", 0): 11}
        assert resolve.call_count == 3
        assert [(tp.offset) for tp in kafka.commits[0][0]] == [11]
        assert [(tp.offset) for tp in kafka.seeks] == [11]
        ctrl.close()


class TestRecoverySeedStaleKafkaOffset:
    def test_ledger_checkpoint_covers_kafka_offset_below_retention(self, tmp_path):
        scope = _scope()
        sink = _FakeSink(scope)
        ctrl = RecoveryController.open(tmp_path / "state.db", sink, "w1", reconcile_wait_s=0)
        ctrl.record_delivery("events", 0, 120)
        assigned = [TopicPartition("events", 0)]
        kafka = _FakeKafka(assigned, [TopicPartition("events", 0, 100)])
        cfg = MagicMock()
        cfg.auto_offset_reset = "earliest"
        with patch("millpond.main.consumer.query_watermarks", return_value={0: (110, 200)}):
            positions = _seed_recovery_checkpoints(ctrl, kafka, cfg, MagicMock())
        assert positions == {("events", 0): 120}
        assert [(tp.topic, tp.partition, tp.offset) for tp in kafka.commits[0][0]] == [("events", 0, 120)]
        assert [(tp.topic, tp.partition, tp.offset) for tp in kafka.seeks] == [("events", 0, 120)]
        ctrl.close()


class TestHoglakeCommitReconciliation:
    def _sink(self, capabilities=("idempotent-append-v1",)):
        from millpond.hoglake import HoglakeSink

        sink = object.__new__(HoglakeSink)
        cfg = MagicMock()
        cfg.hoglake_catalog = "cat"
        cfg.hoglake_namespace = "ns"
        cfg.hoglake_table = "events"
        cfg.topic = "events"
        sink._cfg = cfg
        sink._table_uuid = "uuid-1"
        sink._table = MagicMock()
        sink._table.info.return_value.table_uuid = "uuid-1"
        sink._live_info = MagicMock(object_prefix_field=None)
        probe_ns = MagicMock()
        probe_ns._path.side_effect = lambda suffix="": "/catalogs/cat/namespaces/ns" + suffix
        probe_client = MagicMock()
        probe_client._request.return_value = {"table_uuid": "uuid-1"}
        probe_ns._catalog._client = probe_client
        sink._probe_client = probe_client
        sink._probe_ns = probe_ns
        catalog = MagicMock()
        catalog.info = MagicMock()
        catalog.info.capabilities = capabilities
        sink._catalog = catalog
        sink._client = MagicMock()
        return sink

    def test_reconcile_commit_reads_receipt_and_404_is_unknown(self):
        from pyhoglake import NotFoundError

        sink = self._sink()
        scope = DestinationScope("hoglake:cat:ns:events", "uuid-1", "uuid-1", "events")
        attempt = MagicMock(commit_key="11111111-1111-5111-8111-111111111111")
        sink._client._request.return_value = {
            "operation_id": attempt.commit_key,
            "snapshot_id": 7,
            "schema_version": 1,
        }
        with patch("millpond.hoglake._namespace_handle", return_value=sink._probe_ns):
            assert sink.reconcile_commit(scope, attempt) == "committed"
            assert sink._probe_client._request.call_count == 2
            for probe_call in sink._probe_client._request.call_args_list:
                assert probe_call.args == ("GET", "/catalogs/cat/namespaces/ns/tables/events")
                assert probe_call.kwargs == {"params": {"totals": "false"}}
            assert sink._client._request.call_args.args[0] == "GET"
            assert sink._client._request.call_args.args[1] == (
                "/catalogs/cat/commit/receipts/11111111-1111-5111-8111-111111111111"
            )
            sink._client._request.side_effect = NotFoundError("missing")
            assert sink.reconcile_commit(scope, attempt) == "unknown"
        sink._table.info.assert_not_called()

    def test_reconcile_commit_rechecks_generation_after_receipt(self):
        sink = self._sink()
        sink.reset_caches = MagicMock()
        scope = DestinationScope("hoglake:cat:ns:events", "uuid-1", "uuid-1", "events")
        attempt = MagicMock(commit_key="11111111-1111-5111-8111-111111111111")
        sink._client._request.return_value = {
            "operation_id": attempt.commit_key,
            "snapshot_id": 7,
            "schema_version": 1,
        }
        sink._probe_client._request.side_effect = [
            {"table_uuid": "uuid-1"},
            {"table_uuid": "uuid-2"},
        ]
        with patch("millpond.hoglake._namespace_handle", return_value=sink._probe_ns):
            assert sink.reconcile_commit(scope, attempt) == "unknown"
        sink.reset_caches.assert_called_once()
        sink._table.info.assert_not_called()

    def test_reconcile_commit_verifies_persisted_staged_evidence_digest(self):
        from types import SimpleNamespace

        sink = self._sink()
        scope = DestinationScope("hoglake:cat:ns:events", "uuid-1", "uuid-1", "events")
        attempt = SimpleNamespace(
            commit_key="11111111-1111-5111-8111-111111111111",
            staged_plan=(object(),),
            staged_evidence_digest="digest-a",
        )
        sink._client._request.return_value = {
            "operation_id": attempt.commit_key,
            "snapshot_id": 7,
            "schema_version": 1,
        }
        snapshot = MagicMock(snapshot_id=7, message="staged_evidence=digest-b")
        sink._catalog.snapshots.return_value = [snapshot]
        with patch("millpond.hoglake._namespace_handle", return_value=sink._probe_ns):
            assert sink.reconcile_commit(scope, attempt) == "unknown"
            snapshot.message = "staged_evidence=digest-a"
            assert sink.reconcile_commit(scope, attempt) == "committed"
        sink._table.info.assert_not_called()

    def test_mark_submitted_persists_digest_for_existing_digestless_uncertain_attempt(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(scope, "w1")
        ledger.record_delivery(token, "events", 0, 10, ["c1"])
        staged_copy = StagedPlanCopy("events", 0, 10, 7, "s1", "c1")
        attempt = ledger.begin_flush(
            token,
            [("events", 0, 10, 10)],
            commit_key="11111111-1111-5111-8111-111111111111",
            planned_copies=[staged_copy.projection],
            staged_plan=[staged_copy],
            exact=True,
        )
        ledger.mark_submitted(token, attempt)
        pending = ledger.pending_flushes(scope)
        assert len(pending) == 1
        assert pending[0].state == "uncertain"
        assert pending[0].staged_evidence_digest is None

        ledger.mark_submitted(token, attempt, staged_evidence_digest="digest-a")
        pending = ledger.pending_flushes(scope)
        assert len(pending) == 1
        assert pending[0].state == "uncertain"
        assert pending[0].staged_evidence_digest == "digest-a"
        ledger.close()

    def test_staged_evidence_digest_persists_and_blocks_restart_on_mismatch(self, tmp_path):
        scope = DestinationScope("hoglake:cat:ns:events", "uuid-1", "uuid-1", "events", stream_identity="stream-1")
        state = tmp_path / "state.db"
        ledger = RecoveryLedger(state)
        token = ledger.acquire(scope, "w1")
        ledger.record_delivery(token, "events", 0, 10, ["c1"])
        staged = StagedPlanCopy("events", 0, 10, 7, "s1", "c1")
        attempt = ledger.begin_flush(
            token,
            [("events", 0, 10, 10)],
            commit_key="11111111-1111-5111-8111-111111111111",
            planned_copies=[staged.projection],
            staged_plan=[staged],
            exact=True,
        )
        ledger.mark_submitted(token, attempt, staged_evidence_digest="digest-a")
        assert ledger.pending_flushes(scope)[0].staged_evidence_digest == "digest-a"
        ledger.close()

        sink = self._sink()
        sink._handle_needs_refresh = False
        sink._stream_identity = "stream-1"
        sink._client._request.return_value = {
            "operation_id": attempt.commit_key,
            "snapshot_id": 7,
            "schema_version": 1,
        }
        sink._catalog.snapshots.return_value = [MagicMock(snapshot_id=7, message="staged_evidence=digest-b")]
        with (
            patch("millpond.hoglake._namespace_handle", return_value=sink._probe_ns),
            pytest.raises(ReconciliationPending),
        ):
            RecoveryController.open(state, sink, "w2", reconcile_wait_s=0)
        restarted = RecoveryLedger(state)
        pending = restarted.pending_flushes(scope)
        assert len(pending) == 1
        assert pending[0].staged_evidence_digest == "digest-a"
        assert restarted.checkpoint_offsets(scope) == {("events", 0): 10}
        assert not restarted.is_committed(scope, "events", 0, 10)
        restarted.close()

    def test_reconcile_commit_refuses_missing_or_recreated_destination(self):
        from pyhoglake import NotFoundError

        sink = self._sink()
        scope = DestinationScope("hoglake:cat:ns:events", "uuid-1", "uuid-1", "events")
        attempt = MagicMock(commit_key="11111111-1111-5111-8111-111111111111")
        sink._client._request.return_value = {
            "operation_id": attempt.commit_key,
            "snapshot_id": 7,
            "schema_version": 1,
        }
        with patch("millpond.hoglake._namespace_handle", return_value=sink._probe_ns):
            sink._probe_client._request.return_value = {"table_uuid": "uuid-2"}
            assert sink.reconcile_commit(scope, attempt) == "unknown"
            sink._client._request.assert_not_called()
            sink._probe_client._request.side_effect = NotFoundError("missing")
            assert sink.reconcile_commit(scope, attempt) == "unknown"
            sink._client._request.assert_not_called()
        sink._table.info.assert_not_called()

    def test_reconcile_commit_fails_closed_without_capability_or_on_unknown(self):
        from pyhoglake import HoglakeError

        sink = self._sink(capabilities=())
        scope = DestinationScope("hoglake:cat:ns:events", "uuid-1", "uuid-1", "events")
        attempt = MagicMock(commit_key="11111111-1111-5111-8111-111111111111")
        assert sink.reconcile_commit(scope, attempt) == "unknown"
        sink._client._request.assert_not_called()

        sink = self._sink()
        sink._client._request.side_effect = HoglakeError("unavailable", status_code=503)
        with patch("millpond.hoglake._namespace_handle", return_value=sink._probe_ns):
            assert sink.reconcile_commit(scope, attempt) == "unknown"
        sink._table.info.assert_not_called()

    def test_row_exactness_problem_rejects_dropping_transforms(self):
        from types import SimpleNamespace

        from pyhoglake import Column

        sink = self._sink()
        assert sink.row_exactness_problem(pa.table({"a": [1]})) is None
        assert "zero-row" in sink.row_exactness_problem(pa.table({"a": pa.array([], type=pa.int64())}))
        assert "unwritable" in sink.row_exactness_problem(pa.table({"bad name": [1]}))
        sink._live_info = SimpleNamespace(
            object_prefix_field="team_id",
            columns=(Column(name="team_id", type="long", field_id=1, ordinal=0),),
        )
        assert sink.row_exactness_problem(pa.table({"team_id": [1, 2]})) is None
        assert "null placement" in sink.row_exactness_problem(pa.table({"team_id": [1, None]}))
        assert "unplaceable" in sink.row_exactness_problem(pa.table({"team_id": [-1]}))
        assert "missing from the batch" in sink.row_exactness_problem(pa.table({"other": [1]}))
        assert "unsupported batch type" in sink.row_exactness_problem(
            pa.table({"team_id": pa.array([1], type=pa.time32("s"))})
        )
        assert "cannot be aligned" in sink.row_exactness_problem(pa.table({"team_id": ["bad"]}))
        # A batch int64 against a live int32 is promoted before placement;
        # values that fit the widened range are placeable, negatives are not.
        sink._live_info = SimpleNamespace(
            object_prefix_field="team_id",
            columns=(Column(name="team_id", type="int", field_id=1, ordinal=0),),
        )
        assert sink.row_exactness_problem(pa.table({"team_id": pa.array([2**31], type=pa.int64())})) is None
        assert "unplaceable" in sink.row_exactness_problem(pa.table({"team_id": pa.array([-1], type=pa.int64())}))

    def test_receipt_operation_id_mismatch_is_unknown(self):
        sink = self._sink()
        scope = DestinationScope("hoglake:cat:ns:events", "uuid-1", "uuid-1", "events")
        attempt = MagicMock(commit_key="11111111-1111-5111-8111-111111111111")
        sink._client._request.return_value = {
            "operation_id": "22222222-2222-5222-8222-222222222222",
            "snapshot_id": 7,
            "schema_version": 1,
        }
        with patch("millpond.hoglake._namespace_handle", return_value=sink._probe_ns):
            assert sink.reconcile_commit(scope, attempt) == "unknown"
        sink._table.info.assert_not_called()

    @pytest.mark.parametrize(
        "receipt",
        [
            None,
            [],
            "committed",
            {},
            {"operation_id": None, "snapshot_id": 7, "schema_version": 1},
            {"operation_id": "11111111-1111-5111-8111-111111111111", "schema_version": 1},
            {"operation_id": "11111111-1111-5111-8111-111111111111", "snapshot_id": 7},
            {"operation_id": "11111111-1111-5111-8111-111111111111", "snapshot_id": "7", "schema_version": 1},
            {"operation_id": "11111111-1111-5111-8111-111111111111", "snapshot_id": True, "schema_version": 1},
            {"operation_id": "11111111-1111-5111-8111-111111111111", "snapshot_id": -1, "schema_version": 1},
            {"operation_id": "11111111-1111-5111-8111-111111111111", "snapshot_id": 7, "schema_version": None},
            {"operation_id": "11111111-1111-5111-8111-111111111111", "snapshot_id": 7, "schema_version": True},
        ],
    )
    def test_malformed_receipt_is_unknown(self, receipt):
        sink = self._sink()
        scope = DestinationScope("hoglake:cat:ns:events", "uuid-1", "uuid-1", "events")
        attempt = MagicMock(commit_key="11111111-1111-5111-8111-111111111111")
        sink._client._request.return_value = receipt
        with patch("millpond.hoglake._namespace_handle", return_value=sink._probe_ns):
            assert sink.reconcile_commit(scope, attempt) == "unknown"
        sink._table.info.assert_not_called()

    def test_write_rejects_prepared_payload_pinned_to_another_generation(self):
        from millpond.hoglake import HoglakeSink

        sink = object.__new__(HoglakeSink)
        sink._last_write_replayed = False
        sink._last_write_pre_submit = True
        sink._required_columns = frozenset()
        sink._required_column_types = {}
        sink._prepared = {"appends": [{"expected_table_uuid": "gen-1"}]}
        sink._prepared_offsets = (("events", 0, 10, 10),)
        sink._prepared_reused_key = None
        sink._prepared_sends = 0

        def commit(*, on_commit_submit=None, expected_table_uuid=None):
            if on_commit_submit is not None:
                on_commit_submit()
            sink._last_write_pre_submit = False
            return 3

        sink._commit_prepared = MagicMock(side_effect=commit)
        batch = pa.table({"a": [1]})
        with pytest.raises(DestinationChangedError, match="prepared payload targets"):
            sink.write(
                batch,
                kafka_offsets=(("events", 0, 10, 10),),
                expected_table_uuid="gen-2",
            )
        sink._commit_prepared.assert_not_called()
        assert (
            sink.write(
                batch,
                kafka_offsets=(("events", 0, 10, 10),),
                expected_table_uuid="gen-1",
            )
            == 3
        )
        sink._commit_prepared.assert_called_once_with(on_commit_submit=None, expected_table_uuid="gen-1")
        assert sink.last_write_was_pre_submit() is False

    def test_commit_key_matches_the_existing_flush_key(self):
        sink = self._sink()
        scope = DestinationScope("hoglake:cat:ns:events", "uuid-1", "uuid-1", "events")
        offsets = (("events", 0, 10, 20),)
        assert sink.commit_key(scope, offsets) == sink._flush_key("uuid-1", offsets)

    def test_recovery_commit_key_binds_the_publication_plan(self):
        sink = self._sink()
        scope = DestinationScope("hoglake:cat:ns:events", "uuid-1", "uuid-1", "events")
        offsets = (("events", 0, 10, 20),)
        plan_a = [PublishedCopy("events", 0, 10, "events:0:10")]
        plan_b = [PublishedCopy("events", 0, 10, "events:0:10"), PublishedCopy("events", 0, 11, "events:0:11")]
        key_a = sink.commit_key(scope, offsets, planned_copies=plan_a)
        key_b = sink.commit_key(scope, offsets, planned_copies=plan_b)
        assert key_a != sink._flush_key("uuid-1", offsets)
        assert key_a != key_b
        assert key_a == derive_commit_key(scope, offsets, planned_copies=plan_a)

    def test_recovery_commit_key_binds_ordered_copy_identities_per_offset(self):
        scope = _scope()
        ranges = (("events", 0, 0, 1),)
        ordered = [
            PublishedCopy("events", 0, 0, "copy-a"),
            PublishedCopy("events", 0, 1, "copy-b"),
        ]
        swapped = [
            PublishedCopy("events", 0, 0, "copy-b"),
            PublishedCopy("events", 0, 1, "copy-a"),
        ]
        key = derive_commit_key(scope, ranges, planned_copies=ordered)
        assert key != derive_commit_key(scope, ranges, planned_copies=swapped)
        assert commit_key_matches_plan(scope, ranges, ordered, key)
        assert not commit_key_matches_plan(scope, ranges, swapped, key)

    def test_commit_key_encoding_is_unambiguous_for_copy_ids_with_delimiters(self):
        scope = _scope()
        ranges = [("events", 0, 1, 2)]
        single = PublishedCopy("events", 0, 1, "a\ncopy:events:0:2:b")
        split = [PublishedCopy("events", 0, 1, "a"), PublishedCopy("events", 0, 2, "b")]
        # The old newline-delimited encoding aliases these two plans.
        assert _derive_legacy_commit_key(scope, ranges, planned_copies=[single]) == (
            _derive_legacy_commit_key(scope, ranges, planned_copies=split)
        )
        assert derive_commit_key(scope, ranges, planned_copies=[single]) != derive_commit_key(
            scope, ranges, planned_copies=split
        )

    def test_reserved_column_refusal_resets_outcome_flags_before_validation(self):
        from millpond.hoglake import HoglakeSink

        sink = object.__new__(HoglakeSink)
        sink._last_write_replayed = True
        sink._last_write_pre_submit = False
        sink._last_write_definitively_refused = True
        with pytest.raises(ValueError, match="Hoglake-reserved"):
            sink.write(pa.table({"_inserted_at": [1]}))
        assert sink.last_write_was_pre_submit() is True
        assert sink.last_write_was_definitive_refusal() is False
        assert sink.last_write_was_replay() is False

    def test_commit_prepared_calls_submit_hook_before_catalog_request(self):
        from millpond.hoglake import HoglakeSink

        sink = object.__new__(HoglakeSink)
        sink._prepared = {"appends": [{"files": []}]}
        sink._prepared_rows = 1
        sink._prepared_sends = 0
        sink._last_write_pre_submit = True
        sink._monotonic = lambda: 0.0
        sink._table = None
        sink._catalog = MagicMock()
        sink._catalog.commit_prepared.side_effect = RuntimeError("catalog down")
        seen = []

        def on_submit():
            seen.append(sink.last_write_was_pre_submit())

        with pytest.raises(RuntimeError, match="catalog down"):
            sink._commit_prepared(on_commit_submit=on_submit)
        assert seen == [True]
        assert sink.last_write_was_pre_submit() is False
        sink._catalog.commit_prepared.assert_called_once()

    def test_recovery_capability_must_be_advertised(self):
        from millpond.hoglake import HoglakeSinkError

        sink = self._sink(capabilities=())
        with pytest.raises(HoglakeSinkError, match="idempotent-append-v1"):
            sink.require_recovery_capabilities()
        self._sink().require_recovery_capabilities()

    def test_recovery_capability_probes_receipt_read_permission(self):
        from pyhoglake import HoglakeError, NotFoundError

        from millpond.hoglake import HoglakeSinkError

        sink = self._sink()
        sink._client._request.side_effect = HoglakeError("forbidden", status_code=403)
        with pytest.raises(HoglakeSinkError, match="commit-receipt read permission"):
            sink.require_recovery_capabilities()
        allowed = self._sink()
        allowed._client._request.side_effect = NotFoundError("missing")
        allowed.require_recovery_capabilities()


class TestRecoveryMessagePosition:
    def _msg(self, topic, partition, offset):
        msg = MagicMock()
        msg.topic.return_value = topic
        msg.partition.return_value = partition
        msg.offset.return_value = offset
        return msg

    def test_gap_records_source_confirmed_sparse_range(self):
        recovery = MagicMock()
        expected = {("events", 0): 10}
        assert _recovery_message_position(recovery, self._msg("events", 0, 13), expected) is True
        recovery.record_sparse_range.assert_called_once_with(
            "events", 0, first_offset=10, last_offset=12, source_confirmed=True
        )
        assert expected == {("events", 0): 14}

    def test_gap_spans_can_be_collected_for_one_poll_batch(self):
        recovery = MagicMock()
        expected = {("events", 0): 10}
        spans = []
        assert _recovery_message_position(recovery, self._msg("events", 0, 13), expected, sparse_spans=spans) is True
        assert spans == [("events", 0, 10, 12)]
        recovery.record_sparse_range.assert_not_called()
        assert expected == {("events", 0): 14}

    def test_contiguous_position_records_no_sparse(self):
        recovery = MagicMock()
        expected = {("events", 0): 10}
        assert _recovery_message_position(recovery, self._msg("events", 0, 10), expected) is False
        recovery.record_sparse_range.assert_not_called()
        assert expected == {("events", 0): 11}

    def test_backwards_duplicate_and_unknown_start_fail_closed(self):
        recovery = MagicMock()
        expected = {("events", 0): 10}
        with pytest.raises(UnsupportedRecoveryTransformError, match="behind validated position"):
            _recovery_message_position(recovery, self._msg("events", 0, 9), expected)
        with pytest.raises(UnsupportedRecoveryTransformError, match="without a validated start"):
            _recovery_message_position(recovery, self._msg("events", 1, 10), expected)
        with pytest.raises(UnsupportedRecoveryTransformError, match="invalid offset"):
            _recovery_message_position(recovery, self._msg("events", 0, -1), expected)
        assert expected == {("events", 0): 10}


class TestRecoveryPartitionEOF:
    def _msg(self, topic, partition, offset):
        msg = MagicMock()
        msg.topic.return_value = topic
        msg.partition.return_value = partition
        msg.offset.return_value = offset
        return msg

    def test_eof_confirms_sparse_tail_and_advances_idle_checkpoint(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        ctrl.ensure_bound(sink)
        ctrl.record_delivery("events", 0, 10)
        copy = _copy("events", 0, 10)
        key = derive_commit_key(scope, [("events", 0, 10, 10)], planned_copies=[copy])
        attempt = ctrl.begin_flush([("events", 0, 10, 10)], commit_key=key, planned_copies=[copy], exact=True)
        ctrl.mark_submitted(attempt)
        ctrl.commit_flush(attempt, published_copies=[copy])
        ctrl.record_fetch_positions("events", 0, start_offset=10, next_position=12)
        assert ctrl.advance_checkpoint("events", 0) == 11

        expected = {("events", 0): 11}
        sparse_spans = []
        assert _recovery_partition_eof(
            ctrl,
            self._msg("events", 0, 12),
            expected,
            sparse_spans=sparse_spans,
        )
        assert sparse_spans == [("events", 0, 11, 11)]
        assert expected == {("events", 0): 12}
        ctrl.record_sparse_ranges(sparse_spans, source_confirmed=True)

        kafka = _FakeKafka([], [])
        committed = _commit_sparse_progress(ctrl, kafka, {("events", 0)}, {})
        assert [(tp.topic, tp.partition, tp.offset) for tp in committed] == [("events", 0, 12)]
        assert ctrl.checkpoint("events", 0).committed_offset == 12
        assert len(kafka.commits) == 1
        assert [(tp.topic, tp.partition, tp.offset) for tp in kafka.commits[0][0]] == [("events", 0, 12)]
        ctrl.close()

    def test_eof_validates_position_and_does_not_record_equal_tail(self):
        recovery = MagicMock()
        expected = {("events", 0): 11}
        assert not _recovery_partition_eof(recovery, self._msg("events", 0, 11), expected)
        recovery.record_sparse_range.assert_not_called()
        assert not _recovery_partition_eof(recovery, self._msg("events", 0, 10), expected)
        with pytest.raises(UnsupportedRecoveryTransformError, match="without a validated start"):
            _recovery_partition_eof(recovery, self._msg("events", 1, 12), expected)
        with pytest.raises(UnsupportedRecoveryTransformError, match="invalid partition EOF"):
            _recovery_partition_eof(recovery, self._msg("events", 0, -1), expected)
        assert expected == {("events", 0): 11}


class TestMainFlushRecoveryPath:
    def _cfg(self):
        cfg = MagicMock()
        cfg.destination = "hoglake"
        cfg.table_label = "events"
        cfg.sort_by = None
        cfg.filter_keep_field = None
        cfg.filter_drop_field = None
        return cfg

    def test_plain_recovery_batch_with_copy_id_column_uses_ordinary_path(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        kafka = MagicMock()
        table = pa.table(
            {
                "team_id": [7],
                "source_id": ["source-1"],
                "copy_id": ["copy-1"],
                "event": ["pageview"],
            }
        )
        with patch("millpond.main.time"), patch("millpond.main.server"), patch("millpond.main.metrics"):
            _flush(
                sink,
                self._cfg(),
                kafka,
                table,
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10)],
            )
        assert len(sink.writes) == 1
        assert "commit_plan" not in sink.writes[0][1]
        assert ctrl.checkpoint("events", 0).committed_offset == 11
        assert ledger.is_committed(scope, "events", 0, 10)
        ctrl.close()

    def test_flush_rejects_commit_key_not_bound_to_planned_copies(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")

        class BadKeySink(_FakeSink):
            def commit_key(self, scope, kafka_offsets, planned_copies=None):
                return "not-bound-to-plan"

        sink = BadKeySink(scope)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        kafka = MagicMock()
        table = pa.table({"a": [1]})
        with (
            patch("millpond.main.time"),
            patch("millpond.main.server"),
            patch("millpond.main.metrics"),
            pytest.raises(UnsupportedRecoveryTransformError, match="commit key does not bind"),
        ):
            _flush(
                sink,
                self._cfg(),
                kafka,
                table,
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10)],
            )
        assert sink.writes == []
        assert ledger.pending_flushes(scope) == []
        kafka.commit.assert_not_called()
        ctrl.close()

    def _run_main_loop(self, monkeypatch, sink, kafka):
        from millpond import main as main_module

        cfg = MagicMock()
        for key, value in {
            "recovery_state_path": "/tmp/millpond-main-loop-test.db",
            "replica_count": 1,
            "destination": "hoglake",
            "topic": "events",
            "table_label": "events",
            "broker_source": "test",
            "http_port": 0,
            "posthog_project_token": None,
            "flush_interval_s": 3600.0,
            "flush_size": 1,
            "consume_batch_size": 100,
            "auto_offset_reset": "earliest",
            "sort_by": None,
            "typed_columns": None,
            "column_defaults": None,
            "filter_keep_field": None,
            "filter_drop_field": None,
            "ordinal": 0,
        }.items():
            setattr(cfg, key, value)
        consumer = MagicMock()
        consumer.create.return_value = kafka
        consumer.make_admin_client.return_value = MagicMock()
        consumer.resolve_stream_identity.return_value = "stream-test"
        monkeypatch.setattr(main_module, "config", MagicMock(load=MagicMock(return_value=cfg)))
        monkeypatch.setattr(main_module, "metrics", MagicMock())
        monkeypatch.setattr(main_module, "logging_config", MagicMock())
        monkeypatch.setattr(main_module, "server", MagicMock())
        monkeypatch.setattr(main_module, "consumer", consumer)
        monkeypatch.setattr(main_module, "backpressure", MagicMock())
        monkeypatch.setattr(main_module, "include_values", MagicMock())
        monkeypatch.setattr(main_module.sink_mod, "make_sink", lambda cfg, **kwargs: sink)
        monkeypatch.setattr(main_module, "_seed_recovery_checkpoints", lambda *args: {("events", 0): 10})
        monkeypatch.setattr(main_module, "_verify_recovery_stream_identity", lambda *args: None)
        monkeypatch.setattr(main_module, "_update_lag_metrics", lambda *args, **kwargs: None)
        monkeypatch.setattr(main_module.signal, "signal", lambda *args: None)
        real_open = main_module.recovery_mod.RecoveryController.open

        def open_recovery(_state_path, sink_arg, owner_id, **kwargs):
            return real_open(":memory:", sink_arg, owner_id, reconcile_wait_s=0, **kwargs)

        monkeypatch.setattr(main_module.recovery_mod.RecoveryController, "open", open_recovery)
        return main_module

    def test_flush_preserves_durable_uncertainty_across_hold_retry(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope, write_error=RuntimeError("definitive refusal"), definitive_refusal=True)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        bound_scope = ctrl.ensure_bound(sink)
        kafka = MagicMock()
        table = pa.table({"a": [1]})
        ranges = (("events", 0, 10, 10),)
        planned = [_copy("events", 0, 10)]
        key = sink.commit_key(bound_scope, ranges, planned_copies=planned)
        ctrl.record_delivery("events", 0, 10)
        attempt = ctrl.begin_flush(ranges, commit_key=key, planned_copies=planned, exact=True)
        ctrl.mark_submitted(attempt)
        with (
            patch("millpond.main.time"),
            patch("millpond.main.server"),
            patch("millpond.main.metrics"),
            pytest.raises(RuntimeError, match="definitive refusal"),
        ):
            _flush(
                sink,
                self._cfg(),
                kafka,
                table,
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10)],
            )
        pending = ledger.pending_flushes(scope)
        assert [item.flush_id for item in pending] == [attempt.flush_id]
        assert pending[0].state == "uncertain"
        kafka.commit.assert_not_called()
        ctrl.close()

    def test_flush_aborts_pending_attempt_on_pre_submit_failure(self, tmp_path):
        from millpond.sink import FlushHeld

        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope, write_error=FlushHeld("hold"))
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        kafka = MagicMock()
        table = pa.table({"a": [1]})
        with (
            patch("millpond.main.time"),
            patch("millpond.main.server"),
            patch("millpond.main.metrics"),
            pytest.raises(FlushHeld),
        ):
            _flush(
                sink,
                self._cfg(),
                kafka,
                table,
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10)],
            )
        assert ledger.pending_flushes(scope) == []
        # The same range can be retried after the pre-submit failure.
        retry = ctrl.begin_flush([("events", 0, 10, 10)], planned_copies=[_copy("events", 0, 10)], exact=True)
        assert retry.state == "preparing"
        ctrl.close()

    def test_staged_pre_send_failure_aborts_and_retries_with_changed_digest(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeStagedRecoverySink(
            scope,
            [("pre_send", "digest-a"), ("success", "digest-b")],
            attempts=2,
        )
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        kafka = MagicMock()
        captured = _capture_flush_rows_before_checkpoint_advance(ctrl, ledger)
        with patch("millpond.main.time"), patch("millpond.main.server"), patch("millpond.main.metrics"):
            _flush(
                sink,
                self._cfg(),
                kafka,
                _staged_recovery_table(),
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10, "c1")],
            )
        assert len(sink.write_calls) == 2
        assert ctrl.checkpoint("events", 0).committed_offset == 11
        assert captured == [[("committed", "digest-b")]]
        ctrl.close()

    def test_staged_pre_send_failure_leaves_no_pending_for_restart_retry(self, tmp_path):
        scope = _scope()
        path = tmp_path / "state.db"
        ledger = RecoveryLedger(path)
        sink = _FakeStagedRecoverySink(scope, [("pre_send", "digest-a")], attempts=1)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        with (
            patch("millpond.main.time"),
            patch("millpond.main.server"),
            patch("millpond.main.metrics"),
            pytest.raises(httpx.ConnectError),
        ):
            _flush(
                sink,
                self._cfg(),
                MagicMock(),
                _staged_recovery_table(),
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10, "c1")],
            )
        assert ledger.pending_flushes(scope) == []
        ctrl.close()

        restarted_sink = _FakeStagedRecoverySink(scope, [("success", "digest-b")], attempts=1)
        restarted = RecoveryController.open(path, restarted_sink, "w2", reconcile_wait_s=0)
        assert restarted_sink.reconcile_calls == []
        captured = _capture_flush_rows_before_checkpoint_advance(restarted, restarted.ledger)
        with patch("millpond.main.time"), patch("millpond.main.server"), patch("millpond.main.metrics"):
            _flush(
                restarted_sink,
                self._cfg(),
                MagicMock(),
                _staged_recovery_table(),
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=restarted,
                pending_deliveries=[("events", 0, 10, "c1")],
            )
        assert restarted.checkpoint("events", 0).committed_offset == 11
        assert captured == [[("committed", "digest-b")]]
        restarted.close()

    def test_staged_ambiguous_send_then_pre_send_failure_keeps_uncertainty_across_restart(self, tmp_path):
        scope = _scope()
        path = tmp_path / "state.db"
        ledger = RecoveryLedger(path)
        sink = _FakeStagedRecoverySink(
            scope,
            [("ambiguous", "digest-a"), ("pre_send", "digest-b")],
            attempts=2,
        )
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        with (
            patch("millpond.main.time"),
            patch("millpond.main.server"),
            patch("millpond.main.metrics"),
            pytest.raises(httpx.ConnectError),
        ):
            _flush(
                sink,
                self._cfg(),
                MagicMock(),
                _staged_recovery_table(),
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10, "c1")],
            )
        assert len(sink.write_calls) == 2
        pending = ledger.pending_flushes(scope)
        assert len(pending) == 1
        assert pending[0].state == "uncertain"
        assert pending[0].staged_evidence_digest == "digest-a"
        ctrl.close()

        restarted_sink = _FakeStagedRecoverySink(scope, [], reconcile_outcomes=["unknown"])
        with pytest.raises(ReconciliationPending):
            RecoveryController.open(path, restarted_sink, "w2", reconcile_wait_s=0)
        assert len(restarted_sink.reconcile_calls) == 1
        reopened = RecoveryLedger(path)
        pending = reopened.pending_flushes(scope)
        assert len(pending) == 1
        assert pending[0].state == "uncertain"
        assert pending[0].staged_evidence_digest == "digest-a"
        reopened.close()

    def test_staged_replay_records_verified_digest_for_new_attempt(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeStagedRecoverySink(scope, [("replay", "verified-full-digest")], attempts=1)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        captured = _capture_flush_rows_before_checkpoint_advance(ctrl, ledger)
        with patch("millpond.main.time"), patch("millpond.main.server"), patch("millpond.main.metrics"):
            _flush(
                sink,
                self._cfg(),
                MagicMock(),
                _staged_recovery_table(),
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10, "c1")],
            )
        assert ctrl.checkpoint("events", 0).committed_offset == 11
        assert captured == [[("committed", "verified-full-digest")]]
        ctrl.close()

    def test_staged_replay_without_verified_digest_never_records_digestless_uncertain(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeStagedRecoverySink(scope, [("replay", None)], attempts=1)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        with (
            patch("millpond.main.time"),
            patch("millpond.main.server"),
            patch("millpond.main.metrics"),
            pytest.raises(UnsupportedRecoveryTransformError, match="no verified evidence digest"),
        ):
            _flush(
                sink,
                self._cfg(),
                MagicMock(),
                _staged_recovery_table(),
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10, "c1")],
            )
        pending = ledger.pending_flushes(scope)
        assert len(pending) == 1
        assert pending[0].state == "preparing"
        assert pending[0].staged_evidence_digest is None
        assert (
            ledger._conn.execute(
                "SELECT count(*) FROM flushes WHERE state = 'uncertain' AND staged_evidence_digest IS NULL"
            ).fetchone()[0]
            == 0
        )
        ctrl.close()

    def test_staged_replay_preserves_existing_uncertain_attempt_digest(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeStagedRecoverySink(
            scope,
            [("ambiguous", "digest-a"), ("replay", "subset-digest-b")],
            attempts=1,
        )
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        with (
            patch("millpond.main.time"),
            patch("millpond.main.server"),
            patch("millpond.main.metrics"),
            pytest.raises(httpx.ReadTimeout),
        ):
            _flush(
                sink,
                self._cfg(),
                MagicMock(),
                _staged_recovery_table(),
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10, "c1")],
            )
        pending = ledger.pending_flushes(scope)
        assert len(pending) == 1 and pending[0].staged_evidence_digest == "digest-a"
        captured = _capture_flush_rows_before_checkpoint_advance(ctrl, ledger)

        with patch("millpond.main.time"), patch("millpond.main.server"), patch("millpond.main.metrics"):
            _flush(
                sink,
                self._cfg(),
                MagicMock(),
                _staged_recovery_table(),
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10, "c1")],
            )
        assert len(sink.write_calls) == 2
        assert ctrl.checkpoint("events", 0).committed_offset == 11
        assert captured == [[("committed", "digest-a")]]
        ctrl.close()

    def test_flush_aborts_hold_after_prior_submitted_write_despite_stale_flag(self, tmp_path):
        from millpond.sink import FlushHeld

        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        kafka = MagicMock()
        table = pa.table({"a": [1]})
        with patch("millpond.main.time"), patch("millpond.main.server"), patch("millpond.main.metrics"):
            _flush(
                sink,
                self._cfg(),
                kafka,
                table,
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10)],
            )
        assert ctrl.checkpoint("events", 0).committed_offset == 11

        # A held flush never submits anything, even if the sink still
        # exposes the previous successful write's submitted flag.
        def hold_after_success(batch, **kwargs):
            assert sink.pre_submit is False
            raise FlushHeld("hold")

        sink.write = hold_after_success
        with (
            patch("millpond.main.time"),
            patch("millpond.main.server"),
            patch("millpond.main.metrics"),
            pytest.raises(FlushHeld),
        ):
            _flush(
                sink,
                self._cfg(),
                kafka,
                table,
                10,
                1,
                {("events", 0): (11, 11)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 11)],
            )
        assert ledger.pending_flushes(scope) == []
        assert ctrl.checkpoint("events", 0).committed_offset == 11
        ctrl.close()

    def test_retryable_definitive_refusal_resolves_before_next_submit_and_restart(self, tmp_path):
        scope = _scope()
        path = tmp_path / "state.db"
        ledger = RecoveryLedger(path)
        sink = _FakeSink(scope)

        class Refused(RuntimeError):
            pass

        class SimulatedCrash(BaseException):
            pass

        calls = 0

        def write(batch, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                sink.pre_submit = False
                on_submit = kwargs.get("on_commit_submit")
                if on_submit is not None:
                    on_submit()
                sink.definitive_refusal = True
                raise Refused("retryable refusal")
            raise SimulatedCrash()

        sink.write = write
        sink.is_retryable = lambda exc: isinstance(exc, Refused)
        sink.write_retry_budget = lambda: (2, 0.0)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        kafka = MagicMock()
        with (
            patch("millpond.main.time"),
            patch("millpond.main.server"),
            patch("millpond.main.metrics"),
            pytest.raises(SimulatedCrash),
        ):
            _flush(
                sink,
                self._cfg(),
                kafka,
                pa.table({"a": [1]}),
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10)],
            )
        assert calls == 2
        pending = ledger.pending_flushes(scope)
        assert len(pending) == 1
        assert pending[0].state == "preparing"
        ctrl.close()

        sink2 = _FakeSink(scope, outcomes=["committed"])
        ctrl2 = RecoveryController.open(path, sink2, "w2", reconcile_wait_s=0)
        assert sink2.reconcile_calls == []
        assert ctrl2.ledger.pending_flushes(scope) == []
        with (
            patch("millpond.main.time"),
            patch("millpond.main.server"),
            patch("millpond.main.metrics"),
        ):
            _flush(
                sink2,
                self._cfg(),
                MagicMock(),
                pa.table({"a": [1]}),
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl2,
                pending_deliveries=[("events", 0, 10)],
            )
        assert ctrl2.checkpoint("events", 0).committed_offset == 11
        ctrl2.close()

    def test_flush_aborts_pending_attempt_on_definitive_refusal(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope)

        class Refused(RuntimeError):
            pass

        def refuse(batch, **kwargs):
            sink.pre_submit = False
            on_submit = kwargs.get("on_commit_submit")
            if on_submit is not None:
                on_submit()
            sink.definitive_refusal = True
            raise Refused("server rejected the commit")

        original_write = sink.write
        sink.write = refuse
        sink.is_retryable = lambda exc: False
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        kafka = MagicMock()
        with (
            patch("millpond.main.time"),
            patch("millpond.main.server"),
            patch("millpond.main.metrics"),
            pytest.raises(Refused),
        ):
            _flush(
                sink,
                self._cfg(),
                kafka,
                pa.table({"a": [1]}),
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10)],
            )
        assert ledger.pending_flushes(scope) == []
        # Once the server-side refusal is fixed the aborted range can be
        # retried instead of waiting forever on a receipt that cannot exist.
        sink.write = original_write
        sink.definitive_refusal = False
        with (
            patch("millpond.main.time"),
            patch("millpond.main.server"),
            patch("millpond.main.metrics"),
        ):
            _flush(
                sink,
                self._cfg(),
                kafka,
                pa.table({"a": [1]}),
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10)],
            )
        assert ctrl.checkpoint("events", 0).committed_offset == 11
        ctrl.close()

    def test_flush_aborts_after_definitive_refusal_then_pre_submit_hold(self, tmp_path):
        from millpond.sink import FlushHeld

        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope)

        class Refused(RuntimeError):
            pass

        calls = 0

        def write(batch, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                sink.pre_submit = False
                on_submit = kwargs.get("on_commit_submit")
                if on_submit is not None:
                    on_submit()
                sink.definitive_refusal = True
                raise Refused("retryable refusal")
            sink.pre_submit = True
            sink.definitive_refusal = False
            raise FlushHeld("source receipt held")

        sink.write = write
        sink.is_retryable = lambda exc: isinstance(exc, Refused)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        kafka = MagicMock()
        with (
            patch("millpond.main.time"),
            patch("millpond.main.server"),
            patch("millpond.main.metrics"),
            pytest.raises(FlushHeld),
        ):
            _flush(
                sink,
                self._cfg(),
                kafka,
                pa.table({"a": [1]}),
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10)],
            )
        assert calls == 2
        assert ledger.pending_flushes(scope) == []
        retry = ctrl.begin_flush([("events", 0, 10, 10)], planned_copies=[_copy("events", 0, 10)], exact=True)
        assert retry.state == "preparing"
        ctrl.close()

    def test_flush_keeps_pending_after_ambiguous_submission_then_pre_submit_hold(self, tmp_path):
        from millpond.sink import FlushHeld

        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope)

        class LostResponse(RuntimeError):
            pass

        calls = 0

        def write(batch, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                sink.pre_submit = False
                on_submit = kwargs.get("on_commit_submit")
                if on_submit is not None:
                    on_submit()
                sink.definitive_refusal = False
                raise LostResponse("commit response lost")
            sink.pre_submit = True
            sink.definitive_refusal = False
            raise FlushHeld("source receipt held")

        sink.write = write
        sink.is_retryable = lambda exc: isinstance(exc, LostResponse)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        kafka = MagicMock()
        with (
            patch("millpond.main.time"),
            patch("millpond.main.server"),
            patch("millpond.main.metrics"),
            pytest.raises(FlushHeld),
        ):
            _flush(
                sink,
                self._cfg(),
                kafka,
                pa.table({"a": [1]}),
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10)],
            )
        assert calls == 2
        pending = ledger.pending_flushes(scope)
        assert len(pending) == 1 and pending[0].state == "uncertain"
        ctrl.close()

    def test_flush_keeps_attempt_pending_when_retry_refused_after_uncertain_submission(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope)

        class LostResponse(RuntimeError):
            pass

        class Refused(RuntimeError):
            pass

        calls = 0

        def write(batch, **kwargs):
            nonlocal calls
            calls += 1
            sink.pre_submit = False
            on_submit = kwargs.get("on_commit_submit")
            if on_submit is not None:
                on_submit()
            if calls == 1:
                sink.definitive_refusal = False
                raise LostResponse("commit response lost")
            sink.definitive_refusal = True
            raise Refused("retry refused")

        sink.write = write
        sink.is_retryable = lambda exc: isinstance(exc, LostResponse)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        kafka = MagicMock()
        with (
            patch("millpond.main.time"),
            patch("millpond.main.server"),
            patch("millpond.main.metrics"),
            pytest.raises(Refused),
        ):
            _flush(
                sink,
                self._cfg(),
                kafka,
                pa.table({"a": [1]}),
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10)],
            )
        assert calls == 2
        assert len(sink.reconcile_calls) == 1
        pending = ledger.pending_flushes(scope)
        assert len(pending) == 1 and pending[0].state == "uncertain"
        ctrl.close()

    def test_flush_stops_rebuild_after_ambiguous_send_then_refusal_without_receipt(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope, outcomes=["unknown"])

        class LostResponse(RuntimeError):
            pass

        class Refused(RuntimeError):
            pass

        calls = 0

        def write(batch, **kwargs):
            nonlocal calls
            calls += 1
            sink.pre_submit = False
            on_submit = kwargs.get("on_commit_submit")
            if on_submit is not None:
                on_submit()
            if calls == 1:
                sink.definitive_refusal = False
                raise LostResponse("commit response lost")
            sink.definitive_refusal = True
            raise Refused("retry refused")

        sink.write = write
        sink.is_retryable = lambda exc: isinstance(exc, (LostResponse, Refused))
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        kafka = MagicMock()
        with (
            patch("millpond.main.time"),
            patch("millpond.main.server"),
            patch("millpond.main.metrics"),
            pytest.raises(Refused) as excinfo,
        ):
            _flush(
                sink,
                self._cfg(),
                kafka,
                pa.table({"a": [1]}),
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10)],
            )
        # The retry loop would have had another attempt, but rebuilding after
        # the refusal could publish the range twice. Only receipt lookup runs.
        assert calls == 2
        assert len(sink.reconcile_calls) == 1
        kafka.commit.assert_not_called()
        pending = ledger.pending_flushes(scope)
        assert len(pending) == 1 and pending[0].state == "uncertain"
        from millpond.main import _final_flush_decision, _is_permanent_write_failure

        assert _is_permanent_write_failure(excinfo.value)
        assert _final_flush_decision(1, excinfo.value, started=True) == "skip"
        ctrl.close()

    def test_main_final_flush_does_not_rebuild_after_ambiguous_410_and_missing_receipt(self, monkeypatch):
        from millpond import main as main_module

        scope = _scope()
        scope = DestinationScope(
            scope.catalog,
            scope.table_id,
            scope.generation,
            scope.stream,
            stream_identity="stream-test",
        )

        class LostResponse(RuntimeError):
            pass

        class Gone410(RuntimeError):
            pass

        class _Message:
            def error(self):
                return None

            def topic(self):
                return "events"

            def partition(self):
                return 0

            def offset(self):
                return 10

            def value(self):
                return b'{"a": 1}'

        class _Kafka:
            def __init__(self):
                self.messages = [_Message()]
                self.commits = []

            def consume(self, num_messages, timeout):
                return [self.messages.pop(0)] if self.messages else []

            def assignment(self):
                return []

            def position(self, tps):
                return []

            def pause(self, tps):
                pass

            def resume(self, tps):
                pass

            def seek(self, tp):
                pass

            def commit(self, *, offsets, asynchronous):
                self.commits.append((offsets, asynchronous))

            def close(self):
                pass

        class _Sink:
            def __init__(self):
                self.write_calls = 0
                self.reconcile_calls = []
                self.pre_submit = True
                self.definitive_refusal = False

            def destination_scope(self):
                return scope

            def resolve_recovery_scope(self, batch_schema=None):
                return scope

            def commit_key(self, scope, kafka_offsets, planned_copies=None):
                return derive_commit_key(scope, kafka_offsets, planned_copies=planned_copies)

            def row_exactness_problem(self, batch):
                return None

            def write(self, batch, **kwargs):
                self.write_calls += 1
                self.pre_submit = False
                self.definitive_refusal = False
                on_submit = kwargs.get("on_commit_submit")
                if on_submit is not None:
                    on_submit()
                if self.write_calls == 1:
                    raise LostResponse("commit response lost")
                self.definitive_refusal = True
                raise Gone410("read snapshot expired")

            def reconcile_commit(self, scope, attempt):
                self.reconcile_calls.append(attempt)
                return "unknown"

            def reset_caches(self):
                pass

            def close(self):
                pass

            def last_write_was_pre_submit(self):
                return self.pre_submit

            def last_write_was_definitive_refusal(self):
                return self.definitive_refusal

            def last_write_was_replay(self):
                return False

            def is_retryable(self, exc):
                return isinstance(exc, (LostResponse, Gone410))

        sink = _Sink()
        kafka = _Kafka()
        cfg = MagicMock()
        for key, value in {
            "recovery_state_path": "/tmp/millpond-main-loop-test.db",
            "replica_count": 1,
            "destination": "hoglake",
            "topic": "events",
            "table_label": "events",
            "broker_source": "test",
            "http_port": 0,
            "posthog_project_token": None,
            "flush_interval_s": 3600.0,
            "flush_size": 1,
            "consume_batch_size": 100,
            "auto_offset_reset": "earliest",
            "sort_by": None,
            "typed_columns": None,
            "column_defaults": None,
            "filter_keep_field": None,
            "filter_drop_field": None,
            "ordinal": 0,
        }.items():
            setattr(cfg, key, value)
        consumer = MagicMock()
        consumer.create.return_value = kafka
        consumer.make_admin_client.return_value = MagicMock()
        consumer.resolve_stream_identity.return_value = "stream-test"
        monkeypatch.setattr(main_module, "config", MagicMock(load=MagicMock(return_value=cfg)))
        monkeypatch.setattr(main_module, "metrics", MagicMock())
        monkeypatch.setattr(main_module, "logging_config", MagicMock())
        monkeypatch.setattr(main_module, "server", MagicMock())
        monkeypatch.setattr(main_module, "consumer", consumer)
        monkeypatch.setattr(main_module, "backpressure", MagicMock())
        monkeypatch.setattr(main_module, "include_values", MagicMock())
        monkeypatch.setattr(main_module.sink_mod, "make_sink", lambda cfg, **kwargs: sink)
        monkeypatch.setattr(main_module, "_seed_recovery_checkpoints", lambda *args: {("events", 0): 10})
        monkeypatch.setattr(main_module, "_verify_recovery_stream_identity", lambda *args: None)
        monkeypatch.setattr(main_module, "_update_lag_metrics", lambda *args, **kwargs: None)
        monkeypatch.setattr(main_module.signal, "signal", lambda *args: None)
        real_open = main_module.recovery_mod.RecoveryController.open

        def open_recovery(_state_path, sink_arg, owner_id, **kwargs):
            return real_open(":memory:", sink_arg, owner_id, reconcile_wait_s=0, **kwargs)

        monkeypatch.setattr(main_module.recovery_mod.RecoveryController, "open", open_recovery)

        with pytest.raises(Gone410):
            main_module.main()

        assert sink.write_calls == 2
        assert len(sink.reconcile_calls) == 1
        assert kafka.commits == []

    def test_main_final_flush_does_not_reappend_after_ledger_finalization_failure(self, monkeypatch):
        scope = _scope()
        scope = DestinationScope(
            scope.catalog,
            scope.table_id,
            scope.generation,
            scope.stream,
            stream_identity="stream-test",
        )

        class LedgerFailure(RuntimeError):
            pass

        class _Message:
            def error(self):
                return None

            def topic(self):
                return "events"

            def partition(self):
                return 0

            def offset(self):
                return 10

            def value(self):
                return b'{"a": 1}'

        class _Kafka:
            def __init__(self):
                self.messages = [_Message()]
                self.commits = []

            def consume(self, num_messages, timeout):
                return [self.messages.pop(0)] if self.messages else []

            def assignment(self):
                return []

            def position(self, tps):
                return []

            def pause(self, tps):
                pass

            def resume(self, tps):
                pass

            def seek(self, tp):
                pass

            def commit(self, *, offsets, asynchronous):
                self.commits.append((offsets, asynchronous))

            def close(self):
                pass

        class _Sink:
            def __init__(self):
                self.write_calls = 0
                self.pre_submit = True

            def destination_scope(self):
                return scope

            def resolve_recovery_scope(self, batch_schema=None):
                return scope

            def commit_key(self, scope, kafka_offsets, planned_copies=None):
                return derive_commit_key(scope, kafka_offsets, planned_copies=planned_copies)

            def row_exactness_problem(self, batch):
                return None

            def write(self, batch, **kwargs):
                self.write_calls += 1
                self.pre_submit = False
                on_submit = kwargs.get("on_commit_submit")
                if on_submit is not None:
                    on_submit()
                return len(batch)

            def reset_caches(self):
                pass

            def close(self):
                pass

            def last_write_was_pre_submit(self):
                return self.pre_submit

            def last_write_was_definitive_refusal(self):
                return False

            def last_write_was_replay(self):
                return False

        sink = _Sink()
        kafka = _Kafka()
        main_module = self._run_main_loop(monkeypatch, sink, kafka)

        def fail_commit_flush(self, attempt, **kwargs):
            raise LedgerFailure("ledger write failed")

        monkeypatch.setattr(main_module.recovery_mod.RecoveryController, "commit_flush", fail_commit_flush)

        with pytest.raises(LedgerFailure):
            main_module.main()

        assert sink.write_calls == 1
        assert kafka.commits == []

    def test_retry_flush_does_not_reinsert_checkpoint_pruned_deliveries(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        ctrl.ensure_bound(sink)
        ctrl.record_delivery("events", 0, 10)
        planned = [_copy("events", 0, 10)]
        ranges = [("events", 0, 10, 10)]
        key = sink.commit_key(scope, ranges, planned_copies=planned)
        attempt = ctrl.begin_flush(ranges, commit_key=key, planned_copies=planned, exact=True)
        ctrl.mark_submitted(attempt)
        ctrl.commit_flush(attempt, published_copies=planned)
        ctrl.advance_checkpoints([("events", 0)])
        assert ledger._conn.execute("SELECT count(*) FROM deliveries").fetchone()[0] == 0

        with (
            patch("millpond.main.time"),
            patch("millpond.main.server"),
            patch("millpond.main.metrics"),
            pytest.raises((AlreadyCommittedError, OverlappingCommittedRangeError)),
        ):
            _flush(
                sink,
                self._cfg(),
                MagicMock(),
                pa.table({"a": [1]}),
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10)],
            )
        assert ledger._conn.execute("SELECT count(*) FROM deliveries").fetchone()[0] == 0
        ctrl.close()

    def test_flush_credits_committed_receipt_after_ambiguous_send_then_refusal(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope, outcomes=["committed"])

        class LostResponse(RuntimeError):
            pass

        class Refused(RuntimeError):
            pass

        calls = 0

        def write(batch, **kwargs):
            nonlocal calls
            calls += 1
            sink.pre_submit = False
            on_submit = kwargs.get("on_commit_submit")
            if on_submit is not None:
                on_submit()
            if calls == 1:
                sink.definitive_refusal = False
                raise LostResponse("commit response lost")
            sink.definitive_refusal = True
            raise Refused("retry refused")

        sink.write = write
        sink.is_retryable = lambda exc: isinstance(exc, (LostResponse, Refused))
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        kafka = MagicMock()
        with patch("millpond.main.time"), patch("millpond.main.server"), patch("millpond.main.metrics"):
            _flush(
                sink,
                self._cfg(),
                kafka,
                pa.table({"a": [1]}),
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10)],
            )
        assert calls == 2
        assert len(sink.reconcile_calls) == 1
        assert ctrl.checkpoint("events", 0).committed_offset == 11
        assert ledger.pending_flushes(scope) == []
        committed = kafka.commit.call_args.kwargs["offsets"]
        assert [(tp.topic, tp.partition, tp.offset) for tp in committed] == [("events", 0, 11)]
        ctrl.close()

    @pytest.mark.parametrize("budget", ["permanent", "final", "deadline"])
    def test_definitive_refusal_opens_replacement_only_when_retry_runs(self, tmp_path, budget):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope)

        class Refused(RuntimeError):
            pass

        calls = 0

        def write(batch, **kwargs):
            nonlocal calls
            calls += 1
            sink.pre_submit = False
            on_submit = kwargs.get("on_commit_submit")
            if on_submit is not None:
                on_submit()
            sink.definitive_refusal = True
            raise Refused("server refused")

        sink.write = write
        if budget == "permanent":
            sink.is_retryable = lambda exc: False
        elif budget == "final":
            sink.write_retry_budget = lambda: (1, 0.0)
        else:
            sink.write_retry_budget = lambda: (2, 0.0)
            sink.write_flush_deadline = lambda: (0.0, 1.0)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        begin_calls = []
        original_begin = ctrl.begin_flush

        def counting_begin(*args, **kwargs):
            begin_calls.append(1)
            return original_begin(*args, **kwargs)

        ctrl.begin_flush = counting_begin
        with (
            patch("millpond.main.time"),
            patch("millpond.main.server"),
            patch("millpond.main.metrics"),
            pytest.raises(Refused),
        ):
            _flush(
                sink,
                self._cfg(),
                MagicMock(),
                pa.table({"a": [1]}),
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10)],
            )
        assert calls == 1
        assert len(begin_calls) == 1
        assert ledger.pending_flushes(scope) == []
        ctrl.close()

    def test_flush_does_not_abort_after_commit_was_submitted(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope)

        class SubmittedFailure(RuntimeError):
            pass

        def fail_after_submit(batch, **kwargs):
            sink.pre_submit = False
            on_submit = kwargs.get("on_commit_submit")
            if on_submit is not None:
                on_submit()
            raise SubmittedFailure("lost response")

        sink.write = fail_after_submit
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        kafka = MagicMock()
        with (
            patch("millpond.main.time"),
            patch("millpond.main.server"),
            patch("millpond.main.metrics"),
            pytest.raises(SubmittedFailure),
        ):
            _flush(
                sink,
                self._cfg(),
                kafka,
                pa.table({"a": [1]}),
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10)],
            )
        pending = ledger.pending_flushes(scope)
        assert len(pending) == 1
        ctrl.close()

    def test_flush_with_internal_source_confirmed_gap_advances_checkpoint(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        ctrl.ensure_bound(sink)
        ctrl.record_sparse("events", 0, [11], source_confirmed=True)
        kafka = MagicMock()
        table = pa.table({"a": [1, 2]})
        with patch("millpond.main.time"), patch("millpond.main.server"), patch("millpond.main.metrics"):
            _flush(
                sink,
                self._cfg(),
                kafka,
                table,
                10,
                2,
                {("events", 0): (10, 12)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10), ("events", 0, 12)],
            )
        assert ctrl.checkpoint("events", 0).committed_offset == 13
        # The latest closed interval below the checkpoint boundary survives;
        # older closed proofs are pruned while checkpoint coverage still
        # blocks overlap.
        assert ledger.committed_intervals(scope, "events", 0) == [(12, 12)]
        assert not ledger.is_committed(scope, "events", 0, 10)
        assert ledger.is_committed(scope, "events", 0, 12)
        assert not ledger.is_committed(scope, "events", 0, 11)
        ctrl.close()

    def test_flush_records_attempt_commits_checkpoint_and_kafka_offset(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        kafka = MagicMock()
        table = pa.table({"a": [1]})
        with patch("millpond.main.time"), patch("millpond.main.server"), patch("millpond.main.metrics"):
            _flush(
                sink,
                self._cfg(),
                kafka,
                table,
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10)],
            )

        assert len(sink.writes) == 1
        assert sink.writes[0][1]["commit_key"] is not None
        assert ctrl.checkpoint("events", 0).committed_offset == 11
        assert ledger._conn.execute("SELECT count(*) FROM committed_copies").fetchone()[0] == 0
        assert ledger._conn.execute("SELECT count(*) FROM deterministic_committed_ranges").fetchone()[0] == 0
        committed = kafka.commit.call_args.kwargs["offsets"]
        assert [(tp.topic, tp.partition, tp.offset) for tp in committed] == [("events", 0, 11)]
        ctrl.close()

    def test_replay_credits_planned_copies(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope, write_rows=0, replay=True)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        kafka = MagicMock()
        table = pa.table({"a": [1]})
        with patch("millpond.main.time"), patch("millpond.main.server"), patch("millpond.main.metrics"):
            _flush(
                sink,
                self._cfg(),
                kafka,
                table,
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10)],
            )
        assert ctrl.checkpoint("events", 0).committed_offset == 11
        assert ledger.is_committed(scope, "events", 0, 10)
        ctrl.close()

    def test_replay_without_submit_callback_records_barrier_before_commit(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")

        class _ReplaySink(_FakeSink):
            def write(self, batch, **kwargs):
                self.writes.append((batch, kwargs))
                return 0

        sink = _ReplaySink(scope, write_rows=0, replay=True)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        kafka = MagicMock()
        table = pa.table({"a": [1]})
        with patch("millpond.main.time"), patch("millpond.main.server"), patch("millpond.main.metrics"):
            _flush(
                sink,
                self._cfg(),
                kafka,
                table,
                10,
                1,
                {("events", 0): (10, 10)},
                1.0,
                recovery=ctrl,
                pending_deliveries=[("events", 0, 10)],
            )
        assert ctrl.checkpoint("events", 0).committed_offset == 11
        assert ledger.is_committed(scope, "events", 0, 10)
        assert ledger.pending_flushes(scope) == []
        ctrl.close()


class TestBootstrapSparseEvidence:
    def test_unbound_sparse_spans_are_coalesced_persisted_and_migrated(self, tmp_path):
        state = tmp_path / "state.db"
        sink = _FakeSink(None)
        ctrl = RecoveryController.open(state, sink, "w1", reconcile_wait_s=0)
        ctrl.record_fetch_positions("events", 0, start_offset=0, next_position=101)
        for offset in range(100):
            ctrl.record_sparse_range("events", 0, first_offset=offset, last_offset=offset, source_confirmed=True)
        assert ctrl.token is None
        assert ctrl._buffered == []
        assert ctrl.ledger.bootstrap_sparse_ranges("fake-bootstrap") == [("events", 0, 0, 99)]
        assert ctrl.ledger.bootstrap_fetch_positions("fake-bootstrap") == [("events", 0, 0, 101)]
        ctrl.close()

        sink2 = _FakeSink(None)
        ctrl2 = RecoveryController.open(state, sink2, "w2", reconcile_wait_s=0)
        ctrl2.record_sparse_range("events", 0, first_offset=100, last_offset=100, source_confirmed=True)
        assert ctrl2.ledger.bootstrap_sparse_ranges("fake-bootstrap") == [("events", 0, 0, 100)]
        sink2.scope = _scope()
        scope = ctrl2.ensure_bound(sink2)
        assert ctrl2.ledger.bootstrap_sparse_ranges("fake-bootstrap") == []
        assert ctrl2.ledger.bootstrap_fetch_positions("fake-bootstrap") == []
        checkpoint = ctrl2.ledger.checkpoint(scope, "events", 0)
        assert checkpoint is not None
        assert checkpoint.start_offset == 0
        assert checkpoint.committed_offset == 0
        assert checkpoint.next_position == 101
        assert ctrl2.advance_checkpoint("events", 0) == 101
        ctrl2.close()

    def test_cold_start_crash_after_table_creation_does_not_skip_record_zero(self, tmp_path):
        state = tmp_path / "state.db"
        first = _FakeSink(None)
        ctrl = RecoveryController.open(state, first, "w1", reconcile_wait_s=0)
        ctrl.record_fetch_positions("events", 0, start_offset=0, next_position=2)
        ctrl.record_sparse_range("events", 0, first_offset=1, last_offset=1, source_confirmed=True)
        assert ctrl.ledger.bootstrap_fetch_positions("fake-bootstrap") == [("events", 0, 0, 2)]
        assert ctrl.ledger.bootstrap_sparse_ranges("fake-bootstrap") == [("events", 0, 1, 1)]
        # Crash after the table exists but before any unbound in-memory state binds.
        ctrl.close()

        restarted_sink = _FakeSink(_scope())
        restarted = RecoveryController.open(state, restarted_sink, "w2", reconcile_wait_s=0)
        scope = restarted.scope
        assert scope is not None
        checkpoint = restarted.checkpoint("events", 0)
        assert checkpoint is not None
        assert checkpoint.start_offset == 0
        assert checkpoint.committed_offset == 0
        assert checkpoint.next_position == 2
        assert restarted.ledger.bootstrap_sparse_ranges("fake-bootstrap") == []
        assert restarted.ledger.bootstrap_fetch_positions("fake-bootstrap") == []
        assert restarted.advance_checkpoint("events", 0) == 0
        assert not restarted.is_committed("events", 0, 0)
        restarted.close()

    @pytest.mark.parametrize("proof", [[], [(10, 14)]])
    def test_seed_rejects_unproven_retention_gap(self, tmp_path, proof):
        state = tmp_path / "state.db"
        first = _FakeSink(None)
        ctrl = RecoveryController.open(state, first, "w1", reconcile_wait_s=0)
        ctrl.record_fetch_positions("events", 0, start_offset=10, next_position=100)
        for first_offset, last_offset in proof:
            ctrl.record_sparse_range(
                "events", 0, first_offset=first_offset, last_offset=last_offset, source_confirmed=True
            )
        ctrl.close()

        restarted = RecoveryController.open(state, _FakeSink(None), "w2", reconcile_wait_s=0)
        kafka = _FakeKafka([TopicPartition("events", 0)], [TopicPartition("events", 0, -1001)])
        cfg = MagicMock()
        cfg.auto_offset_reset = "earliest"
        with patch("millpond.main.consumer.query_watermarks", return_value={0: (20, 100)}):
            with pytest.raises(RuntimeError, match="saved bootstrap start 10.*sparse proof"):
                _seed_recovery_checkpoints(restarted, kafka, cfg, MagicMock())
        assert kafka.commits == []
        assert kafka.seeks == []
        assert restarted.ledger.bootstrap_fetch_positions("fake-bootstrap") == [("events", 0, 10, 100)]
        restarted.close()

    def test_seed_accepts_proven_retention_gap_and_advances_after_bind(self, tmp_path):
        state = tmp_path / "state.db"
        first = _FakeSink(None)
        ctrl = RecoveryController.open(state, first, "w1", reconcile_wait_s=0)
        ctrl.record_fetch_positions("events", 0, start_offset=10, next_position=100)
        ctrl.record_sparse_range("events", 0, first_offset=10, last_offset=19, source_confirmed=True)
        ctrl.close()

        sink = _FakeSink(None)
        restarted = RecoveryController.open(state, sink, "w2", reconcile_wait_s=0)
        kafka = _FakeKafka([TopicPartition("events", 0)], [TopicPartition("events", 0, -1001)])
        cfg = MagicMock()
        cfg.auto_offset_reset = "earliest"
        with patch("millpond.main.consumer.query_watermarks", return_value={0: (20, 100)}):
            positions = _seed_recovery_checkpoints(restarted, kafka, cfg, MagicMock())
        assert positions == {("events", 0): 20}
        assert [tp.offset for tp in kafka.seeks] == [20]
        assert restarted.ledger.bootstrap_fetch_positions("fake-bootstrap") == [("events", 0, 10, 100)]
        assert restarted.ledger.bootstrap_sparse_ranges("fake-bootstrap") == [("events", 0, 10, 19)]

        sink.scope = _scope()
        restarted.ensure_bound(sink)
        checkpoint = restarted.checkpoint("events", 0)
        assert checkpoint is not None
        assert (checkpoint.start_offset, checkpoint.committed_offset, checkpoint.next_position) == (10, 10, 100)
        assert restarted.ledger.bootstrap_fetch_positions("fake-bootstrap") == []
        assert restarted.ledger.bootstrap_sparse_ranges("fake-bootstrap") == []

        restarted.record_delivery("events", 0, 20)
        _mark_committed(restarted.ledger, restarted.token, "events", 0, 20)
        assert restarted.advance_checkpoint("events", 0) == 21
        restarted.close()

    def test_seed_uses_saved_bootstrap_start_when_broker_low_is_lower(self, tmp_path):
        state = tmp_path / "state.db"
        ctrl = RecoveryController.open(state, _FakeSink(None), "w1", reconcile_wait_s=0)
        ctrl.record_fetch_positions("events", 0, start_offset=10, next_position=100)
        ctrl.close()

        restarted = RecoveryController.open(state, _FakeSink(None), "w2", reconcile_wait_s=0)
        kafka = _FakeKafka([TopicPartition("events", 0)], [TopicPartition("events", 0, -1001)])
        cfg = MagicMock()
        cfg.auto_offset_reset = "earliest"
        with patch("millpond.main.consumer.query_watermarks", return_value={0: (5, 100)}):
            positions = _seed_recovery_checkpoints(restarted, kafka, cfg, MagicMock())
        assert positions == {("events", 0): 10}
        assert [tp.offset for tp in kafka.seeks] == [10]
        restarted.close()

    def test_sparse_migration_defers_until_validated_start_exists(self, tmp_path):
        state = tmp_path / "state.db"
        first = _FakeSink(None)
        ctrl = RecoveryController.open(state, first, "w1", reconcile_wait_s=0)
        ctrl.record_sparse_range("events", 0, first_offset=1, last_offset=1, source_confirmed=True)
        ctrl.close()

        sink = _FakeSink(_scope())
        restarted = RecoveryController.open(state, sink, "w2", reconcile_wait_s=0)
        assert restarted.checkpoint("events", 0) is None
        assert restarted.ledger.bootstrap_sparse_ranges("fake-bootstrap") == [("events", 0, 1, 1)]
        restarted.record_fetch_positions("events", 0, start_offset=0, next_position=2)
        assert restarted.consume_bootstrap_sparse() == 1
        checkpoint = restarted.checkpoint("events", 0)
        assert checkpoint is not None
        assert checkpoint.start_offset == 0
        assert checkpoint.committed_offset == 0
        assert restarted.ledger.bootstrap_sparse_ranges("fake-bootstrap") == []
        assert restarted.advance_checkpoint("events", 0) == 0
        restarted.close()

    def test_bootstrap_sparse_update_leaves_other_partitions_untouched(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        key = "bootstrap"
        ledger.record_bootstrap_sparse(key, [("events", 1, 100, 200)], source_confirmed=True)
        other_rowid = ledger._conn.execute(
            "SELECT rowid FROM bootstrap_sparse_ranges WHERE partition_id = 1"
        ).fetchone()[0]
        ledger.record_bootstrap_sparse(key, [("events", 0, 0, 0), ("events", 0, 2, 2)], source_confirmed=True)
        assert (
            ledger._conn.execute("SELECT rowid FROM bootstrap_sparse_ranges WHERE partition_id = 1").fetchone()[0]
            == other_rowid
        )
        ledger.record_bootstrap_sparse(key, [("events", 0, 1, 1)], source_confirmed=True)
        assert ledger.bootstrap_sparse_ranges(key) == [("events", 0, 0, 2), ("events", 1, 100, 200)]
        assert (
            ledger._conn.execute("SELECT rowid FROM bootstrap_sparse_ranges WHERE partition_id = 1").fetchone()[0]
            == other_rowid
        )
        ledger.close()

    def test_bootstrap_sparse_update_reads_bounded_neighbors_at_tip(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        key = "bootstrap"
        count = 500
        spans = [("events", 0, i * 2, i * 2) for i in range(count)]
        ledger.record_bootstrap_sparse(key, spans, source_confirmed=True)
        counting = _CountingConnection(ledger._conn)
        ledger._conn = counting
        tip = (count - 1) * 2 + 1
        ledger.record_bootstrap_sparse(key, [("events", 0, tip, tip)], source_confirmed=True)
        assert counting.rows_read <= 2
        ledger._conn = counting._conn
        assert ledger.bootstrap_sparse_ranges(key)[-1] == ("events", 0, tip - 1, tip)
        ledger.close()

    def test_batched_sparse_ranges_use_one_transaction(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        statements = []
        ledger._conn.set_trace_callback(statements.append)
        ledger.record_sparse_ranges(
            token,
            [("events", 0, 5, 5), ("events", 0, 6, 7), ("events", 0, 9, 10), ("events", 1, 1, 1)],
            source_confirmed=True,
        )
        ledger._conn.set_trace_callback(None)
        assert sum(1 for stmt in statements if stmt.strip().upper().startswith("BEGIN")) == 1
        assert ledger._conn.execute(
            "SELECT partition_id, first_offset, last_offset FROM sparse_ranges ORDER BY partition_id, first_offset"
        ).fetchall() == [(0, 5, 7), (0, 9, 10), (1, 1, 1)]
        ledger.close()
