"""Unit tests for destination-scoped writer fencing and checkpoint recovery."""

from __future__ import annotations

import time
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pytest
from confluent_kafka import TopicPartition

from millpond.consumer import _recover_stale_committed_offsets
from millpond.main import _flush, _seed_recovery_checkpoints
from millpond.recovery import (
    AlreadyCommittedError,
    DestinationChangedError,
    DestinationScope,
    FencedError,
    InvalidExclusionError,
    OutcomeConflictError,
    OverlappingCommittedRangeError,
    PublishedCopy,
    ReconciliationPending,
    RecoveryController,
    RecoveryLedger,
    SealedSelection,
    UnsupportedRecoveryTransformError,
    derive_commit_key,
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
    ) -> None:
        self.scope = scope
        self.outcomes = list(outcomes or [])
        self.reconcile_calls = []
        self.writes = []
        self.write_rows = write_rows
        self.replay = replay
        self.exact_problem = exact_problem

    def destination_scope(self):
        return self.scope

    def commit_key(self, scope, kafka_offsets):
        return derive_commit_key(scope, kafka_offsets)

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

    def last_write_was_replay(self):
        return self.replay

    def write(self, batch, **kwargs):
        self.writes.append((batch, kwargs))
        if self.write_rows is None:
            return len(batch)
        return self.write_rows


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


def _scope(stream: str = "events", table_id: str = "table-1", generation: str = "gen-1") -> DestinationScope:
    return DestinationScope("catalog", table_id, generation, stream)


def _copy(topic: str, partition: int, offset: int, copy_id: str | None = None) -> PublishedCopy:
    return PublishedCopy(topic, partition, offset, copy_id or f"{topic}:{partition}:{offset}")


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
        ledger.record_outcome(new, "events", 0, 1, "events:0:1", "committed")
        assert ledger.advance_checkpoint(new, "events", 0) == 2

    def test_scope_includes_catalog_table_generation_and_stream(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        events = ledger.acquire(_scope(stream="events"), "w1")
        nrt = ledger.acquire(_scope(stream="events_nrt"), "w2")
        replacement = ledger.acquire(_scope(generation="gen-2"), "w3")
        assert events.scope.key != nrt.scope.key != replacement.scope.key

        ledger.record_delivery(events, "events", 0, 10)
        ledger.record_outcome(events, "events", 0, 10, "events:0:10", "committed")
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
        ledger.mark_committed(token, attempt, published_copies=[copy])
        assert ledger.uncommitted_ranges(scope, "events", 0, 10, 25) == [(21, 25)]
        with pytest.raises(OverlappingCommittedRangeError):
            ledger.begin_flush(token, [("events", 0, 15, 25)])
        with pytest.raises(AlreadyCommittedError):
            ledger.begin_flush(token, [("events", 0, 10, 20)])
        ledger.close()


class TestCheckpointRecovery:
    def test_sparse_positions_require_source_confirmation_and_advance(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        token = ledger.acquire(scope, "w1")
        ledger.record_fetch_positions(token, "events", 0, start_offset=20, next_position=24)
        ledger.record_delivery(token, "events", 0, 20)
        ledger.record_outcome(token, "events", 0, 20, "events:0:20", "committed")
        ledger.record_delivery(token, "events", 0, 23)
        ledger.record_outcome(token, "events", 0, 23, "events:0:23", "committed")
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
        ledger.record_outcome(token, "events", 0, 20, "events:0:20", "committed")
        ledger.record_delivery(token, "events", 0, 24)
        ledger.record_outcome(token, "events", 0, 24, "events:0:24", "committed")
        assert ledger.advance_checkpoint(token, "events", 0) == 21
        ledger.close()

    def test_delivered_uncommitted_record_blocks_until_verified(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        ledger.record_delivery(token, "events", 0, 20)
        ledger.record_outcome(token, "events", 0, 20, "events:0:20", "committed")
        ledger.record_delivery(token, "events", 0, 21)
        ledger.record_delivery(token, "events", 0, 22)
        ledger.record_outcome(token, "events", 0, 22, "events:0:22", "committed")
        assert ledger.advance_checkpoint(token, "events", 0) == 21
        ledger.record_outcome(token, "events", 0, 21, "events:0:21", "committed")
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
        ledger.record_delivery(token, "events", 0, 1)
        ledger.record_outside_selection(token, "events", 0, 1, reason="filter_excluded")
        ledger.record_delivery(token, "events", 0, 2)
        ledger.record_rejection(token, "events", 0, 2, "missing_team_id")
        ledger.record_delivery(token, "events", 0, 3, ["copy-3"])
        ledger.record_already_handled(token, "events", 0, 3, "copy-3", reason="committed-range:events:0:1-3")
        assert ledger.advance_checkpoint(token, "events", 0) == 4
        with pytest.raises(ValueError, match="requires a reason"):
            ledger.record_rejection(token, "events", 0, 4, "")
        with pytest.raises(InvalidExclusionError):
            ledger.record_outcome(token, "events", 0, 4, "c", "excluded")
        ledger.close()

    def test_exclusion_expiry_blocks_advancement(self, tmp_path):
        clock = _Clock(100.0)
        ledger = RecoveryLedger(tmp_path / "state.db", now=clock)
        token = ledger.acquire(_scope(), "w1")
        selection = SealedSelection("rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=50, expires_at=110.0)
        ledger.record_delivery(token, "events", 0, 10, ["c1"])
        ledger.record_verified_exclusion(token, "events", 0, 10, "c1", selection, team_id=7, source_clock_us=50)
        clock.value = 109.0
        assert ledger.advance_checkpoint(token, "events", 0) == 11

        clock2 = _Clock(111.0)
        ledger2 = RecoveryLedger(tmp_path / "state2.db", now=clock2)
        token2 = ledger2.acquire(_scope(), "w2")
        ledger2.record_delivery(token2, "events", 0, 10, ["c1"])
        with pytest.raises(InvalidExclusionError, match="expired"):
            ledger2.record_verified_exclusion(token2, "events", 0, 10, "c1", selection, team_id=7, source_clock_us=50)
        ledger.close()
        ledger2.close()

    def test_expired_exclusion_already_stored_does_not_satisfy_checkpoint(self, tmp_path):
        clock = _Clock(100.0)
        ledger = RecoveryLedger(tmp_path / "state.db", now=clock)
        token = ledger.acquire(_scope(), "w1")
        selection = SealedSelection("rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=50, expires_at=110.0)
        ledger.record_delivery(token, "events", 0, 10, ["c1"])
        ledger.record_verified_exclusion(token, "events", 0, 10, "c1", selection, team_id=7, source_clock_us=50)
        clock.value = 111.0
        assert ledger.advance_checkpoint(token, "events", 0) == 10
        ledger.close()

    def test_batched_deliveries_and_bounded_prune(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        ledger.record_deliveries(token, [("events", 0, offset) for offset in range(50)])
        for offset in range(50):
            copy = _copy("events", 0, offset)
            attempt = ledger.begin_flush(token, [("events", 0, offset, offset)], planned_copies=[copy], exact=True)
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

    def test_non_expired_exclusion_survives_prune_until_expiry(self, tmp_path):
        clock = _Clock(100.0)
        ledger = RecoveryLedger(tmp_path / "state.db", now=clock)
        token = ledger.acquire(_scope(), "w1")
        selection = SealedSelection("rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=50, expires_at=200.0)
        ledger.record_delivery(token, "events", 0, 0, ["c1"])
        ledger.record_verified_exclusion(token, "events", 0, 0, "c1", selection, team_id=7, source_clock_us=50)
        ledger.record_delivery(token, "events", 0, 1, ["c2"])
        ledger.record_outcome(token, "events", 0, 1, "c2", "committed")
        assert ledger.advance_checkpoint(token, "events", 0) == 2
        kept = ledger._conn.execute("SELECT offset_value, outcome FROM outcomes WHERE offset_value = 0").fetchall()
        assert kept == [(0, "excluded")]
        clock.value = 201.0
        ledger.record_delivery(token, "events", 0, 2, ["c3"])
        ledger.record_outcome(token, "events", 0, 2, "c3", "committed")
        assert ledger.advance_checkpoint(token, "events", 0) == 3
        assert ledger._conn.execute("SELECT count(*) FROM deliveries").fetchone()[0] == 0
        ledger.close()


class TestVerifiedExclusions:
    def test_sealed_selection_matches_team_copy_and_cutoff(self):
        selection = SealedSelection("rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=100, expires_at=200.0)
        assert selection.matches(team_id=7, copy_id="c1", source_clock_us=100)
        assert selection.matches(team_id=7, copy_id="c1", source_clock_us=None, source_clock_present=True)
        assert not selection.matches(team_id=7, copy_id="c1", source_clock_us=None, source_clock_present=False)
        assert not selection.matches(team_id=7, copy_id="c1", source_clock_us=101)
        assert not selection.matches(team_id=8, copy_id="c1", source_clock_us=50)
        assert not selection.matches(team_id=7, copy_id="c2", source_clock_us=50)
        permanent = SealedSelection("purge-1", team_id=7, permanent=True)
        assert permanent.matches(team_id=7, copy_id="anything", source_clock_us=None)
        assert not permanent.matches(team_id=8, copy_id="anything", source_clock_us=None)

    def test_record_verified_exclusion_rejects_unmatched_rows(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        selection = SealedSelection(
            "rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=100, expires_at=time.time() + 100
        )
        ledger.record_delivery(token, "events", 0, 10, ["c1", "c2"])
        with pytest.raises(InvalidExclusionError):
            ledger.record_verified_exclusion(token, "events", 0, 10, "c2", selection, team_id=7, source_clock_us=50)
        with pytest.raises(InvalidExclusionError):
            ledger.record_verified_exclusion(token, "events", 0, 10, "c1", selection, team_id=8, source_clock_us=50)
        with pytest.raises(InvalidExclusionError):
            ledger.record_verified_exclusion(token, "events", 0, 10, "c1", selection, team_id=7, source_clock_us=101)
        ledger.close()

    def test_two_copies_one_offset_exclude_first_restart_before_second_commit(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        token = ledger.acquire(scope, "w1")
        selection = SealedSelection(
            "rev-1", team_id=7, copy_ids=frozenset({"c1"}), cutoff_us=100, expires_at=time.time() + 100
        )
        ledger.record_delivery(token, "events", 0, 50, ["c1", "c2"])
        ledger.record_verified_exclusion(token, "events", 0, 50, "c1", selection, team_id=7, source_clock_us=50)
        assert ledger.advance_checkpoint(token, "events", 0) == 50
        ledger.close()

        ledger2 = RecoveryLedger(tmp_path / "state.db")
        token2 = ledger2.acquire(scope, "w2")
        assert ledger2.advance_checkpoint(token2, "events", 0) == 50
        copy = PublishedCopy("events", 0, 50, "c2")
        attempt = ledger2.begin_flush(token2, [("events", 0, 50, 50)], planned_copies=[copy], exact=True)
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
        ledger.record_verified_exclusion(token, "events", 0, 100, "old-copy", selection, team_id=1, source_clock_us=50)
        ledger.close()

        ledger2 = RecoveryLedger(tmp_path / "state.db")
        token2 = ledger2.acquire(scope, "w2")
        ledger2.record_delivery(token2, "events", 0, 100, ["old-copy"])
        assert ledger2.advance_checkpoint(token2, "events", 0) == 101
        assert not ledger2.is_committed(scope, "events", 0, 100)

        ledger2.record_delivery(token2, "events", 0, 101, ["new-copy"])
        with pytest.raises(InvalidExclusionError):
            ledger2.record_verified_exclusion(
                token2, "events", 0, 101, "new-copy", selection, team_id=1, source_clock_us=200
            )
        assert ledger2.advance_checkpoint(token2, "events", 0) == 101
        copy = PublishedCopy("events", 0, 101, "new-copy")
        attempt = ledger2.begin_flush(token2, [("events", 0, 101, 101)], planned_copies=[copy], exact=True)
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
        ledger.record_verified_exclusion(token, "events", 0, 10, "c1", selection, team_id=7, source_clock_us=50)
        with pytest.raises(OutcomeConflictError):
            ledger.record_delivery(token, "events", 0, 10, ["c1", "c2"])
        ledger.close()


class TestPublishedCopyCredit:
    def test_unaccounted_delivery_fails_closed(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        ledger.record_delivery(token, "events", 0, 10)
        attempt = ledger.begin_flush(token, [("events", 0, 10, 10)], planned_copies=[], exact=True)
        with pytest.raises(UnsupportedRecoveryTransformError, match="not accounted for"):
            ledger.mark_committed(token, attempt, published_copies=[])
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
        ledger.record_verified_exclusion(token, "events", 0, 10, "c1", selection, team_id=7, source_clock_us=50)
        copy = PublishedCopy("events", 0, 10, "c2")
        attempt = ledger.begin_flush(token, [("events", 0, 10, 10)], planned_copies=[copy], exact=True)
        ledger.mark_committed(token, attempt, published_copies=[copy])
        assert ledger.advance_checkpoint(token, "events", 0) == 11
        rows = ledger._conn.execute(
            "SELECT copy_id, outcome FROM outcomes WHERE scope_key = ? ORDER BY copy_id",
            (scope.key,),
        ).fetchall()
        assert rows == [("c1", "excluded"), ("c2", "committed")]
        ledger.close()

    def test_non_exact_attempt_cannot_be_committed(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        token = ledger.acquire(_scope(), "w1")
        ledger.record_delivery(token, "events", 0, 10)
        attempt = ledger.begin_flush(token, [("events", 0, 10, 10)])
        with pytest.raises(UnsupportedRecoveryTransformError, match="exact row-preserving"):
            ledger.mark_committed(token, attempt, published_copies=[_copy("events", 0, 10)])
        ledger.close()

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
        attempt = ctrl.begin_flush([("events", 0, 10, 10)], commit_key="key-1", planned_copies=[copy], exact=True)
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

    def test_uncommitted_pending_aborts_and_retry_writes_once(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope, outcomes=["not_committed"])
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        ctrl.ensure_bound(sink)
        ctrl.record_delivery("events", 0, 10)
        copy = _copy("events", 0, 10)
        ctrl.begin_flush([("events", 0, 10, 10)], commit_key="key-1", planned_copies=[copy], exact=True)
        ctrl.close()

        sink2 = _FakeSink(scope, outcomes=["not_committed"])
        ctrl2 = RecoveryController.open(tmp_path / "state.db", sink2, "w2", reconcile_wait_s=0)
        ledger2 = ctrl2.ledger
        assert ledger2.pending_flushes(scope) == []
        assert not ledger2.is_committed(scope, "events", 0, 10)
        assert ctrl2.advance_checkpoint("events", 0) == 10
        retry = ctrl2.begin_flush([("events", 0, 10, 10)], commit_key="key-1", planned_copies=[copy], exact=True)
        ctrl2.commit_flush(retry, published_copies=[copy])
        assert ctrl2.advance_checkpoint("events", 0) == 11
        ctrl2.close()

    def test_unknown_outcome_blocks_replacement(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope)
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        ctrl.ensure_bound(sink)
        ctrl.begin_flush([("events", 0, 1, 2)], commit_key="key-1")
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
        ctrl.begin_flush([("events", 0, 1, 2)], commit_key="key-1")
        ctrl.close()

        sink2 = _FakeSink(scope, outcomes=[RuntimeError("catalog down")])
        with pytest.raises(ReconciliationPending):
            RecoveryController.open(tmp_path / "state.db", sink2, "w2", reconcile_wait_s=0)

    def test_non_exact_pending_blocks_reconciliation(self, tmp_path):
        scope = _scope()
        ledger = RecoveryLedger(tmp_path / "state.db")
        sink = _FakeSink(scope, outcomes=["committed"])
        ctrl = RecoveryController(ledger, sink, "w1", reconcile_wait_s=0)
        ctrl.ensure_bound(sink)
        ctrl.begin_flush([("events", 0, 1, 2)], commit_key="key-1")
        ctrl.close()

        sink2 = _FakeSink(scope, outcomes=["committed"])
        with pytest.raises(UnsupportedRecoveryTransformError):
            RecoveryController.open(tmp_path / "state.db", sink2, "w2", reconcile_wait_s=0)

    def test_pending_flush_blocks_checkpoint_even_with_outcome(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        token = ledger.acquire(scope, "w1")
        ledger.record_delivery(token, "events", 0, 10)
        ledger.begin_flush(token, [("events", 0, 10, 10)])
        ledger.record_outcome(token, "events", 0, 10, "events:0:10", "committed")
        assert ledger.advance_checkpoint(token, "events", 0) == 10
        ledger.close()

    def test_closed_range_duplicate_and_gap_stop_checkpoint(self, tmp_path):
        ledger = RecoveryLedger(tmp_path / "state.db")
        scope = _scope()
        token = ledger.acquire(scope, "w1")
        ledger.record_delivery(token, "events", 0, 90)
        copy = _copy("events", 0, 90)
        original = ledger.begin_flush(token, [("events", 0, 90, 90)], planned_copies=[copy], exact=True)
        ledger.mark_committed(token, original, published_copies=[copy])
        ledger.record_sparse(token, "events", 0, range(91, 200), source_confirmed=True)
        assert ledger.advance_checkpoint(token, "events", 0) == 200
        assert ledger.is_committed(scope, "events", 0, 90)

        ledger.record_delivery(token, "events", 0, 200, ["dup-copy"])
        ledger.record_already_handled(token, "events", 0, 200, "dup-copy", reason="committed-range:events:0:90-90")
        ledger.record_delivery(token, "events", 0, 201, ["new-copy"])
        ledger.record_outcome(token, "events", 0, 201, "new-copy", "committed")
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
    def _controller_with_checkpoint(self, tmp_path, checkpoint: int | None):
        scope = _scope()
        sink = _FakeSink(scope)
        ctrl = RecoveryController.open(tmp_path / "state.db", sink, "w1", reconcile_wait_s=0)
        if checkpoint is not None:
            ctrl.record_delivery("events", 0, 10)
            ctrl.record_outcome("events", 0, 10, "events:0:10", "committed")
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
            _seed_recovery_checkpoints(ctrl, kafka, cfg, admin)
            query.assert_called_once_with(admin, kafka.assignment())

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

    def test_refuses_kafka_committed_offset_outside_broker_range(self, tmp_path):
        ctrl = self._controller_with_checkpoint(tmp_path, 11)
        assigned = [TopicPartition("events", 0)]
        kafka = _FakeKafka(assigned, [TopicPartition("events", 0, 150)])
        with pytest.raises(RuntimeError, match="outside the broker range"):
            self._seed(ctrl, kafka, watermarks={0: (0, 100)})
        assert kafka.seeks == []
        assert kafka.commits == []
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


class TestRetentionGuard:
    def test_stale_offset_stops_when_recovery_ledger_is_enabled(self):
        cfg = MagicMock()
        cfg.recovery_state_path = "/var/lib/millpond/recovery.db"
        cfg.topic = "events"
        cfg.auto_offset_reset = "earliest"
        consumer = MagicMock()
        consumer.committed.return_value = [TopicPartition("events", 0, 50)]
        with (
            patch("millpond.consumer.query_watermarks", return_value={0: (100, 200)}),
            pytest.raises(RuntimeError, match="checkpoint advancement stops"),
        ):
            _recover_stale_committed_offsets(consumer, cfg, [0])
        consumer.commit.assert_not_called()

    def test_committed_above_high_stops_when_recovery_ledger_is_enabled(self):
        cfg = MagicMock()
        cfg.recovery_state_path = "/var/lib/millpond/recovery.db"
        cfg.topic = "events"
        cfg.auto_offset_reset = "earliest"
        consumer = MagicMock()
        consumer.committed.return_value = [TopicPartition("events", 0, 250)]
        with (
            patch("millpond.consumer.query_watermarks", return_value={0: (100, 200)}),
            pytest.raises(RuntimeError, match="above the broker high watermark"),
        ):
            _recover_stale_committed_offsets(consumer, cfg, [0])
        consumer.commit.assert_not_called()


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
        sink._live_info = MagicMock(object_prefix_field=None)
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
        sink._client._request.return_value = {"operation_id": attempt.commit_key}
        assert sink.reconcile_commit(scope, attempt) == "committed"
        assert sink._client._request.call_args.args[0] == "GET"
        assert sink._client._request.call_args.args[1] == (
            "/catalogs/cat/commit/receipts/11111111-1111-5111-8111-111111111111"
        )
        sink._client._request.side_effect = NotFoundError("missing")
        assert sink.reconcile_commit(scope, attempt) == "unknown"

    def test_reconcile_commit_fails_closed_without_capability_or_on_unknown(self):
        from pyhoglake import HoglakeError

        sink = self._sink(capabilities=())
        scope = DestinationScope("hoglake:cat:ns:events", "uuid-1", "uuid-1", "events")
        attempt = MagicMock(commit_key="11111111-1111-5111-8111-111111111111")
        assert sink.reconcile_commit(scope, attempt) == "unknown"
        sink._client._request.assert_not_called()

        sink = self._sink()
        sink._client._request.side_effect = HoglakeError("unavailable", status_code=503)
        assert sink.reconcile_commit(scope, attempt) == "unknown"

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

    def test_commit_key_matches_the_existing_flush_key(self):
        sink = self._sink()
        scope = DestinationScope("hoglake:cat:ns:events", "uuid-1", "uuid-1", "events")
        offsets = (("events", 0, 10, 20),)
        assert sink.commit_key(scope, offsets) == sink._flush_key("uuid-1", offsets)


class TestMainFlushRecoveryPath:
    def _cfg(self):
        cfg = MagicMock()
        cfg.destination = "hoglake"
        cfg.table_label = "events"
        cfg.sort_by = None
        cfg.filter_keep_field = None
        cfg.filter_drop_field = None
        return cfg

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
