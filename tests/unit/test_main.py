import logging
import os
import signal
import subprocess
import sys
import textwrap
from pathlib import Path
from unittest.mock import MagicMock, create_autospec, patch

import duckdb
import pyarrow as pa
import pytest
from confluent_kafka import KafkaError, KafkaException

from millpond import main as main_module
from millpond import staged
from millpond.main import (
    _RETRY_AFTER_MAX_S,
    _build_sink,
    _convert_batch,
    _convert_staged_batch,
    _convert_staged_buffer,
    _flush,
    _sink_write_kwargs,
    _StagedConversionBuffer,
    _update_lag_metrics,
    _write_with_retry,
)


def _make_sink() -> MagicMock:
    """Mock Sink — just needs `write`, `reset_caches`, and `close`."""
    return MagicMock(spec=["write", "reset_caches", "close"])


# Realistic failure modes the broad `except Exception` in _write_with_retry
# must catch. If somebody narrows that handler later, these parametrizations
# fail in CI before the regression reaches production. Includes:
#   - OSError: S3 / network
#   - duckdb.Error: DuckLake local execution
#   - KafkaException: broker disconnect during a write (rare but possible
#     if the same Kafka client surfaces an error mid-flush)
#   - RuntimeError: catch-all for backend-internal surprises
_RETRYABLE_EXCEPTIONS = [
    OSError("S3 timeout"),
    duckdb.Error("serialization conflict"),
    KafkaException("broker disconnect"),
    RuntimeError("unexpected"),
]


class TestWriteWithRetry:
    def test_succeeds_first_try(self):
        sink = _make_sink()
        table = pa.table({"a": [1]})
        _write_with_retry(sink, table)
        assert sink.write.call_count == 1
        sink.reset_caches.assert_not_called()

    @pytest.mark.parametrize("exc", _RETRYABLE_EXCEPTIONS)
    def test_retries_on_failure(self, exc):
        sink = _make_sink()
        sink.write.side_effect = [exc, None]
        table = pa.table({"a": [1]})
        with patch("millpond.main.time") as mock_time:
            _write_with_retry(sink, table)
        assert sink.write.call_count == 2
        # One sleep, on the base step plus its upward jitter.
        (slept,) = [c.args[0] for c in mock_time.sleep.call_args_list]
        assert 1.0 <= slept <= 1.25

    @pytest.mark.parametrize(
        "exc_cls",
        [
            OSError,
            duckdb.Error,
            KafkaException,
            RuntimeError,
        ],
    )
    def test_raises_after_max_retries(self, exc_cls):
        sink = _make_sink()
        sink.write.side_effect = exc_cls("persistent failure")
        table = pa.table({"a": [1]})
        with patch("millpond.main.time"), pytest.raises(exc_cls):
            _write_with_retry(sink, table)
        assert sink.write.call_count == 3

    def test_exponential_backoff(self):
        sink = _make_sink()
        sink.write.side_effect = [OSError(), OSError(), None]
        table = pa.table({"a": [1]})
        with patch("millpond.main.time") as mock_time:
            _write_with_retry(sink, table)
        calls = [c.args[0] for c in mock_time.sleep.call_args_list]
        assert len(calls) == 2
        assert 1.0 <= calls[0] <= 1.25
        assert 2.0 <= calls[1] <= 2.5

    def test_backoff_steps_are_jittered(self):
        # A fleet refused by the same 503 must not wake in lockstep and
        # re-form the convoy it was backing off from.
        sink = _make_sink()
        seen = set()
        for _ in range(30):
            sink.write.side_effect = [OSError(), None]
            with patch("millpond.main.time") as mock_time:
                _write_with_retry(sink, pa.table({"a": [1]}))
            seen.add(mock_time.sleep.call_args.args[0])
        assert len(seen) > 1, "every pod would sleep the same 1.0s"
        assert all(1.0 <= d <= 1.25 for d in seen)

    @pytest.mark.parametrize("exc", _RETRYABLE_EXCEPTIONS)
    def test_resets_caches_on_retry(self, exc):
        sink = _make_sink()
        sink.write.side_effect = [exc, None]
        table = pa.table({"a": [1]})
        with patch("millpond.main.time"):
            _write_with_retry(sink, table)
        sink.reset_caches.assert_called_once()


# DuckLake-contention strings the metric labeler must catch. Locking these
# in so a future "improve error messages upstream" PR doesn't silently
# break the alert-able signal.
_DUCKLAKE_CONTENTION_MESSAGES = [
    # DuckLake's own retry-budget-exhausted error (the one operators most
    # often surface via `ducklake_max_retry_count` bumps)
    "Failed to commit DuckLake transaction.\nExceeded the maximum retry count of 100 ...",
    # Underlying Postgres unique-violation bubbled up before DuckLake
    # gives up
    'duplicate key value violates unique constraint "ducklake_snapshot_pkey"',
    # Postgres serialization failure under SERIALIZABLE isolation —
    # unlikely on duckling RDS today but cheap to classify
    "ERROR: could not serialize access due to concurrent update",
    # DuckLake conflict-checker hard abort (can_retry=false) after a
    # concurrent snapshot's change token — e.g. a drop-partitions catalog
    # write ending files under an in-flight insert; absorbed by retry on a
    # fresh baseline. Verbatim fork wording (ducklake_transaction_state.cpp
    # ConflictCheck) so a wording change that drops the prefix is caught.
    (
        'Transaction conflict - attempting to insert into table with index "5"'
        " - but another transaction has deleted from it"
    ),
]


class TestFlushDeadline:
    """The wall-clock bound on one flush, which the attempt count is not.

    The consume loop is single threaded, so every second a flush spends
    retrying is a second `server.HealthState` sees no poll. Three costs
    are invisible to the startup model: the server's `Retry-After`
    floors each backoff gap (clamped per gap, never in sum), a rebuild
    re-resolves the destination and re-reads its shape under their own
    timeouts, and a stalled object store can hold one prepare far past
    its allowance. So the loop stops on the clock — raising the last
    error, which is the outcome exhausting the attempts already gives,
    except that it happens while the process can still log why rather
    than being SIGKILLed mid-flush with nothing in its own logs.
    """

    def _sink(self, budget_s=450.0, attempt_cost_s=65.0, attempts=6):
        sink = MagicMock(spec=["write", "reset_caches", "close", "write_retry_budget", "write_flush_deadline"])
        sink.write.side_effect = OSError("S3 timeout")
        sink.write_retry_budget.return_value = (attempts, 1.0)
        sink.write_flush_deadline.return_value = (budget_s, attempt_cost_s)
        return sink

    def _clock(self, step_s: float):
        """A clock that advances `step_s` on every reading, so each
        attempt's elapsed time grows without anything sleeping."""
        t = {"now": 0.0}

        def now():
            t["now"] += step_s
            return t["now"]

        return now

    def test_a_flush_that_cannot_finish_another_attempt_stops_early(self):
        # 100s per reading against a 450s budget and a 65s reservation:
        # the deadline bites well before the 6 attempts run out.
        sink = self._sink()
        with patch("millpond.main.time"), pytest.raises(OSError):
            _write_with_retry(sink, pa.table({"a": [1]}), destination="hoglake", now=self._clock(100.0))
        assert sink.write.call_count < 6, "the attempt budget was spent despite the deadline"

    def test_the_early_stop_is_logged_as_its_own_fact(self, caplog):
        # "gave up on purpose" and "ran out of attempts" look identical
        # in the exception and lead to different investigations, so the
        # flag is greppable and the numbers behind the decision are on
        # the line.
        sink = self._sink()
        with (
            caplog.at_level(logging.ERROR, logger="millpond.main"),
            patch("millpond.main.time"),
            pytest.raises(OSError),
        ):
            _write_with_retry(sink, pa.table({"a": [1]}), destination="hoglake", now=self._clock(100.0))
        assert "flush_deadline_exceeded=true" in caplog.text
        assert "elapsed=" in caplog.text
        assert "budget=450.0s" in caplog.text
        assert "attempts=" in caplog.text

    @patch("millpond.main.metrics")
    def test_the_early_stop_is_counted(self, mock_metrics):
        sink = self._sink()
        with patch("millpond.main.time"), pytest.raises(OSError):
            _write_with_retry(sink, pa.table({"a": [1]}), destination="hoglake", now=self._clock(100.0))
        mock_metrics.errors_total.labels.assert_any_call(type="flush_deadline_exceeded")

    def test_a_fast_flush_spends_its_whole_attempt_budget(self):
        # The negative, and the one that matters most: the deadline must
        # not shorten the ladder a healthy-but-convoyed catalog needs.
        # A clock that barely moves leaves every attempt affordable.
        sink = self._sink()
        with patch("millpond.main.time"), pytest.raises(OSError):
            _write_with_retry(sink, pa.table({"a": [1]}), destination="hoglake", now=self._clock(0.01))
        assert sink.write.call_count == 6

    @patch("millpond.main.metrics")
    def test_a_fast_flush_is_not_counted_as_a_deadline_stop(self, mock_metrics):
        sink = self._sink()
        with patch("millpond.main.time"), pytest.raises(OSError):
            _write_with_retry(sink, pa.table({"a": [1]}), destination="hoglake", now=self._clock(0.01))
        for call in mock_metrics.errors_total.labels.call_args_list:
            assert call.kwargs.get("type") != "flush_deadline_exceeded"

    def test_a_sink_without_the_hook_is_unbounded_by_the_clock(self):
        # DuckLake: three outer attempts over an inner loop with its own
        # bound. Adding a deadline it never asked for would change a
        # deployed path for no reason.
        sink = MagicMock(spec=["write", "reset_caches", "close"])
        sink.write.side_effect = OSError("S3 timeout")
        with patch("millpond.main.time"), pytest.raises(OSError):
            _write_with_retry(sink, pa.table({"a": [1]}), now=self._clock(10_000.0))
        assert sink.write.call_count == 3

    def test_the_deadline_never_blocks_the_first_attempt(self):
        # However far behind the pod already is, the flush gets one try:
        # refusing to attempt at all would advance nothing and crash on
        # a batch that might have landed.
        sink = self._sink(budget_s=1.0, attempt_cost_s=1000.0)
        with patch("millpond.main.time"), pytest.raises(OSError):
            _write_with_retry(sink, pa.table({"a": [1]}), destination="hoglake", now=self._clock(500.0))
        assert sink.write.call_count == 1

    def test_the_hoglake_sinks_own_numbers_fit_the_budget(self):
        # The hook's values, not a fixture's: the per-attempt reservation
        # has to be the request timeout plus the prepare allowance, and
        # the budget has to be the liveness deadline less the margin.
        from millpond.config import _LIVENESS_BUDGET_S, _PREPARE_ALLOWANCE_S, hoglake_flush_deadline

        budget_s, attempt_cost_s = hoglake_flush_deadline(45.0)
        assert attempt_cost_s == 45.0 + _PREPARE_ALLOWANCE_S
        assert budget_s < _LIVENESS_BUDGET_S
        # And the default ladder still fits inside it, or the deadline
        # would be cutting healthy flushes short rather than doomed ones.
        assert budget_s >= 6 * attempt_cost_s

    def test_the_deadline_is_re_read_after_every_failed_attempt(self):
        # The hoglake sink's reservation is derived from the prepare it
        # just ran, so the loop must ask again after each failure: a
        # 2 GiB variant flush whose first attempt took 270 s is priced at
        # the floor only if the hook was read once, up front. Here the
        # hook answers 445 s (270 s x 1.5 plus the timeout) from the
        # first reading: 5 s elapsed + ~1 s backoff + 445 s > 450 s, so
        # there is no room for a second attempt.
        sink = self._sink(budget_s=450.0, attempt_cost_s=445.0)
        with patch("millpond.main.time"), pytest.raises(OSError):
            _write_with_retry(sink, pa.table({"a": [1]}), destination="hoglake", now=self._clock(5.0))
        assert sink.write.call_count == 1
        # Read AFTER the failure, once per failed attempt — never before
        # the first attempt, which has nothing measured to price it with.
        assert sink.write_flush_deadline.call_count == 1

    def test_a_reservation_that_grows_stops_the_ladder_where_the_floor_would_not(self):
        # The same 60 s/reading clock, two reservations: at the floor the
        # whole ladder runs (the fifth failure sees 300 + 16 + 65 < 450);
        # at a measured 150 s per attempt it stops after the fifth
        # attempt (300 + 16 + 150 > 450).
        floor = self._sink(budget_s=450.0, attempt_cost_s=65.0)
        with patch("millpond.main.time"), pytest.raises(OSError):
            _write_with_retry(floor, pa.table({"a": [1]}), destination="hoglake", now=self._clock(60.0))
        assert floor.write.call_count == 6
        measured = self._sink(budget_s=450.0, attempt_cost_s=150.0)
        with patch("millpond.main.time"), pytest.raises(OSError):
            _write_with_retry(measured, pa.table({"a": [1]}), destination="hoglake", now=self._clock(60.0))
        assert measured.write.call_count == 5
        # Every failed attempt re-read the hook (the sixth attempt of the
        # floor run raises on exhaustion before reading it).
        assert measured.write_flush_deadline.call_count == 5
        assert floor.write_flush_deadline.call_count == 5


class TestWriteWithRetryErrorLabels:
    """The metric label distinguishes catalog-contention retries from
    every other write failure. Without this split, an alert on
    `millpond_errors_total{type="write_retry"}` lumps S3 timeouts in
    with snapshot-id PK collisions and can't tell you which is which.
    """

    @pytest.mark.parametrize("msg", _DUCKLAKE_CONTENTION_MESSAGES)
    def test_contention_message_labels_as_commit_contention(self, msg):
        sink = _make_sink()
        sink.write.side_effect = [duckdb.Error(msg), None]
        table = pa.table({"a": [1]})
        with patch("millpond.main.time"), patch("millpond.main.metrics") as mock_metrics:
            _write_with_retry(sink, table)
        # Exactly one increment, labeled ducklake_commit_contention.
        calls = mock_metrics.errors_total.labels.call_args_list
        assert len(calls) == 1
        assert calls[0].kwargs == {"type": "ducklake_commit_contention"}

    @pytest.mark.parametrize(
        "exc",
        [
            OSError("S3 timeout"),
            duckdb.Error("schema mismatch"),
            KafkaException("broker disconnect"),
            RuntimeError("unexpected"),
        ],
    )
    def test_non_contention_exception_labels_as_write_retry(self, exc):
        sink = _make_sink()
        sink.write.side_effect = [exc, None]
        table = pa.table({"a": [1]})
        with patch("millpond.main.time"), patch("millpond.main.metrics") as mock_metrics:
            _write_with_retry(sink, table)
        calls = mock_metrics.errors_total.labels.call_args_list
        assert len(calls) == 1
        assert calls[0].kwargs == {"type": "write_retry"}

    def test_mixed_attempts_label_per_attempt(self):
        """Each retry increments according to the exception that triggered
        it — a contention failure then an S3 failure produces one of each
        label, not "whichever exception was last."
        """
        sink = _make_sink()
        sink.write.side_effect = [
            duckdb.Error("Exceeded the maximum retry count of 100"),
            OSError("S3 connection reset"),
            None,
        ]
        table = pa.table({"a": [1]})
        with patch("millpond.main.time"), patch("millpond.main.metrics") as mock_metrics:
            _write_with_retry(sink, table)
        labels = [c.kwargs["type"] for c in mock_metrics.errors_total.labels.call_args_list]
        assert labels == ["ducklake_commit_contention", "write_retry"]


class TestFlushErrorDistinction:
    """Offset commit failures must be distinguishable from write failures in metrics and logs."""

    def _make_flush_args(self):
        sink = _make_sink()
        cfg = MagicMock()
        cfg.table_label = "test_table"
        # Pin sort_by to None so _apply_sort() short-circuits — otherwise
        # the bare MagicMock returns a MagicMock for cfg.sort_by which
        # _apply_sort treats as a configured (truthy, iterable) value and
        # pyarrow's sort_keys validation raises.
        cfg.sort_by = None
        kafka = MagicMock()
        table = pa.table({"a": [1, 2]})
        # Sinks return the count actually written; _flush feeds it to
        # records_written_total.
        sink.write.return_value = table.num_rows
        offsets = {("topic", 0): (30, 42)}  # (first, last) in the pending buffer
        return sink, cfg, kafka, table, offsets

    @patch("millpond.main.time")
    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_commit_failure_raises_after_retries(self, mock_metrics, mock_server, mock_time):
        mock_time.monotonic.return_value = 0.0
        sink, cfg, kafka, table, offsets = self._make_flush_args()
        kafka.commit.side_effect = KafkaException("broker unavailable")

        with pytest.raises(KafkaException):
            _flush(sink, cfg, kafka, table, 100, 2, offsets, 1.0)

        assert kafka.commit.call_count == 3
        # Each failed attempt increments the offset_commit error counter
        commit_calls = [
            c for c in mock_metrics.errors_total.labels.call_args_list if c.kwargs.get("type") == "offset_commit"
        ]
        assert len(commit_calls) == 3

    @patch("millpond.main.time")
    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_commit_succeeds_after_retry(self, mock_metrics, mock_server, mock_time):
        mock_time.monotonic.return_value = 0.0
        sink, cfg, kafka, table, offsets = self._make_flush_args()
        kafka.commit.side_effect = [KafkaException("transient"), None]

        # Should not raise — commit succeeds on second attempt
        _flush(sink, cfg, kafka, table, 100, 2, offsets, 1.0)
        assert kafka.commit.call_count == 2

    @patch("millpond.main.time")
    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_commit_partition_error_retries_and_surfaces(self, mock_metrics, mock_server, mock_time):
        from types import SimpleNamespace

        mock_time.monotonic.return_value = 0.0
        sink, cfg, kafka, table, _offsets = self._make_flush_args()
        offsets = {("topic", 0): (30, 42), ("topic", 1): (0, 5)}
        ok = SimpleNamespace(topic="topic", partition=0, offset=43, error=None)
        failed = SimpleNamespace(topic="topic", partition=1, offset=6, error="not leader")
        kafka.commit.side_effect = [[ok, failed], [ok, failed], [ok, failed]]
        with pytest.raises(KafkaException, match=r"topic\[1\]@6: not leader"):
            _flush(sink, cfg, kafka, table, 100, 2, offsets, 1.0)
        assert kafka.commit.call_count == 3

        kafka.commit.side_effect = [
            [ok, failed],
            [ok, SimpleNamespace(topic="topic", partition=1, offset=6, error=None)],
        ]
        _flush(sink, cfg, kafka, table, 100, 2, offsets, 1.0)
        assert kafka.commit.call_count == 5

    @patch("millpond.main.metrics")
    def test_runtime_commit_verification_stops_before_replacement_topic_commit(self, mock_metrics):
        from confluent_kafka import TopicPartition

        from millpond import main as main_module
        from millpond import recovery

        kafka = MagicMock()
        tp = TopicPartition("topic", 0, 5)

        def verify(_offsets):
            raise recovery.UnsupportedRecoveryTransformError("Kafka stream identity changed")

        with pytest.raises(recovery.UnsupportedRecoveryTransformError, match="stream identity"):
            main_module._commit_kafka_offsets(kafka, [tp], verify=verify)
        kafka.commit.assert_not_called()

    @patch("millpond.main.metrics")
    def test_runtime_commit_verification_checks_topic_incarnation_before_commit(self, mock_metrics):
        from confluent_kafka import TopicPartition

        from millpond import main as main_module
        from millpond import recovery

        kafka = MagicMock()
        recovery_obj = MagicMock(scope=MagicMock(stream_identity="cluster:topic-old"))
        admin = MagicMock()
        tp = TopicPartition("topic", 0, 5)
        with patch(
            "millpond.main.consumer.resolve_stream_identity",
            return_value="cluster:topic-new",
        ) as resolve:
            with pytest.raises(recovery.UnsupportedRecoveryTransformError, match="stream identity"):
                main_module._commit_kafka_offsets(
                    kafka,
                    [tp],
                    verify=lambda tps: main_module._verify_recovery_stream_identity(
                        recovery_obj, admin, [item.topic for item in tps]
                    ),
                )
        resolve.assert_called_once_with(admin, "topic")
        kafka.commit.assert_not_called()

    @patch("millpond.main.metrics")
    def test_sparse_only_commit_verification_stops_before_replacement_topic_commit(self, mock_metrics):
        from types import SimpleNamespace

        from millpond import main as main_module
        from millpond import recovery

        kafka = MagicMock()
        fake_recovery = MagicMock(token=object())
        fake_recovery.checkpoint.return_value = SimpleNamespace(committed_offset=3)
        sparse_progress = {("topic", 0)}

        def verify(_offsets):
            raise recovery.UnsupportedRecoveryTransformError("Kafka stream identity changed")

        with pytest.raises(recovery.UnsupportedRecoveryTransformError, match="stream identity"):
            main_module._commit_sparse_progress(
                fake_recovery,
                kafka,
                sparse_progress,
                {},
                verify=verify,
            )
        fake_recovery.advance_checkpoints.assert_called_once_with([("topic", 0)])
        kafka.commit.assert_not_called()
        assert sparse_progress == set()

    def test_partition_eof_is_not_a_position_error(self):
        from confluent_kafka import KafkaError

        from millpond.main import _is_partition_eof

        assert _is_partition_eof(KafkaError(KafkaError._PARTITION_EOF))
        assert not _is_partition_eof(KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART))

    @patch("millpond.main.time")
    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_commit_retry_exponential_backoff(self, mock_metrics, mock_server, mock_time):
        mock_time.monotonic.return_value = 0.0
        sink, cfg, kafka, table, offsets = self._make_flush_args()
        kafka.commit.side_effect = [KafkaException("fail"), KafkaException("fail"), None]

        _flush(sink, cfg, kafka, table, 100, 2, offsets, 1.0)
        delays = [c.args[0] for c in mock_time.sleep.call_args_list]
        assert delays == [0.5, 1.0]

    @patch("millpond.main.time")
    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_write_failure_does_not_increment_offset_commit_error(self, mock_metrics, mock_server, mock_time):
        sink, cfg, kafka, table, offsets = self._make_flush_args()
        sink.write.side_effect = OSError("S3 timeout")

        with pytest.raises(OSError):
            _flush(sink, cfg, kafka, table, 100, 2, offsets, 1.0)

        # offset_commit error should NOT have been incremented
        commit_calls = [
            c for c in mock_metrics.errors_total.labels.call_args_list if c.kwargs.get("type") == "offset_commit"
        ]
        assert len(commit_calls) == 0

    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_successful_flush_records_write_metrics(self, mock_metrics, mock_server):
        sink, cfg, kafka, table, offsets = self._make_flush_args()

        _flush(sink, cfg, kafka, table, 100, 2, offsets, 1.0, trigger="size")

        mock_metrics.records_written_total.inc.assert_called_once_with(2)
        mock_metrics.batches_flushed_total.labels.assert_called_once_with(trigger="size")
        mock_metrics.batches_flushed_total.labels.return_value.inc.assert_called_once()


class TestArrowConversionTiming:
    """Arrow conversion time should be tracked via a histogram metric."""

    @patch("millpond.main.metrics")
    @patch("millpond.main.arrow_converter")
    def test_conversion_time_observed(self, mock_converter, mock_metrics):
        """convert() duration should be observed on the histogram."""
        mock_converter.convert.return_value = pa.table({"a": [1]})

        table = _convert_batch([b'{"a": 1}'])
        assert table is not None
        mock_metrics.arrow_conversion_seconds.observe.assert_called_once()
        observed = mock_metrics.arrow_conversion_seconds.observe.call_args[0][0]
        assert isinstance(observed, float)
        assert observed >= 0

    @patch("millpond.main.metrics")
    @patch("millpond.main.arrow_converter")
    def test_the_sinks_json_text_columns_reach_the_converter(self, mock_converter, _metrics):
        # The hoglake sink names its live variant columns; a sink without
        # the hook (DuckLake) gives the converter an empty set.
        mock_converter.convert.return_value = pa.table({"a": [1]})
        hoglake_like = MagicMock(spec=["json_text_columns"])
        hoglake_like.json_text_columns.return_value = frozenset({"properties"})
        _convert_batch([b"{}"], hoglake_like)
        assert mock_converter.convert.call_args.kwargs["json_text_columns"] == frozenset({"properties"})
        _convert_batch([b"{}"], MagicMock(spec=["write"]))
        assert mock_converter.convert.call_args.kwargs["json_text_columns"] == frozenset()
        _convert_batch([b"{}"])
        assert mock_converter.convert.call_args.kwargs["json_text_columns"] == frozenset()

    @patch("millpond.main.metrics")
    @patch("millpond.main.arrow_converter")
    def test_conversion_time_not_observed_when_none(self, mock_converter, mock_metrics):
        """If convert() returns None, no timing should be observed."""
        mock_converter.convert.return_value = None

        table = _convert_batch([b"garbage"])
        assert table is None
        mock_metrics.arrow_conversion_seconds.observe.assert_not_called()


class _StagedMessage:
    def __init__(self, topic, partition, offset, value):
        self._topic = topic
        self._partition = partition
        self._offset = offset
        self._value = value

    def error(self):
        return None

    def topic(self):
        return self._topic

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset

    def value(self):
        return self._value


class _StagedKafka:
    def __init__(self, polls, shutdown_on_call, shutdown):
        self._polls = list(polls)
        self._shutdown_on_call = shutdown_on_call
        self._shutdown = shutdown
        self.calls = 0
        self.commits = []
        self.closed = False

    def consume(self, num_messages, timeout):
        self.calls += 1
        if self.calls == self._shutdown_on_call:
            self._shutdown()
        return self._polls.pop(0) if self._polls else []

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
        self.closed = True


class _RecordingSink:
    generation = "0e0b6c8e-0000-0000-0000-000000000001"

    def __init__(self):
        self.writes = []
        self.closed = False

    def require_columns(self, columns):
        pass

    def require_columns_when_present(self, columns):
        pass

    def prepare_staged_generation(self, schema):
        return self.generation

    def staged_generation(self):
        return self.generation

    def live_staged_generation(self):
        return self.generation

    def reconcile_staged_receipt(self, commit_key, *, expected_table_uuid=None):
        return False

    def staged_commit_key(self, table_uuid, kafka_offsets, identities, *, stream_identity=None):
        return f"recording:{table_uuid}:{stream_identity}:{kafka_offsets}:{identities}"

    def destination_scope(self):
        from millpond.recovery import DestinationScope

        return DestinationScope("catalog", self.generation, self.generation, "events_json")

    def row_exactness_problem(self, batch):
        return None

    def write(self, batch, *, expected_table_uuid=None, **kwargs):
        self.writes.append((batch, kwargs))
        on_submit = kwargs.get("on_commit_submit")
        if on_submit is not None:
            on_submit()
        return batch.num_rows

    def reset_caches(self):
        pass

    def close(self):
        self.closed = True


def _run_staged_main(
    monkeypatch,
    polls,
    *,
    shutdown_on_call,
    flush_size,
    receipt_lookup=None,
    lag_calls=None,
    flush_calls=None,
    kafka_factory=None,
    inner_sink=None,
    health=None,
):
    handlers = {}

    def capture_signal(sig, handler):
        handlers[sig] = handler

    def trigger_shutdown():
        handlers[signal.SIGTERM](signal.SIGTERM, None)

    kafka = (
        kafka_factory(trigger_shutdown)
        if kafka_factory is not None
        else _StagedKafka(polls, shutdown_on_call, trigger_shutdown)
    )
    inner = inner_sink if inner_sink is not None else _RecordingSink()
    sink = staged.StagedSink(inner, receipt_lookup=receipt_lookup or (lambda keys: ()))
    cfg = MagicMock()
    for key, value in {
        "clock_receipts_dsn": "postgresql://readonly",
        "recovery_state_path": "/tmp/millpond-staged-test-recovery.db",
        "replica_count": 1,
        "destination": "hoglake",
        "topic": "events_json",
        "table_label": "events",
        "broker_source": "test",
        "http_port": 0,
        "posthog_project_token": None,
        "flush_interval_s": 3600.0,
        "flush_size": flush_size,
        "consume_batch_size": 100,
        "auto_offset_reset": "earliest",
        "sort_by": None,
        "typed_columns": None,
        "column_defaults": None,
        "filter_keep_field": None,
        "filter_drop_field": None,
    }.items():
        setattr(cfg, key, value)

    consumer = MagicMock()
    consumer.create.return_value = kafka
    consumer.make_admin_client.return_value = MagicMock()
    consumer.resolve_stream_identity.return_value = "stream-test"
    monkeypatch.setattr(main_module, "config", MagicMock(load=MagicMock(return_value=cfg)))
    monkeypatch.setattr(main_module, "metrics", MagicMock())
    monkeypatch.setattr(main_module, "logging_config", MagicMock())
    server_mock = MagicMock()
    if health is not None:
        server_mock.health = health
    monkeypatch.setattr(main_module, "server", server_mock)
    monkeypatch.setattr(main_module, "consumer", consumer)
    monkeypatch.setattr(main_module, "backpressure", MagicMock())
    monkeypatch.setattr(main_module, "include_values", MagicMock())
    monkeypatch.setattr(main_module, "_build_sink", lambda cfg, *, stream_identity=None: sink)
    if flush_calls is not None:

        def capture_flush(_sink, _cfg, _kafka, consolidated, *_args, **_kwargs):
            flush_calls.append(
                consolidated.table if isinstance(consolidated, staged.StagedConversion) else consolidated
            )

        monkeypatch.setattr(main_module, "_flush", capture_flush)
    real_open = main_module.recovery_mod.RecoveryController.open

    def open_recovery(_state_path, sink_arg, owner_id, **kwargs):
        return real_open(":memory:", sink_arg, owner_id, reconcile_wait_s=0, **kwargs)

    monkeypatch.setattr(main_module.recovery_mod.RecoveryController, "open", open_recovery)

    def seed_offsets(_recovery, _kafka, _cfg, _admin):
        positions = {}
        for poll in (*polls, *getattr(_kafka, "_polls", ())):
            for msg in poll:
                if msg.error() is not None:
                    continue
                key = (msg.topic(), msg.partition())
                positions[key] = min(positions.get(key, msg.offset()), msg.offset())
        if not positions and kafka_factory is not None:
            for tp in _kafka.assignment():
                positions[(tp.topic, tp.partition)] = 0
        return positions

    monkeypatch.setattr(main_module, "_seed_recovery_checkpoints", seed_offsets)
    if lag_calls is not None:

        def record_lag(_kafka, _admin, positions, _reset):
            lag_calls.append([(tp.topic, tp.partition, tp.offset) for tp in positions])

        monkeypatch.setattr(main_module, "_update_lag_metrics", record_lag)
    else:
        monkeypatch.setattr(main_module, "_update_lag_metrics", lambda *args, **kwargs: None)
    monkeypatch.setattr(signal, "signal", capture_signal)

    assert main_module.main() == 0
    return kafka, inner


class TestStagedMainWiring:
    def test_main_requires_durable_recovery_for_staged_mode(self, monkeypatch):
        cfg = MagicMock()
        cfg.clock_receipts_dsn = "postgresql://readonly"
        cfg.recovery_state_path = None
        cfg.destination = "hoglake"
        cfg.filter_keep_field = None
        cfg.filter_drop_field = None
        cfg.replica_count = 1
        monkeypatch.setattr(main_module, "config", MagicMock(load=MagicMock(return_value=cfg)))
        monkeypatch.setattr(main_module, "logging_config", MagicMock())
        with pytest.raises(RuntimeError, match="durable recovery"):
            main_module.main()

    @patch("millpond.main.metrics")
    def test_convert_staged_batch_returns_table_and_observes(self, mock_metrics):
        table = _convert_staged_batch([b'{"team_id":7,"source_id":"s","copy_id":"c","event":"e"}'])

        assert table is not None
        assert table.column("source_id").to_pylist() == ["s"]
        mock_metrics.arrow_conversion_seconds.observe.assert_called_once()

    @patch("millpond.main.metrics")
    def test_conversion_rejections_hold_without_offsets_or_buffer_clear(self, mock_metrics):
        buffer = _StagedConversionBuffer()
        buffer.add(b'{"team_id":7,"source_id":"s","copy_id":"c"}', "t", 0, 10)
        buffer.add(b'{"team_id":7,"source_id":"","copy_id":"c"}', "t", 0, 11)
        offsets = {}

        with pytest.raises(staged.StagingConversionHeld) as held:
            _convert_staged_buffer(buffer, MagicMock(spec=["write"]), MagicMock(typed_columns=None), offsets)

        assert held.value.hold_reason == "staging_conversion"
        assert "invalid_source_id=1" in str(held.value)
        assert offsets == {}
        assert buffer.held is True
        assert buffer.deliveries == [("t", 0, 10), ("t", 0, 11)]

    @patch("millpond.main.metrics")
    def test_conversion_exception_is_held_without_checkpoint(self, mock_metrics):
        buffer = _StagedConversionBuffer()
        buffer.add(b"not json", "t", 0, 5)
        offsets = {}

        with pytest.raises(staged.StagingConversionHeld) as held:
            _convert_staged_buffer(buffer, MagicMock(spec=["write"]), MagicMock(typed_columns=None), offsets)

        assert "json_parse=1" in str(held.value)
        assert offsets == {}
        assert buffer.held is True

    @patch("millpond.main.metrics")
    def test_convert_staged_buffer_returns_validated_copy_ids_and_deliveries_once(self, mock_metrics, monkeypatch):
        buffer = _StagedConversionBuffer()
        buffer.add(b'{"team_id":7,"source_id":"s1","copy_id":"c1","event":"e"}', "t", 0, 10)
        buffer.add(b'{"team_id":7,"source_id":"s2","copy_id":"c2","event":"e"}', "t", 0, 11)
        offsets = {}
        original = staged.StagedSink.row_copy_ids
        calls = []

        def counting(table):
            calls.append(1)
            return original(table)

        monkeypatch.setattr(staged.StagedSink, "row_copy_ids", staticmethod(counting))
        copy_ids = []
        deliveries = []
        table = _convert_staged_buffer(
            buffer,
            MagicMock(spec=["write"]),
            MagicMock(typed_columns=None),
            offsets,
            copy_ids_out=copy_ids,
            deliveries_out=deliveries,
        )

        assert table is not None and table.num_rows == 2
        assert copy_ids == ["c1", "c2"]
        assert deliveries == [("t", 0, 10), ("t", 0, 11)]
        assert len(calls) == 1
        assert offsets == {("t", 0): (10, 11)}

    @patch("millpond.main.metrics")
    def test_clean_poll_then_fully_rejected_poll_keeps_rejected_offset_buffered(self, mock_metrics):
        buffer = _StagedConversionBuffer()
        sink = MagicMock(spec=["write"])
        cfg = MagicMock(typed_columns=None)
        offsets = {}
        buffer.add(b'{"team_id":7,"source_id":"s1","copy_id":"c1","event":"e"}', "t", 0, 10)

        table = _convert_staged_buffer(buffer, sink, cfg, offsets)

        assert table is not None
        assert table.num_rows == 1
        assert offsets == {("t", 0): (10, 10)}
        assert not buffer.held

        buffer.add(b"not json", "t", 0, 11)
        with pytest.raises(staged.StagingConversionHeld, match="json_parse=1"):
            _convert_staged_buffer(buffer, sink, cfg, offsets)

        assert offsets == {("t", 0): (10, 10)}
        assert buffer.held is True
        assert buffer.values == [b"not json"]
        assert buffer.deliveries == [("t", 0, 11)]

    def test_typed_coercion_cannot_erase_uuid_before_validation(self):
        buffer = _StagedConversionBuffer()
        buffer.add(
            b'{"team_id":7,"source_id":"s1","copy_id":"c1","uuid":"not-a-uuid"}',
            "t",
            0,
            10,
        )
        cfg = MagicMock(typed_columns=(("uuid", "uuid"),), column_defaults=None)
        offsets = {}

        with pytest.raises(staged.StagingConversionHeld, match="typed coercion would erase supplied uuid"):
            _convert_staged_buffer(buffer, MagicMock(spec=["write"]), cfg, offsets)

        assert offsets == {}
        assert buffer.held is True
        assert buffer.deliveries == [("t", 0, 10)]

    def test_typed_coercion_cannot_change_uuid_through_bigint_pin(self):
        buffer = _StagedConversionBuffer()
        buffer.add(
            b'{"team_id":7,"source_id":"s1","copy_id":"c1","uuid":"0007"}',
            "t",
            0,
            10,
        )
        cfg = MagicMock(typed_columns=(("uuid", "bigint"),), column_defaults=None)
        offsets = {}

        with pytest.raises(staged.StagingConversionHeld, match="typed coercion would change supplied uuid"):
            _convert_staged_buffer(buffer, MagicMock(spec=["write"]), cfg, offsets)

        assert offsets == {}
        assert buffer.held is True
        assert buffer.deliveries == [("t", 0, 10)]

    def test_typed_uuid_coercion_preserves_canonical_identity(self):
        buffer = _StagedConversionBuffer()
        buffer.add(
            b'{"team_id":7,"source_id":"s1","copy_id":"c1","uuid":"018f3c7e-6b2a-7c3d-9e4f-5a6b7c8d9e0f"}',
            "t",
            0,
            10,
        )
        cfg = MagicMock(typed_columns=(("uuid", "uuid"),), column_defaults=None)
        offsets = {}

        table = _convert_staged_buffer(buffer, MagicMock(spec=["write"]), cfg, offsets)

        assert table is not None
        assert table.schema.field("uuid").type == pa.uuid()
        assert offsets == {("t", 0): (10, 10)}

    @patch("millpond.main.metrics")
    def test_mixed_integer_and_boolean_batch_holds_without_raising(self, mock_metrics):
        messages = [
            b'{"team_id":7,"source_id":"s1","copy_id":"c1","event":1}',
            b'{"team_id":7,"source_id":"s2","copy_id":"c2","event":true}',
        ]

        with pytest.raises(staged.StagingConversionHeld, match="unsupported_payload=2"):
            _convert_staged_batch(messages)

        reverse = _convert_staged_batch(list(reversed(messages)))
        assert reverse is not None
        assert reverse.column("event").to_pylist() == ["True", "1"]

    def test_valid_staged_buffer_merges_offsets_and_clears(self):
        buffer = _StagedConversionBuffer()
        buffer.add(b'{"team_id":7,"source_id":"s1","copy_id":"c1"}', "t", 0, 10)
        buffer.add(b'{"team_id":7,"source_id":"s2","copy_id":"c2"}', "t", 0, 12)
        offsets = {}

        table = _convert_staged_buffer(buffer, MagicMock(spec=["write"]), MagicMock(typed_columns=None), offsets)

        assert table is not None
        assert table.num_rows == 2
        assert offsets == {("t", 0): (10, 12)}
        assert not buffer.held
        assert buffer.values == []
        assert buffer.deliveries == []

    def test_build_sink_wraps_staged_sink_when_configured(self):
        inner = MagicMock(
            spec=[
                "require_columns",
                "require_columns_when_present",
                "prepare_staged_generation",
                "write",
                "reset_caches",
                "close",
            ]
        )
        cfg = MagicMock(clock_receipts_dsn="postgresql://readonly")

        with (
            patch("millpond.main.sink_mod.make_sink", return_value=inner) as make_sink,
            patch("millpond.clock_receipts.PostgresClockReceipts") as receipts,
        ):
            wrapped = _build_sink(cfg, stream_identity="stream-1")

        make_sink.assert_called_once_with(cfg, stream_identity="stream-1")
        assert isinstance(wrapped, staged.StagedSink)
        inner.require_columns.assert_called_once_with(
            {
                "team_id": pa.int64(),
                "inserted_at": pa.timestamp("us", tz="UTC"),
                "_source_inserted_at_version": pa.int16(),
            }
        )
        inner.require_columns_when_present.assert_called_once_with(("uuid",))
        receipts.assert_called_once_with("postgresql://readonly")

    def test_build_sink_leaves_default_path_unwrapped(self):
        inner = MagicMock()
        cfg = MagicMock(clock_receipts_dsn=None)

        with patch("millpond.main.sink_mod.make_sink", return_value=inner):
            assert _build_sink(cfg) is inner

    def test_main_ignores_partition_eof_and_processes_following_record(self, monkeypatch):
        class _EofMessage(_StagedMessage):
            def error(self):
                return KafkaError(KafkaError._PARTITION_EOF)

        poll = [
            _EofMessage("events_json", 0, 0, None),
            _StagedMessage(
                "events_json",
                0,
                1,
                b'{"uuid":"a","event":"e","team_id":7,"source_id":"s1","copy_id":"c1"}',
            ),
        ]
        flush_calls = []
        kafka, inner = _run_staged_main(
            monkeypatch,
            [poll],
            shutdown_on_call=2,
            flush_size=10**9,
            flush_calls=flush_calls,
        )

        assert kafka.calls == 2
        assert inner.writes == []
        assert [table.num_rows for table in flush_calls] == [1]

    def test_staged_mode_without_durable_recovery_refuses_startup(self, monkeypatch):
        cfg = MagicMock(
            clock_receipts_dsn="postgresql://readonly",
            recovery_state_path=None,
            destination="hoglake",
        )
        monkeypatch.setattr(main_module, "config", MagicMock(load=MagicMock(return_value=cfg)))
        monkeypatch.setattr(main_module, "metrics", MagicMock())
        monkeypatch.setattr(main_module, "logging_config", MagicMock())

        with pytest.raises(RuntimeError, match="durable recovery"):
            main_module.main()

    def test_staged_coercion_preserves_source_payload_digest(self):
        buffer = _StagedConversionBuffer()
        buffer.add(b'{"team_id":7,"source_id":"s1","copy_id":"c1","event":"e"}', "t", 0, 10)
        offsets = {}
        cfg = MagicMock(typed_columns=(("team_id", "bigint"),), column_defaults=None)

        table = _convert_staged_buffer(buffer, MagicMock(spec=["write"]), cfg, offsets)

        assert table is not None
        assert table.column("team_id").type == pa.int64()
        assert staged.SOURCE_PAYLOAD_COLUMN in table.column_names
        assert table.column(staged.SOURCE_PAYLOAD_COLUMN)[0].as_py()
        assert offsets == {("t", 0): (10, 10)}

    @patch("millpond.main.metrics")
    def test_staged_conversion_row_count_mismatch_holds(self, mock_metrics):
        table = pa.table({"team_id": [7], "source_id": ["s1"], "copy_id": ["c1"]})
        conversion = staged.StagedConversion(table=table, rejections=(None, None))

        with (
            patch("millpond.main.staged.convert", return_value=conversion),
            pytest.raises(staged.StagingConversionHeld, match="converted 1 of 2"),
        ):
            _convert_staged_batch([b"one", b"two"])

    def test_main_normal_flush_holds_incompatible_poll_schemas_without_commit(self, monkeypatch, caplog):
        poll1 = [
            _StagedMessage(
                "events_json",
                0,
                0,
                b'{"uuid":"a","event":"e","team_id":7,"source_id":"s1","copy_id":"c1","extra":1}',
            )
        ]
        poll2 = [
            _StagedMessage(
                "events_json",
                0,
                1,
                b'{"uuid":"b","event":"e","team_id":7,"source_id":"s2","copy_id":"c2","extra":true}',
            )
        ]
        first_table = staged.convert([poll1[0].value()]).table
        assert first_table is not None

        with caplog.at_level(logging.WARNING):
            kafka, inner = _run_staged_main(
                monkeypatch,
                [poll1, poll2, []],
                shutdown_on_call=3,
                flush_size=first_table.nbytes + 1,
            )

        assert kafka.calls == 3
        assert kafka.commits == []
        assert inner.writes == []
        assert "Flush held (reason=staging_conversion)" in caplog.text
        assert "Final flush held" in caplog.text

    def test_main_flushes_before_projection_budget_exceeds_on_sustained_schema(self, monkeypatch):
        from datetime import UTC, datetime

        monkeypatch.setattr(main_module.staged, "MAX_STAGED_PROJECTED_CELLS", 1000)

        def make_poll(start):
            return [
                _StagedMessage(
                    "events_json",
                    0,
                    start + i,
                    (
                        f'{{"uuid":"u{start + i}","event":"e","team_id":7,'
                        f'"source_id":"s{start + i}","copy_id":"c{start + i}",'
                        '"a":1,"b":2,"c":3,"d":4}'
                    ).encode(),
                )
                for i in range(100)
            ]

        clock = datetime(2026, 3, 1, tzinfo=UTC)

        def lookup(keys):
            return [
                staged.Receipt(int(key.team_id), key.target_generation, key.source_id, key.copy_id, clock, 1)
                for key in keys
            ]

        kafka, inner = _run_staged_main(
            monkeypatch,
            [make_poll(0), make_poll(100), make_poll(200)],
            shutdown_on_call=4,
            flush_size=10**9,
            receipt_lookup=lookup,
        )

        assert [len(batch) for batch, _ in inner.writes] == [100, 100, 100]
        assert len(kafka.commits) == 3

    def test_main_bounds_converted_bytes_within_one_poll_and_retains_raw_tail(self, monkeypatch):
        from datetime import UTC, datetime

        monkeypatch.setattr(main_module.staged, "MAX_STAGED_DECODED_BYTES", 400)

        def frame(value: bytes) -> bytes:
            sink = pa.BufferOutputStream()
            with pa.CompressedOutputStream(sink, "lz4") as out:
                out.write(value)
            return sink.getvalue().to_pybytes()

        def message(offset):
            return _StagedMessage(
                "events_json",
                0,
                offset,
                frame(
                    (
                        f'{{"uuid":"u{offset}","event":"e-{"x" * 120}","team_id":7,'
                        f'"source_id":"s{offset}","copy_id":"c{offset}"}}'
                    ).encode()
                ),
            )

        poll = [message(offset) for offset in range(6)]

        def lookup(keys):
            return [
                staged.Receipt(
                    int(key.team_id),
                    key.target_generation,
                    key.source_id,
                    key.copy_id,
                    datetime(2026, 3, 1, tzinfo=UTC),
                    1,
                )
                for key in keys
            ]

        class _Kafka(_StagedKafka):
            def consume(self, num_messages, timeout):
                if num_messages == 1 and timeout == 0.0:
                    return []
                return super().consume(num_messages, timeout)

        kafka, inner = _run_staged_main(
            monkeypatch,
            [],
            shutdown_on_call=0,
            flush_size=1,
            receipt_lookup=lookup,
            kafka_factory=lambda shutdown: _Kafka([poll], 2, shutdown),
        )

        assert sum(batch.num_rows for batch, _ in inner.writes) == 6
        assert len(inner.writes) > 1
        assert max(batch.num_rows for batch, _ in inner.writes) < 6
        assert len(kafka.commits) == len(inner.writes)

    def test_main_services_kafka_between_deferred_flushes_to_keep_liveness(self, monkeypatch):
        from datetime import UTC, datetime
        from types import SimpleNamespace

        monkeypatch.setattr(main_module.staged, "MAX_STAGED_PROJECTED_CELLS", 12)
        clock = SimpleNamespace(now=0.0)
        monkeypatch.setattr(
            main_module,
            "time",
            SimpleNamespace(monotonic=lambda: clock.now, sleep=lambda _seconds: None),
        )

        class _Health:
            def __init__(self):
                self.last_poll = 0.0
                self.polls = 0

            def mark_started(self):
                self.last_poll = clock.now

            def record_poll(self):
                self.last_poll = clock.now
                self.polls += 1

            def record_flush(self):
                pass

        health = _Health()
        ages = []

        class _SlowSink(_RecordingSink):
            def write(self, batch, *, expected_table_uuid=None, **kwargs):
                clock.now += 170.0
                ages.append(clock.now - health.last_poll)
                return super().write(batch, expected_table_uuid=expected_table_uuid, **kwargs)

        class _ServicingKafka(_StagedKafka):
            def __init__(self, polls, shutdown_on_call, shutdown):
                super().__init__(polls, shutdown_on_call, shutdown)
                self.service_calls = 0

            def consume(self, num_messages, timeout):
                if num_messages == 1 and timeout == 0.0:
                    self.service_calls += 1
                    return []
                return super().consume(num_messages, timeout)

        poll = [
            _StagedMessage(
                "events_json",
                0,
                offset,
                (
                    f'{{"uuid":"u{offset}","event":"e","team_id":7,"source_id":"s{offset}","copy_id":"c{offset}"}}'
                ).encode(),
            )
            for offset in range(6)
        ]

        def lookup(keys):
            return [
                staged.Receipt(
                    int(key.team_id),
                    key.target_generation,
                    key.source_id,
                    key.copy_id,
                    datetime(2026, 3, 1, tzinfo=UTC),
                    1,
                )
                for key in keys
            ]

        kafka, inner = _run_staged_main(
            monkeypatch,
            [],
            shutdown_on_call=0,
            flush_size=10**9,
            receipt_lookup=lookup,
            kafka_factory=lambda shutdown: _ServicingKafka([poll], 2, shutdown),
            inner_sink=_SlowSink(),
            health=health,
        )

        assert [batch.num_rows for batch, _ in inner.writes] == [2, 2, 2]
        assert ages == [170.0, 170.0, 170.0]
        assert all(age < 480.0 for age in ages)
        assert kafka.service_calls >= 2
        assert health.polls >= 3

    def test_main_service_fetch_is_retained_and_offsets_wait_for_its_flush(self, monkeypatch):
        from datetime import UTC, datetime

        monkeypatch.setattr(main_module.staged, "MAX_STAGED_PROJECTED_CELLS", 12)

        class _ServicingKafka(_StagedKafka):
            def __init__(self, polls, shutdown_on_call, shutdown, service_message):
                super().__init__(polls, shutdown_on_call, shutdown)
                self.service_messages = [service_message]
                self.service_calls = 0

            def consume(self, num_messages, timeout):
                if num_messages == 1 and timeout == 0.0:
                    self.service_calls += 1
                    return [self.service_messages.pop(0)] if self.service_messages else []
                return super().consume(num_messages, timeout)

        poll = [
            _StagedMessage(
                "events_json",
                0,
                offset,
                (
                    f'{{"uuid":"u{offset}","event":"e","team_id":7,"source_id":"s{offset}","copy_id":"c{offset}"}}'
                ).encode(),
            )
            for offset in range(4)
        ]
        serviced = _StagedMessage(
            "events_json",
            0,
            4,
            b'{"uuid":"u4","event":"serviced","team_id":7,"source_id":"s4","copy_id":"c4"}',
        )

        def lookup(keys):
            return [
                staged.Receipt(
                    int(key.team_id),
                    key.target_generation,
                    key.source_id,
                    key.copy_id,
                    datetime(2026, 3, 1, tzinfo=UTC),
                    1,
                )
                for key in keys
            ]

        kafka, inner = _run_staged_main(
            monkeypatch,
            [],
            shutdown_on_call=0,
            flush_size=10**9,
            receipt_lookup=lookup,
            kafka_factory=lambda shutdown: _ServicingKafka([poll], 2, shutdown, serviced),
            inner_sink=_RecordingSink(),
        )

        assert [batch.num_rows for batch, _ in inner.writes] == [2, 2, 1]
        assert inner.writes[-1][0].column("event").to_pylist() == ["serviced"]
        committed = [[(tp.partition, tp.offset) for tp in offsets] for offsets, _asynchronous in kafka.commits]
        assert committed == [[(0, 2)], [(0, 4)], [(0, 5)]]
        assert kafka.service_calls >= 1

    def test_main_service_fetch_tracks_recovery_position_before_later_poll(self, monkeypatch):
        from datetime import UTC, datetime

        monkeypatch.setattr(main_module.staged, "MAX_STAGED_PROJECTED_CELLS", 12)

        class _ServicingKafka(_StagedKafka):
            def __init__(self, polls, shutdown_on_call, shutdown, service_message):
                super().__init__(polls, shutdown_on_call, shutdown)
                self.service_messages = [service_message]
                self.service_calls = 0

            def consume(self, num_messages, timeout):
                if num_messages == 1 and timeout == 0.0:
                    self.service_calls += 1
                    return [self.service_messages.pop(0)] if self.service_messages else []
                return super().consume(num_messages, timeout)

        def message(offset):
            return _StagedMessage(
                "events_json",
                0,
                offset,
                (
                    f'{{"uuid":"u{offset}","event":"e{offset}","team_id":7,'
                    f'"source_id":"s{offset}","copy_id":"c{offset}"}}'
                ).encode(),
            )

        poll = [message(offset) for offset in range(4)]
        serviced = message(4)
        poll_after = [message(5)]

        def lookup(keys):
            return [
                staged.Receipt(
                    int(key.team_id),
                    key.target_generation,
                    key.source_id,
                    key.copy_id,
                    datetime(2026, 3, 1, tzinfo=UTC),
                    1,
                )
                for key in keys
            ]

        kafka, inner = _run_staged_main(
            monkeypatch,
            [],
            shutdown_on_call=3,
            flush_size=10**9,
            receipt_lookup=lookup,
            kafka_factory=lambda shutdown: _ServicingKafka([poll, poll_after], 3, shutdown, serviced),
            inner_sink=_RecordingSink(),
        )

        assert kafka.service_calls >= 1
        events = [event for batch, _ in inner.writes for event in batch.column("event").to_pylist()]
        assert sorted(events) == [f"e{offset}" for offset in range(6)]
        committed = [[(tp.partition, tp.offset) for tp in offsets] for offsets, _asynchronous in kafka.commits]
        assert committed[-1] == [(0, 6)]

    def test_held_flush_resumes_after_deferred_deliveries_and_consumes_newer_records(self, monkeypatch):
        from datetime import UTC, datetime

        from confluent_kafka import TopicPartition

        from millpond import sink as sink_mod

        monkeypatch.setattr(main_module.staged, "MAX_STAGED_PROJECTED_CELLS", 11)
        original_hold = main_module._FlushHold
        monkeypatch.setattr(main_module, "_FlushHold", lambda: original_hold(recheck_s=0.0))

        class _HoldOnceSink(_RecordingSink):
            def __init__(self):
                super().__init__()
                self.hold_once = True

            def write(self, batch, *, expected_table_uuid=None, **kwargs):
                if self.hold_once:
                    self.hold_once = False
                    exc = sink_mod.FlushHeld("hold once")
                    exc.hold_reason = "test_hold"
                    raise exc
                return super().write(batch, expected_table_uuid=expected_table_uuid, **kwargs)

        inner = _HoldOnceSink()

        def message(offset, event):
            return _StagedMessage(
                "events_json",
                0,
                offset,
                (
                    f'{{"uuid":"u{offset}","event":"{event}","team_id":7,'
                    f'"source_id":"s{offset}","copy_id":"c{offset}"}}'
                ).encode(),
            )

        records = [message(0, "a"), message(1, "b"), message(2, "c")]

        class _SeekAwareKafka:
            def __init__(self, shutdown):
                self._position = 0
                self.paused = False
                self.seeks = []
                self.commits = []
                self.calls = 0
                self._shutdown = shutdown

            def consume(self, num_messages, timeout):
                self.calls += 1
                if self.calls == 5:
                    self._shutdown()
                    return []
                if self.paused or self._position >= len(records):
                    return []
                msg = records[self._position]
                self._position += 1
                return [msg]

            def assignment(self):
                return [TopicPartition("events_json", 0)]

            def position(self, tps):
                return [TopicPartition("events_json", 0, self._position)]

            def pause(self, tps):
                self.paused = True

            def resume(self, tps):
                self.paused = False

            def seek(self, tp):
                self.seeks.append(tp.offset)
                self._position = tp.offset

            def commit(self, *, offsets, asynchronous):
                self.commits.append([(tp.partition, tp.offset) for tp in offsets])

            def close(self):
                pass

        def lookup(keys):
            return [
                staged.Receipt(
                    int(key.team_id),
                    key.target_generation,
                    key.source_id,
                    key.copy_id,
                    datetime(2026, 3, 1, tzinfo=UTC),
                    1,
                )
                for key in keys
            ]

        kafka, inner = _run_staged_main(
            monkeypatch,
            [],
            shutdown_on_call=0,
            flush_size=10**9,
            receipt_lookup=lookup,
            kafka_factory=_SeekAwareKafka,
            inner_sink=inner,
        )

        assert [batch.column("event").to_pylist() for batch, _ in inner.writes] == [["a"], ["b"], ["c"]]
        assert kafka.seeks == [2]
        assert kafka.commits == [[(0, 1)], [(0, 2)], [(0, 3)]]

    def test_sparse_evidence_verifies_stream_identity_before_recording(self, monkeypatch):
        order = []
        tombstone = _StagedMessage("events_json", 0, 0, None)

        def verify(_recovery, _admin, topics):
            order.append(("verify", tuple(topics)))

        original_record = main_module.recovery_mod.RecoveryController.record_sparse_ranges

        def record(self, spans, *, source_confirmed=False):
            order.append(("record", list(spans)))
            return original_record(self, spans, source_confirmed=source_confirmed)

        monkeypatch.setattr(main_module, "_verify_recovery_stream_identity", verify)
        monkeypatch.setattr(main_module.recovery_mod.RecoveryController, "record_sparse_ranges", record)
        _run_staged_main(
            monkeypatch,
            [[tombstone], []],
            shutdown_on_call=2,
            flush_size=10**9,
        )

        assert order[0] == ("verify", ("events_json",))
        assert order[1][0] == "record"

    def test_main_splits_full_poll_over_decoded_budget_and_publishes_all_rows(self, monkeypatch):
        from datetime import UTC, datetime

        monkeypatch.setattr(main_module.staged, "MAX_STAGED_DECODED_BYTES", 400)

        def message(offset, event):
            return _StagedMessage(
                "events_json",
                0,
                offset,
                (
                    f'{{"uuid":"u{offset}","event":"{event}-{"x" * 120}","team_id":7,'
                    f'"source_id":"s{offset}","copy_id":"c{offset}"}}'
                ).encode(),
            )

        poll = [message(0, "a"), message(1, "b"), message(2, "c")]

        def lookup(keys):
            return [
                staged.Receipt(
                    int(key.team_id),
                    key.target_generation,
                    key.source_id,
                    key.copy_id,
                    datetime(2026, 3, 1, tzinfo=UTC),
                    1,
                )
                for key in keys
            ]

        kafka, inner = _run_staged_main(
            monkeypatch,
            [poll],
            shutdown_on_call=2,
            flush_size=10**9,
            receipt_lookup=lookup,
        )

        assert [batch.num_rows for batch, _ in inner.writes] == [3]
        assert len(kafka.commits) == 1
        committed, asynchronous = kafka.commits[0]
        assert [(tp.partition, tp.offset) for tp in committed] == [(0, 3)]
        assert asynchronous is False

    def test_main_splits_full_poll_over_json_allocation_budget(self, monkeypatch):
        from datetime import UTC, datetime

        monkeypatch.setattr(main_module.staged, "MAX_STAGED_JSON_ALLOCATIONS", 2500)

        def message(offset):
            values = ",".join("0" for _ in range(1200))
            return _StagedMessage(
                "events_json",
                0,
                offset,
                (
                    f'{{"uuid":"u{offset}","event":"e","team_id":7,'
                    f'"source_id":"s{offset}","copy_id":"c{offset}","values":[{values}]}}'
                ).encode(),
            )

        poll = [message(index) for index in range(4)]

        def lookup(keys):
            return [
                staged.Receipt(
                    int(key.team_id),
                    key.target_generation,
                    key.source_id,
                    key.copy_id,
                    datetime(2026, 3, 1, tzinfo=UTC),
                    1,
                )
                for key in keys
            ]

        kafka, inner = _run_staged_main(
            monkeypatch,
            [poll],
            shutdown_on_call=2,
            flush_size=10**9,
            receipt_lookup=lookup,
        )

        assert [batch.num_rows for batch, _ in inner.writes] == [4]
        assert len(kafka.commits) == 1
        committed, asynchronous = kafka.commits[0]
        assert [(tp.partition, tp.offset) for tp in committed] == [(0, 4)]
        assert asynchronous is False

    def test_main_splits_poll_on_conversion_memory_budget_for_both_unicode_encodings(self, monkeypatch):
        from datetime import UTC, datetime

        monkeypatch.setattr(main_module.staged, "MAX_STAGED_CONVERSION_MEMORY_BYTES", 350_000)

        def message(source_id, suffix):
            return (
                (
                    f'{{"uuid":"u{source_id}","event":"e","team_id":7,"source_id":"{source_id}",'
                    f'"copy_id":"c{source_id}","properties":{{"blob":"'
                ).encode()
                + b"a" * 100_000
                + suffix
                + b'"}}'
            )

        literal = message("s1", "é".encode())
        escaped = message("s2", b"\\u00e9")
        poll = [
            _StagedMessage("events_json", 0, 0, literal),
            _StagedMessage("events_json", 0, 1, escaped),
        ]

        def lookup(keys):
            return [
                staged.Receipt(
                    int(key.team_id),
                    key.target_generation,
                    key.source_id,
                    key.copy_id,
                    datetime(2026, 3, 1, tzinfo=UTC),
                    1,
                )
                for key in keys
            ]

        kafka, inner = _run_staged_main(
            monkeypatch,
            [poll],
            shutdown_on_call=2,
            flush_size=10**9,
            receipt_lookup=lookup,
        )

        assert [batch.num_rows for batch, _ in inner.writes] == [2]
        assert len(kafka.commits) == 1

    def test_main_splits_projection_budget_and_drains_deferred_before_consuming(self, monkeypatch):
        from datetime import UTC, datetime

        monkeypatch.setattr(main_module.staged, "MAX_STAGED_PROJECTED_CELLS", 12)
        events = []

        class _OrderedKafka(_StagedKafka):
            def consume(self, num_messages, timeout):
                if num_messages == 1 and timeout == 0.0:
                    events.append(("service", self.calls))
                    return []
                events.append(("consume", self.calls + 1))
                return super().consume(num_messages, timeout)

        class _OrderedSink(_RecordingSink):
            def write(self, batch, *, expected_table_uuid=None, **kwargs):
                events.append(("write", batch.num_rows))
                return super().write(batch, expected_table_uuid=expected_table_uuid, **kwargs)

        def make_kafka(shutdown):
            return _OrderedKafka([poll], 2, shutdown)

        poll = [
            _StagedMessage(
                "events_json",
                0,
                offset,
                (
                    f'{{"uuid":"u{offset}","event":"e","team_id":7,"source_id":"s{offset}","copy_id":"c{offset}"}}'
                ).encode(),
            )
            for offset in range(6)
        ]

        def lookup(keys):
            return [
                staged.Receipt(
                    int(key.team_id),
                    key.target_generation,
                    key.source_id,
                    key.copy_id,
                    datetime(2026, 3, 1, tzinfo=UTC),
                    1,
                )
                for key in keys
            ]

        kafka, inner = _run_staged_main(
            monkeypatch,
            [],
            shutdown_on_call=0,
            flush_size=1,
            receipt_lookup=lookup,
            kafka_factory=make_kafka,
            inner_sink=_OrderedSink(),
        )

        assert [batch.num_rows for batch, _ in inner.writes] == [2, 2, 2]
        assert [event for event in events if event[0] == "consume"] == [("consume", 1), ("consume", 2)]
        assert [event for event in events if event[0] == "write"] == [("write", 2)] * 3
        assert events[-1] == ("consume", 2)
        assert sum(1 for event in events if event[0] == "service") >= 2
        assert len(kafka.commits) == 3

    def test_main_split_poll_hold_does_not_publish_earlier_chunks(self, monkeypatch):
        from datetime import UTC, datetime

        monkeypatch.setattr(main_module.staged, "MAX_STAGED_DECODED_BYTES", 400)

        def message(offset, event):
            return _StagedMessage(
                "events_json",
                0,
                offset,
                (
                    f'{{"uuid":"u{offset}","event":"{event}-{"x" * 120}","team_id":7,'
                    f'"source_id":"s{offset}","copy_id":"c{offset}"}}'
                ).encode(),
            )

        poll = [
            message(0, "a"),
            _StagedMessage(
                "events_json",
                0,
                1,
                (f'{{"uuid":"u1","event":"b-{"x" * 180}","team_id":7,"source_id":"s1","copy_id":"c1"}}').encode(),
            ),
            _StagedMessage("events_json", 0, 2, b"not json"),
        ]

        def lookup(keys):
            return [
                staged.Receipt(
                    int(key.team_id),
                    key.target_generation,
                    key.source_id,
                    key.copy_id,
                    datetime(2026, 3, 1, tzinfo=UTC),
                    1,
                )
                for key in keys
            ]

        kafka, inner = _run_staged_main(
            monkeypatch,
            [poll],
            shutdown_on_call=2,
            flush_size=10**9,
            receipt_lookup=lookup,
        )

        assert inner.writes == []
        assert kafka.commits == []

    def test_main_clean_poll_then_fully_rejected_poll_skips_final_flush(self, monkeypatch, caplog):
        poll1 = [
            _StagedMessage(
                "events_json",
                0,
                0,
                b'{"uuid":"a","event":"e","team_id":7,"source_id":"s1","copy_id":"c1"}',
            )
        ]
        poll2 = [_StagedMessage("events_json", 0, 1, b"not json")]

        with caplog.at_level(logging.WARNING):
            kafka, inner = _run_staged_main(
                monkeypatch,
                [poll1, poll2],
                shutdown_on_call=2,
                flush_size=10**9,
            )

        assert kafka.calls == 2
        assert kafka.commits == []
        assert inner.writes == []
        assert "held in conversion" in caplog.text
        assert "Skipping final flush" in caplog.text

    def test_main_samples_lag_while_raw_conversion_is_held(self, monkeypatch):
        monkeypatch.setattr(main_module.time, "monotonic", lambda: 100.0)
        poll = [_StagedMessage("events_json", 0, 0, b"not json")]
        lag_calls = []

        kafka, inner = _run_staged_main(
            monkeypatch,
            [poll],
            shutdown_on_call=2,
            flush_size=10**9,
            lag_calls=lag_calls,
        )

        assert kafka.commits == []
        assert inner.writes == []
        assert lag_calls
        assert ("events_json", 0, 0) in lag_calls[0]

    def test_main_does_not_parse_scan_rejected_payload_in_chunk_planner(self, monkeypatch):
        from datetime import UTC, datetime

        monkeypatch.setattr(main_module.staged, "MAX_CANONICAL_SCALAR_ELEMENTS", 100)
        parsed = []
        real_memory = main_module.staged._raw_payload_conversion_memory

        def spy(raw):
            parsed.append(raw)
            return real_memory(raw)

        monkeypatch.setattr(main_module.staged, "_raw_payload_conversion_memory", spy)
        valid = _StagedMessage(
            "events_json",
            0,
            0,
            b'{"uuid":"u0","event":"e","team_id":7,"source_id":"s0","copy_id":"c0"}',
        )
        values = b",".join(b"0" for _ in range(200))
        oversized = _StagedMessage(
            "events_json",
            0,
            1,
            b'{"uuid":"u1","event":"e","team_id":7,"source_id":"s1","copy_id":"c1","values":[' + values + b"]}",
        )

        def lookup(keys):
            return [
                staged.Receipt(
                    int(key.team_id),
                    key.target_generation,
                    key.source_id,
                    key.copy_id,
                    datetime(2026, 3, 1, tzinfo=UTC),
                    1,
                )
                for key in keys
            ]

        kafka, inner = _run_staged_main(
            monkeypatch,
            [[valid, oversized]],
            shutdown_on_call=2,
            flush_size=10**9,
            receipt_lookup=lookup,
        )

        assert parsed
        assert all(b'"values"' not in raw for raw in parsed)
        assert inner.writes == []
        assert kafka.commits == []

    def test_main_does_not_parse_over_budget_decoded_payload_in_chunk_planner(self, monkeypatch):
        from datetime import UTC, datetime

        monkeypatch.setattr(main_module.staged, "MAX_STAGED_DECODED_BYTES", 100)
        parsed = []
        real_memory = main_module.staged._raw_payload_conversion_memory

        def spy(raw):
            parsed.append(raw)
            return real_memory(raw)

        monkeypatch.setattr(main_module.staged, "_raw_payload_conversion_memory", spy)
        valid = _StagedMessage(
            "events_json",
            0,
            0,
            b'{"uuid":"u0","event":"e","team_id":7,"source_id":"s0","copy_id":"c0"}',
        )
        oversized = _StagedMessage(
            "events_json",
            0,
            1,
            b'{"uuid":"u1","event":"e","team_id":7,"source_id":"s1","copy_id":"c1","properties":"' + b"x" * 200 + b'"}',
        )

        def lookup(keys):
            return [
                staged.Receipt(
                    int(key.team_id),
                    key.target_generation,
                    key.source_id,
                    key.copy_id,
                    datetime(2026, 3, 1, tzinfo=UTC),
                    1,
                )
                for key in keys
            ]

        kafka, inner = _run_staged_main(
            monkeypatch,
            [[valid, oversized]],
            shutdown_on_call=2,
            flush_size=10**9,
            receipt_lookup=lookup,
        )

        assert parsed
        assert all(b'"properties"' not in raw for raw in parsed)
        assert inner.writes == []
        assert kafka.commits == []

    def test_sink_hold_stays_paused_with_raw_tail_until_flush_succeeds(self, monkeypatch):
        from datetime import UTC, datetime

        from confluent_kafka import TopicPartition

        from millpond import sink as sink_mod

        monkeypatch.setattr(main_module.staged, "MAX_STAGED_DECODED_BYTES", 400)
        original_hold = main_module._FlushHold
        monkeypatch.setattr(main_module, "_FlushHold", lambda: original_hold(recheck_s=0.0))
        events = []
        shutdown_box = {}

        def message(offset):
            return _StagedMessage(
                "events_json",
                0,
                offset,
                (
                    f'{{"uuid":"u{offset}","event":"e-{"x" * 120}","team_id":7,'
                    f'"source_id":"s{offset}","copy_id":"c{offset}"}}'
                ).encode(),
            )

        records = [message(offset) for offset in range(4)]

        class _Kafka:
            def __init__(self, shutdown):
                self._shutdown = shutdown
                self.paused = False
                self.calls = 0
                self.commits = []
                self.service_calls = 0

            def consume(self, num_messages, timeout):
                self.calls += 1
                if self.paused:
                    return []
                if num_messages == 1 and timeout == 0.0:
                    self.service_calls += 1
                    events.append(("service",))
                    return []
                if self.calls == 1:
                    return list(records)
                return []

            def assignment(self):
                return [TopicPartition("events_json", 0)]

            def position(self, tps):
                return [TopicPartition("events_json", 0, 0)]

            def pause(self, tps):
                self.paused = True
                events.append(("pause",))

            def resume(self, tps):
                self.paused = False
                events.append(("resume",))

            def seek(self, tp):
                events.append(("seek", tp.offset))

            def commit(self, *, offsets, asynchronous):
                self.commits.append([(tp.partition, tp.offset) for tp in offsets])

            def close(self):
                pass

        class _HoldOnceSink(_RecordingSink):
            def __init__(self):
                super().__init__()
                self.attempts = 0

            def refresh_for_held_retry(self):
                events.append(("refresh",))

            def write(self, batch, *, expected_table_uuid=None, **kwargs):
                self.attempts += 1
                if self.attempts == 1:
                    events.append(("write_hold", batch.num_rows))
                    exc = sink_mod.FlushHeld("hold once")
                    exc.hold_reason = "test_hold"
                    raise exc
                events.append(("write_ok", batch.num_rows))
                result = super().write(batch, expected_table_uuid=expected_table_uuid, **kwargs)
                shutdown_box["fn"]()
                return result

        def make_kafka(shutdown):
            shutdown_box["fn"] = shutdown
            return _Kafka(shutdown)

        def lookup(keys):
            return [
                staged.Receipt(
                    int(key.team_id),
                    key.target_generation,
                    key.source_id,
                    key.copy_id,
                    datetime(2026, 3, 1, tzinfo=UTC),
                    1,
                )
                for key in keys
            ]

        kafka, inner = _run_staged_main(
            monkeypatch,
            [],
            shutdown_on_call=0,
            flush_size=1,
            receipt_lookup=lookup,
            kafka_factory=make_kafka,
            inner_sink=_HoldOnceSink(),
        )

        assert ("pause",) in events
        assert ("write_hold", 2) in events or any(event[0] == "write_hold" for event in events)
        assert ("refresh",) in events
        assert any(event[0] == "write_ok" for event in events)
        assert not any(event[0] == "service" for event in events)
        write_ok = next(index for index, event in enumerate(events) if event[0] == "write_ok")
        refresh = events.index(("refresh",))
        resume = events.index(("resume",))
        assert refresh < write_ok < resume
        assert len(kafka.commits) == 1
        assert inner.writes and inner.writes[-1][0].num_rows > 0

    def test_pre_poll_staged_drain_release_uses_validated_position_past_tombstone(self, monkeypatch):
        from datetime import UTC, datetime

        from confluent_kafka import TopicPartition

        from millpond import sink as sink_mod

        original_hold = main_module._FlushHold
        monkeypatch.setattr(main_module, "_FlushHold", lambda: original_hold(recheck_s=0.0))
        original_convert = main_module._convert_staged_buffer
        attempts = []

        def hold_first(*args, **kwargs):
            attempts.append(1)
            if len(attempts) == 1:
                exc = sink_mod.FlushHeld("conversion hold")
                exc.hold_reason = "test_hold"
                raise exc
            return original_convert(*args, **kwargs)

        monkeypatch.setattr(main_module, "_convert_staged_buffer", hold_first)
        poll = [
            _StagedMessage(
                "events_json",
                0,
                10,
                b'{"uuid":"u10","event":"e","team_id":7,"source_id":"s10","copy_id":"c10"}',
            ),
            _StagedMessage("events_json", 0, 11, None),
        ]

        class _SeekKafka:
            def __init__(self, shutdown):
                self.shutdown = shutdown
                self.calls = 0
                self.seeks = []
                self.commits = []

            def consume(self, num_messages, timeout):
                self.calls += 1
                if self.calls == 1:
                    return list(poll)
                if self.calls == 2:
                    self.shutdown()
                return []

            def assignment(self):
                return [TopicPartition("events_json", 0)]

            def position(self, tps):
                return [TopicPartition(tp.topic, tp.partition, 12) for tp in tps]

            def pause(self, tps):
                pass

            def resume(self, tps):
                pass

            def seek(self, tp):
                self.seeks.append(tp.offset)

            def commit(self, *, offsets, asynchronous):
                self.commits.append([(tp.partition, tp.offset) for tp in offsets])

            def close(self):
                pass

        def lookup(keys):
            return [
                staged.Receipt(
                    int(key.team_id),
                    key.target_generation,
                    key.source_id,
                    key.copy_id,
                    datetime(2026, 3, 1, tzinfo=UTC),
                    1,
                )
                for key in keys
            ]

        kafka, inner = _run_staged_main(
            monkeypatch,
            [poll],
            shutdown_on_call=2,
            flush_size=1,
            receipt_lookup=lookup,
            kafka_factory=lambda shutdown: _SeekKafka(shutdown),
        )

        assert len(attempts) >= 2
        assert kafka.seeks == [12]
        assert inner.writes

    def test_main_final_flush_holds_incompatible_poll_schemas_without_commit(self, monkeypatch, caplog):
        poll1 = [
            _StagedMessage(
                "events_json",
                0,
                0,
                b'{"uuid":"a","event":"e","team_id":7,"source_id":"s1","copy_id":"c1","extra":1}',
            )
        ]
        poll2 = [
            _StagedMessage(
                "events_json",
                0,
                1,
                b'{"uuid":"b","event":"e","team_id":7,"source_id":"s2","copy_id":"c2","extra":true}',
            )
        ]

        with caplog.at_level(logging.WARNING):
            kafka, inner = _run_staged_main(
                monkeypatch,
                [poll1, poll2],
                shutdown_on_call=2,
                flush_size=10**9,
            )

        assert kafka.calls == 2
        assert kafka.commits == []
        assert inner.writes == []
        assert "Final flush held" in caplog.text

    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_missing_evidence_holds_flush_without_offset_commit(self, mock_metrics, mock_server):
        class _Inner:
            def __init__(self):
                self.writes = []
                self.required = None
                self.required_when_present = None

            def require_columns(self, columns):
                self.required = columns

            def require_columns_when_present(self, columns):
                self.required_when_present = columns

            def prepare_staged_generation(self, schema):
                return "0e0b6c8e-0000-0000-0000-000000000001"

            def write(self, batch, *, expected_table_uuid=None, **kwargs):
                self.writes.append((batch, kwargs))
                return batch.num_rows

            def reset_caches(self):
                pass

            def close(self):
                pass

        inner = _Inner()
        sink = staged.StagedSink(inner, receipt_lookup=lambda keys: ())
        conversion = staged.convert([b'{"team_id":7,"source_id":"s1","copy_id":"c1"}'])
        assert conversion.table is not None
        cfg = MagicMock(sort_by=None, destination="hoglake")
        kafka = MagicMock()

        with pytest.raises(staged.StagingEvidenceHeld):
            _flush(
                sink,
                cfg,
                kafka,
                conversion.table,
                100,
                1,
                {("t", 0): (5, 5)},
                1.0,
            )

        kafka.commit.assert_not_called()
        assert inner.writes == []
        assert inner.required["team_id"] == pa.int64()
        assert inner.required_when_present == ("uuid",)


def _capture_skip_calls(mock_metrics):
    """Bind (reason, count) pairs from records_skipped_total inc() calls.

    The default MagicMock pattern memoizes labels(...) to a single inner
    mock, so inc() calls across distinct reason values land in a flat
    list and the reason→count binding is lost. This helper installs a
    side_effect on labels() so each call returns a fresh counter that
    appends (reason, n) into a shared log. Tests assert on the log
    directly — both ordering and pairing are observable.
    """
    skip_calls: list[tuple[str, int]] = []

    def _counter_for(reason):
        counter = MagicMock()
        counter.inc.side_effect = lambda n, r=reason: skip_calls.append((r, n))
        return counter

    mock_metrics.records_skipped_total.labels.side_effect = _counter_for
    return skip_calls


class TestCoerceColumns:
    """The main.py delegate that gates coercion on cfg.typed_columns."""

    def _cfg(self, *, typed_columns=None, column_defaults=None):
        cfg = MagicMock()
        cfg.typed_columns = typed_columns
        cfg.column_defaults = column_defaults
        return cfg

    def test_defaults_fill_omitted_and_null_values_like_clickhouse(self):
        # The events producer omits historical_migration unless true and
        # leaves groupN_created_at out (or null); ClickHouse stores the
        # column defaults false / 1970-01-01 for those, never NULL.
        from datetime import UTC, datetime

        from millpond.arrow_converter import column_default, convert
        from millpond.main import _coerce_columns

        pairs = (("historical_migration", "boolean"), ("group0_created_at", "timestamptz"))
        defaults = (
            ("historical_migration", column_default("false", "boolean")),
            ("group0_created_at", column_default("1970-01-01 00:00:00", "timestamptz")),
        )
        epoch = datetime(1970, 1, 1, tzinfo=UTC)
        real = datetime(2023, 1, 8, 9, 30, 0, 123000, tzinfo=UTC)

        table = convert(
            [
                b'{"event": "a", "historical_migration": true, "group0_created_at": "2023-01-08 09:30:00.123"}',
                b'{"event": "b"}',
                b'{"event": "c", "group0_created_at": null}',
                b'{"event": "d", "group0_created_at": "1970-01-01 00:00:00"}',
                # Sent but unparseable: a coercion failure, not an omission.
                b'{"event": "x", "group0_created_at": "yesterday", "historical_migration": "maybe"}',
            ]
        )
        result = _coerce_columns(table, self._cfg(typed_columns=pairs, column_defaults=defaults))
        assert result.column("historical_migration").to_pylist() == [True, False, False, False, None]
        assert result.column("group0_created_at").to_pylist() == [real, epoch, epoch, epoch, None]

        # A producer key in another case is renamed to the configured
        # spelling before coercion, so the pin and the fill apply and two
        # polls in one flush concatenate to ONE column (hoglake matches by
        # exact name; DuckLake would otherwise get both spellings).
        cfg = self._cfg(typed_columns=pairs, column_defaults=defaults)
        cased = _coerce_columns(convert([b'{"event": "g", "Historical_Migration": true}']), cfg)
        plain = _coerce_columns(convert([b'{"event": "h"}']), cfg)
        flush = pa.concat_tables([cased, plain], promote_options="default")
        assert [n for n in flush.schema.names if n.lower() == "historical_migration"] == ["historical_migration"]
        assert flush.schema.field("historical_migration").type == pa.bool_()
        assert flush.column("historical_migration").to_pylist() == [True, False]

        # A batch in which no record carries either key gets both columns,
        # rather than leaving them to the sink's NULL fill.
        table = convert([b'{"event": "e"}', b'{"event": "f"}'])
        result = _coerce_columns(table, self._cfg(typed_columns=pairs, column_defaults=defaults))
        assert result.schema.field("historical_migration").type == pa.bool_()
        assert result.schema.field("group0_created_at").type == pa.timestamp("us", tz="UTC")
        assert result.column("historical_migration").to_pylist() == [False, False]
        assert result.column("group0_created_at").to_pylist() == [epoch, epoch]

    def test_no_op_when_unconfigured(self):
        from millpond.main import _coerce_columns

        table = pa.table({"timestamp": ["2024-01-01 12:00:00.000000"]})
        result = _coerce_columns(table, self._cfg(typed_columns=None))
        # Short-circuit: same object, no coercion.
        assert result is table
        assert result.schema.field("timestamp").type == pa.string()

    def test_staged_marker_named_user_columns_are_coerced_on_default_path(self):
        from millpond.arrow_converter import column_default
        from millpond.main import _coerce_columns

        table = pa.table({"_source_payload_digest": ["7"], "_staged_rejections": ["8"]})
        cfg = self._cfg(
            typed_columns=(
                ("_source_payload_digest", "bigint"),
                ("_staged_rejections", "bigint"),
            ),
            column_defaults=(("_source_payload_digest", column_default("5", "bigint")),),
        )

        result = _coerce_columns(table, cfg)

        assert result.column_names == ["_source_payload_digest", "_staged_rejections"]
        assert result.schema.field("_source_payload_digest").type == pa.int64()
        assert result.schema.field("_staged_rejections").type == pa.int64()
        assert result.column("_source_payload_digest").to_pylist() == [7]
        assert result.column("_staged_rejections").to_pylist() == [8]

    def test_coerces_when_configured(self):
        from millpond.main import _coerce_columns

        table = pa.table({"timestamp": ["2024-01-01 12:00:00.000000"], "project_id": pa.array([None], pa.string())})
        pairs = (("timestamp", "timestamptz"), ("project_id", "bigint"))
        result = _coerce_columns(table, self._cfg(typed_columns=pairs))
        assert result.schema.field("timestamp").type == pa.timestamp("us", tz="UTC")
        assert result.schema.field("project_id").type == pa.int64()


class TestApplyFilter:
    """Hot-path keep-filter behaviour. Mocks the metrics module so the
    skipped-record counter calls are visible without setting up a real
    Prometheus registry. Each test constructs a Config-shaped object only
    with the fields _apply_filter reads."""

    def _cfg(self, *, keep=None):
        # values now flow as _apply_filter's third arg (the include-values
        # source's current set), not via config.
        cfg = MagicMock()
        cfg.filter_keep_field = keep
        return cfg

    def test_no_op_when_filter_unconfigured(self):
        from millpond.main import _apply_filter

        table = pa.table({"team_id": [1, 2, 3]})
        result = _apply_filter(table, self._cfg(), None)
        # Same object: no slicing or filtering — short-circuit at the top.
        assert result is table

    @patch("millpond.main.metrics")
    def test_int_allowlist_keeps_matching_rows(self, mock_metrics):
        from millpond.main import _apply_filter

        skip_calls = _capture_skip_calls(mock_metrics)
        table = pa.table({"team_id": [1, 2, 3, 4, 5], "event": ["a", "b", "c", "d", "e"]})
        result = _apply_filter(table, self._cfg(keep="team_id"), (2, 4))

        assert result.num_rows == 2
        assert result.column("team_id").to_pylist() == [2, 4]
        assert result.column("event").to_pylist() == ["b", "d"]
        # 3 of 5 rows fail the allowlist; exactly one increment, bound to
        # the correct reason.
        assert skip_calls == [("filter_excluded", 3)]

    @patch("millpond.main.metrics")
    def test_string_allowlist_keeps_matching_rows(self, mock_metrics):
        from millpond.main import _apply_filter

        skip_calls = _capture_skip_calls(mock_metrics)
        table = pa.table({"region": ["us-east-1", "us-west-2", "eu-central-1"]})
        result = _apply_filter(table, self._cfg(keep="region"), ("us-east-1", "eu-central-1"))

        assert result.column("region").to_pylist() == ["us-east-1", "eu-central-1"]
        assert skip_calls == [("filter_excluded", 1)]

    @patch("millpond.main.metrics")
    def test_matched_counts_per_value(self, mock_metrics):
        # filter_matched_total gets one increment per DISTINCT kept value
        # with the per-value row count — the stacked-proportion panel's
        # data. Excluded values must not appear.
        from millpond.main import _apply_filter

        match_calls: list[tuple[str, int]] = []

        def _counter_for(value):
            counter = MagicMock()
            counter.inc.side_effect = lambda n, v=value: match_calls.append((v, n))
            return counter

        mock_metrics.filter_matched_total.labels.side_effect = _counter_for
        table = pa.table({"team_id": [2, 2, 2, 47074, 47074, 999]})
        result = _apply_filter(table, self._cfg(keep="team_id"), (2, 47074))

        assert result.num_rows == 5
        assert sorted(match_calls) == [("2", 3), ("47074", 2)]

    @patch("millpond.main.metrics")
    def test_matched_counts_skipped_on_empty_result(self, mock_metrics):
        # Nothing kept -> no filter_matched_total activity at all.
        from millpond.main import _apply_filter

        table = pa.table({"team_id": [7, 8, 9]})
        result = _apply_filter(table, self._cfg(keep="team_id"), (2,))
        assert result.num_rows == 0
        mock_metrics.filter_matched_total.labels.assert_not_called()

    @patch("millpond.main.metrics")
    def test_int_values_coerce_to_string_column(self, mock_metrics):
        # When the column is string-typed and values parsed as int, the
        # values get cast to their canonical string form ("2") and matched
        # against the column. JSON ints sometimes deserialise as Arrow
        # strings; this is the supported path. Leading-zero strings like
        # "02" deliberately do NOT match a configured value of 2 — strict
        # string equality after coercion. See
        # `test_leading_zero_strings_do_not_match_int_values` for the
        # adjacent contract.
        from millpond.main import _apply_filter

        skip_calls = _capture_skip_calls(mock_metrics)
        table = pa.table({"team_id": ["1", "2", "3"]})
        result = _apply_filter(table, self._cfg(keep="team_id"), (2,))

        assert result.num_rows == 1
        assert result.column("team_id").to_pylist() == ["2"]
        # Two excluded rows ("1", "3"); pin the (reason, count) binding.
        assert skip_calls == [("filter_excluded", 2)]

    @patch("millpond.main.metrics")
    def test_leading_zero_strings_do_not_match_int_values(self, mock_metrics):
        # Documents the strict-string-equality semantic. An operator who
        # wants to match leading-zero IDs must configure them as strings
        # (`MILLPOND_FILTER_VALUES=02`).
        from millpond.main import _apply_filter

        skip_calls = _capture_skip_calls(mock_metrics)
        table = pa.table({"team_id": ["02", "2", "003"]})
        result = _apply_filter(table, self._cfg(keep="team_id"), (2,))

        # Only the unambiguous "2" matches; the leading-zero strings don't.
        assert result.column("team_id").to_pylist() == ["2"]
        assert skip_calls == [("filter_excluded", 2)]

    @patch("millpond.main.metrics")
    def test_missing_field_drops_whole_batch(self, mock_metrics):
        from millpond.main import _apply_filter

        skip_calls = _capture_skip_calls(mock_metrics)
        table = pa.table({"event": ["a", "b", "c"]})
        result = _apply_filter(table, self._cfg(keep="team_id"), (1, 2))

        # Column not in schema → whole batch lands in filter_field_missing.
        assert result.num_rows == 0
        assert skip_calls == [("filter_field_missing", 3)]

    @patch("millpond.main.metrics")
    def test_null_values_counted_as_field_missing(self, mock_metrics):
        # Distinguishing the two skip-reason buckets is the whole point of
        # the dual-counter design: missing/null is anomalous, excluded is
        # expected steady-state behaviour. The assertion pins the bucket
        # *and* the count, not just the sorted set of counts.
        from millpond.main import _apply_filter

        skip_calls = _capture_skip_calls(mock_metrics)
        table = pa.table({"team_id": pa.array([1, None, 2, None, 3], type=pa.int64())})
        result = _apply_filter(table, self._cfg(keep="team_id"), (1, 2))

        assert result.num_rows == 2
        assert result.column("team_id").to_pylist() == [1, 2]
        # 2 nulls → field_missing; 1 row (team_id=3) → excluded.
        assert sorted(skip_calls) == [("filter_excluded", 1), ("filter_field_missing", 2)]

    @patch("millpond.main.metrics")
    def test_all_rows_kept_emits_no_skip_metric(self, mock_metrics):
        from millpond.main import _apply_filter

        skip_calls = _capture_skip_calls(mock_metrics)
        table = pa.table({"team_id": [1, 2, 1]})
        result = _apply_filter(table, self._cfg(keep="team_id"), (1, 2))

        assert result.num_rows == 3
        assert skip_calls == []

    @patch("millpond.main.metrics")
    def test_all_rows_dropped_returns_empty_table_with_same_schema(self, mock_metrics):
        from millpond.main import _apply_filter

        _capture_skip_calls(mock_metrics)
        table = pa.table({"team_id": [9, 10, 11], "event": ["a", "b", "c"]})
        result = _apply_filter(table, self._cfg(keep="team_id"), (1, 2))

        assert result.num_rows == 0
        # Schema is preserved — important so a downstream concat doesn't trip
        # on a column mismatch when a batch happens to filter to empty.
        assert result.schema == table.schema

    @patch("millpond.main.metrics")
    def test_empty_input_batch_is_no_op(self, mock_metrics):
        from millpond.main import _apply_filter

        skip_calls = _capture_skip_calls(mock_metrics)
        table = pa.table({"team_id": pa.array([], type=pa.int64())})
        result = _apply_filter(table, self._cfg(keep="team_id"), (1, 2))

        assert result.num_rows == 0
        assert skip_calls == []

    # --- Schema variance / cast failure paths --------------------------------

    @patch("millpond.main.metrics")
    def test_multi_chunk_column_is_handled(self, mock_metrics):
        # Defensive against the case where a column ends up multi-chunk
        # (a fresh `_convert_batch` output is single-chunk, but anything
        # that goes through ChunkedArray-producing arrow surgery later
        # could pass one in). The compute kernels we use must work on
        # multi-chunk inputs and `column.null_count` must aggregate
        # across chunks correctly.
        from millpond.main import _apply_filter

        skip_calls = _capture_skip_calls(mock_metrics)
        team_ids = pa.chunked_array([[1, 2], [3, 4, 5], [2]])
        events = pa.chunked_array([["a", "b"], ["c", "d", "e"], ["f"]])
        table = pa.table({"team_id": team_ids, "event": events})

        result = _apply_filter(table, self._cfg(keep="team_id"), (2,))

        # Two rows match (the two 2s spread across chunks 0 and 2).
        assert result.column("team_id").to_pylist() == [2, 2]
        assert result.column("event").to_pylist() == ["b", "f"]
        assert skip_calls == [("filter_excluded", 4)]

    # --- Unsupported column types (must skip, not silently match) ----------
    #
    # The filter restricts itself to integer and string columns. Everything
    # else lands the batch in `filter_field_missing` so the operator sees
    # a clear signal in the skip-reason metric rather than a quiet,
    # semantically-wrong match. Each of the tests below pins one specific
    # column type the explicit allowlist rejects — bool, float, timestamp,
    # struct, list — plus the cast-overflow case for in-range types.

    @patch("millpond.main.metrics")
    def test_bool_column_rejected_as_unsupported(self, mock_metrics):
        # PyArrow happily casts ints to bool (0→False, non-zero→True),
        # which would otherwise mean `MILLPOND_FILTER_VALUES=2` keeps
        # every `True` row regardless of the configured value. The
        # column-type allowlist explicitly rejects bool to prevent that.
        from millpond.main import _apply_filter

        skip_calls = _capture_skip_calls(mock_metrics)
        table = pa.table({"flag": pa.array([True, False, True, False], type=pa.bool_())})

        result = _apply_filter(table, self._cfg(keep="flag"), (1,))

        assert result.num_rows == 0
        assert skip_calls == [("filter_field_missing", 4)]

    @patch("millpond.main.metrics")
    def test_float_column_rejected_as_unsupported(self, mock_metrics):
        # Without the allowlist, `(2,)` would cast to `2.0` and silently
        # match floating rows that happen to equal 2.0. We don't want
        # equality-on-float-columns semantics to be a hidden feature.
        from millpond.main import _apply_filter

        skip_calls = _capture_skip_calls(mock_metrics)
        table = pa.table({"score": pa.array([1.0, 2.0, 3.0], type=pa.float64())})

        result = _apply_filter(table, self._cfg(keep="score"), (2,))

        assert result.num_rows == 0
        assert skip_calls == [("filter_field_missing", 3)]

    @patch("millpond.main.metrics")
    def test_timestamp_column_rejected_as_unsupported(self, mock_metrics):
        # Without the allowlist, ints cast to timestamp as
        # microseconds-since-epoch — a wildly surprising match. Reject.
        from millpond.main import _apply_filter

        skip_calls = _capture_skip_calls(mock_metrics)
        ts_col = pa.array([1700000000_000000, 1700000001_000000], type=pa.timestamp("us"))
        table = pa.table({"ts": ts_col})

        result = _apply_filter(table, self._cfg(keep="ts"), (1700000000_000000,))

        assert result.num_rows == 0
        assert skip_calls == [("filter_field_missing", 2)]

    @patch("millpond.main.metrics")
    def test_struct_column_rejected_as_unsupported(self, mock_metrics):
        # Struct columns hit the same allowlist rejection — critical
        # because a struct-cast was the previous crash hazard, and the
        # column-type check fires *before* the cast attempt.
        from millpond.main import _apply_filter

        skip_calls = _capture_skip_calls(mock_metrics)
        struct_col = pa.array(
            [{"a": 1}, {"a": 2}, {"a": 3}],
            type=pa.struct([pa.field("a", pa.int64())]),
        )
        table = pa.table({"team_id": struct_col})

        result = _apply_filter(table, self._cfg(keep="team_id"), (1, 2))

        assert result.num_rows == 0
        assert skip_calls == [("filter_field_missing", 3)]

    @patch("millpond.main.metrics")
    def test_list_column_rejected_as_unsupported(self, mock_metrics):
        from millpond.main import _apply_filter

        skip_calls = _capture_skip_calls(mock_metrics)
        list_col = pa.array([[1, 2], [3], [4, 5, 6]], type=pa.list_(pa.int64()))
        table = pa.table({"team_id": list_col})

        result = _apply_filter(table, self._cfg(keep="team_id"), (1, 2))

        assert result.num_rows == 0
        assert skip_calls == [("filter_field_missing", 3)]

    @patch("millpond.main.metrics")
    def test_int_values_overflowing_int32_column_skip_batch(self, mock_metrics):
        # Integer column type passes the allowlist; the cast itself
        # raises on width overflow under `safe=True`, and that lands in
        # the cast-failure branch (still `filter_field_missing`, but a
        # different code path from the unsupported-type case above).
        from millpond.main import _apply_filter

        skip_calls = _capture_skip_calls(mock_metrics)
        table = pa.table({"team_id": pa.array([1, 2, 3], type=pa.int32())})
        # 2**40 is well outside int32 range.
        result = _apply_filter(table, self._cfg(keep="team_id"), (2**40,))

        assert result.num_rows == 0
        assert skip_calls == [("filter_field_missing", 3)]


def _capture_sort_skip_calls(mock_metrics):
    """Bind (reason, count) pairs from sort_skipped_total inc() calls.

    Mirrors `_capture_skip_calls` but for the sort-skip metric so the
    sort tests don't have to do `labels.return_value.inc.call_args_list`
    introspection and risk the same MagicMock memoisation pitfall the
    filter tests hit.
    """
    sort_calls: list[tuple[str, int]] = []

    def _counter_for(reason):
        counter = MagicMock()
        counter.inc.side_effect = lambda n, r=reason: sort_calls.append((r, n))
        return counter

    mock_metrics.sort_skipped_total.labels.side_effect = _counter_for
    return sort_calls


class TestUuidPinnedColumnDownstream:
    """A `uuid`-pinned column is `pa.uuid()`, an EXTENSION type, and pyarrow's
    compute kernels refuse one. Every stage between the coercer and the sink
    therefore has to work on its storage array — these pin that they do, and
    that the failure mode each one used to have is gone."""

    A = "018f3c7e-6b2a-7c3d-9e4f-5a6b7c8d9e0f"
    B = "5a6b7c8d-9e0f-4a1b-8c2d-3e4f5a6b7c8d"
    C = "ffffffff-ffff-4fff-bfff-ffffffffffff"

    def _table(self, values, **extra):
        from millpond.arrow_converter import coerce_typed_columns

        cols = {"uuid": pa.array(values, pa.string())}
        cols.update(extra)
        out = coerce_typed_columns(pa.table(cols), (("uuid", "uuid"),))
        assert out.schema.field("uuid").type == pa.uuid()
        return out

    # -- B2: sort ---------------------------------------------------------

    def _sort_cfg(self, sort_by):
        cfg = MagicMock()
        cfg.sort_by = sort_by
        return cfg

    @patch("millpond.main.metrics")
    def test_sort_by_uuid_column_sorts_instead_of_crashing(self, mock_metrics):
        from millpond.main import _apply_sort

        sort_calls = _capture_sort_skip_calls(mock_metrics)
        table = self._table([self.C, self.A, self.B], event=["c", "a", "b"])
        result = _apply_sort(table, self._sort_cfg(("uuid",)))

        # Storage is the 16 big-endian bytes, so bytewise order IS canonical
        # text order.
        assert [str(v) for v in result.column("uuid").to_pylist()] == [self.A, self.B, self.C]
        # Full-row reordering, and the declared type is untouched.
        assert result.column("event").to_pylist() == ["a", "b", "c"]
        assert result.schema.field("uuid").type == pa.uuid()
        assert sort_calls == []

    @patch("millpond.main.metrics")
    def test_sort_by_uuid_with_a_second_key_and_nulls(self, mock_metrics):
        from millpond.main import _apply_sort

        sort_calls = _capture_sort_skip_calls(mock_metrics)
        table = self._table([self.B, None, self.A], team_id=[1, 1, 1])
        result = _apply_sort(table, self._sort_cfg(("team_id", "uuid")))
        assert [None if v is None else str(v) for v in result.column("uuid").to_pylist()] == [
            self.A,
            self.B,
            None,
        ]
        assert sort_calls == []

    @patch("millpond.main.metrics")
    def test_unsortable_type_skips_the_sort_and_keeps_the_rows(self, mock_metrics):
        from millpond.main import _apply_sort

        sort_calls = _capture_sort_skip_calls(mock_metrics)
        # A list column has no sort kernel and is not an extension type, so it
        # reaches the backstop arm. The rows must still flow through, unsorted.
        table = pa.table({"s": pa.array([[2], [1]], pa.list_(pa.int64()))})
        result = _apply_sort(table, self._sort_cfg(("s",)))
        assert result.num_rows == 2
        assert result.column("s").to_pylist() == [[2], [1]]
        assert sort_calls == [("unsortable_type", 2)]

    @patch("millpond.main.metrics")
    def test_unsortable_warning_is_deduped(self, mock_metrics, caplog):
        import logging as _logging

        from millpond.main import _apply_sort

        _capture_sort_skip_calls(mock_metrics)
        table = pa.table({"s": pa.array([[1]], pa.list_(pa.int64()))})
        with caplog.at_level(_logging.WARNING, logger="millpond.main"):
            _apply_sort(table, self._sort_cfg(("s",)))
            _apply_sort(table, self._sort_cfg(("s",)))
        assert len([r for r in caplog.records if "sort kernel" in r.message]) == 1

    # -- S1: keep filter ---------------------------------------------------

    def _keep_cfg(self):
        cfg = MagicMock()
        cfg.filter_keep_field = "uuid"
        return cfg

    @patch("millpond.main.metrics")
    def test_keep_filter_on_uuid_column_matches_on_bytes(self, mock_metrics):
        from millpond.main import _apply_filter

        skip_calls = _capture_skip_calls(mock_metrics)
        table = self._table([self.A, self.B, self.C], event=["a", "b", "c"])
        result = _apply_filter(table, self._keep_cfg(), (self.A, self.C))
        assert result.num_rows == 2
        assert result.column("event").to_pylist() == ["a", "c"]
        assert skip_calls == [("filter_excluded", 1)]

    @patch("millpond.main.metrics")
    def test_keep_filter_accepts_unhyphenated_filter_values(self, mock_metrics):
        from millpond.main import _apply_filter

        _capture_skip_calls(mock_metrics)
        table = self._table([self.A, self.B])
        result = _apply_filter(table, self._keep_cfg(), (self.A.replace("-", ""),))
        assert result.num_rows == 1

    @patch("millpond.main.metrics")
    def test_keep_filter_counts_nulls_as_field_missing(self, mock_metrics):
        from millpond.main import _apply_filter

        skip_calls = _capture_skip_calls(mock_metrics)
        table = self._table([self.A, None])
        result = _apply_filter(table, self._keep_cfg(), (self.A,))
        assert result.num_rows == 1
        assert skip_calls == [("filter_field_missing", 1)]

    @patch("millpond.main.metrics")
    def test_keep_filter_ignores_one_bad_polled_value_and_keeps_the_rest(self, mock_metrics):
        # Config load refuses a static non-UUID; a DYNAMIC include-values poll
        # can still serve one. It cannot match a uuid column under any
        # encoding, so it is dropped from the allowlist — condemning the whole
        # batch would starve every team on the list for one bad entry.
        from millpond.main import _apply_filter

        skip_calls = _capture_skip_calls(mock_metrics)
        table = self._table([self.A, self.B, self.C])
        result = _apply_filter(table, self._keep_cfg(), (self.A, "not-a-uuid", self.C))
        assert result.num_rows == 2
        assert [str(v) for v in result.column("uuid").to_pylist()] == [self.A, self.C]
        assert skip_calls == [("filter_excluded", 1)]
        mock_metrics.errors_total.labels.assert_called_once_with(type="filter_value_invalid")

    @patch("millpond.main.metrics")
    def test_keep_filter_fails_closed_when_no_value_is_a_uuid(self, mock_metrics):
        # Nothing on the allowlist can match, so nothing is admitted — the
        # allowlist's own failure direction, under its OWN reason label so a
        # bad include set is not read as a renamed column.
        from millpond.main import _apply_filter

        skip_calls = _capture_skip_calls(mock_metrics)
        table = self._table([self.A, self.B])
        result = _apply_filter(table, self._keep_cfg(), ("not-a-uuid", "also-bad"))
        assert result.num_rows == 0
        assert skip_calls == [("filter_value_invalid", 2)]

    @patch("millpond.main.metrics")
    def test_drop_filter_ignores_one_bad_value_and_denies_the_rest(self, mock_metrics):
        from millpond.main import _apply_drop_filter

        skip_calls = _capture_skip_calls(mock_metrics)
        table = self._table([self.A, self.B, self.C])
        result = _apply_drop_filter(table, self._drop_cfg(("not-a-uuid", self.B)))
        assert [str(v) for v in result.column("uuid").to_pylist()] == [self.A, self.C]
        assert skip_calls == [("filter_dropped", 1)]
        mock_metrics.errors_total.labels.assert_called_once_with(type="filter_value_invalid")

    @patch("millpond.main.metrics")
    def test_keep_filter_matched_label_is_canonical_uuid_text(self, mock_metrics):
        # The label has to be something an operator can match against a UUID.
        # The default `str` renderer over the STORAGE array emits a Python
        # bytes repr (b"\x01\x8f<~..."), which is neither greppable nor
        # joinable to anything.
        from millpond.main import _apply_filter

        match_calls: list[tuple[str, int]] = []

        def _counter_for(value):
            counter = MagicMock()
            counter.inc.side_effect = lambda n, v=value: match_calls.append((v, n))
            return counter

        mock_metrics.filter_matched_total.labels.side_effect = lambda value: _counter_for(value)
        table = self._table([self.A, self.A, self.B, self.C])
        result = _apply_filter(table, self._keep_cfg(), (self.A, self.B))

        assert result.num_rows == 3
        assert sorted(match_calls) == [(self.A, 2), (self.B, 1)]

    @patch("millpond.main.metrics")
    def test_non_uuid_polled_value_warns_once(self, mock_metrics, caplog):
        # A dynamic poll keeps serving the same bad value, so the condition is
        # permanent; the warning carries the whole values tuple and must not
        # land once per flush.
        import logging as _logging

        from millpond.main import _apply_filter

        _capture_skip_calls(mock_metrics)
        table = self._table([self.A])
        with caplog.at_level(_logging.WARNING, logger="millpond.main"):
            _apply_filter(table, self._keep_cfg(), (self.A, "nope"))
            _apply_filter(table, self._keep_cfg(), (self.A, "nope"))
            # A genuinely different bad value still gets its own line.
            _apply_filter(table, self._keep_cfg(), (self.A, "other"))
        assert len([r for r in caplog.records if "are not UUIDs" in r.message]) == 2

    def test_warn_key_holds_no_reference_to_the_values(self):
        # An authoritative include-values source rebuilds its list on every
        # membership change; a dedup set keyed on the tuple would retain every
        # historical one with nothing to evict it.
        import millpond.main as _main

        values = tuple(str(i) for i in range(50)) + ("bad",)
        _main._warn_bad_uuid_filter_values("uuid", values, ("bad",), "ignored")
        (key,) = _main._uuid_filter_values_warned
        assert key == ("uuid", 51, "bad")

    def test_parsed_filter_values_are_memoized(self):
        import millpond.main as _main

        values = (self.A, self.B)
        first, _ = _main._parse_uuid_filter_values(values)
        second, _ = _main._parse_uuid_filter_values(values)
        # Same object back, not an equal rebuild: the memo is what keeps the
        # parse off the per-batch path.
        assert first is second
        third, _ = _main._parse_uuid_filter_values((self.C,))
        assert third is not first

    # -- S1: drop filter ---------------------------------------------------

    def _drop_cfg(self, drop_values):
        cfg = MagicMock()
        cfg.filter_drop_field = "uuid"
        cfg.filter_drop_values = drop_values
        return cfg

    @patch("millpond.main.metrics")
    def test_drop_filter_on_uuid_column_denies_on_bytes(self, mock_metrics):
        from millpond.main import _apply_drop_filter

        skip_calls = _capture_skip_calls(mock_metrics)
        table = self._table([self.A, self.B, self.C], event=["a", "b", "c"])
        result = _apply_drop_filter(table, self._drop_cfg((self.B,)))
        assert result.column("event").to_pylist() == ["a", "c"]
        assert skip_calls == [("filter_dropped", 1)]

    @patch("millpond.main.metrics")
    def test_drop_filter_keeps_nulls(self, mock_metrics):
        from millpond.main import _apply_drop_filter

        _capture_skip_calls(mock_metrics)
        table = self._table([self.A, None])
        result = _apply_drop_filter(table, self._drop_cfg((self.A,)))
        assert result.num_rows == 1
        assert result.column("uuid").to_pylist() == [None]

    @patch("millpond.main.metrics")
    def test_drop_filter_fails_open_on_a_non_uuid_value(self, mock_metrics):
        from millpond.main import _apply_drop_filter

        _capture_skip_calls(mock_metrics)
        table = self._table([self.A, self.B])
        result = _apply_drop_filter(table, self._drop_cfg(("not-a-uuid",)))
        assert result.num_rows == 2


class TestApplyDropFilter:
    """Drop-direction (denylist) filter. Composes AFTER the keep-filter;
    fail-open on anything unevaluable (the opposite of keep — see the
    docstring on _apply_drop_filter for why)."""

    def _cfg(self, *, drop=None, drop_values=None):
        cfg = MagicMock()
        cfg.filter_drop_field = drop
        cfg.filter_drop_values = drop_values
        return cfg

    def test_no_op_when_unconfigured(self):
        from millpond.main import _apply_drop_filter

        table = pa.table({"team_id": [1, 2, 3]})
        result = _apply_drop_filter(table, self._cfg())
        assert result is table

    @patch("millpond.main.metrics")
    def test_int_denylist_drops_matching_rows(self, mock_metrics):
        from millpond.main import _apply_drop_filter

        skip_calls = _capture_skip_calls(mock_metrics)
        table = pa.table({"team_id": [1, 47074, 3, 47074, 5], "event": ["a", "b", "c", "d", "e"]})
        result = _apply_drop_filter(table, self._cfg(drop="team_id", drop_values=(47074,)))

        assert result.column("team_id").to_pylist() == [1, 3, 5]
        assert result.column("event").to_pylist() == ["a", "c", "e"]
        assert skip_calls == [("filter_dropped", 2)]

    @patch("millpond.main.metrics")
    def test_string_values_cast_to_int_column(self, mock_metrics):
        # Operator wrote MILLPOND_FILTER_DROP_VALUES with a stray
        # non-numeric token → whole tuple parses as strings; safe cast to
        # the int64 column must still match.
        from millpond.main import _apply_drop_filter

        _capture_skip_calls(mock_metrics)
        table = pa.table({"team_id": [1, 47074, 3]})
        result = _apply_drop_filter(table, self._cfg(drop="team_id", drop_values=("47074",)))
        assert result.column("team_id").to_pylist() == [1, 3]

    @patch("millpond.main.metrics")
    def test_missing_field_fails_open(self, mock_metrics):
        from millpond.main import _apply_drop_filter

        skip_calls = _capture_skip_calls(mock_metrics)
        table = pa.table({"other": [1, 2, 3]})
        result = _apply_drop_filter(table, self._cfg(drop="team_id", drop_values=(47074,)))
        # Batch unchanged — a blacklist that can't evaluate must not drop.
        assert result is table
        assert skip_calls == []

    @patch("millpond.main.metrics")
    def test_unsupported_column_type_fails_open(self, mock_metrics):
        from millpond.main import _apply_drop_filter

        _capture_skip_calls(mock_metrics)
        table = pa.table({"team_id": pa.array([1.5, 2.5], pa.float64())})
        result = _apply_drop_filter(table, self._cfg(drop="team_id", drop_values=(47074,)))
        assert result is table

    @patch("millpond.main.metrics")
    def test_uncastable_values_fail_open(self, mock_metrics):
        from millpond.main import _apply_drop_filter

        _capture_skip_calls(mock_metrics)
        table = pa.table({"team_id": [1, 2]})
        result = _apply_drop_filter(table, self._cfg(drop="team_id", drop_values=("not-a-number",)))
        assert result is table

    @patch("millpond.main.metrics")
    def test_null_field_values_are_kept(self, mock_metrics):
        from millpond.main import _apply_drop_filter

        skip_calls = _capture_skip_calls(mock_metrics)
        table = pa.table({"team_id": pa.array([1, None, 47074], pa.int64())})
        result = _apply_drop_filter(table, self._cfg(drop="team_id", drop_values=(47074,)))
        # Null can't match a blacklist → kept; only the real match drops.
        assert result.column("team_id").to_pylist() == [1, None]
        assert skip_calls == [("filter_dropped", 1)]

    @patch("millpond.main.metrics")
    def test_composes_with_keep_filter(self, mock_metrics):
        # The production shape: CP include set says {2, 47074, 50689},
        # blacklist says drop 47074 → survivors are keep ∩ ¬drop.
        from millpond.main import _apply_drop_filter, _apply_filter

        _capture_skip_calls(mock_metrics)
        table = pa.table({"team_id": [2, 47074, 50689, 99999]})
        keep_cfg = MagicMock()
        keep_cfg.filter_keep_field = "team_id"
        kept = _apply_filter(table, keep_cfg, (2, 47074, 50689))
        result = _apply_drop_filter(kept, self._cfg(drop="team_id", drop_values=(47074,)))
        assert result.column("team_id").to_pylist() == [2, 50689]


class TestApplySort:
    """Hot-path pre-write sort behaviour.

    `_apply_sort` runs inside `_flush()` between consolidate and write;
    the unit tests here drive it directly with handcrafted tables.
    `cfg` is a MagicMock with `sort_by` (and any other field we read)
    pinned explicitly — see filter-test rationale for why the bare
    MagicMock pattern is a trap.
    """

    def _cfg(self, sort_by=None):
        cfg = MagicMock()
        cfg.sort_by = sort_by
        return cfg

    def _clear_warned(self):
        # Module-level dedup set leaks between tests if not reset.
        import millpond.main as _main

        _main._sort_missing_fields_warned.clear()

    def test_no_op_when_unconfigured(self):
        from millpond.main import _apply_sort

        table = pa.table({"team_id": [3, 1, 2]})
        result = _apply_sort(table, self._cfg(sort_by=None))
        # Same object: short-circuit at top.
        assert result is table

    @patch("millpond.main.metrics")
    def test_single_field_ascending(self, mock_metrics):
        from millpond.main import _apply_sort

        sort_calls = _capture_sort_skip_calls(mock_metrics)
        table = pa.table({"team_id": [3, 1, 2], "event": ["c", "a", "b"]})
        result = _apply_sort(table, self._cfg(sort_by=("team_id",)))

        assert result.column("team_id").to_pylist() == [1, 2, 3]
        # event column must reorder consistently — full-row reordering.
        assert result.column("event").to_pylist() == ["a", "b", "c"]
        assert sort_calls == []

    @patch("millpond.main.metrics")
    def test_multi_field_sort_left_to_right(self, mock_metrics):
        # First field is primary key, second is secondary, etc. The
        # multi-field test pins this ordering: equal team_id rows are
        # sub-sorted by timestamp.
        from millpond.main import _apply_sort

        _capture_sort_skip_calls(mock_metrics)
        table = pa.table(
            {
                "team_id": [2, 1, 2, 1],
                "timestamp": [200, 100, 100, 200],
                "event": ["d", "b", "c", "a"],
            }
        )
        result = _apply_sort(table, self._cfg(sort_by=("team_id", "timestamp")))

        assert result.column("team_id").to_pylist() == [1, 1, 2, 2]
        assert result.column("timestamp").to_pylist() == [100, 200, 100, 200]
        # "b" had (team_id=1, timestamp=100) → first row in sort order; etc.
        assert result.column("event").to_pylist() == ["b", "a", "c", "d"]

    @patch("millpond.main.metrics")
    def test_sort_is_stable(self, mock_metrics):
        # PyArrow's sort_indices is stable. Equal keys preserve input order;
        # this lets operators reason about secondary attributes without
        # naming them in the sort key.
        from millpond.main import _apply_sort

        _capture_sort_skip_calls(mock_metrics)
        # Two rows share team_id=1; input order: (event=alpha) before (event=beta).
        # After ascending sort by team_id, alpha must still precede beta.
        table = pa.table({"team_id": [1, 2, 1], "event": ["alpha", "x", "beta"]})
        result = _apply_sort(table, self._cfg(sort_by=("team_id",)))

        assert result.column("team_id").to_pylist() == [1, 1, 2]
        assert result.column("event").to_pylist() == ["alpha", "beta", "x"]

    @patch("millpond.main.metrics")
    def test_nulls_placed_at_end(self, mock_metrics):
        # Default null_placement="at_end" — null rows still ride through
        # the sink, just sorted to the tail. They are NOT counted as
        # sort-skipped (the sort applied; some rows just happened to be
        # null in the key).
        from millpond.main import _apply_sort

        sort_calls = _capture_sort_skip_calls(mock_metrics)
        table = pa.table({"team_id": pa.array([3, None, 1, None, 2], type=pa.int64())})
        result = _apply_sort(table, self._cfg(sort_by=("team_id",)))

        assert result.column("team_id").to_pylist() == [1, 2, 3, None, None]
        assert sort_calls == []

    @patch("millpond.main.metrics")
    def test_missing_field_skips_sort_and_increments_metric(self, mock_metrics):
        # Critical contract: a missing sort field MUST NOT drop records.
        # The data still rides through to the sink in its existing
        # (unsorted) order; only the sort step was skipped.
        self._clear_warned()
        from millpond.main import _apply_sort

        sort_calls = _capture_sort_skip_calls(mock_metrics)
        table = pa.table({"event": ["c", "a", "b"]})
        result = _apply_sort(table, self._cfg(sort_by=("team_id",)))

        # Order unchanged — proves the records weren't filtered or sorted
        # by a different key when the configured key was unavailable.
        assert result.column("event").to_pylist() == ["c", "a", "b"]
        assert sort_calls == [("field_missing", 3)]

    @patch("millpond.main.metrics")
    def test_partial_missing_fields_skip_sort(self, mock_metrics):
        # Multi-field sort: if ANY configured field is absent, the whole
        # sort is skipped (rather than partially sorting on the available
        # fields, which would silently differ from the operator's intent).
        self._clear_warned()
        from millpond.main import _apply_sort

        sort_calls = _capture_sort_skip_calls(mock_metrics)
        table = pa.table({"team_id": [2, 1, 3]})  # has team_id, missing timestamp
        result = _apply_sort(table, self._cfg(sort_by=("team_id", "timestamp")))

        assert result.column("team_id").to_pylist() == [2, 1, 3]
        assert sort_calls == [("field_missing", 3)]

    @patch("millpond.main.metrics")
    def test_missing_field_warning_logged_once_per_pattern(self, mock_metrics, caplog):
        # The metric increments every flush; the *log* is once per
        # missing-fields pattern. This is what keeps a misconfigured
        # high-volume topic from spamming logs.
        self._clear_warned()
        import logging

        from millpond.main import _apply_sort

        _capture_sort_skip_calls(mock_metrics)
        table = pa.table({"event": ["a"]})
        cfg = self._cfg(sort_by=("team_id",))

        with caplog.at_level(logging.WARNING, logger="millpond.main"):
            for _ in range(5):
                _apply_sort(table, cfg)

        warnings_for_pattern = [
            r for r in caplog.records if "Sort field(s) missing" in r.message and "team_id" in r.message
        ]
        assert len(warnings_for_pattern) == 1

    @patch("millpond.main.metrics")
    def test_distinct_missing_patterns_each_log_once(self, mock_metrics, caplog):
        # If a deployment somehow sees two different missing-fields
        # patterns (e.g. schema drift), each gets its own warning so the
        # operator sees both signals.
        self._clear_warned()
        import logging

        from millpond.main import _apply_sort

        _capture_sort_skip_calls(mock_metrics)
        cfg_a = self._cfg(sort_by=("team_id",))
        cfg_b = self._cfg(sort_by=("distinct_id",))
        table = pa.table({"event": ["a"]})

        with caplog.at_level(logging.WARNING, logger="millpond.main"):
            _apply_sort(table, cfg_a)
            _apply_sort(table, cfg_a)  # already-warned pattern
            _apply_sort(table, cfg_b)
            _apply_sort(table, cfg_b)  # already-warned pattern

        warnings = [r for r in caplog.records if "Sort field(s) missing" in r.message]
        # One per distinct pattern.
        assert len(warnings) == 2

    @patch("millpond.main.metrics")
    def test_empty_input_batch_is_no_op(self, mock_metrics):
        # Edge case: a fully-filtered-out batch reaches the sort step
        # with zero rows. sort_indices on empty returns empty; take()
        # returns an empty table with the same schema. No metric.
        from millpond.main import _apply_sort

        sort_calls = _capture_sort_skip_calls(mock_metrics)
        table = pa.table({"team_id": pa.array([], type=pa.int64())})
        result = _apply_sort(table, self._cfg(sort_by=("team_id",)))

        assert result.num_rows == 0
        assert sort_calls == []

    @patch("millpond.main.metrics")
    def test_multi_chunk_column_sorted_correctly(self, mock_metrics):
        # Defensive: sort_indices must aggregate across chunks correctly
        # (it does in PyArrow). Pin this so a future regression doesn't
        # ship a per-chunk sort that looks correct only on single-chunk
        # tables.
        from millpond.main import _apply_sort

        _capture_sort_skip_calls(mock_metrics)
        team_ids = pa.chunked_array([[3, 1], [4, 1], [2]])
        events = pa.chunked_array([["a", "b"], ["c", "d"], ["e"]])
        table = pa.table({"team_id": team_ids, "event": events})

        result = _apply_sort(table, self._cfg(sort_by=("team_id",)))
        assert result.column("team_id").to_pylist() == [1, 1, 2, 3, 4]
        # Stable sort preserves the two team_id=1 rows' relative order.
        assert result.column("event").to_pylist() == ["b", "d", "e", "a", "c"]

    @patch("millpond.main.metrics")
    def test_sorts_by_string_column(self, mock_metrics):
        # Sort keys aren't limited to integers — string columns sort
        # lexically, also ascending.
        from millpond.main import _apply_sort

        _capture_sort_skip_calls(mock_metrics)
        table = pa.table({"region": ["us-west-2", "eu-central-1", "us-east-1"]})
        result = _apply_sort(table, self._cfg(sort_by=("region",)))

        assert result.column("region").to_pylist() == ["eu-central-1", "us-east-1", "us-west-2"]


class TestFlushCommit:
    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_flush_commits_offsets_synchronously(self, mock_metrics, mock_server):
        sink = _make_sink()
        cfg = MagicMock()
        cfg.table_label = "test_table"
        cfg.sort_by = None
        kafka = MagicMock()
        table = pa.table({"a": [1, 2]})
        offsets = {("events", 0): (88, 100)}
        _flush(sink, cfg, kafka, table, 100, 2, offsets, 1.0)
        kafka.commit.assert_called_once()
        # Committed offset is next-to-fetch (max consumed + 1).
        committed = kafka.commit.call_args.kwargs["offsets"]
        assert [(tp.partition, tp.offset) for tp in committed] == [(0, 101)]


class TestStagedFlushBoundary:
    @staticmethod
    def _cfg(*, sort_by=None):
        cfg = MagicMock()
        cfg.destination = "ducklake"
        cfg.sort_by = sort_by
        return cfg

    @staticmethod
    def _consolidated(*messages_by_poll):
        from millpond import staged

        buffer = staged.StagedConversionBuffer()
        for messages in messages_by_poll:
            buffer.add(staged.convert(messages))
        return buffer.consolidate()

    @staticmethod
    def _message(event, source_id, copy_id):
        return (
            f'{{"uuid":"{source_id}","event":"{event}","team_id":7,"source_id":"{source_id}","copy_id":"{copy_id}"}}'
        ).encode()

    @staticmethod
    def _receipt_aware_sink():
        from datetime import UTC, datetime

        inner = MagicMock()
        inner.require_columns = MagicMock()
        inner.require_columns_when_present = MagicMock()
        inner.prepare_staged_generation = MagicMock(return_value="gen-1")

        def write(batch, *, expected_table_uuid=None, **kwargs):
            return batch.num_rows

        inner.write = create_autospec(write, side_effect=write)
        inner.write_retry_budget = lambda: (3, 0.0)
        inner.write_flush_deadline = lambda: None

        def lookup(keys):
            return [
                staged.Receipt(
                    int(key.team_id),
                    key.target_generation,
                    key.source_id,
                    key.copy_id,
                    datetime(2026, 3, 1, tzinfo=UTC),
                    1,
                )
                for key in keys
            ]

        return staged.StagedSink(inner, receipt_lookup=lookup), inner

    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_sorted_flush_handles_consolidated_conversion_outcome(self, mock_metrics, mock_server):
        sink, inner = self._receipt_aware_sink()
        kafka = MagicMock()
        consolidated = self._consolidated(
            [self._message("b", "s1", "c1")],
            [self._message("a", "s2", "c2")],
        )

        _flush(
            sink,
            self._cfg(sort_by=("event",)),
            kafka,
            consolidated,
            100,
            2,
            {("events", 0): (0, 1)},
            1.0,
        )

        written = inner.write.call_args.args[0]
        assert isinstance(written, pa.Table)
        assert written.column("event").to_pylist() == ["a", "b"]
        kafka.commit.assert_called_once()

    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_unsorted_flush_handles_consolidated_conversion_outcome(self, mock_metrics, mock_server):
        sink, inner = self._receipt_aware_sink()
        kafka = MagicMock()
        consolidated = self._consolidated(
            [self._message("b", "s1", "c1")],
            [self._message("a", "s2", "c2")],
        )

        _flush(
            sink,
            self._cfg(),
            kafka,
            consolidated,
            100,
            2,
            {("events", 0): (0, 1)},
            1.0,
        )

        written = inner.write.call_args.args[0]
        assert isinstance(written, pa.Table)
        assert written.column("event").to_pylist() == ["b", "a"]
        kafka.commit.assert_called_once()

    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_staged_outcome_requires_receipt_aware_sink_before_unwrapping(self, mock_metrics, mock_server):
        sink = _make_sink()
        kafka = MagicMock()
        consolidated = self._consolidated([self._message("b", "s1", "c1")])

        with pytest.raises(staged.StagingEvidenceHeld, match="receipt-aware"):
            _flush(
                sink,
                self._cfg(),
                kafka,
                consolidated,
                100,
                1,
                {("events", 0): (0, 0)},
                1.0,
            )

        sink.write.assert_not_called()
        kafka.commit.assert_not_called()
        mock_metrics.errors_total.labels.assert_called_with(type="staging_evidence")
        mock_metrics.errors_total.labels.return_value.inc.assert_called_once()

    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_rejection_only_consolidated_outcome_holds_before_write_and_commit(self, mock_metrics, mock_server):
        from millpond import staged

        sink, inner = self._receipt_aware_sink()
        kafka = MagicMock()
        consolidated = self._consolidated([b"not json"])
        assert consolidated.table is None

        with pytest.raises(staged.StagingConversionHeld, match="json_parse=1"):
            _flush(
                sink,
                self._cfg(sort_by=("event",)),
                kafka,
                consolidated,
                100,
                1,
                {("events", 0): (0, 0)},
                1.0,
            )

        inner.write.assert_not_called()
        kafka.commit.assert_not_called()
        mock_metrics.errors_total.labels.assert_called_with(type="staging_conversion")
        mock_metrics.errors_total.labels.return_value.inc.assert_called_once()

    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_raw_staged_table_requires_receipt_aware_sink_before_write_or_commit(self, mock_metrics, mock_server):
        from millpond import staged

        sink = _make_sink()
        kafka = MagicMock()
        conversion = staged.convert([self._message("event", "s1", "c1")])
        assert conversion.table is not None

        for table in (
            conversion.table,
            pa.concat_tables([conversion.table, staged.convert([self._message("other", "s2", "c2")]).table]),
        ):
            with pytest.raises(staged.StagingEvidenceHeld, match="receipt-aware"):
                _flush(sink, self._cfg(), kafka, table, 100, 1, {("events", 0): (0, 0)}, 1.0)

        sink.write.assert_not_called()
        kafka.commit.assert_not_called()
        mock_metrics.errors_total.labels.assert_called_with(type="staging_evidence")

    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_raw_mixed_conversion_table_keeps_rejection_evidence_before_plain_sink(self, mock_metrics, mock_server):
        from millpond import staged

        sink = _make_sink()
        kafka = MagicMock()
        conversion = staged.convert([self._message("event", "s1", "c1"), b"not json"])
        assert conversion.table is not None

        other = staged.convert([self._message("other", "s2", "c2"), b"not json"])
        assert other.table is not None
        for table in (
            conversion.table,
            pa.concat_tables([conversion.table, other.table]),
        ):
            with pytest.raises(staged.StagingConversionHeld, match="json_parse=1"):
                _flush(sink, self._cfg(), kafka, table, 100, 1, {("events", 0): (0, 1)}, 1.0)

        sink.write.assert_not_called()
        kafka.commit.assert_not_called()
        mock_metrics.errors_total.labels.assert_called_with(type="staging_conversion")

    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_ordinary_table_with_coincidental_staged_column_names_still_publishes(self, mock_metrics, mock_server):
        sink = _make_sink()
        sink.write.return_value = 1
        kafka = MagicMock()
        table = pa.table(
            {
                "source_id": ["s1"],
                "copy_id": ["c1"],
                "_source_payload_digest": ["digest"],
            }
        )

        _flush(sink, self._cfg(), kafka, table, 100, 1, {("events", 0): (0, 0)}, 1.0)

        sink.write.assert_called_once()
        kafka.commit.assert_called_once()


class TestConsumeTimeout:
    """_consume_timeout must never exceed the liveness poll-age budget.

    server.health marks the process dead when no poll lands for 300s
    (max_poll_age_s), and record_poll only runs after consume() returns.
    Before the cap, FLUSH_INTERVAL_MS=600000 on a quiet topic meant a
    600s consume block -> liveness SIGKILL loop across the fleet.
    """

    def test_large_interval_capped_at_max_block(self):
        from millpond.main import _CONSUME_MAX_BLOCK_S, _consume_timeout

        assert _consume_timeout(600.0) == _CONSUME_MAX_BLOCK_S

    def test_cap_stays_under_liveness_budget(self):
        from millpond.main import _CONSUME_MAX_BLOCK_S
        from millpond.server import _HealthState

        assert _CONSUME_MAX_BLOCK_S < _HealthState().max_poll_age_s

    def test_short_remaining_passes_through(self):
        from millpond.main import _consume_timeout

        assert _consume_timeout(30.0) == 30.0

    def test_elapsed_interval_floors_at_poll_minimum(self):
        from millpond.main import _consume_timeout

        assert _consume_timeout(-5.0) == 0.1
        assert _consume_timeout(0.0) == 0.1


class TestUpdateLagMetrics:
    """_update_lag_metrics refreshes the lag gauge for every assigned
    partition, not only the ones in the flushed batch — the runtime half of
    PostHog/millpond#133. Watermarks come from one batched query via
    consumer.query_watermarks."""

    def _tp(self, partition, offset=-1001):
        from types import SimpleNamespace

        return SimpleNamespace(topic="t", partition=partition, offset=offset, error=None)

    def _run(self, kafka, tp_offsets, watermarks, auto_offset_reset="earliest"):
        gauges = {}
        with (
            patch("millpond.main.metrics") as mock_metrics,
            patch("millpond.consumer.query_watermarks", return_value=watermarks),
        ):
            mock_metrics.consumer_lag.labels.side_effect = lambda partition: gauges.setdefault(partition, MagicMock())
            _update_lag_metrics(kafka, MagicMock(), tp_offsets, auto_offset_reset)
        return gauges

    def test_batch_partitions_use_flushed_positions(self):
        kafka = MagicMock()
        kafka.assignment.return_value = [self._tp(0)]
        gauges = self._run(kafka, [self._tp(0, offset=150)], {0: (100, 200)})
        gauges["0"].set.assert_called_once_with(50)
        kafka.position.assert_not_called()

    def test_idle_partition_uses_fetch_position(self):
        kafka = MagicMock()
        kafka.assignment.return_value = [self._tp(0), self._tp(1)]
        kafka.position.return_value = [self._tp(1, offset=150)]
        gauges = self._run(kafka, [self._tp(0, offset=190)], {0: (100, 200), 1: (100, 200)})
        gauges["0"].set.assert_called_once_with(10)
        gauges["1"].set.assert_called_once_with(50)
        kafka.committed.assert_not_called()

    def test_idle_partition_falls_back_to_committed(self):
        kafka = MagicMock()
        kafka.assignment.return_value = [self._tp(1)]
        kafka.position.return_value = [self._tp(1)]  # OFFSET_INVALID
        kafka.committed.return_value = [self._tp(1, offset=120)]
        gauges = self._run(kafka, [], {1: (100, 200)})
        gauges["1"].set.assert_called_once_with(80)

    def test_fresh_idle_partition_uses_reset_target(self):
        """No fetch position, no committed offset: report lag from the
        auto.offset.reset target so deep-backlog partitions stay visible
        while they wait their turn in the drain."""
        kafka = MagicMock()
        kafka.assignment.return_value = [self._tp(2)]
        kafka.position.return_value = [self._tp(2)]
        kafka.committed.return_value = [self._tp(2)]
        gauges = self._run(kafka, [], {2: (100, 200)}, auto_offset_reset="earliest")
        gauges["2"].set.assert_called_once_with(100)
        gauges = self._run(kafka, [], {2: (100, 200)}, auto_offset_reset="latest")
        gauges["2"].set.assert_called_once_with(0)

    def test_kafka_errors_degrade_to_batch_only(self):
        """assignment()/position() failures must not break the batch-partition
        refresh — the sample stays best-effort."""
        kafka = MagicMock()
        kafka.assignment.side_effect = RuntimeError("broker down")
        gauges = self._run(kafka, [self._tp(0, offset=150)], {0: (100, 200)})
        gauges["0"].set.assert_called_once_with(50)

    def test_no_partitions_no_query(self):
        kafka = MagicMock()
        kafka.assignment.return_value = []
        with patch("millpond.consumer.query_watermarks") as qw:
            with patch("millpond.main.metrics"):
                _update_lag_metrics(kafka, MagicMock(), [], "earliest")
            qw.assert_not_called()


class TestHoglakeErrorLabels:
    """pyhoglake commit conflicts (OCC 409, retryable=True on the class)
    get their own errors_total label so hoglake-destination alerts don't
    key on DuckLake-worded string matching."""

    def test_hoglake_commit_conflict_labels_as_hoglake_commit_contention(self):
        from pyhoglake import CommitConflictError

        sink = _make_sink()
        sink.write.side_effect = [CommitConflictError("commit conflict", status_code=409), None]
        table = pa.table({"a": [1]})
        with patch("millpond.main.time"), patch("millpond.main.metrics") as mock_metrics:
            _write_with_retry(sink, table)
        calls = mock_metrics.errors_total.labels.call_args_list
        assert len(calls) == 1
        assert calls[0].kwargs == {"type": "hoglake_commit_contention"}

    def test_hoglake_validation_error_labels_as_write_retry(self):
        from pyhoglake import ValidationError

        sink = _make_sink()
        sink.write.side_effect = [ValidationError("bad request", status_code=422), None]
        table = pa.table({"a": [1]})
        with patch("millpond.main.time"), patch("millpond.main.metrics") as mock_metrics:
            _write_with_retry(sink, table)
        calls = mock_metrics.errors_total.labels.call_args_list
        assert calls[0].kwargs == {"type": "write_retry"}

    def test_ducklake_strings_still_label_ducklake(self):
        sink = _make_sink()
        sink.write.side_effect = [duckdb.Error("Exceeded the maximum retry count of 100"), None]
        table = pa.table({"a": [1]})
        with patch("millpond.main.time"), patch("millpond.main.metrics") as mock_metrics:
            _write_with_retry(sink, table, destination="ducklake")
        assert mock_metrics.errors_total.labels.call_args_list[0].kwargs == {"type": "ducklake_commit_contention"}

    def test_ducklake_wording_does_not_label_ducklake_on_a_hoglake_pod(self):
        # The DuckLake contention classifier is string-matching, and a
        # hoglake error is free to contain any of those substrings (a
        # server-side Postgres error surfacing "duplicate key value", say).
        # Gate it by destination so a hoglake pod can never raise a
        # ducklake_commit_contention alert.
        from pyhoglake import HoglakeError

        sink = _make_sink()
        sink.write.side_effect = [
            HoglakeError("duplicate key value violates unique constraint", status_code=500),
            None,
        ]
        table = pa.table({"a": [1]})
        with patch("millpond.main.time"), patch("millpond.main.metrics") as mock_metrics:
            _write_with_retry(sink, table, destination="hoglake")
        assert mock_metrics.errors_total.labels.call_args_list[0].kwargs == {"type": "write_retry"}


class TestSinkOwnedRetryPolicy:
    """The retry budget was inherited from DuckLake, which carries its OWN
    inner commit-retry loop (default 100), so three outer attempts were
    never the real budget. Hoglake has none — one request, then raise. A
    sink may therefore publish its own budget, a Retry-After hint, and a
    veto on retrying at all."""

    def test_sink_budget_overrides_the_default(self):
        sink = MagicMock(spec=["write", "reset_caches", "close", "write_retry_budget"])
        sink.write_retry_budget.return_value = (5, 0.5)
        sink.write.side_effect = [RuntimeError("boom")] * 4 + [7]
        with patch("millpond.main.time"), patch("millpond.main.metrics"):
            assert _write_with_retry(sink, pa.table({"a": [1]})) == 7
        assert sink.write.call_count == 5

    def test_default_budget_when_the_sink_publishes_none(self):
        sink = _make_sink()
        sink.write.side_effect = [RuntimeError("boom")] * 3
        with patch("millpond.main.time"), patch("millpond.main.metrics"), pytest.raises(RuntimeError):
            _write_with_retry(sink, pa.table({"a": [1]}))
        assert sink.write.call_count == 3

    def test_non_retryable_failure_is_not_retried(self):
        # A permanent 422 does not become valid by waiting three seconds.
        # Crash now so the operator sees it, instead of burning the budget.
        sink = MagicMock(spec=["write", "reset_caches", "close", "is_retryable"])
        sink.is_retryable.return_value = False
        sink.write.side_effect = ValueError("permanently malformed")
        with patch("millpond.main.time"), patch("millpond.main.metrics"), pytest.raises(ValueError):
            _write_with_retry(sink, pa.table({"a": [1]}))
        assert sink.write.call_count == 1
        sink.reset_caches.assert_not_called()

    def test_retry_after_hint_is_a_floor_not_a_replacement(self):
        # Hoglake answers commit-admission backpressure with
        # 503 + `Retry-After: 1` — a HARDCODED 1. Letting that replace
        # the curve collapsed the ladder to one-second steps: the whole
        # eight-attempt budget spent in about eight seconds against a
        # convoyed catalog, then a crash, which adds a cold pod to the
        # convoy. The larger of the two is honoured.
        sink = MagicMock(spec=["write", "reset_caches", "close", "retry_after_hint"])
        sink.retry_after_hint.return_value = 1.0
        sink.write.side_effect = [RuntimeError("503"), RuntimeError("503"), 3]
        with patch("millpond.main.time") as mock_time, patch("millpond.main.metrics"):
            _write_with_retry(sink, pa.table({"a": [1]}))
        slept = [c.args[0] for c in mock_time.sleep.call_args_list]
        assert 1.0 <= slept[0] <= 1.25
        assert 2.0 <= slept[1] <= 2.5  # the curve, not the hint

    def test_a_hint_longer_than_the_curve_is_honoured(self):
        sink = MagicMock(spec=["write", "reset_caches", "close", "retry_after_hint"])
        sink.retry_after_hint.return_value = 9.0
        sink.write.side_effect = [RuntimeError("503"), 3]
        with patch("millpond.main.time") as mock_time, patch("millpond.main.metrics"):
            _write_with_retry(sink, pa.table({"a": [1]}))
        assert mock_time.sleep.call_args.args[0] >= 9.0

    def test_retry_after_hint_is_clamped(self):
        # The consume loop is single threaded, so a backoff is also a poll
        # gap; a hostile or broken header must not park it past liveness.
        sink = MagicMock(spec=["write", "reset_caches", "close", "retry_after_hint"])
        sink.retry_after_hint.return_value = 86400.0
        sink.write.side_effect = [RuntimeError("503"), 3]
        with patch("millpond.main.time") as mock_time, patch("millpond.main.metrics"):
            _write_with_retry(sink, pa.table({"a": [1]}))
        mock_time.sleep.assert_called_once_with(_RETRY_AFTER_MAX_S)

    def test_absent_hint_keeps_exponential_backoff(self):
        sink = MagicMock(spec=["write", "reset_caches", "close", "retry_after_hint"])
        sink.retry_after_hint.return_value = None
        sink.write.side_effect = [RuntimeError("boom"), RuntimeError("boom"), 3]
        with patch("millpond.main.time") as mock_time, patch("millpond.main.metrics"):
            _write_with_retry(sink, pa.table({"a": [1]}))
        slept = [c.args[0] for c in mock_time.sleep.call_args_list]
        assert 1.0 <= slept[0] <= 1.25
        assert 2.0 <= slept[1] <= 2.5

    def test_the_ducklake_ladder_is_jittered_too(self):
        # The jitter lives in the SHARED `_retry_delay`, so it applies to
        # a sink with none of the optional hooks — the DuckLake shape,
        # and the deployed one. That is deliberate: DuckLake pods
        # contend for the same Postgres catalog commit lock and wake in
        # the same lockstep a 503'd hoglake fleet does. The cost is
        # bounded to 25% upward, so the ladder is at most 3.75s instead
        # of 3s; the README's retry table says the same.
        delays = set()
        for _ in range(20):
            sink = _make_sink()
            sink.write.side_effect = [RuntimeError("boom"), 3]
            with patch("millpond.main.time") as mock_time, patch("millpond.main.metrics"):
                _write_with_retry(sink, pa.table({"a": [1]}), destination="ducklake")
            delays.add(mock_time.sleep.call_args.args[0])
        # Spread, not the bare 1.0 rung repeated.
        assert len(delays) > 1
        assert all(1.0 <= d <= 1.25 for d in delays)

    def test_exponential_backoff_is_capped(self):
        # A long budget must not end in a multi-minute sleep.
        sink = MagicMock(spec=["write", "reset_caches", "close", "write_retry_budget"])
        sink.write_retry_budget.return_value = (9, 1.0)
        sink.write.side_effect = [RuntimeError("boom")] * 8 + [1]
        with patch("millpond.main.time") as mock_time, patch("millpond.main.metrics"):
            _write_with_retry(sink, pa.table({"a": [1]}))
        assert max(c.args[0] for c in mock_time.sleep.call_args_list) == _RETRY_AFTER_MAX_S


class TestFlushIdentity:
    """`write_kwargs` carries WHICH flush this is, and the hoglake sink
    hashes it into the commit's idempotency key. Nothing tested this
    seam, and everything downstream of it depends on the value being the
    same on every attempt and on naming the whole row set."""

    def _cfg(self, destination="hoglake"):
        cfg = MagicMock()
        cfg.destination = destination
        return cfg

    def test_offsets_are_flattened_with_both_ends_of_each_range(self):
        out = _sink_write_kwargs(self._cfg(), {("events", 1): (9, 17), ("events", 0): (30, 41)}, "size")
        assert out == {"kafka_offsets": (("events", 0, 30, 41), ("events", 1, 9, 17)), "trigger": "size"}

    def test_the_flush_identity_is_order_independent(self):
        a = _sink_write_kwargs(self._cfg(), {("events", 0): (30, 41), ("events", 1): (9, 17)}, "size")
        b = _sink_write_kwargs(self._cfg(), {("events", 1): (9, 17), ("events", 0): (30, 41)}, "size")
        assert a == b

    def test_the_trigger_rides_along(self):
        # What made this flush happen goes in the hoglake snapshot's
        # message. It is not part of the identity — the same rows
        # flushed for a different reason are the same rows — so it is a
        # second kwarg rather than a fifth element of each quadruple.
        out = _sink_write_kwargs(self._cfg(), {("events", 0): (30, 41)}, "final")
        assert out["trigger"] == "final"
        assert out["kafka_offsets"] == (("events", 0, 30, 41),)

    def test_an_unstated_trigger_is_unknown(self):
        assert _sink_write_kwargs(self._cfg(), {("events", 0): (30, 41)})["trigger"] == "unknown"

    def test_ducklake_gets_no_identity(self):
        # Its INSERT sits in a transaction whose outcome the client always
        # learns; there is no lost-response ambiguity to name away — and
        # no snapshot message to put the trigger in either.
        assert _sink_write_kwargs(self._cfg("ducklake"), {("events", 0): (30, 41)}, "size") == {}

    def test_the_same_kwargs_go_to_every_attempt(self):
        # A retry must be recognizable as the SAME flush. Sending the
        # identity on the first attempt only turns every retry into an
        # anonymous (random-key) publication — which is exactly the
        # duplicate the key exists to prevent.
        sink = _make_sink()
        sink.write.side_effect = [RuntimeError("lost"), RuntimeError("lost"), 4]
        identity = {"kafka_offsets": (("events", 0, 30, 41),)}
        with patch("millpond.main.time"), patch("millpond.main.metrics"):
            _write_with_retry(sink, pa.table({"a": [1]}), write_kwargs=identity)
        assert sink.write.call_count == 3
        assert all(c.kwargs == identity for c in sink.write.call_args_list)

    def test_flush_hands_the_sink_its_identity(self):
        sink = _make_sink()
        sink.write.return_value = 2
        cfg = MagicMock()
        cfg.destination = "hoglake"
        cfg.table_label = "events"
        cfg.sort_by = None
        with patch("millpond.main.time"), patch("millpond.main.server"), patch("millpond.main.metrics"):
            _flush(sink, cfg, MagicMock(), pa.table({"a": [1, 2]}), 100, 2, {("events", 0): (30, 41)}, 1.0)
        assert sink.write.call_args.kwargs == {
            "kafka_offsets": (("events", 0, 30, 41),),
            "trigger": "time",
        }

    def test_flush_hands_the_sink_the_trigger_it_was_called_with(self):
        sink = _make_sink()
        sink.write.return_value = 2
        cfg = MagicMock()
        cfg.destination = "hoglake"
        cfg.table_label = "events"
        cfg.sort_by = None
        with patch("millpond.main.time"), patch("millpond.main.server"), patch("millpond.main.metrics"):
            _flush(
                sink,
                cfg,
                MagicMock(),
                pa.table({"a": [1, 2]}),
                100,
                2,
                {("events", 0): (30, 41)},
                1.0,
                "final",
            )
        assert sink.write.call_args.kwargs["trigger"] == "final"


class TestOffsetSequencing:
    """THE at-least-once contract: Kafka offsets commit only after the
    sink write succeeds. A write failure (through all retries) must
    leave the offsets uncommitted so a restart replays from Kafka."""

    def _flush_args(self):
        sink = _make_sink()
        cfg = MagicMock()
        cfg.table_label = "events"
        cfg.sort_by = None
        kafka = MagicMock()
        table = pa.table({"a": [1, 2, 3]})
        sink.write.return_value = table.num_rows
        offsets = {("topic", 0): (12, 41), ("topic", 2): (0, 7)}
        return sink, cfg, kafka, table, offsets

    @patch("millpond.main.time")
    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_no_offset_commit_when_write_fails(self, mock_metrics, mock_server, mock_time):
        sink, cfg, kafka, table, offsets = self._flush_args()
        sink.write.side_effect = OSError("S3 down")
        with pytest.raises(OSError):
            _flush(sink, cfg, kafka, table, 100, 3, offsets, 1.0)
        # write was retried to exhaustion; commit must never have run.
        assert sink.write.call_count == 3
        kafka.commit.assert_not_called()

    @patch("millpond.main.time")
    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_offsets_commit_after_success_with_plus_one(self, mock_metrics, mock_server, mock_time):
        mock_time.monotonic.return_value = 0.0
        sink, cfg, kafka, table, offsets = self._flush_args()
        _flush(sink, cfg, kafka, table, 100, 3, offsets, 1.0)
        kafka.commit.assert_called_once()
        kwargs = kafka.commit.call_args.kwargs
        assert kwargs["asynchronous"] is False
        committed = {(tp.topic, tp.partition): tp.offset for tp in kwargs["offsets"]}
        # +1: committed offset is next-to-fetch
        assert committed == {("topic", 0): 42, ("topic", 2): 8}

    @patch("millpond.main.time")
    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_transient_write_failure_still_commits_exactly_once(self, mock_metrics, mock_server, mock_time):
        mock_time.monotonic.return_value = 0.0
        sink, cfg, kafka, table, offsets = self._flush_args()
        sink.write.side_effect = [OSError("flake"), table.num_rows]
        _flush(sink, cfg, kafka, table, 100, 3, offsets, 1.0)
        assert sink.write.call_count == 2
        kafka.commit.assert_called_once()

    @patch("millpond.main.time")
    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_commit_happens_after_write_not_before(self, mock_metrics, mock_server, mock_time):
        mock_time.monotonic.return_value = 0.0
        sink, cfg, kafka, table, offsets = self._flush_args()
        order = []
        sink.write.side_effect = lambda *_a, **_k: order.append("write") or table.num_rows
        kafka.commit.side_effect = lambda *_a, **_k: order.append("commit")
        _flush(sink, cfg, kafka, table, 100, 3, offsets, 1.0)
        assert order == ["write", "commit"]


class TestFinalFlushAfterPermanentFailure:
    """A write the sink judged permanent is tagged on the way out of
    `_write_with_retry`, and main()'s shutdown path then skips the
    `final` flush of the same pending batch instead of repeating the
    refusal."""

    class _Permanent(Exception):
        pass

    def _sink(self, retryable: bool):
        sink = MagicMock(spec=["write", "reset_caches", "close", "is_retryable", "write_retry_budget"])
        sink.write.side_effect = self._Permanent("refused")
        sink.is_retryable.return_value = retryable
        sink.write_retry_budget.return_value = (3, 0.0)
        return sink

    @patch("millpond.main.time")
    @patch("millpond.main.metrics")
    def test_a_permanent_failure_is_tagged(self, _metrics, _time):
        from millpond.main import _is_permanent_write_failure, _write_with_retry

        with pytest.raises(self._Permanent) as excinfo:
            _write_with_retry(self._sink(retryable=False), pa.table({"a": [1]}), destination="hoglake")
        assert _is_permanent_write_failure(excinfo.value)

    @patch("millpond.main.time")
    @patch("millpond.main.metrics")
    def test_exhausting_the_ladder_is_not(self, _metrics, _time):
        from millpond.main import _is_permanent_write_failure, _write_with_retry

        with pytest.raises(self._Permanent) as excinfo:
            _write_with_retry(self._sink(retryable=True), pa.table({"a": [1]}), destination="hoglake")
        assert not _is_permanent_write_failure(excinfo.value)

    def test_the_decision(self):
        from millpond.main import _PERMANENT_WRITE_ATTR, _final_flush_decision

        permanent = RuntimeError("refused")
        setattr(permanent, _PERMANENT_WRITE_ATTR, True)
        assert _final_flush_decision(5, permanent, started=True) == "skip"
        assert _final_flush_decision(5, RuntimeError("transient"), started=True) == "flush"
        assert _final_flush_decision(5, None, started=True) == "flush"
        assert _final_flush_decision(5, None, started=False) == "none"
        assert _final_flush_decision(0, permanent, started=True) == "none"


_EXIT_PRELUDE = """
import atexit, logging, sys, time
logging.basicConfig(level=logging.INFO, stream=sys.stderr)
# Stands in for pyarrow's atexit S3 finalization, which never returns
# with IRSA web-identity credentials and a live S3FileSystem.
atexit.register(time.sleep, 600)
"""


def _spawn(body: str, env: dict | None = None) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-c", _EXIT_PRELUDE + textwrap.dedent(body)],
        capture_output=True,
        text=True,
        timeout=10,
        env=env,
    )


class TestRunEntryPoint:
    """`millpond` (the console script) is `run`: main(), then os._exit, so
    no atexit hook can hold a terminating pod for its whole grace period."""

    @pytest.mark.parametrize(
        ("main_body", "code"),
        [
            ("return 0", 0),
            ("raise RuntimeError('loop died')", 1),
            ("raise KeyboardInterrupt", 130),
            ("raise SystemExit", 0),
            ("raise SystemExit(3)", 3),
            ("raise SystemExit('fatal: bad config')", 1),
        ],
    )
    def test_exits_with_mains_code_without_running_atexit_hooks(self, main_body, code):
        r = _spawn(f"""
            from millpond import main as m
            def fake_main():
                print("last words")
                {main_body}
            m.main = fake_main
            m.run()
        """)
        assert r.returncode == code, r.stderr
        assert "last words" in r.stdout  # stdout flushed before os._exit
        if "RuntimeError" in main_body or "KeyboardInterrupt" in main_body:
            assert "Traceback" in r.stderr
        if "bad config" in main_body:
            assert "fatal: bad config" in r.stderr

    def test_a_handler_whose_flush_hangs_is_not_flushed(self):
        r = _spawn("""
            class OtlpLike(logging.Handler):
                def emit(self, record): pass
                def flush(self): time.sleep(600)
            logging.getLogger().addHandler(OtlpLike())
            from millpond import main as m
            m.main = lambda: 0
            m.run()
        """)
        assert r.returncode == 0, r.stderr

    @pytest.mark.parametrize("error", ["BrokenPipeError", "ValueError"])
    def test_a_stream_whose_flush_raises_still_exits(self, error):
        r = _spawn(f"""
            class Broken:
                def write(self, s): return len(s)
                def flush(self): raise {error}("gone")
            from millpond import main as m
            m.main = lambda: 0
            sys.stdout = Broken()
            m.run()
        """)
        assert r.returncode == 0, r.stderr

    def test_python_dash_m_goes_through_run(self):
        env = {
            k: v for k, v in os.environ.items() if not k.startswith(("KAFKA_", "MILLPOND_", "HOGLAKE_", "DUCKLAKE_"))
        }
        r = _spawn(
            """
            import runpy
            runpy.run_module("millpond.main", run_name="__main__", alter_sys=True)
            """,
            env=env,
        )
        assert r.returncode == 1, r.stderr
        assert "Required environment variable KAFKA_TOPIC is not set" in r.stderr

    def test_the_console_script_is_run(self):
        import tomllib

        with open(Path(__file__).parents[2] / "pyproject.toml", "rb") as f:
            scripts = tomllib.load(f)["project"]["scripts"]
        assert scripts["millpond"] == "millpond.main:run"


class TestFlushHeld:
    """A sink's `FlushHeld` (the hoglake sink: a new column an append-only
    token may not add) is neither retried nor permanent: the write loop
    hands it straight back, nothing is committed, and the main loop's
    `_FlushHold` keeps the batch, pauses consumption and tries again."""

    @staticmethod
    def _held():
        from millpond.sink import FlushHeld

        class Held(FlushHeld):
            hold_reason = "hoglake_schema_change_refused"

        return Held("schema change on millpond.analytics.events refused; held until: add column plan (string)")

    def _sink(self, exc):
        sink = MagicMock(spec=["write", "reset_caches", "close", "is_retryable", "write_retry_budget"])
        sink.write.side_effect = exc
        sink.is_retryable.return_value = False
        sink.write_retry_budget.return_value = (8, 0.0)
        return sink

    @patch("millpond.main.time")
    @patch("millpond.main.metrics")
    def test_the_write_loop_neither_retries_nor_tags_it_permanent(self, mock_metrics, _time):
        from millpond.main import _is_permanent_write_failure

        held = self._held()
        sink = self._sink(held)
        with pytest.raises(type(held)) as raised:
            _write_with_retry(sink, pa.table({"a": [1]}), destination="hoglake")
        assert sink.write.call_count == 1
        sink.reset_caches.assert_not_called()
        # Not tagged: shutdown's final flush still tries it (cheaply refused).
        assert not _is_permanent_write_failure(raised.value)

    @patch("millpond.main.time")
    @patch("millpond.main.server")
    @patch("millpond.main.metrics")
    def test_no_offsets_are_committed(self, mock_metrics, mock_server, _time):
        held = self._held()
        sink = self._sink(held)
        cfg = MagicMock()
        cfg.sort_by = None
        cfg.destination = "hoglake"
        kafka = MagicMock()
        with pytest.raises(type(held)):
            _flush(sink, cfg, kafka, pa.table({"a": [1, 2]}), 100, 2, {("t", 0): (5, 6)}, 1.0)
        kafka.commit.assert_not_called()
        mock_metrics.records_written_total.inc.assert_not_called()
        mock_server.health.record_flush.assert_not_called()


class TestFlushHold:
    """`_FlushHold`: pause on the first held attempt, re-arm on every
    one, resume and re-seek when the flush lands."""

    @staticmethod
    def _kafka():
        from confluent_kafka import TopicPartition

        kafka = MagicMock()
        assigned = [TopicPartition("t", 0), TopicPartition("t", 1), TopicPartition("t", 2)]
        kafka.assignment.return_value = assigned
        # Partition 2 was never fetched: no position yet.
        kafka.position.return_value = [
            TopicPartition("t", 0, 7),
            TopicPartition("t", 1, 40),
            TopicPartition("t", 2, -1001),
        ]
        return kafka, assigned

    @staticmethod
    def _held(reason="hoglake_schema_change_refused"):
        from millpond.sink import FlushHeld

        exc = FlushHeld("held: add column plan (string)")
        exc.hold_reason = reason
        return exc

    @patch("millpond.main.metrics")
    def test_the_first_hold_pauses_every_assigned_partition(self, mock_metrics):
        from millpond.main import _FlushHold

        kafka, assigned = self._kafka()
        hold = _FlushHold(recheck_s=30.0)
        assert not hold.active and not hold.blocks(0.0) and hold.wait_s(0.0) is None
        hold.enter(kafka, self._held(), now=100.0)
        kafka.pause.assert_called_once_with(assigned)
        assert hold.active
        assert hold.blocks(129.9) and not hold.blocks(130.0)
        assert hold.wait_s(110.0) == 20.0
        mock_metrics.flush_held.labels.assert_called_with(reason="hoglake_schema_change_refused")
        mock_metrics.flush_held.labels.return_value.set.assert_called_with(1)

    @patch("millpond.main.metrics")
    def test_a_repeated_hold_re_arms_without_pausing_again(self, _metrics):
        from millpond.main import _FlushHold

        kafka, _assigned = self._kafka()
        hold = _FlushHold(recheck_s=30.0)
        hold.enter(kafka, self._held(), now=100.0)
        hold.enter(kafka, self._held(), now=130.0)
        assert kafka.pause.call_count == 1
        assert hold.blocks(159.0) and not hold.blocks(160.0)

    @patch("millpond.main.metrics")
    def test_release_resumes_and_seeks_to_the_first_unhandled_record(self, mock_metrics):
        from millpond.main import _FlushHold

        kafka, assigned = self._kafka()
        hold = _FlushHold()
        hold.enter(kafka, self._held(), now=100.0)
        # The held flush landed: partition 0 held rows 5..6; 1 had none.
        hold.release(kafka, {("t", 0): (5, 6)}, now=200.0)
        kafka.resume.assert_called_once_with(assigned)
        seeks = {(c.args[0].partition, c.args[0].offset) for c in kafka.seek.call_args_list}
        # 0 -> its committed offset; 1 -> where it was paused; 2 never fetched.
        assert seeks == {(0, 7), (1, 40)}
        assert not hold.active
        mock_metrics.flush_held.labels.return_value.set.assert_called_with(0)

    @patch("millpond.main.metrics")
    def test_release_uses_validated_recovery_position_past_tombstones(self, mock_metrics):
        from millpond.main import _FlushHold

        kafka, assigned = self._kafka()
        hold = _FlushHold()
        hold.enter(kafka, self._held(), now=100.0)
        hold.release(
            kafka,
            {("t", 0): (5, 6)},
            now=200.0,
            recovery_positions={("t", 0): 8, ("t", 1): 41},
        )
        kafka.resume.assert_called_once_with(assigned)
        seeks = {(c.args[0].partition, c.args[0].offset) for c in kafka.seek.call_args_list}
        assert seeks == {(0, 8), (1, 41)}

    @patch("millpond.main.metrics")
    def test_release_without_a_hold_does_nothing(self, _metrics):
        from millpond.main import _FlushHold

        kafka, _assigned = self._kafka()
        _FlushHold().release(kafka, {("t", 0): (5, 6)}, now=1.0)
        kafka.resume.assert_not_called()
        kafka.seek.assert_not_called()

    @patch("millpond.main.metrics")
    def test_a_failed_pause_is_raised_so_the_restart_replays(self, _metrics):
        from millpond.main import _FlushHold

        kafka, _assigned = self._kafka()
        kafka.pause.side_effect = KafkaException("pause failed")
        with pytest.raises(KafkaException):
            _FlushHold().enter(kafka, self._held(), now=1.0)

    def test_held_lag_counts_from_the_first_uncommitted_offset(self):
        from millpond.main import _held_lag_positions

        positions = {(tp.partition, tp.offset) for tp in _held_lag_positions({("t", 0): (5, 9), ("t", 3): (100, 140)})}
        assert positions == {(0, 5), (3, 100)}

    def test_staged_hold_lag_uses_earliest_buffered_delivery_per_partition(self):
        from millpond.main import _staged_hold_lag_positions

        positions = {
            (tp.topic, tp.partition, tp.offset)
            for tp in _staged_hold_lag_positions(
                {("t", 0): (5, 9)},
                [("t", 0, 7), ("t", 0, 4), ("t", 2, 12), ("t", 2, 11)],
            )
        }
        assert positions == {("t", 0, 4), ("t", 2, 11)}
